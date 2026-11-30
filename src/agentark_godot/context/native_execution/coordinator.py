# SPDX-License-Identifier: Apache-2.0
"""Run-scoped native orchestration, deadlines, one-shot dispatch and activation.

This is a cooperative actor bridge, not an OS sandbox or external provider SDK.
Only the evaluator may submit the eventual action against its original lease.
"""
from __future__ import annotations

import asyncio
from dataclasses import asdict
import json
import math
import time
import uuid

from ..types import Scope, check_digest
from ..native_clock import validated_timeout
from .types import (AdmissionPermit, DecisionInvocation, NativeCompletedCall,
    NativeExecutionError, SpawnClaim, ordered_subset, validate_sources)
from .journal import bounded_json, sha256
from .ledger import NativeRunLedger
from .cache import CachePolicy, NativeSummaryCandidate, ProductionContextCache


class NativeContextRunCoordinator:
    ledger_type = NativeRunLedger
    cache_type = ProductionContextCache
    completed_type = NativeCompletedCall
    candidate_type = NativeSummaryCandidate
    origin = 'native_subagent'
    def __init__(self):
        raise TypeError('use create_new with a trusted RunJournalBinding')

    @classmethod
    def create_new(cls, binding, *, clock_domain_id, clock=time.monotonic,
                   max_concurrent_leaves=3, completion_timeout=None, cancellation_grace_seconds=0.05):
        if type(max_concurrent_leaves) is not int or not 1 <= max_concurrent_leaves <= 3:
            raise NativeExecutionError('invalid_leaf_concurrency')
        from .journal import RunJournalBinding
        if type(binding) is not RunJournalBinding:
            raise NativeExecutionError('run_journal_binding_required')
        from ..native_config import enforce_execution_reservation
        enforce_execution_reservation(clock_policy=binding.clock_policy, coordinator_type=cls)
        binding.validate()
        try:
            completion_timeout = validated_timeout((90 if binding.clock_policy.is_strict else binding.clock_policy.completion_limit)
                if completion_timeout is None else completion_timeout, ceiling=binding.clock_policy.completion_limit)
        except ValueError:
            raise NativeExecutionError('invalid_completion_timeout') from None
        if (type(cancellation_grace_seconds) not in (int, float)
                or not 0 <= cancellation_grace_seconds <= 1):
            raise NativeExecutionError('invalid_cancellation_grace')
        self = object.__new__(cls)
        self.ledger = cls.ledger_type.create_new(binding, clock_domain_id=clock_domain_id)
        self.clock, self.clock_domain_id = clock, clock_domain_id
        self.completion_timeout = completion_timeout
        self.cancellation_grace_seconds = cancellation_grace_seconds
        self._invocations = {}
        self._control_invocation_epochs = {}
        self._control_decision_snapshots = {}
        self._control_last_host_time = None
        self._owner = object()
        self._slots = asyncio.Semaphore(max_concurrent_leaves)
        self._sessions, self._epochs, self._revisions = {}, {}, {}
        self._permits, self._request_sessions, self._request_deadlines = {}, {}, {}
        self._claims, self._actors, self._actor_observations = {}, {}, {}
        self._completed, self._retired_tasks = {}, set()
        self.cache = cls.cache_type(self._owner)
        self.now()
        return self

    def now(self):
        value = self.clock()
        if type(value) not in (int, float) or not math.isfinite(value):
            self.ledger.block('invalid_clock')
            raise NativeExecutionError('invalid_clock')
        prior = getattr(self, '_last_clock', None)
        if prior is not None and value < prior:
            self.ledger.block('clock_regressed')
            raise NativeExecutionError('clock_regressed')
        self._last_clock = value
        return value

    @property
    def clock_policy(self):
        return self.ledger.binding.clock_policy

    def new_invocation(self, timeout=None, *, scope, attempt_id):
        self.ledger.healthy()
        if type(scope) is not Scope or scope.run_id != self.ledger.binding.run_id:
            raise NativeExecutionError('invocation_scope_mismatch')
        from ..types import identifier
        identifier(attempt_id)
        invocation = DecisionInvocation.local(timeout, clock=self.now, clock_domain_id=self.clock_domain_id,
                                              clock_policy=self.clock_policy)
        self._invocations[invocation.decision_id] = (invocation, scope, attempt_id, False)
        self._control_invocation_epochs[invocation.decision_id] = self._epochs.get(scope.agent_id, 0)
        return invocation

    def _control_host_now(self):
        value = time.monotonic()
        if type(value) not in (int, float) or not math.isfinite(value):
            raise NativeExecutionError('invalid_control_host_clock')
        if self._control_last_host_time is not None and value < self._control_last_host_time:
            raise NativeExecutionError('control_host_clock_regressed')
        self._control_last_host_time = value
        return value

    def _control_invocation_registration(self, invocation):
        """Read-only owner/liveness check; does not begin or consume invocation."""
        self.ledger.healthy()
        if type(invocation) is not DecisionInvocation:
            raise NativeExecutionError('control_invocation_not_registered')
        registered = self._invocations.get(invocation.decision_id)
        if registered is None or registered[0] is not invocation:
            raise NativeExecutionError('control_invocation_not_registered')
        _, scope, attempt_id, consumed = registered
        if (invocation.clock_domain_id != self.clock_domain_id or scope.run_id != self.ledger.binding.run_id
                or invocation.clock_policy != self.clock_policy):
            raise NativeExecutionError('control_invocation_domain_mismatch')
        if consumed:
            current = self._sessions.get(scope.agent_id)
            if (current is None or current.invocation is not invocation or current.scope != scope
                    or current.attempt_id != attempt_id or current.retired or current.finished
                    or self._epochs.get(scope.agent_id) != current.epoch
                    or current.epoch != self._control_invocation_epochs.get(invocation.decision_id, -2) + 1):
                raise NativeExecutionError('control_invocation_not_current')
        elif self._control_invocation_epochs.get(invocation.decision_id) != self._epochs.get(scope.agent_id, 0):
            raise NativeExecutionError('control_invocation_not_current')
        task = asyncio.current_task() if _running_loop() else None
        if task is not None and task.cancelling():
            raise asyncio.CancelledError
        return scope, attempt_id

    @staticmethod
    def _control_snapshot_bytes(value):
        encoded = bounded_json(value)
        if len(encoded) > 8192:
            raise NativeExecutionError('control_metadata_bytes')
        return encoded

    def decision_control_metadata(self, invocation):
        """Detached metadata only, without a fresh deadline, lease or budget.

        The exact owner-registered object is required even before begin_decision.
        The real-host deadline is projected once, sampling host time BEFORE the
        owner clock; owner-clock read/serialization overhead cannot extend it.
        Repeated reads revalidate freshness but never reproject or consume work.
        """
        scope, attempt_id = self._control_invocation_registration(invocation)
        host_now = self._control_host_now()
        owner_now = self.now()
        if owner_now >= invocation.deadline:
            raise NativeExecutionError('control_decision_expired')
        encoded = self._control_decision_snapshots.get(invocation.decision_id)
        if encoded is None:
            value = {
                'schema': 'agentark.native-decision-control/1',
                'run_id': scope.run_id, 'public_agent_alias': scope.agent_id,
                'task_id': scope.task_id, 'case_id': scope.case_id,
                'attempt_id': attempt_id, 'decision_id': invocation.decision_id,
                'owner_clock_domain_id': invocation.clock_domain_id,
                'owner_decision_started_monotonic': invocation.started,
                'owner_decision_deadline_monotonic': invocation.deadline,
                'host_clock_domain': 'transport-host-monotonic',
                'host_decision_deadline_monotonic': host_now + (invocation.deadline - owner_now),
            }
            if not self.clock_policy.is_strict:
                value.update(schema='agentark.native-decision-control/2', clock_policy=self.clock_policy.record())
            encoded = self._control_snapshot_bytes(value)
            self._control_decision_snapshots[invocation.decision_id] = encoded
        result = json.loads(encoded)
        # Serialization is included in both original clocks, not a new epoch.
        self._control_invocation_registration(invocation)
        if (self.now() >= invocation.deadline or
                self._control_host_now() >= result['host_decision_deadline_monotonic']):
            raise NativeExecutionError('control_decision_expired')
        return result

    def request_control_metadata(self, request_id):
        """Metadata for one live admitted, permit-consumed request; no content.

        The returned decision identity lets a queue compare the job with its
        exact invocation snapshot instead of stamping arbitrary pending jobs.
        Permit consumption precedes transport publication: this snapshot is NOT
        a publication receipt. The producer must separately match an exact live
        published transport job before advertising ready work.
        No claim, actor bind, settlement, refund or extra allowance occurs here.
        """
        if type(request_id) is not str:
            raise NativeExecutionError('control_request_not_registered')
        registered = self._permits.get(request_id)
        admission = self.ledger.admissions.get(request_id)
        session = self._request_sessions.get(request_id)
        if (registered is None or admission is None or session is None
                or registered[1] is not True or request_id in self.ledger.settlements):
            raise NativeExecutionError('control_request_not_live_permit_consumed')
        permit = registered[0]
        prepared = admission.prepared
        if (type(permit) is not AdmissionPermit or permit._owner is not self._owner
                or admission.request_id != request_id or admission.scope != session.scope
                or admission.attempt_id != session.attempt_id
                or admission.decision_id != session.invocation.decision_id
                or (permit.request_id, permit.sha256, permit.manifest_sha256, permit.purpose,
                    permit.incarnation, permit.scope, permit.decision_id) !=
                   (request_id, prepared.sha256, prepared.delivery_plan.sha256, prepared.purpose,
                    prepared.incarnation, session.scope, session.invocation.decision_id)
                or prepared.request_id != request_id or prepared.public_agent_alias != session.scope.agent_id):
            raise NativeExecutionError('control_request_lineage_mismatch')
        completion_deadline = self._request_deadlines.get(request_id)
        host_deadline = permit.host_deadline_monotonic
        if (type(completion_deadline) not in (int, float) or not math.isfinite(completion_deadline)
                or type(host_deadline) not in (int, float) or not math.isfinite(host_deadline)):
            raise NativeExecutionError('control_request_clock_mismatch')
        result = self.decision_control_metadata(session.invocation)
        if self.now() >= completion_deadline or self._control_host_now() >= host_deadline:
            raise NativeExecutionError('control_request_expired')
        result.update(schema=('agentark.native-request-control/1' if self.clock_policy.is_strict
                              else 'agentark.native-request-control/2'), request_id=request_id,
            incarnation=prepared.incarnation, purpose=prepared.purpose,
            request_sha256=prepared.sha256, manifest_sha256=prepared.delivery_plan.sha256,
            host_completion_deadline_monotonic=host_deadline)
        encoded = self._control_snapshot_bytes(result)
        # These are still the original owner/transport deadlines after encoding.
        self._control_invocation_registration(session.invocation)
        if (self.now() >= completion_deadline or self._control_host_now() >= min(
                host_deadline, result['host_decision_deadline_monotonic'])):
            raise NativeExecutionError('control_request_expired')
        return json.loads(encoded)

    def snapshot(self):
        return self.ledger.snapshot()

    def begin_decision(self, scope, attempt_id, invocation):
        if (type(scope) is not Scope or scope.run_id != self.ledger.binding.run_id
                or type(invocation) is not DecisionInvocation
                or invocation.clock_domain_id != self.clock_domain_id
                or invocation.clock_policy != self.clock_policy):
            raise NativeExecutionError('decision_scope_or_clock_mismatch')
        self.ledger.healthy()
        registered = self._invocations.get(invocation.decision_id)
        if (registered is None or registered[0] is not invocation or registered[1:3] != (scope, attempt_id)
                or registered[3]):
            raise NativeExecutionError('invocation_foreign_reused_or_scope_mismatch')
        self._invocations[invocation.decision_id] = (invocation, scope, attempt_id, True)
        key = scope.agent_id
        previous = self._sessions.get(key)
        if previous is not None and not previous.finished:
            previous.retire('superseded_decision')
        epoch = self._epochs.get(key, 0) + 1
        self._epochs[key] = epoch
        session = NativeExecutionSession(self, scope, attempt_id, invocation, epoch)
        self._sessions[key] = session
        session.check_fresh()
        return session

    def consume_transport_permit(self, permit, request_id, sha256, purpose, incarnation,
                                 plan_sha256=None):
        """No await/I/O between validating and consuming the one-use permit."""
        if type(permit) is not AdmissionPermit or permit._owner is not self._owner:
            raise NativeExecutionError('foreign_admission_permit')
        registered = self._permits.get(permit.request_id)
        if registered is None or registered[0] is not permit or registered[1]:
            raise NativeExecutionError('admission_permit_already_used_or_unknown')
        if (request_id, sha256, purpose, incarnation) != (
                permit.request_id, permit.sha256, permit.purpose, permit.incarnation):
            raise NativeExecutionError('admission_permit_request_mismatch')
        if plan_sha256 is not None and plan_sha256 != permit.manifest_sha256:
            raise NativeExecutionError('admission_permit_manifest_mismatch')
        self._request_sessions[request_id].check_fresh()
        if self.now() >= self._request_deadlines.get(request_id, self._request_sessions[request_id].invocation.deadline):
            raise NativeExecutionError('completion_deadline')
        self._permits[request_id] = (permit, True)
        return True

    def _validate_transport_prepared(self, prepared, permit, transport):
        from ..native_rendering import validate_prepared_request
        from ..native_transport import NativeRequestTransportV2, SyntheticNativeRequestTransportV2
        expected = (SyntheticNativeRequestTransportV2 if type(self) is SyntheticNativeContextRunCoordinator
                    else NativeRequestTransportV2)
        if type(transport) is not expected or not transport.is_bound_to(self.consume_transport_permit):
            raise NativeExecutionError('transport_admission_owner_mismatch')
        registered = self._permits.get(prepared.request_id)
        admission = self.ledger.admissions.get(prepared.request_id)
        session = self._request_sessions.get(prepared.request_id)
        if (registered is None or registered[0] is not permit or registered[1]
                or admission is None or admission.prepared is not prepared or session is None):
            # Foreign pure values still receive their full historical check;
            # they cannot consume an admitted object's permit afterward.
            validate_prepared_request(prepared)
            raise NativeExecutionError('transport_prepared_owner_mismatch')
        if (type(permit) is not AdmissionPermit or permit._owner is not self._owner
                or (permit.request_id, permit.sha256, permit.manifest_sha256, permit.purpose, permit.incarnation)
                != (prepared.request_id, prepared.sha256, prepared.delivery_plan.sha256,
                    prepared.purpose, prepared.incarnation)):
            raise NativeExecutionError('admission_permit_request_mismatch')
        session._validate_owned_prepared(prepared)
        if self.now() >= self._request_deadlines[prepared.request_id]:
            raise NativeExecutionError('completion_deadline')

    async def claim_spawn(self, request_id):
        """Claim BEFORE calling the native spawn tool. Unknown results never retry."""
        session = self._request_sessions.get(request_id)
        if session is None:
            raise NativeExecutionError('unadmitted_spawn')
        self.ledger.own_loop()
        async with self.ledger.lock:
            session.check_fresh()
            if self.now() >= self._request_deadlines.get(request_id, session.invocation.deadline):
                raise NativeExecutionError('completion_deadline')
            if request_id in self._claims or not self._permits[request_id][1]:
                raise NativeExecutionError('spawn_already_claimed_or_unpublished')
            claim = SpawnClaim(request_id, uuid.uuid4().hex, self._owner)
            # Set before persistence: uncertain storage must not permit a retry.
            self._claims[request_id] = claim
            admission = self.ledger.admissions[request_id]
            self.ledger.journal.append('spawn_claim', request_id,
                {'request_id': request_id, 'claim_id': claim.claim_id, **session.stamp()},
                **session.context(), links=(admission.record,))
            session.check_fresh()
            return claim

    async def bind_actor(self, claim, actor_id):
        if (type(claim) is not SpawnClaim or claim._owner is not self._owner
                or self._claims.get(claim.request_id) is not claim):
            raise NativeExecutionError('foreign_spawn_claim')
        session = self._request_sessions[claim.request_id]
        self.ledger.own_loop()
        async with self.ledger.lock:
            if (claim.request_id in self._actor_observations or type(actor_id) is not str
                    or not actor_id or len(actor_id.encode('utf8')) > 1024):
                raise NativeExecutionError('actor_already_bound_or_invalid')
            if actor_id in self._actor_observations.values():
                raise NativeExecutionError('actor_not_fresh')
            self._actor_observations[claim.request_id] = actor_id
            try:
                session.check_fresh()
                if self.now() >= self._request_deadlines.get(claim.request_id, session.invocation.deadline):
                    raise NativeExecutionError('completion_deadline')
            except BaseException:
                if not self.ledger.journal.frozen:
                    self.ledger.journal.append('retired', claim.request_id,
                        {'request_id': claim.request_id, 'claim_id': claim.claim_id,
                         'actor_id': actor_id, 'reason': 'late_actor_identity',
                         'audit_only': True, **session.stamp()}, **session.context())
                raise
            self.ledger.journal.append('actor_bound', claim.request_id,
                {'request_id': claim.request_id, 'claim_id': claim.claim_id,
                 'actor_id': actor_id, **session.stamp()}, **session.context())
            session.check_fresh()
            self._actors[claim.request_id] = actor_id

    async def unknown_spawn(self, claim):
        if (type(claim) is not SpawnClaim or claim._owner is not self._owner
                or self._claims.get(claim.request_id) is not claim):
            raise NativeExecutionError('foreign_spawn_claim')
        admission = self.ledger.admissions[claim.request_id]
        session = self._request_sessions[claim.request_id]
        self.ledger.own_loop()
        async with self.ledger.lock:
            self.ledger.block('spawn_outcome_unknown')
            session.retire('spawn_outcome_unknown')
            if not self.ledger.journal.frozen:
                self.ledger.journal.append('spawn_unknown', claim.request_id,
                    {'request_id': claim.request_id, 'claim_id': claim.claim_id,
                     'retry_permitted': False, **session.stamp()},
                    **session.context(), links=(admission.record,))
        if claim.request_id not in self.ledger.settlements:
            await self.ledger.settle(admission, status='failed', uncertain=True, code='spawn_outcome_unknown')

    @property
    def pending_retired_callbacks(self):
        return len(self._retired_tasks)

    async def drain_retired(self):
        self.ledger.own_loop()
        tasks = tuple(self._retired_tasks)
        if tasks:
            await asyncio.wait(tasks, timeout=self.cancellation_grace_seconds)
        return self.pending_retired_callbacks


class NativeExecutionSession:
    def __init__(self, coordinator, scope, attempt_id, invocation, epoch):
        self.coordinator, self.scope = coordinator, scope
        self.attempt_id, self.invocation, self.epoch = attempt_id, invocation, epoch
        self.retired, self.finished = False, False
        self._started = False
        self._base_revision = coordinator._revisions.get(scope.agent_id, 0)
        self._calls, self._candidates, self._tools = {}, {}, {}
        self._active_calls = set()
        self._call_deadlines = {}
        self._context_committed = False
        self._owned_history = None

    def _clear_owned_history(self):
        self._owned_history = None

    def _compile_owned_history(self, compiler, context, *, source_closure,
                               selected_sources, inherited_entries, cache_policy, **kwargs):
        from ..native_rendering import NativeExecutionPlan
        from .owned_history import eligible, deeply_immutable, _OwnedHistoricalPlan
        from .preflight import preflight_historical_capacity
        self.check_fresh()
        from ..types import ContextInput
        if (type(context) is not ContextInput or context.current.scope != self.scope
                or context.current.attempt_id != self.attempt_id
                or kwargs.get('working_set') is None
                or kwargs['working_set'].decision_id != self.invocation.decision_id):
            raise NativeExecutionError('owned_history_context_or_invocation_mismatch')
        if self._owned_history is not None:
            raise NativeExecutionError('owned_history_already_registered')
        if type(source_closure) is not dict or set(source_closure) != {event.identity for event in context.history.events}:
            raise NativeExecutionError('historical_capacity_closure_membership')
        closure = tuple((event.identity, source_closure[event.identity])
                        for event in context.history.events)
        inputs = (context, compiler.policy, compiler.native_policy,
                  kwargs.get('working_set'), kwargs.get('bindings'), kwargs.get('normalization'),
                  selected_sources, closure, cache_policy)
        can_own = eligible(compiler, inputs)
        # Fast eligibility excludes all per-instance method shadowing. Dispatch
        # the trusted exact class implementation rather than a caller attribute.
        from ..native_rendering import NativePurposeCompiler
        plan = (NativePurposeCompiler.compile(compiler, context, **kwargs) if can_own
                else compiler.compile(context, **kwargs))
        self.check_fresh()
        if type(plan) is NativeExecutionPlan:
            preflight_historical_capacity(self, plan, selected_sources, closure,
                                          inherited_entries, cache_policy)
            self.check_fresh()
            if can_own and deeply_immutable(plan):
                self._owned_history = _OwnedHistoricalPlan(self, compiler, plan,
                    (selected_sources, closure, cache_policy))
                self.check_fresh()
        return plan

    def _owned_for(self, compiler, plan):
        proof = self._owned_history
        if proof is not None:
            if proof.compiler is not compiler:
                raise NativeExecutionError('owned_history_compiler_replaced')
            proof.check(plan, compiler.policy, compiler.native_policy)
        return proof

    def _materialize_owned_merge(self, compiler, plan, notes, **route):
        self.check_fresh()
        proof = self._owned_for(compiler, plan)
        request = compiler._materialize_merge(plan, notes, _proof=proof, **route)
        self.check_fresh()
        return request if proof is None else proof.register_prepared(request)

    def _finalize_owned_action(self, compiler, plan, notes, **kwargs):
        self.check_fresh()
        proof = self._owned_for(compiler, plan)
        if proof is not None:
            proof.check_working(kwargs.get('working_set') or plan.working_set)
        request = compiler._finalize_action(plan, notes, _proof=proof, **kwargs)
        self.check_fresh()
        return request if proof is None else proof.register_prepared(request)

    def _validate_owned_prepared(self, prepared):
        from ..native_rendering import validate_prepared_request, _validate_prepared_request
        self.check_fresh()
        proof = self._owned_history
        if proof is not None and proof.contains(prepared):
            proof.check(proof.plan, prepared.context_policy, prepared.native_policy)
            _validate_prepared_request(prepared, _proof=proof)
        else:
            # Public/foreign values never borrow an equal-labelled registration.
            validate_prepared_request(prepared)
        self.check_fresh()

    def context(self):
        return {'scope': self.scope, 'attempt_id': self.attempt_id,
                'decision_id': self.invocation.decision_id}

    def stamp(self):
        return {'checked_at': self.coordinator.now(), 'clock_domain_id': self.invocation.clock_domain_id,
            'deadline': self.invocation.deadline, 'epoch': self.epoch,
            'cancellation_generation': self.invocation.cancellation_generation}

    def check_fresh(self):
        c = self.coordinator
        try:
            c.ledger.healthy()
        except BaseException:
            self._clear_owned_history()
            raise
        if self.retired or self.finished or c._epochs.get(self.scope.agent_id) != self.epoch:
            self._clear_owned_history()
            raise NativeExecutionError('decision_retired')
        if c.now() >= self.invocation.deadline:
            self.retired = True
            self._clear_owned_history()
            raise NativeExecutionError('decision_deadline')
        task = asyncio.current_task() if _running_loop() else None
        if task is not None and task.cancelling():
            self._clear_owned_history()
            raise asyncio.CancelledError
        return True

    def retire(self, reason='cancelled'):
        # Immediate no-await authority fence; harness settlement persists later.
        # A crash between these cannot be inferred as a durable retirement.
        self.retired = True
        self._clear_owned_history()
        self.retirement_reason = reason

    def request_started(self):
        self.check_fresh()
        return self.coordinator.now()

    def preflight_graph(self, summary_calls, final_action_calls=1):
        self.check_fresh()
        if type(summary_calls) is not int or not 0 <= summary_calls <= 7:
            raise NativeExecutionError('invalid_summary_graph')
        self.coordinator.ledger.preflight_graph(self.scope.agent_id, summary_calls + final_action_calls)

    async def _ensure_started(self):
        if not self._started:
            # The lock and no-await write protect parallel leaves of this session.
            ledger = self.coordinator.ledger
            ledger.own_loop()
            async with ledger.lock:
                self.check_fresh()
                if not self._started:
                    ledger.journal.append('decision_started', self.invocation.decision_id,
                        {'started': self.invocation.started, **self.stamp()}, **self.context())
                    self.check_fresh()
                    self._started = True

    async def execute(self, prepared, transport, *, started_at=None, on_handoff=None,
                      output_reserve=None):
        from ..native_rendering import NativePreparedRequest, NativeResponse, validate_prepared_request
        from ..native_transport import NativeRequestTransportV2
        response_type, transport_type = NativeResponse, NativeRequestTransportV2
        if type(self.coordinator) is SyntheticNativeContextRunCoordinator:
            from ..native_transport import SyntheticNativeRequestTransportV2, SyntheticNativeResponse
            response_type, transport_type = SyntheticNativeResponse, SyntheticNativeRequestTransportV2
        if type(prepared) is not NativePreparedRequest or type(transport) is not transport_type:
            raise NativeExecutionError('native_transport_and_request_required')
        c, ledger = self.coordinator, self.coordinator.ledger
        if not transport.is_bound_to(c.consume_transport_permit):
            raise NativeExecutionError('transport_admission_owner_mismatch')
        from ..native_config import NativeContextProfile, enforce_execution_reservation
        enforce_execution_reservation(profile=NativeContextProfile.named(prepared.native_policy.profile_name),
            coordinator=c, transport=transport)
        self.check_fresh()
        transport._bind_history_owner(c)
        self._validate_owned_prepared(prepared)
        if NativeContextProfile.named(prepared.native_policy.profile_name).clock_policy != c.clock_policy:
            raise NativeExecutionError('prepared_request_clock_policy_mismatch')
        if prepared.public_agent_alias != self.scope.agent_id:
            raise NativeExecutionError('prepared_request_lane_mismatch')
        if prepared.coverage is not None and (prepared.coverage.context.current.scope != self.scope
                or prepared.coverage.context.current.attempt_id != self.attempt_id):
            raise NativeExecutionError('prepared_context_scope_or_attempt_mismatch')
        if prepared.purpose in ('action','action_tool_followup'):
            from ..types import CurrentInput
            if (type(prepared.current_input) is not CurrentInput or prepared.current_input.scope != self.scope
                    or prepared.current_input.attempt_id != self.attempt_id):
                raise NativeExecutionError('action_current_scope_or_attempt_mismatch')
        started_at = self.invocation.started if started_at is None else started_at
        now = c.now()
        if (type(started_at) not in (int, float) or not math.isfinite(started_at)
                or started_at < self.invocation.started or started_at > now):
            raise NativeExecutionError('invalid_completion_start')
        deadline = min(self.invocation.deadline, started_at + c.completion_timeout)
        def fresh():
            self.check_fresh()
            if c.now() >= deadline:
                raise NativeExecutionError('completion_deadline')
        fresh()
        await self._ensure_started()
        expected_reserve = (2048 if prepared.purpose.startswith('summary_') else 4096)
        declared = prepared.measurement.output_token_reserve
        output_reserve = declared if output_reserve is None else output_reserve
        if output_reserve != declared:
            raise NativeExecutionError('output_reserve_mismatch')
        slot = False
        task = None
        admission = None
        owner_task = asyncio.current_task()
        self._active_calls.add(owner_task)
        try:
            if prepared.purpose == 'summary_leaf':
                await asyncio.wait_for(c._slots.acquire(), max(0, deadline - c.now()))
                slot = True
            fresh()
            admission = await ledger.admit(prepared, **self.context(),
                output_reserve=output_reserve, check=fresh)
            permit = AdmissionPermit(prepared.request_id, prepared.sha256,
                prepared.delivery_plan.sha256, prepared.purpose, prepared.incarnation,
                self.scope, self.invocation.decision_id, c._owner, object(),
                time.monotonic() + max(0, deadline - c.now()))
            c._permits[prepared.request_id] = (permit, False)
            c._request_sessions[prepared.request_id] = self
            c._request_deadlines[prepared.request_id] = deadline
            fresh()
            await ledger.append('transport_claim', prepared.request_id,
                {'request_id': prepared.request_id, 'completion_started': started_at,
                 'completion_deadline': deadline, **self.stamp()},
                check=fresh, **self.context(), links=(admission.record,))
            task = asyncio.create_task(transport.complete_prepared(prepared, permit=permit,
                timeout=max(0, deadline - c.now()), on_handoff=on_handoff))
            response = await asyncio.wait_for(asyncio.shield(task), max(0, deadline - c.now()))
            fresh()
            if type(response) is not response_type or not transport.is_verified_response(prepared, response):
                raise NativeExecutionError('native_response_required')
            self._validate_receipt(prepared, response.receipt)
            from ...model_protocol import response_contract
            cap = response_contract(prepared.purpose)['max_raw_bytes']
            if type(response.raw) is not bytes:
                raise NativeExecutionError('immutable_native_response_required')
            if len(response.raw) > cap:
                rejected = await ledger.append('rejected_completion', prepared.request_id,
                    {'request_id': prepared.request_id, 'reason': 'raw_response_bytes',
                     'observed_bytes': len(response.raw), 'cap_bytes': cap,
                     'full_body_hash': 'not_computed', 'raw_body_retained': False,
                     'receipt': asdict(response.receipt), 'usage': None, **self.stamp()},
                    check=fresh, **self.context(), links=(admission.record,))
                await ledger.settle(admission, status='completed', completion=rejected)
                raise NativeExecutionError('raw_response_bytes')
            completion = await ledger.append('completion', prepared.request_id,
                {'request_id': prepared.request_id, 'body_sha256': sha256(response.raw),
                 'receipt': asdict(response.receipt), 'usage': None, **self.stamp()},
                check=fresh, **self.context(), links=(admission.record,),
                files=(('response.bin', response.raw),))
            settlement = await ledger.settle(admission, status='completed', completion=completion)
            fresh()
            call = c.completed_type(prepared.request_id, prepared, response,
                                       completion, settlement, c._owner)
            self._calls[prepared.request_id] = call
            c._completed[prepared.request_id] = call
            self._call_deadlines[prepared.request_id] = deadline
            if prepared.purpose in ('action', 'action_tool_followup'):
                await ledger.append('action_current_delivery', prepared.request_id,
                    {'request_id': prepared.request_id, **self.stamp()}, check=fresh,
                    **self.context(), links=(completion, settlement))
            return call
        except BaseException as error:
            # Only this exact transport's registered bounded observation may
            # acquire the negative-delivery diagnostic. Callback exception
            # fields, even a copied error class/code, are not evidence.
            observed_abort = (transport.verified_abort_report(prepared, error)
                if type(transport) is NativeRequestTransportV2 else None)
            surfaced_error = error
            failure_code = 'native_request_uncertain'
            if observed_abort is None:
                from ..types import ContextError, CapacityError
                from ...providers import BudgetExhausted
                # Never execute a callback exception property or __str__ merely
                # to classify it. Preserve exact known local/builtin failures;
                # arbitrary exception types have no owned diagnostic authority.
                known = (NativeExecutionError, ContextError, CapacityError, BudgetExhausted,
                    OSError, FileNotFoundError, FileExistsError, PermissionError,
                    TimeoutError, asyncio.CancelledError)
                if type(error) not in known:
                    surfaced_error = NativeExecutionError(failure_code)
                elif 'code' in error.__dict__:
                    code = error.__dict__['code']
                    if type(code) is not str or len(code) > 256 or code.startswith('native_delivery_'):
                        surfaced_error = NativeExecutionError(failure_code)
            self.retire('native_request_failed')
            for sibling in tuple(self._active_calls):
                if sibling is not owner_task:
                    sibling.cancel()
            if task is not None and not task.done():
                task.cancel()
                c._retired_tasks.add(task)
                release_slot = slot
                def done(future):
                    c._retired_tasks.discard(future)
                    try:
                        late_response = future.result()
                    except BaseException:
                        pass
                    else:
                        audit = asyncio.create_task(self._archive_late(admission, late_response))
                        c._retired_tasks.add(audit)
                        def audited(finished):
                            c._retired_tasks.discard(finished)
                            try:
                                finished.exception()
                            except BaseException:
                                pass
                        audit.add_done_callback(audited)
                    if release_slot:
                        c._slots.release()
                task.add_done_callback(done)
                slot = False
            if (admission is not None and task is not None and task.done()
                    and admission.request_id not in ledger.settlements):
                try:
                    late_response = task.result()
                except BaseException:
                    pass
                else:
                    try:
                        await self._archive_late(admission, late_response)
                    except BaseException:
                        ledger.block('late_response_audit_uncertain')
            if observed_abort is not None and admission is not None:
                try:
                    from ..native_bridge import strict, MAX_FAILURE_BYTES
                    report_raw, publication = observed_abort
                    report = strict(report_raw, MAX_FAILURE_BYTES)
                    claim = c._claims.get(prepared.request_id)
                    if (claim is None or c._actors.get(prepared.request_id) != report['actor_id']
                            or c._request_sessions.get(prepared.request_id) is not self
                            or admission.scope != self.scope or admission.attempt_id != self.attempt_id
                            or admission.decision_id != self.invocation.decision_id):
                        raise NativeExecutionError('negative_delivery_owner_binding_mismatch')
                    def negative_fresh():
                        if (c._epochs.get(self.scope.agent_id) != self.epoch
                                or self.invocation.clock_domain_id != c.clock_domain_id
                                or c.now() >= deadline):
                            raise NativeExecutionError('completion_deadline')
                        current = asyncio.current_task()
                        if current is not None and current.cancelling():
                            raise asyncio.CancelledError
                    negative_fresh()
                    claim_record = next(record for record in ledger.journal.records
                        if record.kind == 'spawn_claim' and record.details['claim_id'] == claim.claim_id)
                    actor_record = next(record for record in ledger.journal.records
                        if record.kind == 'actor_bound' and record.details['request_id'] == prepared.request_id
                        and record.details['actor_id'] == report['actor_id'])
                    observation = bounded_json({'schema': 'native-negative-delivery-observation/0.1',
                        'publication': publication, 'report': report,
                        'qualification': 'Cooperative negative evidence only; helper return and platform reception unverified.'})
                    negative_terminal = await ledger.append('retired', prepared.request_id,
                        {'request_id': prepared.request_id, 'claim_id': claim.claim_id,
                         'actor_id': report['actor_id'], 'reason': observation.decode('utf8'),
                         'audit_only': True, **self.stamp()}, check=negative_fresh,
                        **self.context(), links=(admission.record, claim_record, actor_record))
                    negative_fresh()
                    self._negative_terminal_record = negative_terminal
                    failure_code = ('native_delivery_' + report['reason'] if publication == 'report_observed'
                                    else 'native_delivery_abort_publication_uncertain')
                    surfaced_error = NativeExecutionError(failure_code)
                except BaseException as audit_error:
                    ledger.block('negative_delivery_audit_uncertain')
                    surfaced_error = audit_error
            if admission is not None and admission.request_id not in ledger.settlements:
                try:
                    await ledger.settle(admission, status='cancelled' if isinstance(error, asyncio.CancelledError) else 'failed',
                        uncertain=True, code=failure_code)
                except BaseException:
                    ledger.block('failed_settlement_uncertain')
            if surfaced_error is not error:
                raise surfaced_error from error
            raise
        finally:
            self._active_calls.discard(owner_task)
            if slot:
                c._slots.release()

    def check_call(self, call):
        self.check_fresh()
        if self._calls.get(getattr(call, 'request_id', None)) is not call:
            raise NativeExecutionError('foreign_native_completion')
        if self.coordinator.now() >= self._call_deadlines[call.request_id]:
            self.retire('completion_deadline')
            raise NativeExecutionError('completion_deadline')
        return True

    async def _archive_late(self, admission, response):
        # Late data is audit-only, never parsed for action/cache and never refunded.
        ledger = self.coordinator.ledger
        raw = getattr(response, 'raw', None)
        if type(raw) is not bytes or len(raw) > (65536 if admission.prepared.purpose.startswith('summary_') else 8388608):
            return
        async with ledger.lock:
            if ledger.journal.frozen:
                return
            ledger.journal.append('late_completion', admission.request_id,
                {'request_id': admission.request_id, 'body_sha256': sha256(raw),
                 'audit_only': True, 'usage': None, **self.stamp()},
                **self.context(), links=(admission.record,), files=(('response.bin', raw),))

    def _validate_receipt(self, prepared, receipt):
        # Transport owns exact group-order validation; this additionally binds the
        # independently claimed actor, configured tier and immutable request.
        from ..native_rendering import NativeDeliveryReceipt, validate_receipt
        if type(self.coordinator) is SyntheticNativeContextRunCoordinator:
            from ..native_transport import validate_synthetic_receipt
            validate_synthetic_receipt(prepared, receipt)
            return
        validate_receipt(prepared, receipt)
        if type(receipt) is not NativeDeliveryReceipt:
            raise NativeExecutionError('native_receipt_required')
        if (receipt.request_id != prepared.request_id or receipt.incarnation != prepared.incarnation
                or receipt.purpose != prepared.purpose or receipt.request_sha256 != prepared.sha256
                or receipt.manifest_sha256 != prepared.delivery_plan.sha256
                or receipt.actor_id != self.coordinator._actors.get(prepared.request_id)
                or receipt.origin != 'native_subagent' or not receipt.complete
                or not receipt.genuine_actor or receipt.delivery_evidence != 'actor_bridge_attestation'
                or receipt.emission_kind != 'native_typed_tool_result'):
            raise NativeExecutionError('native_receipt_lineage_mismatch')
        tier = prepared.native_policy.evidence_tier
        if receipt.evidence_tier != tier:
            raise NativeExecutionError('delivery_tier_mismatch')
        if tier == 'platform_retained_typed_results_v1' and receipt.platform_result_evidence != 'retained':
            raise NativeExecutionError('platform_result_evidence_required')

    def make_summary_candidate(self, completion, text, sources, policy, selection_digest,
                               normalization_digest, *, children=(), lineage=()):
        self.check_fresh()
        c = self.coordinator
        validate_sources(sources)
        check_digest(selection_digest)
        check_digest(normalization_digest)
        if (type(policy) is not CachePolicy or policy.scope != self.scope
                or type(completion) is not c.completed_type
                or self._calls.get(completion.request_id) is not completion
                or not completion.prepared.purpose.startswith('summary_')
                or policy.evidence_tier != completion.prepared.native_policy.evidence_tier
                or policy.model_fingerprint != sha256(bounded_json(completion.prepared.native_policy.record()))):
            raise NativeExecutionError('invalid_native_summary_lineage')
        from ...model_protocol import parse_native_response
        value = parse_native_response(completion.raw, completion.prepared.purpose,
            summary_bounds=completion.prepared.context_policy.summary_output)
        if (type(text) is not str or not text.strip() or value.summary != text):
            raise NativeExecutionError('invalid_summary_response')
        requests = {completion.request_id: completion}
        for call in lineage:
            if type(call) is not c.completed_type or c._completed.get(call.request_id) is not call:
                raise NativeExecutionError('invalid_native_summary_lineage')
            if c._request_sessions[call.request_id] is not self:
                raise NativeExecutionError('cross_decision_summary_lineage')
            if (call.prepared.native_policy != completion.prepared.native_policy
                    or call.prepared.context_policy != completion.prepared.context_policy):
                raise NativeExecutionError('summary_lineage_policy_mismatch')
            requests[call.request_id] = call
        child_ids = []
        resolved_children = []
        for child in children:
            from .cache import NativeCacheEntry
            if type(child) is NativeCacheEntry:
                if c.cache._entries.get(child.candidate_id) is not child:
                    raise NativeExecutionError('foreign_native_cache_entry')
                child = child.candidate
            elif type(child) is str:
                entry = c.cache._entries.get(child)
                if entry is None:
                    raise NativeExecutionError('uncommitted_cache_child')
                child = entry.candidate
            c.cache._check(child)
            if child.policy != policy or not ordered_subset(child.sources, sources):
                raise NativeExecutionError('invalid_child_source_closure')
            child_ids.append(child.candidate_id)
            resolved_children.append(child)
            for request_id in child.request_ids:
                requests[request_id] = c._completed[request_id]
        from ..native_rendering import NativeSourceCoverage, validate_merge_coverage
        from ..types import canonical, Message, TextPart
        from .types import SourceRef
        coverage = completion.prepared.coverage
        if type(coverage) is not NativeSourceCoverage:
            raise NativeExecutionError('native_source_coverage_required')
        expected_normalization = (coverage.fingerprint if coverage.normalization is None
                                  else coverage.normalization.fingerprint)
        if normalization_digest != expected_normalization:
            raise NativeExecutionError('normalization_coverage_mismatch')
        if coverage.context.history.scope != self.scope:
            raise NativeExecutionError('source_coverage_scope_mismatch')
        if completion.prepared.purpose == 'summary_merge':
            if type(lineage) is not tuple:
                raise NativeExecutionError('ordered_merge_lineage_required')
            validate_merge_coverage(completion.prepared, tuple(call.prepared for call in lineage))
            note_hashes = tuple(sha256(parse_native_response(call.raw, call.prepared.purpose,
                summary_bounds=call.prepared.context_policy.summary_output).summary.encode('utf8')) for call in lineage)
            if note_hashes != coverage.ordered_note_hashes:
                raise NativeExecutionError('merge_input_note_lineage_mismatch')
        elif (coverage.leaf_index is None or
                set(coverage.complete_event_ids(completion.prepared.context_policy)) !=
                {event.identity for event in coverage.source_events}):
            raise NativeExecutionError('partial_source_leaf_not_cacheable')
        expected_sources = []
        used_cached_children = set()
        child_by_id = {child.candidate_id: child for child in resolved_children}
        for event in coverage.source_events:
            if event.evidence_kind == 'raw':
                expected_sources.append(SourceRef(sha256(canonical(event.identity.record())), event.sha256))
                continue
            if not event.identity.record_id.startswith('cached-'):
                raise NativeExecutionError('unregistered_model_note_source')
            child_id = event.identity.record_id[len('cached-'):]
            child = child_by_id.get(child_id)
            entry = c.cache._entries.get(child_id)
            if (child is None or entry is None or entry.candidate is not child or
                    event.messages != (Message('user', (TextPart(child.text),)),)):
                raise NativeExecutionError('cached_note_source_lineage_mismatch')
            expected_sources.extend(child.sources)
            used_cached_children.add(child_id)
        validate_sources(tuple(expected_sources))
        if tuple(expected_sources) != sources:
            raise NativeExecutionError('candidate_source_coverage_mismatch')
        for child in resolved_children:
            if child.candidate_id not in used_cached_children and child.candidate_id not in self._candidates:
                raise NativeExecutionError('unused_inherited_cache_child')
        candidate = c.candidate_type(uuid.uuid4().hex, text, sources, policy,
            selection_digest, normalization_digest, tuple(requests), tuple(child_ids), completion, c._owner)
        c.cache._register(candidate)
        self._candidates[candidate.candidate_id] = candidate
        return candidate

    async def commit_context(self, candidates, selected_sources, *, action_fits, action_request,
                             replaced_history_bytes, replacement_history_bytes):
        self.check_fresh()
        validate_sources(selected_sources)
        if (type(candidates) is not tuple or not 1 <= len(candidates) <= 7 or self._context_committed
                or len({x.candidate_id for x in candidates}) != len(candidates)
                or action_fits is not True or type(replaced_history_bytes) is not int
                or type(replacement_history_bytes) is not int
                or not 0 <= replacement_history_bytes < replaced_history_bytes):
            raise NativeExecutionError('invalid_context_candidate_transaction')
        c, ledger = self.coordinator, self.coordinator.ledger
        for candidate in candidates:
            c.cache._check(candidate)
            if (self._candidates.get(candidate.candidate_id) is not candidate
                    or not ordered_subset(candidate.sources, selected_sources)):
                raise NativeExecutionError('candidate_selection_mismatch')
        from ..native_rendering import (NativePreparedRequest, NativeActionBinding,
            NativePurposeCompiler, validate_prepared_request)
        from ..types import canonical, Message, TextPart
        from .types import SourceRef
        if type(action_request) is not NativePreparedRequest or action_request.purpose not in ('action','action_tool_followup'):
            raise NativeExecutionError('final_action_request_required')
        self._validate_owned_prepared(action_request)
        binding = action_request.action_binding
        if (type(binding) is not NativeActionBinding or action_request.public_agent_alias != self.scope.agent_id
                or binding.context.current.scope != self.scope or binding.context.current.attempt_id != self.attempt_id):
            raise NativeExecutionError('final_action_context_binding_mismatch')
        for candidate in candidates:
            source_request = candidate.completion.prepared
            source_context = source_request.coverage.context
            if (binding.context.current != source_context.current or binding.context.pins != source_context.pins
                    or binding.context.tools != source_context.tools
                    or action_request.context_policy != source_request.context_policy
                    or action_request.native_policy != source_request.native_policy):
                raise NativeExecutionError('final_action_protected_context_changed')
        compiler = NativePurposeCompiler(action_request.context_policy, action_request.native_policy)
        if (replaced_history_bytes != binding.plan.raw_history_bytes or
                replacement_history_bytes != compiler.replacement_history_bytes(binding.notes)):
            raise NativeExecutionError('context_replacement_measurement_mismatch')
        expected_sources = []
        for event in binding.raw_history.events:
            if event.evidence_kind == 'raw':
                expected_sources.append(SourceRef(sha256(canonical(event.identity.record())),event.sha256))
            else:
                child_id = event.identity.record_id.removeprefix('cached-')
                entry = c.cache._entries.get(child_id)
                if (not event.identity.record_id.startswith('cached-') or entry is None
                        or entry.policy != candidates[-1].policy
                        or event.messages != (Message('user',(TextPart(entry.text),)),)):
                    raise NativeExecutionError('final_action_cached_source_mismatch')
                expected_sources.extend(entry.sources)
        if tuple(expected_sources) != selected_sources:
            raise NativeExecutionError('final_action_selected_source_mismatch')
        # At most seven candidates. Match exact certified note outputs to a
        # complete nonoverlapping ordered cover, never by substring/prose labels.
        def match_notes(index, offset, used):
            if index == len(binding.notes):
                return () if offset == len(selected_sources) else None
            for candidate in candidates:
                if candidate.candidate_id in used or candidate.text != binding.notes[index]:
                    continue
                count = len(candidate.sources)
                if candidate.sources != selected_sources[offset:offset+count]:
                    continue
                result = match_notes(index+1,offset+count,used | {candidate.candidate_id})
                if result is not None:
                    return (candidate.candidate_id,) + result
            return None
        action_candidates = match_notes(0,0,set())
        if action_candidates is None:
            raise NativeExecutionError('final_action_note_candidate_mismatch')
        self.check_fresh()
        await self._ensure_started()
        transaction_id = uuid.uuid4().hex
        ledger.own_loop()
        async with ledger.lock:
            self.check_fresh()
            if c._revisions.get(self.scope.agent_id, 0) != self._base_revision:
                raise NativeExecutionError('context_revision_conflict')
            records = []
            for candidate in candidates:
                links = tuple(c._completed[r].settlement_record for r in candidate.request_ids)
                record = ledger.journal.append('candidate', candidate.candidate_id,
                    candidate.record(), **self.context(), links=links,
                    files=(('summary.txt', candidate.text.encode('utf8')),))
                self.check_fresh()
                records.append(record)
            durable = ledger.journal.append('candidate_durable', transaction_id,
                {'transaction_id': transaction_id, 'candidate_ids': [x.candidate_id for x in candidates],
                 'base_revision': self._base_revision, 'replaced_history_bytes': replaced_history_bytes,
                 'replacement_history_bytes': replacement_history_bytes,
                 'action_request_sha256': action_request.sha256, 'action_binding_sha256': binding.fingerprint,
                 'action_candidate_ids': list(action_candidates), **self.stamp()},
                **self.context(), links=tuple(records),
                files=(('action-preview.bin',action_request.payload),('action-binding.json',bounded_json(binding.record()))))
            self.check_fresh()
            # Checked RAM revision transition: no await or I/O intervenes.
            revision = self._base_revision + 1
            c._revisions[self.scope.agent_id] = revision
            try:
                activation = ledger.journal.append('activation', transaction_id,
                    {'transaction_id': transaction_id, 'base_revision': self._base_revision,
                     'revision': revision, **self.stamp()}, **self.context(), links=(durable,))
                self.check_fresh()
                settled = ledger.journal.append('context_settled', transaction_id,
                    {'transaction_id': transaction_id, 'revision': revision, **self.stamp()},
                    **self.context(), links=(activation,))
                self.check_fresh()
            except BaseException:
                # No tentative entry is ever eligible, even if files survived.
                self.retire('context_activation_unconfirmed')
                raise
            c.cache._activate(candidates, transaction_id, revision, activation, settled)
            self._context_committed = True
            self._base_revision = revision
            return tuple(c.cache._entries[x.candidate_id] for x in candidates)

    async def audit_tool(self, stage, call_id, name, arguments_json, *, result=None, result_ref=None, uncertain=False):
        self.check_fresh()
        if not self.coordinator.clock_policy.is_strict:
            await self._ensure_started()
        if stage not in ('started', 'settled', 'intent', 'result'):
            raise NativeExecutionError('invalid_tool_audit_stage')
        start = stage in ('started', 'intent')
        if (start and call_id in self._tools or not start and
                self._tools.get(call_id) != ('started', name, arguments_json)):
            raise NativeExecutionError('tool_effect_repeated_or_unstarted')
        if any(type(value) is not str for value in (call_id, name, arguments_json)) or type(uncertain) is not bool:
            raise NativeExecutionError('invalid_tool_audit')
        # Host image results can be larger than metadata. Preserve the complete
        # typed result as a bounded blob, never truncate it to fit the journal.
        from ...numeric_json import measure as measure_json
        from ..types import canonical
        result_files = ()
        result_digest = None
        if result is not None:
            measure_json(result, max_bytes=16 * 1024 * 1024, max_nodes=1048576)
            result_bytes = canonical(result)
            if len(result_bytes) > 16 * 1024 * 1024:
                raise NativeExecutionError('host_tool_audit_bytes')
            result_digest = sha256(result_bytes)
            result_files = (('tool-result.json', result_bytes),)
        record = await self.coordinator.ledger.append('tool_started' if start else 'tool_settled', call_id,
            {'call_id': call_id, 'name': name, 'arguments_json': arguments_json,
             'result_sha256': result_digest, 'result_ref': result_ref, 'uncertain': uncertain, **self.stamp()},
            check=self.check_fresh, **self.context(), files=result_files)
        self._tools[call_id] = ('started' if start else 'settled', name, arguments_json)
        if uncertain:
            self.coordinator.ledger.block('host_tool_effect_uncertain')
            self.retire('host_tool_effect_uncertain')
        return record

    def check_return(self):
        """Final no-I/O fence after the separately durable decision settlement."""
        c = self.coordinator
        c.ledger.healthy()
        if (not self.finished or getattr(self, '_settlement_status', None) != 'completed'
                or self.retired or c._epochs.get(self.scope.agent_id) != self.epoch
                or self.invocation.clock_domain_id != c.clock_domain_id):
            raise NativeExecutionError('decision_return_not_confirmed')
        now = c.now()
        if now >= self.invocation.deadline:
            self.retired = True
            self._clear_owned_history()
            raise NativeExecutionError('decision_deadline')
        final_call = getattr(self, '_returned_action_call', None)
        if final_call is None or self._calls.get(final_call.request_id) is not final_call:
            raise NativeExecutionError('decision_return_not_confirmed')
        if now >= self._call_deadlines[final_call.request_id]:
            self.retire('completion_deadline')
            raise NativeExecutionError('completion_deadline')
        task = asyncio.current_task() if _running_loop() else None
        if task is not None and task.cancelling():
            raise asyncio.CancelledError
        return True

    async def settle_decision(self, status, *, action_sha256=None, failure_code=None):
        try:
            return await self._settle_decision(status, action_sha256=action_sha256, failure_code=failure_code)
        finally:
            self._clear_owned_history()

    async def _settle_decision(self, status, *, action_sha256=None, failure_code=None):
        if status not in ('completed', 'failed', 'cancelled'):
            raise NativeExecutionError('invalid_decision_settlement')
        if self.finished:
            raise NativeExecutionError('decision_already_settled')
        terminal = getattr(self, '_negative_terminal_record', None)
        if terminal is not None and status in ('failed', 'cancelled'):
            # A confirmed owned negative observation already durably retired
            # this decision. Consume that exact terminal fact once; do not
            # append a second post-terminal decision_settled or pretend this
            # return is a newly persisted settlement. Unknown/late archival
            # never installs this in-memory handle.
            value = terminal.record()
            if (not any(record is terminal for record in self.coordinator.ledger.journal.records)
                    or terminal.kind != 'retired' or value['scope'] != self.scope.record()
                    or value['attempt_id'] != self.attempt_id
                    or value['decision_id'] != self.invocation.decision_id):
                raise NativeExecutionError('negative_terminal_record_mismatch')
            self.finished = True
            self._settlement_status = status
            return terminal
        if status == 'completed':
            self.check_fresh()
            check_digest(action_sha256)
            from ...model_protocol import parse_native_response
            from ..types import canonical
            action_calls = [call for call in self._calls.values()
                if call.prepared.purpose in ('action', 'action_tool_followup')]
            if not action_calls:
                raise NativeExecutionError('final_action_completion_required')
            last = action_calls[-1]
            self.check_call(last)
            parsed = parse_native_response(last.raw, last.prepared.purpose,
                allowed_tools=tuple(tool.name for tool in last.prepared.envelope.tools))
            if parsed.kind != 'action' or sha256(canonical(parsed.action)) != action_sha256:
                raise NativeExecutionError('final_action_digest_mismatch')
            if any(state[0] != 'settled' for state in self._tools.values()):
                raise NativeExecutionError('host_tool_effect_unsettled')
            self.check_call(last)
        links = () if status != 'completed' else (last.completion_record, last.settlement_record)
        record = await self.coordinator.ledger.append('decision_settled', self.invocation.decision_id,
            {'status': status, 'action_sha256': action_sha256, 'failure_code': failure_code,
             'context_revision': self._base_revision, **self.stamp()},
            check=(lambda: self.check_call(last)) if status == 'completed' else None, **self.context(), links=links)
        if status == 'completed':
            self.check_call(last)
            self._returned_action_call = last
        self.finished = True
        self._settlement_status = status
        return record


def _running_loop():
    try:
        asyncio.get_running_loop()
        return True
    except RuntimeError:
        return False


class SyntheticNativeContextRunCoordinator(NativeContextRunCoordinator):
    """Local protocol tests only. Never emits or accepts native evidence."""
    from .ledger import SyntheticNativeRunLedger as ledger_type
    from .cache import SyntheticNativeContextCache as cache_type
    from .cache import SyntheticNativeSummaryCandidate as candidate_type
    from .types import SyntheticNativeCompletedCall as completed_type
    origin = 'synthetic_native_test'
