"""One-loop, private durable local MOCK execution; no live adapter/action path."""
from __future__ import annotations

import asyncio
import inspect
import math
import time
import uuid

from ..summary_rendering import (MockExecutionPlan, MockRawFit, finalize_action_preview,
    materialize_merge, recheck_leaf, validate_mock_execution_plan)
from ..types import CapacityError, ContextError, Scope, canonical, digest, identifier, utf8
from ...providers import BudgetExhausted
from .budget import BudgetConfig, DurableRunLedger, RunJournalBinding
from .journal import JournalError
from .types import (AlreadyAttempted, DecisionLease, MockCallOptions, MockCompletedReference,
    MockCompletion, MockExecutionError, MockExecutionPolicy, MockExecutionResult,
    MockOutputError, MockReceipt, MockSummaryArtifact, parse_mock_summary)


class MockExecutionCoordinator:
    """One trusted run binding, one owning loop; separate lanes may await together.

    A new filesystem root is not detected as the same run. The trusted owner must
    retain one binding. There is no live restart, takeover or OS-global registry.
    """
    def __init__(self, ledger, *, clock, clock_domain, execution_policy):
        if not callable(clock) or type(execution_policy) is not MockExecutionPolicy:
            raise ContextError("invalid local mock clock or execution policy")
        identifier(clock_domain)
        self.ledger = ledger
        self.clock = clock
        self.clock_domain = clock_domain
        self.execution_policy = execution_policy
        self._loop = None
        self._lanes = {}
        self._retired_tasks = set()
        self._last_clock = None

    @classmethod
    def create_new(cls, trusted_run_journal_binding: RunJournalBinding,
                   budget_config: BudgetConfig | None = None, *, clock=time.monotonic,
                   clock_domain: str | None = None,
                   execution_policy: MockExecutionPolicy = MockExecutionPolicy()):
        domain = clock_domain or "local-monotonic-" + uuid.uuid4().hex
        identifier(domain)
        if not callable(clock) or type(execution_policy) is not MockExecutionPolicy:
            raise ContextError("invalid local mock clock or execution policy")
        ledger = DurableRunLedger.create_new(trusted_run_journal_binding, budget_config,
                                             clock_domain_id=domain)
        return cls(ledger, clock=clock, clock_domain=domain, execution_policy=execution_policy)

    def _own_loop(self):
        current = asyncio.get_running_loop()
        if self._loop is None:
            self._loop = current
        elif self._loop is not current:
            raise MockExecutionError("owning_event_loop_mismatch")

    def now(self):
        value = self.clock()
        if type(value) not in (int, float) or not math.isfinite(value):
            self.ledger.block("invalid_clock")
            raise MockExecutionError("invalid_clock")
        if self._last_clock is not None and value < self._last_clock:
            self.ledger.block("nonmonotonic_clock")
            raise MockExecutionError("nonmonotonic_clock")
        self._last_clock = value
        return value

    def open_lane(self, scope: Scope, private_audit_workspace):
        if type(scope) is not Scope:
            raise ContextError("typed lane scope required")
        if scope.agent_id in self._lanes:
            lane = self._lanes[scope.agent_id]
            if lane.scope != scope or lane.workspace is not private_audit_workspace:
                raise MockExecutionError("lane_binding_conflict")
            return lane
        journal = self.ledger.open_lane(scope, private_audit_workspace)
        lane = MockExecutionSession(self, scope, private_audit_workspace, journal)
        self._lanes[scope.agent_id] = lane
        return lane

    @property
    def pending_retired_callbacks(self):
        return len(self._retired_tasks)

    async def drain_retired(self):
        """Bounded observation/cleanup only; does not resume any retired work."""
        self._own_loop()
        tasks = tuple(self._retired_tasks)
        if tasks:
            await asyncio.wait(tasks, timeout=self.execution_policy.cancellation_grace_seconds)
        return self.pending_retired_callbacks


class MockExecutionSession:
    def __init__(self, coordinator, scope, workspace, journal):
        self.coordinator = coordinator
        self.scope = scope
        self.workspace = workspace
        self.journal = journal
        self.revision = 0
        self.retirement_generation = 0
        self._active_artifact = None
        self._running = False
        self._attempts = {}
        self._decision_names = {}
        self._child = None
        self._pending = None
        self._pending_request = None
        self._last_record = None
        self._receipts = []
        self._settlements = []
        self._admissions = []

    def retire(self):
        """Trusted loop-local retirement; cannot physically stop arbitrary Python."""
        self.coordinator._own_loop()
        self.retirement_generation += 1
        self._active_artifact = None
        if self._child is not None and not self._child.done():
            self._child.cancel()

    def _fresh(self, lease, *, revision=None):
        self.coordinator._own_loop()
        if lease.clock_domain != self.coordinator.clock_domain:
            raise MockExecutionError("clock_domain_mismatch")
        if self.retirement_generation != lease.retirement_generation:
            raise MockExecutionError("retired_generation")
        if self.revision != (lease.base_revision if revision is None else revision):
            raise MockExecutionError("stale_revision")
        if self.coordinator.now() >= lease.deadline:
            raise MockExecutionError("deadline_expired")
        if self.coordinator.ledger.blocked:
            raise MockExecutionError("coordinator_blocked")
        task = asyncio.current_task()
        if task is not None and task.cancelling():
            raise asyncio.CancelledError()

    def _append(self, kind, identity, details, lease, *, links=(), files=(), fresh=True, revision=None):
        record = self.journal.append(kind, identity, {"details": details,
            "links": [r.link() for r in links]}, attempt_id=lease.attempt_id,
            decision_id=lease.decision_id, files=files)
        self._last_record = record
        if fresh:
            self._fresh(lease, revision=revision)
        return record

    async def execute(self, compiled, injected_model, decision_lease: DecisionLease):
        """One-shot decision. RawFit is explicitly not an executable summary plan."""
        self.coordinator._own_loop()
        if type(compiled) is MockRawFit:
            raise MockExecutionError("raw_fit_is_unexecuted_preview")
        if type(compiled) is not MockExecutionPlan or type(decision_lease) is not DecisionLease:
            raise ContextError("typed compiled plan and local decision lease required")
        if not callable(injected_model):
            raise ContextError("trusted asynchronous local mock required")
        lease, plan = decision_lease, compiled
        if (lease.scope != self.scope or plan.context.history.scope != self.scope
                or lease.attempt_id != plan.context.current.attempt_id):
            raise MockExecutionError("decision_scope_mismatch")
        old = self._attempts.get(lease.identity)
        named_identity = self._decision_names.get((lease.attempt_id, lease.decision_id))
        if named_identity is not None and named_identity != lease.identity:
            raise MockExecutionError("decision_binding_conflict")
        identity_record = canonical({"lease": lease.record(), "plan_id": plan.plan_id,
                                     "execution_policy": self.coordinator.execution_policy.record()})
        if old is not None:
            if old[0] != identity_record:
                raise MockExecutionError("decision_binding_conflict")
            if old[1] is not None:
                return MockCompletedReference(plan.plan_id, lease.identity, old[1])
            raise AlreadyAttempted()
        if self._running:
            raise MockExecutionError("lane_busy")
        self._fresh(lease)
        # Rebuild actual local envelopes and full selection closure before any
        # durable start/admission, not a stale old abstract leaf certificate.
        validate_mock_execution_plan(plan)
        self._fresh(lease)
        budget_snapshot = self.coordinator.ledger.snapshot()
        if plan.policy.summary_output.output_token_reserve > budget_snapshot["max_output_tokens_per_call"]:
            raise MockExecutionError("output_reserve_exceeds_budget")
        if plan.summary_calls > budget_snapshot["remaining_calls"]:
            raise MockExecutionError("summary_run_call_allowance")
        self._attempts[lease.identity] = (identity_record, None)
        self._decision_names[(lease.attempt_id, lease.decision_id)] = lease.identity
        self._running = True
        self._receipts, self._settlements, self._admissions = [], [], []
        self._pending = self._pending_request = self._child = self._last_record = None
        activated_revision = None
        try:
            started = self._append("decision_started", lease.identity,
                {"decision_identity": lease.identity, "plan_id": plan.plan_id,
                 "lease": lease.record(), "execution_policy": self.coordinator.execution_policy.record(),
                 "checked_at": self.coordinator.now()}, lease)
            manifest = self._append("compiled_plan", lease.identity,
                {"decision_identity": lease.identity, "plan_id": plan.plan_id,
                 "fingerprint_sha256": digest(utf8(plan.fingerprint_json)), "summary_calls": plan.summary_calls},
                lease, links=(started,), files=(("fingerprint.json", utf8(plan.fingerprint_json)),
                                                ("manifest.json", utf8(plan.audit_manifest_json))))
            notes, validations = [], []
            for leaf in plan.leaves:
                self._fresh(lease)
                request = recheck_leaf(plan, leaf.index)
                self._fresh(lease)
                note, validation = await self._call(plan, request, injected_model, lease,
                    leaf.index, (leaf.index,), (manifest,), leaf.audit_manifest_json)
                notes.append(note)
                validations.append(validation)
            if plan.merge is not None:
                self._fresh(lease)
                request = materialize_merge(plan, tuple(notes))
                self._fresh(lease)
                note, validation = await self._call(plan, request, injected_model, lease,
                    len(plan.leaves), tuple(range(len(plan.leaves))), tuple(validations), None)
                validations.append(validation)
            else:
                note = notes[0]
            self._fresh(lease)
            preview = finalize_action_preview(plan, note)
            self._fresh(lease)
            note_sha = digest(utf8(note))
            candidate = self._append("candidate", lease.identity,
                {"decision_identity": lease.identity, "plan_id": plan.plan_id,
                 "note_sha256": note_sha, "base_revision": lease.base_revision,
                 "admission_ids": [a.request_id for a in self._admissions],
                 "replaced_history_bytes": preview.replaced_history_bytes,
                 "replacement_history_bytes": preview.replacement_history_bytes}, lease,
                links=tuple(validations), files=(("summary.txt", utf8(note)),))
            durable = self._append("candidate_durable", lease.identity,
                {"decision_identity": lease.identity, "plan_id": plan.plan_id,
                 "candidate_record_id": candidate.record_id, "checked_at": self.coordinator.now(),
                 "clock_domain": self.coordinator.clock_domain}, lease, links=(candidate,))
            # No await or I/O between this freshness check and pointer transition.
            self._fresh(lease)
            checked_at = self.coordinator.now()
            if checked_at >= lease.deadline:
                raise MockExecutionError("deadline_expired")
            activated_revision = lease.base_revision + 1
            artifact = MockSummaryArtifact(note, note_sha, plan.plan_id, lease.identity, activated_revision)
            self.revision = activated_revision
            self._active_artifact = artifact
            activation = self._append("activation", lease.identity,
                {"decision_identity": lease.identity, "plan_id": plan.plan_id,
                 "note_sha256": note_sha, "revision": activated_revision, "checked_at": checked_at,
                 "clock_domain": self.coordinator.clock_domain,
                 "retirement_generation": self.retirement_generation, "base_revision": lease.base_revision,
                 "admission_ids": [a.request_id for a in self._admissions]}, lease,
                links=(candidate, durable), revision=activated_revision)
            settled = self._append("decision_settled", lease.identity,
                {"decision_identity": lease.identity, "plan_id": plan.plan_id,
                 "revision": activated_revision, "checked_at": self.coordinator.now(),
                 "clock_domain": self.coordinator.clock_domain,
                 "retirement_generation": self.retirement_generation,
                 "admission_ids": [a.request_id for a in self._admissions]}, lease,
                links=(activation, *self._settlements), revision=activated_revision)
            result = MockExecutionResult("completed", "mock_computation_completed", plan.plan_id,
                                         lease.identity, artifact, tuple(self._receipts))
            self._fresh(lease, revision=activated_revision)
            self._attempts[lease.identity] = (identity_record, settled.record_id)
            return result
        except asyncio.CancelledError:
            await self._finish_failure(plan, lease, "parent_cancelled", activated_revision, cancelled=True)
            raise
        except Exception as error:
            code = _safe_error_code(error)
            return await self._finish_failure(plan, lease, code, activated_revision)
        finally:
            self._running = False

    async def _call(self, plan, request, model, lease, ordinal, leaf_indices, links, audit_manifest):
        self._fresh(lease)
        if ordinal >= plan.summary_calls:
            raise MockExecutionError("summary_call_limit")
        request_id = digest(canonical({"decision": lease.identity, "ordinal": ordinal}))
        files = (("request.bin", request.payload),)
        if audit_manifest is not None:
            files += (("source_manifest.json", utf8(audit_manifest)),)
        prepared = self._append("prepared_request", request_id,
            {"request_id": request_id, "plan_id": plan.plan_id, "purpose": request.purpose,
             "body_sha256": request.sha256, "ordinal": ordinal}, lease, links=links, files=files)
        admission = await self.coordinator.ledger.admit(self.journal, prepared,
                                      output_reserve=request.measurement.output_token_reserve)
        self._pending, self._pending_request = admission, request
        self._admissions.append(admission)
        self._fresh(lease)
        started_at = self.coordinator.now()
        completion_deadline = min(lease.deadline, started_at + lease.per_completion_ceiling)
        intent = self._append("callback_entry", request_id + "-intent",
            {"request_id": request_id, "stage": "intent", "checked_at": self.coordinator.now(),
             "clock_domain": self.coordinator.clock_domain, "completion_deadline": completion_deadline},
            lease, links=(admission.record,))
        timeout = completion_deadline - self.coordinator.now()
        if timeout <= 0:
            raise MockExecutionError("completion_timeout")
        options = MockCallOptions(request.purpose, request.measurement.output_token_reserve, timeout,
            plan.render_policy.max_raw_response_bytes, plan.policy.summary_output.max_chars,
            plan.policy.summary_output.max_utf8_bytes)
        boundary = {}

        async def invoke():
            self._fresh(lease)
            entered = self._append("callback_entry", request_id + "-entered",
                {"request_id": request_id, "stage": "entered", "checked_at": self.coordinator.now(),
                 "clock_domain": self.coordinator.clock_domain, "completion_deadline": completion_deadline},
                lease, links=(admission.record, intent))
            boundary["entered"] = entered
            if self.coordinator.now() >= completion_deadline:
                raise MockExecutionError("completion_timeout")
            try:
                outcome = model(request.payload, options)
            except Exception:
                raise MockExecutionError("callback_failed") from None
            if not inspect.isawaitable(outcome):
                raise MockExecutionError("callback_must_be_async")
            try:
                return await outcome
            except asyncio.CancelledError:
                raise
            except Exception:
                # A trusted callback still does not choose public diagnostic
                # codes or smuggle response/path data through exception fields.
                raise MockExecutionError("callback_failed") from None

        child = asyncio.create_task(invoke(), name="context-local-mock")
        self._child = child
        done, _ = await asyncio.wait((child,), timeout=timeout)
        if not done:
            raise MockExecutionError("completion_timeout")
        if child.cancelled():
            raise MockExecutionError("callback_cancelled")
        completion = child.result()
        self._child = None
        if type(completion) is not MockCompletion:
            raise MockExecutionError("invalid_completion_type")
        if len(completion.raw_response) > plan.render_policy.max_raw_response_bytes:
            self._append("rejected_completion", request_id,
                _rejected_details(completion, request_id, plan.render_policy.max_raw_response_bytes),
                lease, links=(admission.record, boundary["entered"]), fresh=False)
            settlement = await self.coordinator.ledger.settle(admission, status="failed",
                usage=None if completion.usage is None else completion.usage.record(),
                code="raw_response_bytes")
            self._settlements.append(settlement)
            self._pending = self._pending_request = None
            raise MockExecutionError("raw_response_bytes")
        # Raw bytes survive parse errors/late return. Audit I/O and settlement may
        # finish after expiry, but never authorize another callback or activation.
        raw = self._append("completion", request_id,
            {"request_id": request_id, "body_sha256": digest(completion.raw_response),
             "finish_reason": completion.finish_reason,
             "usage": None if completion.usage is None else completion.usage.record()}, lease,
            links=(admission.record, boundary["entered"]),
            files=(("response.bin", completion.raw_response),
                   ("diagnostics.json", _completion_metadata(completion))), fresh=False)
        settlement = await self.coordinator.ledger.settle(admission, status="completed",
            usage=None if completion.usage is None else completion.usage.record(), completion=raw)
        self._settlements.append(settlement)
        self._pending = self._pending_request = None
        self._fresh(lease)
        # asyncio timers cannot preempt synchronous callback/fsync work. The
        # coordinator's own clock must also enforce the completion ceiling.
        if self.coordinator.now() >= completion_deadline:
            raise MockExecutionError("completion_timeout")
        note = parse_mock_summary(completion, plan.render_policy, plan.policy.summary_output)
        self._fresh(lease)
        if self.coordinator.now() >= completion_deadline:
            raise MockExecutionError("completion_timeout")
        receipt = MockReceipt(request_id, request.sha256, digest(completion.raw_response),
                              request.purpose, leaf_indices, digest(utf8(note)))
        validation = self._append("summary_validation", request_id,
            {"request_id": request_id, "plan_id": plan.plan_id, "note_sha256": receipt.note_sha256,
             "purpose": request.purpose, "leaf_indices": list(leaf_indices),
             "receipt": receipt.record(), "checked_at": self.coordinator.now()}, lease,
            links=(raw, admission.record), files=(("summary.txt", utf8(note)),))
        if self.coordinator.now() >= completion_deadline:
            raise MockExecutionError("completion_timeout")
        self._receipts.append(receipt)
        return note, validation

    async def _finish_failure(self, plan, lease, code, activated_revision, *, cancelled=False):
        # Generation retirement precedes cancellation. Detached children retain
        # only their own trusted Python capabilities, never executor authority.
        self.retirement_generation += 1
        self._active_artifact = None
        child, admission, request = self._child, self._pending, self._pending_request
        self._child = None
        if child is not None and not child.done():
            child.cancel()
        if child is not None:
            # Register audit-only retirement before ANY cleanup await. A second
            # parent cancellation must not strand a running untracked child.
            self._quarantine(child, admission, request, lease, plan.render_policy.max_raw_response_bytes)
        uncertain = False
        cleanup_cancelled = False
        if admission is not None:
            try:
                settled = await self.coordinator.ledger.settle(admission,
                    status="cancelled" if cancelled else "failed", uncertain=True, code=code)
                self._settlements.append(settled)
            except asyncio.CancelledError:
                uncertain = cleanup_cancelled = True
                self.coordinator.ledger.block("cleanup_cancelled")
            except Exception:
                uncertain = True
                self.coordinator.ledger.block("settlement_uncertain")
            self._pending = self._pending_request = None
        if child is not None and not cleanup_cancelled:
            try:
                await asyncio.wait((child,), timeout=self.coordinator.execution_policy.cancellation_grace_seconds)
            except asyncio.CancelledError:
                uncertain = cleanup_cancelled = True
                self.coordinator.ledger.block("cleanup_cancelled")
        try:
            self._append("retired", lease.identity,
                {"decision_identity": lease.identity, "plan_id": plan.plan_id, "code": code,
                 "checked_at": self.coordinator.now(), "clock_domain": self.coordinator.clock_domain,
                 "retirement_generation": self.retirement_generation,
                 "activation_revision": activated_revision, "lifecycle_uncertain": uncertain}, lease,
                links=(() if self._last_record is None else (self._last_record,)), fresh=False)
        except Exception:
            uncertain = True
            self.coordinator.ledger.block("lifecycle_uncertain")
        if cleanup_cancelled and not cancelled:
            raise asyncio.CancelledError()
        retired_codes = {"parent_cancelled", "callback_cancelled", "completion_timeout",
                         "deadline_expired", "retired_generation", "stale_revision"}
        return MockExecutionResult("retired" if code in retired_codes else "failed",
            "lifecycle_uncertain" if uncertain else code, plan.plan_id, lease.identity,
            receipts=tuple(self._receipts))

    def _quarantine(self, child, admission, request, lease, response_cap):
        coordinator, journal = self.coordinator, self.journal
        coordinator._retired_tasks.add(child)

        def finished(task):
            coordinator._retired_tasks.discard(task)
            try:
                if task.cancelled():
                    return
                output = task.result()  # retrieve errors; no unhandled-task warning
                if type(output) is not MockCompletion or admission is None:
                    return
                if len(output.raw_response) > response_cap:
                    journal.append("late_rejected_completion", admission.request_id,
                        {"details": _rejected_details(output, admission.request_id, response_cap),
                         "links": [admission.record.link()]}, attempt_id=lease.attempt_id,
                        decision_id=lease.decision_id)
                    return
                journal.append("late_completion", admission.request_id,
                    {"details": {"request_id": admission.request_id,
                                 "body_sha256": digest(output.raw_response),
                                 "finish_reason": output.finish_reason,
                                 "usage": None if output.usage is None else output.usage.record()},
                     "links": [admission.record.link()]}, attempt_id=lease.attempt_id,
                    decision_id=lease.decision_id,
                    files=(("response.bin", output.raw_response),
                           ("diagnostics.json", _completion_metadata(output))))
            except Exception:
                # Exception returned by the callback has already been settled
                # unknown; a storage error additionally blocks the coordinator.
                if not task.cancelled() and task.exception() is None:
                    coordinator.ledger.block("late_archive_uncertain")
        child.add_done_callback(finished)


def _completion_metadata(completion):
    return canonical({"origin": "local_mock", "diagnostics": completion.diagnostics,
                      "continuation_state": completion.continuation_state})


def _rejected_details(completion, request_id, response_cap):
    return {"request_id": request_id, "reason": "raw_response_bytes",
            "observed_bytes": len(completion.raw_response), "cap_bytes": response_cap,
            "usage": None if completion.usage is None else completion.usage.record(),
            "finish_reason": completion.finish_reason, "raw_body_retained": False,
            "full_body_hash": "not_computed"}


_OWNED_FAILURE_CODES = frozenset({
    "callback_cancelled", "callback_failed", "callback_must_be_async", "clock_domain_mismatch",
    "completion_timeout", "coordinator_blocked", "deadline_expired", "decision_binding_conflict",
    "decision_scope_mismatch", "invalid_clock", "invalid_completion_type", "lane_binding_conflict",
    "lane_busy", "nonmonotonic_clock", "output_reserve_exceeds_budget", "owning_event_loop_mismatch",
    "raw_fit_is_unexecuted_preview", "raw_response_bytes", "retired_generation", "stale_revision",
    "summary_call_limit", "summary_run_call_allowance", "continuation_unsupported", "output_truncated",
    "unknown_finish_reason", "invalid_response_unicode", "duplicate_response_key", "nonfinite_response_json",
    "invalid_response_json", "invalid_summary_schema", "empty_summary", "summary_characters",
    "summary_utf8_bytes", "response_json_depth", "response_json_nodes", "final_action_capacity",
    "merge_capacity", "local_request_bytes", "metadata_limit", "nonshrinking_summary",
    "protected_current_overflow", "resource_limit", "summary_output_bounds", "summary_request_capacity",
    "summary_unavailable", "unsupported_encoding", "unsupported_images", "indivisible_overflow",
    "planning_failure", "source_leaf_limit", "uncertain_prior_request", "call_budget_exhausted",
    "reported_token_stop_reached", "request_already_admitted", "request_already_settled",
    "journal_write_uncertain", "immutable_journal_conflict", "bound_workspace_mismatch",
})


def _safe_error_code(error):
    if type(error) not in (MockExecutionError, MockOutputError, CapacityError, JournalError, BudgetExhausted):
        return "mock_execution_failed"
    code = error.code
    return code if type(code) is str and code in _OWNED_FAILURE_CODES else "mock_execution_failed"
