# SPDX-License-Identifier: Apache-2.0
"""Exactly one native RequestBudget projection and one durable ordering lock.

Ordering follows the reviewed G3 algorithm; no mock types or private imports.
The native unit is a logical admitted request, not hidden model inference turns.
"""
from __future__ import annotations

import asyncio
from dataclasses import dataclass, field
import uuid

from ...providers import RequestBudget, BudgetExhausted
from .journal import NativeJournal, RunJournalBinding, bounded_json, sha256, read_private_records
from .types import NativeExecutionError, PURPOSES


@dataclass(frozen=True, slots=True)
class BudgetConfig:
    max_calls: int
    max_output_tokens_per_call: int = 4096
    per_lane_max_calls: int | None = None
    max_reported_total_tokens: int | None = None
    stop_on_uncertain: bool = True

    def __post_init__(self):
        self.new_budget()
        if self.per_lane_max_calls is None:
            object.__setattr__(self, 'per_lane_max_calls', self.max_calls)
        if type(self.per_lane_max_calls) is not int or not 1 <= self.per_lane_max_calls <= 100000:
            raise NativeExecutionError('invalid_lane_cap')

    def record(self):
        return {name: getattr(self, name) for name in self.__dataclass_fields__}

    @property
    def digest(self):
        return sha256(bounded_json(self.record()))

    def new_budget(self):
        return RequestBudget(max_calls=self.max_calls,
            max_output_tokens_per_call=self.max_output_tokens_per_call,
            max_reported_total_tokens=self.max_reported_total_tokens,
            stop_on_uncertain=self.stop_on_uncertain)


@dataclass(frozen=True, slots=True)
class Admission:
    number: int
    request_id: str
    prepared: object = field(repr=False, compare=False)
    prepared_record: object = field(repr=False, compare=False)
    record: object = field(repr=False, compare=False)
    scope: object
    attempt_id: str
    decision_id: str


class NativeRunLedger:
    journal_type = NativeJournal
    def __init__(self):
        raise TypeError('use create_new')

    @classmethod
    def create_new(cls, binding, *, clock_domain_id):
        if type(binding) is not RunJournalBinding:
            raise NativeExecutionError('run_journal_binding_required')
        from ..native_config import execution_reservation_for_clock
        if execution_reservation_for_clock(binding.clock_policy) is not None and cls is not SyntheticNativeRunLedger:
            raise NativeExecutionError('reserved_game_native_ledger_forbidden')
        workspace = binding.validate()
        if workspace.read_only or workspace.describe()['record_count']:
            raise NativeExecutionError('existing_journal_read_only')
        self = object.__new__(cls)
        self.binding = binding
        self.config = binding.budget_config
        self.coordinator_id = uuid.uuid4().hex
        self.clock_domain_id = clock_domain_id
        self._budget = self.config.new_budget()
        self.lock = asyncio.Lock()
        self._loop = None
        self._blocked = None
        self.admissions, self.settlements = {}, {}
        self._lane_counts = {}
        self.journal = cls.journal_type(workspace, coordinator_id=self.coordinator_id,
            clock_domain_id=clock_domain_id, on_failure=self.block, clock_policy=binding.clock_policy)
        claim = {'run_id': binding.run_id, 'budget_policy': self.config.record(),
                 'policy_digest': binding.policy_digest}
        if not binding.clock_policy.is_strict:
            claim['clock_policy'] = binding.clock_policy.record()
        self.journal.append('coordinator_claim', self.coordinator_id, claim)
        return self

    def own_loop(self):
        loop = asyncio.get_running_loop()
        if self._loop is None:
            self._loop = loop
        elif self._loop is not loop:
            raise NativeExecutionError('coordinator_event_loop_mismatch')
        self.binding.validate()

    def block(self, reason):
        if self._blocked is None:
            self._blocked = reason

    @property
    def blocked(self):
        return self._blocked is not None

    @property
    def block_reason(self):
        return self._blocked

    def healthy(self):
        self.binding.validate()
        if self.blocked:
            raise NativeExecutionError(self.block_reason)

    def snapshot(self):
        result = self._budget.snapshot()
        result.update(blocked=self.blocked, block_reason=self.block_reason,
            remaining_calls=max(0, self.config.max_calls - result['attempts']),
            per_lane_max_calls=self.config.per_lane_max_calls,
            lane_attempts=dict(self._lane_counts))
        return result

    def preflight_graph(self, agent_id, calls):
        self.healthy()
        if type(calls) is not int or calls < 1:
            raise NativeExecutionError('invalid_graph_headroom')
        snapshot = self.snapshot()
        if snapshot['stop_on_uncertain'] and snapshot['uncertain']:
            raise BudgetExhausted('uncertain_prior_request')
        if (snapshot['remaining_calls'] < calls or
                self.config.per_lane_max_calls - self._lane_counts.get(agent_id, 0) < calls):
            raise BudgetExhausted('insufficient_graph_headroom')
        stop = snapshot['max_reported_total_tokens']
        if stop is not None and snapshot['reported_total_tokens'] >= stop:
            raise BudgetExhausted('reported_token_stop_reached')

    async def append(self, kind, identity, details, *, check=None, **kwargs):
        self.own_loop()
        async with self.lock:
            self.healthy()
            if check:
                check()
            record = self.journal.append(kind, identity, details, **kwargs)
            if check:
                check()
            return record

    async def admit(self, prepared, *, scope, attempt_id, decision_id, output_reserve, check):
        self.own_loop()
        # Output planning mismatch is known unsent, before RequestBudget.reserve.
        if (type(output_reserve) is not int or output_reserve < 1
                or output_reserve > self.config.max_output_tokens_per_call):
            raise NativeExecutionError('output_reserve_exceeds_budget')
        if prepared.purpose not in PURPOSES or sha256(prepared.payload) != prepared.sha256:
            raise NativeExecutionError('prepared_request_mismatch')
        async with self.lock:
            self.healthy()
            check()
            if prepared.request_id in self.admissions:
                raise NativeExecutionError('request_already_admitted')
            if self._lane_counts.get(scope.agent_id, 0) >= self.config.per_lane_max_calls:
                raise BudgetExhausted('lane_call_budget_exhausted')
            details = {'request_id': prepared.request_id, 'body_sha256': prepared.sha256,
                'manifest_sha256': prepared.delivery_plan.sha256, 'purpose': prepared.purpose,
                'incarnation': prepared.incarnation, 'output_reserve': output_reserve,
                'coverage_sha256': None if prepared.coverage is None else prepared.coverage.fingerprint}
            coverage_files = () if prepared.coverage is None else (('source-coverage.json', bounded_json(prepared.coverage.record())),)
            prep = self.journal.append('prepared_request', prepared.request_id, details,
                scope=scope, attempt_id=attempt_id, decision_id=decision_id,
                files=(('request.bin', prepared.payload), ('bootstrap.txt', prepared.bootstrap.encode('utf8')),
                       ('delivery-plan.json', prepared.delivery_plan.manifest_json)) + coverage_files)
            check()
            number = await self._budget.reserve(agent=scope.agent_id)
            self._lane_counts[scope.agent_id] = self._lane_counts.get(scope.agent_id, 0) + 1
            try:
                admission_record = self.journal.append('admission', prepared.request_id,
                    {**details, 'request_number': number, 'policy_digest': self.config.digest},
                    scope=scope, attempt_id=attempt_id, decision_id=decision_id, links=(prep,))
            except BaseException:
                self.block('admission_write_uncertain')
                # Projection stays consumed, with no refund or replay.
                await self._budget.settle(number, status='failed', uncertain=True,
                                          code='admission_write_uncertain')
                raise
            admission = Admission(number, prepared.request_id, prepared, prep, admission_record,
                                  scope, attempt_id, decision_id)
            self.admissions[prepared.request_id] = admission
            return admission

    async def settle(self, admission, *, status, uncertain=False, code=None, completion=None):
        self.own_loop()
        if self.admissions.get(admission.request_id) is not admission:
            raise NativeExecutionError('foreign_admission')
        if status not in ('completed', 'failed', 'cancelled') or type(uncertain) is not bool:
            raise NativeExecutionError('invalid_settlement')
        if status == 'completed' and completion is None:
            raise NativeExecutionError('completed_requires_private_response')
        if completion is not None:
            if (not any(record is completion for record in self.journal.records)
                    or completion.kind not in ('completion', 'rejected_completion')):
                raise NativeExecutionError('completed_requires_private_response')
            value = completion.record()
            if (completion.details['request_id'] != admission.request_id
                    or value['scope'] != admission.scope.record()
                    or value['attempt_id'] != admission.attempt_id
                    or value['decision_id'] != admission.decision_id
                    or admission.record.link() not in value['links']):
                raise NativeExecutionError('completion_admission_context_mismatch')
        async with self.lock:
            if admission.request_id in self.settlements:
                raise NativeExecutionError('request_already_settled')
            details = {'request_id': admission.request_id, 'request_number': admission.number,
                'status': status, 'usage': None, 'uncertain': uncertain, 'code': code}
            try:
                record = self.journal.append('settlement', admission.request_id, details,
                    scope=admission.scope, attempt_id=admission.attempt_id,
                    decision_id=admission.decision_id,
                    links=(admission.record,) + (() if completion is None else (completion,)))
                await self._budget.settle(admission.number, status=status, usage=None,
                                          uncertain=uncertain, code=code)
            except BaseException:
                self.block('settlement_write_or_projection_uncertain')
                # A physical record may exist. Never append a replacement fork.
                if self._budget.receipts[admission.number - 1]['status'] == 'in_flight':
                    await self._budget.settle(admission.number, status='failed', uncertain=True,
                                              code='settlement_write_or_projection_uncertain')
                raise
            self.settlements[admission.request_id] = record
            return record


class SyntheticNativeRunLedger(NativeRunLedger):
    from .journal import SyntheticNativeJournal as journal_type


DurableRunLedger = NativeRunLedger


@dataclass(frozen=True, slots=True)
class RecoveryReport:
    budget_json: bytes = field(repr=False)
    unknown_request_ids: tuple[str, ...]
    prepared_only_request_ids: tuple[str, ...]
    lifecycle_json: bytes = field(repr=False)
    resumed: bool = field(default=False, init=False)
    usable_context: bool = field(default=False, init=False)
    return_confirmed: bool = field(default=False, init=False)

    @property
    def budget(self):
        from .journal import parse
        return parse(self.budget_json)

    @property
    def lifecycle(self):
        from .journal import parse
        return parse(self.lifecycle_json)

    def snapshot(self):
        return self.budget


async def inspect_ledger_read_only(binding):
    """Fold persisted operation order before marking unresolved calls unknown.

    Old monotonic timestamps are evidence only; no comparison to this process's
    clock, cache activation, new allowance, spawn, retry or authority is possible.
    RAM retirement is immediate; a crash before its later decision-settlement
    audit cannot reconstruct that missing fact. Thus lifecycle rows are recorded
    evidence only, never proof of every cancellation, delivery, or caller return.
    """
    if type(binding) is not RunJournalBinding:
        raise NativeExecutionError('run_journal_binding_required')
    records = read_private_records(binding.validate())
    if not records or records[0].kind != 'coordinator_claim':
        raise NativeExecutionError('coordinator_claim_missing')
    claim = records[0].details
    expected = {'run_id': binding.run_id, 'budget_policy': binding.budget_config.record(),
                'policy_digest': binding.policy_digest}
    if not binding.clock_policy.is_strict:
        expected['clock_policy'] = binding.clock_policy.record()
    if claim != expected:
        raise NativeExecutionError('bound_budget_policy_mismatch')
    budget = binding.budget_config.new_budget()
    admissions, settlements, prepared, lane_counts = {}, set(), {}, {}
    lifecycle = []
    for record in records[1:]:
        value, d = record.record(), record.details
        if record.kind == 'prepared_request':
            if d['request_id'] in prepared:
                raise NativeExecutionError('duplicate_prepared_request')
            prepared[d['request_id']] = record
        elif record.kind == 'admission':
            request_id = d['request_id']
            prep = prepared.get(request_id)
            if (request_id in admissions or prep is None or prep.link() not in value['links']
                    or any(d[k] != prep.details[k] for k in prep.details)
                    or d['policy_digest'] != binding.policy_digest
                    or not 1 <= d['output_reserve'] <= binding.budget_config.max_output_tokens_per_call):
                raise NativeExecutionError('invalid_native_admission')
            agent = value['scope']['agent_id']
            lane_counts[agent] = lane_counts.get(agent, 0) + 1
            if lane_counts[agent] > binding.budget_config.per_lane_max_calls:
                raise NativeExecutionError('historical_lane_cap_exceeded')
            number = await budget.reserve(agent=agent)
            if number != d['request_number']:
                raise NativeExecutionError('admission_number_mismatch')
            admissions[request_id] = (number, record)
        elif record.kind == 'settlement':
            request_id = d['request_id']
            if request_id not in admissions or request_id in settlements or d['usage'] is not None:
                raise NativeExecutionError('invalid_native_settlement')
            number, admission = admissions[request_id]
            if d['request_number'] != number or admission.link() not in value['links']:
                raise NativeExecutionError('settlement_admission_mismatch')
            await budget.settle(number, status=d['status'], usage=None,
                                uncertain=d['uncertain'], code=d['code'])
            settlements.add(request_id)
        elif record.kind in ('candidate_durable', 'activation', 'context_settled', 'decision_settled', 'retired'):
            lifecycle.append({'kind': record.kind, 'details': d, 'scope': value['scope']})
    unknown = tuple(request_id for request_id in admissions if request_id not in settlements)
    for request_id in unknown:
        await budget.settle(admissions[request_id][0], status='failed', uncertain=True,
                            code='unresolved_native_admission')
    snapshot = budget.snapshot()
    snapshot['lane_attempts'] = lane_counts
    snapshot['origin'] = records[0].record()['origin']
    return RecoveryReport(bounded_json(snapshot), unknown,
        tuple(r for r in prepared if r not in admissions), bounded_json(lifecycle))
