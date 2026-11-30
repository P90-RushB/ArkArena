"""Single-owner durable MOCK accounting, projected via public RequestBudget.

The shared lock covers short persistence/projection transitions, never callbacks.
There is deliberately no resume, refund, resubmission, or ownership takeover API.
"""
from __future__ import annotations

import asyncio
from dataclasses import dataclass, field
import uuid

from ...providers import RequestBudget, BudgetExhausted, MAX_USAGE_TOKENS
from ...workspace import FileWorkspace
from ..types import Scope
from .journal import (CLAIM_ID, RUN_ATTEMPT, JournalError, JournalRecord,
    PrivateJournal, RunJournalBinding, _bounded_json, _digest, _identity,
    _workspace_identity, read_private_records, sha256, validate_record_chain)


@dataclass(frozen=True, slots=True)
class BudgetConfig:
    max_calls: int
    max_output_tokens_per_call: int = 1024
    max_reported_total_tokens: int | None = None
    stop_on_uncertain: bool = True

    def __post_init__(self):
        self.new_budget()  # Public constructor is the authoritative policy validator.

    def record(self):
        return {name: getattr(self, name) for name in self.__dataclass_fields__}

    @property
    def digest(self):
        return sha256(_bounded_json(self.record()))

    def new_budget(self):
        return RequestBudget(**self.record())


@dataclass(frozen=True, slots=True)
class Admission:
    number: int
    request_id: str
    record: JournalRecord
    prepared: JournalRecord
    scope: Scope
    attempt_id: str
    decision_id: str | None
    purpose: str
    body_sha256: str


def _settlement_details(status, usage, uncertain, code):
    if status not in ('completed', 'failed', 'cancelled') or type(uncertain) is not bool:
        raise JournalError('invalid_settlement')
    if usage is not None:
        if type(usage) is not dict or type(usage.get('total_tokens')) is not int or not 0 <= usage['total_tokens'] <= MAX_USAGE_TOKENS:
            raise JournalError('invalid_usage')
        # Preserve the entire finite bounded supplied usage object, not invented 0.
        _bounded_json(usage)
    if code is not None:
        _identity(code)
    return {'status': status, 'usage': usage, 'uncertain': uncertain, 'code': code}


def _blocked_budget(snapshot):
    if snapshot['stop_on_uncertain'] and snapshot['uncertain']:
        return 'uncertain_prior_request'
    if snapshot['attempts'] >= snapshot['max_calls']:
        return 'call_budget_exhausted'
    stop = snapshot['max_reported_total_tokens']
    if stop is not None and snapshot['reported_total_tokens'] >= stop:
        return 'reported_token_stop_reached'
    return None


class DurableRunLedger:
    """A new run's single owning coordinator. Existing journals are audit-only."""
    def __init__(self):
        raise TypeError('use create_new with a trusted RunJournalBinding')

    @classmethod
    def create_new(cls, binding, config=None, *, clock_domain_id):
        if type(binding) is not RunJournalBinding:
            raise JournalError('run_journal_binding_required')
        config = binding.budget_config if config is None else config
        workspace = binding.validate(config=config)
        _identity(clock_domain_id)
        if workspace.read_only:
            raise JournalError('read_only_journal')
        if workspace.describe()['record_count']:
            raise JournalError('existing_journal_read_only')
        self = object.__new__(cls)
        self.binding = binding
        self.config = config
        self.clock_domain_id = clock_domain_id
        self.coordinator_id = uuid.uuid4().hex
        self._budget = config.new_budget()
        self._lock = asyncio.Lock()
        self._loop = None
        self._blocked = None
        self._lanes = {}
        self._admissions = {}
        self._settlements = {}
        self._journal = PrivateJournal(workspace,
            Scope(binding.run_id, workspace.agent_id, 'mock_budget', 'run'),
            coordinator_id=self.coordinator_id, clock_domain_id=clock_domain_id,
            on_failure=self.block, run_journal=True)
        self.claim = self._journal.append('coordinator_claim', 'coordinator_claim',
            {'details': {'run_id': binding.run_id, 'budget_policy': config.record(),
                'policy_digest': config.digest, 'coordinator_id': self.coordinator_id,
                'clock_domain_id': clock_domain_id}, 'links': []}, attempt_id=RUN_ATTEMPT)
        return self

    @property
    def blocked(self):
        return self._blocked is not None

    @property
    def block_reason(self):
        return self._blocked

    def block(self, code):
        _identity(code)
        if self._blocked is None:
            self._blocked = code

    def _own_loop(self):
        loop = asyncio.get_running_loop()
        if self._loop is None:
            self._loop = loop
        elif self._loop is not loop:
            raise JournalError('coordinator_event_loop_mismatch')
        self.binding.validate(config=self.config)

    def snapshot(self):
        snapshot = self._budget.snapshot()
        snapshot.update(blocked=self.blocked, block_reason=self.block_reason,
                        remaining_calls=max(0, self.config.max_calls - snapshot['attempts']))
        return snapshot

    def open_lane(self, scope, workspace):
        self.binding.validate(config=self.config)
        if self.blocked:
            raise JournalError('coordinator_blocked')
        if type(scope) is not Scope or scope.run_id != self.binding.run_id:
            raise JournalError('lane_scope_mismatch')
        if not isinstance(workspace, FileWorkspace) or (workspace.run_id, workspace.agent_id) != (scope.run_id, scope.agent_id):
            raise JournalError('lane_scope_mismatch')
        if workspace.read_only:
            raise JournalError('read_only_journal')
        if str(workspace.root) == str(self.binding.workspace.root):
            raise JournalError('private_audit_root_required')
        key = scope.agent_id
        if key in self._lanes:
            prior = self._lanes[key]
            if prior.scope != scope or prior.workspace is not workspace:
                raise JournalError('bound_workspace_mismatch')
            return prior
        if any(str(lane.workspace.root) == str(workspace.root) for lane in self._lanes.values()):
            raise JournalError('private_audit_root_required')
        if workspace.describe()['record_count']:
            raise JournalError('existing_journal_read_only')
        journal = PrivateJournal(workspace, scope, coordinator_id=self.coordinator_id,
            clock_domain_id=self.clock_domain_id, on_failure=self.block)
        self._lanes[key] = journal
        return journal

    async def admit(self, journal, prepared, *, output_reserve):
        self._own_loop()
        if type(output_reserve) is not int or not 1 <= output_reserve <= self.config.max_output_tokens_per_call:
            raise JournalError('output_reserve_exceeds_budget')
        if not isinstance(journal, PrivateJournal) or self._lanes.get(journal.scope.agent_id) is not journal:
            raise JournalError('foreign_private_journal')
        if not journal.contains(prepared) or prepared.kind != 'prepared_request':
            raise JournalError('prepared_request_not_durable')
        value = prepared.record()
        details = value['payload']['details']
        request_id = details['request_id']
        async with self._lock:
            if self.blocked:
                raise JournalError('coordinator_blocked')
            if request_id in self._admissions:
                raise JournalError('request_already_admitted')
            try:
                number = await self._budget.reserve(agent=journal.scope.agent_id)
            except BudgetExhausted:
                raise
            except BaseException:
                self.block('reservation_uncertain')
                raise
            admission_details = {'ledger_seq': self._journal._sequence,
                'request_number': number, 'request_id': request_id,
                'scope': journal.scope.record(), 'attempt_id': value['attempt_id'],
                'decision_id': value['decision_id'], 'purpose': details['purpose'],
                'plan_id': details['plan_id'], 'body_sha256': details['body_sha256'],
                'output_reserve': output_reserve, 'policy_digest': self.config.digest}
            try:
                record = self._journal.append('admission', request_id,
                    {'details': admission_details, 'links': [prepared.link()]},
                    attempt_id=RUN_ATTEMPT)
            except BaseException:
                self.block('admission_write_uncertain')
                raise
            admission = Admission(number, request_id, record, prepared, journal.scope,
                value['attempt_id'], value['decision_id'], details['purpose'], details['body_sha256'])
            self._admissions[request_id] = admission
            return admission

    async def settle(self, admission, *, status, usage=None, uncertain=False, code=None, completion=None):
        self._own_loop()
        settlement = _settlement_details(status, usage, uncertain, code)
        if type(admission) is not Admission or self._admissions.get(admission.request_id) is not admission:
            raise JournalError('foreign_admission')
        if completion is not None:
            journal = self._lanes[admission.scope.agent_id]
            if not journal.contains(completion) or completion.kind != 'completion':
                raise JournalError('completion_not_durable')
            cv = completion.record()
            if (cv['scope'] != admission.scope.record() or cv['attempt_id'] != admission.attempt_id or cv['decision_id'] != admission.decision_id):
                raise JournalError('completion_context_mismatch')
            completion_details = completion.payload['details']
            if completion_details['request_id'] != admission.request_id or completion_details['usage'] != usage:
                raise JournalError('completion_settlement_mismatch')
            if admission.record.link() not in completion.payload['links']:
                raise JournalError('completion_admission_link_missing')
        if status == 'completed' and completion is None:
            raise JournalError('completed_requires_private_completion')
        async with self._lock:
            if admission.request_id in self._settlements:
                raise JournalError('request_already_settled')
            details = {'ledger_seq': self._journal._sequence,
                'request_number': admission.number, 'request_id': admission.request_id,
                'policy_digest': self.config.digest, **settlement}
            links = [admission.record.link()]
            if completion is not None:
                links.append(completion.link())
            try:
                record = self._journal.append('settlement', admission.request_id,
                    {'details': details, 'links': links}, attempt_id=RUN_ATTEMPT)
                # No await/suspension inside existing RequestBudget.settle.
                await self._budget.settle(admission.number, **settlement)
            except BaseException:
                self.block('settlement_write_or_projection_uncertain')
                raise
            self._settlements[admission.request_id] = record
            return record


@dataclass(frozen=True, slots=True)
class RecoveryReport:
    budget_json: bytes = field(repr=False)
    unknown_request_ids: tuple[str, ...]
    prepared_only_request_ids: tuple[str, ...]
    lifecycle_json: bytes = field(repr=False)
    coordinator_id: str
    clock_domain_id: str
    evidence_tier: str = field(default='local_mock', init=False)
    usable_context: bool = field(default=False, init=False)
    resumed: bool = field(default=False, init=False)
    return_confirmed: bool = field(default=False, init=False)

    @property
    def budget(self):
        from .journal import _parse
        return _parse(self.budget_json)

    @property
    def lifecycle(self):
        from .journal import _parse
        return _parse(self.lifecycle_json)

    def snapshot(self):
        return self.budget


def _exact_details(record, keys):
    details = record.payload['details']
    if set(details) != set(keys):
        raise JournalError('invalid_' + record.kind + '_schema')
    return details


def _lookup_link(record, all_records, kind=None):
    result = []
    for link in record.payload['links']:
        target = all_records.get(link['record_id'])
        if target is None or target.digest != link['digest']:
            raise JournalError('journal_link_missing_or_conflicting')
        if kind is None or target.kind == kind:
            result.append(target)
    return result


def _validate_link_context(record, all_records):
    value = record.record()
    if record.kind in ('coordinator_claim', 'admission', 'settlement'):
        return
    for target in _lookup_link(record, all_records):
        tv = target.record()
        if target.kind == 'admission':
            tv = target.payload['details']
        elif target.kind == 'settlement':
            admissions = _lookup_link(target, all_records, 'admission')
            if len(admissions) != 1:
                raise JournalError('settlement_admission_mismatch')
            tv = admissions[0].payload['details']
        elif target.kind == 'coordinator_claim':
            raise JournalError('unexpected_claim_link')
        elif target.sequence >= record.sequence:
            raise JournalError('lane_link_causality_mismatch')
        if any(value[name] != tv[name] for name in ('scope', 'attempt_id', 'decision_id')):
            raise JournalError('journal_link_context_mismatch')


async def inspect_ledger_read_only(binding, audit_workspaces=()):
    if type(binding) is not RunJournalBinding:
        raise JournalError('run_journal_binding_required')
    workspace = binding.validate()
    run_records = read_private_records(workspace)
    claims = [record for record in run_records if record.record_id == CLAIM_ID]
    if len(claims) != 1 or claims[0].kind != 'coordinator_claim':
        raise JournalError('coordinator_claim_missing')
    claim = claims[0]
    detail = _exact_details(claim, ('run_id', 'budget_policy', 'policy_digest', 'coordinator_id', 'clock_domain_id'))
    if (detail['run_id'] != binding.run_id or detail['budget_policy'] != binding.budget_config.record()
            or detail['policy_digest'] != binding.policy_digest or claim.payload['links']):
        raise JournalError('bound_budget_policy_mismatch')
    owner, domain = detail['coordinator_id'], detail['clock_domain_id']
    ordered = validate_record_chain(run_records, coordinator_id=owner, clock_domain_id=domain)
    if ordered[0] != claim or any(r.kind not in ('admission', 'settlement') for r in ordered[1:]):
        raise JournalError('invalid_run_journal_kind')
    all_records = {record.record_id: record for record in ordered}
    lane_records = []
    workspace_identities = {_workspace_identity(workspace)}
    agent_scopes = {}
    for audit in audit_workspaces:
        ident = _workspace_identity(audit)
        if ident in workspace_identities or audit.run_id != binding.run_id:
            raise JournalError('audit_workspace_binding_mismatch')
        workspace_identities.add(ident)
        records = validate_record_chain(read_private_records(audit), coordinator_id=owner, clock_domain_id=domain)
        for record in records:
            value = record.record()
            if record.kind in ('coordinator_claim', 'admission', 'settlement'):
                raise JournalError('invalid_lane_journal_kind')
            scope = value['scope']
            if scope['agent_id'] in agent_scopes and agent_scopes[scope['agent_id']] != scope:
                raise JournalError('lane_scope_mismatch')
            agent_scopes[scope['agent_id']] = scope
            if record.record_id in all_records:
                raise JournalError('duplicate_journal_record')
            all_records[record.record_id] = record
        lane_records.extend(records)
    # Links are closed over the supplied trusted private workspaces; absence is
    # not permission to infer a successful callback or a usable candidate.
    for record in all_records.values():
        _lookup_link(record, all_records)
        _validate_link_context(record, all_records)
    prepared_by_id = {}
    for record in lane_records:
        if record.kind == 'prepared_request':
            request_id = record.payload['details']['request_id']
            if request_id in prepared_by_id:
                raise JournalError('duplicate_prepared_request_identity')
            prepared_by_id[request_id] = record
    budget = binding.budget_config.new_budget()
    admissions = {}
    settlements = {}
    for record in ordered[1:]:
        details = record.payload['details']
        if record.kind == 'admission':
            details = _exact_details(record, ('ledger_seq', 'request_number', 'request_id', 'scope',
                'attempt_id', 'decision_id', 'purpose', 'plan_id', 'body_sha256', 'output_reserve', 'policy_digest'))
            request_id = details['request_id']
            if request_id in admissions or details['policy_digest'] != binding.policy_digest or details['ledger_seq'] != record.sequence:
                raise JournalError('admission_inconsistent')
            if type(details['output_reserve']) is not int or not 1 <= details['output_reserve'] <= binding.budget_config.max_output_tokens_per_call:
                raise JournalError('output_reserve_exceeds_budget')
            prepared = _lookup_link(record, all_records, 'prepared_request')
            if len(prepared) != 1 or len(record.payload['links']) != 1:
                raise JournalError('admission_prepared_link_missing')
            prep = prepared[0].record()
            pd = prep['payload']['details']
            if any(details[name] != pd[name] for name in ('request_id', 'purpose', 'plan_id', 'body_sha256')) or any(details[name] != prep[name] for name in ('scope', 'attempt_id', 'decision_id')):
                raise JournalError('admission_prepared_mismatch')
            if record.identity != request_id:
                raise JournalError('admission_identity_mismatch')
            try:
                number = await budget.reserve(agent=details['scope']['agent_id'])
            except BudgetExhausted:
                raise JournalError('historical_admission_after_budget_stop') from None
            if number != details['request_number']:
                raise JournalError('admission_number_inconsistent')
            admissions[request_id] = (number, record)
        else:
            details = _exact_details(record, ('ledger_seq', 'request_number', 'request_id', 'policy_digest', 'status', 'usage', 'uncertain', 'code'))
            request_id = details['request_id']
            if request_id not in admissions or request_id in settlements or details['ledger_seq'] != record.sequence or details['policy_digest'] != binding.policy_digest:
                raise JournalError('settlement_inconsistent')
            number, admission = admissions[request_id]
            if details['request_number'] != number or record.identity != request_id or admission.link() not in record.payload['links']:
                raise JournalError('settlement_admission_mismatch')
            sd = _settlement_details(details['status'], details['usage'], details['uncertain'], details['code'])
            completions = _lookup_link(record, all_records, 'completion')
            if len(completions) > 1 or len(record.payload['links']) != 1 + len(completions) or (sd['status'] == 'completed' and not completions):
                raise JournalError('settlement_completion_link_missing')
            if completions:
                completion = completions[0]
                cv = completion.record()
                ad = admission.payload['details']
                if any(cv[name] != ad[name] for name in ('scope', 'attempt_id', 'decision_id')):
                    raise JournalError('completion_context_mismatch')
                cd = completion.payload['details']
                if cd['request_id'] != request_id or cd['usage'] != sd['usage'] or admission.link() not in completion.payload['links']:
                    raise JournalError('completion_settlement_mismatch')
            await budget.settle(number, **sd)
            settlements[request_id] = record
    # CRITICAL: unresolved admissions are unknown only after ALL durable ordered
    # operations replay. A-admit/B-admit/B-settle must not block historical B.
    unknown = tuple(request_id for request_id in admissions if request_id not in settlements)
    for request_id in unknown:
        await budget.settle(admissions[request_id][0], status='failed', uncertain=True,
                            code='recovery_unsettled')
    snapshot = budget.snapshot()
    reason = _blocked_budget(snapshot)
    snapshot.update(blocked=reason is not None, block_reason=reason,
                    remaining_calls=max(0, binding.budget_config.max_calls - snapshot['attempts']),
                    recovery_read_only=True, admission_authorized=False)
    prepared_only = tuple(record.payload['details']['request_id'] for record in lane_records
        if record.kind == 'prepared_request' and record.payload['details']['request_id'] not in admissions)
    lifecycle = _inspect_lifecycle(lane_records, all_records, admissions, settlements, domain)
    return RecoveryReport(_bounded_json(snapshot), unknown, prepared_only,
                          _bounded_json(lifecycle), owner, domain)


def _inspect_lifecycle(lane_records, all_records, admissions, settlements, domain):
    """Validate existing lifecycle evidence without consulting any fresh clock.

    No closed chain proves the post-fsync return happened. Every report remains
    inspection-only, including a completely settled local mock computation.
    """
    groups = {}
    for record in lane_records:
        value = record.record()
        key = (value['scope']['agent_id'], value['attempt_id'], value['decision_id'])
        groups.setdefault(key, []).append(record)
    reports = []
    for key, records in groups.items():
        records.sort(key=lambda record: record.sequence)
        starts = [record for record in records if record.kind == 'decision_started']
        lifecycle_kinds = {'decision_started', 'compiled_plan', 'summary_validation',
            'candidate', 'candidate_durable', 'activation', 'decision_settled', 'retired'}
        if not starts and not any(r.kind in lifecycle_kinds for r in records):
            # Standalone accounting/fault probes may stop at raw audit facts.
            continue
        if len(starts) != 1:
            raise JournalError('decision_start_missing_or_duplicate')
        started = starts[0]
        start = started.payload['details']
        _digest(start['decision_identity']); _digest(start['plan_id'])
        lease = start['lease']
        if type(lease) is not dict or set(lease) != {'scope', 'attempt_id', 'decision_id',
                'incarnation', 'base_revision', 'deadline', 'per_completion_ceiling',
                'retirement_generation', 'clock_domain'}:
            raise JournalError('invalid_recorded_lease')
        sv = started.record()
        if any(lease[name] != sv[name] for name in ('scope', 'attempt_id', 'decision_id')) or lease['clock_domain'] != domain:
            raise JournalError('recorded_lease_context_mismatch')
        _identity(lease['incarnation'])
        for name in ('base_revision', 'retirement_generation'):
            if type(lease[name]) is not int or lease[name] < 0:
                raise JournalError('invalid_recorded_lease')
        if type(lease['deadline']) not in (int, float) or type(lease['per_completion_ceiling']) not in (int, float) or lease['per_completion_ceiling'] <= 0:
            raise JournalError('invalid_recorded_lease')
        expected_identity = sha256(_bounded_json({'scope': lease['scope'], 'attempt': lease['attempt_id'],
            'decision': lease['decision_id'], 'incarnation': lease['incarnation']}))
        if started.identity != start['decision_identity'] or expected_identity != start['decision_identity']:
            raise JournalError('decision_identity_mismatch')
        kinds = {}
        previous_checked = None
        for record in records:
            details = record.payload['details']
            kinds.setdefault(record.kind, []).append(record)
            if record.sequence < started.sequence:
                raise JournalError('decision_start_order_inconsistent')
            if 'decision_identity' in details and details['decision_identity'] != start['decision_identity']:
                raise JournalError('lifecycle_decision_identity_mismatch')
            if 'plan_id' in details and details['plan_id'] != start['plan_id']:
                raise JournalError('lifecycle_plan_mismatch')
            if 'clock_domain' in details and details['clock_domain'] != domain:
                raise JournalError('lifecycle_clock_domain_mismatch')
            if 'checked_at' in details:
                checked = details['checked_at']
                if type(checked) not in (int, float) or (previous_checked is not None and checked < previous_checked):
                    raise JournalError('lifecycle_clock_order_inconsistent')
                if record.kind != 'retired' and checked >= lease['deadline']:
                    raise JournalError('lifecycle_after_recorded_deadline')
                previous_checked = checked
        for kind in ('decision_started', 'compiled_plan', 'candidate', 'candidate_durable', 'activation', 'decision_settled', 'retired'):
            if len(kinds.get(kind, ())) > 1:
                raise JournalError('duplicate_lifecycle_record')
        manifest = kinds.get('compiled_plan', [None])[0]
        if manifest is not None:
            md = manifest.payload['details']
            if manifest.payload['links'] != [started.link()] or type(md['summary_calls']) is not int or md['summary_calls'] < 1:
                raise JournalError('compiled_plan_link_invalid')
            _digest(md['fingerprint_sha256'])
        validations = kinds.get('summary_validation', [])
        for validation in validations:
            vd = validation.payload['details']
            request_id = vd['request_id']
            if request_id not in admissions or request_id not in settlements:
                raise JournalError('summary_validation_unsettled')
            admission = admissions[request_id][1]
            settlement = settlements[request_id]
            completions = _lookup_link(validation, all_records, 'completion')
            if len(completions) != 1 or len(validation.payload['links']) != 2 or admission.link() not in validation.payload['links']:
                raise JournalError('summary_validation_link_invalid')
            completion = completions[0]
            if completion.link() not in settlement.payload['links'] or settlement.payload['details']['status'] != 'completed':
                raise JournalError('summary_validation_result_mismatch')
            entered = [row for row in _lookup_link(completion, all_records, 'callback_entry') if row.payload['details']['stage'] == 'entered']
            if len(entered) != 1:
                raise JournalError('callback_entered_evidence_missing')
            entry = entered[0]
            intents = [row for row in _lookup_link(entry, all_records, 'callback_entry') if row.payload['details']['stage'] == 'intent']
            if len(intents) != 1 or admission.link() not in entry.payload['links'] or intents[0].payload['links'] != [admission.link()]:
                raise JournalError('callback_intent_evidence_missing')
            if any(row.payload['details']['request_id'] != request_id for row in (entry, intents[0], completion)):
                raise JournalError('callback_request_mismatch')
            entry_detail, intent_detail = entry.payload['details'], intents[0].payload['details']
            completion_deadline = intent_detail['completion_deadline']
            if (completion_deadline != entry_detail['completion_deadline'] or completion_deadline > lease['deadline']
                    or completion_deadline > intent_detail['checked_at'] + lease['per_completion_ceiling']
                    or any(row['checked_at'] >= completion_deadline for row in (entry_detail, intent_detail))
                    or vd['checked_at'] >= completion_deadline):
                raise JournalError('validation_after_completion_ceiling')
            receipt = vd['receipt']
            required_receipt = {'request_id', 'request_sha256', 'response_sha256', 'purpose', 'leaf_indices',
                'note_sha256', 'evidence_tier', 'delivery_kind', 'real_model_delivery',
                'native_image_delivery', 'semantic_fidelity_verified'}
            if type(receipt) is not dict or set(receipt) != required_receipt:
                raise JournalError('invalid_mock_receipt')
            if (receipt['evidence_tier'] != 'local_mock' or receipt['delivery_kind'] != 'callback_arguments_verified'
                    or receipt['real_model_delivery'] is not False or receipt['native_image_delivery'] is not False
                    or receipt['semantic_fidelity_verified'] is not False):
                raise JournalError('mock_receipt_evidence_escalation')
            ad = admission.payload['details']
            cd = completion.payload['details']
            if (receipt['request_id'] != request_id or receipt['request_sha256'] != ad['body_sha256']
                    or receipt['response_sha256'] != cd['body_sha256']
                    or any(receipt[name] != vd[name] for name in ('purpose', 'leaf_indices', 'note_sha256'))
                    or vd['purpose'] != ad['purpose']):
                raise JournalError('mock_receipt_lineage_mismatch')
            indices = vd['leaf_indices']
            if type(indices) is not list or not indices or any(type(index) is not int or index < 0 for index in indices) or indices != sorted(set(indices)):
                raise JournalError('mock_receipt_leaf_indices_invalid')
            if vd['purpose'] == 'summary_leaf' and len(indices) != 1:
                raise JournalError('mock_receipt_leaf_indices_invalid')
            if not any(blob['name'] == 'summary.txt' and blob['sha256'] == vd['note_sha256'] for blob in validation.record()['blobs']):
                raise JournalError('validated_note_digest_mismatch')
        candidate = kinds.get('candidate', [None])[0]
        durable = kinds.get('candidate_durable', [None])[0]
        activation = kinds.get('activation', [None])[0]
        settled = kinds.get('decision_settled', [None])[0]
        retired = kinds.get('retired', [None])[0]
        if candidate is not None:
            if manifest is None:
                raise JournalError('candidate_manifest_missing')
            cd = candidate.payload['details']
            ids = [record.payload['details']['request_id'] for record in validations]
            if (len(validations) != manifest.payload['details']['summary_calls'] or candidate.payload['links'] != [row.link() for row in validations]
                    or cd['admission_ids'] != ids or len(ids) != len(set(ids))):
                raise JournalError('candidate_receipt_chain_incomplete')
            if not validations or cd['note_sha256'] != validations[-1].payload['details']['note_sha256'] or cd['base_revision'] != lease['base_revision']:
                raise JournalError('candidate_note_or_revision_mismatch')
            if any(type(cd[name]) is not int or cd[name] <= 0 for name in ('replaced_history_bytes', 'replacement_history_bytes')) or cd['replacement_history_bytes'] >= cd['replaced_history_bytes']:
                raise JournalError('candidate_not_strictly_shrinking')
            if not any(blob['name'] == 'summary.txt' and blob['sha256'] == cd['note_sha256'] for blob in candidate.record()['blobs']):
                raise JournalError('candidate_note_digest_mismatch')
            prepared = [_lookup_link(admissions[request_id][1], all_records, 'prepared_request')[0] for request_id in ids]
            if [row.payload['details']['ordinal'] for row in prepared] != list(range(len(prepared))):
                raise JournalError('candidate_request_order_inconsistent')
            leaf_validations = [row for row in validations if row.payload['details']['purpose'] == 'summary_leaf']
            merge_validations = [row for row in validations if row.payload['details']['purpose'] == 'summary_merge']
            if [row.payload['details']['leaf_indices'] for row in leaf_validations] != [[i] for i in range(len(leaf_validations))]:
                raise JournalError('candidate_leaf_order_inconsistent')
            if len(leaf_validations) == 1:
                if merge_validations:
                    raise JournalError('unexpected_single_leaf_merge')
            elif len(merge_validations) != 1 or validations[-1] != merge_validations[0] or merge_validations[0].payload['details']['leaf_indices'] != list(range(len(leaf_validations))):
                raise JournalError('candidate_merge_chain_incomplete')
            for row in prepared:
                pd = row.payload['details']
                expected_links = [manifest.link()] if pd['purpose'] == 'summary_leaf' else [r.link() for r in leaf_validations]
                if row.payload['links'] != expected_links:
                    raise JournalError('prepared_source_lineage_mismatch')
        if durable is not None:
            if candidate is None or durable.payload['links'] != [candidate.link()] or durable.payload['details']['candidate_record_id'] != candidate.record_id:
                raise JournalError('candidate_durable_link_invalid')
        if activation is not None:
            if candidate is None or durable is None or activation.payload['links'] != [candidate.link(), durable.link()]:
                raise JournalError('activation_candidate_link_invalid')
            ad = activation.payload['details']
            cd = candidate.payload['details']
            if (ad['note_sha256'] != cd['note_sha256'] or ad['base_revision'] != lease['base_revision']
                    or ad['revision'] != lease['base_revision'] + 1 or ad['retirement_generation'] != lease['retirement_generation']
                    or ad['admission_ids'] != cd['admission_ids']):
                raise JournalError('activation_lineage_mismatch')
        if settled is not None:
            if activation is None:
                raise JournalError('settled_activation_missing')
            sd = settled.payload['details']
            ad = activation.payload['details']
            if any(sd[name] != ad[name] for name in ('revision', 'retirement_generation', 'admission_ids')):
                raise JournalError('decision_settlement_lineage_mismatch')
            expected = [activation.link()] + [settlements[request_id].link() for request_id in sd['admission_ids']]
            if settled.payload['links'] != expected:
                raise JournalError('decision_settlement_links_incomplete')
        if retired is not None:
            if any(record.sequence > retired.sequence and record.kind not in
                    ('late_completion', 'late_rejected_completion') for record in records):
                raise JournalError('executable_record_after_retirement')
            rd = retired.payload['details']
            if type(rd['lifecycle_uncertain']) is not bool or type(rd['retirement_generation']) is not int or rd['retirement_generation'] <= lease['retirement_generation']:
                raise JournalError('retirement_generation_invalid')
            expected_revision = None if activation is None else activation.payload['details']['revision']
            # Logical activation may happen before its physical receipt fails.
            if rd['activation_revision'] not in (None, lease['base_revision'] + 1) or (expected_revision is not None and rd['activation_revision'] != expected_revision):
                raise JournalError('retirement_activation_revision_mismatch')
            if settled is not None and retired.sequence < settled.sequence:
                raise JournalError('settlement_after_retirement')
        confirmed = candidate is not None and durable is not None and activation is not None and settled is not None and retired is None
        reports.append({'agent_id': key[0], 'attempt_id': key[1], 'decision_id': key[2],
            'status': 'retired' if retired is not None else ('computation_settled_return_unconfirmed' if confirmed else 'candidate_unconfirmed'),
            'usable_context': False, 'return_confirmed': False})
    return reports
