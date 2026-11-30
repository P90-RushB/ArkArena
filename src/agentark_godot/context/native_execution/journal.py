# SPDX-License-Identifier: Apache-2.0
"""Native-only immutable chain through public FileWorkspace APIs.

Adapted from the project's G3 durable-ordering design, with a separate native
schema and a single run journal. No mock implementation or private API imports.
An I/O exception freezes the chain: an uncertain rename is not safely retryable.
"""
from __future__ import annotations

from dataclasses import dataclass, field
import hashlib
import json
import math

from ...workspace import FileWorkspace, RecordSnapshot, WorkspaceScope
from ..native_clock import NativeClockPolicy, STRICT_CLOCK, FUNCTIONAL_CLOCK, resolve_clock_policy, clock_policy_from_record
from ..types import Scope
from .types import NativeExecutionError

SCHEMA = 'agentark.context.native-journal/1'
EXTENDED_SCHEMA = 'agentark.context.native-journal/2'
SCHEMA_ORIGINS = ((SCHEMA, 'native_subagent'), (EXTENDED_SCHEMA, 'native_subagent'),
    ('agentark.context.synthetic-native-journal/1', 'synthetic_native_test'),
    ('agentark.context.synthetic-native-journal/2', 'synthetic_native_test'))
RUN_ATTEMPT = 'native-run'
CLAIM_ID = 'native-context-coordinator-claim'
KINDS = frozenset(('coordinator_claim', 'decision_started', 'prepared_request',
    'admission', 'transport_claim', 'spawn_claim', 'actor_bound', 'spawn_unknown',
    'completion', 'late_completion', 'rejected_completion', 'settlement', 'candidate', 'candidate_durable',
    'activation', 'context_settled', 'action_current_delivery', 'response_validation',
    'decision_settled', 'retired', 'tool_started', 'tool_settled'))
JournalError = NativeExecutionError


def sha256(data):
    return hashlib.sha256(data).hexdigest()


def bounded_json(value):
    pending = [(value, 0)]
    count = 0
    while pending:
        item, depth = pending.pop()
        count += 1
        if count > 131072 or depth > 32:
            raise JournalError('journal_metadata_complexity')
        if type(item) is dict:
            if any(type(k) is not str for k in item):
                raise JournalError('invalid_journal_json')
            pending.extend((x, depth + 1) for pair in item.items() for x in pair)
        elif type(item) in (tuple, list):
            pending.extend((x, depth + 1) for x in item)
        elif type(item) is float and not math.isfinite(item):
            raise JournalError('invalid_journal_json')
        elif type(item) is int and not -(2**63) <= item < 2**63:
            raise JournalError('invalid_journal_json')
        elif type(item) not in (str, int, float, bool, type(None)):
            raise JournalError('invalid_journal_json')
    try:
        raw = json.dumps(value, sort_keys=True, ensure_ascii=False, allow_nan=False,
                         separators=(',', ':')).encode('utf8')
    except (UnicodeError, ValueError, RecursionError):
        raise JournalError('invalid_journal_json') from None
    if len(raw) > 4 * 1024 * 1024:
        raise JournalError('journal_metadata_bytes')
    return raw


def parse(raw):
    if type(raw) is not bytes or len(raw) > 4 * 1024 * 1024:
        raise JournalError('journal_metadata_bytes')
    def pairs(values):
        result = {}
        for k, v in values:
            if k in result:
                raise JournalError('duplicate_journal_key')
            result[k] = v
        return result
    try:
        value = json.loads(raw, object_pairs_hook=pairs)
        if bounded_json(value) != raw:
            raise JournalError('noncanonical_journal_json')
        return value
    except (UnicodeError, ValueError, RecursionError) as error:
        if isinstance(error, JournalError):
            raise
        raise JournalError('invalid_journal_json') from None


@dataclass(frozen=True, slots=True)
class RunJournalBinding:
    workspace: FileWorkspace = field(repr=False, compare=False)
    budget_config: object
    clock_policy: NativeClockPolicy = STRICT_CLOCK
    _identity: tuple = field(init=False, repr=False)
    _policy_digest: str = field(init=False, repr=False)
    _clock_digest: str = field(init=False, repr=False)

    def __post_init__(self):
        from .ledger import BudgetConfig
        if not isinstance(self.workspace, FileWorkspace) or type(self.budget_config) is not BudgetConfig:
            raise JournalError('run_journal_binding_required')
        if type(self.clock_policy) is not NativeClockPolicy:
            raise JournalError('run_clock_policy_required')
        try:
            resolve_clock_policy(self.clock_policy)
        except ValueError:
            raise JournalError('run_clock_policy_required') from None
        object.__setattr__(self, '_clock_digest', sha256(bounded_json(self.clock_policy.record())))
        object.__setattr__(self, '_identity', (str(self.workspace.root), self.workspace.run_id, self.workspace.agent_id))
        object.__setattr__(self, '_policy_digest', self.budget_config.digest)

    @property
    def run_id(self):
        return self._identity[1]

    @property
    def policy_digest(self):
        return self._policy_digest

    def validate(self):
        try:
            clock_valid = (type(self.clock_policy) is NativeClockPolicy and
                sha256(bounded_json(resolve_clock_policy(self.clock_policy).record())) == self._clock_digest)
        except ValueError:
            clock_valid = False
        if not clock_valid:
            raise JournalError('bound_clock_policy_mismatch')
        if ((str(self.workspace.root), self.workspace.run_id, self.workspace.agent_id) != self._identity
                or self.budget_config.digest != self._policy_digest):
            raise JournalError('bound_workspace_or_policy_mismatch')
        return self.workspace


@dataclass(frozen=True, slots=True)
class JournalRecord:
    record_id: str
    digest: str
    encoded: bytes = field(repr=False)

    def record(self):
        return parse(self.encoded)

    @property
    def kind(self):
        return self.record()['kind']

    @property
    def details(self):
        return self.record()['details']

    def link(self):
        return {'record_id': self.record_id, 'digest': self.digest}


class NativeJournal:
    schema = SCHEMA
    origin = 'native_subagent'
    def __init__(self, workspace, *, coordinator_id, clock_domain_id, on_failure, clock_policy=STRICT_CLOCK):
        policy = resolve_clock_policy(clock_policy)
        self.schema = type(self).schema if policy.is_strict else type(self).schema[:-1] + '2'
        self.workspace = workspace
        self.coordinator_id = coordinator_id
        self.clock_domain_id = clock_domain_id
        self.on_failure = on_failure
        self.records = []
        self.frozen = False

    def append(self, kind, identity, details, *, scope=None, attempt_id=RUN_ATTEMPT,
               decision_id=None, links=(), files=()):
        if self.frozen:
            raise JournalError('journal_frozen')
        if kind not in KINDS:
            raise JournalError('invalid_native_journal_kind')
        if scope is not None and (type(scope) is not Scope or scope.run_id != self.workspace.run_id):
            raise JournalError('journal_scope_mismatch')
        if len({x[0] for x in files}) != len(files) or any(n == 'record.json' for n, _ in files):
            raise JournalError('journal_blob_manifest_mismatch')
        record_id = CLAIM_ID if kind == 'coordinator_claim' else 'native-' + sha256(bounded_json([self.coordinator_id, len(self.records), kind, identity]))
        value = {'schema': self.schema, 'origin': self.origin, 'kind': kind,
            'record_id': record_id, 'sequence': len(self.records), 'identity': identity,
            'previous_digest': self.records[-1].digest if self.records else None,
            'coordinator_id': self.coordinator_id, 'clock_domain_id': self.clock_domain_id,
            'scope': None if scope is None else scope.record(), 'attempt_id': attempt_id,
            'decision_id': decision_id, 'details': details,
            'links': [r.link() for r in links],
            'blobs': [{'name': n, 'bytes': len(b), 'sha256': sha256(b)} for n, b in sorted(files)]}
        validate_native_record(value)
        raw = bounded_json(value)
        snapshot = RecordSnapshot(record_id, (('record.json', raw),) + tuple(files))
        result = JournalRecord(record_id, snapshot.digest, raw)
        validate_native_causality(result, self.records)
        try:
            self.workspace.publish(snapshot, WorkspaceScope(self.workspace.run_id,
                RUN_ATTEMPT, self.workspace.agent_id, decision_id, 'native_private_audit'))
        except BaseException:
            self.frozen = True
            self.on_failure('journal_write_uncertain')
            raise
        result = JournalRecord(record_id, snapshot.digest, raw)
        self.records.append(result)
        return result


class SyntheticNativeJournal(NativeJournal):
    schema = 'agentark.context.synthetic-native-journal/1'
    origin = 'synthetic_native_test'


def read_private_records(workspace):
    """Read-only audit; never returns a live lease, cache, or budget owner."""
    read_only = FileWorkspace.open_existing(workspace.root, run_id=workspace.run_id,
        agent_id=workspace.agent_id, limits=workspace.limits)
    view = read_only.begin(allowed_attempt_ids=(RUN_ATTEMPT,))
    try:
        rows, offset = [], 0
        while True:
            page = view.list_records(offset=offset, limit=100)
            rows.extend(page['records'])
            if page['next_offset'] is None:
                break
            offset = page['next_offset']
    finally:
        view.close()
    records = []
    expected_keys = {'schema', 'origin', 'kind', 'record_id', 'sequence', 'identity',
        'previous_digest', 'coordinator_id', 'clock_domain_id', 'scope', 'attempt_id',
        'decision_id', 'details', 'links', 'blobs'}
    for row in rows:
        view = read_only.begin(allowed_attempt_ids=(RUN_ATTEMPT,))
        try:
            raw = view.read_bytes('records/' + row['record_id'] + '/record.json')['data']
        finally:
            view.close()
        value = validate_native_record(parse(raw))
        if (set(value) != expected_keys or (value['schema'], value['origin']) not in SCHEMA_ORIGINS or value['kind'] not in KINDS
                or value['record_id'] != row['record_id']):
            raise JournalError('invalid_native_journal_schema')
        expected_scope = WorkspaceScope(workspace.run_id, RUN_ATTEMPT, workspace.agent_id,
                                        value['decision_id'], 'native_private_audit')
        if row['scope'] != {name: getattr(expected_scope, name) for name in expected_scope.__dataclass_fields__}:
            raise JournalError('native_workspace_scope_mismatch')
        files = [('record.json', raw)]
        for blob in value['blobs']:
            if set(blob) != {'name', 'bytes', 'sha256'}:
                raise JournalError('journal_blob_manifest_mismatch')
            view = read_only.begin(allowed_attempt_ids=(RUN_ATTEMPT,))
            try:
                data = view.read_bytes('records/' + row['record_id'] + '/' + blob['name'])['data']
            finally:
                view.close()
            if len(data) != blob['bytes'] or sha256(data) != blob['sha256']:
                raise JournalError('journal_blob_digest_mismatch')
            files.append((blob['name'], data))
        snapshot = RecordSnapshot(row['record_id'], tuple(files))
        if snapshot.digest != row['digest'] or row['file_count'] != len(files):
            raise JournalError('journal_record_digest_mismatch')
        records.append(JournalRecord(row['record_id'], row['digest'], raw))
    records.sort(key=lambda r: r.record()['sequence'])
    prior, known, owner, domain, schema = None, {}, None, None, None
    for i, record in enumerate(records):
        validate_native_causality(record, records[:i])
        value = record.record()
        if i == 0:
            owner, domain, schema = value['coordinator_id'], value['clock_domain_id'], value['schema']
        if (value['sequence'] != i or value['previous_digest'] != prior
                or value['coordinator_id'] != owner or value['clock_domain_id'] != domain or value['schema'] != schema):
            raise JournalError('journal_chain_mismatch')
        expected_id = CLAIM_ID if value['kind'] == 'coordinator_claim' else 'native-' + sha256(bounded_json([owner, i, value['kind'], value['identity']]))
        if record.record_id != expected_id:
            raise JournalError('journal_identity_mismatch')
        for link in value['links']:
            if known.get(link.get('record_id')) != link.get('digest'):
                raise JournalError('journal_link_missing_or_conflicting')
        known[record.record_id], prior = record.digest, record.digest
    return tuple(records)


STAMP = {'checked_at', 'clock_domain_id', 'deadline', 'epoch', 'cancellation_generation'}
PREPARED = {'request_id', 'body_sha256', 'manifest_sha256', 'purpose', 'incarnation', 'output_reserve', 'coverage_sha256'}
DETAIL_KEYS = {
    'coordinator_claim': {'run_id', 'budget_policy', 'policy_digest'},
    'decision_started': {'started'} | STAMP,
    'prepared_request': PREPARED,
    'admission': PREPARED | {'request_number', 'policy_digest'},
    'transport_claim': {'request_id', 'completion_started', 'completion_deadline'} | STAMP,
    'spawn_claim': {'request_id', 'claim_id'} | STAMP,
    'actor_bound': {'request_id', 'claim_id', 'actor_id'} | STAMP,
    'spawn_unknown': {'request_id', 'claim_id', 'retry_permitted'} | STAMP,
    'completion': {'request_id', 'body_sha256', 'receipt', 'usage'} | STAMP,
    'late_completion': {'request_id', 'body_sha256', 'audit_only', 'usage'} | STAMP,
    'rejected_completion': {'request_id', 'reason', 'observed_bytes', 'cap_bytes',
        'full_body_hash', 'raw_body_retained', 'receipt', 'usage'} | STAMP,
    'settlement': {'request_id', 'request_number', 'status', 'usage', 'uncertain', 'code'},
    'candidate': {'candidate_id', 'text_sha256', 'sources', 'policy', 'selection_digest',
        'normalization_digest', 'request_ids', 'children', 'native_policy_sha256',
        'context_policy_sha256', 'semantic_review_status', 'origin'},
    'candidate_durable': {'transaction_id', 'candidate_ids', 'base_revision',
        'replaced_history_bytes', 'replacement_history_bytes', 'action_request_sha256',
        'action_binding_sha256', 'action_candidate_ids'} | STAMP,
    'activation': {'transaction_id', 'base_revision', 'revision'} | STAMP,
    'context_settled': {'transaction_id', 'revision'} | STAMP,
    'action_current_delivery': {'request_id'} | STAMP,
    'decision_settled': {'status', 'action_sha256', 'failure_code', 'context_revision'} | STAMP,
    'retired': {'request_id', 'claim_id', 'actor_id', 'reason', 'audit_only'} | STAMP,
    'tool_started': {'call_id', 'name', 'arguments_json', 'result_sha256', 'result_ref', 'uncertain'} | STAMP,
    'tool_settled': {'call_id', 'name', 'arguments_json', 'result_sha256', 'result_ref', 'uncertain'} | STAMP,
}


def validate_native_record(value):
    """Validate every written/read native fact independently of live RAM."""
    from ..types import check_digest, identifier
    from .types import PURPOSES, SourceRef, validate_sources
    expected = {'schema', 'origin', 'kind', 'record_id', 'sequence', 'identity',
        'previous_digest', 'coordinator_id', 'clock_domain_id', 'scope', 'attempt_id',
        'decision_id', 'details', 'links', 'blobs'}
    if (type(value) is not dict or set(value) != expected
            or (value['schema'], value['origin']) not in SCHEMA_ORIGINS
            or value['kind'] not in KINDS):
        raise JournalError('invalid_native_journal_schema')
    kind, details = value['kind'], value['details']
    if type(details) is not dict:
        raise JournalError('invalid_native_details')
    if kind == 'response_validation':
        keys = {'valid', 'purpose', 'kind' if details.get('valid') is True else 'code'}
        if type(details.get('valid')) is not bool or details.get('purpose') not in PURPOSES:
            raise JournalError('invalid_response_validation_schema')
    else:
        keys = DETAIL_KEYS[kind]
        if kind == 'coordinator_claim' and value['schema'].endswith('/2'):
            keys = keys | {'clock_policy'}
    if set(details) != keys:
        raise JournalError('invalid_' + kind + '_schema')
    for name in ('record_id', 'identity', 'coordinator_id', 'clock_domain_id', 'attempt_id'):
        identifier(value[name])
    if type(value['sequence']) is not int or value['sequence'] < 0:
        raise JournalError('invalid_journal_sequence')
    if value['previous_digest'] is not None:
        check_digest(value['previous_digest'])
    if kind == 'coordinator_claim':
        _claim_clock_policy(value)
        if value['scope'] is not None or value['decision_id'] is not None or value['sequence'] != 0:
            raise JournalError('invalid_coordinator_claim_scope')
    else:
        if type(value['scope']) is not dict:
            raise JournalError('invalid_native_scope')
        Scope(**value['scope'])
        identifier(value['decision_id'])
    for name, item in details.items():
        if name.endswith('_sha256') or name.endswith('_digest'):
            if item is not None:
                check_digest(item)
    for name in ('request_number', 'output_reserve', 'epoch', 'cancellation_generation',
                 'base_revision', 'revision', 'context_revision', 'replaced_history_bytes',
                 'replacement_history_bytes', 'observed_bytes', 'cap_bytes'):
        if name in details and (type(details[name]) is not int or details[name] < 0):
            raise JournalError('invalid_native_integer')
    for name in ('checked_at', 'deadline', 'started', 'completion_started', 'completion_deadline'):
        if name in details and (type(details[name]) not in (int, float) or not math.isfinite(details[name])):
            raise JournalError('invalid_native_time')
    if 'checked_at' in details and details['clock_domain_id'] != value['clock_domain_id']:
        raise JournalError('native_clock_domain_mismatch')
    if 'usage' in details and details['usage'] is not None:
        raise JournalError('native_usage_must_be_null')
    if 'request_id' in details and details['request_id'] != value['identity']:
        raise JournalError('native_request_identity_mismatch')
    if kind in ('prepared_request', 'admission'):
        if details['purpose'] not in PURPOSES or not 1 <= details['output_reserve'] <= 32768:
            raise JournalError('invalid_prepared_request_schema')
        identifier(details['incarnation'])
    if kind in ('settlement', 'decision_settled') and details['status'] not in ('completed', 'failed', 'cancelled'):
        raise JournalError('invalid_native_settlement_status')
    if kind == 'settlement' and type(details['uncertain']) is not bool:
        raise JournalError('invalid_native_uncertainty')
    if kind == 'candidate':
        from .cache import CachePolicy
        sources = tuple(SourceRef(**row) for row in details['sources'])
        validate_sources(sources)
        p = dict(details['policy']); p['scope'] = Scope(**p['scope'])
        CachePolicy(**p)
        if details['origin'] != value['origin'] or details['semantic_review_status'] != 'unreviewed':
            raise JournalError('candidate_origin_or_semantic_mismatch')
        if details['candidate_id'] != value['identity'] or not details['request_ids']:
            raise JournalError('candidate_identity_mismatch')
    if kind in ('candidate_durable', 'activation', 'context_settled') and details['transaction_id'] != value['identity']:
        raise JournalError('context_transaction_identity_mismatch')
    if kind == 'candidate_durable' and not 0 <= details['replacement_history_bytes'] < details['replaced_history_bytes']:
        raise JournalError('context_replacement_not_strictly_smaller')
    if kind == 'activation' and details['revision'] != details['base_revision'] + 1:
        raise JournalError('invalid_context_revision')
    if kind == 'rejected_completion' and (details['reason'] != 'raw_response_bytes'
            or not 0 < details['cap_bytes'] < details['observed_bytes']
            or details['raw_body_retained'] is not False or details['full_body_hash'] != 'not_computed'):
        raise JournalError('invalid_rejected_completion_schema')
    links = value['links']
    if (type(links) is not list or any(type(link) is not dict or set(link) != {'record_id','digest'} for link in links)
            or len({link['record_id'] for link in links}) != len(links)):
        raise JournalError('invalid_native_links')
    for link in links:
        identifier(link['record_id']); check_digest(link['digest'])
    blobs = value['blobs']
    if type(blobs) is not list:
        raise JournalError('invalid_native_blobs')
    names = []
    for blob in blobs:
        if (type(blob) is not dict or set(blob) != {'name','bytes','sha256'}
                or type(blob['name']) is not str or blob['name'] == 'record.json'
                or type(blob['bytes']) is not int or blob['bytes'] < 0):
            raise JournalError('invalid_native_blobs')
        check_digest(blob['sha256']); names.append(blob['name'])
    if names != sorted(set(names)):
        raise JournalError('invalid_native_blobs')
    expected_blobs = {'prepared_request': {'request.bin','bootstrap.txt','delivery-plan.json'},
        'completion': {'response.bin'}, 'late_completion': {'response.bin'}, 'candidate': {'summary.txt'},
        'candidate_durable': {'action-preview.bin','action-binding.json'}}.get(kind, set())
    if kind == 'prepared_request' and details['coverage_sha256'] is not None:
        expected_blobs = expected_blobs | {'source-coverage.json'}
    if kind in ('tool_started','tool_settled') and details['result_sha256'] is not None:
        expected_blobs = {'tool-result.json'}
    if set(names) != expected_blobs:
        raise JournalError('native_blob_manifest_mismatch')
    by_name = {row['name']: row for row in blobs}
    for filename, key in (('request.bin','body_sha256'), ('response.bin','body_sha256'),
                          ('summary.txt','text_sha256'), ('tool-result.json','result_sha256'),
                          ('delivery-plan.json','manifest_sha256'), ('source-coverage.json','coverage_sha256'),
                          ('action-preview.bin','action_request_sha256'), ('action-binding.json','action_binding_sha256')):
        if filename in by_name and by_name[filename]['sha256'] != details[key]:
            raise JournalError('native_blob_digest_mismatch')
    return value


def _claim_clock_policy(value):
    """Extended meaning is explicit in the immutable claim, never duration-inferred."""
    if value['kind'] != 'coordinator_claim':
        raise JournalError('coordinator_claim_missing')
    if value['schema'].endswith('/1'):
        return STRICT_CLOCK
    try:
        policy = clock_policy_from_record(value['details'].get('clock_policy'))
    except ValueError:
        raise JournalError('invalid_journal_clock_policy') from None
    from ..native_config import execution_reservation_for_clock
    if execution_reservation_for_clock(policy) is not None:
        if value['origin'] != 'synthetic_native_test':
            raise JournalError('reserved_game_native_journal_forbidden')
    elif policy != FUNCTIONAL_CLOCK:
        raise JournalError('invalid_journal_clock_policy')
    return policy


def validate_native_causality(record, previous):
    """Links and lifecycle ordering, including transitive cross-attempt data carry."""
    value, details, kind = record.record(), record.details, record.kind
    if previous:
        claim = previous[0].record()
        if value['schema'] != claim['schema'] or value['origin'] != claim['origin']:
            raise JournalError('journal_chain_mismatch')
    else:
        claim = value
    policy = _claim_clock_policy(claim)
    by_id = {prior.record_id: prior for prior in previous}
    linked = []
    for link in value['links']:
        target = by_id.get(link['record_id'])
        if target is None or target.digest != link['digest']:
            raise JournalError('journal_link_missing_or_conflicting')
        tv = target.record()
        if value['scope'] != tv['scope'] or (kind != 'candidate' and
                (value['attempt_id'], value['decision_id']) != (tv['attempt_id'], tv['decision_id'])):
            raise JournalError('native_link_context_mismatch')
        linked.append(target)
    def exact_link(target_kind):
        targets = [r for r in linked if r.kind == target_kind]
        if len(targets) != 1:
            raise JournalError('missing_' + target_kind + '_causal_link')
        return targets[0]
    if kind == 'admission':
        prepared = exact_link('prepared_request')
        if len(linked) != 1 or any(details[k] != prepared.details[k] for k in PREPARED):
            raise JournalError('admission_prepared_mismatch')
    elif kind in ('completion','late_completion','rejected_completion','transport_claim','spawn_claim','spawn_unknown'):
        admission = exact_link('admission')
        if admission.details['request_id'] != details['request_id']:
            raise JournalError('response_admission_mismatch')
    elif kind == 'settlement':
        admission = exact_link('admission')
        if (details['request_id'],details['request_number']) != (admission.details['request_id'],admission.details['request_number']):
            raise JournalError('settlement_admission_mismatch')
        responses = [r for r in linked if r.kind in ('completion','rejected_completion')]
        if details['status'] == 'completed' and len(responses) != 1:
            raise JournalError('completed_requires_matching_response')
        if len(linked) != 1 + len(responses):
            raise JournalError('invalid_settlement_links')
        for response in responses:
            if (response.details['request_id'] != details['request_id'] or
                    admission.link() not in response.record()['links']):
                raise JournalError('settlement_completion_mismatch')
    elif kind == 'candidate':
        if (len(linked) != len(details['request_ids']) or any(r.kind != 'settlement' or
                r.details['status'] != 'completed' or r.details['uncertain'] for r in linked)
                or {r.details['request_id'] for r in linked} != set(details['request_ids'])):
            raise JournalError('candidate_unsettled_lineage')
    elif kind == 'candidate_durable':
        if (len(linked) != len(details['candidate_ids']) or any(r.kind != 'candidate' for r in linked)
                or {r.details['candidate_id'] for r in linked} != set(details['candidate_ids'])):
            raise JournalError('candidate_transaction_lineage_mismatch')
    elif kind == 'activation':
        durable = exact_link('candidate_durable')
        if len(linked) != 1 or details['transaction_id'] != durable.details['transaction_id'] or details['base_revision'] != durable.details['base_revision']:
            raise JournalError('activation_candidate_mismatch')
    elif kind == 'context_settled':
        activation = exact_link('activation')
        if len(linked) != 1 or any(details[k] != activation.details[k] for k in ('transaction_id','revision')):
            raise JournalError('context_settlement_activation_mismatch')
    elif kind in ('action_current_delivery','response_validation'):
        completion = exact_link('completion')
        if completion.details['request_id'] != value['identity']:
            raise JournalError('validation_completion_mismatch')
    elif kind == 'decision_settled' and details['status'] == 'completed':
        completion, settlement = exact_link('completion'), exact_link('settlement')
        if completion.link() not in settlement.record()['links'] or settlement.details['status'] != 'completed':
            raise JournalError('decision_response_unsettled')
    same_context = [r for r in previous if all(r.record()[key] == value[key]
        for key in ('scope', 'attempt_id', 'decision_id'))]
    if not policy.is_strict and kind != 'decision_started' and STAMP <= set(details):
        starts = [r for r in same_context if r.kind == 'decision_started']
        unsent_terminal = kind == 'decision_settled' and details['status'] in ('failed','cancelled') and not starts
        if not unsent_terminal and (len(starts) != 1 or any(details[key] != starts[0].details[key]
                for key in ('deadline','epoch','cancellation_generation'))):
            raise JournalError('original_decision_clock_mismatch')
        if kind == 'transport_claim' and starts and details['completion_started'] < starts[0].details['started']:
            raise JournalError('completion_clock_mismatch')
    terminal = any(r.kind in ('decision_settled','retired') for r in same_context)
    if terminal:
        cleanup = {'late_completion','spawn_unknown','retired','tool_settled'}
        if kind == 'settlement' and details['status'] in ('failed','cancelled') and details['uncertain'] is True:
            cleanup.add('settlement')
        if kind not in cleanup:
            raise JournalError('native_fact_after_terminal_decision')
    if kind == 'actor_bound':
        claims = [r for r in same_context if r.kind == 'spawn_claim'
                  and r.details['request_id'] == details['request_id']]
        if len(claims) != 1 or claims[0].details['claim_id'] != details['claim_id']:
            raise JournalError('actor_spawn_claim_mismatch')
    if kind in ('completion','rejected_completion'):
        admission = exact_link('admission')
        ad, receipt = admission.details, details['receipt']
        if type(receipt) is not dict or any(receipt.get(key) != expected for key, expected in (
                ('request_id',ad['request_id']), ('incarnation',ad['incarnation']),
                ('purpose',ad['purpose']), ('request_sha256',ad['body_sha256']),
                ('manifest_sha256',ad['manifest_sha256']), ('origin',value['origin']),
                ('complete',True))):
            raise JournalError('response_receipt_request_mismatch')
        if value['origin'] == 'native_subagent':
            actors = [r for r in same_context if r.kind == 'actor_bound'
                      and r.details['request_id'] == details['request_id']]
            if (len(actors) != 1 or receipt.get('actor_id') != actors[0].details['actor_id']
                    or receipt.get('genuine_actor') is not True
                    or receipt.get('delivery_evidence') != 'actor_bridge_attestation'
                    or receipt.get('emission_kind') != 'native_typed_tool_result'
                    or receipt.get('evidence_tier') != 'cooperative_actor_bridge_v1'):
                raise JournalError('response_actor_lineage_mismatch')
        elif (receipt.get('genuine_actor') is not False or receipt.get('delivery_evidence') != 'synthetic_test_only'
                or receipt.get('evidence_tier') != 'synthetic_native_test'):
            raise JournalError('synthetic_response_promotion')
        transports = [r for r in same_context if r.kind == 'transport_claim'
                      and r.details['request_id'] == details['request_id']]
        if len(transports) != 1 or details['checked_at'] >= transports[0].details['completion_deadline']:
            raise JournalError('completion_transport_clock_mismatch')
    if kind == 'tool_settled':
        intents = [r for r in same_context if r.kind == 'tool_started'
                   and r.details['call_id'] == details['call_id']]
        if len(intents) != 1 or any(details[k] != intents[0].details[k] for k in ('name','arguments_json')):
            raise JournalError('tool_result_intent_mismatch')
    if kind == 'decision_started':
        if not details['started'] <= details['checked_at'] < details['deadline'] or details['deadline'] - details['started'] > policy.decision_limit + 0.000001:
            raise JournalError('decision_clock_mismatch')
    if kind in ('activation','context_settled','action_current_delivery') and details['checked_at'] >= details['deadline']:
        raise JournalError('late_native_lifecycle_fact')
    if kind == 'transport_claim' and not (details['completion_started'] <= details['checked_at'] < details['completion_deadline']
            <= details['deadline'] and details['completion_deadline'] - details['completion_started'] <= policy.completion_limit + 0.000001):
        raise JournalError('completion_clock_mismatch')
    # Duplicate model requests, claims, outcomes and context transaction facts
    # cannot be made fresh by changing only a journal sequence.
    unique_kinds = {'admission','prepared_request','spawn_claim','actor_bound','spawn_unknown',
                    'settlement','candidate','candidate_durable','activation','context_settled',
                    'decision_started','decision_settled','tool_started','tool_settled'}
    if kind in unique_kinds:
        for prior in previous:
            pv = prior.record()
            if (prior.kind == kind and pv['identity'] == value['identity'] and
                    (kind not in ('tool_started','tool_settled') or pv['decision_id'] == value['decision_id'])):
                raise JournalError('duplicate_native_lifecycle_fact')
