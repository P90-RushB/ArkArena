"""Private immutable MOCK journals, using only the public FileWorkspace API.

The caller owns the stable binding and must never substitute another root to reset
an allowance. This is a trusted application boundary, not an OS-wide run registry
or a hostile-Python sandbox. Inspection never repairs, resumes, or publishes.
"""
from __future__ import annotations

from dataclasses import dataclass, field
import hashlib
import json
import math
import re
from typing import TYPE_CHECKING

from ...workspace import FileWorkspace, RecordSnapshot, WorkspaceScope
from ..types import Scope

if TYPE_CHECKING:
    from .budget import BudgetConfig

SCHEMA = "agentark.context.mock-journal/1"
CLAIM_ID = "mock-coordinator-claim"
RUN_ATTEMPT = "mock-run"
MAX_METADATA_BYTES = 1024 * 1024
MAX_METADATA_NODES = 32768
MAX_METADATA_DEPTH = 24
KINDS = frozenset(("coordinator_claim", "decision_started", "compiled_plan",
    "prepared_request", "admission", "callback_entry", "completion",
    "late_completion", "rejected_completion", "late_rejected_completion", "settlement", "summary_validation", "candidate",
    "candidate_durable", "activation", "decision_settled", "retired"))


class JournalError(ValueError):
    """Closed journal failure; messages never disclose host paths."""
    def __init__(self, code: str):
        self.code = code
        super().__init__(code)


def sha256(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _identity(value):
    if (type(value) is not str or not 1 <= len(value.encode('utf-8')) <= 256
            or any(ord(c) < 32 or ord(c) == 127 for c in value)):
        raise JournalError('invalid_journal_identity')


def _digest(value):
    if type(value) is not str or not re.fullmatch('[0-9a-f]{64}', value):
        raise JournalError('invalid_journal_digest')


def _bounded_json(value):
    pending = [(value, 0)]
    nodes = 0
    while pending:
        item, depth = pending.pop()
        nodes += 1
        if nodes > MAX_METADATA_NODES or depth > MAX_METADATA_DEPTH:
            raise JournalError('journal_metadata_complexity')
        if type(item) is dict:
            if any(type(key) is not str for key in item):
                raise JournalError('invalid_journal_json')
            pending.extend((key, depth + 1) for key in item)
            pending.extend((child, depth + 1) for child in item.values())
        elif type(item) in (tuple, list):
            pending.extend((child, depth + 1) for child in item)
        elif type(item) is str:
            try:
                item.encode('utf-8')
            except UnicodeError:
                raise JournalError('invalid_journal_json') from None
        elif type(item) is float:
            if not math.isfinite(item):
                raise JournalError('invalid_journal_json')
        elif type(item) is int:
            if not -(2**63) <= item < 2**63:
                raise JournalError('invalid_journal_json')
        elif type(item) not in (bool, type(None)):
            raise JournalError('invalid_journal_json')
    chunks = []
    size = 0
    try:
        for chunk in json.JSONEncoder(ensure_ascii=False, allow_nan=False,
                sort_keys=True, separators=(',', ':')).iterencode(value):
            data = chunk.encode('utf-8')
            size += len(data)
            if size > MAX_METADATA_BYTES:
                raise JournalError('journal_metadata_bytes')
            chunks.append(data)
    except (ValueError, UnicodeError, RecursionError):
        raise JournalError('invalid_journal_json') from None
    return b''.join(chunks)


def _parse(raw):
    if type(raw) is not bytes or len(raw) > MAX_METADATA_BYTES:
        raise JournalError('journal_metadata_bytes')
    def pairs(entries):
        out = {}
        for key, val in entries:
            if key in out:
                raise JournalError('duplicate_journal_key')
            out[key] = val
        return out
    # Screen nesting before the stdlib recursive parser is entered.
    depth = 0
    quoted = escaped = False
    try:
        text = raw.decode('utf-8')
        for char in text:
            if quoted:
                if escaped:
                    escaped = False
                elif char == '\\':
                    escaped = True
                elif char == '"':
                    quoted = False
            elif char == '"':
                quoted = True
            elif char in '[{':
                depth += 1
                if depth > MAX_METADATA_DEPTH:
                    raise JournalError('journal_metadata_complexity')
            elif char in ']}':
                depth -= 1
        value = json.loads(text, object_pairs_hook=pairs,
                           parse_constant=lambda _: (_ for _ in ()).throw(JournalError('invalid_journal_json')))
        if _bounded_json(value) != raw:
            raise JournalError('noncanonical_journal_json')
        return value
    except (UnicodeError, RecursionError, json.JSONDecodeError):
        raise JournalError('invalid_journal_json') from None


def _workspace_identity(workspace):
    if not isinstance(workspace, FileWorkspace):
        raise JournalError('file_workspace_required')
    return (str(workspace.root), workspace.run_id, workspace.agent_id)


@dataclass(frozen=True, slots=True)
class RunJournalBinding:
    """Trusted one-run/root/policy handle; replacing it is not supported recovery."""
    workspace: FileWorkspace = field(repr=False, compare=False)
    budget_config: BudgetConfig
    _identity: tuple = field(init=False, repr=False)
    _policy_digest: str = field(init=False, repr=False)

    def __post_init__(self):
        from .budget import BudgetConfig
        if type(self.budget_config) is not BudgetConfig:
            raise JournalError('budget_config_required')
        object.__setattr__(self, '_identity', _workspace_identity(self.workspace))
        object.__setattr__(self, '_policy_digest', self.budget_config.digest)

    @property
    def run_id(self):
        return self._identity[1]

    @property
    def policy_digest(self):
        return self._policy_digest

    def validate(self, workspace=None, config=None):
        if _workspace_identity(self.workspace) != self._identity:
            raise JournalError('bound_workspace_mismatch')
        if workspace is not None and (workspace is not self.workspace or
                _workspace_identity(workspace) != self._identity):
            raise JournalError('bound_workspace_mismatch')
        if config is not None and config.digest != self._policy_digest:
            raise JournalError('bound_budget_policy_mismatch')
        return self.workspace


@dataclass(frozen=True, slots=True)
class JournalRecord:
    record_id: str
    digest: str
    encoded: bytes = field(repr=False)

    def __post_init__(self):
        _digest(self.digest)
        value = _validate_envelope(_parse(self.encoded))
        if self.record_id != value['record_id']:
            raise JournalError('journal_record_identity_mismatch')

    @property
    def kind(self):
        return self.record()['kind']

    @property
    def identity(self):
        return self.record()['identity']

    @property
    def payload(self):
        """A fresh copy; mutating it cannot alter the immutable journal fact."""
        return self.record()['payload']

    @property
    def sequence(self):
        return self.record()['sequence']

    def record(self):
        return _parse(self.encoded)

    def link(self):
        return {'record_id': self.record_id, 'digest': self.digest}


def _record_id(kind, scope, attempt_id, decision_id, identity):
    if kind == 'coordinator_claim':
        return CLAIM_ID
    return 'mock-' + sha256(_bounded_json([kind, scope, attempt_id, decision_id, identity]))


def _validate_envelope(value):
    expected = {'schema', 'origin', 'kind', 'identity', 'record_id', 'sequence',
        'previous_digest', 'coordinator_id', 'clock_domain_id', 'scope',
        'attempt_id', 'decision_id', 'payload', 'blobs'}
    if type(value) is not dict or set(value) != expected or value['schema'] != SCHEMA:
        raise JournalError('invalid_journal_schema')
    if value['origin'] != 'local_mock':
        raise JournalError('journal_origin_mismatch')
    if value['kind'] not in KINDS:
        raise JournalError('invalid_journal_kind')
    for name in ('identity', 'coordinator_id', 'clock_domain_id', 'attempt_id'):
        _identity(value[name])
    if value['decision_id'] is not None:
        _identity(value['decision_id'])
    scope = value['scope']
    if type(scope) is not dict or set(scope) != {'run_id', 'agent_id', 'task_id', 'case_id'}:
        raise JournalError('invalid_journal_scope')
    Scope(**scope)
    for val in scope.values():
        _identity(val)
    if type(value['sequence']) is not int or value['sequence'] < 0:
        raise JournalError('invalid_journal_sequence')
    if value['previous_digest'] is not None:
        _digest(value['previous_digest'])
    expected_id = _record_id(value['kind'], scope, value['attempt_id'], value['decision_id'], value['identity'])
    if value['record_id'] != expected_id:
        raise JournalError('journal_record_identity_mismatch')
    blobs = value['blobs']
    if type(blobs) is not list or len(blobs) > 255:
        raise JournalError('invalid_journal_blobs')
    names = []
    for row in blobs:
        if type(row) is not dict or set(row) != {'name', 'bytes', 'sha256'}:
            raise JournalError('invalid_journal_blobs')
        if type(row['name']) is not str or row['name'] == 'record.json':
            raise JournalError('invalid_journal_blobs')
        if type(row['bytes']) is not int or row['bytes'] < 0:
            raise JournalError('invalid_journal_blobs')
        _digest(row['sha256'])
        names.append(row['name'])
    if names != sorted(set(names)):
        raise JournalError('invalid_journal_blobs')
    _validate_payload(value['kind'], value['payload'], blobs)
    if value['kind'] in ('prepared_request', 'completion', 'late_completion', 'rejected_completion', 'late_rejected_completion') and value['identity'] != value['payload']['details']['request_id']:
        raise JournalError('request_record_identity_mismatch')
    return value


LIFECYCLE_KEYS = {
    'coordinator_claim': set(('run_id', 'budget_policy', 'policy_digest', 'coordinator_id', 'clock_domain_id')),
    'admission': set(('ledger_seq', 'request_number', 'request_id', 'scope', 'attempt_id', 'decision_id', 'purpose', 'plan_id', 'body_sha256', 'output_reserve', 'policy_digest')),
    'settlement': set(('ledger_seq', 'request_number', 'request_id', 'policy_digest', 'status', 'usage', 'uncertain', 'code')),
    'decision_started': set(('decision_identity', 'plan_id', 'lease', 'execution_policy', 'checked_at')),
    'compiled_plan': set(('decision_identity', 'plan_id', 'fingerprint_sha256', 'summary_calls')),
    'callback_entry': set(('request_id', 'stage', 'checked_at', 'clock_domain', 'completion_deadline')),
    'summary_validation': set(('request_id', 'plan_id', 'note_sha256', 'purpose', 'leaf_indices', 'receipt', 'checked_at')),
    'candidate': set(('decision_identity', 'plan_id', 'note_sha256', 'base_revision', 'admission_ids', 'replaced_history_bytes', 'replacement_history_bytes')),
    'candidate_durable': set(('decision_identity', 'plan_id', 'candidate_record_id', 'checked_at', 'clock_domain')),
    'activation': set(('decision_identity', 'plan_id', 'note_sha256', 'revision', 'checked_at', 'clock_domain', 'retirement_generation', 'base_revision', 'admission_ids')),
    'decision_settled': set(('decision_identity', 'plan_id', 'revision', 'checked_at', 'clock_domain', 'retirement_generation', 'admission_ids')),
    'retired': set(('decision_identity', 'plan_id', 'code', 'checked_at', 'clock_domain', 'retirement_generation', 'activation_revision', 'lifecycle_uncertain')),
}

def _validate_payload(kind, payload, blobs):
    if type(payload) is not dict or set(payload) != {'details', 'links'} or type(payload['details']) is not dict or type(payload['links']) is not list:
        raise JournalError('invalid_journal_payload')
    seen = set()
    for link in payload['links']:
        if type(link) is not dict or set(link) != {'record_id', 'digest'}:
            raise JournalError('invalid_journal_link')
        if type(link['record_id']) is not str or not re.fullmatch('[A-Za-z0-9_-]{1,128}', link['record_id']):
            raise JournalError('invalid_journal_link')
        _digest(link['digest'])
        if link['record_id'] in seen:
            raise JournalError('duplicate_journal_link')
        seen.add(link['record_id'])
    details = payload['details']
    if kind in LIFECYCLE_KEYS and set(details) != LIFECYCLE_KEYS[kind]:
        raise JournalError('invalid_' + kind + '_schema')
    for name in ('plan_id', 'body_sha256', 'note_sha256', 'fingerprint_sha256', 'policy_digest', 'decision_identity'):
        if name in details:
            _digest(details[name])
    for name in ('ledger_seq', 'request_number', 'output_reserve', 'ordinal', 'summary_calls', 'base_revision', 'revision', 'retirement_generation', 'replaced_history_bytes', 'replacement_history_bytes'):
        if name in details and (type(details[name]) is not int or details[name] < 0):
            raise JournalError('invalid_journal_integer')
    if 'checked_at' in details and type(details['checked_at']) not in (int, float):
        raise JournalError('invalid_journal_time')
    if 'clock_domain' in details:
        _identity(details['clock_domain'])
    if 'admission_ids' in details:
        ids = details['admission_ids']
        if type(ids) is not list or any(type(item) is not str for item in ids) or len(ids) != len(set(ids)):
            raise JournalError('invalid_journal_admission_ids')
        for item in ids:
            _identity(item)
    if kind == 'callback_entry':
        if details['stage'] not in ('intent', 'entered'):
            raise JournalError('invalid_callback_stage')
        if type(details['completion_deadline']) not in (int, float):
            raise JournalError('invalid_journal_time')
    if kind == 'prepared_request':
        if set(details) != {'request_id', 'plan_id', 'purpose', 'body_sha256', 'ordinal'}:
            raise JournalError('invalid_prepared_schema')
        _identity(details['request_id']); _digest(details['plan_id']); _digest(details['body_sha256'])
        if details['purpose'] not in ('summary_leaf', 'summary_merge') or type(details['ordinal']) is not int or details['ordinal'] < 0:
            raise JournalError('invalid_prepared_schema')
        if not any(row['name'] == 'request.bin' and row['sha256'] == details['body_sha256'] for row in blobs):
            raise JournalError('prepared_body_mismatch')
    elif kind in ('rejected_completion', 'late_rejected_completion'):
        if set(details) != {'request_id', 'reason', 'observed_bytes', 'cap_bytes', 'usage', 'finish_reason', 'raw_body_retained', 'full_body_hash'}:
            raise JournalError('invalid_rejected_completion_schema')
        _identity(details['request_id'])
        if (details['reason'] != 'raw_response_bytes' or type(details['observed_bytes']) is not int
                or type(details['cap_bytes']) is not int or not 0 < details['cap_bytes'] < details['observed_bytes']
                or type(details['usage']) not in (dict, type(None)) or type(details['finish_reason']) is not str
                or len(details['finish_reason']) > 256 or blobs or details['raw_body_retained'] is not False
                or details['full_body_hash'] != 'not_computed'):
            raise JournalError('invalid_rejected_completion_schema')
    elif kind in ('completion', 'late_completion'):
        if set(details) != {'request_id', 'body_sha256', 'finish_reason', 'usage'}:
            raise JournalError('invalid_completion_schema')
        _identity(details['request_id']); _digest(details['body_sha256'])
        if type(details['finish_reason']) is not str or len(details['finish_reason']) > 256 or type(details['usage']) not in (dict, type(None)):
            raise JournalError('invalid_completion_schema')
        if not any(row['name'] == 'response.bin' and row['sha256'] == details['body_sha256'] for row in blobs):
            raise JournalError('completion_body_mismatch')


def _read_one(workspace, row):
    """One bounded public view per record; never use filesystem record paths."""
    attempt = row['scope']['attempt_id']
    view = workspace.begin(allowed_attempt_ids=(attempt,))
    try:
        raw = view.read_bytes('records/' + row['record_id'] + '/record.json')['data']
        value = _validate_envelope(_parse(raw))
        if value['record_id'] != row['record_id']:
            raise JournalError('journal_record_identity_mismatch')
        expected_scope = WorkspaceScope(value['scope']['run_id'], value['attempt_id'],
            value['scope']['agent_id'], value['decision_id'], 'mock_private_audit')
        if row['scope'] != {name: getattr(expected_scope, name) for name in expected_scope.__dataclass_fields__}:
            raise JournalError('journal_scope_mismatch')
        files = [('record.json', raw)]
        # The declared file count forbids unlinked extra private sidecars.
        if row['file_count'] != len(value['blobs']) + 1:
            raise JournalError('journal_blob_manifest_mismatch')
    finally:
        view.close()
    for blob in value['blobs']:
        view = workspace.begin(allowed_attempt_ids=(attempt,))
        try:
            data = view.read_bytes('records/' + row['record_id'] + '/' + blob['name'])['data']
        finally:
            view.close()
        if len(data) != blob['bytes'] or sha256(data) != blob['sha256']:
            raise JournalError('journal_blob_digest_mismatch')
        files.append((blob['name'], data))
    snapshot = RecordSnapshot(row['record_id'], tuple(files))
    if snapshot.digest != row['digest']:
        raise JournalError('journal_record_digest_mismatch')
    return JournalRecord(row['record_id'], row['digest'], raw)


def read_private_records(workspace):
    """Bounded, write-free trusted enumeration through the public API only.

    Workspace limits remain enforced. Opening fresh read views does not enlarge
    file/record/total-storage limits; it avoids treating an auditor as one model
    tool conversation. No view is returned to callbacks or model tools.
    """
    if not isinstance(workspace, FileWorkspace):
        raise JournalError('file_workspace_required')
    read_only = FileWorkspace.open_existing(workspace.root, run_id=workspace.run_id,
        agent_id=workspace.agent_id, limits=workspace.limits)
    description = read_only.describe()
    count = description['record_count']
    if count > read_only.limits.max_records:
        raise JournalError('journal_record_quota')
    rows = []
    offset = 0
    while len(rows) < count:
        view = read_only.begin(allowed_attempt_ids=tuple(description['attempt_ids']))
        try:
            page = view.list_records(offset=offset, limit=100)
        finally:
            view.close()
        rows.extend(page['records'])
        if len(rows) > count:
            raise JournalError('journal_changed_during_inspection')
        next_offset = page['next_offset']
        if next_offset is None:
            break
        if type(next_offset) is not int or next_offset <= offset:
            raise JournalError('invalid_journal_pagination')
        offset = next_offset
    if len(rows) != count:
        raise JournalError('journal_changed_during_inspection')
    result = tuple(_read_one(read_only, row) for row in rows)
    after = read_only.describe()
    if any(after[key] != description[key] for key in ('record_count', 'published_bytes', 'archive_storage_bytes')):
        raise JournalError('journal_changed_during_inspection')
    return result


class PrivateJournal:
    """One trusted private single-writer lane; never passed into model input."""
    def __init__(self, workspace, scope, *, coordinator_id, clock_domain_id,
                 on_failure=None, run_journal=False):
        if type(scope) is not Scope or (scope.run_id, scope.agent_id) != (workspace.run_id, workspace.agent_id):
            raise JournalError('journal_scope_mismatch')
        _identity(coordinator_id); _identity(clock_domain_id)
        self.workspace = workspace
        self.scope = scope
        self.coordinator_id = coordinator_id
        self.clock_domain_id = clock_domain_id
        self._workspace_binding = _workspace_identity(workspace)
        self._records = {}
        self._sequence = 0
        self._previous = None
        self._on_failure = on_failure
        self._run_journal = run_journal
        self._write_uncertain = False

    def append(self, kind, identity, payload, *, attempt_id, decision_id=None, files=()):
        if self._write_uncertain:
            raise JournalError('journal_write_uncertain')
        if kind not in KINDS or (kind in ('coordinator_claim', 'admission', 'settlement') and not self._run_journal):
            raise JournalError('invalid_journal_kind')
        if _workspace_identity(self.workspace) != self._workspace_binding:
            raise JournalError('bound_workspace_mismatch')
        _identity(identity); _identity(attempt_id)
        if decision_id is not None:
            _identity(decision_id)
        if type(payload) is not dict or type(files) is not tuple:
            raise JournalError('invalid_journal_payload')
        if any(type(pair) is not tuple or len(pair) != 2 or type(pair[1]) is not bytes for pair in files):
            raise JournalError('immutable_journal_bytes_required')
        names = [pair[0] for pair in files]
        if 'record.json' in names or len(names) != len(set(names)):
            raise JournalError('invalid_journal_blobs')
        record_id = _record_id(kind, self.scope.record(), attempt_id, decision_id, identity)
        existing = self._records.get(record_id)
        sequence = existing.sequence if existing is not None else self._sequence
        previous = existing.record()['previous_digest'] if existing is not None else self._previous
        value = {'schema': SCHEMA, 'origin': 'local_mock', 'kind': kind, 'identity': identity, 'record_id': record_id,
            'sequence': sequence, 'previous_digest': previous, 'coordinator_id': self.coordinator_id,
            'clock_domain_id': self.clock_domain_id, 'scope': self.scope.record(),
            'attempt_id': attempt_id, 'decision_id': decision_id, 'payload': payload,
            'blobs': [{'name': name, 'bytes': len(data), 'sha256': sha256(data)} for name, data in sorted(files)]}
        raw = _bounded_json(value)
        _validate_envelope(_parse(raw))
        snapshot = RecordSnapshot(record_id, (('record.json', raw),) + files)
        if existing is not None and (existing.digest != snapshot.digest or existing.encoded != raw):
            raise JournalError('immutable_journal_conflict')
        scope = WorkspaceScope(self.scope.run_id, attempt_id, self.scope.agent_id, decision_id, 'mock_private_audit')
        try:
            receipt = self.workspace.publish(snapshot, scope)
            if receipt['digest'] != snapshot.digest:
                raise JournalError('journal_publish_digest_mismatch')
            # FileWorkspace publish verifies exact bytes and fsync before return.
        except BaseException:
            # A publish-then-raise may already have committed this ordinal. Never
            # append a different fact at that ordinal or silently retry/resume.
            self._write_uncertain = True
            if self._on_failure is not None:
                self._on_failure('journal_write_uncertain')
            raise
        record = JournalRecord(record_id, snapshot.digest, raw)
        if existing is None:
            self._sequence += 1
            self._previous = record.digest
            self._records[record_id] = record
        return record

    def contains(self, record):
        return type(record) is JournalRecord and self._records.get(record.record_id) == record


def validate_record_chain(records, *, coordinator_id, clock_domain_id):
    ordered = sorted(records, key=lambda row: row.sequence)
    previous = None
    for sequence, record in enumerate(ordered):
        value = _validate_envelope(record.record())
        if (value['sequence'] != sequence or value['previous_digest'] != previous or
                value['coordinator_id'] != coordinator_id or value['clock_domain_id'] != clock_domain_id):
            raise JournalError('journal_chain_inconsistent')
        previous = record.digest
    return tuple(ordered)


async def inspect_mock_journal_read_only(binding, audit_workspaces=()):
    """Return audit evidence only; no write, callback, clock check, or restart."""
    from .budget import inspect_ledger_read_only
    return await inspect_ledger_read_only(binding, audit_workspaces)
