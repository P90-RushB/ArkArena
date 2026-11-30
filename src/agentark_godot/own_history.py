"""Durable owned-event archives with private source / committed role projections.

The vault is the bounded ``own-history/<sha256(run_id)>`` child of the SAME
FileWorkspace root. Restoring that root restores raw evidence, pending objects,
quota accounting and model access together. It is not a second unmetered store.
"""
from __future__ import annotations

import asyncio
from contextlib import ExitStack, contextmanager, nullcontext
from contextvars import ContextVar
import copy
from dataclasses import asdict, dataclass, replace
import hashlib
import json
import os
import re
import time
import threading

if os.name == 'posix':
    import fcntl

from . import numeric_json as numeric
from .strategy_delivery import (OwnEventBatch, OwnEventCollector, DELIVERY_CAPABILITY,
    OWN_BATCH, BATCH_TARGET_BYTES, MAX_BATCH_BYTES, PAGE_BYTES, MAX_ROLE_FACTS,
    stream_id, validate_batch_payload, validate_episode, validate_roster,
    validate_streams, iter_journal_entries)
from .workspace import (FileWorkspace, WorkspaceScope, WorkspaceLimits, RecordSnapshot, WorkspaceError,
    _MAGIC, _HEADER_LIMIT, _json, _parse, _sha, _fail, _subdir, _open_directory,
    _file, _read, _exists, _entries, _regular, _metadata, _public_record, _record_id,
    _fs, _initialize_lock, _is_private, _lock_file, _open_file)

ARCHIVE_SCHEMA = 'agentark.own_event_archive/0.1'
INDEX_SCHEMA = 'agentark.own_history_index/0.1'
PROJECTION_SCHEMA = 'agentark.own_history_projection/0.1'
PROVENANCE_SCHEMA = 'agentark.own_event_provenance/0.1'
COMMIT_SCHEMA = 'agentark.own_event_commit/0.1'
ADMISSION_SCHEMA = 'agentark.own_history_admission/0.1'
_RAW_MAGIC = b'AGOH0001'
_PRIVATE_FORMAT = 'agentark.workspace.private-own-history/1'
_PHYSICAL_LIMITS = WorkspaceLimits()
_HEX = re.compile(r'[0-9a-f]{64}\Z')
_BODY_KEYS = frozenset(('action_id', 'status', 'effective_tick', 'reason', 'schema', 'phase',
    'code', 'message', 'line', 'column', 'source_path', 'fact_scope', 'recoverable', 'cleanup_confirmed',
    'decision_consumed', 'wire_action_attempt_created', 'backend_invoked',
    'task_opportunity_consumed', 'world_advanced', 'applied', 'user_code_may_have_run',
    'call_index', 'name', 'result', 'value', 'cleanup_required',
    'failed_callback_commands_applied', 'native_side_effects_unknown', 'repair_decision',
    'outer_decision_consumed', 'local_call_admitted', 'boundary_committed',
    'terminated', 'truncated'))
_OWNER_KEYS = frozenset(('agent', 'action_id', 'source_hash', 'generation', 'attempt', 'submitted_tick'))
_DIAGNOSTIC_KEYS = frozenset(('owner', 'action_id', 'status', 'phase', 'code', 'message',
    'line', 'column', 'source_path', 'fact_scope', 'cleanup_required', 'cleanup_confirmed',
    'repair_decision', 'recoverable', 'user_code_may_have_run', 'native_side_effects_unknown',
    'failed_callback_commands_applied'))
_CORE_DOMAIN = b'agentark.own_closure_core/0.1\x00'
_INVENTORY_DOMAIN = b'agentark.own_inventory/0.1\x00'


def _canonical_fingerprint(value):
    """Supplementary exact fingerprint, NOT a new record canonicalizer/seal.

    Differentially matches the existing ASCII canonical JSON bytes while
    escaping strings in <=16KiB scalar chunks (<=192KiB temporary escape text).
    No full journal blob, tag tree, normalization or deep clone is materialized.
    """
    numeric.measure(value, max_bytes=numeric.MAX_SNAPSHOT_BYTES, max_nodes=numeric.MAX_SNAPSHOT_NODES)
    digest = hashlib.sha256(_CORE_DOMAIN)
    def string(text):
        digest.update(b'"')
        for offset in range(0, len(text), 16384):
            digest.update(json.encoder.encode_basestring_ascii(text[offset:offset + 16384])[1:-1].encode('ascii'))
        digest.update(b'"')
    def visit(item):
        kind = type(item)
        if kind is str: string(item)
        elif kind is dict:
            digest.update(b'{')
            for index, key in enumerate(sorted(item)):
                if index: digest.update(b',')
                string(key); digest.update(b':'); visit(item[key])
            digest.update(b'}')
        elif kind is list:
            digest.update(b'[')
            for index, child in enumerate(item):
                if index: digest.update(b',')
                visit(child)
            digest.update(b']')
        else:
            # Validated builtin scalars have bounded encodings; stdlib uses the
            # identical finite float/int/bool/null spelling in canonical().
            digest.update(json.dumps(item, allow_nan=False, separators=(',', ':')).encode('ascii'))
    visit(value)
    return digest.hexdigest()


@dataclass(frozen=True)
class OwnHistoryRecovery:
    """In-memory exact recipe for ONE already-attempted immutable transaction.

    Publication failures attach this bounded object as ``own_history_recovery``.
    No unmetered recipe sidecar is written. If this is lost, recovery requires an
    independently retained authoritative source reproducing IDENTICAL bytes;
    an unknown original remains quarantined, never guessed or deleted.
    """
    run_id: str
    raw: bytes
    projections: tuple[tuple[str, bytes], ...]

    def __post_init__(self):
        if (type(self.run_id) is not str or type(self.raw) is not bytes or
                type(self.projections) is not tuple or len(self.projections) > 16 or
                any(type(row) is not tuple or len(row) != 2 or type(row[0]) is not str or type(row[1]) is not bytes for row in self.projections) or
                len({row[0] for row in self.projections}) != len(self.projections) or
                len(self.raw) + sum(len(row[1]) for row in self.projections) > 64 * 1024 * 1024):
            _fail('invalid_own_history_recovery')


def _recipe_record(data, magic):
    if len(data) < 16 or len(data) > _PHYSICAL_LIMITS.max_record_bytes + _HEADER_LIMIT + 16 or data[:8] != magic:
        _fail('invalid_own_history_recovery')
    length = int.from_bytes(data[8:16], 'big')
    if not 1 <= length <= _HEADER_LIMIT or 16 + length > len(data): _fail('invalid_own_history_recovery')
    metadata = _parse(data[16:16 + length])
    try:
        _record_id(metadata['record_id']); _hex(metadata['digest'])
        files = metadata['files']; offset = 0; names = []
        if type(files) is not list or not 1 <= len(files) <= _PHYSICAL_LIMITS.max_record_files: _fail('record_quota')
        for item in files:
            if type(item) is not dict or set(item) != {'path', 'bytes', 'sha256', 'offset'}: _fail('invalid_own_history_recovery')
            count = item['bytes']; _hex(item['sha256'])
            if type(count) is not int or not 0 <= count <= _PHYSICAL_LIMITS.max_record_file_bytes or type(item['offset']) is not int or item['offset'] != offset:
                _fail('invalid_own_history_recovery')
            if _sha(data[16 + length + offset:16 + length + offset + count]) != item['sha256']:
                _fail('invalid_own_history_recovery')
            names.append(item['path']); offset += count
        from .workspace import _paths
        _paths(names)
        if (names != sorted(names) or type(metadata['file_count']) is not int or metadata['file_count'] != len(files) or
                type(metadata['bytes']) is not int or metadata['bytes'] != offset or offset > _PHYSICAL_LIMITS.max_record_bytes or
                16 + length + offset != len(data) or metadata['digest'] != _sha(_json([[i['path'], i['bytes'], i['sha256']] for i in files]))):
            _fail('invalid_own_history_recovery')
    except (KeyError, TypeError, ValueError):
        _fail('invalid_own_history_recovery')
    return metadata


def _recipe_files(data, metadata):
    base = 16 + int.from_bytes(data[8:16], 'big')
    return {item['path']: data[base + item['offset']:base + item['offset'] + item['bytes']]
            for item in metadata['files']}


def _recipe_scope_limits(metadata, workspace):
    limits = workspace.limits
    if (metadata['file_count'] > limits.max_record_files or metadata['bytes'] > limits.max_record_bytes or
            any(item['bytes'] > limits.max_record_file_bytes for item in metadata['files'])):
        _fail('record_quota')


def _recovery_inventory(workspace, owner_fd, recipe):
    if not isinstance(recipe, OwnHistoryRecovery) or recipe.run_id != workspace.run_id:
        _fail('invalid_own_history_recovery')
    raw = _recipe_record(recipe.raw, _RAW_MAGIC)
    required = {'format', 'record_id', 'digest', 'run_id', 'scopes', 'files', 'file_count',
                'bytes', 'entry_bytes', 'projections', 'payload_sha256', 'kind'}
    if set(raw) != required or raw['format'] != ARCHIVE_SCHEMA or raw['run_id'] != workspace.run_id:
        _fail('invalid_own_history_recovery')
    try:
        scopes = [WorkspaceScope(**scope) for scope in raw['scopes']]
    except (KeyError, TypeError, ValueError): _fail('invalid_own_history_recovery')
    if (not 1 <= len(scopes) <= 16 or len({s.agent_id for s in scopes}) != len(scopes) or
            any(s.run_id != workspace.run_id for s in scopes)):
        _fail('invalid_own_history_recovery')
    agents = tuple(scope.agent_id for scope in scopes)
    if (type(raw['entry_bytes']) is not dict or set(raw['entry_bytes']) != set(agents) or
            any(type(count) is not int or count < 0 for count in raw['entry_bytes'].values())):
        _fail('invalid_own_history_recovery')
    if workspace.agent_id in agents: _recipe_scope_limits(raw, workspace)
    contents = _recipe_files(recipe.raw, raw)
    try:
        commit = _parse(contents['commit.json'])
        if (type(commit) is not dict or set(commit) != {'schema', 'raw_record_id', 'payload_sha256', 'provenance', 'projections'} or
                commit['schema'] != COMMIT_SCHEMA or commit['raw_record_id'] != raw['record_id'] or
                commit['payload_sha256'] != raw['payload_sha256'] or commit['projections'] != raw['projections']):
            _fail('invalid_own_history_recovery')
        if raw['kind'] == 'batch':
            pages = sorted(key for key in contents if key.startswith('pages/'))
            if pages != ['pages/%04d.bin' % n for n in range(len(pages))] or not pages:
                _fail('invalid_own_history_recovery')
            source = b''.join(contents[key] for key in pages)
            if _sha(source) != raw['payload_sha256'] or raw['record_id'] != 'ownraw-' + _sha(source):
                _fail('invalid_own_history_recovery')
            payload, _ = numeric.decode_frame_with_metrics(source, max_bytes=MAX_BATCH_BYTES, max_nodes=numeric.MAX_SNAPSHOT_NODES)
            validate_batch_payload(payload, episode=payload['episode'], agents=agents)
            if len(source) > BATCH_TARGET_BYTES and len(payload['entries']) != 1:
                _fail('invalid_own_history_recovery')
            charges = {agent: 0 for agent in agents}
            for entry in payload['entries']:
                charges[entry['agent']] += len(numeric.encode_fragment(entry, root_depth=2,
                    max_bytes=MAX_BATCH_BYTES, max_nodes=numeric.MAX_SNAPSHOT_NODES))
            if charges != raw['entry_bytes']: _fail('invalid_own_history_recovery')
        elif raw['kind'] in ('presentation', 'closure'):
            if any(raw['entry_bytes'].values()) or _sha(contents[raw['kind'] + '.json']) != raw['payload_sha256']:
                _fail('invalid_own_history_recovery')
        else: _fail('invalid_own_history_recovery')
    except (KeyError, TypeError, ValueError):
        _fail('invalid_own_history_recovery')
    raw_name = _sha(raw['record_id'].encode()) + '.record'; mapping = {}; attempted = False
    with _vault(workspace) as vault:
        if vault is not None:
            if _exists(vault, raw_name):
                if _read(vault, raw_name, len(recipe.raw)) != recipe.raw: _fail('immutable_record_conflict')
                attempted = True
            pending_name = 'pending-' + raw_name
            if _exists(vault, pending_name):
                if not recipe.raw.startswith(_read(vault, pending_name, len(recipe.raw))): _fail('immutable_record_conflict')
                mapping[('raw', pending_name)] = (raw, recipe.raw); attempted = True
    projection_rows = []
    with _open_directory(workspace.root) as root, _subdir(root, 'owners') as owners:
        for agent, packed in recipe.projections:
            metadata = _recipe_record(packed, _MAGIC)
            try: scope = WorkspaceScope(**metadata['scope'])
            except (KeyError, TypeError, ValueError): _fail('invalid_own_history_recovery')
            if (metadata.get('format') != 'agentark.workspace.record/1' or scope.agent_id != agent or
                    scope not in scopes or 'own_history' not in metadata): _fail('invalid_own_history_recovery')
            if agent == workspace.agent_id: _recipe_scope_limits(metadata, workspace)
            _validate_admission(metadata['own_history'])
            projection_rows.append({'agent': agent, 'record_id': metadata['record_id'], 'digest': metadata['digest']})
            owner_key = _sha(_json([workspace.run_id, agent]))
            with _subdir(owners, owner_key, private=True) as owner:
                binding = _parse(_read(owner, 'binding.json', 4096))
                if binding != {'format': 'agentark.workspace.owner/1', 'run_id': workspace.run_id, 'agent_id': agent}:
                    _fail('workspace_binding_mismatch')
                name = _sha(metadata['record_id'].encode()) + '.record'
                with _subdir(owner, 'records', private=True) as records:
                    if _exists(records, name):
                        if _read(records, name, len(packed)) != packed: _fail('immutable_record_conflict')
                        attempted = True
                if _exists(owner, 'own-history-pending'):
                    with _subdir(owner, 'own-history-pending', private=True) as pending:
                        if _exists(pending, name):
                            if not packed.startswith(_read(pending, name, len(packed))): _fail('immutable_record_conflict')
                            attempted = True
                            if agent == workspace.agent_id: mapping[('projection', name)] = (metadata, packed)
    if raw['projections'] != projection_rows or not attempted:
        _fail('own_history_recovery_requires_existing_transaction')
    return mapping


def _hex(value):
    if type(value) is not str or _HEX.fullmatch(value) is None:
        _fail('invalid_own_history_metadata')
    return value


def _validate_admission(value):
    if (type(value) is not dict or set(value) != {'schema', 'raw_record_id', 'commit_sha256'} or
            value['schema'] != ADMISSION_SCHEMA):
        _fail('invalid_own_history_admission')
    _record_id(value['raw_record_id']); _hex(value['commit_sha256'])


def project_fact(entry):
    """Deletion-only at defined schema paths; task result/value stays opaque."""
    fact = entry['fact']
    projected = {key: fact[key] for key in fact if key in _BODY_KEYS}
    if 'owner' in fact:
        if type(fact['owner']) is not dict or fact['owner'].get('agent', entry['agent']) != entry['agent']:
            _fail('own_history_owner_mismatch')
        projected['owner'] = {key: value for key, value in fact['owner'].items() if key in _OWNER_KEYS}
    # Validate the exact original fact before ordinary serialization and never
    # recursively strip legitimate user keys such as result.episode or .owner.
    measured = numeric.measure(fact, root_depth=3)
    body = _json(projected)
    if len(body) > measured.byte_length:
        _fail('own_history_projection_dominance_failed')
    return body


@contextmanager
def _windows_vault(histories, key, *, create):
    with ExitStack() as opened:
        if not create and not _exists(histories, '.init.lock'):
            if not _exists(histories, key):
                yield None
                return
            if not _exists(histories, '.init.lock'):
                _fail('own_history_vault_unavailable')
        with _lock_file(histories, '.init.lock', create=create):
            if not create and not _exists(histories, key):
                vault = None
            else:
                vault = opened.enter_context(_subdir(histories, key, create=create, private=True))
                if create and not _exists(vault, '.lock'):
                    _initialize_lock(vault, '.lock')
        if vault is None:
            yield None
        else:
            with _lock_file(vault, '.lock'):
                yield vault


@contextmanager
def _vault(workspace, *, create=False):
    with _open_directory(workspace.root, create=create) as root:
        if os.name == 'nt' and not _is_private(_fs.fstat(root)):
            _fail('workspace_root_not_private')
        if not create and not _exists(root, 'own-history'):
            yield None; return
        with _subdir(root, 'own-history', create=create, private=True) as histories:
            key = _sha(workspace.run_id.encode('utf-8'))
            if os.name == 'nt':
                try:
                    with _windows_vault(histories, key, create=create) as vault:
                        yield vault
                except OSError:
                    _fail('own_history_vault_unavailable')
                return
            with ExitStack() as opened:
                lock = None
                vault = None
                try:
                    # Readers must not observe the creator's mkdir -> .lock
                    # initialization gap. Lock the existing parent directory,
                    # not a second file whose creation would have the same race.
                    # Release it BEFORE waiting for the per-vault transaction
                    # lock, retaining the established workspace -> vault order.
                    fcntl.flock(histories, fcntl.LOCK_EX)
                    try:
                        if create or _exists(histories, key):
                            vault = opened.enter_context(_subdir(histories, key, create=create, private=True))
                            lock = os.open('.lock', (os.O_RDWR | os.O_CREAT if create else os.O_RDONLY) |
                                           os.O_NOFOLLOW | os.O_CLOEXEC, 0o600, dir_fd=vault)
                            _regular(os.fstat(lock), 0, private=True)
                    finally:
                        fcntl.flock(histories, fcntl.LOCK_UN)
                    if vault is None:
                        yield None; return
                    fcntl.flock(lock, fcntl.LOCK_EX)
                    yield vault
                except OSError:
                    _fail('own_history_vault_unavailable')
                finally:
                    if lock is not None:
                        fcntl.flock(lock, fcntl.LOCK_UN); os.close(lock)


def _vault_entries(vault, limit):
    return [name for name in _entries(vault, limit + 1) if name != '.lock']


def _record_parts(snapshot, scope, *, admission=None):
    metadata = _metadata(scope, snapshot)
    # A deterministic honest sentinel makes interrupted byte-prefix recovery
    # exact; there is no invented wall-clock provenance in an original fact.
    metadata['created_at'] = 'not_recorded'
    if admission is not None:
        _validate_admission(admission); metadata['own_history'] = admission
    header = _json(metadata)
    if len(header) > _HEADER_LIMIT: _fail('record_metadata_quota')
    return metadata, _MAGIC + len(header).to_bytes(8, 'big') + header + b''.join(data for _, data in snapshot.files)


def _raw_parts(snapshot, *, run_id, scopes, entry_bytes, projections, payload_sha256, kind='batch'):
    offset = 0; files = []
    for name, data in snapshot.files:
        files.append({'path': name, 'bytes': len(data), 'sha256': _sha(data), 'offset': offset}); offset += len(data)
    metadata = {'format': ARCHIVE_SCHEMA, 'record_id': snapshot.record_id, 'digest': snapshot.digest,
        'run_id': run_id, 'scopes': [asdict(scopes[a]) for a in scopes], 'files': files,
        'file_count': len(files), 'bytes': offset, 'entry_bytes': entry_bytes,
        'projections': projections, 'payload_sha256': payload_sha256, 'kind': kind}
    header = _json(metadata)
    if len(header) > _HEADER_LIMIT: _fail('record_metadata_quota')
    packed = _RAW_MAGIC + len(header).to_bytes(8, 'big') + header + b''.join(data for _, data in snapshot.files)
    return metadata, packed


# Transaction-local only: never retain validation across lock release, failed
# admission, retries, readers, or publish calls. Inherited contexts cannot reuse
# another thread/task's mutable cache.
_RAW_VALIDATIONS = ContextVar('own_history_raw_validations', default=None)
# Best-effort acceleration only, not a second history-sized memory archive.
_RAW_VALIDATION_CACHE_BYTES = 8 * 1024 * 1024
_RAW_VALIDATION_CACHE_RECORDS = 1024


def _validation_owner():
    try:
        task = asyncio.current_task()
    except RuntimeError:
        task = None
    return threading.get_ident(), task


@contextmanager
def _share_raw_validations():
    token = _RAW_VALIDATIONS.set((_validation_owner(), {'entries': {}, 'bytes': 0, 'count': 0}))
    try:
        yield
    finally:
        _RAW_VALIDATIONS.reset(token)


def _load_raw(vault, name, workspace, *, verify_files=False, partial=False, _borrow=False):
    context = _RAW_VALIDATIONS.get()
    cache = context[1] if context is not None and context[0] == _validation_owner() else None
    # Pending objects can be repaired during the transaction. Always reread them.
    if cache is None or partial:
        return _load_raw_uncached(vault, name, workspace,
                                  verify_files=verify_files, partial=partial)
    limit = _PHYSICAL_LIMITS.max_record_bytes + _HEADER_LIMIT + 16
    with _file(vault, name, limit) as (opened, actual_size):
        stat = _fs.fstat(opened)
        signature = (stat.st_dev, stat.st_ino, stat.st_size,
                     stat.st_mtime_ns, stat.st_ctime_ns)
        key = (signature, name, workspace.run_id, verify_files)
        for limits, result in cache['entries'].get(key, ()):
            owners = {scope['agent_id'] for scope in result[0]['scopes']}
            effective = workspace.limits if workspace.agent_id in owners else _PHYSICAL_LIMITS
            if effective == limits:
                # Only the inventory reducer borrows this internal immutable-by-
                # convention value; it returns fresh rows with copied scalar scopes.
                return result if _borrow else copy.deepcopy(result)
        result = _decode_raw(opened, actual_size, name, workspace,
                             verify_files=verify_files, partial=False)
        after = _fs.fstat(opened)
        if signature != (after.st_dev, after.st_ino, after.st_size,
                         after.st_mtime_ns, after.st_ctime_ns):
            _fail('own_history_integrity_error')
        owners = {scope['agent_id'] for scope in result[0]['scopes']}
        effective = workspace.limits if workspace.agent_id in owners else _PHYSICAL_LIMITS
        if (cache['count'] < _RAW_VALIDATION_CACHE_RECORDS and
                cache['bytes'] + actual_size <= _RAW_VALIDATION_CACHE_BYTES):
            cache['entries'].setdefault(key, []).append((effective, copy.deepcopy(result)))
            cache['bytes'] += actual_size
            cache['count'] += 1
        return result


def _load_raw_uncached(vault, name, workspace, *, verify_files=False, partial=False):
    """Bounded header + exact private files; partial objects reserve full cost."""
    limit = _PHYSICAL_LIMITS.max_record_bytes + _HEADER_LIMIT + 16
    with _file(vault, name, limit) as (opened, actual_size):
        return _decode_raw(opened, actual_size, name, workspace,
                           verify_files=verify_files, partial=partial)


def _decode_raw(opened, actual_size, name, workspace, *, verify_files, partial):
    prefix = _fs.pread(opened, 16, 0)
    if len(prefix) < 16 and (_RAW_MAGIC.startswith(prefix) or prefix[:8] == _RAW_MAGIC):
        _fail('incomplete_own_history_header')
    if len(prefix) != 16 or prefix[:8] != _RAW_MAGIC: _fail('invalid_own_history_metadata')
    size = int.from_bytes(prefix[8:], 'big')
    if not 1 <= size <= _HEADER_LIMIT: _fail('invalid_own_history_metadata')
    header = _fs.pread(opened, size, 16)
    if len(header) != size: _fail('incomplete_own_history_header')
    metadata = _parse(header)
    required = {'format', 'record_id', 'digest', 'run_id', 'scopes', 'files', 'file_count',
                'bytes', 'entry_bytes', 'projections', 'payload_sha256', 'kind'}
    if type(metadata) is not dict or set(metadata) != required or metadata['format'] != ARCHIVE_SCHEMA or metadata['run_id'] != workspace.run_id:
        _fail('invalid_own_history_metadata')
    _record_id(metadata['record_id']); _hex(metadata['digest']); _hex(metadata['payload_sha256'])
    expected_name = _sha(metadata['record_id'].encode()) + '.record'
    if name not in (expected_name, 'pending-' + expected_name): _fail('own_history_identity_mismatch')
    scopes = metadata['scopes']; entries = metadata['entry_bytes']; projections = metadata['projections']
    if type(scopes) is not list or not 1 <= len(scopes) <= 16 or type(entries) is not dict or type(projections) is not list:
        _fail('invalid_own_history_metadata')
    owners = []
    for scope in scopes:
        try: parsed = WorkspaceScope(**scope)
        except (TypeError, ValueError): _fail('invalid_own_history_metadata')
        if parsed.run_id != workspace.run_id or parsed.agent_id in owners: _fail('own_history_identity_mismatch')
        owners.append(parsed.agent_id)
    if set(entries) != set(owners) or any(type(v) is not int or v < 0 for v in entries.values()):
        _fail('invalid_own_history_charges')
    limits = workspace.limits if workspace.agent_id in owners else _PHYSICAL_LIMITS
    items = metadata['files']
    if type(items) is not list or not 1 <= len(items) <= min(limits.max_record_files, _PHYSICAL_LIMITS.max_record_files) or type(metadata['file_count']) is not int or metadata['file_count'] != len(items):
        _fail('record_quota')
    offset = 0; names = []; decoded = {}
    for item in items:
        if type(item) is not dict or set(item) != {'path', 'bytes', 'sha256', 'offset'}:
            _fail('invalid_own_history_metadata')
        count = item['bytes']; _hex(item['sha256'])
        if type(count) is not int or not 0 <= count <= min(limits.max_record_file_bytes, _PHYSICAL_LIMITS.max_record_file_bytes) or type(item['offset']) is not int or item['offset'] != offset:
            _fail('invalid_own_history_metadata')
        names.append(item['path']); offset += count
        if verify_files or item['path'] in ('commit.json', 'presentation.json', 'closure.json') or item['path'].startswith('provenance/'):
            data = _fs.pread(opened, count, 16 + size + item['offset'])
            if len(data) != count or _sha(data) != item['sha256']:
                if partial: continue
                _fail('own_history_integrity_error')
            decoded[item['path']] = data
    from .workspace import _paths
    _paths(names)
    expected_size = 16 + size + offset
    if (names != sorted(names) or type(metadata['bytes']) is not int or metadata['bytes'] != offset or
            offset > min(limits.max_record_bytes, _PHYSICAL_LIMITS.max_record_bytes) or actual_size > expected_size or
            (not partial and actual_size != expected_size) or sum(entries.values()) > offset or
            metadata['digest'] != _sha(_json([[i['path'], i['bytes'], i['sha256']] for i in items]))):
        _fail('own_history_integrity_error')
    if metadata['kind'] not in ('batch', 'presentation', 'closure'):
        _fail('invalid_own_history_metadata')
    metadata['_storage_bytes'] = expected_size
    metadata['_pending'] = partial
    return metadata, decoded


def _raw_inventory_row(metadata, workspace):
    scope = next((s for s in metadata['scopes'] if s['agent_id'] == workspace.agent_id), None)
    if scope is None: return None
    # Common raw/frame/provenance/commit/container cost is charged in FULL to
    # EVERY audience. Only another role's attributable E(entry) is subtracted.
    peer = sum(v for a, v in metadata['entry_bytes'].items() if a != workspace.agent_id)
    return {'format': _PRIVATE_FORMAT, 'record_id': metadata['record_id'], 'digest': metadata['digest'],
        'scope': dict(scope), 'file_count': metadata['file_count'], 'bytes': metadata['_storage_bytes'] - peer,
        '_storage_bytes': metadata['_storage_bytes'] - peer, 'created_at': 'not_recorded'}


def _workspace_inventory(workspace, owner_fd, *, recovery=None):
    result = []
    with _vault(workspace) as vault:
        if vault is not None:
            for name in _vault_entries(vault, _PHYSICAL_LIMITS.max_records * 16):
                if not re.fullmatch(r'(?:pending-)?[0-9a-f]{64}\.record', name):
                    _fail('invalid_own_history_path')
                planned = (recovery or {}).get(('raw', name))
                if planned is not None:
                    metadata, packed = planned
                    if not packed.startswith(_read(vault, name, len(packed))): _fail('immutable_record_conflict')
                    metadata = {**metadata, '_storage_bytes': len(packed)}
                else:
                    try:
                        metadata, _ = _load_raw(vault, name, workspace, partial=name.startswith('pending-'), _borrow=True)
                    except WorkspaceError as exc:
                        if not name.startswith('pending-') or exc.code != 'incomplete_own_history_header': raise
                        # Unknown audiences in a torn header cannot become an
                        # unmetered pool. Reserve a whole bounded record for
                        # EVERY role until exact original-byte reconciliation.
                        result.append(_unknown_pending(workspace, name))
                        continue
                row = _raw_inventory_row(metadata, workspace)
                if row is not None:
                    if name.startswith('pending-'): row['record_id'] = 'pending-' + row['record_id']
                    result.append(row)
    if _exists(owner_fd, 'own-history-pending'):
        with _subdir(owner_fd, 'own-history-pending', private=True) as pending:
            for name in _entries(pending, workspace.limits.max_records):
                # A torn header is quarantined rather than ignored/reclaimed;
                # no subsequent quota admission is possible until exact repair.
                planned = (recovery or {}).get(('projection', name))
                if planned is not None:
                    metadata, packed = planned
                    if not packed.startswith(_read(pending, name, len(packed))): _fail('immutable_record_conflict')
                    metadata = {**metadata, '_storage_bytes': len(packed)}
                else:
                    try:
                        metadata = workspace._load_record(pending, name)
                    except WorkspaceError as exc:
                        if exc.code not in ('invalid_workspace_metadata', 'record_integrity_error'):
                            raise
                        result.append(_unknown_pending(workspace, name))
                        continue
                metadata = dict(metadata); metadata['format'] = _PRIVATE_FORMAT
                metadata['record_id'] = 'pending-' + metadata['record_id']
                result.append(metadata)
    return result


def _unknown_pending(workspace, name):
    if not re.fullmatch(r'(?:pending-)?[0-9a-f]{64}\.record', name):
        _fail('invalid_own_history_path')
    reserved = _PHYSICAL_LIMITS.max_record_bytes + _HEADER_LIMIT + 16
    return {'format': _PRIVATE_FORMAT, 'record_id': 'unidentified-' + _sha(name.encode()),
        'digest': '0' * 64, 'scope': asdict(WorkspaceScope(workspace.run_id,
            'unidentified_pending_own_history', workspace.agent_id, source='own_history')),
        'file_count': workspace.limits.max_record_files, 'bytes': reserved,
        '_storage_bytes': reserved, 'created_at': 'not_recorded'}


def _read_commit(workspace, raw_record_id, expected_digest=None):
    with _vault(workspace) as vault:
        name = _sha(raw_record_id.encode()) + '.record'
        if vault is None or not _exists(vault, name): return None
        metadata, contents = _load_raw(vault, name, workspace, verify_files=True)
        data = contents.get('commit.json')
        if data is None or (expected_digest is not None and _sha(data) != expected_digest):
            _fail('own_history_commit_mismatch')
        commit = _parse(data)
        if (type(commit) is not dict or commit.get('schema') != COMMIT_SCHEMA or
                commit.get('raw_record_id') != raw_record_id or commit.get('payload_sha256') != metadata['payload_sha256']):
            _fail('own_history_commit_mismatch')
        # A prior rename may have succeeded before a directory-fsync error.
        # Reopening proves exact bytes, then establishes durability; existence
        # alone is never promoted into a committed model admission.
        try:
            with _file(vault, name, metadata['_storage_bytes'], sync=True) as (opened, _):
                _fs.fsync(opened)
            _fs.fsync(vault)
        except OSError:
            _fail('own_history_commit_not_durable')
        return metadata, commit


def _model_admitted(workspace, metadata):
    if metadata.get('format') != 'agentark.workspace.record/1': return False
    admission = metadata.get('own_history')
    if admission is None: return True  # Existing originals keep their identity.
    _validate_admission(admission)
    value = _read_commit(workspace, admission['raw_record_id'], admission['commit_sha256'])
    if value is None: return False
    raw, commit = value
    expected = {'agent': workspace.agent_id, 'record_id': metadata['record_id'], 'digest': metadata['digest']}
    rows = commit.get('projections')
    if type(rows) is not list or expected not in rows or expected not in raw['projections']:
        _fail('own_history_projection_not_committed')
    own_scope = next((scope for scope in raw['scopes'] if scope['agent_id'] == workspace.agent_id), None)
    if own_scope != metadata['scope']:
        _fail('own_history_projection_scope_mismatch')
    return True


def _write_exact(fd, name, data, *, pending_fd=None):
    """Reconcile a deterministic pending prefix; never replace another original.

    Pending bytes survive all failures and remain quota-charged/quarantined.
    A complete uncertain rename is re-opened and fsynced, never assumed failed.
    """
    if _exists(fd, name):
        existing = _read(fd, name, len(data))
        if existing != data: _fail('immutable_record_conflict')
        with _file(fd, name, len(data), sync=True) as (opened, _):
            _fs.fsync(opened)
        _fs.fsync(fd)
        return
    directory = fd if pending_fd is None else pending_fd
    temporary = 'pending-' + name if pending_fd is None else name
    opened = None
    try:
        if _exists(directory, temporary):
            existing = _read(directory, temporary, len(data))
            if not data.startswith(existing): _fail('immutable_record_conflict')
            opened = _open_file(directory, temporary, os.O_WRONLY)
            os.lseek(opened, len(existing), os.SEEK_SET)
            offset = len(existing)
        else:
            opened = _open_file(directory, temporary, os.O_WRONLY | os.O_CREAT | os.O_EXCL)
            offset = 0
        while offset < len(data):
            count = os.write(opened, memoryview(data)[offset:offset + 1024 * 1024])
            if count <= 0: _fail('own_history_write_failed')
            offset += count
        _fs.fsync(opened); os.close(opened); opened = None
        _fs.fsync(directory)
        # All affected owner locks are held; no cooperating publisher races this
        # existence check. This is not a hostile filesystem security claim.
        if _exists(fd, name): _fail('immutable_record_conflict')
        _fs.rename(temporary, name, src_dir_fd=directory, dst_dir_fd=fd)
        _fs.fsync(fd)
        if directory != fd: _fs.fsync(directory)
    except OSError:
        _fail('own_history_write_failed')
    finally:
        if opened is not None: os.close(opened)


def iter_committed_own_events(workspace, attempt_id, *, fact_kind=None):
    """Yield authenticated role-safe bodies from one explicit committed attempt.

    No evaluator journal, task field or accepted receipt is used. The frozen
    FileWorkspace admission checks the private original commit; projected bodies
    are checked against the committed index and record hash. Storage order is
    not chronology: consumers use the authenticated own_event_seq. This trusted
    machine reader is not a model tool and grants no new scope.
    """
    view = workspace.begin(allowed_attempt_ids=(attempt_id,))
    known = {}
    try:
        for metadata in view._records.values():
            if not metadata.get('own_history') or metadata['scope']['source'] != 'own_history':
                continue
            base = 'records/' + metadata['record_id'] + '/'
            index = _parse(view._data(base + 'index.json')['data'])
            if (type(index) is not dict or set(index) != {'schema', 'projection', 'events'} or
                    index['schema'] != INDEX_SCHEMA or index['projection'] != PROJECTION_SCHEMA):
                _fail('invalid_own_history_index')
            for row in index['events']:
                if fact_kind is not None and row['fact_kind'] != fact_kind:
                    continue
                seq = row['own_event_seq']
                fingerprint = _sha(_json(row))
                if seq in known:
                    if known[seq] != fingerprint:
                        _fail('own_history_event_conflict')
                    continue
                known[seq] = fingerprint
                data = view._data(base + 'events/' + row['event_id'] + '.json')['data']
                if _sha(data) != row['sha256']:
                    _fail('own_history_integrity_error')
                fact = _parse(data)
                if (type(fact) is not dict or ('owner' in fact and
                        (type(fact['owner']) is not dict or fact['owner'].get('agent', workspace.agent_id) != workspace.agent_id))):
                    _fail('own_history_owner_mismatch')
                yield {**copy.deepcopy(row), 'fact': fact}
    finally:
        view.close()


def first_applied_command_tick(workspace, attempt_id):
    """A valid zero-valued command anchors; empty/invalid actions never do."""
    first = None
    for entry in iter_committed_own_events(workspace, attempt_id, fact_kind='command_result'):
        fact = entry['fact']
        if fact.get('applied') is True:
            tick = fact.get('effective_tick')
            if type(tick) is not int or not 0 <= tick <= 100000:
                _fail('own_history_command_tick_invalid')
            if first is None or entry['own_event_seq'] < first[0]:
                first = (entry['own_event_seq'], tick)
    return first[1] if first is not None else None


class OwnHistoryStore:
    """Atomic all-audience admission over a single same-root/run private vault."""
    def __init__(self, *, workspaces, scopes, _defer_integrity=False, _read_only=False):
        if type(workspaces) is not dict or type(scopes) is not dict or set(workspaces) != set(scopes):
            raise ValueError('Exact workspace/scope roster required')
        self.agents = validate_roster(tuple(workspaces))
        self.workspaces = dict(workspaces); self.scopes = {a: replace(scopes[a], source='own_history', decision_id=None) for a in self.agents}
        roots = set(); runs = set()
        for agent in self.agents:
            workspace = self.workspaces[agent]; scope = self.scopes[agent]
            if (not isinstance(workspace, FileWorkspace) or workspace.read_only != _read_only
                    or not isinstance(scope, WorkspaceScope)):
                raise ValueError('Expected FileWorkspace access mode and explicit scope required')
            if (workspace.agent_id, workspace.run_id) != (agent, scope.run_id) or scope.agent_id != agent:
                raise ValueError('Wrong owned-history workspace binding')
            roots.add(str(workspace.root)); runs.add(workspace.run_id)
        if len(roots) != 1 or len(runs) != 1:
            raise ValueError('Owned-history workspaces must share one root and run')
        self.run_id = next(iter(runs)); self._latest = {}; self._published = 0
        self._read_only = _read_only
        self._workspace = self.workspaces[self.agents[0]]
        # Only the async archiver defers this check, to its settled startup
        # worker. Public store construction/reopen remains eagerly fail-closed.
        if not _defer_integrity: self.verify_integrity()

    @classmethod
    def open_read_only(cls, *, workspaces, scopes):
        """Verify an existing vault without creating workspaces or admitting writes."""
        return cls(workspaces=workspaces, scopes=scopes, _read_only=True)

    @contextmanager
    def _locked(self, agents):
        with ExitStack() as stack:
            fds = {a: stack.enter_context(self.workspaces[a]._locked()) for a in sorted(agents)}
            yield fds

    def _committed(self):
        with _vault(self._workspace) as vault:
            if vault is None: return
            for name in _vault_entries(vault, _PHYSICAL_LIMITS.max_records * 16):
                if name.startswith('pending-'): continue
                metadata, contents = _load_raw(vault, name, self._workspace)
                yield metadata, contents

    def verify_integrity(self):
        """Explicit reopen/closure gate: all exact raw pages and projections.

        This is deliberately a lifecycle check, not repeated historical decoding
        on every live polling cycle. Pending objects stay charged, not promoted.
        """
        with self._locked(self.agents) as fds, _vault(self._workspace) as vault:
            if vault is None: return
            for name in _vault_entries(vault, _PHYSICAL_LIMITS.max_records * 16):
                if name.startswith('pending-'): continue
                metadata, contents = _load_raw(vault, name, self._workspace, verify_files=True)
                commit = _parse(contents['commit.json'])
                if (commit.get('schema') != COMMIT_SCHEMA or commit.get('raw_record_id') != metadata['record_id'] or
                        commit.get('payload_sha256') != metadata['payload_sha256'] or
                        commit.get('projections') != metadata['projections']):
                    _fail('own_history_commit_mismatch')
                if metadata['kind'] == 'batch':
                    digest = hashlib.sha256()
                    pages = sorted(key for key in contents if key.startswith('pages/'))
                    if pages != ['pages/%04d.bin' % i for i in range(len(pages))] or not pages:
                        _fail('own_history_integrity_error')
                    for page in pages: digest.update(contents[page])
                    if digest.hexdigest() != metadata['payload_sha256'] or metadata['record_id'] != 'ownraw-' + digest.hexdigest():
                        _fail('own_history_integrity_error')
                elif _sha(contents[metadata['kind'] + '.json']) != metadata['payload_sha256']:
                    _fail('own_history_integrity_error')
                for row in metadata['projections']:
                    agent = row['agent']
                    if agent not in fds: continue
                    workspace = self.workspaces[agent]
                    with _subdir(fds[agent], 'records', private=True) as records:
                        filename = _sha(row['record_id'].encode()) + '.record'
                        projected = workspace._load_record(records, filename)
                        if (projected['digest'] != row['digest'] or 'own_history' not in projected or
                                projected['scope'] != next(s for s in metadata['scopes'] if s['agent_id'] == agent)):
                            _fail('own_history_projection_not_committed')
                        for item in projected['files']:
                            workspace._load_record(records, filename, path=item['path'])

    def _known(self, episode, wanted=()):
        needed = set(wanted); found = {}; intervals = {a: [] for a in self.agents}
        for metadata, contents in self._committed():
            if metadata['kind'] != 'batch': continue
            for name, raw in contents.items():
                if not name.startswith('provenance/'): continue
                info = _parse(raw)
                if (type(info) is not dict or set(info) != {'schema', 'projection', 'episode', 'agent', 'stream', 'range', 'source', 'events'} or
                        info['schema'] != PROVENANCE_SCHEMA or info['projection'] != PROJECTION_SCHEMA):
                    _fail('invalid_own_history_provenance')
                if info.get('episode') != episode: continue
                agent = info.get('agent')
                if agent not in self.agents or info.get('stream') != stream_id(episode, agent): _fail('own_history_provenance_mismatch')
                interval = info.get('range'); tuples = info.get('events')
                if (type(interval) is not dict or set(interval) != {'agent', 'stream', 'first_seq', 'last_seq'} or
                        interval['agent'] != agent or interval['stream'] != info['stream'] or
                        type(interval['first_seq']) is not int or type(interval['last_seq']) is not int or
                        not 1 <= interval['first_seq'] <= interval['last_seq'] < 2**63 or
                        type(tuples) is not list or not 1 <= len(tuples) <= 255 or
                        len(tuples) != interval['last_seq'] - interval['first_seq'] + 1):
                    _fail('invalid_own_history_provenance')
                intervals[agent].append((interval['first_seq'], interval['last_seq']))
                from .strategy_delivery import event_id
                for offset, row in enumerate(tuples):
                    if (type(row) is not list or len(row) != 4 or type(row[0]) is not int or
                            row[0] != interval['first_seq'] + offset or row[1] != event_id(info['stream'], row[0])):
                        _fail('invalid_own_history_provenance')
                    _hex(row[1]); _hex(row[2]); _hex(row[3])
                    if row[1] in needed:
                        if row[1] in found and found[row[1]] != tuple(row[2:]): _fail('own_history_event_conflict')
                        found[row[1]] = tuple(row[2:])
        cursors = {}
        for agent, ranges in intervals.items():
            end = 0
            for first, last in sorted(ranges):
                if type(first) is not int or type(last) is not int or first < 1 or last < first or first > end + 1:
                    _fail('own_history_durable_gap')
                end = max(end, last)
            cursors[agent] = end
        return cursors, found

    def cursors(self, episode):
        validate_episode(episode)
        self.verify_integrity()
        return self._known(episode)[0]

    def references(self, agent):
        if agent not in self.agents: raise ValueError('Unknown history owner')
        workspace = self.workspaces[agent]
        if workspace._recovery_only: _fail('workspace_recovery_required')
        with workspace._locked() as fd:
            records = workspace._records(fd)
            rows = [r for r in records.values() if r.get('own_history') and r['scope']['attempt_id'] == self.scopes[agent].attempt_id and _model_admitted(workspace, r)]
        if not rows: return {'schema': 'agentark.own_history_reference/0.1', 'records': 0, 'latest': None}
        # The latest own sequence is inside a role-safe index, never inferred from
        # batch/global scheduling or a private raw ID.
        latest = None; high = 0
        for row in rows:
            with workspace._locked() as fd, _subdir(fd, 'records', private=True) as storage:
                raw, _, _ = workspace._load_record(storage, _sha(row['record_id'].encode()) + '.record', path='index.json')
            index = _parse(raw)
            candidate = max((item['own_event_seq'] for item in index['events']), default=0)
            if candidate > high:
                high = candidate; latest = {'record_id': row['record_id'], 'index': 'records/' + row['record_id'] + '/index.json', 'own_event_seq': high}
        return {'schema': 'agentark.own_history_reference/0.1', 'records': len(rows), 'latest': latest}

    def resolve_notice_reference(self, agent, reference):
        """Authenticate a current-attempt own body; a runtime path is not trusted.

        Resolution proves readable durable retention, not that a model read the
        body. Notification receipt/episode authority remains with the coordinator.
        """
        from .strategy_delivery import ORIGINS, FACT_KINDS
        required = {'schema', 'notice_seq', 'event_id', 'own_event_seq', 'origin',
                    'fact_kind', 'host_tick', 'inline', 'history_required', 'diagnostic', 'diagnostic_fields_omitted'}
        if (agent not in self.agents or type(reference) is not dict or
                set(reference) != required or
                reference['schema'] != 'agentark.notice_history_reference/0.1' or
                reference['inline'] is not False or reference['history_required'] is not True or
                type(reference['notice_seq']) is not int or not 1 <= reference['notice_seq'] < 2**63 or
                type(reference['own_event_seq']) is not int or not 1 <= reference['own_event_seq'] < 2**63 or
                type(reference['host_tick']) is not int or not 0 <= reference['host_tick'] <= 100000 or
                type(reference['origin']) is not str or reference['origin'] not in ORIGINS or
                type(reference['fact_kind']) is not str or reference['fact_kind'] not in FACT_KINDS):
            _fail('invalid_notice_history_reference')
        _hex(reference['event_id'])
        if type(reference['diagnostic']) is not dict or set(reference['diagnostic']) - _DIAGNOSTIC_KEYS:
            _fail('invalid_notice_history_diagnostic')
        numeric.measure(reference['diagnostic'], max_bytes=16384, max_nodes=512)
        omitted = reference['diagnostic_fields_omitted']
        if (type(omitted) is not list or len(omitted) > len(_DIAGNOSTIC_KEYS) or
                any(type(key) is not str or key not in _DIAGNOSTIC_KEYS for key in omitted) or
                len(set(omitted)) != len(omitted) or set(omitted) & set(reference['diagnostic'])):
            _fail('invalid_notice_history_diagnostic')
        workspace = self.workspaces[agent]
        if workspace._recovery_only: _fail('workspace_recovery_required')
        with workspace._locked() as fd:
            records = workspace._records(fd)
            for metadata in records.values():
                if (not metadata.get('own_history') or metadata['scope'] != asdict(self.scopes[agent]) or
                        not _model_admitted(workspace, metadata)):
                    continue
                with _subdir(fd, 'records', private=True) as storage:
                    filename = _sha(metadata['record_id'].encode()) + '.record'
                    index_bytes, actual, _ = workspace._load_record(storage, filename, path='index.json')
                    if actual != metadata: _fail('record_changed_after_admission')
                    index = _parse(index_bytes)
                    rows = [row for row in index['events'] if row['event_id'] == reference['event_id']]
                    if not rows: continue
                    if len(rows) != 1: _fail('own_history_event_conflict')
                    row = rows[0]
                    if any(row[key] != reference[key] for key in ('event_id', 'own_event_seq', 'origin', 'fact_kind', 'host_tick')):
                        _fail('notice_history_reference_mismatch')
                    path = 'events/' + row['event_id'] + '.json'
                    body, actual, item = workspace._load_record(storage, filename, path=path)
                    if actual != metadata or _sha(body) != row['sha256']: _fail('own_history_integrity_error')
                admission = metadata['own_history']
                with _vault(workspace) as vault:
                    _, contents = _load_raw(vault, _sha(admission['raw_record_id'].encode()) + '.record', workspace, verify_files=True)
                provenance = _parse(contents['provenance/' + agent + '.json'])
                matches = [value for value in provenance['events'] if value[1] == row['event_id']]
                if len(matches) != 1 or matches[0][0] != row['own_event_seq'] or matches[0][3] != row['sha256']:
                    _fail('own_history_provenance_mismatch')
                raw = b''.join(contents[key] for key in sorted(contents) if key.startswith('pages/'))
                payload, _ = numeric.decode_frame_with_metrics(raw, max_bytes=MAX_BATCH_BYTES, max_nodes=numeric.MAX_SNAPSHOT_NODES)
                validate_batch_payload(payload, episode=provenance['episode'], agents=self.agents)
                sources = [entry for entry in payload['entries'] if entry['agent'] == agent and entry['event_id'] == row['event_id']]
                if (len(sources) != 1 or _sha(numeric.encode_fragment(sources[0], root_depth=2,
                        max_bytes=MAX_BATCH_BYTES, max_nodes=numeric.MAX_SNAPSHOT_NODES)) != matches[0][2]):
                    _fail('own_history_provenance_mismatch')
                fact = sources[0]['fact']
                for key, value in reference['diagnostic'].items():
                    if key not in fact or numeric.encode_fragment(value) != numeric.encode_fragment(fact[key]):
                        _fail('notice_history_diagnostic_mismatch')
                if any(key not in fact for key in omitted): _fail('notice_history_diagnostic_mismatch')
                safe_diagnostic = {key: value for key, value in reference['diagnostic'].items() if key in _BODY_KEYS}
                if 'owner' in reference['diagnostic']:
                    owner = reference['diagnostic']['owner']
                    if type(owner) is not dict or owner.get('agent', agent) != agent: _fail('own_history_owner_mismatch')
                    safe_diagnostic['owner'] = {key: value for key, value in owner.items() if key in _OWNER_KEYS}
                return {'schema': 'agentark.resolved_notice_history/0.1', 'status': 'committed',
                    **{key: row[key] for key in ('event_id', 'own_event_seq', 'origin', 'fact_kind', 'host_tick')},
                    'projection_schema': PROJECTION_SCHEMA, 'path': 'records/' + metadata['record_id'] + '/' + path,
                    'body_sha256': row['sha256'], 'diagnostic': copy.deepcopy(safe_diagnostic),
                    'diagnostic_fields_omitted': list(omitted)}
        return {'schema': 'agentark.resolved_notice_history/0.1', 'status': 'pending',
                'event_id': reference['event_id'], 'own_event_seq': reference['own_event_seq']}

    def _check_snapshot(self, snapshot, workspace):
        limits = workspace.limits
        if (len(snapshot.files) > limits.max_record_files or sum(len(data) for _, data in snapshot.files) > limits.max_record_bytes or
                any(len(data) > limits.max_record_file_bytes for _, data in snapshot.files)):
            _fail('record_quota')

    def _commit(self, raw_snapshot, raw_metadata, raw_packed, projections, *, _locked_fds=None):
        if self._read_only:
            _fail('read_only_workspace')
        try:
            return self._commit_impl(raw_snapshot, raw_metadata, raw_packed, projections, _locked_fds=_locked_fds)
        except BaseException as exc:
            # References immutable existing buffers, not an unmetered durable
            # sidecar or another batch. Honest availability ends with this
            # failed transaction unless the caller retains its original source.
            exc.own_history_recovery = OwnHistoryRecovery(self.run_id, raw_packed,
                tuple((agent, value[2]) for agent, value in projections.items()))
            raise

    def _commit_impl(self, raw_snapshot, raw_metadata, raw_packed, projections, *, _locked_fds=None):
        agents = tuple(scope['agent_id'] for scope in raw_metadata['scopes'])
        for agent in agents: self._check_snapshot(raw_snapshot, self.workspaces[agent])
        raw_name = _sha(raw_snapshot.record_id.encode()) + '.record'
        recovering = tuple(agent for agent in self.agents if self.workspaces[agent]._recovery_only)
        # publish already holds the complete roster across provenance and quota
        # checks. Private presentation/closure commits establish their own scope.
        locking = self._locked(self.agents if recovering else agents) if _locked_fds is None else nullcontext(_locked_fds)
        sharing = _share_raw_validations() if _locked_fds is None else nullcontext()
        with locking as fds, sharing:
            # All configured audiences must fit before creating ANY new object.
            for agent in agents:
                workspace = self.workspaces[agent]
                recovery = {('raw', 'pending-' + raw_name): (raw_metadata, raw_packed)}
                if agent in projections:
                    planned_snapshot, planned_metadata, planned_packed = projections[agent]
                    recovery[('projection', _sha(planned_snapshot.record_id.encode()) + '.record')] = (planned_metadata, planned_packed)
                records = workspace._records(fds[agent], _own_recovery=recovery)
                additions = [_raw_inventory_row({**raw_metadata, '_storage_bytes': len(raw_packed)}, workspace)]
                if agent in projections:
                    snapshot, metadata, packed = projections[agent]
                    self._check_snapshot(snapshot, workspace)
                    additions.append({**metadata, '_storage_bytes': len(packed)})
                count = len(records); published = sum(r['bytes'] for r in records.values()); stored = sum(r['_storage_bytes'] for r in records.values())
                for row in additions:
                    prior = records.get(row['record_id'])
                    pending = records.get('pending-' + row['record_id'])
                    if prior is not None:
                        if prior['digest'] != row['digest'] or prior['scope'] != row['scope']:
                            _fail('immutable_record_conflict')
                    elif pending is not None:
                        if pending['digest'] != row['digest'] or pending['scope'] != row['scope']:
                            _fail('immutable_record_conflict')
                    else:
                        count += 1; published += row['bytes']; stored += row['_storage_bytes']
                if count > workspace.limits.max_records or published > workspace.limits.max_published_bytes: _fail('published_bytes_quota')
                if stored > workspace.limits.max_archive_storage_bytes: _fail('archive_storage_quota')
                # A per-role range may already have committed under another
                # multi-role grouping. Preserve its original admission bytes;
                # the new raw commit can reference that same immutable record.
                if agent in projections:
                    snapshot, metadata, packed = projections[agent]
                    prior = records.get(snapshot.record_id)
                    if prior is not None:
                        with _subdir(fds[agent], 'records', private=True) as storage:
                            actual = _read(storage, _sha(snapshot.record_id.encode()) + '.record', len(packed) + _HEADER_LIMIT)
                            for name, data in snapshot.files:
                                existing, loaded, _ = workspace._load_record(storage, _sha(snapshot.record_id.encode()) + '.record', path=name)
                                if existing != data: _fail('own_history_integrity_error')
                        projections[agent] = (snapshot, loaded, actual)
            if recovering:
                recipe = OwnHistoryRecovery(self.run_id, raw_packed,
                    tuple((agent, value[2]) for agent, value in projections.items()))
                if any(self.workspaces[agent]._own_history_recovery != recipe for agent in recovering):
                    _fail('own_history_recovery_recipe_mismatch')
            for agent, (snapshot, metadata, packed) in projections.items():
                with _subdir(fds[agent], 'records', private=True) as final, _subdir(fds[agent], 'own-history-pending', create=True, private=True) as pending:
                    _write_exact(final, _sha(snapshot.record_id.encode()) + '.record', packed, pending_fd=pending)
            # Presence of this final immutable object is the sole admission bit;
            # it contains exact raw pages, private provenance AND commit metadata.
            with _vault(self._workspace, create=True) as vault:
                _write_exact(vault, raw_name, raw_packed)
                metadata, contents = _load_raw(vault, raw_name, self._workspace, verify_files=True)
                if metadata['digest'] != raw_snapshot.digest: _fail('own_history_integrity_error')
            for agent, (snapshot, metadata, _) in projections.items():
                if not _model_admitted(self.workspaces[agent], metadata): _fail('own_history_commit_not_admitted')
            for agent in recovering:
                records = self.workspaces[agent]._records(fds[agent])
                if any(key.startswith('unidentified-') for key in records):
                    _fail('own_history_recovery_incomplete')
            # No per-role early release: all actual ledgers are verified first.
            for agent in recovering:
                self.workspaces[agent]._recovery_only = False
                self.workspaces[agent]._own_history_recovery = None
        return {'schema': COMMIT_SCHEMA, 'raw_record_id': raw_snapshot.record_id, 'payload_sha256': raw_metadata['payload_sha256'],
                'projections': copy.deepcopy(raw_metadata['projections']), 'durable': True}

    def publish(self, batch):
        if self._read_only:
            _fail('read_only_workspace')
        # No writer may race the provenance cursor/conflict check and admission.
        # Validation sharing ends before these locks are released, even on error.
        with self._locked(self.agents) as fds, _share_raw_validations():
            return self._publish_locked(batch, fds)

    def _publish_locked(self, batch, fds):
        if not isinstance(batch, OwnEventBatch): raise TypeError('Validated OwnEventBatch required')
        if (type(batch.source) is not dict or set(batch.source) != {'kind', 'sha256'} or
                batch.source['kind'] not in ('live_stream', 'journal_reconstruction')):
            _fail('invalid_own_history_source')
        _hex(batch.source['sha256'])
        if batch.source['kind'] == 'live_stream' and batch.source['sha256'] != batch.sha256:
            _fail('own_history_source_changed')
        validate_batch_payload(batch.payload, episode=batch.episode, agents=self.agents)
        if (type(batch.raw) is not bytes or len(batch.raw) > MAX_BATCH_BYTES or
                (len(batch.raw) > BATCH_TARGET_BYTES and len(batch.entries) != 1)):
            _fail('own_history_raw_layout_quota')
        # The source raw digest, not ordinary semantic equality, binds its frame.
        decoded, _ = numeric.decode_frame_with_metrics(batch.raw, max_bytes=MAX_BATCH_BYTES, max_nodes=numeric.MAX_SNAPSHOT_NODES)
        validate_batch_payload(decoded, episode=batch.episode, agents=self.agents, ranges=batch.ranges)
        # Compare each exact E(entry); bool/int/float/signed-zero cannot collapse.
        expected = [numeric.encode_fragment(e, root_depth=2, max_bytes=MAX_BATCH_BYTES, max_nodes=numeric.MAX_SNAPSHOT_NODES) for e in decoded['entries']]
        del decoded
        current = [numeric.encode_fragment(e, root_depth=2, max_bytes=MAX_BATCH_BYTES, max_nodes=numeric.MAX_SNAPSHOT_NODES) for e in batch.entries]
        if current != expected: _fail('own_history_source_changed')
        del expected
        by_agent = {row['agent']: [] for row in batch.ranges}
        event_bytes = {a: 0 for a in by_agent}
        prepared = []
        for entry, encoded in zip(batch.entries, current):
            body = project_fact(entry); digest = _sha(encoded); body_digest = _sha(body)
            by_agent[entry['agent']].append((entry, body, digest, body_digest)); event_bytes[entry['agent']] += len(encoded)
            prepared.append((entry['event_id'], digest, body_digest))
        del current
        cursors, known = self._known(batch.episode, (entry[0] for entry in prepared))
        for ident, digest, body_digest in prepared:
            if ident in known and known[ident] != (digest, body_digest): _fail('own_history_event_conflict')
        for row in batch.ranges:
            if row['first_seq'] > cursors[row['agent']] + 1: _fail('own_history_durable_gap')
        raw_id = 'ownraw-' + batch.sha256
        raw_files = [('pages/%04d.bin' % index, batch.raw[offset:offset + PAGE_BYTES]) for index, offset in enumerate(range(0, len(batch.raw), PAGE_BYTES))]
        snapshots = {}; provenance = []; projection_rows = []
        for row in batch.ranges:
            agent = row['agent']; values = by_agent[agent]
            rows = [{'event_id': e['event_id'], 'own_event_seq': e['own_event_seq'], 'origin': e['origin'],
                     'fact_kind': e['fact_kind'], 'host_tick': e['host_tick'], 'sha256': digest} for e, _, _, digest in values]
            index = _json({'schema': INDEX_SCHEMA, 'projection': PROJECTION_SCHEMA, 'events': rows})
            if len(index) > 128 * 1024 or any(len(_json(r)) > 320 for r in rows): _fail('own_history_index_quota')
            ident = 'own-' + _sha(numeric.encode_frame([PROJECTION_SCHEMA, row['stream'], row['first_seq'], row['last_seq'], [v[2] for v in values]]))
            snapshot = RecordSnapshot(ident, tuple([('index.json', index)] + [('events/' + e['event_id'] + '.json', body) for e, body, _, _ in values]))
            snapshots[agent] = snapshot
            projection_rows.append({'agent': agent, 'record_id': ident, 'digest': snapshot.digest})
            info = {'schema': PROVENANCE_SCHEMA, 'projection': PROJECTION_SCHEMA, 'episode': batch.episode,
                'agent': agent, 'stream': row['stream'], 'range': row, 'source': batch.source,
                'events': [[e['own_event_seq'], e['event_id'], digest, body_digest] for e, _, digest, body_digest in values]}
            private = _json(info)
            if len(private) > 128 * 1024: _fail('own_history_provenance_quota')
            name = 'provenance/' + agent + '.json'; raw_files.append((name, private))
            provenance.append({'agent': agent, 'path': name, 'sha256': _sha(private), 'range': row})
        commit = _json({'schema': COMMIT_SCHEMA, 'raw_record_id': raw_id, 'payload_sha256': batch.sha256,
                        'provenance': provenance, 'projections': projection_rows})
        if len(commit) > 128 * 1024: _fail('own_history_commit_quota')
        raw_files.append(('commit.json', commit))
        if len(raw_files) > (49 if len(batch.raw) <= BATCH_TARGET_BYTES else 67): _fail('own_history_raw_layout_quota')
        raw_snapshot = RecordSnapshot(raw_id, tuple(raw_files))
        projections = {}
        for agent, snapshot in snapshots.items():
            metadata, packed = _record_parts(snapshot, self.scopes[agent], admission={'schema': ADMISSION_SCHEMA,
                'raw_record_id': raw_id, 'commit_sha256': _sha(commit)})
            projections[agent] = (snapshot, metadata, packed)
        scopes = {a: self.scopes[a] for a in by_agent}
        raw_metadata, raw_packed = _raw_parts(raw_snapshot, run_id=self.run_id, scopes=scopes,
            entry_bytes=event_bytes, projections=projection_rows, payload_sha256=batch.sha256)
        receipt = self._commit(raw_snapshot, raw_metadata, raw_packed, projections, _locked_fds=fds)
        self._published += 1
        return receipt

    def _private(self, record_id, value, agents, *, kind):
        raw = _json(value)
        if len(raw) > (2 * 1024 * 1024 if kind == 'closure' else 128 * 1024):
            _fail('own_history_private_metadata_quota')
        payload_sha = _sha(raw)
        commit = _json({'schema': COMMIT_SCHEMA, 'raw_record_id': record_id, 'payload_sha256': payload_sha,
                        'provenance': [], 'projections': []})
        snapshot = RecordSnapshot(record_id, (('commit.json', commit), (kind + '.json', raw)))
        metadata, packed = _raw_parts(snapshot, run_id=self.run_id, scopes={a: self.scopes[a] for a in agents},
            entry_bytes={a: 0 for a in agents}, projections=[], payload_sha256=payload_sha, kind=kind)
        return self._commit(snapshot, metadata, packed, {})

    def record_presentation(self, agent, receipt, disposition, *, input_archive=None):
        """Persist coordinator-established evidence, not an inferred handoff.

        ``presented`` is reserved for a confirmed exact presentation ACK. Before
        that response, even a known handoff is ``presentation_unknown`` for
        reset reconciliation. No storage/stream progress upgrades it.
        """
        from .strategy_delivery import validate_notice_receipt
        if agent not in self.agents: raise ValueError('Wrong presentation owner')
        validate_notice_receipt(receipt, episode=receipt.get('episode'), agent=agent)
        if disposition not in ('presented', 'presentation_unknown', 'closed_episode_unpresented'):
            raise ValueError('Invalid presentation disposition')
        value = {'schema': 'agentark.presentation_evidence/0.1', 'agent': agent, 'receipt': receipt,
                 'disposition': disposition, 'input_archive': input_archive}
        ident = 'ownpresent-' + _sha(numeric.encode_frame([receipt['receipt_id'], disposition]))
        return self._private(ident, value, (agent,), kind='presentation')

    def presentation_dispositions(self, episode, pending_by_agent, *, never_handed_off=()):
        never = set(never_handed_off)
        evidence = {a: {} for a in self.agents}
        for metadata, contents in self._committed():
            if metadata['kind'] != 'presentation': continue
            item = _parse(contents['presentation.json']); receipt = item['receipt']
            if receipt['episode'] != episode: continue
            agent = item['agent']
            if agent not in evidence: continue
            for sequence in range(receipt['first_seq'], receipt['last_seq'] + 1):
                prior = evidence[agent].get(sequence)
                if prior == 'presented' or item['disposition'] == 'presented': evidence[agent][sequence] = 'presented'
                elif prior is not None and prior != item['disposition']: evidence[agent][sequence] = 'presentation_unknown'
                else: evidence[agent][sequence] = item['disposition']
        result = {}
        if set(pending_by_agent) != set(self.agents): raise ValueError('Exact pending-notice roster required')
        for agent, pending in pending_by_agent.items():
            if type(pending) is not list or len(pending) > 255: raise ValueError('Invalid pending-notice bounds')
            result[agent] = []
            for row in pending:
                if type(row) is not dict or set(row) != {'notice_seq', 'own_event_seq', 'event_id'}: raise ValueError('Invalid pending-notice identity')
                seq = row['notice_seq']
                if type(seq) is not int or seq < 1: raise ValueError('Invalid pending-notice cursor')
                disposition = evidence[agent].get(seq, 'closed_episode_unpresented' if (agent, seq) in never else 'presentation_unknown')
                result[agent].append({**row, 'disposition': disposition})
        return result

    def hydrate_journal(self, journal, *, source_sha256, final_streams, dispositions):
        """Hydrate a verified closed snapshot and explicit pending dispositions.

        The coordinator validates the frozen notice-ACK/pending inventory (not
        inferable from archive cursors). Independently bind every supplied notice
        identity here to the immutable original journal recipient map.
        """
        _hex(source_sha256); episode = validate_episode(journal.get('episode'))
        self.verify_integrity()
        validate_streams(final_streams, episode=episode, agents=self.agents)
        from .strategy_delivery import event_id
        expected = {agent: 0 for agent in self.agents}
        inventory = hashlib.sha256(_INVENTORY_DOMAIN); inventory_count = 0
        for entry in iter_journal_entries(journal, agents=self.agents):
            expected[entry['agent']] = entry['own_event_seq']
            encoded = numeric.encode_fragment(entry, root_depth=2, max_bytes=MAX_BATCH_BYTES, max_nodes=numeric.MAX_SNAPSHOT_NODES)
            inventory.update(hashlib.sha256(encoded).digest()); inventory_count += 1
        inventory.update(inventory_count.to_bytes(8, 'big'))
        inventory_digest = inventory.hexdigest()
        core_digest = _canonical_fingerprint({key: value for key, value in journal.items() if key != 'late_attempts'})
        for metadata, contents in self._committed():
            if metadata['kind'] != 'closure': continue
            prior = _parse(contents['closure.json'])
            if prior.get('episode') == episode and (prior.get('core_journal_sha256') != core_digest or
                    prior.get('own_inventory_sha256') != inventory_digest):
                _fail('own_history_closed_inventory_conflict')
        if any(expected[row['agent']] != row['produced'] for row in final_streams):
            _fail('own_history_final_highwater_mismatch')
        if set(dispositions) != set(self.agents): raise ValueError('Exact closure-disposition roster required')
        for agent, rows in dispositions.items():
            if type(rows) is not list or len(rows) > 255: raise ValueError('Invalid closure notice bounds')
            previous = None
            for row in rows:
                if (type(row) is not dict or set(row) != {'notice_seq', 'own_event_seq', 'event_id', 'disposition'} or
                        type(row['notice_seq']) is not int or not 1 <= row['notice_seq'] < 2**63 or
                        type(row['own_event_seq']) is not int or not 1 <= row['own_event_seq'] <= expected[agent] or
                        row['event_id'] != event_id(stream_id(episode, agent), row['own_event_seq']) or
                        row['disposition'] not in ('presented', 'presentation_unknown', 'closed_episode_unpresented') or
                        (previous is not None and row['notice_seq'] != previous + 1)):
                    raise ValueError('Invalid closure notice identity or disposition')
                previous = row['notice_seq']
        wanted = {agent: {row['notice_seq']: (row['own_event_seq'], row['event_id']) for row in rows}
                  for agent, rows in dispositions.items()}
        matched = {agent: set() for agent in self.agents}
        for event in journal['events']:
            for recipient in event.get('delivery', {}).get('recipients', []):
                agent = recipient['agent']; sequence = recipient['notice_seq']
                if sequence in wanted[agent]:
                    if wanted[agent][sequence] != (recipient['own_event_seq'], recipient['event_id']):
                        _fail('own_history_notice_identity_mismatch')
                    matched[agent].add(sequence)
        if any(matched[agent] != set(wanted[agent]) for agent in self.agents):
            _fail('own_history_notice_identity_mismatch')
        cursors, _ = self._known(episode)
        seen = {a: 0 for a in self.agents}; pending = {a: [] for a in self.agents}
        pending_bytes = 0; known_checks = []
        def batch_payload():
            ranges = [{'agent': a, 'stream': stream_id(episode, a), 'first_seq': pending[a][0]['own_event_seq'],
                       'last_seq': pending[a][-1]['own_event_seq']} for a in self.agents if pending[a]]
            entries = [pending[a][offset] for offset in range(max((len(v) for v in pending.values()), default=0)) for a in self.agents if offset < len(pending[a])]
            return {'schema': OWN_BATCH, 'episode': episode, 'ranges': ranges, 'entries': entries}
        def flush():
            nonlocal pending_bytes
            if not any(pending.values()): return
            payload = batch_payload(); raw = numeric.encode_frame(payload, max_bytes=MAX_BATCH_BYTES, max_nodes=numeric.MAX_SNAPSHOT_NODES)
            self.publish(OwnEventBatch(raw, payload, None, {'kind': 'journal_reconstruction', 'sha256': source_sha256}))
            for items in pending.values(): items.clear()
            pending_bytes = 0
        def verify_known():
            if not known_checks: return
            _, known = self._known(episode, (row[0] for row in known_checks))
            for ident, digest, body_digest in known_checks:
                if known.get(ident) != (digest, body_digest): _fail('own_history_event_conflict')
            known_checks.clear()
        for entry in iter_journal_entries(journal, agents=self.agents):
            agent = entry['agent']; seen[agent] = entry['own_event_seq']
            encoded = numeric.encode_fragment(entry, root_depth=2, max_bytes=MAX_BATCH_BYTES, max_nodes=numeric.MAX_SNAPSHOT_NODES)
            if entry['own_event_seq'] <= cursors[agent]:
                known_checks.append((entry['event_id'], _sha(encoded), _sha(project_fact(entry))))
                if len(known_checks) == 16 * MAX_ROLE_FACTS: verify_known()
                continue
            # Fixed conservative metadata reserve avoids quadratically walking
            # a growing frame while preserving the exact final writer check.
            if (len(pending[agent]) == MAX_ROLE_FACTS or
                    (pending_bytes and pending_bytes + len(encoded) + 1 + 16384 > BATCH_TARGET_BYTES)):
                flush()
            pending[agent].append(entry)
            pending_bytes += len(encoded) + 1
        verify_known(); flush()
        if any(seen[row['agent']] != row['produced'] for row in final_streams): _fail('own_history_final_highwater_mismatch')
        closure = {'schema': 'agentark.own_delivery_closure/0.1', 'episode': episode,
                   'source_sha256': source_sha256, 'core_journal_sha256': core_digest,
                   'own_inventory_sha256': inventory_digest, 'streams': final_streams,
                   'notices': dispositions, 'durable': True}
        # Distinct late-attempt/full-source revisions remain separate immutable,
        # quota-charged audit objects. The digest is of the payload only (no
        # container/self-hash cycle); original evaluator records are untouched.
        ident = 'ownclose-' + _sha(numeric.encode_frame(['agentark.own_delivery_closure/0.1',
                    episode, source_sha256, _sha(_json(closure))]))
        return self._private(ident, closure, self.agents, kind='closure')


async def _settled_thread(function, *args, **kwargs):
    """Cancellation cannot abandon an in-progress disk transaction/lease owner."""
    job = asyncio.create_task(asyncio.to_thread(function, *args, **kwargs))
    interrupted = None
    while not job.done():
        try: await asyncio.shield(job)
        except asyncio.CancelledError as exc:
            if interrupted is None: interrupted = exc
    result = job.result()
    if interrupted is not None: raise interrupted
    return result


class OwnEventArchiver:
    def __init__(self, arena, *, workspaces, scopes, episode, interval=.02):
        if type(interval) not in (float, int) or not .005 <= interval <= 1: raise ValueError('Invalid archive interval')
        if any(getattr(workspace, '_recovery_only', False) for workspace in workspaces.values()):
            _fail('workspace_recovery_required')
        self.arena = arena; self.episode = validate_episode(episode); self.interval = interval
        self.store = OwnHistoryStore(workspaces=workspaces, scopes=scopes, _defer_integrity=True)
        self.enabled = getattr(arena, 'hello', {}).get('strategy_delivery') == DELIVERY_CAPABILITY
        self.collector = OwnEventCollector(arena, episode=episode, agents=self.store.agents)
        self._stop = asyncio.Event(); self._failed = asyncio.Event(); self._lock = asyncio.Lock()
        self._task = None; self._failure = None
        self._initialized = False
        self._prepared_durable = None
        self._paused = False; self._resumed = asyncio.Event(); self._resumed.set()
        self.metrics = {'publication_seconds': 0.0, 'publications': 0, 'transport': self.collector.metrics}

    async def _prepare_reset_start(self):
        """Local integrity/cursors before the reserved world exists; no runtime IO.

        Called once by the reset coordinator after old durable closure. The unique
        reserved episode cannot have a previously acknowledged live stream yet.
        start() still reconciles the runtime stream before any begin or ACK.
        """
        async with self._lock:
            if self._task is not None or self._initialized or self._prepared_durable is not None:
                raise RuntimeError('Own-event archiver already prepared or started')
            self._prepared_durable = await _settled_thread(self.store.cursors, self.episode)
            if any(self._prepared_durable.values()):
                _fail('reserved_episode_has_existing_history')

    async def start(self):
        async with self._lock:
            if self._task is not None: raise RuntimeError('Own-event archiver already started')
            await self._initialize_locked()
            if self.enabled: self._task = asyncio.create_task(self._run())
        return self

    async def _initialize_locked(self):
        if self._failure is not None: raise self._failure
        if self._initialized: return
        try:
            # No begin/ACK may use the collector's placeholder cursors. Check
            # all retained originals off-loop before any engine reconciliation.
            durable = self._prepared_durable
            self._prepared_durable = None
            if durable is None:
                durable = await _settled_thread(self.store.cursors, self.episode)
            if self.enabled:
                status = await self.collector.status()
                if status['lease'] is not None:
                    raise RuntimeError('Another own-event byte lease is active')
                if any(row['archive_ack'] > durable[row['agent']] for row in status['streams']):
                    raise RuntimeError('Archive cursor exceeds verified durable history')
                # Durable originals can be ahead after an uncertain old ACK.
                # Re-fetch from actual ACK and verify E(entry), never guess.
                self.collector.cursors = {row['agent']: row['archive_ack'] for row in status['streams']}
            self._initialized = True
        except BaseException as exc:
            self._failure = exc; self._failed.set(); raise

    async def _run(self):
        try:
            while not self._stop.is_set():
                await self._resumed.wait()
                if self._stop.is_set(): break
                await self.flush()
                try: await asyncio.wait_for(self._stop.wait(), self.interval)
                except TimeoutError: pass
        except BaseException as exc:
            self._failure = exc; self._failed.set()

    async def wait_failed(self):
        await self._failed.wait(); raise self._failure

    async def flush(self):
        if not self.enabled: return None
        async with self._lock:
            if self._failure is not None: raise self._failure
            if self._paused: return None
            batch = None
            try:
                await self._initialize_locked()
                batch = await self.collector.collect()
                if batch is None: return None
                start = time.monotonic()
                receipt = await _settled_thread(self.store.publish, batch)
                self.metrics['publication_seconds'] += time.monotonic() - start
                self.metrics['publications'] += 1
                await self.collector.ack(batch)
                return receipt
            except BaseException as exc:
                self._failure = exc; self._failed.set(); raise
            finally:
                if self.collector._held: await self.collector.release(batch)

    async def finish(self):
        self._stop.set(); self._resumed.set()
        if self._task is not None: await self._task
        if self._failure is not None: raise self._failure
        self._paused = False
        while await self.flush() is not None: pass
        await _settled_thread(self.store.verify_integrity)

    async def retire(self):
        """Stop a paused old-episode worker after reset, without another RPC."""
        self._stop.set(); self._resumed.set()
        if self._task is not None: await self._task
        async with self._lock:
            if self.collector._held:
                raise RuntimeError('Retirement requires a released own-event lease')
        if self._failure is not None: raise self._failure

    async def pause(self):
        self._paused = True; self._resumed.clear()
        async with self._lock:
            if self._failure is not None: raise self._failure
            if self.collector._held: await self.collector.release()

    async def resume(self):
        if self._failure is not None: raise self._failure
        self._paused = False; self._resumed.set()

    def references(self, agent): return self.store.references(agent)

    async def record_presentation(self, agent, receipt, disposition, *, input_archive=None):
        return await _settled_thread(self.store.record_presentation, agent, receipt, disposition, input_archive=input_archive)

    async def resolve_notice_reference(self, agent, reference):
        return await _settled_thread(self.store.resolve_notice_reference, agent, reference)

    async def hydrate_journal(self, journal, *, source_sha256, final_streams, dispositions):
        return await _settled_thread(self.store.hydrate_journal, journal, source_sha256=source_sha256,
                                     final_streams=final_streams, dispositions=dispositions)
