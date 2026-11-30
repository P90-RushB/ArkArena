"""Durable, explicitly published per-agent artifacts and notes.

The caller supplies authorization; filenames never grant access. This module does
not discover evaluator journals, credentials, task directories, or model state.
Native staging is an application boundary, not a hostile-process OS sandbox.
"""
from __future__ import annotations

import base64
from contextlib import contextmanager
from dataclasses import asdict, dataclass, fields
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import re
import stat
import struct
import threading
import uuid
import zlib

if os.name == 'posix':
    import fcntl
if os.name == 'nt':
    from . import _windows_workspace as _fs
else:
    _fs = os


class WorkspaceError(ValueError):
    """Safe model-facing failure. Never includes a host pathname or OS error."""
    def __init__(self, code: str, message: str | None = None):
        self.code = code
        super().__init__(message or code.replace('_', ' '))


def _fail(code):
    raise WorkspaceError(code)


def _json(value, *, pretty=False):
    try:
        return json.dumps(value, ensure_ascii=False, allow_nan=False,
                          indent=2 if pretty else None, sort_keys=True,
                          separators=None if pretty else (',', ':')).encode('utf-8')
    except (ValueError, TypeError, UnicodeError, RecursionError):
        _fail('invalid_json')


def _pairs(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            _fail('duplicate_json_key')
        result[key] = value
    return result


def _parse(data):
    try:
        return json.loads(data, object_pairs_hook=_pairs,
                          parse_constant=lambda _: _fail('invalid_json'))
    except (ValueError, TypeError, UnicodeError, RecursionError):
        _fail('invalid_workspace_metadata')


def _sha(data):
    return hashlib.sha256(data).hexdigest()


# Equivalent to the former per-character predicates, without Python work for
# every character of every historical ledger path. No validation is cached.
_IDENTITY_FORBIDDEN = re.compile(r'[\x00-\x1f\x7f]')
_PATH_FORBIDDEN = re.compile(r'[\x00-\x1f\x7f\\:*?"<>|]')


def _identity(value, *, optional=False):
    if optional and value is None:
        return value
    if (type(value) is not str or not 1 <= len(value) <= 256
            or _IDENTITY_FORBIDDEN.search(value)):
        _fail('invalid_scope_identity')
    try:
        value.encode('utf-8')
    except UnicodeError:
        _fail('invalid_scope_identity')
    return value


def _path(value, *, empty=False):
    if empty and value in ('', '.'):
        return ()
    if type(value) is not str or not 1 <= len(value) <= 512:
        _fail('invalid_logical_path')
    parts = value.split('/')
    if len(parts) > 32:
        _fail('directory_depth_quota')
    for part in parts:
        if (not part or part in ('.', '..') or len(part) > 128
                or _PATH_FORBIDDEN.search(part)
                or part.endswith(('.', ' '))
                or re.fullmatch(r'(?i)(CON|PRN|AUX|NUL|COM[1-9]|LPT[1-9])(\..*)?', part)):
            _fail('invalid_logical_path')
        try:
            if len(part.encode('utf-8')) > 255:
                _fail('invalid_logical_path')
        except UnicodeError:
            _fail('invalid_logical_path')
    return tuple(parts)


def _record_id(value):
    if type(value) is not str or not re.fullmatch(r'[A-Za-z0-9_-]{1,128}', value):
        _fail('invalid_record_id')


def _paths(names):
    seen = {}
    fileset = set(names)
    for name in names:
        parts = _path(name)
        for i in range(1, len(parts) + 1):
            prefix = '/'.join(parts[:i])
            key = prefix.casefold()
            if key in seen and seen[key] != prefix:
                _fail('aliased_logical_path')
            if i < len(parts) and prefix in fileset:
                _fail('file_directory_collision')
            seen[key] = prefix
    if len(set(n.casefold() for n in names)) != len(names):
        _fail('duplicate_logical_path')


@dataclass(frozen=True)
class WorkspaceLimits:
    max_records: int = 4096
    max_record_files: int = 256
    max_record_file_bytes: int = 16 * 1024 * 1024
    max_record_bytes: int = 32 * 1024 * 1024
    max_published_bytes: int = 256 * 1024 * 1024
    max_archive_storage_bytes: int = 320 * 1024 * 1024
    max_note_files: int = 128
    max_note_bytes: int = 65536
    max_notes_bytes: int = 1024 * 1024
    max_note_namespaces: int = 128
    max_text_bytes: int = 65536
    max_total_text_bytes: int = 1024 * 1024
    max_image_bytes: int = 8 * 1024 * 1024
    max_image_pixels: int = 16 * 1024 * 1024
    max_images: int = 16
    max_total_image_bytes: int = 64 * 1024 * 1024
    max_calls: int = 256
    max_catalog_entries: int = 4096

    def __post_init__(self):
        for item in fields(self):
            if type(getattr(self, item.name)) is not int or getattr(self, item.name) <= 0:
                raise ValueError('Workspace limits must be positive integers')
        if self.max_text_bytes < 1024:
            raise ValueError('max_text_bytes must be at least 1024')


@dataclass(frozen=True)
class WorkspaceScope:
    run_id: str
    attempt_id: str
    agent_id: str
    decision_id: str | None = None
    source: str = 'task'

    def __post_init__(self):
        for name in ('run_id', 'attempt_id', 'agent_id', 'source'):
            _identity(getattr(self, name))
        _identity(self.decision_id, optional=True)


@dataclass(frozen=True)
class RecordSnapshot:
    record_id: str
    files: tuple[tuple[str, bytes], ...]

    def __post_init__(self):
        _record_id(self.record_id)
        if type(self.files) is not tuple or not self.files or len(self.files) > 4096:
            _fail('invalid_snapshot')
        for entry in self.files:
            if type(entry) is not tuple or len(entry) != 2 or type(entry[1]) is not bytes:
                _fail('snapshot_requires_immutable_bytes')
        _paths([name for name, _ in self.files])
        for name, _ in self.files:
            _path('records/' + self.record_id + '/' + name)
        object.__setattr__(self, 'files', tuple(sorted(self.files)))

    @property
    def digest(self):
        return _sha(_json([[name, len(data), _sha(data)] for name, data in self.files]))

    @classmethod
    def from_directory(cls, record_id, directory, *, limits=None):
        """Explicit producer import only; caller filters/authorizes every file first."""
        limits = limits or WorkspaceLimits()
        with _open_directory(directory) as fd:
            files = _scan_tree(fd, limits.max_record_files, limits.max_record_file_bytes,
                               limits.max_record_bytes)
        return cls(record_id, tuple(sorted(files.items())))


_FLAGS = (os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC
          if os.name == 'posix' else None)
_MAGIC = b'AGWS0001'
_HEADER_LIMIT = 2 * 1024 * 1024


def _regular(info, bound, *, private=False):
    if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1 or info.st_size > bound:
        _fail('unsafe_file_or_quota')
    if private and not _is_private(info):
        _fail('workspace_file_not_private')


def _is_private(info):
    return info.private if os.name == 'nt' else info.st_uid == os.getuid() and not info.st_mode & 0o022


def _open_file(fd, name, flags, *, lock_file=False, private=True):
    if os.name == 'nt':
        return _fs.open_file(fd, name, flags, lock_file=lock_file, private=private)
    return os.open(name, flags | os.O_NOFOLLOW | os.O_CLOEXEC, 0o600, dir_fd=fd)


@contextmanager
def _lock_file(fd, name, *, create=False, shared=False, blocking=True):
    lock = _open_file(fd, name, os.O_RDWR | os.O_CREAT if create else os.O_RDONLY,
                      lock_file=True)
    try:
        _regular(_fs.fstat(lock), 0, private=True)
        if os.name == 'nt':
            with _fs.locked(lock, shared=shared, blocking=blocking):
                yield
        else:
            operation = fcntl.LOCK_SH if shared else fcntl.LOCK_EX
            fcntl.flock(lock, operation if blocking else operation | fcntl.LOCK_NB)
            try:
                yield
            finally:
                fcntl.flock(lock, fcntl.LOCK_UN)
    finally:
        os.close(lock)


def _initialize_lock(fd, name):
    lock = _open_file(fd, name, os.O_RDWR | os.O_CREAT, lock_file=True)
    try:
        _regular(_fs.fstat(lock), 0, private=True)
        _fs.fsync(lock)
        _fs.fsync(fd)
    finally:
        os.close(lock)


def _signature(info):
    return (info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns,
            info.st_nlink, info.st_mode)


@contextmanager
def _open_directory(path, *, create=False):
    """Walk from / with no-follow directory descriptors (including all ancestors)."""
    if os.name == 'nt':
        try:
            with _fs.open_directory(path, create=create) as directory:
                yield directory
        except OSError:
            _fail('unsafe_workspace_path')
        return
    if _FLAGS is None:
        _fail('durable_workspace_requires_posix')
    fd = None
    try:
        absolute = os.path.abspath(os.fspath(path))
        fd = os.open('/', _FLAGS)
        for part in Path(absolute).parts[1:]:
            if create:
                try:
                    os.mkdir(part, 0o700, dir_fd=fd)
                    os.fsync(fd)
                except FileExistsError:
                    pass
            new = os.open(part, _FLAGS, dir_fd=fd)
            os.close(fd)
            fd = new
        yield fd
    except OSError:
        _fail('unsafe_workspace_path')
    finally:
        if fd is not None:
            os.close(fd)


@contextmanager
def _subdir(fd, name, *, create=False, private=False):
    if os.name == 'nt':
        try:
            with _fs.subdir(fd, name, create=create) as child:
                if private and not _is_private(_fs.fstat(child)):
                    _fail('workspace_root_not_private')
                yield child
        except OSError:
            _fail('unsafe_workspace_path')
        return
    child = None
    try:
        if create:
            try:
                os.mkdir(name, 0o700, dir_fd=fd)
                os.fsync(fd)
            except FileExistsError:
                pass
        child = os.open(name, _FLAGS, dir_fd=fd)
        if private:
            info = os.fstat(child)
            if info.st_uid != os.getuid() or info.st_mode & 0o022:
                _fail('workspace_root_not_private')
        yield child
    except OSError:
        _fail('unsafe_workspace_path')
    finally:
        if child is not None:
            os.close(child)


@contextmanager
def _file(fd, name, bound, *, private=True, sync=False):
    opened = None
    try:
        before = _fs.stat(name, dir_fd=fd, follow_symlinks=False)
        _regular(before, bound, private=private)
        if os.name == 'nt':
            opened = _open_file(fd, name, os.O_RDWR if sync else os.O_RDONLY, private=private)
        else:
            opened = os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_CLOEXEC | os.O_NONBLOCK,
                             dir_fd=fd)
        _regular(_fs.fstat(opened), bound, private=private)
        if _signature(before) != _signature(_fs.fstat(opened)):
            _fail('file_changed_during_access')
        yield opened, before.st_size
        after = _fs.fstat(opened)
        if _signature(before) != _signature(after):
            _fail('file_changed_during_access')
        current = _fs.stat(name, dir_fd=fd, follow_symlinks=False)
        if _signature(before) != _signature(current):
            _fail('file_changed_during_access')
        if os.name == 'nt' and private and not (_is_private(after) and _is_private(current)):
            _fail('workspace_file_not_private')
    except OSError:
        _fail('file_unavailable')
    finally:
        if opened is not None:
            os.close(opened)


def _read(fd, name, bound, *, private=True):
    with _file(fd, name, bound, private=private) as (opened, size):
        data = _fs.pread(opened, size + 1, 0)
        if len(data) != size:
            _fail('file_changed_during_access')
        return data


def _exists(fd, name):
    try:
        _fs.stat(name, dir_fd=fd, follow_symlinks=False)
        return True
    except FileNotFoundError:
        return False


def _atomic(fd, name, data, *, replace=False):
    """A complete fsynced object is renamed under the caller's exclusive lock."""
    temporary = '.pending-' + uuid.uuid4().hex
    opened = None
    try:
        if _exists(fd, name):
            if not replace:
                _fail('immutable_record_conflict')
            _regular(_fs.stat(name, dir_fd=fd, follow_symlinks=False), 2**63 - 1, private=True)
        if os.name == 'nt':
            opened = _open_file(fd, temporary, os.O_WRONLY | os.O_CREAT | os.O_EXCL)
        else:
            opened = os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW,
                             0o600, dir_fd=fd)
        with os.fdopen(opened, 'wb') as stream:
            opened = None
            stream.write(data)
            stream.flush()
            _fs.fsync(stream.fileno())
        if os.name == 'nt':
            _fs.rename(temporary, name, src_dir_fd=fd, dst_dir_fd=fd, replace=replace)
        else:
            os.replace(temporary, name, src_dir_fd=fd, dst_dir_fd=fd)
        _fs.fsync(fd)
    except OSError:
        _fail('atomic_write_failed')
    finally:
        if opened is not None:
            os.close(opened)
        try:
            _fs.unlink(temporary, dir_fd=fd)
        except FileNotFoundError:
            pass


def _entries(fd, limit, *, pending=False):
    names = []
    visited = 0
    with _fs.scandir(fd) as entries:
        for entry in entries:
            visited += 1
            if visited > limit + 16:
                _fail('directory_entry_quota')
            if pending and entry.name.startswith('.pending-'):
                # An interrupted unpublished object is never exposed. Reclaim it
                # only under the owner lock; do not follow an injected link.
                info = (_fs.stat(entry.name, dir_fd=fd) if os.name == 'nt'
                        else entry.stat(follow_symlinks=False))
                _regular(info, 2**63 - 1, private=True)
                if pending != 'ignore':
                    _fs.unlink(entry.name, dir_fd=fd)
                continue
            names.append(entry.name)
            if len(names) > limit:
                _fail('directory_entry_quota')
    return sorted(names)


def _scan_tree(fd, max_files, max_file_bytes, max_bytes, *, expected_paths=None,
               read_only=False, flat=False):
    result = {}
    allowed_directories = set()
    if expected_paths is not None:
        for path in expected_paths:
            parts = path.split('/')
            allowed_directories.update('/'.join(parts[:i]) for i in range(1, len(parts)))
    entries = total = 0
    def walk(current, prefix='', depth=0):
        nonlocal entries, total
        if depth > 32:
            _fail('directory_depth_quota')
        with _fs.scandir(current) as children:
            for child in children:
                entries += 1
                if entries > max_files * 33:
                    _fail('directory_entry_quota')
                name = prefix + child.name
                _path(name)
                info = (_fs.stat(child.name, dir_fd=current) if os.name == 'nt'
                        else child.stat(follow_symlinks=False))
                if stat.S_ISDIR(info.st_mode):
                    if (flat or (expected_paths is not None and name not in allowed_directories)
                            or (read_only and not _is_private(info))):
                        _fail('unexpected_native_directory')
                    with _subdir(current, child.name) as sub:
                        walk(sub, name + '/', depth + 1)
                else:
                    if ((expected_paths is not None and name not in expected_paths)
                            or (read_only and info.st_mode & 0o222)):
                        _fail('unexpected_or_writable_native_record')
                    data = _read(current, child.name, max_file_bytes, private=expected_paths is not None or flat)
                    total += len(data)
                    result[name] = data
                    if len(result) > max_files or total > max_bytes:
                        _fail('workspace_quota')
    walk(fd)
    _paths(list(result))
    return result


def _metadata(scope, snapshot):
    offset = 0
    files = []
    for name, data in snapshot.files:
        files.append({'path': name, 'bytes': len(data), 'sha256': _sha(data), 'offset': offset})
        offset += len(data)
    return {'format': 'agentark.workspace.record/1', 'record_id': snapshot.record_id,
            'digest': snapshot.digest, 'scope': asdict(scope), 'files': files,
            'file_count': len(files), 'bytes': offset,
            'created_at': datetime.now(timezone.utc).isoformat()}


def _public_record(metadata):
    return {key: dict(metadata[key]) if key == 'scope' else metadata[key]
            for key in ('record_id', 'digest', 'scope', 'file_count', 'bytes', 'created_at')}


class FileWorkspace:
    """One durable (run, agent) binding; publication is an explicit trusted call."""
    def __init__(self, root, *, run_id, agent_id, limits=None, read_only=False,
                 _own_history_recovery=None):
        self.root = Path(os.path.abspath(os.fspath(root)))
        self.read_only = bool(read_only)
        self._recovery_only = _own_history_recovery is not None
        self._own_history_recovery = _own_history_recovery
        if self.read_only and self._recovery_only:
            _fail('invalid_own_history_recovery')
        self.run_id = _identity(run_id)
        self.agent_id = _identity(agent_id)
        self.limits = limits or WorkspaceLimits()
        if not isinstance(self.limits, WorkspaceLimits):
            raise TypeError('limits must be WorkspaceLimits')
        self._key = _sha(_json([self.run_id, self.agent_id]))
        self.directory = self.root / 'owners' / self._key
        self._thread_lock = threading.RLock()
        with self._locked() as fd:
            binding = {'format': 'agentark.workspace.owner/1', 'run_id': run_id, 'agent_id': agent_id}
            if _exists(fd, 'binding.json'):
                if _parse(_read(fd, 'binding.json', 4096)) != binding:
                    _fail('workspace_binding_mismatch')
            else:
                if self.read_only:
                    _fail('workspace_not_found')
                _atomic(fd, 'binding.json', _json(binding))
            for name in ('records', 'notes', 'native'):
                with _subdir(fd, name, create=not self.read_only, private=True):
                    pass
            # Reopening checks quotas/metadata, including all prior attempts and
            # note namespaces. No pruning silently discards immutable originals.
            recovery = None
            if self._recovery_only:
                from .own_history import _recovery_inventory
                recovery = _recovery_inventory(self, fd, _own_history_recovery)
            records = self._records(fd, _own_recovery=recovery)
            if self._recovery_only and any(key.startswith('unidentified-') for key in records):
                _fail('own_history_recovery_incomplete')
            self._all_notes(fd)

    @contextmanager
    def _locked(self):
        with self._thread_lock, _open_directory(self.root, create=not self.read_only) as root:
            if not _is_private(_fs.fstat(root)):
                _fail('workspace_root_not_private')
            strict = os.name == 'nt'
            with _subdir(root, 'owners', create=not self.read_only, private=strict) as owners, \
                    _subdir(owners, self._key, create=not self.read_only, private=strict) as fd:
                for directory in (owners, fd):
                    if not _is_private(_fs.fstat(directory)):
                        _fail('workspace_root_not_private')
                try:
                    with _lock_file(fd, '.lock', create=not self.read_only, shared=self.read_only):
                        yield fd
                except OSError:
                    _fail('workspace_io_error')

    @classmethod
    def open_existing(cls, root, *, run_id, agent_id, limits=None):
        return cls(root, run_id=run_id, agent_id=agent_id, limits=limits, read_only=True)

    @classmethod
    def open_for_own_history_recovery(cls, root, *, run_id, agent_id, recovery, limits=None):
        """Existing binding + exact retained transaction recipe; no quota bypass.

        All ordinary tools/publication stay fenced until OwnHistoryStore repairs
        these exact originals, fsyncs them and verifies actual unchanged quotas.
        An unavailable recipe is not permission to invent intended contents.
        """
        key = _sha(_json([_identity(run_id), _identity(agent_id)]))
        strict = os.name == 'nt'
        with _open_directory(root) as fd, _subdir(fd, 'owners', private=strict) as owners, \
                _subdir(owners, key, private=strict) as owner:
            if strict and not _is_private(_fs.fstat(fd)):
                _fail('workspace_root_not_private')
            expected = {'format': 'agentark.workspace.owner/1', 'run_id': run_id, 'agent_id': agent_id}
            if _parse(_read(owner, 'binding.json', 4096)) != expected:
                _fail('workspace_binding_mismatch')
        return cls(root, run_id=run_id, agent_id=agent_id, limits=limits,
                   _own_history_recovery=recovery)

    @classmethod
    def catalog(cls, root, *, run_id=None, agent_id=None, limits=None):
        """Discover explicit owner manifests, NOT authorization or evaluator trees."""
        limits = limits or WorkspaceLimits()
        if run_id is not None:
            _identity(run_id)
        if agent_id is not None:
            _identity(agent_id)
        result = []
        with _open_directory(root) as fd:
            strict = os.name == 'nt'
            if strict and not _is_private(_fs.fstat(fd)):
                _fail('workspace_root_not_private')
            if not _exists(fd, 'owners'):
                return []
            with _subdir(fd, 'owners', private=strict) as owners:
                for name in _entries(owners, limits.max_catalog_entries):
                    if not re.fullmatch(r'[a-f0-9]{64}', name):
                        _fail('invalid_workspace_metadata')
                    with _subdir(owners, name, private=strict) as owner:
                        binding = _parse(_read(owner, 'binding.json', 4096))
                    if (type(binding) is not dict or binding.get('format') != 'agentark.workspace.owner/1'
                            or _sha(_json([binding.get('run_id'), binding.get('agent_id')])) != name):
                        _fail('workspace_binding_mismatch')
                    _identity(binding['run_id']); _identity(binding['agent_id'])
                    if ((run_id is None or binding['run_id'] == run_id)
                            and (agent_id is None or binding['agent_id'] == agent_id)):
                        result.append({'run_id': binding['run_id'], 'agent_id': binding['agent_id']})
        return sorted(result, key=lambda item: (item['run_id'], item['agent_id']))

    def _load_record(self, fd, filename, *, path=None):
        limit = self.limits.max_record_bytes + _HEADER_LIMIT + 16
        with _file(fd, filename, limit) as (opened, size):
            prefix = _fs.pread(opened, 16, 0)
            if len(prefix) != 16 or prefix[:8] != _MAGIC:
                _fail('invalid_workspace_metadata')
            header_size = int.from_bytes(prefix[8:], 'big')
            if not 1 <= header_size <= _HEADER_LIMIT:
                _fail('invalid_workspace_metadata')
            raw = _fs.pread(opened, header_size, 16)
            metadata = _parse(raw)
            try:
                if metadata['format'] != 'agentark.workspace.record/1':
                    _fail('invalid_workspace_metadata')
                _record_id(metadata['record_id'])
                scope = WorkspaceScope(**metadata['scope'])
                if scope.run_id != self.run_id or scope.agent_id != self.agent_id:
                    _fail('workspace_binding_mismatch')
                if filename != _sha(metadata['record_id'].encode()) + '.record':
                    _fail('workspace_binding_mismatch')
                items = metadata['files']
                if (type(items) is not list or not items or len(items) > self.limits.max_record_files
                        or metadata['file_count'] != len(items)):
                    _fail('record_quota')
                names = []
                offset = 0
                for item in items:
                    name, count, digest = item['path'], item['bytes'], item['sha256']
                    _path(name)
                    _path('records/' + metadata['record_id'] + '/' + name)
                    if (type(count) is not int or not 0 <= count <= self.limits.max_record_file_bytes
                            or type(digest) is not str or not re.fullmatch(r'[a-f0-9]{64}', digest)
                            or item['offset'] != offset):
                        _fail('invalid_workspace_metadata')
                    names.append(name)
                    offset += count
                _paths(names)
                if (names != sorted(names) or offset != metadata['bytes']
                        or offset > self.limits.max_record_bytes or size != 16 + header_size + offset
                        or metadata['digest'] != _sha(_json([[i['path'], i['bytes'], i['sha256']] for i in items]))):
                    _fail('record_integrity_error')
                _identity(metadata['created_at'])
                if 'own_history' in metadata:
                    from .own_history import _validate_admission
                    _validate_admission(metadata['own_history'])
            except (KeyError, TypeError):
                _fail('invalid_workspace_metadata')
            metadata['_storage_bytes'] = size
            if path is None:
                return metadata
            item = next((item for item in items if item['path'] == path), None)
            if item is None:
                _fail('file_not_in_scope')
            data = _fs.pread(opened, item['bytes'], 16 + header_size + item['offset'])
            if len(data) != item['bytes'] or _sha(data) != item['sha256']:
                _fail('record_integrity_error')
            return data, metadata, item

    def _records(self, fd, *, _own_recovery=None):
        result = {}
        folded = set()
        total = stored = 0
        with _subdir(fd, 'records', create=not self.read_only, private=True) as records:
            for name in _entries(records, self.limits.max_records, pending='ignore' if self.read_only else True):
                metadata = self._load_record(records, name)
                key = metadata['record_id']
                if key.casefold() in folded:
                    _fail('aliased_record_id')
                result[key] = metadata
                folded.add(key.casefold())
                total += metadata['bytes']
                stored += metadata['_storage_bytes']
                if stored > self.limits.max_archive_storage_bytes:
                    _fail('archive_storage_quota')
                if total > self.limits.max_published_bytes:
                    _fail('published_bytes_quota')
        # Owned-event raw batches and interrupted projections share this exact
        # ledger, but never enter model resolution merely by being on disk.
        from .own_history import _workspace_inventory
        for metadata in _workspace_inventory(self, fd, recovery=_own_recovery):
            key = metadata['record_id']
            if key.casefold() in folded:
                _fail('aliased_record_id')
            folded.add(key.casefold())
            result[key] = metadata
            total += metadata['bytes']
            stored += metadata['_storage_bytes']
        if len(result) > self.limits.max_records:
            _fail('published_bytes_quota')
        if total > self.limits.max_published_bytes:
            _fail('published_bytes_quota')
        if stored > self.limits.max_archive_storage_bytes:
            _fail('archive_storage_quota')
        return result

    def publish(self, snapshot, scope):
        if self._recovery_only:
            _fail('workspace_recovery_required')
        if self.read_only:
            _fail('read_only_workspace')
        if not isinstance(snapshot, RecordSnapshot) or not isinstance(scope, WorkspaceScope):
            raise TypeError('publish requires RecordSnapshot and WorkspaceScope')
        if (scope.run_id, scope.agent_id) != (self.run_id, self.agent_id):
            _fail('publication_scope_mismatch')
        total = sum(len(data) for _, data in snapshot.files)
        if (len(snapshot.files) > self.limits.max_record_files or total > self.limits.max_record_bytes
                or any(len(data) > self.limits.max_record_file_bytes for _, data in snapshot.files)):
            _fail('record_quota')
        metadata = _metadata(scope, snapshot)
        header = _json(metadata)
        if len(header) > _HEADER_LIMIT:
            _fail('record_metadata_quota')
        with self._locked() as fd:
            records = self._records(fd)
            prior = records.get(snapshot.record_id)
            if prior is not None:
                if prior['digest'] != snapshot.digest or prior['scope'] != asdict(scope):
                    _fail('immutable_record_conflict')
                # Idempotence never silently blesses a corrupted original.
                with _subdir(fd, 'records', private=True) as storage:
                    for name, data in snapshot.files:
                        existing, _, _ = self._load_record(storage, _sha(snapshot.record_id.encode()) + '.record', path=name)
                        if existing != data:
                            _fail('record_integrity_error')
                    # Exact reopen after an uncertain rename must establish
                    # durability again before a producer sends any archive ACK.
                    with _file(storage, _sha(snapshot.record_id.encode()) + '.record',
                               self.limits.max_record_bytes + _HEADER_LIMIT + 16, sync=True) as (opened, _):
                        _fs.fsync(opened)
                    _fs.fsync(storage)
                return _public_record(prior)
            if any(snapshot.record_id.casefold() == key.casefold() for key in records):
                _fail('aliased_record_id')
            if (len(records) >= self.limits.max_records
                    or sum(item['bytes'] for item in records.values()) + total > self.limits.max_published_bytes):
                _fail('published_bytes_quota')
            packed = _MAGIC + len(header).to_bytes(8, 'big') + header + b''.join(data for _, data in snapshot.files)
            if sum(item['_storage_bytes'] for item in records.values()) + len(packed) > self.limits.max_archive_storage_bytes:
                _fail('archive_storage_quota')
            with _subdir(fd, 'records', private=True) as storage:
                _atomic(storage, _sha(snapshot.record_id.encode()) + '.record', packed)
        return _public_record(metadata)

    def archive_decision(self, scope, *, messages, assistant=None, action=None,
                         images=(), record_id=None):
        """Archive caller-provided ORIGINAL messages before modifying working context.

        Exact JSON values remain in messages.json. Inline data URL images are also
        exported as binary files; no URL is fetched. Arbitrary JSON-safe provider
        replies/actions can be preserved without losing their structured fields.
        """
        record_id = record_id or 'decision-' + uuid.uuid4().hex
        message_bytes = _json(messages, pretty=True)
        if len(message_bytes) > self.limits.max_record_file_bytes:
            _fail('record_quota')
        files = [('messages.json', message_bytes)]
        image_manifest = []
        def add_image(name, data, expected=None):
            if type(data) is not bytes:
                _fail('snapshot_requires_immutable_bytes')
            mime, width, height = _image_info(data, self.limits)
            if expected is not None and mime != expected:
                _fail('image_mime_mismatch')
            files.append((name, data))
            image_manifest.append({'path': name, 'mime_type': mime, 'width': width, 'height': height,
                                   'sha256': _sha(data)})
        for name, data in images:
            add_image(name, data)
        def visit(value, depth=0):
            if depth > 64:
                _fail('json_depth_quota')
            if isinstance(value, dict):
                if value.get('type') == 'image_url':
                    url = value.get('image_url', {}).get('url') if isinstance(value.get('image_url'), dict) else None
                    if isinstance(url, str) and url.startswith('data:'):
                        match = re.fullmatch(r'data:(image/(?:png|jpeg|gif|webp));base64,([A-Za-z0-9+/=\r\n]+)', url)
                        if match is None or len(match[2]) > (self.limits.max_image_bytes * 4 // 3 + 8):
                            _fail('invalid_image_data_url')
                        try:
                            data = base64.b64decode(match[2], validate=True)
                        except ValueError:
                            _fail('invalid_image_data_url')
                        extension = {'image/png': 'png', 'image/jpeg': 'jpg', 'image/gif': 'gif', 'image/webp': 'webp'}[match[1]]
                        add_image(f'images/inline-{len(image_manifest):04d}.{extension}', data, match[1])
                for child in value.values():
                    visit(child, depth + 1)
            elif isinstance(value, (list, tuple)):
                for child in value:
                    visit(child, depth + 1)
        visit(messages)
        if image_manifest:
            files.append(('images.json', _json(image_manifest, pretty=True)))
        for name, value in (('assistant', assistant), ('action', action)):
            if value is not None:
                files.append((name + ('.txt' if type(value) is str else '.json'),
                              value.encode('utf-8') if type(value) is str else _json(value, pretty=True)))
        return self.publish(RecordSnapshot(record_id, tuple(files)), scope)

    def _namespace(self, namespace):
        if namespace == '_shared':
            _fail('reserved_notes_namespace')
        return '_shared' if namespace is None else _identity(namespace)

    def _all_notes(self, fd):
        result = {}
        total = count = 0
        with _subdir(fd, 'notes', create=not self.read_only, private=True) as notes:
            for name in _entries(notes, self.limits.max_note_namespaces, pending='ignore' if self.read_only else True):
                bundle = _parse(_read(notes, name, self.limits.max_notes_bytes * 6 + 131072))
                try:
                    namespace = _identity(bundle['namespace'])
                    if (bundle['format'] != 'agentark.workspace.notes/1'
                            or bundle['run_id'] != self.run_id or bundle['agent_id'] != self.agent_id
                            or name != _sha(namespace.encode()) + '.json'
                            or type(bundle['revision']) is not int or bundle['revision'] < 1
                            or type(bundle['notes']) is not dict
                            or bundle['digest'] != _sha(_json(bundle['notes']))):
                        _fail('invalid_workspace_metadata')
                    _paths(list(bundle['notes']))
                    for path, text in bundle['notes'].items():
                        if len(_path(path)) != 1 or type(text) is not str:
                            _fail('invalid_note')
                        data = text.encode('utf-8')
                        if len(data) > self.limits.max_note_bytes:
                            _fail('note_quota')
                        count += 1
                        total += len(data)
                    result[namespace] = bundle
                except (KeyError, TypeError, UnicodeError):
                    _fail('invalid_workspace_metadata')
        if count > self.limits.max_note_files or total > self.limits.max_notes_bytes:
            _fail('note_quota')
        return result

    def _replace_notes(self, fd, namespace, contents, *, expected_revision=None):
        all_notes = self._all_notes(fd)
        prior = all_notes.get(namespace, {'revision': 0, 'notes': {}})
        if expected_revision is not None and prior['revision'] != expected_revision:
            _fail('notes_revision_conflict')
        _paths(list(contents))
        if len(contents) > self.limits.max_note_files:
            _fail('note_quota')
        for name, text in contents.items():
            if len(_path(name)) != 1 or type(text) is not str:
                _fail('invalid_note')
            if len(text.encode('utf-8')) > self.limits.max_note_bytes:
                _fail('note_quota')
        bundle = {'format': 'agentark.workspace.notes/1', 'namespace': namespace,
                  'run_id': self.run_id, 'agent_id': self.agent_id, 'revision': prior['revision'] + 1, 'notes': contents, 'digest': _sha(_json(contents))}
        all_notes[namespace] = bundle
        if (len(all_notes) > self.limits.max_note_namespaces
                or sum(len(v['notes']) for v in all_notes.values()) > self.limits.max_note_files
                or sum(len(text.encode('utf-8')) for v in all_notes.values()
                       for text in v['notes'].values()) > self.limits.max_notes_bytes):
            _fail('note_quota')
        with _subdir(fd, 'notes', private=True) as notes:
            _atomic(notes, _sha(namespace.encode()) + '.json', _json(bundle), replace=True)
        return bundle

    def _closed_native_snapshot(self, budget):
        """Host-only bounded audit cursor; not a WorkspaceView or recovery owner."""
        return _closed_native_snapshot(self, budget)

    def begin(self, *, allowed_attempt_ids, notes_namespace=None):
        if self._recovery_only:
            _fail('workspace_recovery_required')
        if type(allowed_attempt_ids) not in (tuple, list) or len(allowed_attempt_ids) > self.limits.max_records:
            _fail('invalid_attempt_scope')
        attempts = tuple(_identity(item) for item in allowed_attempt_ids)
        namespace = self._namespace(notes_namespace)
        with self._locked() as fd:
            from .own_history import _model_admitted
            records = {key: value for key, value in self._records(fd).items()
                       if value['scope']['attempt_id'] in attempts and _model_admitted(self, value)}
        return WorkspaceView(self, records, namespace)

    def describe(self):
        with self._locked() as fd:
            recovery = None
            if self._recovery_only:
                from .own_history import _recovery_inventory
                recovery = _recovery_inventory(self, fd, self._own_history_recovery)
            records = self._records(fd, _own_recovery=recovery)
            notes = self._all_notes(fd)
        return {'format': 'agentark.workspace/1', 'run_id': self.run_id, 'agent_id': self.agent_id,
                **({'recovery_only': True} if self._recovery_only else {}),
                'attempt_ids': sorted({item['scope']['attempt_id'] for item in records.values()}),
                'record_count': len(records), 'published_bytes': sum(item['bytes'] for item in records.values()),
                'archive_storage_bytes': sum(item['_storage_bytes'] for item in records.values()),
                'note_files': sum(len(v['notes']) for v in notes.values()),
                'note_bytes': sum(len(text.encode()) for v in notes.values() for text in v['notes'].values()),
                'retention': 'immutable_until_explicit_owner_removal; quota_exhaustion_fails_closed',
                'limits': asdict(self.limits)}


class WorkspaceView:
    """Frozen record admission plus live, private notes. No gameplay authority."""
    def __init__(self, workspace, records, namespace):
        self.workspace = workspace
        self._records = records
        self.notes_namespace = namespace
        self.closed = False
        self._calls = self._text_bytes = self._image_bytes = self._images = 0
        self._lock = threading.RLock()

    def close(self):
        with self._lock:
            self.closed = True

    def _call(self):
        if self.workspace._recovery_only:
            _fail('workspace_recovery_required')
        if self.closed:
            _fail('workspace_view_closed')
        if self._calls >= self.workspace.limits.max_calls:
            _fail('tool_call_quota')
        self._calls += 1

    def _text(self, value):
        size = len(_json(value))
        if (size > self.workspace.limits.max_text_bytes
                or self._text_bytes + size > self.workspace.limits.max_total_text_bytes):
            _fail('tool_text_quota')
        self._text_bytes += size
        return value

    def _page(self, rows, key, offset, limit):
        if type(offset) is not int or offset < 0 or type(limit) is not int or not 1 <= limit <= 100:
            _fail('invalid_pagination')
        page = rows[offset:offset + limit]
        while page:
            result = {key: page, 'next_offset': offset + len(page) if offset + len(page) < len(rows) else None}
            if len(_json(result)) <= self.workspace.limits.max_text_bytes:
                return self._text(result)
            page.pop()
        return self._text({key: [], 'next_offset': None}) if offset >= len(rows) else _fail('tool_text_quota')

    def list_records(self, *, offset=0, limit=100):
        with self._lock:
            self._call()
            rows = [_public_record(self._records[key]) for key in sorted(self._records)]
            return self._page(rows, 'records', offset, limit)

    def list_files(self, path='', *, offset=0, limit=100):
        with self._lock:
            self._call()
            prefix = '/'.join(_path(path, empty=True))
            if type(offset) is not int or offset < 0 or type(limit) is not int or not 1 <= limit <= 100:
                _fail('invalid_pagination')
            with self.workspace._locked() as fd:
                bundle = self.workspace._all_notes(fd).get(self.notes_namespace, {'notes': {}})
            def rows():
                # notes/ sorts before records/. Do not allocate all potentially
                # thousands of record file rows merely to serve a bounded page.
                for name, text in sorted(bundle['notes'].items()):
                    data = text.encode('utf-8')
                    yield {'path': 'notes/' + name, 'bytes': len(data), 'sha256': _sha(data),
                           'read_only': False, 'provenance': self._note_provenance()}
                for key in sorted(self._records):
                    record = self._records[key]
                    for item in record['files']:
                        yield {'path': 'records/' + key + '/' + item['path'],
                               'bytes': item['bytes'], 'sha256': item['sha256'],
                               'record_id': key, 'record_digest': record['digest'],
                               'read_only': True, 'provenance': dict(record['scope'])}
            page = []
            index = 0
            more = False
            for row in rows():
                if prefix and row['path'] != prefix and not row['path'].startswith(prefix + '/'):
                    continue
                if index < offset:
                    index += 1
                    continue
                candidate = {'files': page + [row], 'next_offset': offset + len(page) + 1}
                if len(page) == limit or len(_json(candidate)) > self.workspace.limits.max_text_bytes:
                    if not page:
                        _fail('tool_text_quota')
                    more = True
                    break
                page.append(row)
            return self._text({'files': page, 'next_offset': offset + len(page) if more else None})

    def _note_provenance(self):
        return {'run_id': self.workspace.run_id, 'agent_id': self.workspace.agent_id,
                'notes_namespace': self.notes_namespace, 'source': 'model_note'}

    def _data(self, path):
        parts = _path(path)
        with self.workspace._locked() as fd:
            if len(parts) >= 3 and parts[0] == 'records':
                frozen = self._records.get(parts[1])
                if frozen is None:
                    _fail('file_not_in_scope')
                with _subdir(fd, 'records', private=True) as records:
                    data, metadata, item = self.workspace._load_record(
                        records, _sha(parts[1].encode()) + '.record', path='/'.join(parts[2:]))
                if metadata != frozen:
                    _fail('record_changed_after_admission')
                return {'path': path, 'data': data, 'sha256': item['sha256'],
                        'record_digest': metadata['digest'], 'provenance': metadata['scope']}
            if len(parts) == 2 and parts[0] == 'notes':
                bundle = self.workspace._all_notes(fd).get(self.notes_namespace, {'notes': {}})
                if parts[1] not in bundle['notes']:
                    _fail('file_not_in_scope')
                data = bundle['notes'][parts[1]].encode('utf-8')
                return {'path': path, 'data': data, 'sha256': _sha(data),
                        'provenance': self._note_provenance()}
        _fail('file_not_in_scope')

    def read_bytes(self, path):
        """Bounded, hash-verified machine reader; never return host filesystem paths."""
        with self._lock:
            self._call()
            return self._data(path)

    def read_file(self, path, *, start_line=1, max_lines=100, start_column=0):
        with self._lock:
            self._call()
            if (type(start_line) is not int or start_line < 1 or type(max_lines) is not int
                    or not 1 <= max_lines <= 200 or type(start_column) is not int or start_column < 0):
                _fail('invalid_pagination')
            result = self._data(path)
            try:
                text = result.pop('data').decode('utf-8')
            except UnicodeError:
                _fail('not_utf8_use_view_image')
            lines = text.splitlines(keepends=True)
            if start_line > len(lines) + 1 or (start_line <= len(lines) and start_column > len(lines[start_line - 1])):
                _fail('invalid_pagination')
            index = start_line - 1
            selected = ''.join(lines[index:index + max_lines])[start_column:]
            result.update({'start_line': start_line, 'start_column': start_column, 'text': '',
                           'next_line': None, 'next_column': 0})
            bound = min(self.workspace.limits.max_text_bytes,
                        self.workspace.limits.max_total_text_bytes - self._text_bytes)
            low, high = 0, len(selected)
            while low < high:
                middle = (low + high + 1) // 2
                # Reserve enough for the exact next-page line/column metadata.
                result['text'] = selected[:middle]
                if len(_json(result)) + 64 <= bound:
                    low = middle
                else:
                    high = middle - 1
            if selected and low == 0:
                _fail('tool_text_quota')
            result['text'] = selected[:low]
            remaining = low + start_column
            end = index
            while end < len(lines) and remaining >= len(lines[end]):
                remaining -= len(lines[end])
                end += 1
            if end < len(lines):
                result['next_line'], result['next_column'] = end + 1, remaining
            return self._text(result)

    def view_image(self, path):
        with self._lock:
            self._call()
            result = self._data(path)
            data = result.pop('data')
            mime, width, height = _image_info(data, self.workspace.limits)
            if (self._images >= self.workspace.limits.max_images
                    or self._image_bytes + len(data) > self.workspace.limits.max_total_image_bytes):
                _fail('tool_image_quota')
            self._images += 1
            self._image_bytes += len(data)
            return {**result, 'type': 'image', 'mime_type': mime, 'width': width, 'height': height,
                    'data': base64.b64encode(data).decode('ascii')}

    def view_frames(self, index_path, *, start_tick=None, end_tick=None,
                    samples=4, format='contact_sheet'):
        """Read a bounded selection from an admitted, committed temporal index.

        Tick bounds are inclusive. Even row sampling retains both endpoints;
        one sample selects the latest row. A contact sheet is derived display
        media, never new gameplay or observation authority.
        """
        from .archived_frames import view_frames
        with self._lock:
            self._call()
            return view_frames(self, index_path, start_tick=start_tick,
                               end_tick=end_tick, samples=samples, format=format)

    def write_note(self, name, text):
        with self._lock:
            self._call()
            if self.workspace.read_only:
                _fail('read_only_workspace')
            parts = _path(name)
            if len(parts) == 2 and parts[0] == 'notes':
                name = parts[1]
            elif len(parts) != 1:
                _fail('invalid_note_path')
            if type(text) is not str:
                _fail('invalid_note')
            try:
                data = text.encode('utf-8')
            except UnicodeError:
                _fail('invalid_note')
            if len(data) > self.workspace.limits.max_note_bytes:
                _fail('note_quota')
            result = {'path': 'notes/' + name, 'bytes': len(data), 'sha256': _sha(data),
                      'model_memory': True, 'provenance': self._note_provenance()}
            output_size = len(_json(result))
            if (output_size > self.workspace.limits.max_text_bytes
                    or output_size + self._text_bytes > self.workspace.limits.max_total_text_bytes):
                _fail('tool_text_quota')
            with self.workspace._locked() as fd:
                bundle = self.workspace._all_notes(fd).get(self.notes_namespace, {'notes': {}})
                contents = dict(bundle['notes'])
                contents[name] = text
                self.workspace._replace_notes(fd, self.notes_namespace, contents)
            return self._text(result)


def _image_info(data, limits):
    """Identify bounded raster formats from bytes, never extensions or active SVG.

    PNG is CRC/chunk/deflate-validated. Other formats receive bounded structural
    header/trailer checks; their downstream decoder remains a separate boundary.
    """
    if type(data) is not bytes or len(data) > limits.max_image_bytes:
        _fail('image_byte_quota')
    width = height = 0
    mime = None
    if data.startswith(b'\x89PNG\r\n\x1a\n'):
        mime = 'image/png'
        cursor = 8
        ihdr = False
        ended = False
        compressed = []
        chunks = 0
        while cursor + 12 <= len(data):
            chunks += 1
            if chunks > 4096:
                _fail('image_structure_quota')
            length = int.from_bytes(data[cursor:cursor + 4], 'big')
            kind = data[cursor + 4:cursor + 8]
            end = cursor + length + 12
            if end > len(data):
                _fail('invalid_image')
            payload = data[cursor + 8:end - 4]
            if (not all(65 <= b <= 90 or 97 <= b <= 122 for b in kind)
                    or kind == b'acTL' or (kind[0] < 97 and kind not in (b'IHDR', b'PLTE', b'IDAT', b'IEND'))):
                _fail('unsupported_image_structure')
            if zlib.crc32(kind + payload) & 0xffffffff != int.from_bytes(data[end - 4:end], 'big'):
                _fail('invalid_image')
            if not ihdr:
                if kind != b'IHDR' or length != 13:
                    _fail('invalid_image')
                width, height, bit_depth, color, compression, filtering, interlace = struct.unpack('>IIBBBBB', payload)
                valid_depths = {0: (1, 2, 4, 8, 16), 2: (8, 16), 3: (1, 2, 4, 8), 4: (8, 16), 6: (8, 16)}
                if (color not in valid_depths or bit_depth not in valid_depths[color]
                        or compression or filtering or interlace not in (0, 1)):
                    _fail('invalid_image')
                ihdr = True
                _image_dimensions(width, height, limits)
            elif kind == b'IHDR':
                _fail('invalid_image')
            if kind == b'IDAT':
                compressed.append(payload)
            if kind == b'IEND':
                if length != 0 or end != len(data):
                    _fail('invalid_image')
                ended = True
                break
            cursor = end
        if not ihdr or not ended or not compressed:
            _fail('invalid_image')
        channels = {0: 1, 2: 3, 3: 1, 4: 2, 6: 4}[color]
        passes = [(0, 0, 1, 1)] if not interlace else [
            (0, 0, 8, 8), (4, 0, 8, 8), (0, 4, 4, 8), (2, 0, 4, 4),
            (0, 2, 2, 4), (1, 0, 2, 2), (0, 1, 1, 2)]
        groups = []
        for x, y, dx, dy in passes:
            pw, ph = max(0, (width - x + dx - 1) // dx), max(0, (height - y + dy - 1) // dy)
            if pw and ph:
                groups.append((((pw * channels * bit_depth + 7) // 8) + 1, ph))
        expected_size = sum(row_size * rows for row_size, rows in groups)
        decoder = zlib.decompressobj()
        decoded = group = row = column = 0
        try:
            for chunk in compressed:
                pending = chunk
                while pending:
                    out = decoder.decompress(pending, min(65536, expected_size - decoded + 1))
                    next_pending = decoder.unconsumed_tail
                    if decoded + len(out) > expected_size or (pending == next_pending and not out):
                        _fail('invalid_image')
                    cursor_out = 0
                    while cursor_out < len(out):
                        if group >= len(groups):
                            _fail('invalid_image')
                        row_size, rows = groups[group]
                        if column == 0 and out[cursor_out] > 4:
                            _fail('invalid_image')
                        take = min(row_size - column, len(out) - cursor_out)
                        column += take; cursor_out += take
                        if column == row_size:
                            column = 0; row += 1
                            if row == rows:
                                row = 0; group += 1
                    decoded += len(out)
                    pending = next_pending
            if not decoder.eof or decoder.unused_data or decoded != expected_size:
                _fail('invalid_image')
        except zlib.error:
            _fail('invalid_image')
    elif data.startswith(b'\xff\xd8') and data.endswith(b'\xff\xd9'):
        mime = 'image/jpeg'
        cursor = 2
        while cursor < len(data) - 2:
            if data[cursor] != 255:
                _fail('invalid_image')
            while cursor < len(data) and data[cursor] == 255:
                cursor += 1
            if cursor >= len(data):
                _fail('invalid_image')
            marker = data[cursor]; cursor += 1
            if marker == 0xda:
                break
            if marker in (0xd8, 0xd9) or 0xd0 <= marker <= 0xd7:
                continue
            if cursor + 2 > len(data):
                _fail('invalid_image')
            length = int.from_bytes(data[cursor:cursor + 2], 'big')
            if length < 2 or cursor + length > len(data):
                _fail('invalid_image')
            if marker in (0xc0, 0xc1, 0xc2, 0xc3, 0xc5, 0xc6, 0xc7, 0xc9, 0xca, 0xcb, 0xcd, 0xce, 0xcf):
                if length < 8:
                    _fail('invalid_image')
                height = int.from_bytes(data[cursor + 3:cursor + 5], 'big')
                width = int.from_bytes(data[cursor + 5:cursor + 7], 'big')
            cursor += length
    elif data.startswith((b'GIF87a', b'GIF89a')) and len(data) >= 14 and data.endswith(b';'):
        mime = 'image/gif'
        width, height = struct.unpack('<HH', data[6:10])
        # Reject obviously incomplete image blocks; full decoder is downstream.
        if b',' not in data[13:-1]:
            _fail('invalid_image')
    elif data.startswith(b'RIFF') and len(data) >= 30 and data[8:12] == b'WEBP':
        mime = 'image/webp'
        if int.from_bytes(data[4:8], 'little') + 8 != len(data):
            _fail('invalid_image')
        kind, payload = data[12:16], data[20:]
        chunk_size = int.from_bytes(data[16:20], 'little')
        if 20 + chunk_size > len(data):
            _fail('invalid_image')
        if kind == b'VP8X' and len(payload) >= 10:
            width, height = 1 + int.from_bytes(payload[4:7], 'little'), 1 + int.from_bytes(payload[7:10], 'little')
        elif kind == b'VP8 ' and len(payload) >= 10 and payload[3:6] == b'\x9d\x01\x2a':
            width, height = int.from_bytes(payload[6:8], 'little') & 16383, int.from_bytes(payload[8:10], 'little') & 16383
        elif kind == b'VP8L' and len(payload) >= 5 and payload[0] == 47:
            packed = int.from_bytes(payload[1:5], 'little')
            width, height = (packed & 16383) + 1, ((packed >> 14) & 16383) + 1
    if mime is None:
        _fail('unsupported_image_type')
    _image_dimensions(width, height, limits)
    return mime, width, height


def _image_dimensions(width, height, limits):
    if not 0 < width <= 65535 or not 0 < height <= 65535 or width * height > limits.max_image_pixels:
        _fail('image_dimension_quota')


def _stage_file(fd, name, data, *, read_only=False):
    parts = _path(name)
    current = os.dup(fd)
    try:
        for part in parts[:-1]:
            try:
                os.mkdir(part, 0o700, dir_fd=current)
            except FileExistsError:
                pass
            child = os.open(part, _FLAGS, dir_fd=current)
            os.close(current)
            current = child
        _atomic(current, parts[-1], data)
        if read_only:
            os.chmod(parts[-1], 0o400, dir_fd=current, follow_symlinks=False)
    finally:
        os.close(current)


def _remove_tree(fd, name, *, budget):
    """Remove only a known bounded no-link native stage, never follow targets."""
    count = 0
    def remove(parent, child_name):
        nonlocal count
        count += 1
        if count > budget:
            _fail('directory_entry_quota')
        info = os.stat(child_name, dir_fd=parent, follow_symlinks=False)
        if stat.S_ISDIR(info.st_mode):
            with _subdir(parent, child_name) as directory:
                for item in _entries(directory, budget):
                    remove(directory, item)
            os.rmdir(child_name, dir_fd=parent)
        else:
            _regular(info, 2**63 - 1)
            os.unlink(child_name, dir_fd=parent)
    remove(fd, name)
    os.fsync(fd)


@dataclass
class NativeFileScope:
    cwd: Path
    records_roots: tuple[Path, ...]
    notes_root: Path
    logical_index: str
    generation_id: str
    _workspace: 'NativeFileWorkspace'
    _view: WorkspaceView
    _expected: dict
    _base_revision: int
    closed: bool = False

    def validate(self):
        """Post-turn validation only: caller must first settle the native worker."""
        self._workspace._validate(self)

    def close(self, *, settled=True):
        """Validate and atomically import notes, or quarantine an unsettled turn."""
        self._workspace._close(self, settled=settled)


class NativeFileWorkspace:
    """Materialize the same admitted bytes for native file-capable harnesses.

    The adapter enforces actual read/write permissions and waits for its worker
    to settle before close(). An unsettled/pending lease is never auto-recovered,
    including after process restart. chmod is not a hostile-process sandbox.
    """
    def __init__(self, workspace):
        if os.name == 'nt':
            _fail('native_file_staging_requires_posix')
        if not isinstance(workspace, FileWorkspace) or workspace.read_only:
            raise TypeError('native staging requires a writable FileWorkspace')
        self.workspace = workspace
        self._lock = threading.RLock()
        self._active = None
        self._tainted = False

    def bind(self, *, allowed_attempt_ids, notes_namespace=None):
        with self._lock:
            if self._tainted or (self._active is not None and not self._active.closed):
                _fail('native_workspace_unsettled')
            # Admission precedes IO; no future publication appears in this view.
            view = self.workspace.begin(allowed_attempt_ids=allowed_attempt_ids,
                                        notes_namespace=notes_namespace)
            generation = 'scope-' + uuid.uuid4().hex
            expected = {}
            with self.workspace._locked() as fd, _subdir(fd, 'native', private=True) as native:
                if _exists(native, 'lease.json'):
                    self._tainted = True
                    _fail('native_workspace_unsettled')
                notes = self.workspace._all_notes(fd).get(view.notes_namespace, {'notes': {}, 'revision': 0})
                lease = {'format': 'agentark.workspace.native-lease/1', 'generation_id': generation,
                         'namespace': view.notes_namespace, 'base_revision': notes['revision']}
                _atomic(native, 'lease.json', _json(lease))
                try:
                    with _subdir(native, generation, create=True, private=True) as stage:
                        for name in ('records', 'notes'):
                            with _subdir(stage, name, create=True, private=True):
                                pass
                        rows = []
                        with _subdir(fd, 'records', private=True) as records:
                            for record_id, metadata in sorted(view._records.items()):
                                rows.append(_public_record(metadata))
                                for item in metadata['files']:
                                    data, actual, _ = self.workspace._load_record(
                                        records, _sha(record_id.encode()) + '.record', path=item['path'])
                                    if metadata != actual:
                                        _fail('record_changed_after_admission')
                                    name = 'records/' + record_id + '/' + item['path']
                                    _stage_file(stage, name, data, read_only=True)
                                    expected[name] = _sha(data)
                        for name, text in notes['notes'].items():
                            _stage_file(stage, 'notes/' + name, text.encode('utf-8'))
                        index = _json({'format': 'agentark.workspace.native/1',
                                       'run_id': self.workspace.run_id, 'agent_id': self.workspace.agent_id,
                                       'records': rows, 'notes': 'notes/',
                                       'notes_namespace': view.notes_namespace}, pretty=True)
                        _stage_file(stage, 'index.json', index, read_only=True)
                        expected['index.json'] = _sha(index)
                    cwd = self.workspace.directory / 'native' / generation
                    scope = NativeFileScope(cwd, (cwd / 'records',), cwd / 'notes',
                                            index.decode('utf-8'), generation, self, view,
                                            expected, notes['revision'])
                    self._active = scope
                except BaseException:
                    self._tainted = True
                    raise
            return scope

    def _validate(self, scope):
        with self._lock:
            if self._tainted or self._active is not scope or scope.closed:
                _fail('native_workspace_unsettled')
            try:
                limits = self.workspace.limits
                with self.workspace._locked() as fd, _subdir(fd, 'native', private=True) as native:
                    lease = _parse(_read(native, 'lease.json', 4096))
                    if type(lease) is not dict or lease.get('generation_id') != scope.generation_id:
                        _fail('native_lease_conflict')
                    with _subdir(native, scope.generation_id, private=True) as stage:
                        # Separate small notes budget; an extra native file can
                        # never use the larger immutable record byte allowance.
                        roots = _entries(stage, 3)
                        if roots != ['index.json', 'notes', 'records']:
                            _fail('unexpected_native_file')
                        if os.stat('index.json', dir_fd=stage, follow_symlinks=False).st_mode & 0o222:
                            _fail('native_records_modified')
                        index = _read(stage, 'index.json', _HEADER_LIMIT * 4)
                        if _sha(index) != scope._expected['index.json']:
                            _fail('native_records_modified')
                        expected = {name.removeprefix('records/'): digest for name, digest in scope._expected.items()
                                    if name.startswith('records/')}
                        with _subdir(stage, 'records', private=True) as records:
                            actual = _scan_tree(records, max(1, len(expected)),
                                                limits.max_record_file_bytes, limits.max_published_bytes,
                                                expected_paths=expected, read_only=True)
                        if {name: _sha(data) for name, data in actual.items()} != expected:
                            _fail('native_records_modified')
                        with _subdir(stage, 'notes', private=True) as notes:
                            actual_notes = _scan_tree(notes, limits.max_note_files,
                                                      limits.max_note_bytes, limits.max_notes_bytes, flat=True)
                        if any(len(_path(name)) != 1 for name in actual_notes):
                            _fail('invalid_note_path')
                        contents = {name: data.decode('utf-8') for name, data in actual_notes.items()}
                    return contents
            except (OSError, UnicodeError, WorkspaceError):
                self._tainted = True
                _fail('native_workspace_quarantined')

    def _close(self, scope, *, settled):
        with self._lock:
            if scope is not self._active or scope.closed:
                _fail('native_workspace_unsettled')
            if not settled:
                self._tainted = True
                scope.closed = True
                scope._view.close()
                return
            try:
                contents = self._validate(scope)
                with self.workspace._locked() as fd, _subdir(fd, 'native', private=True) as native:
                    lease = _parse(_read(native, 'lease.json', 4096))
                    if type(lease) is not dict or lease.get('generation_id') != scope.generation_id:
                        _fail('native_lease_conflict')
                    self.workspace._replace_notes(fd, scope._view.notes_namespace, contents,
                                                  expected_revision=scope._base_revision)
                    _remove_tree(native, scope.generation_id,
                                 budget=(len(scope._expected) + self.workspace.limits.max_note_files + 4) * 34)
                    os.unlink('lease.json', dir_fd=native)
                    os.fsync(native)
                scope.closed = True
                scope._view.close()
            except (OSError, WorkspaceError):
                self._tainted = True
                _fail('native_workspace_quarantined')


class _ClosedInspectionIncomplete(Exception):
    """Private cursor could not establish a complete stable owner snapshot."""
    def __init__(self, code):
        self.code = code
        super().__init__(code)


class _ClosedNativeSnapshot:
    """Descriptor-scoped cursor. Never returned by the public audit consumer."""
    def __init__(self, workspace, fd, budget):
        self.workspace, self.fd, self.budget = workspace, fd, budget
        self.rows = []
        total = stored = 0
        folded = set()
        digest = hashlib.sha256()
        # Enumerate once. Directory and entry signatures are rechecked at close,
        # so even add-then-remove mutations cannot masquerade as this inventory.
        visited = 0
        with os.scandir(fd) as entries:
            for entry in entries:
                budget.check()
                visited += 1
                if visited > workspace.limits.max_records + 16:
                    _fail('directory_entry_quota')
                if entry.name.startswith('.pending-'):
                    _regular(entry.stat(follow_symlinks=False), 2**63 - 1, private=True)
                    raise _ClosedInspectionIncomplete('unpublished_workspace_record')
                if len(self.rows) >= workspace.limits.max_records:
                    _fail('directory_entry_quota')
                before = _signature(entry.stat(follow_symlinks=False))
                metadata = workspace._load_record(fd, entry.name)
                budget.check()
                if before != _signature(os.stat(entry.name, dir_fd=fd, follow_symlinks=False)):
                    raise _ClosedInspectionIncomplete('workspace_changed_during_inspection')
                key = metadata['record_id']
                if key.casefold() in folded:
                    _fail('aliased_record_id')
                folded.add(key.casefold())
                total += metadata['bytes']; stored += metadata['_storage_bytes']
                if total > workspace.limits.max_published_bytes:
                    _fail('published_bytes_quota')
                if stored > workspace.limits.max_archive_storage_bytes:
                    _fail('archive_storage_quota')
                if metadata['scope']['attempt_id'] != 'native-run':
                    raise _ClosedInspectionIncomplete('unsupported_mixed_workspace_scope')
                if metadata['scope']['source'] != 'native_private_audit':
                    _fail('native_workspace_scope_mismatch')
                row = (entry.name, metadata, before)
                budget.retain(row)
                self.rows.append(row)
        # Sorting small bounded metadata is independent of journal sequence.
        self.rows.sort(key=lambda row: row[0])
        for name, metadata, signature in self.rows:
            budget.check()
            digest.update(_json([name, metadata['digest'], signature]))
        self.inventory_digest = digest.hexdigest()
        self.storage_bytes = stored

    def read_record(self, row):
        """Verify every payload in order; retain only bounded record.json bytes."""
        name, metadata, signature = row
        raw = None
        bound = self.workspace.limits.max_record_bytes + _HEADER_LIMIT + 16
        with _file(self.fd, name, bound) as (opened, size):
            if _signature(os.fstat(opened)) != signature:
                raise _ClosedInspectionIncomplete('workspace_changed_during_inspection')
            base = size - metadata['bytes']
            for item in metadata['files']:
                self.budget.check()
                if item['path'] == 'record.json' and item['bytes'] > 4 * 1024 * 1024:
                    _fail('journal_metadata_bytes')
                digest = hashlib.sha256()
                chunks = [] if item['path'] == 'record.json' else None
                offset = 0
                while offset < item['bytes']:
                    self.budget.check()
                    count = min(65536, item['bytes'] - offset)
                    data = os.pread(opened, count, base + item['offset'] + offset)
                    if len(data) != count:
                        raise _ClosedInspectionIncomplete('workspace_changed_during_inspection')
                    digest.update(data)
                    if chunks is not None:
                        chunks.append(data)
                    offset += count
                    self.budget.check()
                if digest.hexdigest() != item['sha256']:
                    _fail('record_integrity_error')
                if chunks is not None:
                    raw = b''.join(chunks)
                del chunks
            self.budget.check()
        if raw is None:
            _fail('file_not_in_scope')
        return raw

    def verify(self):
        for name, _, signature in self.rows:
            self.budget.check()
            if _signature(os.stat(name, dir_fd=self.fd, follow_symlinks=False)) != signature:
                raise _ClosedInspectionIncomplete('workspace_changed_during_inspection')


@contextmanager
def _closed_native_snapshot(workspace, budget):
    """No new lock file, no views, quota resets, writes or resumed authority.

    The snapshot is closed under a shared nonblocking lock. Its final directory,
    binding and per-file signatures additionally detect uncooperative mutation.
    Mixed own-history vaults need a separate bounded inventory implementation;
    refusing them is safer than omitting their existing joint storage charge.
    """
    if os.name == 'nt':
        raise _ClosedInspectionIncomplete('native_file_staging_requires_posix')
    if type(workspace) is not FileWorkspace or workspace._recovery_only:
        _fail('closed_native_workspace_required')
    identity = (workspace.root, workspace.run_id, workspace.agent_id, workspace._key,
                workspace.limits)
    expected_key = _sha(_json([workspace.run_id, workspace.agent_id]))
    if workspace._key != expected_key:
        _fail('workspace_binding_mismatch')
    budget.check()
    if not workspace._thread_lock.acquire(blocking=False):
        raise _ClosedInspectionIncomplete('workspace_busy')
    try:
        with _open_directory(workspace.root) as root:
            info = os.fstat(root)
            if info.st_uid != os.getuid() or info.st_mode & 0o022:
                _fail('workspace_root_not_private')
            if _exists(root, 'own-history'):
                raise _ClosedInspectionIncomplete('unsupported_mixed_own_history_inventory')
            with _subdir(root, 'owners', private=True) as owners, \
                    _subdir(owners, expected_key, private=True) as owner:
                if _exists(owner, 'own-history-pending'):
                    raise _ClosedInspectionIncomplete('unsupported_mixed_own_history_inventory')
                with _file(owner, '.lock', 0) as (lock, _):
                    try:
                        fcntl.flock(lock, fcntl.LOCK_SH | fcntl.LOCK_NB)
                    except BlockingIOError:
                        raise _ClosedInspectionIncomplete('workspace_busy') from None
                    try:
                        expected = {'format': 'agentark.workspace.owner/1',
                                    'run_id': workspace.run_id, 'agent_id': workspace.agent_id}
                        binding = _signature(os.stat('binding.json', dir_fd=owner, follow_symlinks=False))
                        if _parse(_read(owner, 'binding.json', 4096)) != expected:
                            _fail('workspace_binding_mismatch')
                        with _subdir(owner, 'records', private=True) as records:
                            dirs = tuple(_signature(os.fstat(fd)) for fd in (root, owners, owner, records))
                            cursor = _ClosedNativeSnapshot(workspace, records, budget)
                            yield cursor
                            budget.check()
                            cursor.verify()
                            if (identity != (workspace.root, workspace.run_id, workspace.agent_id,
                                    workspace._key, workspace.limits) or
                                    dirs != tuple(_signature(os.fstat(fd)) for fd in (root, owners, owner, records)) or
                                    binding != _signature(os.stat('binding.json', dir_fd=owner, follow_symlinks=False))):
                                raise _ClosedInspectionIncomplete('workspace_changed_during_inspection')
                            # A detached descriptor alone cannot detect a
                            # renamed/replaced ancestor. Reopen the original
                            # owner route without following any symlink.
                            with _open_directory(identity[0]) as current_root, \
                                    _subdir(current_root, 'owners', private=True) as current_owners, \
                                    _subdir(current_owners, expected_key, private=True) as current_owner, \
                                    _subdir(current_owner, 'records', private=True) as current_records:
                                if dirs != tuple(_signature(os.fstat(fd)) for fd in
                                        (current_root, current_owners, current_owner, current_records)):
                                    raise _ClosedInspectionIncomplete('workspace_changed_during_inspection')
                            budget.check()
                    finally:
                        fcntl.flock(lock, fcntl.LOCK_UN)
    except OSError:
        raise _ClosedInspectionIncomplete('workspace_changed_during_inspection') from None
    finally:
        workspace._thread_lock.release()
