"""Local NTFS primitives for evaluator-owned workspaces (not an OS sandbox)."""
from __future__ import annotations

from contextlib import ExitStack, contextmanager, nullcontext
import ctypes as ct
from ctypes import wintypes as wt
from functools import lru_cache
import errno
import msvcrt
import os
from pathlib import Path
import re
import stat as modes
from types import SimpleNamespace


_kernel = ct.WinDLL('kernel32', use_last_error=True)
_security = ct.WinDLL('advapi32', use_last_error=True)
_nt = ct.WinDLL('ntdll')
_pointer = ct.c_void_p
_invalid = _pointer(-1).value
_read = 0x80000000
_write = 0x40000000
_delete = 0x10000
_read_control = 0x20000
_attributes = 0x80
_share_read = 1
_share_write = 2
_share_all = 7
_open_existing = 3
_file_open = 1
_file_create = 2
_file_open_if = 3
_file_created = 2
_file_directory = 1
_file_write_through = 2
_file_sync_nonalert = 0x20
_synchronize = 0x100000
_case_insensitive = 0x40
_dont_reparse = 0x1000
_open_reparse = 0x00200000
_backup_semantics = 0x02000000
_write_through = 0x80000000
_directory = 0x10
_reparse = 0x400
_protected_dacl = 0x1000
_system_sid = 'S-1-5-18'
_invalid_component = re.compile(r'[\x00-\x1f<>:"/\\|?*]|[. ]$')
_device_name = re.compile(r'(?i)(CON|PRN|AUX|NUL|COM[1-9¹²³]|LPT[1-9¹²³])(\..*)?')


class _Overlapped(ct.Structure):
    _fields_ = [('internal', ct.c_size_t), ('internal_high', ct.c_size_t),
                ('offset', wt.DWORD), ('offset_high', wt.DWORD), ('event', wt.HANDLE)]


class _Information(ct.Structure):
    _fields_ = [('attributes', wt.DWORD), ('created', wt.FILETIME),
                ('accessed', wt.FILETIME), ('modified', wt.FILETIME), ('volume', wt.DWORD),
                ('size_high', wt.DWORD), ('size_low', wt.DWORD), ('links', wt.DWORD),
                ('index_high', wt.DWORD), ('index_low', wt.DWORD)]


class _Basic(ct.Structure):
    _fields_ = [('created', ct.c_int64), ('accessed', ct.c_int64),
                ('modified', ct.c_int64), ('changed', ct.c_int64), ('attributes', wt.DWORD)]


class _Acl(ct.Structure):
    _fields_ = [('revision', ct.c_ubyte), ('reserved', ct.c_ubyte), ('size', wt.WORD),
                ('count', wt.WORD), ('reserved2', wt.WORD)]


class _Ace(ct.Structure):
    _fields_ = [('kind', ct.c_ubyte), ('flags', ct.c_ubyte), ('size', wt.WORD),
                ('mask', wt.DWORD), ('sid_start', wt.DWORD)]


class _Rename(ct.Structure):
    _fields_ = [('flags', wt.DWORD), ('directory', wt.HANDLE), ('length', wt.DWORD),
                ('name', wt.WCHAR * 1)]


class _UnicodeString(ct.Structure):
    _fields_ = [('length', wt.WORD), ('capacity', wt.WORD), ('buffer', _pointer)]


class _ObjectAttributes(ct.Structure):
    _fields_ = [('size', wt.ULONG), ('root', wt.HANDLE), ('name', _pointer),
                ('flags', wt.ULONG), ('security', _pointer), ('qos', _pointer)]


class _DirectoryRow(ct.Structure):
    _fields_ = [('next', wt.ULONG), ('index', wt.ULONG), ('timestamps', ct.c_int64 * 6),
                ('attributes', wt.ULONG), ('length', wt.ULONG), ('ea_size', wt.ULONG),
                ('short_length', ct.c_ubyte), ('short_name', wt.WCHAR * 12),
                ('file_id', ct.c_int64), ('name', wt.WCHAR * 1)]


def _api(dll, name, result, *parameters):
    function = getattr(dll, name)
    function.restype, function.argtypes = result, parameters
    return function


_create = _api(_kernel, 'CreateFileW', wt.HANDLE, wt.LPCWSTR, wt.DWORD, wt.DWORD,
               _pointer, wt.DWORD, wt.DWORD, wt.HANDLE)
_close = _api(_kernel, 'CloseHandle', wt.BOOL, wt.HANDLE)
_flush = _api(_kernel, 'FlushFileBuffers', wt.BOOL, wt.HANDLE)
_local_free = _api(_kernel, 'LocalFree', _pointer, _pointer)
_information = _api(_kernel, 'GetFileInformationByHandle', wt.BOOL, wt.HANDLE, _pointer)
_ex_information = _api(_kernel, 'GetFileInformationByHandleEx', wt.BOOL,
                       wt.HANDLE, ct.c_int, _pointer, wt.DWORD)
_set_information = _api(_kernel, 'SetFileInformationByHandle', wt.BOOL,
                        wt.HANDLE, ct.c_int, _pointer, wt.DWORD)
_drive_type = _api(_kernel, 'GetDriveTypeW', wt.UINT, wt.LPCWSTR)
_volume = _api(_kernel, 'GetVolumeInformationW', wt.BOOL, wt.LPCWSTR, _pointer,
               wt.DWORD, _pointer, _pointer, _pointer, wt.LPWSTR, wt.DWORD)
_lock = _api(_kernel, 'LockFileEx', wt.BOOL, wt.HANDLE, wt.DWORD, wt.DWORD,
             wt.DWORD, wt.DWORD, _pointer)
_unlock = _api(_kernel, 'UnlockFileEx', wt.BOOL, wt.HANDLE, wt.DWORD,
               wt.DWORD, wt.DWORD, _pointer)
_get_security = _api(_security, 'GetSecurityInfo', wt.DWORD, wt.HANDLE, wt.DWORD, wt.DWORD,
                     _pointer, _pointer, _pointer, _pointer, _pointer)
_get_control = _api(_security, 'GetSecurityDescriptorControl', wt.BOOL,
                    _pointer, _pointer, _pointer)
_get_ace = _api(_security, 'GetAce', wt.BOOL, _pointer, wt.DWORD, _pointer)
_sid_string = _api(_security, 'ConvertSidToStringSidW', wt.BOOL, _pointer, _pointer)
_to_descriptor = _api(_security, 'ConvertStringSecurityDescriptorToSecurityDescriptorW',
                      wt.BOOL, wt.LPCWSTR, wt.DWORD, _pointer, _pointer)
_process_token = _api(_security, 'OpenProcessToken', wt.BOOL, wt.HANDLE, wt.DWORD, _pointer)
_current_process = _api(_kernel, 'GetCurrentProcess', wt.HANDLE)
_token_information = _api(_security, 'GetTokenInformation', wt.BOOL, wt.HANDLE, ct.c_int,
                          _pointer, wt.DWORD, _pointer)
_nt_create = _api(_nt, 'NtCreateFile', wt.LONG, _pointer, wt.DWORD, _pointer, _pointer,
                  _pointer, wt.ULONG, wt.ULONG, wt.ULONG, wt.ULONG, _pointer, wt.ULONG)
_nt_error = _api(_nt, 'RtlNtStatusToDosError', wt.ULONG, wt.LONG)
_nt_set = _api(_nt, 'NtSetInformationFile', wt.LONG, wt.HANDLE, _pointer,
               _pointer, wt.ULONG, ct.c_int)


def _check(ok):
    if not ok:
        raise ct.WinError(ct.get_last_error())


def _checked_handle(handle):
    _check(handle not in (None, _invalid))
    return handle


def _sid_text(sid):
    buffer = _pointer()
    _check(_sid_string(sid, ct.byref(buffer)))
    try:
        return ct.wstring_at(buffer)
    finally:
        _local_free(buffer)


@lru_cache(maxsize=1)
def _user_sid():
    token, size = wt.HANDLE(), wt.DWORD()
    _check(_process_token(_current_process(), 8, ct.byref(token)))
    try:
        _token_information(token, 1, None, 0, ct.byref(size))
        if not size.value:
            raise ct.WinError(ct.get_last_error())
        buffer = ct.create_string_buffer(size.value)
        _check(_token_information(token, 1, buffer, size, ct.byref(size)))
        return _sid_text(_pointer.from_buffer(buffer))
    finally:
        _close(token)


@contextmanager
def _creation_security():
    user = _user_sid()
    descriptor = _pointer()
    _check(_to_descriptor(f'O:{user}D:P(A;;FA;;;{user})(A;;FA;;;SY)', 1,
                          ct.byref(descriptor), None))
    try:
        yield descriptor
    finally:
        _local_free(descriptor)


def _private(handle):
    owner, acl, descriptor = _pointer(), _pointer(), _pointer()
    error = _get_security(handle, 1, 5, ct.byref(owner), None, ct.byref(acl),
                          None, ct.byref(descriptor))
    if error:
        raise ct.WinError(error)
    try:
        user = _user_sid()
        if not owner or not acl or _sid_text(owner) != user:
            return False
        control, revision = wt.WORD(), wt.DWORD()
        _check(_get_control(descriptor, ct.byref(control), ct.byref(revision)))
        if not (control.value & _protected_dacl):
            return False
        user_access = 0
        for index in range(_Acl.from_address(acl.value).count):
            entry = _pointer()
            _check(_get_ace(acl, index, ct.byref(entry)))
            ace = _Ace.from_address(entry.value)
            if ace.kind != 0 or ace.flags or ace.size < 16:
                return False
            principal = _sid_text(entry.value + _Ace.sid_start.offset)
            if principal == user:
                user_access |= ace.mask
            elif principal != _system_sid:
                return False
        return user_access == 0x1f01ff
    finally:
        _local_free(descriptor)


def _info(handle, *, security=False):
    basic, identity = _Basic(), _Information()
    _check(_information(handle, ct.byref(identity)))
    _check(_ex_information(handle, 0, ct.byref(basic), ct.sizeof(basic)))
    if (basic.attributes | identity.attributes) & _reparse:
        raise PermissionError('Reparse points are not workspace objects')
    directory = bool(identity.attributes & _directory)
    return SimpleNamespace(
        st_mode=(modes.S_IFDIR if directory else modes.S_IFREG) | 0o600,
        st_dev=identity.volume, st_ino=(identity.index_high << 32) | identity.index_low,
        st_nlink=identity.links, st_size=(identity.size_high << 32) | identity.size_low,
        st_mtime_ns=basic.modified * 100, st_ctime_ns=basic.changed * 100,
        private=_private(handle) if security else False,
    )


def _wide(path):
    return '\\\\?\\' + os.fspath(path)


def _component(name):
    if (not name or len(name.encode('utf-16-le')) > 510 or name in ('.', '..') or _invalid_component.search(name)
            or _device_name.fullmatch(name)):
        raise PermissionError('Invalid Windows workspace component')
    return name


def _open_path(path, access, share):
    return _checked_handle(_create(_wide(path), access, share, None, _open_existing,
                                   _backup_semantics | _open_reparse | _write_through, None))


def _relative(parent, name, access, share, *, disposition=_file_open, directory=False, security=None):
    encoded = _component(name).encode('utf-16-le')
    buffer = ct.create_string_buffer(encoded)
    string = _UnicodeString(len(encoded), len(encoded), ct.addressof(buffer))
    attrs = _ObjectAttributes(ct.sizeof(_ObjectAttributes), parent.handle,
                              ct.addressof(string), _case_insensitive | _dont_reparse,
                              security, None)
    handle = wt.HANDLE()
    result = (ct.c_size_t * 2)()
    options = _open_reparse | _file_write_through | _file_sync_nonalert
    if directory:
        options |= _file_directory
    status = _nt_create(ct.byref(handle), access | _synchronize, ct.byref(attrs), result,
                        None, 0, share, disposition, options, None, 0)
    if status < 0:
        raise ct.WinError(_nt_error(status))
    return handle.value, result[1] == _file_created


class Directory:
    def __init__(self, path, handle, parent):
        self.path, self.handle, self.parent = path, handle, parent

    def child(self, name):
        return self.path / _component(name)


@contextmanager
def _directory_at(path, *, create=False, exclusive=False, parent=None):
    if parent is None:
        handle = _open_path(path, _read, _share_read | _share_write)
        created = False
    else:
        with _creation_security() if create else nullcontext(None) as security:
            disposition = _file_create if exclusive else _file_open_if if create else _file_open
            handle, created = _relative(
                parent, path.name, _read, _share_read | _share_write,
                disposition=disposition, directory=True,
                security=security)
    try:
        if not modes.S_ISDIR(_info(handle).st_mode):
            raise NotADirectoryError(path)
        value = Directory(path, handle, parent)
        if created:
            fsync(parent)
        yield value
    finally:
        _close(handle)


@contextmanager
def open_directory(path, *, create=False):
    path = Path(os.path.abspath(path))
    if not re.fullmatch(r'[A-Za-z]:\\', path.anchor) or _drive_type(path.anchor) != 3:
        raise PermissionError('Workspace must be on a fixed local NTFS drive')
    fs_name = ct.create_unicode_buffer(32)
    _check(_volume(path.anchor, None, 0, None, None, None, fs_name, len(fs_name)))
    if fs_name.value != 'NTFS':
        raise PermissionError('Workspace requires NTFS')
    with ExitStack() as stack:
        directory = stack.enter_context(_directory_at(Path(path.anchor)))
        for part in path.parts[1:]:
            directory = stack.enter_context(subdir(directory, part, create=create))
        yield directory


def subdir(directory, name, *, create=False):
    return _directory_at(directory.child(name), create=create, parent=directory)


def create_subdir(directory, name):
    with _directory_at(directory.child(name), create=True, exclusive=True, parent=directory):
        pass


def _handle(fd):
    return fd.handle if isinstance(fd, Directory) else msvcrt.get_osfhandle(fd)


def fstat(fd):
    return _info(_handle(fd), security=True)


def stat(name, *, dir_fd, follow_symlinks=False):
    if follow_symlinks:
        raise ValueError('Following links is forbidden')
    handle, _ = _relative(dir_fd, name, _attributes | _read_control, _share_all)
    try:
        return _info(handle, security=True)
    finally:
        _close(handle)


def open_file(directory, name, flags, *, lock_file=False, private=True):
    writable = bool(flags & (os.O_WRONLY | os.O_RDWR))
    disposition = ((_file_create if flags & os.O_EXCL else _file_open_if)
                   if flags & os.O_CREAT else _file_open)
    access = _read | (_write if writable else 0)
    share = (_share_read | _share_write) if lock_file else _share_read
    with _creation_security() if disposition != _file_open else nullcontext(None) as security:
        handle, created = _relative(
            directory, name, access, share, disposition=disposition,
            security=security)
    try:
        info = _info(handle, security=private)
        if not modes.S_ISREG(info.st_mode) or info.st_nlink != 1 or (private and not info.private):
            raise PermissionError('Not a single-link regular workspace file')
        if created and lock_file:
            _check(_flush(handle))
            fsync(directory)
        return msvcrt.open_osfhandle(handle, os.O_BINARY | (os.O_RDWR if writable else os.O_RDONLY))
    except BaseException:
        _close(handle)
        raise


def pread(fd, count, offset):
    os.lseek(fd, offset, os.SEEK_SET)
    result = bytearray()
    while len(result) < count:
        block = os.read(fd, min(count - len(result), 1024 * 1024))
        if not block:
            break
        result.extend(block)
    return bytes(result)


def fsync(fd):
    if isinstance(fd, Directory):
        if fd.parent is None:
            handle = _open_path(fd.path, _read | _write, _share_read | _share_write)
        else:
            handle, _ = _relative(fd.parent, fd.path.name, _read | _write,
                                   _share_read | _share_write, directory=True)
        try:
            if _identity(handle) != _identity(fd.handle):
                raise PermissionError('Workspace directory identity changed')
            _check(_flush(handle))
        finally:
            _close(handle)
    else:
        _check(_flush(_handle(fd)))


def _identity(handle):
    info = _info(handle)
    return info.st_dev, info.st_ino


@contextmanager
def locked(fd, *, shared=False, blocking=True):
    state = _Overlapped()
    handle = _handle(fd)
    if not _private(handle):
        raise PermissionError('Workspace lock must be private')
    flags = (0 if shared else 2) | (0 if blocking else 1)
    if not _lock(handle, flags, 0, 1, 0, ct.byref(state)):
        error = ct.get_last_error()
        if not blocking and error == 33:
            raise BlockingIOError(errno.EWOULDBLOCK, 'Workspace lock is held')
        raise ct.WinError(error)
    try:
        yield
    finally:
        _check(_unlock(handle, 0, 1, 0, ct.byref(state)))


@contextmanager
def scandir(directory):
    def entries():
        if directory.parent is None:
            handle = _open_path(directory.path, _read, _share_read | _share_write)
        else:
            handle, _ = _relative(directory.parent, directory.path.name, _read,
                                   _share_read | _share_write, directory=True)
        try:
            if _identity(handle) != _identity(directory.handle):
                raise PermissionError('Workspace directory identity changed')
            buffer = ct.create_string_buffer(64 * 1024)
            query = 11
            while _ex_information(handle, query, buffer, len(buffer)):
                query = 10
                offset = 0
                while True:
                    row = _DirectoryRow.from_buffer(buffer, offset)
                    name_offset = offset + _DirectoryRow.name.offset
                    if row.length % 2 or not (0 < row.length <= len(buffer) - name_offset):
                        raise OSError('Invalid NTFS directory entry')
                    name = ct.string_at(ct.addressof(buffer) + name_offset, row.length).decode('utf-16-le')
                    if name not in ('.', '..'):
                        yield SimpleNamespace(name=name)
                    if not row.next:
                        break
                    if not (_DirectoryRow.name.offset + row.length <= row.next
                            <= len(buffer) - offset - ct.sizeof(_DirectoryRow)):
                        raise OSError('Invalid NTFS directory offset')
                    offset += row.next
            if ct.get_last_error() != 18:
                raise ct.WinError(ct.get_last_error())
        finally:
            _close(handle)

    iterator = entries()
    try:
        yield iterator
    finally:
        iterator.close()


@contextmanager
def _for_update(directory, name):
    handle, _ = _relative(directory, name, _read | _write | _delete, _share_read)
    try:
        info = _info(handle, security=True)
        if not modes.S_ISREG(info.st_mode) or info.st_nlink != 1 or not info.private:
            raise PermissionError('Unsafe publication object')
        yield handle
    finally:
        _close(handle)


def rename(source, target, *, src_dir_fd, dst_dir_fd, replace=False):
    encoded = _component(target).encode('utf-16-le')
    buffer = ct.create_string_buffer(max(ct.sizeof(_Rename), _Rename.name.offset + len(encoded)))
    header = _Rename.from_buffer(buffer)
    header.flags, header.directory, header.length = int(replace), dst_dir_fd.handle, len(encoded)
    ct.memmove(ct.addressof(buffer) + _Rename.name.offset, encoded, len(encoded))
    with _for_update(src_dir_fd, source) as handle:
        result = (ct.c_size_t * 2)()
        status = _nt_set(handle, result, buffer, len(buffer), 10)
        if status < 0:
            raise ct.WinError(_nt_error(status))
        _check(_flush(handle))


def unlink(name, *, dir_fd):
    with _for_update(dir_fd, name) as handle:
        delete_pending = ct.c_ubyte(1)
        _check(_set_information(handle, 4, ct.byref(delete_pending), ct.sizeof(delete_pending)))
