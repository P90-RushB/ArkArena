"""Own a Windows Godot process tree even when its Python parent is killed."""
import ctypes as ct
from ctypes import wintypes as wt


class _BasicLimits(ct.Structure):
    _fields_ = [('process_time', ct.c_int64), ('job_time', ct.c_int64),
                ('flags', wt.DWORD), ('min_working_set', ct.c_size_t),
                ('max_working_set', ct.c_size_t), ('active_process_limit', wt.DWORD),
                ('affinity', ct.c_size_t), ('priority_class', wt.DWORD),
                ('scheduling_class', wt.DWORD)]


class _Limits(ct.Structure):
    _fields_ = [('basic', _BasicLimits), ('io_counters', ct.c_uint64 * 6),
                ('memory_limits', ct.c_size_t * 4)]


_kernel = ct.WinDLL('kernel32', use_last_error=True)
_kill_on_close = 0x2000
_extended_limits = 9
_assign_access = 0x100 | 0x1


def _api(name, result, *parameters):
    function = getattr(_kernel, name)
    function.restype, function.argtypes = result, parameters
    return function


_create = _api('CreateJobObjectW', wt.HANDLE, wt.LPVOID, wt.LPCWSTR)
_configure = _api('SetInformationJobObject', wt.BOOL, wt.HANDLE, ct.c_int,
                  wt.LPVOID, wt.DWORD)
_open_process = _api('OpenProcess', wt.HANDLE, wt.DWORD, wt.BOOL, wt.DWORD)
_assign = _api('AssignProcessToJobObject', wt.BOOL, wt.HANDLE, wt.HANDLE)
_close = _api('CloseHandle', wt.BOOL, wt.HANDLE)


def _check(status):
    if not status:
        raise ct.WinError(ct.get_last_error())
    return status


class WorkerJob:
    def __init__(self, pid):
        self.handle = _check(_create(None, None))
        try:
            limits = _Limits()
            limits.basic.flags = _kill_on_close
            _check(_configure(self.handle, _extended_limits, ct.byref(limits), ct.sizeof(limits)))
            process = _check(_open_process(_assign_access, False, pid))
            try:
                _check(_assign(self.handle, process))
            finally:
                _close(process)
        except BaseException:
            self.close()
            raise

    def close(self):
        if self.handle is not None:
            _check(_close(self.handle))
            self.handle = None
