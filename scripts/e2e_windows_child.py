"""Control one test-owned node through the Rust parent's original Child handle."""

import _winapi
import ctypes
import os
import sys


PROCESS_DUP_HANDLE = 0x0040
PROCESS_QUERY_LIMITED_INFORMATION = 0x1000
PROCESS_TERMINATE = 0x0001
PROCESS_SUSPEND_RESUME = 0x0800
SYNCHRONIZE = 0x00100000


def control_child(handle, pid, action):
    permission = {"crash": PROCESS_TERMINATE, "suspend": PROCESS_SUSPEND_RESUME, "resume": PROCESS_SUSPEND_RESUME}[action]
    # Never open the target by PID. Its parent retains the Child for this call.
    parent = _winapi.OpenProcess(PROCESS_DUP_HANDLE, False, os.getppid())
    try:
        child = _winapi.DuplicateHandle(
            parent, handle, _winapi.GetCurrentProcess(),
            PROCESS_QUERY_LIMITED_INFORMATION | SYNCHRONIZE | permission, False, 0,
        )
    finally:
        _winapi.CloseHandle(parent)
    try:
        get_pid = ctypes.WinDLL("kernel32").GetProcessId
        get_pid.restype = ctypes.c_ulong
        if get_pid(ctypes.c_void_p(child)) != pid or _winapi.WaitForSingleObject(child, 0) != _winapi.WAIT_TIMEOUT:
            raise RuntimeError("E2E child identity changed or the process already exited")
        if action != "crash":
            ntdll = ctypes.WinDLL("ntdll")
            operation = ntdll.NtSuspendProcess if action == "suspend" else ntdll.NtResumeProcess
            status = operation(ctypes.c_void_p(child))
            if status != 0:
                raise OSError(f"could not {action} E2E child: NTSTATUS {status:#x}")
            return
        # A normal application failure must not pass as an injected crash.
        _winapi.TerminateProcess(child, 0x52534653)
        if _winapi.WaitForSingleObject(child, 5000) != _winapi.WAIT_OBJECT_0:
            raise RuntimeError("E2E child did not exit after TerminateProcess")
    finally:
        _winapi.CloseHandle(child)


if __name__ == "__main__":
    control_child(int(sys.argv[1]), int(sys.argv[2]), sys.argv[3])
