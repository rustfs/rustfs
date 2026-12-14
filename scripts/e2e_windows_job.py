"""Run E2E commands inside a private Windows Job Object."""

from contextlib import ExitStack, contextmanager
import ctypes
from ctypes import wintypes
import os
from pathlib import Path
from queue import Empty, SimpleQueue
import subprocess
import sys
from threading import Thread
import time


JOB_OBJECT_BASIC_ACCOUNTING_INFORMATION = 1
JOB_OBJECT_EXTENDED_LIMIT_INFORMATION = 9
JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE = 0x2000
WAIT_INTERVAL = 0.1
CLEANUP_TIMEOUT = 5


class BasicLimitInformation(ctypes.Structure):
    _fields_ = [
        ("per_process_user_time_limit", ctypes.c_int64),
        ("per_job_user_time_limit", ctypes.c_int64),
        ("limit_flags", wintypes.DWORD),
        ("minimum_working_set_size", ctypes.c_size_t),
        ("maximum_working_set_size", ctypes.c_size_t),
        ("active_process_limit", wintypes.DWORD),
        ("affinity", ctypes.c_size_t),
        ("priority_class", wintypes.DWORD),
        ("scheduling_class", wintypes.DWORD),
    ]


class ExtendedLimitInformation(ctypes.Structure):
    _fields_ = [
        ("basic", BasicLimitInformation),
        ("io_counters", ctypes.c_uint64 * 6),
        ("process_memory_limit", ctypes.c_size_t),
        ("job_memory_limit", ctypes.c_size_t),
        ("peak_process_memory_used", ctypes.c_size_t),
        ("peak_job_memory_used", ctypes.c_size_t),
    ]


class BasicAccountingInformation(ctypes.Structure):
    _fields_ = [
        ("total_user_time", ctypes.c_int64),
        ("total_kernel_time", ctypes.c_int64),
        ("total_period_user_time", ctypes.c_int64),
        ("total_period_kernel_time", ctypes.c_int64),
        ("total_page_fault_count", wintypes.DWORD),
        ("total_processes", wintypes.DWORD),
        ("active_processes", wintypes.DWORD),
        ("total_terminated_processes", wintypes.DWORD),
    ]


kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)


def bind(name, restype, *argtypes):
    function = getattr(kernel32, name)
    function.restype = restype
    function.argtypes = argtypes
    return function


create_job = bind("CreateJobObjectW", wintypes.HANDLE, ctypes.c_void_p, wintypes.LPCWSTR)
set_job = bind("SetInformationJobObject", wintypes.BOOL, wintypes.HANDLE, ctypes.c_int, ctypes.c_void_p, wintypes.DWORD)
query_job = bind(
    "QueryInformationJobObject",
    wintypes.BOOL,
    wintypes.HANDLE,
    ctypes.c_int,
    ctypes.c_void_p,
    wintypes.DWORD,
    ctypes.c_void_p,
)
assign_job = bind("AssignProcessToJobObject", wintypes.BOOL, wintypes.HANDLE, wintypes.HANDLE)
terminate_job = bind("TerminateJobObject", wintypes.BOOL, wintypes.HANDLE, wintypes.UINT)
close_handle = bind("CloseHandle", wintypes.BOOL, wintypes.HANDLE)
current_process = bind("GetCurrentProcess", wintypes.HANDLE)


def checked(function, *args):
    result = function(*args)
    if not result:
        error = ctypes.WinError(ctypes.get_last_error())
        error.strerror = f"{function.__name__}: {error.strerror}"
        raise error
    return result


class WindowsCommand:
    def __init__(self, process, job):
        self.process = process
        self.job = job
        self.drained = False

    def wait(self):
        # An infinite Win32 process wait does not wake Python to handle Ctrl+C.
        while True:
            try:
                return self.process.wait(timeout=WAIT_INTERVAL)
            except subprocess.TimeoutExpired:
                continue

    def lines(self):
        output = SimpleQueue()

        def read():
            try:
                for line in self.process.stdout:
                    output.put(line)
            except Exception as error:
                output.put(error)
            finally:
                output.put(None)

        Thread(target=read, daemon=True).start()
        while True:
            try:
                item = output.get(timeout=WAIT_INTERVAL)
            except Empty:
                # Descendants may still hold the output pipe after the command exits.
                if self.process.poll() is not None:
                    self.drain()
                continue
            if item is None:
                return
            if isinstance(item, Exception):
                raise item
            yield item

    def drain(self):
        if self.drained:
            return
        # Stop the launcher first. It might still be joining the job.
        if self.process.poll() is None:
            self.process.kill()
            self.process.wait(timeout=CLEANUP_TIMEOUT)
        checked(terminate_job, self.job, 1)
        accounting = BasicAccountingInformation()
        deadline = time.monotonic() + CLEANUP_TIMEOUT
        while True:
            checked(
                query_job,
                self.job,
                JOB_OBJECT_BASIC_ACCOUNTING_INFORMATION,
                ctypes.byref(accounting),
                ctypes.sizeof(accounting),
                None,
            )
            if not accounting.active_processes:
                self.drained = True
                return
            if time.monotonic() >= deadline:
                raise subprocess.TimeoutExpired(self.process.args, CLEANUP_TIMEOUT)
            time.sleep(WAIT_INTERVAL)


@contextmanager
def command_process(command, **options):
    # Close the job before Popen closes its stdout pipe or waits for the launcher.
    with ExitStack() as processes:
        job = checked(create_job, None, None)
        try:
            limits = ExtendedLimitInformation()
            limits.basic.limit_flags = JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE
            checked(set_job, job, JOB_OBJECT_EXTENDED_LIMIT_INFORMATION, ctypes.byref(limits), ctypes.sizeof(limits))
            # Give only this launcher a copy. It joins the job and closes its copy
            # before starting the payload, so the payload never runs outside the job.
            os.set_handle_inheritable(job, True)
            startup = subprocess.STARTUPINFO(lpAttributeList={"handle_list": [job]})
            launcher = [sys.executable, Path(__file__).resolve(), str(job), *command]
            # Ask Popen to include the caller's standard handles in its handle list.
            options.setdefault("stdin", sys.stdin if sys.stdin is not None else subprocess.DEVNULL)
            process = processes.enter_context(subprocess.Popen(
                launcher, startupinfo=startup, creationflags=subprocess.CREATE_NEW_PROCESS_GROUP, **options
            ))
            managed = WindowsCommand(process, job)
            try:
                os.set_handle_inheritable(job, False)
                yield managed
            finally:
                managed.drain()
        finally:
            checked(close_handle, job)


def run_inside_job(job, command):
    try:
        checked(assign_job, job, current_process())
    finally:
        checked(close_handle, job)
    return subprocess.call(command, stdin=sys.stdin if sys.stdin is not None else subprocess.DEVNULL)


if __name__ == "__main__":
    raise SystemExit(run_inside_job(int(sys.argv[1]), sys.argv[2:]))
