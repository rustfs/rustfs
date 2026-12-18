"""Send Ctrl+C from a detached helper to one privately hosted E2E node."""

import ctypes
import os
import subprocess
import sys
import time


def signal_node(kernel, pid, reader, writer):
    if not kernel.AttachConsole(pid):
        raise OSError("cannot attach to the E2E node console")
    # Attaching resets the handler table. Ignore the event in this helper only.
    if not kernel.SetConsoleCtrlHandler(None, True):
        raise OSError("cannot ignore Ctrl+C in the E2E helper")
    # A node can briefly have console children during startup. Wait for
    # them to leave before asking the parent to confirm the original handle.
    members = (ctypes.c_ulong * 2)()
    deadline = time.monotonic() + 5
    while kernel.GetConsoleProcessList(members, len(members)) > len(members):
        if time.monotonic() >= deadline:
            raise RuntimeError("refusing Ctrl+C on a shared or unexpected console")
        time.sleep(0.05)
    # The parent checks its original Child handle after attachment to rule out
    # a node that exited before we attached, including PID reuse.
    writer.write(b"?")
    writer.flush()
    if reader.read(1) != b"!":
        raise RuntimeError("node ownership was not confirmed")
    if kernel.GetConsoleProcessList(members, len(members)) != 2 or set(members) != {pid, os.getpid()}:
        raise RuntimeError("refusing Ctrl+C on a shared or unexpected console")
    # CTRL_C_EVENT cannot target a process group. Only this node and its
    # helper may share the console when the event is broadcast.
    if not kernel.GenerateConsoleCtrlEvent(0, 0):
        raise OSError("cannot send Ctrl+C to the E2E node")


def run_cluster_tests(kernel, command):
    # CREATE_NEW_PROCESS_GROUP marks descendants as ignoring Ctrl+C. Reset
    # only this opt-in child and its descendants, never the outer job runner.
    if not kernel.SetConsoleCtrlHandler(None, False):
        raise OSError("cannot enable Ctrl+C for cluster tests")
    env = dict(os.environ, RUSTFS_E2E_PYTHON=sys.executable)
    return subprocess.call(command, env=env)


if __name__ == "__main__":
    kernel = ctypes.WinDLL("kernel32")
    if sys.argv[1:2] == ["--run"] and len(sys.argv) > 2:
        raise SystemExit(run_cluster_tests(kernel, sys.argv[2:]))
    signal_node(kernel, int(sys.argv[1]), sys.stdin.buffer, sys.stdout.buffer)
