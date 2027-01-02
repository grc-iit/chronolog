"""Runs the tests of a program beside each other. For programs whose tests mostly wait."""

import ctypes
import os
import shutil
import signal
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path

# How many tests run beside each other.
AT_ONCE = 8


def state_of(pid):
    try:
        return Path(f"/proc/{pid}/stat").read_text().rpartition(")")[2].split()[0]
    except OSError:
        return "X"


def full_pipe():
    """The read end and the write end of a pipe into which nothing more fits."""
    reader, writer = os.pipe()
    os.set_blocking(writer, False)
    for size in (4096, 1):
        try:
            while True:
                os.write(writer, b"x" * size)
        except BlockingIOError:
            pass
    os.set_blocking(writer, True)
    return reader, writer


STOP_SIGNALS = {signal.SIGINT, signal.SIGTERM}
PR_SET_CHILD_SUBREAPER = 36


def ignore_stop_signals():
    for number in STOP_SIGNALS:
        signal.signal(number, signal.SIG_IGN)


def interrupted(number, frame):
    ignore_stop_signals()
    raise KeyboardInterrupt(f"signal {number}")


def live_children():
    """As the reaper this program is the parent of every orphan of a test, so no descendant runs if none of these does."""
    pids = Path(f"/proc/{os.getpid()}/task/{os.getpid()}/children").read_text().split()
    return [int(pid) for pid in pids if state_of(pid) not in "ZX"]


def kill_descendants():
    """Ends all of them, stopped ones too. Returns those that are still alive after 10 s."""
    end = time.monotonic() + 10
    empty = 0
    # The list can miss a process while another one ends, so it must be empty twice.
    while empty < 2 and time.monotonic() < end:
        pids = live_children()
        for pid in pids:
            # None of them can be gone: only this program waits for its children.
            os.kill(pid, signal.SIGKILL)
        empty = 0 if pids else empty + 1
        time.sleep(0.02)
    return live_children()


def run_tests(program, names, environment, running, failed):
    while names or running:
        while names and len(running) < AT_ONCE:
            name = names.pop(0)
            log = tempfile.TemporaryFile("w+", errors="replace")
            proc = subprocess.Popen([*program, name], env=environment, stdout=log, stderr=subprocess.STDOUT)
            running[proc] = name, log, time.monotonic()
        time.sleep(0.05)
        for proc in [proc for proc in running if proc.poll() is not None]:
            name, log, started = running.pop(proc)
            if proc.returncode:
                failed.append(name)
            result = "ok" if proc.returncode == 0 else f"FAILED ({proc.returncode})"
            print(f"{name} ... {result} {time.monotonic() - started:.1f} s", flush=True)
            if proc.returncode:
                log.seek(0)
                print(log.read(), flush=True)
            log.close()


def run_side_by_side(test_class, arguments):
    """Runs every test in a program of its own, several at once, because most of a test is waiting.

    arguments are those the program takes before the name of a test.
    Only this program cleans up after an interrupted run: it kills whatever the tests started and removes their files.
    """
    # Orphans of a test stay below this program, also those in a session of their own.
    if ctypes.CDLL(None, use_errno=True).prctl(PR_SET_CHILD_SUBREAPER, 1, 0, 0, 0):
        raise OSError(ctypes.get_errno(), "prctl")
    # A caller can ignore SIGCHLD. Then the exit code of an ended test is lost, and poll() reports 0.
    signal.signal(signal.SIGCHLD, signal.SIG_DFL)
    names = [f"{test_class.__name__}.{name}" for name in unittest.TestLoader().getTestCaseNames(test_class)]
    program = [sys.executable, "-B", sys.argv[0], *arguments]
    count, running, failed, stopped = len(names), {}, [], None
    # Blocked until the directory can be removed again.
    signal.pthread_sigmask(signal.SIG_BLOCK, STOP_SIGNALS)
    for number in STOP_SIGNALS:
        signal.signal(number, interrupted)
    directory = tempfile.mkdtemp(prefix="side-by-side-")
    try:
        try:
            signal.pthread_sigmask(signal.SIG_UNBLOCK, STOP_SIGNALS)
            run_tests(program, names, dict(os.environ, TMPDIR=directory), running, failed)
        finally:
            ignore_stop_signals()
    except BaseException as error:
        stopped = error
    left = kill_descendants()
    shutil.rmtree(directory, ignore_errors=True)
    if stopped:
        unfinished = ", ".join(name for name, _, _ in running.values())
        print(f"Stopped by {stopped!r}. Not finished: {unfinished}", file=sys.stderr, flush=True)
    if left:
        print(f"Processes left: {left}", file=sys.stderr, flush=True)
    print(f"Ran {count} tests, {len(failed)} failed: {', '.join(failed) or 'none'}", flush=True)
    return 1 if failed or stopped or left or not count else 0


def main(test_class, arguments):
    # With the name of a test or an option of unittest, run here and one after another.
    if len(sys.argv) > 1:
        unittest.main()
    else:
        sys.exit(run_side_by_side(test_class, arguments))
