"""Check the shared MCP integration cleanup with stand-in processes."""

from pathlib import Path
import subprocess
import sys

import pytest


PROBES = Path(__file__).resolve().parents[3] / "tests" / "integration"

STAND_INS = """
from contextlib import ExitStack
import os
from pathlib import Path
import subprocess
import sys

sys.path.insert(0, sys.argv[1])
import mcp_probe

mode = sys.argv[2]
mcp_probe.MARGIN = 0.6
with ExitStack() as cleanup:
    def sleeper():
        process = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(30)"])
        def stop():
            process.kill()
            process.wait(timeout=3)
        cleanup.callback(stop)
        return process

    daemon = sleeper()
    helper = sleeper() if mode == "helper" else None
    stack = object.__new__(mcp_probe.Stack)
    stack.hold = Path(sys.argv[3]) / "hold-wal-sync"
    stack.servers = []
    def processes(*, helpers=False):
        process = helper if helpers else daemon
        return {process.pid: "stand-in"} if process is not None and process.poll() is None else {}
    stack.processes = processes
    def signal_owned(pid, sig, *, helpers=False):
        if not helpers:
            assert pid == daemon.pid
            daemon.send_signal(sig)
    stack.signal_owned = signal_owned
    if mode == "full":
        fd = os.open("/dev/full", os.O_WRONLY)
    elif mode == "pipe":
        reader, fd = os.pipe()
        os.close(reader)
    if mode in ("full", "pipe"):
        os.dup2(fd, 1)
        os.close(fd)

    failure = None
    try:
        stack.clean()
    except Exception as error:
        failure = error
    assert daemon.poll() is not None, f"stand-in daemon survived cleanup: {failure}"
    if helper is None:
        assert failure is None, failure
    else:
        assert isinstance(failure, TimeoutError), failure
        assert "helpers" in str(failure), failure
"""


@pytest.mark.parametrize("mode", ["full", "pipe", "helper"])
def test_cleanup_stops_daemon_after_output_or_helper_failure(mode, tmp_path):
    result = subprocess.run(
        [sys.executable, "-c", STAND_INS, str(PROBES), mode, str(tmp_path)],
        capture_output=True, text=True, timeout=10,
    )
    assert result.returncode == 0, result.stdout + result.stderr
