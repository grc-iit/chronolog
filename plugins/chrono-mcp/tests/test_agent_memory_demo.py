"""Offline checks for the agent memory demo exit paths."""

from __future__ import annotations

import asyncio
import fcntl
import importlib.util
import os
import pathlib
import subprocess
import sys
import time
from types import SimpleNamespace

from anyio import BrokenResourceError
import pytest

if sys.version_info < (3, 11):
    from exceptiongroup import BaseExceptionGroup
else:
    from builtins import BaseExceptionGroup


DEMO = pathlib.Path(__file__).resolve().parents[1] / "demo" / "agent_memory.py"
SPEC = importlib.util.spec_from_file_location("agent_memory_demo", DEMO)
assert SPEC and SPEC.loader
demo = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(demo)


@pytest.mark.parametrize(
    ("missing", "cursor", "error"),
    [(None, None, None), ("context_recall", None, "context_recall"), (None, "next", "nextCursor")],
)
async def test_session_checks_required_tools_by_name(monkeypatch, tmp_path, missing, cursor, error):
    import mcp
    from mcp.client import stdio

    names = [
        "context_open", "context_close", "context_remember", "context_recall",
        "context_latest", "context_follow", "context_checkpoint", "context_reconcile",
        "context_list", "context_status", "context_search", "instance_list", "instance_control",
    ]

    class FakeClient:
        async def initialize(self):
            pass

        async def list_tools(self):
            return SimpleNamespace(
                tools=[SimpleNamespace(name=name) for name in names if name != missing],
                next_cursor=cursor,
            )

    @demo.asynccontextmanager
    async def fake_stdio(_params):
        yield None, None

    @demo.asynccontextmanager
    async def fake_session(_reader, _writer):
        yield FakeClient()

    monkeypatch.setattr(stdio, "stdio_client", fake_stdio)
    monkeypatch.setattr(mcp, "ClientSession", fake_session)

    if error is None:
        async with demo.session(tmp_path, tmp_path / "client.json", tmp_path) as client:
            assert isinstance(client, FakeClient)
    else:
        with pytest.raises(demo.DemoFailure, match=error):
            async with demo.session(tmp_path, tmp_path / "client.json", tmp_path):
                pytest.fail("session accepted an incomplete tool list")


@pytest.fixture
def pidfd_support(monkeypatch):
    # On Linux, leave the real function available to asyncio's child watcher.
    if not hasattr(demo.os, "pidfd_open"):
        def unavailable_pidfd(_pid, _flags=0):
            raise OSError("pidfd is unavailable on this host")

        monkeypatch.setattr(demo.os, "pidfd_open", unavailable_pidfd, raising=False)
    if not hasattr(demo.signal, "pidfd_send_signal"):
        monkeypatch.setattr(demo.signal, "pidfd_send_signal", lambda *_args: None, raising=False)


@pytest.mark.parametrize(
    ("reply", "missing"),
    [
        ({}, "answer_complete"),
        ({"answer_complete": False}, "holding_back"),
    ],
)
def test_complete_recall_names_missing_crash_read_field(monkeypatch, reply, missing):
    async def fake_call(*args, **kwargs):
        return reply

    monkeypatch.setattr(demo, "call", fake_call)

    async def check():
        with pytest.raises(demo.DemoFailure, match=missing):
            await demo.complete_recall(object(), "handle", 1, 0.01, "keeper crash recall")

    asyncio.run(check())


async def test_complete_recall_names_a_timed_out_tool_call():
    class FakeClient:
        async def call_tool(self, tool, args):
            await asyncio.Future()

    with pytest.raises(demo.DemoFailure, match=r"^observer recall: recall timed out$"):
        await demo.complete_recall(FakeClient(), "handle", 1, 0.3, "observer recall")


def test_exception_group_failure_reason():
    error = BaseExceptionGroup(
        "stdio",
        [RuntimeError("SIGINT"), asyncio.CancelledError()],
    )

    assert demo.failure_reason(error) == "SIGINT / CancelledError"


@pytest.mark.parametrize(
    ("reply", "missing"),
    [
        ({}, "answer_complete"),
        ({"answer_complete": False}, "holding_back"),
    ],
)
def test_exercise_crash_read_names_missing_field(monkeypatch, tmp_path, reply, missing):
    class FakeDeployment:
        work_dir = tmp_path
        keeper_config = tmp_path / "conf/chrono-keeper-conf-1.json"

        def __init__(self):
            self.starts = 0
            self.keeper_config.parent.mkdir()
            self.keeper_config.write_text(
                '{"chrono_keeper":{"DataStoreInternals":{"story_chunk_duration_secs":1,'
                '"ingest_late_bound_secs":1}}}'
            )

        def up(self):
            self.starts += 1
            return {"deployment_id": str(self.starts), "endpoints": {}}

        def stop(self, _label):
            pass

        def cli(self, command, *_args, **_kwargs):
            if command == "status":
                return {"daemons": [{"pid": 42, "config": str(self.keeper_config), "ready": True}]}
            return {"state": "ready", "changed": True, "daemons": [
                {"pid": 43, "config": str(self.keeper_config), "ready": True},
            ]}

    @demo.asynccontextmanager
    async def fake_session(*_args, **_kwargs):
        yield object()

    expected_events = [
        ({"story": "decisions", "time": str(index), "client_id": None, "index": None}, decision)
        for index, decision in enumerate(demo.DECISIONS, start=1)
    ]

    async def fake_call(_client, tool, **kwargs):
        if tool == "context_recall" and "since" in kwargs:
            return {"events": expected_events[1:4]}
        if tool == "context_recall":
            return reply
        return reply

    async def fake_recall(*_args, **_kwargs):
        return {"verdict": "ok", "answer_complete": True, "has_more": False,
                "next_cursor": None, "events": expected_events}

    monkeypatch.setattr(demo, "session", fake_session)
    monkeypatch.setattr(demo, "remember", lambda _client: asyncio.sleep(0, result=[
        {"story": "decisions", "time": str(index), "client_id": None, "index": None}
        for index in range(1, 6)
    ]))
    monkeypatch.setattr(demo, "open_context", lambda *_args, **_kwargs: asyncio.sleep(0, result="handle"))
    monkeypatch.setattr(demo, "close_context", lambda *_args: asyncio.sleep(0))
    monkeypatch.setattr(demo, "complete_recall", fake_recall)
    monkeypatch.setattr(demo, "complete_events", lambda page, *_args: page["events"])
    monkeypatch.setattr(demo, "call", fake_call)
    monkeypatch.setattr(demo, "kill_daemon", lambda *_args: True)
    deployment = FakeDeployment()

    with pytest.raises(demo.DemoFailure, match=missing):
        asyncio.run(demo.exercise(deployment, tmp_path / "client.json", tmp_path))


def test_main_reports_exception_group_from_run(monkeypatch, tmp_path, capsys, pidfd_support):
    class FakeDeployment:
        needs_cleanup = False

        def __init__(self, _work_dir):
            pass

    async def fail_run(*_args):
        raise BaseExceptionGroup("stdio task group", [RuntimeError("SIGINT"), asyncio.CancelledError()])

    monkeypatch.setattr(demo, "Deployment", FakeDeployment)
    monkeypatch.setattr(demo, "exercise", fail_run)
    monkeypatch.setattr(demo, "daemon_pids", lambda: [])
    monkeypatch.setattr(sys, "argv", [str(DEMO), "--work-dir", str(tmp_path), "--daemon-lock", ""])

    assert demo.main() == 1
    output = capsys.readouterr()
    assert not output.err
    assert output.out.rstrip().endswith("FAIL SIGINT / CancelledError")


def test_main_reports_the_signal_that_cancelled_the_demo(monkeypatch, tmp_path, capsys, pidfd_support):
    class FakeDeployment:
        needs_cleanup = False

        def __init__(self, _work_dir):
            pass

    handlers = {}

    async def interrupt_run(*_args):
        handlers[demo.signal.SIGTERM](demo.signal.SIGTERM, None)
        await asyncio.Future()

    monkeypatch.setattr(demo.signal, "signal", handlers.__setitem__)
    monkeypatch.setattr(demo, "Deployment", FakeDeployment)
    monkeypatch.setattr(demo, "exercise", interrupt_run)
    monkeypatch.setattr(demo, "daemon_pids", lambda: [])
    monkeypatch.setattr(sys, "argv", [str(DEMO), "--work-dir", str(tmp_path), "--daemon-lock", ""])

    assert demo.main() == 1
    output = capsys.readouterr()
    assert not output.err
    assert output.out.splitlines()[-1] == "FAIL SIGTERM"


@pytest.mark.parametrize(("when", "failure"), [
    ("after", "SIGINT / BrokenResourceError"),
    ("grouped", "SIGINT / BrokenResourceError"),
    ("before", "tool failed before interruption"),
])
def test_main_reports_signal_and_stdio_failure(monkeypatch, tmp_path, capsys, pidfd_support, when, failure):
    handlers = {}

    def interrupt():
        handlers[demo.signal.SIGINT](demo.signal.SIGINT, None)

    class FakeDeployment:
        needs_cleanup = when == "before"

        def __init__(self, _work_dir):
            pass

        def stop(self, _label):
            interrupt()

    async def fail_run(*_args):
        if when == "before":
            raise RuntimeError("tool failed before interruption")
        interrupt()
        try:
            await asyncio.Future()
        except asyncio.CancelledError as cancelled:
            if when == "grouped":
                raise BaseExceptionGroup("stdio", [BrokenResourceError(), cancelled])
            raise BrokenResourceError()

    monkeypatch.setattr(demo.signal, "signal", handlers.__setitem__)
    monkeypatch.setattr(demo.signal, "getsignal", handlers.get)
    monkeypatch.setattr(demo, "Deployment", FakeDeployment)
    monkeypatch.setattr(demo, "exercise", fail_run)
    monkeypatch.setattr(demo, "daemon_pids", lambda: [])
    monkeypatch.setattr(sys, "argv", [str(DEMO), "--work-dir", str(tmp_path), "--daemon-lock", ""])

    assert demo.main() == 1
    output = capsys.readouterr()
    assert not output.err
    assert output.out.splitlines()[-1] == f"FAIL {failure}"


@pytest.mark.parametrize("failing", ["stop", "remove"])
def test_main_names_a_signal_of_the_run_before_a_cleanup_error(monkeypatch, tmp_path, capsys, pidfd_support, failing):
    handlers = {}
    remove = demo.shutil.rmtree

    class FakeDeployment:
        needs_cleanup = True

        def __init__(self, _work_dir):
            pass

        def stop(self, _label):
            if failing == "stop":
                raise RuntimeError("stop failed")

        def force_cleanup(self):
            pass

    async def finish_despite_signal(*_args):
        # The run returns before the cancellation reaches it, so nothing is raised.
        handlers[demo.signal.SIGINT](demo.signal.SIGINT, None)

    def fail_work_dir_removal(path, *args, **kwargs):
        if failing == "remove" and pathlib.Path(path).parent == tmp_path / "scratch":
            raise OSError("remove failed")
        remove(path, *args, **kwargs)

    (tmp_path / "chronolog-install/chronolog").mkdir(parents=True)
    monkeypatch.setattr(demo.Path, "home", staticmethod(lambda: tmp_path))
    monkeypatch.setenv("TMPDIR", str(tmp_path / "scratch"))
    monkeypatch.setattr(demo.shutil, "rmtree", fail_work_dir_removal)
    monkeypatch.setattr(demo.signal, "signal", handlers.__setitem__)
    monkeypatch.setattr(demo.signal, "getsignal", handlers.get)
    monkeypatch.setattr(demo, "Deployment", FakeDeployment)
    monkeypatch.setattr(demo, "exercise", finish_despite_signal)
    monkeypatch.setattr(demo, "daemon_pids", lambda: [])
    monkeypatch.setattr(sys, "argv", [str(DEMO), "--daemon-lock", ""])

    assert demo.main() == 1
    error = "cleanup: stop failed" if failing == "stop" else "work directory cleanup: remove failed"
    assert capsys.readouterr().out.splitlines()[-1] == f"FAIL SIGINT / {error}"


def test_missing_default_install_prints_fail_line(monkeypatch, tmp_path, capsys):
    monkeypatch.setattr(demo.Path, "home", staticmethod(lambda: tmp_path / "missing-home"))
    monkeypatch.setattr(sys, "argv", [str(DEMO), "--daemon-lock", ""])

    assert demo.main() == 1
    output = capsys.readouterr()
    assert not output.err
    expected = f"FAIL default install is missing: {tmp_path}/missing-home/chronolog-install/chronolog"
    assert output.out.rstrip().endswith(expected)


def test_default_install_copy_failure_prints_fail_line(monkeypatch, tmp_path, capsys):
    install = tmp_path / "home/chronolog-install/chronolog"
    install.mkdir(parents=True)
    monkeypatch.setattr(demo.Path, "home", staticmethod(lambda: install.parents[1]))
    monkeypatch.setenv("TMPDIR", str(tmp_path / "scratch"))
    monkeypatch.setattr(demo, "copy_install_files", lambda *_args: (_ for _ in ()).throw(OSError("copy failed")))
    monkeypatch.setattr(sys, "argv", [str(DEMO), "--daemon-lock", ""])

    assert demo.main() == 1
    output = capsys.readouterr()
    assert not output.err
    assert output.out.rstrip().endswith("FAIL copy failed")
    assert not list((tmp_path / "scratch").glob("agent-memory-*"))


def test_default_runs_copy_only_static_install_files_and_use_fresh_dirs(monkeypatch, tmp_path, capsys, pidfd_support):
    install = tmp_path / "home/chronolog-install/chronolog"
    expected = {
        "bin/chrono-visor": "binary",
        "lib/libchrono.so": "library",
        "conf/default-chrono-conf.json": "{}",
        "conf/default-chrono-client-conf.json": "{}",
        "tools/deploy/deploy_local.sh": "script",
    }
    runtime = {
        "conf/chrono-keeper-conf-1.json": "generated",
        "conf/chrono-keeper-conf-1.json.lifecycle.json": "lifecycle",
        "conf/chrono-keeper-conf-1.json.ready.json": "ready",
        "monitor/instance.lock": "lock",
        "monitor/instance-down.json": "stop record",
        "wal/keeper-1/events.wal": "wal",
        "output/demo1/decisions/archive": "archive",
        "logs/keeper.log": "log",
        "chrono-keeper.pid": "pid",
    }
    for relative, content in (expected | runtime).items():
        path = install / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(content)
    source_snapshot = {
        path.relative_to(install): path.read_bytes()
        for path in install.rglob("*")
        if path.is_file()
    }
    monkeypatch.setattr(demo.Path, "home", staticmethod(lambda: install.parents[1]))
    monkeypatch.setenv("TMPDIR", str(tmp_path / "scratch"))
    monkeypatch.setattr(demo, "daemon_pids", lambda: [])
    work_dirs = []

    class FakeDeployment:
        needs_cleanup = False

        def __init__(self, work_dir):
            self.work_dir = work_dir

    async def inspect_work_dir(deployment, _client_conf, _state_home):
        work_dirs.append(deployment.work_dir)
        for relative, content in expected.items():
            assert (deployment.work_dir / relative).read_text() == content
        for relative in runtime:
            assert not (deployment.work_dir / relative).exists()
        assert not (deployment.work_dir / "venv").exists()

    monkeypatch.setattr(demo, "Deployment", FakeDeployment)
    monkeypatch.setattr(demo, "exercise", inspect_work_dir)
    for _ in range(2):
        monkeypatch.setattr(sys, "argv", [str(DEMO), "--daemon-lock", ""])
        assert demo.main() == 0

    assert len(set(work_dirs)) == 2
    assert all(not work_dir.exists() for work_dir in work_dirs)
    assert source_snapshot == {
        path.relative_to(install): path.read_bytes()
        for path in install.rglob("*")
        if path.is_file()
    }
    assert capsys.readouterr().out.count('"default": true') == 2


def test_default_staging_symlinks_install_venv_and_cleanup_keeps_source(monkeypatch, tmp_path, pidfd_support):
    install = tmp_path / "home/chronolog-install/chronolog"
    for relative, content in {
        "bin/chrono-visor": "binary",
        "lib/libchrono.so": "library",
        "conf/default-chrono-conf.json": "{}",
        "conf/default-chrono-client-conf.json": "{}",
        "tools/deploy/deploy_local.sh": "script",
        "venv/.chronolog-mcp-complete": "sample marker",
        "venv/bin/python": "interpreter",
        "venv/lib/python3.14/site-packages/mcp/__init__.py": "mcp",
    }.items():
        path = install / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(content)
    source_venv = install / "venv"
    source_marker = (source_venv / ".chronolog-mcp-complete").read_bytes()
    monkeypatch.setattr(demo.Path, "home", staticmethod(lambda: install.parents[1]))
    monkeypatch.setenv("TMPDIR", str(tmp_path / "scratch"))
    monkeypatch.setattr(demo, "daemon_pids", lambda: [])
    work_dirs = []

    class FakeDeployment:
        needs_cleanup = False

        def __init__(self, work_dir):
            self.work_dir = work_dir

    async def inspect_work_dir(deployment, _client_conf, _state_home):
        work_dirs.append(deployment.work_dir)
        staged = deployment.work_dir / "venv"
        assert staged.is_symlink()
        assert staged.resolve() == source_venv.resolve()
        assert (staged / ".chronolog-mcp-complete").read_bytes() == source_marker
        assert (staged / "bin/python").read_text() == "interpreter"

    monkeypatch.setattr(demo, "Deployment", FakeDeployment)
    monkeypatch.setattr(demo, "exercise", inspect_work_dir)
    monkeypatch.setattr(sys, "argv", [str(DEMO), "--daemon-lock", ""])
    assert demo.main() == 0

    assert work_dirs and not work_dirs[0].exists()
    assert source_venv.is_dir()
    assert not source_venv.is_symlink()
    assert (source_venv / ".chronolog-mcp-complete").read_bytes() == source_marker
    assert (source_venv / "bin/python").read_text() == "interpreter"
    assert (source_venv / "lib/python3.14/site-packages/mcp/__init__.py").read_text() == "mcp"


@pytest.mark.parametrize(
    ("lock_env", "expected"),
    [
        (None, demo.DAEMON_LOCK),
        ("", None),
        ("/tmp/custom-daemon.lock", pathlib.Path("/tmp/custom-daemon.lock")),
    ],
)
def test_daemon_lock_ownership_from_environment(monkeypatch, tmp_path, lock_env, expected, pidfd_support):
    class FakeDeployment:
        needs_cleanup = False

        def __init__(self, _work_dir):
            pass

    acquired = []

    def fake_acquire(path, _interrupted=None):
        acquired.append(path)
        return os.open(os.devnull, os.O_RDONLY)

    monkeypatch.setattr(demo, "Deployment", FakeDeployment)
    monkeypatch.setattr(demo, "exercise", lambda *_args: asyncio.sleep(0))
    monkeypatch.setattr(demo, "daemon_pids", lambda: [])
    monkeypatch.setattr(demo, "acquire_daemon_lock", fake_acquire)
    if lock_env is None:
        monkeypatch.delenv("DAEMONS_LOCK", raising=False)
    else:
        monkeypatch.setenv("DAEMONS_LOCK", lock_env)
    monkeypatch.setattr(sys, "argv", [str(DEMO), "--work-dir", str(tmp_path)])

    assert demo.main() == 0
    assert acquired == ([] if expected is None else [expected])


def test_daemon_lock_poll_stops_on_interrupt(tmp_path):
    script = """
import importlib.util
import pathlib
import sys
spec = importlib.util.spec_from_file_location("agent_memory_demo", sys.argv[1])
demo = importlib.util.module_from_spec(spec)
spec.loader.exec_module(demo)
calls = iter([None, "SIGINT"])
demo.fcntl.flock = lambda *_args: (_ for _ in ()).throw(BlockingIOError())
demo.time.sleep = lambda _seconds: None
try:
    demo.acquire_daemon_lock(pathlib.Path(sys.argv[2]), lambda: next(calls))
except demo.DemoFailure as error:
    assert str(error) == "SIGINT"
else:
    raise AssertionError("lock wait ignored the interrupt")
"""
    result = subprocess.run(
        [sys.executable, "-c", script, str(DEMO), str(tmp_path / "host.lock")],
        capture_output=True, text=True, timeout=10, check=False,
    )
    assert result.returncode == 0, result.stderr


def test_incomplete_cleanup_retains_work_dir_and_logs_lock_release(monkeypatch, tmp_path, capsys, pidfd_support):
    install = tmp_path / "home/chronolog-install/chronolog"
    for relative in (
        "bin/chrono-visor", "lib/libchrono.so", "tools/deploy/deploy_local.sh",
        "conf/default-chrono-conf.json", "conf/default-chrono-client-conf.json",
    ):
        path = install / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text("static")
    monkeypatch.setattr(demo.Path, "home", staticmethod(lambda: install.parents[1]))
    monkeypatch.setenv("TMPDIR", str(tmp_path / "scratch"))
    monkeypatch.setattr(demo, "daemon_pids", lambda: [])
    daemon_lock = tmp_path / "host.lock"
    monkeypatch.setattr(demo, "DAEMON_LOCK", daemon_lock)
    work_dirs = []

    class FakeDeployment:
        needs_cleanup = True

        def __init__(self, work_dir):
            self.work_dir = work_dir
            work_dirs.append(work_dir)

        def stop(self, _label):
            raise demo.DemoFailure("stop helper still running")

        def force_cleanup(self):
            raise demo.DemoFailure("gave up waiting for instance lock")

    monkeypatch.setattr(demo, "Deployment", FakeDeployment)
    monkeypatch.setattr(demo, "exercise", lambda *_args: asyncio.sleep(0))
    monkeypatch.setattr(sys, "argv", [str(DEMO)])

    assert demo.main() == 1
    output = capsys.readouterr().out
    assert work_dirs[0].is_dir()
    assert str(work_dirs[0]) in output
    assert output.index("daemon lock release after incomplete cleanup") < output.index("FAIL ")
    fd = os.open(daemon_lock, os.O_RDWR | os.O_CREAT, 0o644)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    finally:
        os.close(fd)


def test_force_cleanup_lock_wait_is_bounded(tmp_path):
    lock = tmp_path / "monitor" / "instance.lock"
    lock.parent.mkdir()
    fd = os.open(lock, os.O_RDWR | os.O_CREAT, 0o644)
    fcntl.flock(fd, fcntl.LOCK_EX)
    try:
        script = """
import importlib.util
import pathlib
import sys
import types
spec = importlib.util.spec_from_file_location("agent_memory_demo", sys.argv[1])
demo = importlib.util.module_from_spec(spec)
spec.loader.exec_module(demo)
demo.daemon_pids = lambda: []
deployment = types.SimpleNamespace(work_dir=pathlib.Path(sys.argv[2]), stop_budget=0.05)
try:
    demo.Deployment.force_cleanup(deployment)
except demo.DemoFailure as error:
    assert "instance lock" in str(error)
else:
    raise AssertionError("cleanup unexpectedly acquired the held lock")
"""
        started = time.monotonic()
        result = subprocess.run(
            [sys.executable, "-c", script, str(DEMO), str(tmp_path)],
            capture_output=True, text=True, timeout=10, check=False,
        )
        assert result.returncode == 0, result.stderr
        assert time.monotonic() - started < 5
    finally:
        os.close(fd)
