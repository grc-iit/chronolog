"""Decisions and ordering from the slow process tests, driven without a real subprocess.

The slow tests still run the real stdio/HTTP process, real signals, the 256 MiB record, and the
real /proc cleanup. These tests hit the same branches with a fake deployment, a fake clock, or a
gate, so the default run still fails when the decision changes.
"""
from __future__ import annotations

import asyncio
import functools
import importlib.util
import json
import os
import pathlib
import shutil
import shlex
import signal
import subprocess
import threading
import time

import pytest

from chronomcp.backend import CL_ERR_DEADLINE_EXCEEDED, CL_ERR_RPC_CAPACITY
from chronomcp.instance import Instance, LeaseError
from chronomcp.server import ChronologApp
from tests.fake_backend import FakeBackend, FakeCluster, bind_fake, open_state

PLUGIN = pathlib.Path(__file__).resolve().parents[1]
ROOT = PLUGIN.parents[1]
INTEGRATION = ROOT / "tests" / "integration" / "instance_tools_test.sh"
_MCP = importlib.util.find_spec("mcp") is None
pytestmark_mcp = pytest.mark.skipif(_MCP, reason="mcp is not installed")


class _Clock:
    def __init__(self) -> None:
        self.now = 0.0

    def __call__(self) -> float:
        return self.now


def _run(coro):
    return asyncio.run(coro)


def _loads(raw: str) -> dict:
    return json.loads(raw)


class _Deployment:
    """Instance double. ``run`` returns records; ``claim`` is what lets a context open."""

    def __init__(self, cluster, work: pathlib.Path):
        self.cluster = cluster
        self.work_dir = work
        self.identity = "writer-a"
        self.lease_error = None
        self._lease = None
        self._lock = threading.Lock()
        self.calls: list[tuple] = []
        self.fail_down = None

    @property
    def lease(self):
        return self._lease

    def template_portal(self):
        return "ofi+tcp://fake:5555/55"

    def deployment_id(self):
        return "fa" * 16

    def run(self, *arguments, **options):
        self.calls.append(arguments)
        on_start = options.get("on_start")
        if on_start is not None:
            on_start()
        command = arguments[0] if arguments else ""
        if command == "down":
            if self.fail_down is not None:
                return self.fail_down
            return self._record("stopping", changed=True)
        if command == "up":
            changed = not self.cluster.portal_up
            self.cluster.portal_up = True
            return self._record("ready", changed=changed)
        if command == "status":
            state = "ready" if self.cluster.portal_up else "stopped"
            record = self._record(state, changed=False)
            if "--probe" in arguments:
                record["probe"] = {"portal_accepts": self.cluster.portal_up}
            return record
        if command == "restart-keeper":
            return self._record("ready", changed=True)
        return {"ok": False, "verdict": "invalid_argument", "message": f"unknown {command}"}

    def claim(self, portal):
        if self.lease_error and "being stopped" in self.lease_error:
            raise LeaseError(self.lease_error)
        if portal != "ofi+tcp://fake:5555/55":
            self.lease_error = f"other deployment {portal}"
            return False
        self.cluster.portal_up = True
        self._lease = "lease-a.json"
        self.lease_error = None
        return True

    def attach(self):
        if self.lease_error:
            return False
        self._lease = "lease-a.json"
        return True

    def detach(self):
        with self._lock:
            self._lease = None

    def release(self):
        with self._lock:
            self._lease = None

    def _record(self, state, *, changed):
        attached = []
        if self._lease is not None:
            attached = [{"lease": self._lease, "pid": os.getpid(), "identity": self.identity, "self": True}]
        if getattr(self, "foreign", None):
            attached = list(self.foreign) + attached
        return {
            "ok": True, "state": state, "changed": changed, "reason": None,
            "attached": attached, "operation": self.operation if hasattr(self, "operation") else None,
            "daemons": [], "endpoints": {"portal": "ofi+tcp://fake:5555/55", "query": None},
            "keepers": 1, "groups": 1, "wal": True, "live_tail": True,
        }


def _make(tmp_path, *, portal_up=True, idle_close_s=0.0, clock=None):
    cluster = FakeCluster(portal_up=portal_up)
    backend = FakeBackend(cluster)
    app = ChronologApp(
        backend, identity="writer-a", chronicle="chronolog", home=tmp_path,
        idle_close_s=idle_close_s, monotonic=clock, work_dir=str(tmp_path / "work"),
    )
    work = tmp_path / "work"
    work.mkdir(exist_ok=True)
    app._instance = _Deployment(cluster, work)
    return cluster, backend, app


def _instance_module():
    path = ROOT / "tools" / "deploy" / "chronolog_instance.py"
    spec = importlib.util.spec_from_file_location("chronolog_instance_fast", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _bash_functions() -> str:
    text = INTEGRATION.read_text()
    return text[text.index("\nsay() {"):text.index("\nfor tool in ")]


# --- transport decisions -------------------------------------------------------


@pytestmark_mcp
def test_stdio_eof_closes_sessions_and_flushes_before_return(tmp_path, monkeypatch):
    from chronomcp import server as server_mod

    cluster, backend, app = _make(tmp_path)
    bind_fake(app)
    app.state.record_unknown("self", "chronolog/notes", "op-1", "digest", 0)

    async def scenario():
        await app.context_open(name="notes", create=True)
        mcp = server_mod.build_mcp(app)

        async def finished(*_args, **_kwargs):
            return None

        mcp._lowlevel_server.run = finished
        monkeypatch.setattr(server_mod, "_StdinLines", lambda fd=0: None)

        from contextlib import asynccontextmanager

        @asynccontextmanager
        async def fake_stdio(stdin=None):
            yield object(), object()

        monkeypatch.setattr("mcp.server.stdio.stdio_server", fake_stdio)
        await server_mod.serve_stdio(mcp, app)
        again = open_state("writer-a", tmp_path)
        try:
            return (
                again.unresolved("self", "chronolog/notes"),
                backend.state,
                sorted(cluster.holders("chronolog", "notes")),
            )
        finally:
            again.close()

    unresolved, state, holders = _run(asyncio.wait_for(scenario(), 5))
    assert unresolved == ["op-1"]
    assert state == "closed"
    assert holders == []


@pytestmark_mcp
@pytest.mark.parametrize("sig", [signal.SIGTERM, signal.SIGINT])
def test_stdio_signal_cancels_the_server_and_shuts_down(tmp_path, monkeypatch, sig):
    from contextlib import asynccontextmanager

    from chronomcp import server as server_mod

    _cluster, backend, app = _make(tmp_path)

    async def scenario():
        await app.context_open(name="notes", create=True)
        mcp = server_mod.build_mcp(app)
        order = []
        real = app.shutdown

        async def shutdown():
            order.append("shutdown")
            await real()

        app.shutdown = shutdown

        async def wait_forever(*_args, **_kwargs):
            await asyncio.Event().wait()

        mcp._lowlevel_server.run = wait_forever
        monkeypatch.setattr(server_mod, "_StdinLines", lambda fd=0: None)

        @asynccontextmanager
        async def fake_stdio(stdin=None):
            yield object(), object()

        monkeypatch.setattr("mcp.server.stdio.stdio_server", fake_stdio)

        handlers = {}
        loop = asyncio.get_running_loop()

        def register(signum, callback, *args):
            handlers[signum] = functools.partial(callback, *args)

        monkeypatch.setattr(loop, "add_signal_handler", register)
        monkeypatch.setattr(loop, "remove_signal_handler", handlers.pop)
        await server_mod.serve_stdio(mcp, app, ready=lambda: handlers[sig]())
        return order, backend.state

    order, state = _run(asyncio.wait_for(scenario(), 5))
    assert order == ["shutdown"]
    assert state == "closed"


@pytestmark_mcp
def test_http_replays_both_registered_signals_after_admitted_down_launches(tmp_path, monkeypatch):
    import uvicorn

    from chronomcp.server import build_mcp, serve_http

    _cluster, _backend, app = _make(tmp_path)
    order = []
    original = {}

    def deliver(sig):
        handler = signal.getsignal(sig)
        assert handler is not original[sig] and callable(handler)
        handler(sig, None)

    def replay(sig):
        assert signal.getsignal(sig) is original[sig]
        order.append(sig)

    monkeypatch.setattr(signal, "raise_signal", replay)

    async def scenario():
        original.update((sig, signal.getsignal(sig)) for sig in (signal.SIGTERM, signal.SIGINT))
        await app.context_open(name="notes", create=True)
        mcp = build_mcp(app)
        drain_entered, allow_teardown, shutdown_started = asyncio.Event(), asyncio.Event(), asyncio.Event()
        drain = app._remember.drain
        shutdown = app.shutdown
        run = app._instance.run
        down = None

        async def gated_drain(deadline):
            drain_entered.set()
            await allow_teardown.wait()
            return await drain(deadline)

        async def traced_shutdown():
            shutdown_started.set()
            await shutdown()

        def traced_run(*args, **kwargs):
            if args[0] == "down":
                order.append("launch")
            return run(*args, **kwargs)

        async def serve(self, sockets=None):
            nonlocal down
            down = asyncio.create_task(app.instance_control("down"))
            await drain_entered.wait()
            deliver(signal.SIGTERM)
            assert self.should_exit

        app._remember.drain = gated_drain
        app.shutdown = traced_shutdown
        app._instance.run = traced_run
        monkeypatch.setattr(uvicorn.Server, "_serve", serve)

        serving = asyncio.create_task(serve_http(mcp, app, "127.0.0.1", 0))
        try:
            await asyncio.wait_for(shutdown_started.wait(), 2)
            assert not serving.done()
            assert not down.done()
            deliver(signal.SIGINT)
            assert order == []
        finally:
            allow_teardown.set()
            try:
                await serving
            finally:
                if down is not None:
                    assert _loads(await down)["verdict"] == "stopping"

    _run(asyncio.wait_for(scenario(), 5))
    assert order == ["launch", signal.SIGINT, signal.SIGTERM]


@pytestmark_mcp
def test_stdio_exit_reports_unresolved_teardown_before_return(tmp_path, monkeypatch, capsys):
    from chronomcp import server as server_mod

    cluster, _backend, app = _make(tmp_path)
    app.shutdown_budget_s = 0.06
    app.shutdown_retry_pause_s = 0.01

    async def scenario():
        await app.context_open(name="notes", create=True)
        cluster.release_statuses.extend([CL_ERR_RPC_CAPACITY] * 50)
        cluster.disconnect_statuses.extend([CL_ERR_DEADLINE_EXCEEDED] * 50)
        mcp = server_mod.build_mcp(app)

        async def finished(*_args, **_kwargs):
            return None

        mcp._lowlevel_server.run = finished
        monkeypatch.setattr(server_mod, "_StdinLines", lambda fd=0: None)

        from contextlib import asynccontextmanager

        @asynccontextmanager
        async def fake_stdio(stdin=None):
            yield object(), object()

        monkeypatch.setattr("mcp.server.stdio.stdio_server", fake_stdio)
        await server_mod.serve_stdio(mcp, app)

    _run(asyncio.wait_for(scenario(), 5))
    err = capsys.readouterr().err
    assert "unresolved teardown" in err
    assert "chronolog/notes" in err
    assert "CL_ERR_DEADLINE_EXCEEDED" in err
    assert "CL_ERR_RPC_CAPACITY" in err


def test_idle_worker_start_failure_is_retried_on_the_next_wakeup(tmp_path, monkeypatch, capsys):
    clock = _Clock()
    _cluster, backend, app = _make(tmp_path, idle_close_s=1.0, clock=clock)
    scans = {"n": 0}

    def wakeup(_seconds):
        scans["n"] += 1
        if scans["n"] <= 2:
            return False
        return not backend.held()

    async def scenario():
        await app.context_open(name="notes", create=True)
        clock.now = 10.0
        real_start = threading.Thread.start
        failed = []

        def flaky(self):
            if self.name.startswith("chronolog-mcp-close-") and not failed:
                failed.append(self.name)
                raise RuntimeError("can't start idle close worker")
            return real_start(self)

        monkeypatch.setattr(threading.Thread, "start", flaky)
        app._stop.wait = wakeup
        app.start_background()
        await asyncio.to_thread(app.idle_thread.join, 2)
        return failed, app.idle_thread.is_alive(), dict(backend.held())

    failed, alive, held = _run(asyncio.wait_for(scenario(), 5))
    assert failed
    assert alive is False
    assert scans["n"] >= 2
    assert held == {}
    assert "can't start idle close worker" in capsys.readouterr().err


def test_stub_deploy_polls_quickly_and_keeps_a_five_second_deadline():
    text = (PLUGIN / "tests" / "stub_deploy.py").read_text()
    assert text.count("time.monotonic() + 5") >= 2
    assert "time.sleep(0.001)" in text
    assert "range(250)" not in text


# --- instance command decisions ------------------------------------------------


@pytest.mark.parametrize("action", ["up", "down"])
def test_an_unfinished_child_keeps_the_instance_lock(tmp_path, monkeypatch, action):
    mod = _instance_module()
    work = _portal_work(tmp_path, 5555)
    state = "stopped" if action == "up" else "ready"
    children = []

    class Child:
        pid = 4242
        code = None

        def __init__(self, pass_fds):
            self.fds = [os.dup(fd) for fd in pass_fds]

        def poll(self):
            return self.code

        def kill(self):
            self.code = -signal.SIGKILL

        def close(self):
            self.code = 0
            for fd in self.fds:
                os.close(fd)

    def popen(*_args, pass_fds=(), **_kwargs):
        child = Child(pass_fds)
        children.append(child)
        return child

    def survey(path, operation=None):
        current = mod.current_operation(path) if operation is None else operation
        return _deployment_status("starting" if current and action == "up" else state, None)

    monkeypatch.setattr(mod.lifecycle, "process_identity", lambda pid: {"start_ticks": pid})
    monkeypatch.setattr(mod, "REFUSAL_WAIT_S", 0)
    monkeypatch.setattr(mod.subprocess, "Popen", popen)
    monkeypatch.setattr(mod, "survey", survey)
    args = mod.build_parser().parse_args([action])
    args.text = f"chronolog-instance {action}"
    competing = mod.build_parser().parse_args(["down"])
    competing.text = "chronolog-instance down"
    try:
        if action == "up":
            args.ready_timeout = 0
            with pytest.raises(mod.Refused, match="still running") as failed:
                mod.up(args, work)
            assert failed.value.details["deploy_status"] is None
            assert failed.value.details["state"] == "starting"
        else:
            reply = mod.down(args, work)
            assert reply["state"] == "stopping" and reply["changed"] is True
            assert reply["operation"]["stopping"] is True
        assert len(children) == 1 and children[0].poll() is None
        with pytest.raises(mod.Refused) as busy:
            mod.down(competing, work)
        assert busy.value.verdict == "busy"
        assert busy.value.details["operation"]["action"] == action
        assert busy.value.details["operation"]["command"] == args.text
    finally:
        for child in children:
            child.close()
    state = "stopped"
    assert mod.current_operation(work) is None
    assert mod.down(competing, work)["changed"] is False
    assert len(children) == 1


def test_a_stop_refused_before_it_starts_stays_ready(tmp_path, monkeypatch):
    mod = _instance_module()
    work = tmp_path / "work"
    (work / "conf").mkdir(parents=True)
    (work / "conf" / "default-chrono-conf.json").write_text("{}")
    (work / "monitor").mkdir()
    calls = {"n": 0}

    def survey(*_a, **_k):
        calls["n"] += 1
        if calls["n"] == 1:
            return {"state": "ready", "attached": [], "daemons": [{"pid": 7, "gone": False}],
                    "reason": None, "last_stop": None}
        return {"state": "ready", "attached": [], "daemons": [{"pid": 7, "gone": False}],
                "reason": "control.lock is held",
                "last_stop": {"ok": False, "status": -27, "reason": "control.lock is held"},
                "still_running": []}

    child = type("Child", (), {"poll": lambda self: 0, "pid": 9})()
    monkeypatch.setattr(mod.lifecycle, "process_identity", lambda pid: {"start_ticks": pid})
    monkeypatch.setattr(mod, "survey", survey)
    monkeypatch.setattr(mod.subprocess, "Popen", lambda *_a, **_k: child)
    monkeypatch.setattr(mod, "still_running", lambda daemons: [{"pid": item["pid"]} for item in daemons])
    args = type("Args", (), {"text": "chronolog-instance down --force", "force": True})()
    with pytest.raises(mod.Refused) as caught:
        mod.down(args, work)
    assert caught.value.verdict == "refused"
    assert caught.value.details["state"] == "ready"
    assert "control.lock is held" in str(caught.value)


def test_an_unlocked_lease_file_is_dropped_and_a_held_one_counts(tmp_path):
    mod = _instance_module()
    work = tmp_path / "work"
    root = work / "monitor" / "mcp-attach"
    root.mkdir(parents=True)
    stale = root / "stale.json"
    stale.write_text(json.dumps({"pid": 1, "identity": "gone"}))
    held = root / "live.json"
    fd = os.open(held, os.O_RDWR | os.O_CREAT, 0o644)
    try:
        import fcntl
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        os.write(fd, json.dumps({"pid": os.getpid(), "identity": "one", "start_time": 3}).encode())
        listed = mod.attached_servers(work)
    finally:
        os.close(fd)
    assert not stale.exists()
    assert [item["lease"] for item in listed] == ["live.json"]
    assert listed[0]["identity"] == "one"


def test_attach_is_refused_while_the_deployment_is_stopping(tmp_path):
    work = tmp_path / "work"
    (work / "bin").mkdir(parents=True)
    (work / "bin" / "chronolog-instance").write_text("")
    (work / "conf").mkdir()
    (work / "conf" / "default-chrono-client-conf.json").write_text(json.dumps({
        "chrono_client": {"VisorClientPortalService": {"rpc": {
            "protocol_conf": "ofi+tcp", "service_ip": "fake", "service_base_port": 5555,
            "service_provider_id": 55,
        }}},
    }))
    instance = Instance(work, identity="writer-a")
    instance.run = lambda *_a, **_k: {
        "ok": True, "state": "stopping", "daemons": [],
        "endpoints": {"portal": "ofi+tcp://fake:5555/55"},
    }
    with pytest.raises(LeaseError, match="being stopped"):
        instance.claim("ofi+tcp://fake:5555/55")


def test_up_uses_the_sprint_defaults_and_a_second_up_changes_nothing(tmp_path):
    cluster, backend, app = _make(tmp_path, portal_up=False)

    async def scenario():
        deployment = app._instance
        before = _loads(await app.instance_list())
        up = _loads(await app.instance_control("up", name="default", create=True))
        again = _loads(await app.instance_control("up", name="default", create=True))
        listed = _loads(await app.instance_list(probe=True))
        opened = _loads(await app.context_open(name="notes", create=True))
        await app.shutdown()
        return deployment, before, up, again, listed, opened

    deployment, before, up, again, listed, opened = _run(scenario())
    assert before["instances"][0]["state"] == "stopped"
    assert before["instances"][0]["connected"] is False
    assert isinstance(before["instances"][0]["lease_error"], str) and before["instances"][0]["lease_error"]
    assert (up["verdict"], up["changed"], up["instance"]["connected"]) == ("ready", True, True)
    up_call = next(call for call in deployment.calls if call[:1] == ("up",))
    assert "--wal" in up_call and "--live-tail" in up_call and "--expect-portal" in up_call
    assert (again["verdict"], again["changed"]) == ("ready", False)
    assert any("--probe" in call for call in deployment.calls)
    assert listed["instances"][0]["probe"]["portal_accepts"] is True
    assert opened["verdict"] == "open"
    assert backend.state == "closed"
    # Connected record from the second status, taken while the lease was held, has no lease_error.
    assert up["instance"]["connected"] is True and "lease_error" not in up["instance"]


def test_a_foreign_lease_refuses_down_unless_forced_and_down_still_runs_when_disconnect_is_unconfirmed(tmp_path):
    cluster, backend, app = _make(tmp_path)
    app.shutdown_budget_s = 0
    app._instance.foreign = [{"lease": "other.json", "pid": 99, "identity": "writer-b"}]

    async def scenario():
        await app.instance_control("up")
        await app.context_open(name="notes", create=True)
        refused = _loads(await app.instance_control("down"))
        assert backend.state == "connected"
        assert not any(call[0] == "down" for call in app._instance.calls)
        cluster.disconnect_statuses.extend([CL_ERR_DEADLINE_EXCEEDED])
        forced = _loads(await app.instance_control("down", force=True))
        assert app._instance.foreign[0]["identity"] == "writer-b"
        commands = [call for call in app._instance.calls if call[0] == "down"]
        return refused, forced, commands, backend.teardown_settled

    refused, forced, commands, settled = _run(scenario())
    assert refused["verdict"] == "refused"
    assert any(holder.get("identity") == "writer-b" for holder in refused["attached"])
    assert commands == [("down", "--force")]
    assert forced["verdict"] == "stopping"
    assert settled is False


def test_shutdown_waits_for_launch_after_release_flush_disconnect_and_lease_drop(tmp_path):
    _cluster, backend, app = _make(tmp_path)
    events = []
    launch_entered, allow_launch = threading.Event(), threading.Event()
    real_disconnect = backend._native_disconnect
    real_detach = app._instance.detach
    real_fsync = app.state.fsync
    real_release = backend._native_release
    real_run = app._instance.run

    def release(chronicle, story):
        events.append("release")
        return real_release(chronicle, story)

    def fsync():
        events.append("flush")
        return real_fsync()

    def disconnect():
        events.append(("disconnect", app._instance.lease is not None))
        return real_disconnect()

    def detach():
        had_lease = app._instance.lease is not None
        real_detach()
        if had_lease:
            events.append(("lease dropped", backend.state, app._instance.lease))

    def run(*args, **kwargs):
        if args[0] == "down":
            launch_entered.set()
            assert allow_launch.wait(5), "stop launch gate was not released"
            events.append("launch")
        return real_run(*args, **kwargs)

    backend._native_release = release
    app.state.fsync = fsync
    backend._native_disconnect = disconnect
    app._instance.detach = detach
    app._instance.run = run
    async def shutdown():
        await app.shutdown()
        events.append("shutdown returned")

    async def scenario():
        await app.instance_control("up")
        await app.context_open(name="notes", create=True)
        events.clear()
        down = asyncio.create_task(app.instance_control("down"))
        try:
            assert await asyncio.to_thread(launch_entered.wait, 2)
            before_launch = list(events)
            assert before_launch[0] == "release"
            assert set(before_launch[1:-2]) == {"flush"}
            assert before_launch[-2:] == [("disconnect", True), ("lease dropped", "closed", None)]
            stopping = asyncio.create_task(shutdown())
            await asyncio.sleep(0)
            assert not stopping.done()
        finally:
            allow_launch.set()
            reply = _loads(await down)
        await stopping
        assert events == [*before_launch, "launch", "shutdown returned"]
        return reply

    reply = _run(asyncio.wait_for(scenario(), 5))
    assert reply["verdict"] == "stopping"


def test_a_failed_attach_reports_changed_false_and_a_closed_admission_refuses_up(tmp_path):
    _cluster, backend, app = _make(tmp_path, portal_up=False)
    app._instance.lease_error = "the deployment is being stopped"

    def claim(_portal):
        raise LeaseError(app._instance.lease_error)

    app._instance.claim = claim

    async def scenario():
        app._instance.cluster.portal_up = True
        failed = _loads(await app.instance_control("attach"))
        app._stop.set()
        refused = _loads(await app.instance_control("up"))
        return failed, refused, backend.state

    failed, refused, state = _run(scenario())
    assert failed["verdict"] == "unbound" and failed["changed"] is False
    assert "being stopped" in failed["message"]
    assert refused["verdict"] == "unbound" and refused["changed"] is False
    assert "nothing was started" in refused["message"]
    assert state == "unbound"


def test_down_passes_on_start_through_a_wrapped_run(tmp_path):
    import inspect

    _cluster, _backend, app = _make(tmp_path)
    seen = {}
    real = app._instance.run

    def run(*arguments, **kwargs):
        if arguments[:1] == ("down",):
            seen["on_start"] = kwargs.get("on_start")
        return real(*arguments, **kwargs)

    run.__signature__ = inspect.signature(lambda *arguments: None)
    app._instance.run = run

    async def scenario():
        await app.instance_control("up")
        return _loads(await app.instance_control("down"))

    reply = _run(scenario())
    assert reply["verdict"] == "stopping"
    assert callable(seen["on_start"])


def test_the_lease_mutex_does_not_stall_the_event_loop(tmp_path):
    """A slow attach holds the lease mutex on a worker. The loop still runs list and shutdown."""
    _cluster, _backend, app = _make(tmp_path)
    reached = threading.Event()
    checked, expired = threading.Event(), threading.Event()

    async def scenario():
        await app.instance_control("up")
        real = app._instance.detach

        def detach():
            reached.set()
            real()

        app._instance.detach = detach
        app._instance._lock.acquire()

        def unlock():
            if not checked.wait(2):
                expired.set()
            app._instance._lock.release()

        unlocker = threading.Thread(target=unlock)
        unlocker.start()
        stopping = asyncio.create_task(app.shutdown())
        try:
            listed = asyncio.create_task(app.instance_list())
            body = _loads(await asyncio.wait_for(listed, 1))
            assert await asyncio.to_thread(reached.wait, 1)
            # Detach is waiting on the held mutex and the loop can still run.
            assert not expired.is_set()
            assert not stopping.done()
        finally:
            checked.set()
            await asyncio.to_thread(unlocker.join)
            await asyncio.wait_for(stopping, 2)
        return body

    body = _run(asyncio.wait_for(scenario(), 3))
    assert body["verdict"] == "ok"


def test_an_incomplete_stop_is_reported_and_the_next_down_retries(tmp_path, monkeypatch, capsys):
    """A -27 stop is a refusal and kills nothing. The next down launches another stop."""
    mod = _instance_module()
    work = tmp_path / "work"
    (work / "bin").mkdir(parents=True)
    (work / "conf").mkdir(parents=True)
    (work / "conf" / "default-chrono-conf.json").write_text("{}")
    manifest = mod.lifecycle.manifest_path(work)
    manifest.parent.mkdir(parents=True)
    manifest.write_text(json.dumps({"id": "demo", "state": "running"}))
    report = work / "monitor" / "instance-down.json"
    keeper = {"component": "keeper", "index": 1, "pid": 9, "config": "keeper.json"}
    alive = {**keeper, "gone": False, "state": "alive", "ready": True}
    outcome = {"ok": False, "status": -27, "reason": "budget expired", "deployment_id": "demo"}
    spawned = []

    class _Child:
        pid = 4242

        def __init__(self, code):
            self.code = code
            self.killed = False

        def poll(self):
            return self.code

        def kill(self):
            self.killed = True

    def popen(*_args, **_kwargs):
        assert not report.exists()
        if not spawned:
            manifest.write_text(json.dumps({"id": "demo", "state": "stopping"}))
            report.write_text(json.dumps(outcome))
        child = _Child(1 if not spawned else None)
        spawned.append(child)
        return child

    monkeypatch.setattr(mod, "observe", lambda *_args: ([alive], None))
    monkeypatch.setattr(mod.lifecycle, "lifecycle_helpers", lambda _work: [])
    monkeypatch.setattr(mod.lifecycle, "process_identity", lambda pid: {"start_ticks": pid})
    monkeypatch.setattr(mod, "REFUSAL_WAIT_S", 0)
    monkeypatch.setattr(mod.subprocess, "Popen", popen)
    args = type("Args", (), {"text": "chronolog-instance down", "force": True})()
    with pytest.raises(mod.Refused) as caught:
        mod.down(args, work)
    assert "budget expired" in str(caught.value) and "by hand" in str(caught.value)
    assert caught.value.details["still_running"] == [keeper]
    assert spawned[0].killed is False

    assert mod.main(["--work-dir", str(work), "status"]) == 0
    status = json.loads(capsys.readouterr().out)
    assert status["state"] == "unknown"
    assert "budget expired" in status["reason"]
    assert status["still_running"] == [keeper]
    assert status["last_stop"] == outcome

    retried = mod.down(args, work)
    assert retried["state"] == "stopping" and retried["changed"] is True
    assert len(spawned) == 2 and not report.exists()


def test_restart_keeper_clears_a_refused_stop_report(tmp_path, monkeypatch):
    mod = _instance_module()
    work = tmp_path / "work"
    (work / "monitor").mkdir(parents=True)
    report = work / "monitor" / "instance-down.json"
    report.write_text('{"ok": false, "reason": "budget expired"}')

    class _Child:
        pid = 3

        def poll(self):
            return 0

    def survey(*_args, **_kwargs):
        assert not report.exists()
        return {"state": "ready", "reason": None, "daemons": [], "keepers": 1, "groups": 1,
                "wal": True, "live_tail": True}

    monkeypatch.setattr(mod, "survey", survey)
    monkeypatch.setattr(mod, "deploy", lambda *_a, **_k: _Child())
    monkeypatch.setattr(mod, "wait_ready", lambda *_a, **_k: (True, {"state": "ready"}))
    monkeypatch.setattr(mod, "launch_log_times", lambda _work: {})
    args = type("Args", (), {"keeper": 1, "text": "restart-keeper 1", "ready_timeout": 1})()
    reply = mod.restart_keeper(args, work)
    assert reply["changed"] is True and reply["state"] == "ready" and reply["reason"] is None
    assert "still_running" not in reply


def test_status_reports_unconfirmed_wal_events_after_stop(tmp_path, monkeypatch, capsys):
    mod = _instance_module()
    work = tmp_path / "work"
    (work / "bin").mkdir(parents=True)
    (work / "monitor").mkdir(parents=True)
    fd = os.open(work / "monitor" / "instance.lock", os.O_RDWR | os.O_CREAT)

    class _Child:
        def wait(self):
            return 1

    monkeypatch.setattr(mod.subprocess, "Popen", lambda *_a, **_k: _Child())
    monkeypatch.setattr(mod, "lifecycle_replies", lambda _log: [{"aggregate": True, "status": 0}])
    monkeypatch.setattr(mod, "observe", lambda *_args: ([], None))
    mod.finish_stop(type("Args", (), {"lock_fd": fd})(), work)
    assert mod.main(["--work-dir", str(work), "status"]) == 0
    status = json.loads(capsys.readouterr().out)
    assert status["state"] == "stopped" and status["daemons"] == []
    outcome = status["last_stop"]
    assert outcome["ok"] is False and outcome["exit_status"] == 1
    assert "WAL" in outcome["reason"] and "has not confirmed" in outcome["reason"]


def _portal_work(tmp_path, template_port):
    work = tmp_path / "work"
    (work / "conf").mkdir(parents=True)
    rpc = {"protocol_conf": "ofi+tcp", "service_ip": "127.0.0.1",
           "service_base_port": template_port, "service_provider_id": 55}
    (work / "conf" / "default-chrono-conf.json").write_text("{}")
    (work / "conf" / "default-chrono-client-conf.json").write_text(json.dumps(
        {"chrono_client": {"VisorClientPortalService": {"rpc": rpc}}}))
    return work


def _deployment_status(state, portal):
    return {"state": state, "reason": None, "keepers": 1, "groups": 1, "wal": True, "live_tail": True,
            "daemons": [], "endpoints": {"portal": portal, "query": None}, "attached": [], "operation": None}


def test_portal_check_uses_the_locked_state(tmp_path, monkeypatch):
    """While running, up compares the generated portal under instance.lock and does not start on a mismatch.
    A stopped deployment is compared with the template, which is what a start will publish."""
    mod = _instance_module()
    work = _portal_work(tmp_path, 5555)
    deployed = []
    held = []

    class _Child:
        pid = 7

        def poll(self):
            return 0

    def survey(path, probe=False, operation=None):
        del probe, operation
        held.append(mod.current_operation(path) is not None)
        return dict(survey.answer)

    survey.answer = _deployment_status("ready", "ofi+tcp://127.0.0.1:6555/55")
    monkeypatch.setattr(mod, "survey", survey)
    monkeypatch.setattr(mod, "deploy", lambda *_a, **_k: deployed.append(True) or _Child())
    monkeypatch.setattr(mod, "wait_ready", lambda *_a, **_k: (True, _deployment_status("ready", "x")))
    monkeypatch.setattr(mod, "launch_log_times", lambda _work: {})

    def args(expect):
        return type("Args", (), {
            "keepers": 1, "groups": 1, "wal": True, "live_tail": True, "ready_timeout": 1,
            "text": "up", "expect_portal": expect,
        })()

    with pytest.raises(mod.Refused, match="6555") as caught:
        mod.up(args("ofi+tcp://127.0.0.1:5555/55"), work)
    assert "5555" in str(caught.value) and "nothing was started" in str(caught.value)
    assert held == [True] and deployed == []

    held.clear()
    same = mod.up(args("ofi+tcp://127.0.0.1:6555/55"), work)
    assert same["changed"] is False and held == [True] and deployed == []

    held.clear()
    survey.answer = _deployment_status("stopped", "ofi+tcp://127.0.0.1:6555/55")
    started = mod.up(args("ofi+tcp://127.0.0.1:5555/55"), work)
    assert started["changed"] is True and held == [True] and deployed == [True]


def test_own_portal_refuses_without_a_live_visor_and_another_portal_does_not(tmp_path):
    work = _portal_work(tmp_path, 5555)
    (work / "bin").mkdir()
    (work / "bin" / "chronolog-instance").write_text("")
    instance = Instance(work, identity="writer-a")
    box = {}

    def run(*_args, **_kwargs):
        return box["status"]

    instance.run = run
    own = "ofi+tcp://127.0.0.1:5555/55"
    box["status"] = {"ok": True, "state": "stopped", "endpoints": {"portal": own}, "daemons": [],
                     "deployment_id": "dep"}
    with pytest.raises(LeaseError, match="no ChronoVisor"):
        instance.claim(own)
    box["status"] = {**box["status"], "state": "stopping"}
    with pytest.raises(LeaseError, match="being stopped"):
        instance.claim(own)
    box["status"] = {**box["status"], "state": "starting",
                     "daemons": [{"component": "visor", "gone": True}]}
    with pytest.raises(LeaseError, match="no ChronoVisor"):
        instance.claim(own)
    box["status"] = {"ok": True, "state": "unknown", "endpoints": {"portal": own}, "daemons": [],
                     "deployment_id": "dep"}
    with pytest.raises(LeaseError, match="no ChronoVisor"):
        instance.claim(own)
    other = "ofi+tcp://127.0.0.1:6555/55"
    box["status"] = {"ok": True, "state": "ready", "endpoints": {"portal": own}, "daemons": [],
                     "deployment_id": "dep"}
    assert instance.claim(other) is False
    assert "6555" in instance.lease_error and "5555" in instance.lease_error


def test_another_portal_connects_without_a_lease(tmp_path):
    _cluster, backend, app = _make(tmp_path, portal_up=True)
    backend.describe_endpoints = lambda: "ofi+tcp://127.0.0.1:6555/55"

    async def scenario():
        listed = _loads(await app.context_list())
        return listed, backend.state, app._instance.lease

    listed, state, lease = _run(scenario())
    assert listed["verdict"] == "not_found" and state == "connected" and lease is None


def test_the_down_tool_returns_the_lifecycle_refusal(tmp_path):
    _cluster, backend, app = _make(tmp_path)
    app._instance.fail_down = {
        "ok": False, "verdict": "refused", "state": "partial", "message": "budget expired",
        "still_running": [{"component": "keeper", "index": index, "pid": index} for index in range(1, 5)],
        "changed": False, "daemons": [], "attached": [], "reason": "budget expired",
        "endpoints": {"portal": "ofi+tcp://fake:5555/55"},
    }

    async def scenario():
        await app.instance_control("up")
        await app.context_open(name="notes", create=True)
        return _loads(await app.instance_control("down")), backend.state

    reply, state = _run(scenario())
    assert reply["verdict"] == "refused" and "budget expired" in reply["message"]
    assert "disconnected" in reply["message"]
    assert len(reply["instance"]["still_running"]) == 4
    assert state == "closed"


def test_cancelled_detach_closes_admission_and_drops_a_lease_taken_too_late(tmp_path):
    cluster, backend, app = _make(tmp_path)
    entered, gate = asyncio.Event(), asyncio.Event()

    async def scenario():
        opened = _loads(await app.context_open(name="notes", create=True))
        assert opened["verdict"] == "open"
        drain = app._remember.drain

        async def slow(deadline):
            entered.set()
            await gate.wait()
            return await drain(deadline)

        app._remember.drain = slow
        detaching = asyncio.create_task(app.instance_control("detach"))
        await entered.wait()
        detaching.cancel()
        with pytest.raises(asyncio.CancelledError):
            await detaching
        try:
            assert app._stop.is_set() and backend.state == "connected"
            assert app._instance.lease is not None
            calls = list(app._instance.calls)
            attached = _loads(await app.instance_control("attach"))
            assert (attached["verdict"], attached["changed"]) == ("unbound", False)
            assert backend.state == "connected" and cluster.connects == 1
            assert app._instance.calls == calls
            refused = _loads(await app.instance_control("up"))
            return refused, [call[0] for call in app._instance.calls]
        finally:
            gate.set()
            await app.shutdown()

    refused, commands = _run(asyncio.wait_for(scenario(), 3))
    assert (refused["verdict"], refused["changed"]) == ("unbound", False)
    assert "nothing was started" in refused["message"]
    assert "up" not in commands

    _cluster, backend, app = _make(tmp_path, portal_up=True)

    def claim_then_stop(_portal):
        app._instance._lease = "lease-a.json"
        app._stop.set()
        return True

    app._instance.claim = claim_then_stop

    async def late():
        listed = _loads(await app.context_list())
        return listed, backend.state, app._instance.lease

    listed, state, lease = _run(late())
    assert listed["verdict"] == "unbound" and state == "unbound" and lease is None


def test_a_cancelled_down_still_launches_the_stop_after_teardown(tmp_path):
    _cluster, _backend, app = _make(tmp_path)
    entered, gate = asyncio.Event(), asyncio.Event()

    async def scenario():
        await app.instance_control("up")
        await app.context_open(name="notes", create=True)
        drain = app._remember.drain

        async def slow(deadline):
            entered.set()
            await gate.wait()
            return await drain(deadline)

        app._remember.drain = slow
        running = asyncio.create_task(app.instance_control("down"))
        await entered.wait()
        running.cancel()
        with pytest.raises(asyncio.CancelledError):
            await running
        assert app._instance.lease is not None
        assert "down" not in [call[0] for call in app._instance.calls]
        shutdown = asyncio.create_task(app.shutdown())
        try:
            busy = _loads(await app.instance_control("restart_keeper", keeper=1))
            await asyncio.sleep(0)
            assert not shutdown.done()
        finally:
            gate.set()
            await shutdown
        return busy, [call[0] for call in app._instance.calls]

    busy, commands = _run(asyncio.wait_for(scenario(), 5))
    assert busy["verdict"] == "busy"
    assert commands.count("down") == 1


def test_a_queued_release_past_its_deadline_is_not_sent(tmp_path):
    """The worker is already blocked on the metadata lock when the release window closes."""
    _cluster, backend, app = _make(tmp_path)
    sent = []
    real_release = backend._native_release

    def traced(chronicle, story):
        sent.append(story)
        return real_release(chronicle, story)

    class _Gate:
        def __init__(self, inner):
            self.inner = inner
            self.waiting = threading.Event()

        def __enter__(self):
            self.waiting.set()
            self.inner.acquire()
            return self

        def __exit__(self, *_args):
            self.inner.release()

    async def scenario():
        await app.instance_control("up")
        await app.context_open(name="notes", create=True, access="read_only")
        inner = backend._metadata
        gate = _Gate(inner)
        backend._metadata = gate
        backend._native_release = traced
        inner.acquire()
        try:
            # Release deadline is 0.1 s. The worker is queued before that, then the window closes.
            shutdown = asyncio.create_task(app.shutdown(budget_s=0.2))
            assert await asyncio.to_thread(gate.waiting.wait, 2)
            await asyncio.sleep(0.15)
        finally:
            inner.release()
        await shutdown

    _run(asyncio.wait_for(scenario(), 5))
    assert sent == []


# --- shell cleanup decisions ---------------------------------------------------


@pytest.mark.skipif(shutil.which("bash") is None or shutil.which("flock") is None, reason="needs bash and flock")
def test_cleanup_spares_a_decoy_waits_for_a_helper_and_holds_an_unnamed_lock(tmp_path):
    functions = _bash_functions()
    work = tmp_path / "work"
    (work / "monitor").mkdir(parents=True)
    killed = tmp_path / "killed"
    waited = tmp_path / "waited"
    spare = subprocess.run(
        ["bash", "-c", "set -u\n" + functions + f"""
helper_pids() {{ printf '%s\\n' 111 222; }}
is_helper() {{ [ "$2" = 222 ]; }}
start_ticks() {{ echo 1; }}
kill() {{ printf '%s\\n' "$2" >> "{killed}"; }}
stop_verified_holders "{work}"
"""], capture_output=True, text=True, timeout=5)
    assert spare.returncode == 0, spare.stderr
    assert killed.read_text().split() == ["222"]

    # The second helper appears only after the first kill pass.
    later = tmp_path / "later"
    clock = tmp_path / "clock"
    clock.write_text("0")
    reaped = subprocess.run(
        ["bash", "-c", "set -u\n" + functions + f"""
helper_pids() {{
    if [ -f "{later}" ]; then printf '%s\\n' 111 444; else printf '%s\\n' 111 333; fi
}}
is_helper() {{ [ "$2" != 111 ]; }}
start_ticks() {{ echo 9; }}
kill() {{ printf '%s\\n' "$2" >> "{later}"; }}
helpers_gone() {{ [ -f "{later}" ] && grep -q 444 "{later}"; }}
seconds() {{ cat "{clock}"; }}
idle() {{ echo $(($(cat "{clock}") + 5)) > "{clock}"; }}
wait_helpers "{work}" 1
"""], capture_output=True, text=True, timeout=5)
    assert reaped.returncode == 0, reaped.stderr
    assert later.read_text().split() == ["333", "444"]

    waited.write_text("")
    waited.unlink()
    waited_out = subprocess.run(
        ["bash", "-c", "set -u\n" + functions + f"""
n=0
helpers_gone() {{ n=$((n+1)); [ "$n" -ge 3 ]; }}
seconds() {{ if [ "$n" -ge 2 ]; then echo 100; else echo 0; fi; }}
idle() {{ echo waited; }}
wait_helpers "{work}" 1
"""], capture_output=True, text=True, timeout=5)
    assert waited_out.returncode == 0, waited_out.stderr
    assert "waited" in waited_out.stdout

    lock = work / "monitor" / "instance.lock"
    daemon_lock = tmp_path / "daemons.lock"
    holder = subprocess.Popen(
        ["bash", "-c", f'exec 8>"{lock}"; flock -n 8; echo ready; read -r _'],
        stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True)
    assert holder.stdout.readline().strip() == "ready"
    log = tmp_path / "cleanup.log"
    sampled = tmp_path / "sampled"
    clock = tmp_path / "clock"
    clock.write_text("0")
    done = None
    try:
        with open(log, "w") as handle:
            done = subprocess.Popen(
                ["bash", "-c", "set -u\n" + functions + f"""
lock_holders() {{ echo unnamed >&2; return 1; }}
seconds() {{
    value=$(cat "{clock}")
    if [ ! -f "{sampled}" ]; then touch "{sampled}"; fi
    printf '%s\\n' "$value"
}}
idle() {{ :; }}
DAEMONS_LOCK={daemon_lock}
exec 9>"$DAEMONS_LOCK"
flock -n 9
PASS=0 FAIL=0 MCP_PID= KEEP_RUN_DIR=1 CONFIRM_SECS=0 HELPER_SECS=1 HELPER_KILL_SECS=1 HELPER_KILL_PASSES=1
RUN_DIR={tmp_path} FIRST={work} SECOND={tmp_path}/none
cleanup
"""], stdout=handle, stderr=subprocess.STDOUT, text=True)
        deadline = time.monotonic() + 5
        while not sampled.exists():
            if time.monotonic() > deadline:
                raise AssertionError(log.read_text() if log.exists() else "no sample")
            time.sleep(0.01)
        clock.write_text("1000")
        deadline = time.monotonic() + 5
        while "holding DAEMONS_LOCK" not in log.read_text():
            if done.poll() is not None or time.monotonic() > deadline:
                raise AssertionError(log.read_text())
            time.sleep(0.01)
        assert done.poll() is None
        assert subprocess.run(["flock", "-n", str(daemon_lock), "true"], timeout=2).returncode != 0
        holder.stdin.close()
        holder.wait(timeout=5)
        done.wait(timeout=5)
    finally:
        if holder.poll() is None:
            holder.kill()
            holder.wait(timeout=5)
        if done.poll() is None:
            done.kill()
            done.wait(timeout=5)
    assert subprocess.run(["flock", "-n", str(daemon_lock), "true"], timeout=2).returncode == 0


@pytest.mark.skipif(shutil.which("bash") is None, reason="needs bash")
def test_lifecycle_helper_stops_when_cmdline_read_fails_after_an_argument(tmp_path):
    functions = _bash_functions().replace('"/proc/$pid/cmdline"', '"$3"')

    def invoke(cmdline, *, fail_after=None):
        source = tmp_path / "cmdline"
        source.write_bytes(cmdline)
        read_stub = ""
        if fail_after is not None:
            read_stub = f"""
read_count=0
read() {{
    read_count=$((read_count + 1))
    if [ "$read_count" -gt {fail_after} ]; then return 1; fi
    builtin read "$@"
}}
"""
        command = (
            "set -u\n"
            + functions
            + "\n"
            + read_stub
            + f"\nis_lifecycle_helper {shlex.quote(str(tmp_path))} 999 {shlex.quote(str(source))}\n"
        )
        process = subprocess.Popen(
            ["bash", "-c", command],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            start_new_session=True,
        )
        timed_out = False
        try:
            stdout, stderr = process.communicate(timeout=5)
        except subprocess.TimeoutExpired:
            timed_out = True
        finally:
            if process.poll() is None:
                try:
                    os.killpg(process.pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
                process.wait(timeout=2)
        if timed_out:
            stdout, stderr = process.communicate(timeout=2)
        return process.returncode, stdout, stderr, timed_out

    # The first argument is read; the next read fails without changing arg.
    code, _out, err, timed_out = invoke(b"deployment_lifecycle.py\0", fail_after=1)
    assert not timed_out, f"read loop did not stop after failure: {err}"
    assert code == 1

    code, _out, err, timed_out = invoke(b"deployment_lifecycle.py\0--work-dir\0" + str(tmp_path).encode())
    assert not timed_out, err
    assert code == 0  # An unterminated final argument is still read.

    code, _out, err, timed_out = invoke(
        b"deployment_lifecycle.py\0\0--work-dir\0" + str(tmp_path).encode() + b"\0"
    )
    assert not timed_out, err
    assert code == 0  # An empty argument does not stop the scan.
