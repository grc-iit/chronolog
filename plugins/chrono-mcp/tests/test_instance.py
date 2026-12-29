"""chronolog-instance and the instance tools on a fake install tree. No ChronoLog daemon runs.

The tree holds the real chronolog_instance.py and deployment_lifecycle.py; deploy_local.sh is stub_deploy.py,
whose daemons are idle processes with real lifecycle records. Every command and wait is bounded.
"""
from __future__ import annotations

import asyncio
import concurrent.futures
import fcntl
import importlib.util
import inspect
import json
import os
import pathlib
import shutil
import signal
import socket
import subprocess
import sys
import textwrap
import threading
import time

import pytest

from chronomcp.instance import Instance, LeaseError
from chronomcp.server import ChronologApp
from tests.fake_backend import FakeBackend, FakeCluster

PLUGIN = pathlib.Path(__file__).resolve().parents[1]
DEPLOY = PLUGIN.parents[1] / "tools" / "deploy"
INTEGRATION = PLUGIN.parents[1] / "tests" / "integration" / "instance_tools_test.sh"
COMPONENTS = ("visor", "grapher", "player", "keeper")
WAIT_S = 15.0


def _swap_source(text: str, replacements: tuple[tuple[str, str, int], ...]) -> str:
    """Replace each original snippet once per expected occurrence. A silent miss is a failure."""
    for old, new, count in replacements:
        found = text.count(old)
        assert found == count, (old, found, count)
        text = text.replace(old, new)
        assert text.count(old) == 0, old
        assert text.count(new) == count, (new, text.count(new), count)
    return text


def _rpc(port, provider):
    return {"rpc": {"protocol_conf": "ofi+tcp", "service_ip": "127.0.0.1", "service_base_port": port,
                    "service_provider_id": provider}}


class Tree:
    """A fake install tree; `run` is the installed command."""

    def __init__(self, root: pathlib.Path):
        self.root = root
        self.monitor = root / "monitor"
        for name in ("bin", "conf", "lib", "tools/deploy"):
            (root / name).mkdir(parents=True)
        for name in ("chronolog_instance.py", "deployment_lifecycle.py"):
            shutil.copy(DEPLOY / name, root / "tools/deploy" / name)
        # The copied command is the real script with a shorter poll. The refusal wait keeps a
        # scheduling margin: a child that is a little slow must still be a refusal, not "stopping".
        # Verdicts do not depend on the installed 0.1 s poll or the 2 s refusal wait.
        instance_py = root / "tools/deploy" / "chronolog_instance.py"
        instance_py.write_text(_swap_source(instance_py.read_text(), (
            ("\nREFUSAL_WAIT_S = 2.0\n", "\nREFUSAL_WAIT_S = 1.0\n", 1),
            ("\nPOLL_S = 0.1\n", "\nPOLL_S = 0.01\n", 1),
        )))
        lifecycle_py = root / "tools/deploy" / "deployment_lifecycle.py"
        lifecycle_py.write_text(_swap_source(lifecycle_py.read_text(), (
            ("min(.05,", "min(.005,", 3),
            ("min(.02,", "min(.002,", 2),
            ("sleep(.05)", "sleep(.005)", 1),
        )))
        (root / "tools/deploy/deploy_local.sh").write_text(
            f'#!/bin/bash\nexec {sys.executable} {PLUGIN / "tests/stub_deploy.py"} "$@"\n')
        (root / "bin/chronolog-instance").symlink_to("../tools/deploy/chronolog_instance.py")
        bash = os.path.realpath("/bin/bash")
        for component in COMPONENTS:
            dest = root / "bin" / f"chrono-{component}"
            try:
                os.link(bash, dest)
            except OSError:
                shutil.copy(bash, dest)
        os.mkfifo(root / "fifo")
        self.template(wal=False, live_tail=False)
        self.client(port=5555)
        self.script()

    def template(self, *, wal, live_tail):
        (self.root / "conf/default-chrono-conf.json").write_text(json.dumps({"chrono_keeper": {
            "RecordingGroup": 1, "WAL": {"enabled": wal},
            "DataStoreInternals": {"live_tail_read": live_tail, "shutdown_confirm_timeout_secs": 25}}}))

    def client(self, *, port):
        (self.root / "conf/default-chrono-client-conf.json").write_text(json.dumps({"chrono_client": {
            "VisorClientPortalService": _rpc(port, 55), "ClientQueryService": _rpc(5557, 57)}}))

    def script(self, **changes):
        (self.root / "stub.json").write_text(json.dumps(
            {"start": "ok", "stop": 0, "restart": "ok", "hold": None, **changes}))

    def command(self, *arguments):
        return [sys.executable, str(self.root / "bin/chronolog-instance"), *arguments]

    def run(self, *arguments, code=0, env=None):
        done = subprocess.run(self.command(*arguments), capture_output=True, text=True, timeout=30,
                              env={**os.environ, **(env or {})})
        assert done.returncode == code, done.stdout + done.stderr
        lines = done.stdout.splitlines()
        assert len(lines) == 1, done.stdout
        reply = json.loads(lines[0])
        assert reply["ok"] is (code == 0)
        return reply

    def calls(self):
        path = self.root / "calls.jsonl"
        return [json.loads(line) for line in path.read_text().splitlines()] if path.exists() else []

    def starts(self):
        return [call for call in self.calls() if "-d" in call["argv"]]

    def records(self):
        path = self.monitor / "lifecycle/deployment.json"
        return json.loads(path.read_text())["records"] if path.exists() else []

    def pid(self, component, index=1):
        name = "chrono-visor-conf.json" if component == "visor" else f"chrono-{component}-conf-{index}.json"
        return next(record["pid"] for record in self.records() if record["config"].endswith("/" + name))

    def kill(self, pid):
        """SIGKILL one daemon and wait until it is reaped."""
        os.kill(pid, signal.SIGKILL)
        _until(lambda: not pathlib.Path(f"/proc/{pid}").exists(), f"pid {pid} to go")

    def wait_state(self, *states):
        return _until(lambda: next((status for status in [self.run("status")] if status["state"] in states), None),
                      f"state {states}")


def _zombie(pid):
    try:
        text = pathlib.Path(f"/proc/{pid}/stat").read_text()
    except OSError:
        return False
    return text.rsplit(")", 1)[1].split()[0] == "Z"


def _until(condition, what):
    deadline = time.monotonic() + WAIT_S
    while True:
        value = condition()
        if value:
            return value
        assert time.monotonic() < deadline, f"timed out waiting for {what}"
        time.sleep(0.001)


def _stop_processes(root):
    """End every process that runs this tree's binaries, recorded or not."""
    holders = pathlib.Path(root) / "monitor" / "holders"
    if holders.exists():
        for line in holders.read_text().split():
            try:
                os.kill(int(line), signal.SIGKILL)
            except (OSError, ValueError):
                pass
    for entry in pathlib.Path("/proc").iterdir():
        if entry.name.isdigit():
            try:
                if os.readlink(entry / "exe").startswith(f"{root}/bin/"):
                    os.kill(int(entry.name), signal.SIGKILL)
            except (OSError, ProcessLookupError):
                pass


@pytest.fixture
def tree(tmp_path):
    made = Tree(tmp_path.resolve() / "chronolog")
    yield made
    (made.root / "go").touch()
    _stop_processes(made.root)


@pytest.fixture
def holders():
    """Starts processes that hold an attach lease, as another MCP server does."""
    started = []

    def start(tree, identity="other"):
        child = subprocess.Popen(
            [sys.executable, "-c", textwrap.dedent("""
                import sys
                from chronomcp.instance import Instance
                instance = Instance(sys.argv[1], sys.argv[2])
                assert instance.attach(), instance.lease_error
                print(instance.lease, flush=True)
                sys.stdin.read()
            """), str(tree.root), identity],
            env={**os.environ, "PYTHONPATH": str(PLUGIN / "src")}, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
            text=True)
        started.append(child)
        child.lease = child.stdout.readline().strip()
        assert child.lease.endswith(".json")
        return child

    yield start
    for child in started:
        child.kill()
        child.communicate(timeout=WAIT_S)


@pytest.mark.parametrize(("assignment", "changed"), [
    ("REFUSAL_WAIT_S = 2.0", "REFUSAL_WAIT_S = 2.01"),
    ("POLL_S = 0.1", "POLL_S = 0.15"),
])
def test_tree_scaling_rejects_a_partial_assignment(tmp_path, monkeypatch, assignment, changed):
    scripts = tmp_path / "source"
    scripts.mkdir()
    source = (DEPLOY / "chronolog_instance.py").read_text()
    (scripts / "chronolog_instance.py").write_text(source.replace(assignment, changed))
    shutil.copy(DEPLOY / "deployment_lifecycle.py", scripts)
    monkeypatch.setattr(sys.modules[__name__], "DEPLOY", scripts)

    with pytest.raises(AssertionError, match=assignment.split()[0]):
        Tree(tmp_path / "install")


# chronolog-instance status


def test_status_of_a_tree_that_never_ran(tree):
    status = tree.run("status")
    assert status["state"] == "stopped"
    assert status["reason"] is None
    assert status["daemons"] == [] and status["attached"] == []
    assert status["wal"] is None and status["live_tail"] is None
    assert status["endpoints"] == {"portal": None, "query": None}
    assert status["operation"] is None
    assert not tree.monitor.exists()


def test_status_ready_names_daemons_endpoints_and_switches(tree):
    tree.run("up", "-k", "2", "--wal")
    status = tree.run("status")
    assert status["state"] == "ready"
    assert [(d["component"], d["index"], d["state"], d["ready"]) for d in status["daemons"]] == [
        ("visor", 1, "alive", True), ("grapher", 1, "alive", True), ("player", 1, "alive", True),
        ("keeper", 1, "alive", True), ("keeper", 2, "alive", True)]
    assert status["daemons"][4]["pid"] == tree.pid("keeper", 2)
    assert (status["keepers"], status["groups"], status["wal"], status["live_tail"]) == (2, 1, True, False)
    assert status["endpoints"] == {"portal": "ofi+tcp://127.0.0.1:5555/55", "query": "ofi+tcp://127.0.0.1:5557/57"}


def test_status_starting_while_up_runs(tree):
    tree.script(hold=str(tree.root / "go"))
    running = subprocess.Popen(tree.command("up"), stdout=subprocess.PIPE, text=True)
    try:
        _until(tree.calls, "the deploy script")
        status = tree.run("status")
        assert status["state"] == "starting"
        assert status["operation"]["command"] == "chronolog-instance up"
        assert status["operation"]["pid"] == running.pid
        (tree.root / "go").touch()
        assert json.loads(running.communicate(timeout=WAIT_S)[0])["changed"] is True
    finally:
        running.kill()
        running.wait()
    assert tree.run("status")["state"] == "ready"


def test_status_starting_until_every_daemon_reports_running(tree):
    tree.run("up")
    published = pathlib.Path(tree.records()[-1]["status_file"])
    text = published.read_text()
    published.unlink()
    status = tree.run("status")
    assert status["state"] == "starting"
    assert "keeper 1" in status["reason"]
    # A file left by another process is not this keeper's readiness.
    published.write_text(json.dumps({**json.loads(text), "start_ticks": "1"}))
    assert tree.run("status")["state"] == "starting"
    published.write_text(text)
    assert tree.run("status")["state"] == "ready"


def test_the_keepers_stop_proof_is_not_readiness(tree):
    tree.run("up")
    record = tree.records()[-1]
    pathlib.Path(record["status_file"]).unlink()
    pathlib.Path(record["config"] + ".ready.json").write_text(json.dumps({**record, "state": "Ready", "status": 0}))
    assert tree.run("status")["state"] == "starting"


def test_status_partial_names_the_dead_daemon(tree):
    tree.run("up", "-k", "2")
    tree.kill(tree.pid("keeper", 2))
    status = tree.run("status")
    assert status["state"] == "partial"
    assert status["reason"] == "not running: keeper 2"
    dead = [daemon for daemon in status["daemons"] if daemon["gone"]]
    assert [(daemon["component"], daemon["index"], daemon["ready"]) for daemon in dead] == [("keeper", 2, False)]


def test_status_partial_after_a_start_that_did_not_finish(tree):
    tree.script(start="half")
    tree.run("up", code=1)
    status = tree.run("status")
    assert status["state"] == "partial"
    assert "last start did not finish" in status["reason"]
    assert [daemon["component"] for daemon in status["daemons"]] == ["visor", "grapher"]


def test_status_unknown_for_a_process_without_a_record(tree):
    tree.run("up")
    stray = subprocess.Popen([str(tree.root / "bin/chrono-keeper"), "-c", f"read -t 60 _ <> {tree.root / 'fifo'}"])
    try:
        _until(lambda: os.readlink(f"/proc/{stray.pid}/exe").endswith("chrono-keeper"), "the stray process")
        status = tree.run("status")
    finally:
        stray.kill()
        stray.wait()
    assert status["state"] == "unknown"
    assert "unrecorded" in status["reason"]
    assert len(status["daemons"]) == 4
    assert tree.run("status")["state"] == "ready"


def test_status_unknown_for_a_daemon_that_left_running(tree):
    tree.run("up")
    published = pathlib.Path(tree.records()[0]["status_file"])
    published.write_text(json.dumps({**json.loads(published.read_text()), "state": "Draining"}))
    status = tree.run("status")
    assert status["state"] == "unknown"
    assert "visor (Draining)" in status["reason"]


def test_status_stopped_when_every_daemon_was_killed(tree):
    tree.run("up")
    for record in tree.records():
        tree.kill(record["pid"])
    status = tree.run("status")
    assert status["state"] == "stopped"
    assert "without an orderly stop" in status["reason"]
    assert tree.run("up")["changed"] is True


def test_status_probe_tries_the_portal(tree):
    with socket.socket() as portal:
        portal.bind(("127.0.0.1", 0))
        portal.listen()
        tree.client(port=portal.getsockname()[1])
        tree.run("up")
        assert "probe" not in tree.run("status")
        assert tree.run("status", "--probe")["probe"] == {"portal_accepts": True}
    assert tree.run("status", "--probe")["probe"]["portal_accepts"] is False


# chronolog-instance up


def test_up_passes_the_options_and_a_second_up_changes_nothing(tree):
    first = tree.run("up", "-k", "2", "-r", "2", "--wal", "--live-tail")
    assert first["changed"] is True
    assert (first["state"], first["keepers"], first["groups"]) == ("ready", 2, 2)
    assert first["wal"] is True and first["live_tail"] is True
    assert tree.calls()[0]["argv"] == ["-d", "-k", "2", "-r", "2", "--wal", "--live-tail", "-w", str(tree.root)]
    records = tree.records()
    second = tree.run("up", "-k", "2", "-r", "2", "--wal", "--live-tail")
    assert second["changed"] is False and second["state"] == "ready"
    assert len(tree.calls()) == 1
    assert tree.records() == records


def test_up_refuses_a_running_deployment_that_differs(tree):
    tree.run("up", "--wal")
    reply = tree.run("up", "-k", "3", "--live-tail", "--wal", code=1)
    assert reply["verdict"] == "refused"
    assert reply["difference"] == {"keepers": {"running": 1, "requested": 3},
                                   "live_tail": {"running": False, "requested": True}}
    assert "chronolog-instance down" in reply["message"]
    assert len(tree.calls()) == 1
    # without --wal the template decides, and it has the WAL off
    assert tree.run("up", code=1)["difference"] == {"wal": {"running": True, "requested": False}}


def test_up_without_switches_matches_a_template_that_has_them_on(tree):
    tree.template(wal=True, live_tail=True)
    assert tree.run("up")["wal"] is True
    assert tree.run("up")["changed"] is False


def test_up_takes_the_switches_deploy_local_reads_from_the_environment(tree):
    assert tree.run("up", env={"WAL_ENABLED": "1"})["wal"] is True
    assert tree.calls()[0]["argv"][5] == "--wal"
    assert tree.calls()[0]["env"]["WAL_ENABLED"] is None


def test_up_refuses_a_partial_deployment(tree):
    tree.run("up")
    tree.kill(tree.pid("keeper"))
    reply = tree.run("up", code=1)
    assert reply["verdict"] == "refused"
    assert "restart-keeper 1" in reply["message"]
    assert len(tree.calls()) == 1


def test_up_returns_the_launch_logs_when_a_daemon_exits(tree):
    tree.monitor.mkdir()
    (tree.monitor / "chrono-keeper-9.launch.log").write_text("from an earlier deployment\n")
    tree.script(start="exit")
    reply = tree.run("up", code=1)
    assert reply["verdict"] == "failed"
    assert reply["deploy_status"] == 27
    assert "exited during startup" in reply["message"]
    assert list(reply["launch_logs"]) == ["chrono-visor.launch.log"]
    log = reply["launch_logs"]["chrono-visor.launch.log"]
    assert len(log) == 40 and log[-1] == "Could not initialize hg_class"
    assert reply["state"] == "stopped"


def test_up_gives_up_when_a_daemon_does_not_get_ready(tree):
    tree.script(start="never_ready")
    started = time.monotonic()
    reply = tree.run("up", "--ready-timeout", "0.3", code=1)
    assert 0.3 <= time.monotonic() - started < 10
    assert reply["verdict"] == "failed"
    assert reply["deploy_status"] == 0
    assert reply["state"] == "starting" and "keeper 1" in reply["message"]
    assert set(reply["launch_logs"]) == {"chrono-visor.launch.log", "chrono-grapher-1.launch.log",
                                         "chrono-player-1.launch.log", "chrono-keeper-1.launch.log"}


def test_up_fails_at_once_when_a_daemon_died_after_the_deploy_script(tree):
    tree.script(start="dies")
    started = time.monotonic()
    reply = tree.run("up", code=1)
    assert time.monotonic() - started < 20
    assert reply["state"] == "partial" and "keeper 1" in reply["message"]


@pytest.mark.slow
def test_a_deploy_script_past_the_deadline_keeps_the_lock(tree):
    tree.script(hold=str(tree.root / "go"))
    reply = tree.run("up", "--ready-timeout", "0.2", code=1)
    assert reply["deploy_status"] is None and reply["state"] == "starting"
    assert tree.run("status")["state"] == "starting"
    busy = tree.run("up", code=1)
    assert busy["verdict"] == "busy"
    assert busy["operation"]["command"] == "chronolog-instance up --ready-timeout 0.2"
    (tree.root / "go").touch()
    tree.wait_state("ready")


# chronolog-instance down


@pytest.mark.slow
def test_down_returns_at_once_and_holds_the_lock_until_the_stop_is_done(tree):
    tree.run("up")
    tree.script(hold=str(tree.root / "go"))
    reply = tree.run("down")
    assert (reply["changed"], reply["state"], reply["stop_budget_s"]) == (True, "stopping", 205)
    status = tree.run("status")
    assert status["state"] == "stopping"
    assert status["operation"]["command"] == "chronolog-instance down"
    for command in (["up"], ["down"], ["restart-keeper", "1"]):
        busy = tree.run(*command, code=1)
        assert busy["verdict"] == "busy"
        assert "chronolog-instance down" in busy["message"]
    (tree.root / "go").touch()
    status = tree.wait_state("stopped")
    assert status["reason"] is None
    assert status["last_stop"]["ok"] is True
    assert status["operation"] is None
    again = tree.run("down")
    assert (again["changed"], again["state"]) == (False, "stopped")
    assert len([call for call in tree.calls() if "-s" in call["argv"]]) == 1


@pytest.mark.slow
def test_status_reports_an_incomplete_stop_and_down_retries_it(tree):
    tree.run("up")
    tree.script(stop=27)
    tree.run("down", code=1)
    status = tree.wait_state("unknown")
    assert status["last_stop"]["status"] == -27 and status["last_stop"]["exit_status"] == 27
    assert "budget expired" in status["reason"]
    assert all(daemon["state"] == "alive" for daemon in status["daemons"])
    tree.script()
    assert tree.run("down")["state"] == "stopping"
    assert tree.wait_state("stopped")["last_stop"]["ok"] is True


@pytest.mark.parametrize("force", [[], ["--force"]])
def test_a_stop_the_lifecycle_refuses_names_the_daemons_left_and_kills_none(tree, force):
    tree.script(start="dies", stop=27)
    tree.run("up", code=1)
    left = [record for record in tree.records() if "chrono-keeper-" not in record["config"]]
    reply = tree.run("down", *force, code=1)
    assert (reply["verdict"], reply["state"]) == ("refused", "partial")
    assert "budget expired" in reply["message"] and "by hand" in reply["message"]
    expected = [(record["component"], record["pid"], record["config"]) for record in left]
    assert [(item["component"], item["pid"], item["config"]) for item in reply["still_running"]] == expected
    assert len(expected) == 3
    status = tree.run("status")
    assert status["still_running"] == reply["still_running"]
    assert all(daemon["state"] == "alive" for daemon in status["daemons"] if not daemon["gone"])


@pytest.mark.slow
def test_the_down_tool_returns_the_lifecycles_refusal(tree):
    _cluster, backend, app = _app(tree)

    async def scenario():
        await _control(app, "up")
        tree.script(stop=27)
        return await _control(app, "down")

    reply = _bounded(scenario())
    assert reply["verdict"] == "refused" and "budget expired" in reply["message"]
    assert len(reply["instance"]["still_running"]) == 4
    assert backend.state == "closed"


@pytest.mark.slow
def test_down_refused_before_the_stop_began_says_so(tree):
    """The lifecycle refuses a stop while another command holds control.lock; the manifest stays running."""
    tree.run("up")
    tree.script(stop="busy")
    reply = tree.run("down", "--force", code=1)
    assert (reply["verdict"], reply["state"]) == ("refused", "ready")
    assert "control.lock is held" in reply["message"]
    assert [item["pid"] for item in reply["still_running"]] == [item["pid"] for item in reply["daemons"]]
    status = tree.run("status")
    assert status["state"] == "ready" and "control.lock is held" in status["reason"]
    assert status["still_running"] == reply["still_running"] and len(status["still_running"]) == 4
    tree.script()
    tree.run("down")
    assert "still_running" not in tree.wait_state("stopped")


def test_down_reports_a_refusal_when_every_daemon_has_gone(tree):
    """The stop worker recorded -27, and the daemons disappeared before down looked again."""
    tree.run("up")
    tree.script(stop="vanish")
    reply = tree.run("down", "--force", code=1)
    assert reply["verdict"] == "refused" and reply["still_running"] == []
    assert "budget expired" in reply["message"]
    assert tree.run("status")["state"] == "stopped"


@pytest.mark.slow
def test_a_restarted_keeper_ends_the_report_of_a_refused_stop(tree):
    tree.run("up")
    tree.kill(tree.pid("keeper"))
    tree.script(stop="busy")
    tree.run("down", code=1)
    reply = tree.run("restart-keeper", "1")
    assert reply["state"] == "ready" and reply["reason"] is None and "still_running" not in reply


@pytest.mark.slow
def test_status_reports_unconfirmed_wal_events_after_a_stop(tree):
    tree.run("up", "--wal")
    tree.script(stop=1)
    tree.run("down")
    status = tree.wait_state("stopped")
    assert status["last_stop"]["ok"] is False and status["last_stop"]["exit_status"] == 1
    assert "WAL" in status["last_stop"]["reason"]
    tree.script()
    assert "last_stop" not in tree.run("up", "--wal")


@pytest.mark.slow
def test_down_is_refused_by_an_attached_server_unless_forced(tree, holders):
    tree.run("up")
    holder = holders(tree, "writer-b")
    reply = tree.run("down", code=1)
    assert reply["verdict"] == "refused"
    assert str(holder.pid) in reply["message"] and "writer-b" in reply["message"]
    assert tree.run("status")["state"] == "ready"
    assert tree.run("down", "--force")["state"] == "stopping"
    tree.wait_state("stopped")


# attach leases


@pytest.mark.slow
def test_a_lease_lists_its_server_and_a_dead_holder_does_not_count(tree, holders):
    tree.run("up")
    one, two = holders(tree, "one"), holders(tree, "two")
    listed = {item["lease"]: item for item in tree.run("status")["attached"]}
    assert set(listed) == {one.lease, two.lease}
    assert listed[one.lease]["pid"] == one.pid and listed[one.lease]["identity"] == "one"
    ticks = pathlib.Path(f"/proc/{one.pid}/stat").read_text().rsplit(")", 1)[1].split()[19]
    assert listed[one.lease]["start_time"] == ticks
    for child in (one, two):
        child.kill()
        child.wait(timeout=WAIT_S)
    left = tree.monitor / "mcp-attach"
    assert len(list(left.iterdir())) == 2
    assert tree.run("status")["attached"] == []
    assert list(left.iterdir()) == []
    assert tree.run("down")["state"] == "stopping"
    tree.wait_state("stopped")


def test_status_leaves_a_lease_that_is_being_taken(tree):
    root = tree.monitor / "mcp-attach"
    root.mkdir(parents=True)
    fresh, old = root / "a.tmp", root / "b.tmp"
    fresh.touch()
    old.touch()
    os.utime(old, (time.time() - 120, time.time() - 120))
    assert tree.run("status")["attached"] == []
    assert fresh.exists() and not old.exists()


@pytest.mark.slow
def test_attach_is_refused_while_a_stop_runs(tree):
    tree.run("up")
    tree.script(hold=str(tree.root / "go"))
    tree.run("down")
    instance = Instance(tree.root, "late")
    assert instance.attach() is False
    assert "being stopped" in instance.lease_error
    assert list((tree.monitor / "mcp-attach").iterdir()) == []
    (tree.root / "go").touch()
    tree.wait_state("stopped")


def test_attach_waits_out_a_down_that_is_still_checking(tree):
    """`down` holds the lock before it knows whether it may stop; a refused one lets go again."""
    tree.monitor.mkdir()
    with open(tree.monitor / "instance.lock", "w+") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        lock.write(json.dumps({"action": "down", "command": "chronolog-instance down"}))
        lock.flush()
        instance = Instance(tree.root, "early")
        with concurrent.futures.ThreadPoolExecutor(1) as pool:
            taken = pool.submit(instance.attach)
            time.sleep(0.2)
            assert not taken.done()
            fcntl.flock(lock, fcntl.LOCK_UN)
            assert taken.result(timeout=WAIT_S) is True
    instance.detach()
    assert instance.attach() is False


def test_no_lease_without_a_work_directory(tmp_path):
    assert Instance(None).attach() is False
    assert Instance(tmp_path / "missing").attach() is False
    assert not (tmp_path / "missing").exists()


# chronolog-instance restart-keeper, arguments


def test_restart_keeper_brings_a_killed_keeper_back(tree):
    tree.run("up", "-k", "2")
    dead = tree.pid("keeper", 2)
    tree.kill(dead)
    reply = tree.run("restart-keeper", "2")
    assert (reply["changed"], reply["state"]) == (True, "ready")
    assert tree.pid("keeper", 2) != dead
    assert tree.calls()[-1]["argv"] == ["--restart-keeper", "2", "-w", str(tree.root)]


def test_restart_keeper_returns_the_launch_log_on_failure(tree):
    tree.run("up")
    tree.kill(tree.pid("keeper"))
    tree.script(restart="exit")
    reply = tree.run("restart-keeper", "1", code=1)
    assert (reply["verdict"], reply["deploy_status"], reply["state"]) == ("failed", 3, "partial")
    assert reply["launch_logs"] == {"chrono-keeper-1.launch.log": ["cannot recover the WAL"]}


def test_wrong_arguments_answer_json(tree):
    for arguments in (["up", "-k", "0"], ["restart-keeper"], ["nonsense"], []):
        assert tree.run(*arguments, code=2)["verdict"] == "invalid_argument"
    assert tree.run("up", "-k", "1", "-r", "2", code=1)["verdict"] == "refused"
    assert tree.run("--work-dir", str(tree.root / "conf"), "status", code=1)["verdict"] == "error"
    assert tree.calls() == []


# the tools


def _app(tree, *, portal_up=True, **options):
    cluster = FakeCluster(portal_up=portal_up)
    backend = FakeBackend(cluster)
    backend.describe_endpoints = lambda: "ofi+tcp://localhost:5555/55"  # the portal of Tree's client config
    options = {"identity": "writer-a", "idle_close_s": 0.0, **options}
    return cluster, backend, ChronologApp(backend, home=tree.root.parent / "home", work_dir=str(tree.root), **options)


async def _control(app, action, **arguments):
    return json.loads(await app.instance_control(action, **arguments))


def _bounded(coroutine):
    return asyncio.run(asyncio.wait_for(coroutine, 60))


@pytest.mark.slow
def test_the_sprints_up_call_starts_connects_and_attaches(tree):
    _cluster, backend, app = _app(tree)

    async def scenario():
        before = json.loads(await app.instance_list())
        up = await _control(app, "up", name="default", create=True)
        again = await _control(app, "up", name="default", create=True)
        listed = json.loads(await app.instance_list(probe=True))
        opened = json.loads(await app.context_open(name="notes", create=True))
        await app.shutdown()
        return before, up, again, listed, opened

    before, up, again, listed, opened = _bounded(scenario())
    assert before["verdict"] == "ok" and before["bound_instance_id"] == str(tree.root)
    assert before["instances"][0]["state"] == "stopped"
    assert before["instances"][0]["bound"] is True and before["instances"][0]["connected"] is False
    assert (up["verdict"], up["changed"], up["instance"]["connected"]) == ("ready", True, True)
    assert tree.calls()[0]["argv"][:7] == ["-d", "-k", "1", "-r", "1", "--wal", "--live-tail"]
    assert [(item["pid"], item["identity"], item["self"]) for item in up["instance"]["attached"]] == [
        (os.getpid(), "writer-a", True)]
    assert (again["verdict"], again["changed"]) == ("ready", False)
    assert len(tree.calls()) == 1
    assert len(listed["instances"]) == 1 and len(listed["instances"][0]["attached"]) == 1
    assert "probe" in listed["instances"][0]
    assert opened["verdict"] == "open"
    assert backend.state == "closed"
    assert tree.run("status")["attached"] == []


def test_a_context_tool_takes_the_lease_when_it_connects(tree):
    tree.run("up")
    for call in ("context_list", "context_status", "context_open"):
        _cluster, _backend, app = _app(tree)

        async def scenario():
            await getattr(app, call)(**({"name": "notes", "create": True} if call == "context_open" else {}))
            attached = (await asyncio.to_thread(tree.run, "status"))["attached"]
            await app.shutdown()
            return attached

        assert [item["identity"] for item in _bounded(scenario())] == ["writer-a"], call


def test_no_lease_while_the_backend_does_not_connect(tree):
    _cluster, _backend, app = _app(tree, portal_up=False)
    assert json.loads(_bounded(app.context_list()))["verdict"] == "unbound"
    assert tree.run("status")["attached"] == []


def test_a_cancelled_attach_leaves_no_connection_without_a_lease(tree):
    tree.run("up")
    _cluster, backend, app = _app(tree)
    entered, gate = threading.Event(), threading.Event()
    real = backend._native_connect

    def slow():
        entered.set()
        assert gate.wait(WAIT_S)
        return real()

    backend._native_connect = slow

    async def scenario():
        running = asyncio.create_task(app.instance_control("attach"))
        assert await asyncio.to_thread(entered.wait, WAIT_S)
        during = (await asyncio.to_thread(tree.run, "status"))["attached"]
        running.cancel()
        with pytest.raises(asyncio.CancelledError):
            await running
        gate.set()
        await asyncio.to_thread(_until, lambda: backend.state == "connected", "Connect to end")
        after = (await asyncio.to_thread(tree.run, "status"))["attached"]
        again = await _control(app, "attach")
        await app.shutdown()
        return during, after, again

    during, after, again = _bounded(scenario())
    assert [item["pid"] for item in during] == [os.getpid()]
    assert after == during
    assert (again["verdict"], again["changed"], again["instance"]["connected"]) == ("ready", False, True)
    assert tree.run("status")["attached"] == []


def test_a_refused_lease_prevents_the_connection(tree, monkeypatch):
    tree.run("up")
    _cluster, backend, app = _app(tree)

    def refuse():
        raise LeaseError("the deployment is being stopped")

    # A `down` that starts after attach saw the deployment ready.
    monkeypatch.setattr(app._instance, "_refuse_during_down", refuse)
    reply = _bounded(_control(app, "attach"))
    assert reply["verdict"] == "unbound" and "being stopped" in reply["message"]
    assert reply["instance"]["connected"] is False
    assert backend.state == "unbound"


def test_a_context_tool_does_not_connect_while_a_stop_runs(tree):
    tree.run("up")
    tree.script(hold=str(tree.root / "go"))
    tree.run("down")
    _cluster, backend, app = _app(tree)
    reply = json.loads(_bounded(app.context_list()))
    assert reply["verdict"] == "unbound" and "being stopped" in reply["message"]
    assert backend.state == "unbound"


def test_remember_and_reconcile_connect_with_a_lease(tree):
    tree.run("up")
    for call, arguments in (("context_remember", ("none", "op", "text")), ("context_reconcile", ("none",))):
        _cluster, backend, app = _app(tree)

        async def scenario():
            await getattr(app, call)(*arguments)
            attached = (await asyncio.to_thread(tree.run, "status"))["attached"]
            state = backend.state
            await app.shutdown()
            return state, attached

        state, attached = _bounded(scenario())
        assert state == "connected" and len(attached) == 1, call


@pytest.mark.parametrize("call", ["context_recall", "context_latest"])
def test_recall_and_latest_use_leased_connect_and_respect_admission(tree, call):
    """context_recall and context_latest go through _connect(), count as context tools, and refuse after _stop."""
    tree.run("up")
    _cluster, backend, app = _app(tree)

    async def scenario():
        opened = json.loads(await app.context_open(name="notes", create=True))
        handle = opened["session_handle"]
        # 1. Verify _connect() is called before the backend read.
        order = []
        real_connect = app._connect
        read_attr = "tail" if call == "context_recall" else "playback"
        real_read = getattr(backend, read_attr)
        entered, gate = asyncio.Event(), asyncio.Event()

        async def traced_connect(*args, **kwargs):
            order.append("connect")
            return await real_connect(*args, **kwargs)

        async def slow_read(*args, **kwargs):
            order.append("read")
            entered.set()
            await gate.wait()
            return await real_read(*args, **kwargs)

        app._connect = traced_connect
        setattr(backend, read_attr, slow_read)
        running = asyncio.create_task(getattr(app, call)(handle))
        await entered.wait()
        # 2. While running, down and detach see an active context tool and return busy.
        busy_down = await _control(app, "down")
        busy_detach = await _control(app, "detach")
        gate.set()
        await running
        setattr(backend, read_attr, real_read)
        app._connect = real_connect

        # 3. Once detach closes admission (paused in drain before backend.close), reads return unbound.
        drain_entered, drain_gate = asyncio.Event(), asyncio.Event()
        real_drain = app._remember.drain
        reached = []

        async def slow_drain(deadline):
            drain_entered.set()
            await drain_gate.wait()
            return await real_drain(deadline)

        async def guard_read(*args, **kwargs):
            reached.append(read_attr)
            return await real_read(*args, **kwargs)

        app._remember.drain = slow_drain
        setattr(backend, read_attr, guard_read)
        detaching = asyncio.create_task(app.instance_control("detach"))
        await drain_entered.wait()
        refused = json.loads(await getattr(app, call)(handle))
        drain_gate.set()
        detached = json.loads(await detaching)
        return order, busy_down, busy_detach, refused, reached, detached

    order, busy_down, busy_detach, refused, reached, detached = _bounded(scenario())
    assert order == ["connect", "read"]
    assert busy_down["verdict"] == "busy" and busy_detach["verdict"] == "busy"
    assert refused["verdict"] == "unbound" and reached == []
    assert detached["verdict"] == "detached"


def test_attach_refuses_a_client_configuration_of_another_deployment(tree):
    tree.run("up")
    _cluster, backend, app = _app(tree)
    backend.describe_endpoints = lambda: "ofi+tcp://127.0.0.1:6555/55"

    async def scenario():
        attach = await _control(app, "attach")
        state = backend.state
        up = await _control(app, "up", wal=False, live_tail=False)
        listed = json.loads(await app.context_list())  # connects where its configuration says
        record = json.loads(await app.instance_list())["instances"][0]
        again = [await _control(app, "attach"), await _control(app, "up", wal=False, live_tail=False)]
        await app.shutdown()
        return attach, state, up, listed, record, again

    attach, state, up, listed, record, again = _bounded(scenario())
    assert attach["verdict"] == "refused" and state == "unbound"
    assert ":6555/55" in attach["message"] and ":5555/55" in attach["message"]
    assert (up["verdict"], up["changed"]) == ("refused", False)
    assert listed["verdict"] == "not_found"
    assert record["connected"] is False and record["attached"] == [] and ":6555/55" in record["lease_error"]
    assert [reply["verdict"] for reply in again] == ["refused", "refused"]


def test_a_deployment_that_stops_before_the_lease_is_not_connected(tree):
    """The status check matched, then that deployment stopped and its portal was free for another."""
    tree.run("up")
    _cluster, backend, app = _app(tree)
    entered, gate = threading.Event(), threading.Event()
    real = app._instance.attach

    def pause():
        entered.set()
        assert gate.wait(WAIT_S)
        return real()

    app._instance.attach = pause

    async def scenario():
        running = asyncio.create_task(app.instance_control("attach"))
        try:
            assert await asyncio.to_thread(entered.wait, WAIT_S)
            await asyncio.to_thread(tree.run, "down")
            await asyncio.to_thread(tree.wait_state, "stopped")
            await asyncio.to_thread(
                _until, lambda: tree.run("status")["operation"] is None, "the stop to release instance.lock")
        finally:
            gate.set()
        reply = json.loads(await running)
        attached = (await asyncio.to_thread(tree.run, "status"))["attached"]
        state = backend.state
        await app.shutdown()
        return reply, attached, state

    reply, attached, state = _bounded(scenario())
    assert reply["verdict"] == "unbound" and "changed after its lease was taken" in reply["message"]
    assert reply["instance"]["connected"] is False and state == "unbound"
    assert attached == []


def test_up_refuses_another_deployment_before_it_starts(tree):
    _cluster, backend, app = _app(tree)
    backend.describe_endpoints = lambda: "ofi+tcp://127.0.0.1:6555/55"
    reply = _bounded(_control(app, "up", wal=False, live_tail=False))
    assert (reply["verdict"], reply["changed"]) == ("refused", False)
    assert ":6555/55" in reply["message"] and ":5555/55" in reply["message"]
    assert "nothing was started" in reply["message"]
    assert tree.starts() == []
    assert tree.run("status")["state"] == "stopped"
    assert backend.state == "unbound"


def test_up_uses_the_portal_a_start_will_publish(tree):
    """A stopped tree keeps the old generated client config. The next start writes the template."""
    tree.run("up")
    tree.run("down")
    tree.wait_state("stopped")
    tree.client(port=6555)
    before = len(tree.starts())
    _cluster, backend, app = _app(tree)
    reply = _bounded(_control(app, "up", wal=False, live_tail=False))
    assert (reply["verdict"], reply["changed"]) == ("refused", False)
    assert ":6555/55" in reply["message"] and ":5555/55" in reply["message"]
    assert "nothing was started" in reply["message"]
    assert len(tree.starts()) == before
    assert tree.run("status")["state"] == "stopped"
    backend.describe_endpoints = lambda: "ofi+tcp://127.0.0.1:6555/55"
    started = _bounded(_control(app, "up", wal=False, live_tail=False))
    assert (started["verdict"], started["changed"]) == ("ready", True)
    assert len(tree.starts()) == before + 1
    _bounded(app.shutdown())


def test_a_context_tool_does_not_connect_while_its_visor_is_starting(tree):
    """The visor process is up and the Running record is not published yet."""
    tree.run("up")
    visor = next(record for record in tree.records() if record["component"] == "visor")
    pathlib.Path(visor["status_file"]).unlink()
    _cluster, backend, app = _app(tree)

    async def scenario():
        listed = json.loads(await app.context_list())
        status = await asyncio.to_thread(tree.run, "status")
        state = backend.state
        await app.shutdown()
        return listed, status, state

    listed, status, state = _bounded(scenario())
    assert listed["verdict"] == "unbound" and "not a live running process" in listed["message"]
    assert state == "unbound" and status["attached"] == []
    assert any(daemon["component"] == "visor" and not daemon["gone"] for daemon in status["daemons"])


def test_a_zombie_visor_is_not_connected(tree):
    """The visor matches, the lease is taken, then that process is a zombie with its Running record left."""
    tree.script(linger=True)
    tree.run("up")
    visor = tree.pid("visor")
    _cluster, backend, app = _app(tree)
    entered, gate = threading.Event(), threading.Event()
    real, seen = app._instance.run, {"n": 0}

    def run(*arguments, **kwargs):
        if arguments == ("status",):
            seen["n"] += 1
            if seen["n"] == 3:
                entered.set()
                assert gate.wait(WAIT_S)
        return real(*arguments, **kwargs)

    app._instance.run = run

    async def scenario():
        running = asyncio.create_task(app.instance_control("attach"))
        try:
            assert await asyncio.to_thread(entered.wait, WAIT_S)
            os.kill(visor, signal.SIGKILL)
            await asyncio.to_thread(_until, lambda: _zombie(visor), "the visor to become a zombie")
        finally:
            gate.set()
        reply = json.loads(await running)
        attached = (await asyncio.to_thread(tree.run, "status"))["attached"]
        state = backend.state
        await app.shutdown()
        return reply, attached, state

    reply, attached, state = _bounded(scenario())
    assert reply["verdict"] == "unbound" and "changed after its lease was taken" in reply["message"]
    assert state == "unbound" and attached == []


def test_a_config_left_by_a_stopped_deployment_is_not_a_match(tree):
    """A stopped deployment whose generated config matches this server's portal is still this tree's
    portal, not another deployment: context tools answer unbound instead of connecting without a lease."""
    tree.run("up")
    tree.run("down")
    tree.wait_state("stopped")
    _cluster, backend, app = _app(tree)

    async def scenario():
        listed = json.loads(await app.context_list())
        record = json.loads(await app.instance_list())["instances"][0]
        state = backend.state
        up = await _control(app, "up", wal=False, live_tail=False)
        await app.shutdown()
        return listed, state, record, up

    listed, state, record, up = _bounded(scenario())
    assert listed["verdict"] == "unbound" and state == "unbound"
    assert record["connected"] is False and record["attached"] == []
    assert (up["verdict"], up["changed"], up["instance"]["connected"]) == ("ready", True, True)


@pytest.mark.slow
def test_context_tools_refuse_without_lease_on_own_portal_when_not_live_running(tree, monkeypatch):
    """Context tools connect without a lease only for another known deployment or NFS, never on this
    work directory's own portal when no live Running visor is confirmed."""
    # 1. Fresh tree with no generated config: template matches server portal -> unbound, and up still works.
    _cluster, backend, app = _app(tree)

    async def fresh():
        listed = json.loads(await app.context_list())
        state = backend.state
        up = await _control(app, "up", wal=False, live_tail=False)
        await app.shutdown()
        return listed, state, up

    listed, state, up = _bounded(fresh())
    assert listed["verdict"] == "unbound" and state == "unbound"
    assert (up["verdict"], up["changed"], up["instance"]["connected"]) == ("ready", True, True)

    # 2. Early starting window: up holds instance.lock before any generated config or visor record exists.
    tree.run("down")
    tree.wait_state("stopped")
    (tree.root / "conf/chrono-client-conf.json").unlink(missing_ok=True)
    tree.script(hold=str(tree.root / "go"))
    starting = subprocess.Popen(tree.command("up"), stdout=subprocess.PIPE, text=True)
    try:
        _until(tree.calls, "the deploy script")
        _cluster, backend, app = _app(tree)
        listed = json.loads(_bounded(app.context_list()))
        assert listed["verdict"] == "unbound" and backend.state == "unbound"
        (tree.root / "go").touch()
        assert json.loads(starting.communicate(timeout=WAIT_S)[0])["ok"] is True
    finally:
        (tree.root / "go").touch()
        if starting.poll() is None:
            starting.kill()
        starting.wait(timeout=WAIT_S)

    # 3. Stopping after visor exited (and without generated config): unbound with "being stopped".
    tree.script(hold=str(tree.root / "go-stop"))
    tree.run("down")
    tree.kill(tree.pid("visor"))
    (tree.root / "conf/chrono-client-conf.json").unlink(missing_ok=True)
    _cluster, backend, app = _app(tree)
    listed = json.loads(_bounded(app.context_list()))
    assert listed["verdict"] == "unbound" and "being stopped" in listed["message"]
    assert backend.state == "unbound"
    (tree.root / "go-stop").touch()
    tree.wait_state("stopped")

    # 4. Unknown state (unrecorded stray visor running from this work directory, no manifest daemons).
    (tree.root / "conf/chrono-client-conf.json").unlink(missing_ok=True)
    stray = subprocess.Popen([str(tree.root / "bin/chrono-visor"), "-c", f"read -t 60 _ <> {tree.root / 'fifo'}"])
    try:
        _until(lambda: os.readlink(f"/proc/{stray.pid}/exe").endswith("chrono-visor"), "the stray visor")
        assert tree.run("status")["state"] == "unknown"
        _cluster, backend, app = _app(tree)
        listed = json.loads(_bounded(app.context_list()))
        assert listed["verdict"] == "unbound" and backend.state == "unbound"
    finally:
        stray.kill()
        stray.wait(timeout=WAIT_S)

    # 5. Contrast: another known deployment (6555 != template 5555) or NFS still connects without a lease.
    _cluster, backend, app = _app(tree)
    backend.describe_endpoints = lambda: "ofi+tcp://127.0.0.1:6555/55"
    listed = json.loads(_bounded(app.context_list()))
    assert listed["verdict"] == "not_found" and backend.state == "connected"
    _bounded(app.shutdown())

    import chronomcp.instance as instance_mod
    monkeypatch.setattr(instance_mod, "_on_nfs", lambda _path: True)
    _cluster, backend, app = _app(tree)
    listed = json.loads(_bounded(app.context_list()))
    assert listed["verdict"] == "not_found" and backend.state == "connected"
    _bounded(app.shutdown())


@pytest.mark.slow
def test_up_uses_generated_portal_while_deployment_is_running(tree):
    """While running, up compares the server's portal with the generated client config, not an edited template."""
    tree.run("up")
    tree.client(port=6555)
    _cluster, backend, app = _app(tree)

    async def scenario():
        up = await _control(app, "up", wal=False, live_tail=False)
        await app.shutdown()
        return up

    up = _bounded(scenario())
    assert (up["verdict"], up["instance"]["connected"]) == ("ready", True)

    _cluster2, backend2, app2 = _app(tree)
    backend2.describe_endpoints = lambda: "ofi+tcp://127.0.0.1:6555/55"
    refused = _bounded(_control(app2, "up", wal=False, live_tail=False))
    assert (refused["verdict"], refused["changed"]) == ("refused", False)
    assert ":6555/55" in refused["message"] and ":5555/55" in refused["message"]


def test_zombie_daemon_is_never_reported_ready_by_status_or_up(tree):
    """An original_zombie still counts as alive to lifecycle.status, but never ready to status/list/up."""
    tree.script(linger=True)
    tree.run("up")
    keeper = tree.pid("keeper")
    os.kill(keeper, signal.SIGKILL)
    _until(lambda: _zombie(keeper), "keeper to become a zombie")
    status = tree.run("status")
    assert status["state"] == "unknown" and "zombie" in (status["reason"] or "")
    assert any(d["component"] == "keeper" and d["ready"] is False for d in status["daemons"])
    up_reply = tree.run("up", code=1)
    assert up_reply["verdict"] == "refused" and up_reply["state"] == "unknown"
    _cluster, _backend, app = _app(tree)
    listed = json.loads(_bounded(app.instance_list()))
    assert listed["instances"][0]["state"] == "unknown"
    assert any(d["component"] == "keeper" and d["ready"] is False for d in listed["instances"][0]["daemons"])


def test_visor_identity_rejects_stale_status_file_from_earlier_process(tree):
    """A stale <config>.lifecycle.json with the same pid and deployment_id but wrong start_ticks is rejected."""
    tree.run("up")
    visor = next(record for record in tree.records() if record["component"] == "visor")
    published = pathlib.Path(visor["status_file"])
    data = json.loads(published.read_text())
    data["start_ticks"] = "1"
    published.write_text(json.dumps(data))
    _cluster, backend, app = _app(tree)
    assert app._instance._visor_identity(tree.run("status")) is None
    listed = json.loads(_bounded(app.context_list()))
    assert listed["verdict"] == "unbound" and backend.state == "unbound"
    assert tree.run("status")["attached"] == []


@pytest.mark.slow
def test_up_and_attach_refuse_after_cancelled_detach_closes_admission(tree):
    """Once _stop is set (e.g. a cancelled detach paused in teardown), up, attach, and _connect_leased refuse."""
    # Subcase A: unbound server on stopped tree -> cancelled detach -> up must refuse without starting.
    _cluster, backend, app = _app(tree)

    async def scenario_up():
        entered, gate = asyncio.Event(), asyncio.Event()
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
        assert app._stop.is_set() and backend.state == "unbound"
        up = await _control(app, "up", wal=False, live_tail=False)
        gate.set()
        await app.shutdown()
        return up

    up = _bounded(scenario_up())
    assert (up["verdict"], up["changed"]) == ("unbound", False)
    assert tree.starts() == []

    # Subcase B: connected server on ready tree -> cancelled detach -> attach must refuse (not ready/connected).
    tree.run("up")
    _cluster2, backend2, app2 = _app(tree)

    async def scenario_attach():
        await _control(app2, "attach")
        entered, gate = asyncio.Event(), asyncio.Event()
        drain = app2._remember.drain

        async def slow(deadline):
            entered.set()
            await gate.wait()
            return await drain(deadline)

        app2._remember.drain = slow
        detaching = asyncio.create_task(app2.instance_control("detach"))
        await entered.wait()
        detaching.cancel()
        with pytest.raises(asyncio.CancelledError):
            await detaching
        assert app2._stop.is_set() and backend2.state == "connected"
        attached = await _control(app2, "attach")
        gate.set()
        await app2.shutdown()
        return attached

    attached = _bounded(scenario_attach())
    assert (attached["verdict"], attached["changed"]) == ("unbound", False)

    # Subcase C: _connect_leased rechecks _stop after claim() and drops any lease taken without connecting.
    _cluster3, backend3, app3 = _app(tree)
    real_claim = app3._instance.claim

    def claim_then_stop(portal):
        leased = real_claim(portal)
        assert leased is True
        app3._stop.set()
        return leased

    app3._instance.claim = claim_then_stop
    listed = json.loads(_bounded(app3.context_list()))
    assert listed["verdict"] == "unbound" and backend3.state == "unbound"
    assert tree.run("status")["attached"] == []


@pytest.mark.slow
def test_failed_attach_reports_changed_false(tree, monkeypatch):
    """When attach or a no-op up fails to connect, changed must be False."""
    tree.run("up")
    _cluster, backend, app = _app(tree, portal_up=False)
    reply_attach = _bounded(_control(app, "attach"))
    assert (reply_attach["verdict"], reply_attach["changed"]) == ("unbound", False)
    assert backend.state == "unbound"

    reply_up = _bounded(_control(app, "up", wal=False, live_tail=False))
    assert (reply_up["verdict"], reply_up["changed"]) == ("unbound", False)
    assert backend.state == "unbound"


@pytest.mark.slow
def test_down_disconnects_and_drops_lease_before_running_down(tree):
    """down closes sessions, flushes state, disconnects, drops the lease, and only then runs down."""
    tree.run("up")
    _cluster, backend, app = _app(tree)
    events = []
    real_release = backend._native_release
    real_fsync = app.state.fsync
    real_disconnect = backend._native_disconnect
    real_detach = app._instance.detach
    real_run = app._instance.run

    def traced_release(chronicle, story):
        events.append(("release", app._instance.lease is not None))
        return real_release(chronicle, story)

    def traced_fsync():
        events.append(("state_flush", backend.state, app._instance.lease is not None))
        return real_fsync()

    def traced_disconnect():
        events.append(("disconnect_start", app._instance.lease is not None))
        time.sleep(0.05)
        res = real_disconnect()
        events.append(("disconnect_end", app._instance.lease is not None))
        return res

    def traced_detach():
        had = app._instance.lease is not None
        real_detach()
        if had:
            events.append(("lease_dropped", backend.state))

    def traced_run(*arguments, **kwargs):
        if arguments[:1] == ("down",):
            events.append(("down_cmd", backend.state, app._instance.lease))
        return real_run(*arguments, **kwargs)

    backend._native_release = traced_release
    app.state.fsync = traced_fsync
    backend._native_disconnect = traced_disconnect
    app._instance.detach = traced_detach
    app._instance.run = traced_run

    async def scenario():
        await _control(app, "attach")
        await app.context_open(name="notes", create=True, access="read_only")
        return await _control(app, "down")

    reply = _bounded(scenario())
    assert reply["verdict"] == "stopping"
    tree.wait_state("stopped")
    names = [item[0] for item in events]
    assert names == ["release", "state_flush", "disconnect_start", "disconnect_end", "lease_dropped", "down_cmd"], events
    assert events[0][1] is True and events[1] == ("state_flush", "connected", True)
    assert events[2][1] is True and events[3][1] is True
    assert events[4] == ("lease_dropped", "closed")
    assert events[5] == ("down_cmd", "closed", None)


@pytest.mark.slow
def test_down_waits_for_live_teardown_after_caller_cancellation(tree):
    _cluster, _backend, app = _app(tree, shutdown_budget_s=0.15, timeout_s=0.2)

    async def scenario():
        await _control(app, "up")
        entered, gate = asyncio.Event(), asyncio.Event()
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
        busy_before = await _control(app, "restart_keeper", keeper=1)
        try:
            # The old stop wait expired after 0.85 s, even with the teardown loop still running.
            assert not await asyncio.to_thread(app._stop_issued.wait, 1.1)
            assert app._instance.lease is not None
            busy_during = await _control(app, "restart_keeper", keeper=1)
        finally:
            gate.set()
        await asyncio.to_thread(tree.wait_state, "stopped")
        await asyncio.to_thread(_until, lambda: app._control_op is None, "control flag to clear")
        after = await _control(app, "detach")
        return busy_before, busy_during, after

    busy_before, busy_during, after = _bounded(scenario())
    assert busy_before["verdict"] == "busy"
    assert busy_during["verdict"] == "busy"
    assert after["verdict"] == "detached"


@pytest.mark.slow
def test_down_waits_for_release_under_metadata_lock_and_slow_disconnect(tree):
    tree.run("up")
    _cluster, backend, app = _app(tree, shutdown_budget_s=0.16, timeout_s=0.04)
    events = []
    releasing, release_gate, disconnecting, disconnect_gate, launching = (threading.Event() for _ in range(5))
    real_release = backend._native_release
    real_disconnect = backend._native_disconnect
    real_detach = app._instance.detach
    real_run = app._instance.run

    def record(name):
        events.append((name, time.monotonic(), app._instance.lease))

    def slow_release(chronicle, story):
        assert backend._metadata.locked()
        record("release_start")
        releasing.set()
        assert release_gate.wait(5)
        result = real_release(chronicle, story)
        record("release_end")
        return result

    def slow_disconnect():
        record("disconnect_start")
        disconnecting.set()
        assert disconnect_gate.wait(5)
        result = real_disconnect()
        record("disconnect_end")
        return result

    def traced_detach():
        if app._instance.lease is not None:
            record("lease_drop")
        real_detach()

    def traced_run(*arguments, **kwargs):
        if arguments[0] == "down":
            record("down")
            launching.set()
        return real_run(*arguments, **kwargs)

    backend._native_release = slow_release
    backend._native_disconnect = slow_disconnect
    app._instance.detach = traced_detach
    app._instance.run = traced_run

    async def scenario():
        assert (await _control(app, "attach"))["verdict"] == "ready"
        await app.context_open(name="notes", create=True, access="read_only")
        down = asyncio.create_task(_control(app, "down"))
        try:
            assert await asyncio.to_thread(releasing.wait, 2)
            # Release holds the real metadata lock past the entire shutdown budget.
            await asyncio.sleep(0.24)
            assert not disconnecting.is_set()
            release_gate.set()
            assert await asyncio.to_thread(disconnecting.wait, 2)
            launched_early = await asyncio.to_thread(launching.wait, 0.8)
        finally:
            release_gate.set()
            disconnect_gate.set()
        return await down, launched_early

    reply, launched_early = _bounded(scenario())
    assert reply["verdict"] == "stopping"
    tree.wait_state("stopped")
    names, times, leases = zip(*events)
    assert list(names) == ["release_start", "release_end", "disconnect_start", "disconnect_end", "lease_drop", "down"]
    assert times[1] - times[0] > app.shutdown_budget_s
    assert times[3] - times[0] > app.shutdown_budget_s + app.timeout_s + 0.5
    assert times[3] <= times[4] <= times[5]
    assert all(lease is not None for lease in leases[:-1]) and leases[-1] is None
    assert not launched_early


def test_concurrent_shutdown_coalesces_into_one_teardown(tree):
    """Transport close calling app.shutdown() during detach joins the active teardown instead of racing it."""
    _cluster, backend, app = _app(tree)
    drain_calls = 0

    async def scenario():
        await _control(app, "up")
        await app.context_open(name="notes", create=True)
        entered, gate = asyncio.Event(), asyncio.Event()
        real_drain = app._remember.drain

        async def slow_drain(deadline):
            nonlocal drain_calls
            drain_calls += 1
            if drain_calls == 1:
                entered.set()
                await gate.wait()
            return await real_drain(deadline)

        app._remember.drain = slow_drain
        detaching = asyncio.create_task(app.instance_control("detach"))
        await entered.wait()
        closing = asyncio.create_task(app.shutdown())
        await asyncio.sleep(0.05)
        gate.set()
        reply, _ = await asyncio.gather(detaching, closing)
        return json.loads(reply)

    reply = _bounded(scenario())
    assert reply["verdict"] == "detached" and backend.state == "closed" and app._shut is True
    # One teardown calls drain twice (start + end); two concurrent shutdowns would call it four times.
    assert drain_calls == 2


def test_lifecycle_load_writes_no_bytecode(tree):
    """Loading deployment_lifecycle.py through Instance._lifecycle writes no __pycache__ into the install tree."""
    env = {key: value for key, value in os.environ.items() if key != "PYTHONDONTWRITEBYTECODE"}
    env["PYTHONPATH"] = str(PLUGIN / "src")
    done = subprocess.run(
        [sys.executable, "-c",
         "import sys; from chronomcp.instance import Instance; Instance(sys.argv[1])._lifecycle()",
         str(tree.root)],
        env=env, capture_output=True, text=True, timeout=30)
    assert done.returncode == 0, done.stderr
    assert not (tree.root / "tools/deploy/__pycache__").exists()


def test_down_busy_with_unwritten_lock_record_does_not_say_none(tree):
    """When instance.lock is held before the holder wrote its JSON, down says another command, not None."""
    tree.run("up")
    _cluster, _backend, app = _app(tree)
    lock_path = tree.monitor / "instance.lock"
    with open(lock_path, "wb") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        reply = _bounded(_control(app, "down"))
    assert reply["verdict"] == "busy"
    assert "None" not in reply["message"] and "another command is running" in reply["message"]


def test_up_strips_wal_and_live_tail_from_server_environment(tree, monkeypatch):
    """WAL_ENABLED and LIVE_TAIL in the server environment do not override instance_control(wal=False, live_tail=False)."""
    monkeypatch.setenv("WAL_ENABLED", "1")
    monkeypatch.setenv("LIVE_TAIL", "1")
    _cluster, _backend, app = _app(tree)
    reply = _bounded(_control(app, "up", wal=False, live_tail=False))
    assert reply["verdict"] == "ready"
    assert reply["instance"]["wal"] is False and reply["instance"]["live_tail"] is False
    call = tree.calls()[0]
    assert "--wal" not in call["argv"] and "--live-tail" not in call["argv"]
    _bounded(app.shutdown())


def test_up_refusal_hint_does_not_suggest_restart_keeper_when_non_keeper_also_died(tree):
    """When both a non-keeper daemon and a keeper are gone, up does not suggest restart-keeper."""
    tree.run("up")
    tree.kill(tree.pid("grapher"))
    tree.kill(tree.pid("keeper"))
    reply = tree.run("up", code=1)
    assert reply["verdict"] == "refused" and reply["state"] == "partial"
    assert "restart-keeper" not in reply["message"]
    assert "by hand" in reply["message"]


@pytest.mark.slow
def test_shutdown_waits_for_admitted_down_popen_before_returning(tree, monkeypatch):
    """app.shutdown() waits (bounded) for an admitted down to start chronolog-instance down before exiting."""
    tree.run("up")
    _cluster, _backend, app = _app(tree)
    events = []
    real_detach = app._instance.detach
    real_popen = subprocess.Popen

    def slow_detach():
        real_detach()
        if threading.current_thread().name == "chronolog-mcp-stop":
            time.sleep(0.05)

    def traced_popen(cmd, *args, **kwargs):
        if isinstance(cmd, list) and "down" in cmd:
            events.append("popen_started")
        return real_popen(cmd, *args, **kwargs)

    app._instance.detach = slow_detach
    monkeypatch.setattr(subprocess, "Popen", traced_popen)

    async def scenario():
        await _control(app, "attach")
        entered, gate = asyncio.Event(), asyncio.Event()
        real_drain = app._remember.drain

        async def slow_drain(deadline):
            entered.set()
            await gate.wait()
            return await real_drain(deadline)

        app._remember.drain = slow_drain
        down = asyncio.create_task(app.instance_control("down"))
        await entered.wait()
        down.cancel()
        with pytest.raises(asyncio.CancelledError):
            await down
        shutdown_task = asyncio.create_task(app.shutdown())
        await asyncio.sleep(0.05)
        gate.set()
        await shutdown_task
        events.append("shutdown_returned")

    _bounded(scenario())
    tree.wait_state("stopped")
    assert events == ["popen_started", "shutdown_returned"], events


@pytest.mark.skipif(importlib.util.find_spec("mcp") is None or importlib.util.find_spec("uvicorn") is None,
                    reason="mcp and uvicorn are not installed")
@pytest.mark.slow
def test_serve_http_waits_for_admitted_down_before_reraising_sigterm(tree, monkeypatch):
    """serve_http must not re-raise SIGTERM before an admitted down has started chronolog-instance down."""
    from chronomcp.server import build_mcp, serve_http

    tree.run("up")
    _cluster, _backend, app = _app(tree)
    mcp = build_mcp(app)
    events = []
    real_detach = app._instance.detach
    real_popen = subprocess.Popen

    def slow_detach():
        real_detach()
        if threading.current_thread().name == "chronolog-mcp-stop":
            time.sleep(0.05)

    def traced_popen(cmd, *args, **kwargs):
        if isinstance(cmd, list) and "down" in cmd:
            events.append("popen_started")
        return real_popen(cmd, *args, **kwargs)

    def fake_raise_signal(sig):
        events.append(("signal_raised", sig))

    app._instance.detach = slow_detach
    monkeypatch.setattr(subprocess, "Popen", traced_popen)
    monkeypatch.setattr(signal, "raise_signal", fake_raise_signal)

    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]

    async def scenario():
        await _control(app, "attach")
        ready = asyncio.Event()
        entered, gate = asyncio.Event(), asyncio.Event()
        real_drain = app._remember.drain

        async def slow_drain(deadline):
            entered.set()
            await gate.wait()
            return await real_drain(deadline)

        app._remember.drain = slow_drain
        http_task = asyncio.create_task(serve_http(mcp, app, "127.0.0.1", port, ready=ready.set))
        await ready.wait()
        down = asyncio.create_task(app.instance_control("down"))
        await entered.wait()
        down.cancel()
        with pytest.raises(asyncio.CancelledError):
            await down
        os.kill(os.getpid(), signal.SIGTERM)
        await asyncio.sleep(0.05)
        gate.set()
        await http_task

    _bounded(scenario())
    tree.wait_state("stopped")
    assert events == ["popen_started", ("signal_raised", signal.SIGTERM)], events


@pytest.mark.skipif(importlib.util.find_spec("mcp") is None or importlib.util.find_spec("uvicorn") is None,
                    reason="mcp and uvicorn are not installed")
@pytest.mark.slow
def test_serve_http_captures_a_second_sigterm_until_down_launches(tree, monkeypatch):
    import uvicorn

    from chronomcp.server import build_mcp, serve_http

    tree.run("up")
    _cluster, _backend, app = _app(tree)
    mcp = build_mcp(app)
    events = []
    popen_ready, popen_gate = threading.Event(), threading.Event()
    real_popen = subprocess.Popen

    async def fake_serve(self, sockets=None):
        os.kill(os.getpid(), signal.SIGTERM)
        assert self.should_exit

    def traced_popen(cmd, *args, **kwargs):
        if isinstance(cmd, list) and "down" in cmd:
            popen_ready.set()
            assert popen_gate.wait(5)
            child = real_popen(cmd, *args, **kwargs)
            events.append("popen")
            return child
        return real_popen(cmd, *args, **kwargs)

    def original_handler(sig, frame):
        events.append(("original", sig))

    def replay(sig):
        assert signal.getsignal(sig) is original_handler
        events.append(("replay", sig))

    monkeypatch.setattr(uvicorn.Server, "_serve", fake_serve)
    monkeypatch.setattr(subprocess, "Popen", traced_popen)
    monkeypatch.setattr(signal, "raise_signal", replay)

    async def scenario():
        await _control(app, "attach")
        down = asyncio.create_task(_control(app, "down"))
        assert await asyncio.to_thread(popen_ready.wait, 3)
        shutdown_entered = asyncio.Event()
        real_shutdown = app.shutdown

        async def traced_shutdown():
            shutdown_entered.set()
            await real_shutdown()

        app.shutdown = traced_shutdown
        http = asyncio.create_task(serve_http(mcp, app, "127.0.0.1", 0))
        try:
            await shutdown_entered.wait()
            os.kill(os.getpid(), signal.SIGTERM)
        finally:
            popen_gate.set()
        await http
        assert (await down)["verdict"] == "stopping"

    previous = signal.signal(signal.SIGTERM, original_handler)
    try:
        _bounded(scenario())
    finally:
        signal.signal(signal.SIGTERM, previous)
    tree.wait_state("stopped")
    assert events == ["popen", ("replay", signal.SIGTERM), ("replay", signal.SIGTERM)]


@pytest.mark.slow
def test_down_passes_launch_callback_without_inspecting_run(tree):
    tree.run("up")
    _cluster, _backend, app = _app(tree)
    real_run = app._instance.run

    def run(*arguments, on_start=None, **kwargs):
        if arguments[0] == "down":
            assert callable(on_start)
        return real_run(*arguments, on_start=on_start, **kwargs)

    # A wrapper can expose the older signature while forwarding keyword arguments.
    run.__signature__ = inspect.signature(lambda *arguments: None)
    app._instance.run = run
    assert _bounded(_control(app, "down"))["verdict"] == "stopping"
    tree.wait_state("stopped")


@pytest.mark.slow
def test_stop_thread_waits_for_idle_join_and_shutdown_bounds_pass0_and_inflight(tree):
    """The stop thread accounts for the idle-thread join before Disconnect, and shutdown bounds pass 0."""
    tree.run("up")
    _cluster, backend, app = _app(tree, idle_close_s=60.0, shutdown_budget_s=0.2, timeout_s=0.3)
    events = []
    real_disconnect = backend._native_disconnect
    real_detach = app._instance.detach
    real_run = app._instance.run

    # The idle scan stays in flight until the test releases it, which is after stop is set and
    # before Disconnect. An early stop timeout that skips the join disconnects first.
    idle_in = threading.Event()
    idle_release = threading.Event()

    def slow_idle():
        app._stop.wait(30)
        idle_in.set()
        assert idle_release.wait(5), "idle scan was not released"

    def traced_disconnect():
        events.append(("disconnect", app._instance.lease is not None, idle_release.is_set()))
        time.sleep(0.05)
        return real_disconnect()

    def traced_detach():
        had = app._instance.lease is not None
        real_detach()
        if had:
            events.append(("lease_dropped", backend.state))

    def traced_run(*arguments, **kwargs):
        if arguments[:1] == ("down",):
            events.append(("down_cmd", backend.state, app._instance.lease))
        return real_run(*arguments, **kwargs)

    app._idle_loop = slow_idle
    backend._native_disconnect = traced_disconnect
    app._instance.detach = traced_detach
    app._instance.run = traced_run

    async def scenario_idle():
        app.start_background()
        await _control(app, "attach")
        down = asyncio.create_task(_control(app, "down"))
        assert await asyncio.to_thread(idle_in.wait, 5)
        try:
            # Keep the scan in flight past the old 0.7 s stop cutoff.
            await asyncio.sleep(0.8)
            assert events == [], events
            assert not down.done()
        finally:
            idle_release.set()
        return await down

    reply = _bounded(scenario_idle())
    assert reply["verdict"] == "stopping"
    tree.wait_state("stopped")
    assert [e[0] for e in events] == ["disconnect", "lease_dropped", "down_cmd"], events
    assert events[0][1] is True
    assert events[0][2] is True, events

    # Pass 0 release loop and inflight join are bounded by the shutdown deadline.
    tree.run("up")
    _cluster2, backend2, app2 = _app(tree, shutdown_budget_s=0.4, timeout_s=0.3)
    release_started = []
    release_gate = threading.Event()
    real_release = backend2._native_release

    def blocked_first_release(chronicle, story):
        release_started.append(story)
        if story == "notes":
            release_gate.wait(5)
        return real_release(chronicle, story)

    backend2._native_release = blocked_first_release

    async def scenario_pass0():
        await _control(app2, "attach")
        await app2.context_open(name="notes", create=True, access="read_only")
        await app2.context_open(name="other", create=True, access="read_only")
        # Notes returns after the release deadline (0.2 s) and before the shutdown deadline (0.4 s).
        # Pass 0 must not start releasing the other story once that first deadline passes.
        async def unblock():
            await asyncio.sleep(0.30)
            release_gate.set()

        t = asyncio.create_task(unblock())
        started = time.monotonic()
        await app2.shutdown()
        elapsed = time.monotonic() - started
        await t
        return elapsed

    elapsed = _bounded(scenario_pass0())
    assert release_started == ["notes"], release_started
    assert elapsed < 2.0


@pytest.mark.slow
def test_pass_zero_does_not_send_a_release_queued_past_its_deadline(tree):
    tree.run("up")
    _cluster, backend, app = _app(tree, shutdown_budget_s=0.4)
    waiting = threading.Event()
    sent = []
    real_release_hold = backend.release_hold_sync
    real_native_release = backend._native_release

    def queued_release(*args, **kwargs):
        waiting.set()
        return real_release_hold(*args, **kwargs)

    def traced_release(chronicle, story):
        sent.append(story)
        return real_native_release(chronicle, story)

    backend.release_hold_sync = queued_release
    backend._native_release = traced_release

    async def scenario():
        await _control(app, "attach")
        await app.context_open(name="notes", create=True, access="read_only")
        backend._metadata.acquire()
        try:
            shutdown = asyncio.create_task(app.shutdown())
            assert await asyncio.to_thread(waiting.wait, 2)
            # The worker starts in the release window and gets the lock after it closes.
            await asyncio.sleep(0.30)
        finally:
            backend._metadata.release()
        await shutdown

    _bounded(scenario())
    assert sent == []
    assert backend.state == "closed"


@pytest.mark.slow
def test_up_portal_check_is_atomic_with_locked_start_decision(tree):
    """If a deployment stops between preflight and instance.lock, up still refuses before starting."""
    tree.run("up")
    tree.client(port=6555)
    before = len(tree.starts())
    _cluster, backend, app = _app(tree)
    real_run = app._instance.run
    stopped_once = [False]

    def race_stop(*arguments, **kwargs):
        if arguments[:1] == ("up",) and not stopped_once[0]:
            stopped_once[0] = True
            tree.run("down")
            tree.wait_state("stopped")
        return real_run(*arguments, **kwargs)

    app._instance.run = race_stop
    reply = _bounded(_control(app, "up", wal=False, live_tail=False))
    assert (reply["verdict"], reply["changed"]) == ("refused", False), reply
    assert ":6555/55" in reply["message"] and ":5555/55" in reply["message"]
    assert "nothing was started" in reply["message"]
    assert len(tree.starts()) == before
    assert tree.run("status")["state"] == "stopped"
    assert backend.state == "unbound"


def test_local_work_dir_with_matching_config_and_missing_wrapper_refuses_without_lease(tree):
    """A local work dir with a matching generated client config but no bin/chronolog-instance answers unbound."""
    tree.run("up")
    (tree.root / "bin/chronolog-instance").unlink()
    _cluster, backend, app = _app(tree)
    listed = json.loads(_bounded(app.context_list()))
    assert listed["verdict"] == "unbound"
    assert "chronolog-instance" in listed["message"]
    assert app._instance.lease_error and "chronolog-instance" in app._instance.lease_error
    assert backend.state == "unbound"

    # Contrast: a server configured for another portal still connects without a lease.
    _cluster2, backend2, app2 = _app(tree)
    backend2.describe_endpoints = lambda: "ofi+tcp://127.0.0.1:6555/55"
    other = json.loads(_bounded(app2.context_list()))
    assert other["verdict"] == "not_found" and backend2.state == "connected"
    _bounded(app2.shutdown())


def test_missing_wrapper_refuses_a_generated_portal_with_backend_defaults(tree):
    from chronomcp.backend import load_endpoints

    tree.run("up")
    (tree.root / "bin/chronolog-instance").unlink()
    config = tree.root / "conf/chrono-client-conf.json"
    config.write_text(json.dumps({"chrono_client": {"VisorClientPortalService": {"rpc": {
        "service_base_port": 6555,
    }}}}))
    _cluster, backend, app = _app(tree)
    backend.describe_endpoints = lambda: load_endpoints(config, environ={}).portal.text()
    assert backend.describe_endpoints() == "ofi+tcp://127.0.0.1:6555/55"

    listed = json.loads(_bounded(app.context_list()))
    assert listed["verdict"] == "unbound"
    assert "chronolog-instance" in listed["message"]
    assert backend.state == "unbound"


@pytest.mark.slow
def test_instance_list_includes_lease_error_before_any_connect_attempt(tree):
    """Every instance record with connected=False carries lease_error, including before any connect attempt."""
    _cluster, _backend, app = _app(tree)

    async def scenario():
        before = json.loads(await app.instance_list())["instances"][0]
        await _control(app, "up", wal=False, live_tail=False)
        connected = json.loads(await app.instance_list())["instances"][0]
        await _control(app, "detach")
        after = json.loads(await app.instance_list())["instances"][0]
        return before, connected, after

    before, connected, after = _bounded(scenario())
    assert before["connected"] is False and isinstance(before.get("lease_error"), str) and before["lease_error"]
    assert connected["connected"] is True and "lease_error" not in connected
    assert after["connected"] is False and isinstance(after.get("lease_error"), str) and "restart" in after["lease_error"]


@pytest.mark.slow
def test_the_lease_mutex_never_blocks_the_event_loop(tree):
    tree.run("up")
    _cluster, _backend, app = _app(tree)

    async def ticks_while(coroutine, seconds):
        """Ticks of the loop while another thread keeps the mutex, as a slow attach does."""
        app._instance._lock.acquire()
        threading.Timer(seconds, app._instance._lock.release).start()
        started, count = time.monotonic(), 0
        task = asyncio.create_task(coroutine)
        while time.monotonic() - started < seconds:
            await asyncio.sleep(0.01)
            count += 1
        await task
        return count

    async def scenario():
        await _control(app, "attach")
        return await ticks_while(app.instance_list(), 0.25), await ticks_while(app.shutdown(), 0.25)

    listing, shutdown = _bounded(scenario())
    assert listing > 10 and shutdown > 10


def test_a_lease_file_that_cannot_be_removed_is_still_released(tree, monkeypatch):
    tree.run("up")
    _cluster, backend, app = _app(tree)
    real = pathlib.Path.unlink

    def unlink(path, *arguments, **options):
        if path.parent.name == "mcp-attach" and path.suffix == ".json":
            raise PermissionError(13, "Permission denied", str(path))
        return real(path, *arguments, **options)

    async def scenario():
        await _control(app, "attach")
        monkeypatch.setattr(pathlib.Path, "unlink", unlink)
        return await _control(app, "detach")

    reply = _bounded(scenario())
    assert reply["verdict"] == "detached" and backend.state == "closed"
    held = [os.readlink(f"/proc/self/fd/{fd}") for fd in os.listdir("/proc/self/fd")
            if os.path.lexists(f"/proc/self/fd/{fd}")]
    assert not any("mcp-attach" in target for target in held)
    assert tree.run("status")["attached"] == []


@pytest.mark.parametrize("cancel", [False, True])
def test_no_tool_is_admitted_once_teardown_began(tree, cancel):
    _cluster, backend, app = _app(tree)

    async def scenario():
        await _control(app, "up")
        entered, gate = asyncio.Event(), asyncio.Event()
        drain, reached = app._remember.drain, []
        real = backend.list_stories

        async def slow_drain(deadline):
            entered.set()
            await gate.wait()
            return await drain(deadline)

        async def list_stories(chronicle):
            reached.append(chronicle)
            return await real(chronicle)

        app._remember.drain, backend.list_stories = slow_drain, list_stories
        running = asyncio.create_task(app.instance_control("detach"))
        await entered.wait()
        listed = json.loads(await app.context_list())
        if cancel:
            running.cancel()
            with pytest.raises(asyncio.CancelledError):
                await running
        gate.set()
        detached = await _control(app, "detach") if cancel else json.loads(await running)
        return listed, reached, detached

    listed, reached, detached = _bounded(scenario())
    assert listed["verdict"] == "unbound" and reached == []
    assert detached["verdict"] == "detached" and backend.state == "closed"
    assert tree.run("status")["attached"] == []


def test_context_open_after_admission_closes_does_not_read_state(tree):
    _cluster, _backend, app = _app(tree)
    looked = []
    real = app.state.checkpoint

    def checkpoint(checkpoint_id):
        looked.append(checkpoint_id)
        return real(checkpoint_id)

    app.state.checkpoint = checkpoint

    async def scenario():
        await _control(app, "up")
        entered, gate = asyncio.Event(), asyncio.Event()
        drain = app._remember.drain

        async def slow(deadline):
            entered.set()
            await gate.wait()
            return await drain(deadline)

        app._remember.drain = slow
        running = asyncio.create_task(app.instance_control("detach"))
        await entered.wait()
        opened = json.loads(await app.context_open(name="notes", checkpoint_id="missing"))
        gate.set()
        detached = json.loads(await running)
        return opened, detached

    opened, detached = _bounded(scenario())
    assert opened["verdict"] == "unbound" and looked == []
    assert detached["verdict"] == "detached"


def test_a_cancelled_down_still_stops_the_deployment(tree):
    _cluster, backend, app = _app(tree)

    async def scenario():
        await _control(app, "up")
        entered, gate = asyncio.Event(), asyncio.Event()
        drain = app._remember.drain

        async def slow(deadline):
            entered.set()
            await gate.wait()
            return await drain(deadline)

        app._remember.drain = slow
        running = asyncio.create_task(app.instance_control("down"))
        await entered.wait()
        assert app._stop.is_set()
        running.cancel()
        with pytest.raises(asyncio.CancelledError):
            await running
        gate.set()
        await asyncio.to_thread(
            _until, lambda: any("-s" in call["argv"] for call in tree.calls()), "down to be issued")
        await asyncio.to_thread(tree.wait_state, "stopped")
        return backend.state

    assert _bounded(scenario()) == "closed"


@pytest.mark.parametrize("interrupt_during_disconnect", [False, True], ids=["before-disconnect", "in-disconnect"])
def test_an_admitted_down_is_issued_when_the_server_shuts_down(tree, interrupt_during_disconnect):
    """An abrupt loop cancellation still waits for Disconnect before dropping the lease and stopping."""
    _cluster, backend, app = _app(tree)
    disconnecting, disconnect_gate = threading.Event(), threading.Event()
    real_disconnect = backend._native_disconnect

    def slow_disconnect():
        disconnecting.set()
        if interrupt_during_disconnect:
            assert disconnect_gate.wait(5)
        return real_disconnect()

    backend._native_disconnect = slow_disconnect

    async def scenario():
        # Python 3.10 runs this scenario in a child task of wait_for.
        test_tasks = asyncio.all_tasks()
        await _control(app, "up")
        entered, gate = asyncio.Event(), asyncio.Event()
        drain = app._remember.drain

        async def slow(deadline):
            entered.set()
            await gate.wait()
            return await drain(deadline)

        if not interrupt_during_disconnect:
            app._remember.drain = slow
        running = asyncio.create_task(app.instance_control("down"))
        try:
            if interrupt_during_disconnect:
                assert await asyncio.to_thread(disconnecting.wait, 2)
            else:
                await entered.wait()
            running.cancel()
            with pytest.raises(asyncio.CancelledError):
                await running
            tasks = asyncio.all_tasks() - test_tasks
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            if interrupt_during_disconnect:
                assert not await asyncio.to_thread(app._stop_issued.wait, 0.15)
                assert app._instance.lease is not None
        finally:
            disconnect_gate.set()
        await asyncio.to_thread(tree.wait_state, "stopped")
        assert backend.state == "closed"

    _bounded(scenario())


def test_an_old_down_does_not_clear_a_newer_operations_flag(tree):
    _cluster, _backend, app = _app(tree)
    entered, release_restart, cleared, release_stop = (asyncio.Event() for _ in range(4))
    reached = []

    async def scenario():
        await _control(app, "up")
        real_stop, real_run = app._stop_deployment, app._run_instance

        async def run(*arguments, **options):
            if arguments[:1] == ("restart-keeper",):
                reached.append(arguments)
                if len(reached) == 1:
                    entered.set()
                    await release_restart.wait()
                return {"ok": False, "verdict": "error", "message": "second restart entered"}
            return await real_run(*arguments, **options)

        async def stop(force, op):
            try:
                return await real_stop(force, op)
            finally:
                cleared.set()
                await release_stop.wait()

        app._stop_deployment, app._run_instance = stop, run
        down = asyncio.create_task(app.instance_control("down"))
        await cleared.wait()
        first = asyncio.create_task(app.instance_control("restart_keeper", keeper=1))
        await entered.wait()
        release_stop.set()
        await down
        second = await _control(app, "restart_keeper", keeper=1)
        release_restart.set()
        await first
        return second

    second = _bounded(scenario())
    assert len(reached) == 1
    assert second["verdict"] == "busy"


def test_up_keeps_the_servers_environment_away_from_the_deploy_script(tree, monkeypatch):
    monkeypatch.setenv("PYTHONPATH", "/venv/site-packages")
    monkeypatch.setenv("LD_LIBRARY_PATH", f"{tree.root / 'lib'}:/opt/lib")
    _cluster, _backend, app = _app(tree)
    _bounded(_control(app, "up", wal=False, live_tail=False))
    call = tree.calls()[0]
    assert call["env"]["PYTHONPATH"] is None
    assert call["env"]["LD_LIBRARY_PATH"] == "/opt/lib"
    assert "--wal" not in call["argv"] and "--live-tail" not in call["argv"]


def test_control_refuses_what_is_not_supported(tree):
    _cluster, _backend, app = _app(tree)

    async def scenario():
        return [await _control(app, "up", **arguments) for arguments in (
            {"on_last_detach": "stop"}, {"on_last_detach": "keep"}, {"idle_grace_s": 0.0}, {"name": "second"},
            {"keepers": 0}, {"groups": True})] + [
            await _control(app, "destroy"), await _control(app, "restart_keeper")]

    replies = _bounded(scenario())
    assert [reply["verdict"] for reply in replies] == ["unsupported"] * 4 + ["invalid_argument"] * 4
    assert "on_last_detach" in replies[0]["message"]
    assert tree.calls() == []


def test_up_reports_a_difference_and_attach_connects_anyway(tree):
    tree.run("up", "-k", "2")
    _cluster, backend, app = _app(tree)

    async def scenario():
        up = await _control(app, "up")
        state = backend.state
        attach = await _control(app, "attach")
        again = await _control(app, "attach")
        await app.shutdown()
        return up, state, attach, again

    up, state, attach, again = _bounded(scenario())
    assert up["verdict"] == "refused" and "action=attach" in up["message"]
    assert state == "unbound"
    assert (attach["verdict"], attach["changed"], attach["instance"]["keepers"]) == ("ready", True, 2)
    assert (again["verdict"], again["changed"]) == ("ready", False)


def test_attach_needs_a_ready_deployment(tree):
    _cluster, backend, app = _app(tree)
    reply = _bounded(_control(app, "attach"))
    assert reply["verdict"] == "refused" and "stopped" in reply["message"]
    assert backend.state == "unbound"


def test_up_that_fails_returns_trimmed_launch_logs(tree):
    tree.script(start="exit")
    _cluster, backend, app = _app(tree, max_json_bytes=1250)
    raw = _bounded(app.instance_control("up"))
    reply = json.loads(raw)
    assert reply["verdict"] == "failed" and reply["changed"] is False
    log = reply["instance"]["launch_logs"]["chrono-visor.launch.log"]
    assert reply["logs_trimmed"] is True
    assert 0 < len(log) < 40 and log[-1] == "Could not initialize hg_class"
    assert len(raw.encode()) <= 1250 and "json_overrun" not in reply
    assert backend.state == "unbound"


def test_up_that_cannot_connect_says_unbound(tree):
    _cluster, _backend, app = _app(tree, portal_up=False)
    reply = _bounded(_control(app, "up"))
    assert (reply["verdict"], reply["changed"]) == ("unbound", True)
    assert reply["instance"]["state"] == "ready" and reply["instance"]["attached"] == []


def test_restart_keeper_tool(tree):
    _cluster, _backend, app = _app(tree)

    async def scenario():
        await _control(app, "up", keepers=2)
        await asyncio.to_thread(tree.kill, tree.pid("keeper", 2))
        partial = json.loads(await app.instance_list())
        reply = await _control(app, "restart_keeper", keeper=2)
        await app.shutdown()
        return partial, reply

    partial, reply = _bounded(scenario())
    assert partial["instances"][0]["state"] == "partial"
    assert (reply["verdict"], reply["changed"]) == ("ready", True)


def test_detach_closes_sessions_and_the_process_stays_unbound(tree):
    cluster, backend, app = _app(tree)

    async def scenario():
        await _control(app, "up")
        opened = json.loads(await app.context_open(name="notes", create=True))
        detached = await _control(app, "detach")
        return (opened, detached, await _control(app, "up"), await _control(app, "attach"),
                json.loads(await app.context_open(name="notes", create=True, resume=True)),
                json.loads(await app.context_list()), json.loads(await app.instance_list()),
                await _control(app, "detach"))

    opened, detached, up, attach, reopened, listed, instances, again = _bounded(scenario())
    assert opened["verdict"] == "open"
    assert (detached["verdict"], detached["changed"]) == ("detached", True)
    assert "restart the MCP server" in detached["message"]
    assert cluster.holders("chronolog", "notes") == set()
    for refused in (up, attach, reopened, listed):
        assert refused["verdict"] == "unbound" and "restart the MCP server" in refused["message"]
    assert instances["instances"][0]["state"] == "ready"
    assert instances["instances"][0]["attached"] == []
    assert (again["verdict"], again["changed"]) == ("detached", False)
    assert len(tree.calls()) == 1


def test_down_closes_this_server_and_stops_the_deployment(tree):
    cluster, backend, app = _app(tree)

    async def scenario():
        await _control(app, "up")
        await app.context_open(name="notes", create=True)
        down = await _control(app, "down")
        await asyncio.to_thread(tree.wait_state, "stopped")
        return down, json.loads(await app.instance_list()), await _control(app, "down"), await _control(app, "up")

    down, listed, again, up = _bounded(scenario())
    assert (down["verdict"], down["changed"], down["instance"]["connected"]) == ("stopping", True, False)
    assert cluster.holders("chronolog", "notes") == set()
    assert backend.state == "closed"
    assert listed["instances"][0]["state"] == "stopped"
    assert (again["verdict"], again["changed"]) == ("stopped", False)
    assert up["verdict"] == "unbound"
    assert len(tree.starts()) == 1


@pytest.mark.slow
def test_a_refused_down_leaves_this_server_connected(tree, holders):
    _cluster, backend, app = _app(tree)

    async def scenario():
        nothing = await _control(app, "down")
        await _control(app, "up")
        opened = json.loads(await app.context_open(name="notes", create=True))
        holder = await asyncio.to_thread(holders, tree, "writer-b")
        refused = await _control(app, "down")
        status = json.loads(await app.context_status(session_handle=opened["session_handle"]))
        forced = await _control(app, "down", force=True)
        await asyncio.to_thread(tree.wait_state, "stopped")
        return nothing, holder, refused, status, forced

    nothing, holder, refused, status, forced = _bounded(scenario())
    assert (nothing["verdict"], nothing["changed"]) == ("stopped", False)
    assert refused["verdict"] == "refused"
    assert [item["pid"] for item in refused["attached"]] == [holder.pid]
    assert status["sessions"][0]["state"] == "open"
    assert forced["verdict"] == "stopping"
    assert backend.state == "closed"


@pytest.mark.slow
def test_down_goes_on_when_the_disconnect_is_not_confirmed(tree):
    from chronomcp.backend import CL_ERR_DEADLINE_EXCEEDED

    _cluster, backend, app = _app(tree, shutdown_budget_s=0.2)
    backend._native_disconnect = lambda: CL_ERR_DEADLINE_EXCEEDED

    async def scenario():
        await _control(app, "up")
        await app.context_open(name="notes", create=True)
        detach = await _control(app, "detach")
        down = await _control(app, "down")
        await asyncio.to_thread(tree.wait_state, "stopped")
        return detach, down, await _control(app, "up")

    detach, down, up = _bounded(scenario())
    assert up["verdict"] == "unbound" and len(tree.starts()) == 1
    assert detach["verdict"] == "error" and "detach again" in detach["message"]
    assert down["verdict"] == "stopping"
    assert down["instance"]["unreleased"] == []


def test_down_and_detach_wait_for_running_context_tools(tree):
    cluster, backend, app = _app(tree)

    async def scenario():
        await _control(app, "up")
        gate, entered = asyncio.Event(), asyncio.Event()
        real = backend.list_stories

        async def slow(chronicle):
            entered.set()
            await gate.wait()
            return await real(chronicle)

        backend.list_stories = slow
        running = asyncio.create_task(app.context_list())
        await entered.wait()
        refused = [await _control(app, action) for action in ("down", "detach")]
        state = backend.state
        gate.set()
        listed = json.loads(await running)
        detached = await _control(app, "detach")
        return refused, state, listed, detached

    refused, state, listed, detached = _bounded(scenario())
    assert [reply["verdict"] for reply in refused] == ["busy", "busy"]
    assert state == "connected"
    assert listed["verdict"] == "not_found"  # it ran to its end: the fake cluster has no chronicle
    assert detached["verdict"] == "detached"


def test_every_context_tool_is_counted():
    tools = [member for name, member in inspect.getmembers(ChronologApp, inspect.iscoroutinefunction)
             if name.startswith("context_")]
    missing = [tool.__name__ for tool in tools if not getattr(tool, "counts_as_context_tool", False)]
    assert tools and missing == []


def test_a_second_control_call_is_busy_and_a_cancelled_up_still_finishes(tree):
    tree.script(hold=str(tree.root / "go"))
    _cluster, _backend, app = _app(tree)

    async def scenario():
        running = asyncio.create_task(app.instance_control("up"))
        await asyncio.to_thread(_until, tree.calls, "the deploy script")
        second = await _control(app, "attach")
        running.cancel()
        with pytest.raises(asyncio.CancelledError):
            await running
        return second

    started = time.monotonic()
    second = _bounded(scenario())
    # asyncio.run returned without waiting for the start
    assert time.monotonic() - started < 10
    assert second["verdict"] == "busy"
    (tree.root / "go").touch()
    tree.wait_state("ready")


@pytest.mark.skipif(shutil.which("flock") is None or shutil.which("jq") is None, reason="needs flock and jq")
@pytest.mark.parametrize("helper_s", ["15", "1"])
@pytest.mark.slow
def test_the_integration_scripts_cleanup_outlasts_a_deploy_helper(tree, helper_s):
    """`up` is killed while its deploy script has yet to launch. Runs only the script's functions."""
    text = INTEGRATION.read_text()
    functions = text[text.index("\nsay() {"):text.index("\nfor tool in ")]
    tree.script(hold=str(tree.root / "go"))
    running = subprocess.Popen(tree.command("up"), stdout=subprocess.DEVNULL)
    _until(tree.calls, "the deploy script")
    running.kill()
    running.wait(timeout=WAIT_S)
    clock, idle_flag = tree.root / "clock", tree.root / "idle"
    clock.write_text(str(int(time.time())))
    script = ("set -u; PASS=0 FAIL=0 MCP_PID= KEEP_RUN_DIR=1 CONFIRM_SECS=0\n" + functions +
              f'\nseconds() {{ cat "{clock}"; }}\nidle() {{ touch "{idle_flag}"; command sleep 0.02; }}\n'
              f"HELPER_SECS={helper_s} RUN_DIR={tree.root.parent} FIRST={tree.root} "
              f"SECOND={tree.root.parent}/none\ncleanup\n")
    done = subprocess.Popen(["bash", "-c", script], stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    try:
        _until(idle_flag.exists, "cleanup to wait")
        if helper_s == "15":
            (tree.root / "go").touch()
        else:
            clock.write_text(str(int(time.time()) + 1000))
        output, _ = done.communicate(timeout=30)
    finally:
        (tree.root / "go").touch()
        if done.poll() is None:
            done.kill()
            done.wait(timeout=WAIT_S)
    assert done.returncode == 0, output
    alive = [entry for entry in pathlib.Path("/proc").glob("[0-9]*/exe")
             if _link(entry).startswith(f"{tree.root}/bin/chrono-")]
    assert alive == [], output


@pytest.mark.skipif(shutil.which("flock") is None, reason="needs flock")
@pytest.mark.slow
def test_cleanup_does_not_drop_the_daemon_lock_for_a_helper_it_cannot_name(tree):
    """A decoy pid returned by lock_holders is verified and spared; an unnamable helper keeps cleanup
    alive (ignoring INT/TERM) so DAEMONS_LOCK is never dropped while the helper lives."""
    text = INTEGRATION.read_text()
    functions = text[text.index("\nsay() {"):text.index("\nfor tool in ")]
    lock = tree.root / "monitor" / "instance.lock"
    lock.parent.mkdir(parents=True, exist_ok=True)

    def hold():
        child = subprocess.Popen(
            ["bash", "-c", 'exec 8>"$1"; flock -n 8 || exit 1; echo ready; read -r _', "hold", str(lock)],
            stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True)
        assert child.stdout.readline().strip() == "ready"
        return child

    def stop(child):
        if child is not None and child.poll() is None:
            child.kill()
        if child is not None:
            child.wait(timeout=WAIT_S)

    # Part 1: lock_holders is actually invoked by wait_helpers/stop_verified_helpers; a decoy pid is spared.
    decoy, holder = subprocess.Popen(["sleep", "120"]), hold()
    quoted = str(tree.root)
    clock = tree.root / "clock"
    called = tree.root / "lock-holders-called"
    clock.write_text("0")
    try:
        done = subprocess.run(
            ["bash", "-c", "set -u\n" + functions + f"""
eval "$(declare -f lock_holders | sed '1s/lock_holders/real_lock_holders/')"
lock_holders() {{
    touch "{called}"
    real_lock_holders "$@" || return 1
    echo {decoy.pid}
}}
seconds() {{ cat "{clock}"; }}
idle() {{ echo $(($(cat "{clock}") + 2)) > "{clock}"; command sleep 0.02; }}
wait_helpers {quoted} 1
"""], capture_output=True, text=True, timeout=30)
        assert called.exists(), "lock_holders was never called (dead code)"
        assert decoy.poll() is None, done.stdout + done.stderr
        assert done.returncode == 0, done.stdout + done.stderr
    finally:
        stop(decoy)
        stop(holder)

    # Part 2: when lock_holders fails, cleanup never exits (and ignores INT/TERM) while holder lives.
    holder = hold()
    daemon_lock = tree.root.parent / "daemons.lock"
    clock = tree.root / "clock"
    ready = tree.root / "daemon-lock-held"
    sampled = tree.root / "seconds-sampled"
    log_path = tree.root / "cleanup.log"
    clock.write_text(str(int(time.time())))
    done = None
    try:
        with open(log_path, "w") as log_file:
            done = subprocess.Popen(
                ["bash", "-c", "set -u\n" + functions + f"""
lock_holders() {{ echo "cannot list holders of $1" >&2; return 1; }}
seconds() {{
    value=$(cat "{clock}")
    if [ ! -f "{sampled}" ]; then touch "{sampled}"; fi
    printf '%s\\n' "$value"
}}
idle() {{ command sleep 0.02; }}
DAEMONS_LOCK={daemon_lock}
exec 9>"$DAEMONS_LOCK"
flock -n 9 || exit 2
touch "{ready}"
PASS=0 FAIL=0 MCP_PID= KEEP_RUN_DIR=1 CONFIRM_SECS=0 HELPER_SECS=1 HELPER_KILL_SECS=1 HELPER_KILL_PASSES=3
RUN_DIR={tree.root.parent} FIRST={quoted} SECOND={tree.root.parent}/none
cleanup
"""], stdout=log_file, stderr=subprocess.STDOUT, text=True)
        _until(ready.exists, "cleanup to hold the daemon lock")
        # The first seconds() sample is the deadline. Jump only after that child has read it.
        _until(sampled.exists, "cleanup to sample seconds()")
        clock.write_text(str(int(time.time()) + 1000))
        _until(lambda: "holding DAEMONS_LOCK" in log_path.read_text(), "cleanup to hold DAEMONS_LOCK")
        assert done.poll() is None, log_path.read_text()
        assert holder.poll() is None, log_path.read_text()
        assert subprocess.run(["flock", "-n", str(daemon_lock), "true"], timeout=2).returncode != 0
        # INT and TERM during cleanup must be ignored, keeping DAEMONS_LOCK held.
        os.kill(done.pid, signal.SIGINT)
        os.kill(done.pid, signal.SIGTERM)
        time.sleep(0.15)
        assert done.poll() is None, log_path.read_text()
        assert subprocess.run(["flock", "-n", str(daemon_lock), "true"], timeout=2).returncode != 0
        # Only after the helper exits does cleanup finish and release DAEMONS_LOCK.
        holder.stdin.close()
        holder.wait(timeout=WAIT_S)
        done.wait(timeout=WAIT_S)
        assert subprocess.run(["flock", "-n", str(daemon_lock), "true"], timeout=2).returncode == 0
    finally:
        if done is not None and done.poll() is None:
            done.kill()
            done.wait(timeout=WAIT_S)
        stop(holder)


@pytest.mark.skipif(shutil.which("flock") is None, reason="needs flock")
@pytest.mark.slow
def test_cleanup_kills_forked_lock_holder_and_inner_control_lock_helper(tree):
    """Cleanup repeats until a forked lock-holding child and an inner deploy_local.sh holding only
    control.lock (plus a deployment_lifecycle.py helper) are all gone."""
    text = INTEGRATION.read_text()
    functions = text[text.index("\nsay() {"):text.index("\nfor tool in ")]
    lock = tree.root / "monitor" / "instance.lock"
    lock.parent.mkdir(parents=True, exist_ok=True)
    quoted = str(tree.root)

    # Subcase A: helper forks a child inheriting instance.lock right after Pass 1 lists holders.
    fork_trigger = tree.root / "fork-now"
    child_pid_file = tree.root / "child.pid"
    parent_src = textwrap.dedent("""
        import fcntl, os, pathlib, sys, time
        lock, trigger, pid_file = sys.argv[1:4]
        fd = os.open(lock, os.O_RDWR | os.O_CREAT, 0o644)
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        os.set_inheritable(fd, True)
        print("ready", flush=True)
        deadline = time.monotonic() + 30
        while not pathlib.Path(trigger).exists() and time.monotonic() < deadline:
            time.sleep(0.01)
        pid = os.fork()
        if pid == 0:
            time.sleep(60)
            os._exit(0)
        pathlib.Path(pid_file).write_text(str(pid))
        time.sleep(60)
    """)
    parent = subprocess.Popen([sys.executable, "-c", parent_src, str(lock), str(fork_trigger), str(child_pid_file)],
                              stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    assert parent.stdout.readline().strip() == "ready"
    clock = tree.root / "clock-fork"
    clock.write_text("0")
    passes_file = tree.root / "passes"
    try:
        done = subprocess.run(
            ["bash", "-c", "set -u\n" + functions + f"""
eval "$(declare -f lock_holders | sed '1s/lock_holders/real_lock_holders/')"
lock_holders() {{
    local out
    out=$(real_lock_holders "$@") || return 1
    if [ ! -f "{passes_file}" ]; then
        touch "{passes_file}" "{fork_trigger}"
        for _ in $(seq 1 200); do
            [ -s "{child_pid_file}" ] && break
            command sleep 0.01
        done
    fi
    printf '%s\\n' "$out"
}}
seconds() {{ cat "{clock}"; }}
idle() {{ echo $(($(cat "{clock}") + 2)) > "{clock}"; command sleep 0.02; }}
wait_helpers {quoted} 1
"""], capture_output=True, text=True, timeout=30)
        assert done.returncode == 0, done.stdout + done.stderr
        assert child_pid_file.exists()
        child_pid = int(child_pid_file.read_text().strip())
        _until(lambda: not pathlib.Path(f"/proc/{child_pid}").exists() or _zombie(child_pid), "forked child dead")
        assert subprocess.run(["flock", "-n", str(lock), "true"], timeout=2).returncode == 0
    finally:
        if child_pid_file.exists():
            try:
                os.kill(int(child_pid_file.read_text().strip()), signal.SIGKILL)
            except OSError:
                pass
        if parent.poll() is None:
            parent.kill()
        parent.wait(timeout=WAIT_S)

    # Subcase B: real deployment_lifecycle.py run-start starts an inner bash holding ONLY control.lock,
    # plus a separate deployment_lifecycle.py --work-dir <work> helper holding neither lock.
    inner_pid_file = tree.root / "inner.pid"
    inner_ready = tree.root / "inner.ready"
    inner_go = tree.root / "inner.go"
    inner_launched = tree.root / "inner.launched"
    inner_cmd = (f'echo $$ > "{inner_pid_file}"; touch "{inner_ready}"; '
                 f'for _ in $(seq 1 3000); do [ -f "{inner_go}" ] && break; sleep 0.02; done; '
                 f'touch "{inner_launched}"')
    outer = subprocess.Popen(
        ["bash", "-c",
         'exec 8>"$1"; flock -n 8 || exit 1; '
         'exec "$2" "$3" --work-dir "$4" run-start -- bash -c "$5"',
         "outer", str(lock), sys.executable, str(tree.root / "tools/deploy/deployment_lifecycle.py"),
         str(tree.root), inner_cmd],
        stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    # Also a lock-free deployment_lifecycle.py --work-dir <work> helper process.
    worker_shim = tree.root / "shim" / "deployment_lifecycle.py"
    worker_shim.parent.mkdir(parents=True, exist_ok=True)
    worker_shim.write_text("import time; time.sleep(60)\n")
    lc_worker = subprocess.Popen([sys.executable, str(worker_shim), "--work-dir", str(tree.root), "worker", "launch"])
    clock2 = tree.root / "clock-inner"
    clock2.write_text("0")
    try:
        _until(inner_ready.exists, "inner deploy_local.sh to start under control.lock")
        inner_pid = int(inner_pid_file.read_text().strip())
        done = subprocess.run(
            ["bash", "-c", "set -u\n" + functions + f"""
seconds() {{ cat "{clock2}"; }}
idle() {{ echo $(($(cat "{clock2}") + 2)) > "{clock2}"; command sleep 0.02; }}
PASS=0 FAIL=0 MCP_PID= KEEP_RUN_DIR=1 CONFIRM_SECS=0 HELPER_SECS=1
RUN_DIR={tree.root.parent} FIRST={quoted} SECOND={tree.root.parent}/none
cleanup
"""], capture_output=True, text=True, timeout=30)
        assert done.returncode == 0, done.stdout + done.stderr
        # Inner bash holding only control.lock and the lock-free lifecycle worker must both be dead.
        assert not pathlib.Path(f"/proc/{inner_pid}").exists() or _zombie(inner_pid), "inner bash survived cleanup"
        assert lc_worker.poll() is not None or _zombie(lc_worker.pid), "lifecycle worker survived cleanup"
        inner_go.touch()
        time.sleep(0.1)
        assert not inner_launched.exists(), "inner helper reached launch step after cleanup"
        assert subprocess.run(["flock", "-n", str(lock), "true"], timeout=2).returncode == 0
        ctrl = tree.root / "monitor/lifecycle/control.lock"
        assert subprocess.run(["flock", "-n", str(ctrl), "true"], timeout=2).returncode == 0
    finally:
        inner_go.touch()
        if inner_pid_file.exists():
            try:
                os.kill(int(inner_pid_file.read_text().strip()), signal.SIGKILL)
            except OSError:
                pass
        for proc in (outer, lc_worker):
            if proc.poll() is None:
                proc.kill()
            proc.wait(timeout=WAIT_S)


def _link(path):
    try:
        return os.readlink(path)
    except OSError:
        return ""


def test_tools_without_an_install_tree_say_so(tmp_path):
    (tmp_path / "work").mkdir()
    for work_dir in (None, str(tmp_path / "work")):
        app = ChronologApp(FakeBackend(FakeCluster()), home=tmp_path, work_dir=work_dir, idle_close_s=0)
        listed = json.loads(_bounded(app.instance_list()))
        up = _bounded(_control(app, "up"))
        assert listed["verdict"] == up["verdict"] == "error"
        assert "--work-dir" in listed["message"] and listed["instances"] == []


@pytest.mark.skipif(importlib.util.find_spec("mcp") is None, reason="mcp is not installed")
def test_the_tools_are_callable_through_mcp(tree):
    from chronomcp.server import build_mcp

    _cluster, _backend, app = _app(tree)
    mcp = build_mcp(app)

    async def scenario():
        content = await mcp.call_tool("instance_control", {"action": "up", "name": "default", "create": True})
        await app.shutdown()
        return content

    content = _bounded(scenario())
    blocks = content[0] if isinstance(content, tuple) else content
    assert json.loads(blocks[0].text)["verdict"] == "ready"
