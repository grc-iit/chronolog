"""Check the melting point demo with ChronoLog in containers.

A stand-in for the docker command runs each command on this host. Like docker, it does not pass a signal on: when the
client ends, the program in the container goes on.
"""

import json
import os
from pathlib import Path
import subprocess
import sys

import pytest


HERE = Path(__file__).resolve().parent
sys.path[:0] = [str(HERE.parent / "demo"), str(HERE)]

from failure_memory import distributed as base
from melting_point import demo, distributed, recorder
from melting_point_fakes import FAKE_SERVER, FakeSessions
from test_failure_memory_distributed import cluster  # noqa: F401


DOCKER = f"""#!{sys.executable}
import json, os, signal, subprocess, sys
arguments = sys.argv[1:]
assert arguments.pop(0) == "exec"
while arguments[0].startswith("--"):
    if arguments.pop(0) == "--user":
        assert arguments.pop(0) == "grc-iit"
container = arguments.pop(0).removeprefix("chronolog-")
with open(os.environ["ASKED"], "a") as log:
    log.write(json.dumps([container, *arguments]) + "\\n")
signal.signal(signal.SIGTERM, lambda *_: os._exit(143))
sys.exit(subprocess.Popen(arguments, env=dict(os.environ, CONTAINER=container), start_new_session=True).wait())
"""


@pytest.fixture
def place(cluster, tmp_path, monkeypatch):  # noqa: F811
    commands = Path(os.environ["PATH"].split(os.pathsep)[0])
    (commands / "docker").write_text(DOCKER)
    for name in ("bin/chronolog-mcp", "venv/bin/python"):
        program = Path(cluster.install, name)
        program.parent.mkdir(parents=True)
        program.write_text(FAKE_SERVER)
        program.chmod(0o700)
    monkeypatch.setenv("STARTED", str(tmp_path / "started.jsonl"))
    monkeypatch.setenv("ASKED", str(tmp_path / "asked.jsonl"))
    monkeypatch.setattr(demo, "POLL_SECONDS", 0.01)
    Path(cluster.run).mkdir()
    return distributed.Containers(cluster, Path(cluster.install, "venv/bin/python"),
                                  dict.fromkeys(("c1", "c4", "c5", "c7"), "127.0.0.1"))


def rows(path):
    return [json.loads(line) for line in path.read_text().splitlines()]


def value(row, name):
    return row["arguments"][row["arguments"].index(name) + 1]


def gone(pid):
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return True
    return Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()[0] == "Z"


def test_the_servers_run_in_their_containers_and_end_there(place, cluster, tmp_path, monkeypatch):  # noqa: F811
    monkeypatch.setattr(demo, "stored_records", lambda stack, chronicles, work: [])
    work = tmp_path / "campaign"
    work.mkdir()
    active, sessions = work / "agent-b/active.json", FakeSessions(None)

    def on_poll(made, name):
        if name == "agent-b-session-1":
            made.findings.add(name)
            active.write_text(json.dumps({"run": "agent-b-2", "samples": 3}))
        elif "agent-b-session-2" in made.left:
            made.left[name] = 1

    sessions.on_poll = on_poll
    made = demo.run_campaign(sessions, place, Path("/lammps/python"), work, arm="shared", seed=1, interrupt=True,
                             audit=True, timeout=30)
    assert (made["technical"], made["unfinished"]) == ([], []) and made["interrupted"]
    started = rows(tmp_path / "started.jsonl")
    servers = [row for row in started if "--transport" in row["arguments"]]
    runners = [row for row in started if "melting_point.runner" in row["arguments"]]
    assert sorted((row["environment"]["CONTAINER"], value(row, "--identity") if "--identity" in row["arguments"]
                   else "auditor") for row in servers) == [
        ("c1", "agent-c"), ("c4", "agent-a"), ("c5", "agent-b"), ("c5", "agent-b"), ("c7", "auditor")]
    for row in servers:
        assert value(row, "--host") == "0.0.0.0"
        assert value(row, "--allowed-host") == f"127.0.0.1:{value(row, '--port')}"
        assert cluster.run in value(row, "--client-conf")  # by this Cluster.clear finds the server
    homes = [row["environment"]["CHRONOLOG_HOME"] for row in servers]
    assert len(set(homes)) == 4 and all(home.startswith(f"{cluster.local}/") for home in homes)
    assert len(runners) == 3 and not any("CONTAINER" in row["environment"] for row in runners)
    assert all(gone(row["pid"]) for row in started)
    assert cluster.servers() == {"agent-a": {"c4"}, "agent-b": {"c5"}, "agent-c": {"c1"}, "auditor": {"c7"}}


def test_a_server_that_cannot_start_is_an_error(place, tmp_path):
    Path(place.cluster.install, "bin/chronolog-mcp").write_text("#!/bin/sh\necho no conf >&2\nexit 3\n")
    with pytest.raises(RuntimeError, match="(?s)chronolog-mcp of agent-a ended with status 3.*no conf"):
        demo.run_campaign(FakeSessions(), place, Path("/x"), tmp_path, arm="shared", seed=1, interrupt=False,
                          audit=False)


def test_the_recorder_runs_beside_the_visor_from_a_copy_in_the_run(place, cluster, tmp_path):  # noqa: F811
    place.prepare()
    command = place.recorder("melting-1")
    script = Path(cluster.run, "recorder.py")
    assert script.read_text() == Path(recorder.__file__).read_text()
    Path(cluster.install, "venv/bin/python").write_text('#!/bin/sh\nprintf "%s\\n" "$CONTAINER" "$LD_LIBRARY_PATH" '
                                                        '"$PYTHONPATH" "$@"\ncat\n')
    done = subprocess.run(command, input="a record", capture_output=True, text=True, timeout=10)
    library = f"{cluster.install}/lib"
    assert done.stdout.splitlines() == [
        "c1", library, library, str(script), "--client-conf",
        f"{cluster.run}/conf/default-chrono-client-conf.json", "--chronicle", "melting-1", "a record"]


def test_the_reader_runs_where_no_agents_server_ran(place, cluster, tmp_path):  # noqa: F811
    command, env = place.reader("melting-1", tmp_path)
    assert command[:command.index("chronolog-c7") + 1][:2] == ["docker", "exec"] and "--interactive" in command
    assert command[command.index("--transport") + 1] == "stdio"
    assert command[command.index("--chronicle") + 1] == "melting-1" and "--identity" not in command
    assert cluster.run in " ".join(command) and env["PATH"] == os.environ["PATH"]


def test_the_checkout_and_the_host_need_nothing_but_a_python(monkeypatch, tmp_path, capsys):
    monkeypatch.delenv("WORK_DIR", raising=False)
    monkeypatch.setattr(demo, "find_lammps", lambda python: None)
    monkeypatch.setattr(base, "deployment", lambda *_: pytest.fail("the cluster was used without a Python"))
    assert distributed.main(["--lammps-python", "/x", "--python", str(tmp_path / "none")]) == 1
    assert f"{tmp_path / 'none'} is missing" in capsys.readouterr().err
