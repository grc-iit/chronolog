"""Check the runs an agent of the melting point demo can start, with stand-ins for LAMMPS and the recorder."""

import asyncio
import json
import os
from pathlib import Path
import signal
import socket
import subprocess
import sys
import threading
import time

import pytest


DEMO = Path(__file__).resolve().parents[1] / "demo"
sys.path.insert(0, str(DEMO))

from melting_point.recorder import RecordError
from melting_point.runner import Runs


class FakeRecorder:
    def __init__(self):
        self.records = []
        self.refuse = lambda kind, count: False
        self.closed = False

    def append(self, story, kind, content, attributes, *, durable=False, last=False):
        count = 1 + sum(record["kind"] == kind for record in self.records)
        if self.refuse(kind, count):
            raise RecordError(f"{kind} of {story} was not written: status -20")
        event = {"chronicle": "melting", "story": story, "time": str(1000 + len(self.records)), "client_id": "42",
                 "index": str(len(self.records))}
        self.records.append({"story": story, "kind": kind, "content": content, "attributes": attributes,
                             "durable": durable, "last": last, "event": event})
        return event


class FakeSimulation:
    """Three samples, then the end; 1111 K dies after them and 1333 K goes on until it is stopped."""

    started = []

    def __init__(self, lammps, settings, directory):
        assert Path(directory).is_dir()
        self.settings = settings
        self.status, self.error_type, self.error = None, "", ""
        self.ended = threading.Event()
        FakeSimulation.started.append(self)

    def samples(self):
        for step in range(3):
            yield {"step": step * 1000, "time_ps": step * 2.0, "temperature_k": self.settings.temperature_k,
                   "energy_ev": -20000.0, "volume_a3": 76548.0, "solid": 0.5}
        if self.settings.temperature_k == 1333:
            assert self.ended.wait(10)
        if self.settings.temperature_k == 1111:
            self.status, self.error_type, self.error = "failed", "lammps_exit", "LAMMPS ended with status -9"
        else:
            self.status = "stopped" if self.ended.is_set() else "completed"

    def stop(self):
        self.ended.set()


@pytest.fixture
def recorder():
    return FakeRecorder()


@pytest.fixture
def runs(recorder, tmp_path):
    FakeSimulation.started = []
    runs = Runs("agent-a", 4, 100, None, recorder, tmp_path, simulate=FakeSimulation)
    yield runs
    runs.close()


def finish(runs):
    deadline = time.monotonic() + 5
    while any(run["state"] == "running" for run in runs.list_my_runs()["runs"]):
        assert time.monotonic() < deadline
        time.sleep(0.005)


def saved(tmp_path):
    return [json.loads(line) for line in (tmp_path / "runs.jsonl").read_text().splitlines()]


@pytest.mark.parametrize("arguments,reason", [
    ((999, 2, 100), "1000 to 1700 K"), ((1701, 2, 100), "1000 to 1700 K"), ((float("nan"), 2, 100), "1000 to 1700 K"),
    ((1300, 0.5, 100), "1 to 20 fs"), ((1300, 21, 100), "1 to 20 fs"), ((1300, 2, 201), "at most 200 ps"),
    ((1300, 2, 0), "at least 2")])
def test_limits(runs, arguments, reason):
    assert reason in runs.submit_run(*arguments)["refused"]


def test_the_limits_themselves_are_allowed(runs):
    for arguments in ((1000, 1, 2), (1700, 20, 200)):
        assert runs.submit_run(*arguments)["state"] == "running"
        finish(runs)


def test_records_of_one_run(runs, recorder):
    answer = runs.submit_run(1350)
    finish(runs)
    kinds = [(record["kind"], record["durable"]) for record in recorder.records]
    assert kinds == [("run.start", True)] + [("run.sample", False)] * 3 + [("run.end", True)]
    assert recorder.records[0]["attributes"] == {"run": "agent-a-1", "temperature_k": "1350", "timestep_fs": "2",
                                                 "requested_by": "agent-a"}
    assert recorder.records[1]["attributes"] == {"run": "agent-a-1"}
    assert recorder.records[1]["content"] == {"step": 0, "time_ps": 0.0, "temperature_k": 1350, "energy_ev": -20000.0,
                                              "volume_a3": 76548.0, "solid": 0.5}
    assert recorder.records[-1]["attributes"] == {"run": "agent-a-1", "status": "completed"}
    assert [record["last"] for record in recorder.records] == [False] * 4 + [True]
    assert {record["story"] for record in recorder.records} == {"run-agent-a-1"}
    assert answer["start_event"] == recorder.records[0]["event"]


def test_the_answer_and_the_saved_run(runs, recorder, tmp_path):
    before = time.time_ns()
    answer = runs.submit_run(1350.5, 5, 60)
    assert {key: answer[key] for key in ("run", "story", "temperature_k", "timestep_fs", "length_ps", "state", "error")
            } == {"run": "agent-a-1", "story": "run-agent-a-1", "temperature_k": 1350.5, "timestep_fs": 5,
                  "length_ps": 60, "state": "running", "error": ""}
    finish(runs)
    status = runs.run_status("agent-a-1")
    assert (status["state"], status["simulated_ps"]) == ("completed", 4.0)
    [line] = saved(tmp_path)
    assert {key: line[key] for key in status} == status
    assert (line["agent"], line["seed"], line["threads"]) == ("agent-a", 101, 4)
    assert before <= line["started_at_ns"] <= line["ended_at_ns"] <= time.time_ns()
    assert [sample["time_ps"] for sample in line["samples"]] == [0, 2, 4]
    assert [record["kind"] for record in line["records"]] == ["run.start"] + ["run.sample"] * 3 + ["run.end"]
    assert line["records"][0]["event"] == status["start_event"]


def test_the_driver_can_see_the_active_run(runs, tmp_path):
    runs.submit_run(1333)
    deadline = time.monotonic() + 5
    while not (tmp_path / "active.json").exists() or json.loads(
            (tmp_path / "active.json").read_text()) != {"run": "agent-a-1", "samples": 3}:
        assert time.monotonic() < deadline
        time.sleep(0.005)
    runs.stop_run("agent-a-1")
    assert not (tmp_path / "active.json").exists()


def test_each_run_has_its_own_seed(runs):
    for _ in range(2):
        runs.submit_run(1300)
        finish(runs)
    assert [simulation.settings.seed for simulation in FakeSimulation.started] == [101, 102]


def test_one_active_run_and_the_budget(runs):
    runs.submit_run(1333)
    assert "agent-a-1 is still running" in runs.submit_run(1300)["refused"]
    runs.stop_run("agent-a-1")
    for _ in range(3):
        assert "refused" not in runs.submit_run(1300)
        finish(runs)
    assert "4 runs" in runs.submit_run(1300)["refused"]
    assert runs.list_my_runs()["left"] == 0 and len(runs.list_my_runs()["runs"]) == 4


def test_refused_attempts_do_not_use_the_budget(runs):
    runs.submit_run(1300, 2, 500)
    assert runs.list_my_runs() == {"runs": [], "left": 4}


def test_no_run_without_its_start_record(runs, recorder, tmp_path):
    recorder.refuse = lambda kind, count: kind == "run.start"
    assert "run.start of run-agent-a-1 was not written" in runs.submit_run(1300)["refused"]
    assert FakeSimulation.started == [] and not (tmp_path / "runs.jsonl").exists()
    [refused] = map(json.loads, (tmp_path / "refused.jsonl").read_text().splitlines())
    assert refused["run"] == "agent-a-1" and refused["error"].startswith("run.start of run-agent-a-1 was not written")
    recorder.refuse = lambda kind, count: False
    assert runs.submit_run(1300)["run"] == "agent-a-2"


def test_a_run_that_cannot_be_recorded_is_stopped(runs, recorder, tmp_path):
    recorder.refuse = lambda kind, count: kind == "run.sample" and count == 2
    runs.submit_run(1333)
    finish(runs)
    assert FakeSimulation.started[0].ended.is_set()
    status = runs.run_status("agent-a-1")
    assert status["state"] == "failed" and status["error"].startswith("record_error: run.sample")
    assert recorder.records[-1]["attributes"] == {"run": "agent-a-1", "status": "failed", "error.type": "record_error"}
    assert "error" in saved(tmp_path)[0]["records"][2]


def test_a_missing_end_record_is_reported(runs, recorder):
    recorder.refuse = lambda kind, count: kind == "run.end"
    runs.submit_run(1300)
    finish(runs)
    status = runs.run_status("agent-a-1")
    assert status["state"] == "failed" and status["error"].startswith("record_error: run.end")


def test_a_failed_run_has_an_error_type(runs, recorder):
    runs.submit_run(1111)
    finish(runs)
    assert recorder.records[-1]["attributes"] == {"run": "agent-a-1", "status": "failed", "error.type": "lammps_exit"}
    assert recorder.records[-1]["content"]["error"] == "LAMMPS ended with status -9"
    assert runs.run_status("agent-a-1")["error"] == "lammps_exit: LAMMPS ended with status -9"


def test_a_simulation_that_does_not_start_ends_as_failed(recorder, tmp_path):
    def broken(*_):
        raise OSError("no such program")
    runs = Runs("agent-a", 4, 100, None, recorder, tmp_path, simulate=broken)
    runs.submit_run(1300)
    finish(runs)
    assert recorder.records[-1]["attributes"] == {"run": "agent-a-1", "status": "failed", "error.type": "start_error"}


def test_stopping(runs, recorder):
    runs.submit_run(1333)
    assert runs.stop_run("agent-a-1")["state"] == "stopped"
    assert recorder.records[-1]["attributes"] == {"run": "agent-a-1", "status": "stopped"}
    assert runs.stop_run("agent-a-1")["state"] == "stopped"
    for unknown in (runs.stop_run, runs.run_status):
        assert "not one of your runs" in unknown("agent-b-1")["refused"]


def test_close_ends_the_active_run_and_refuses_new_ones(runs, recorder):
    runs.submit_run(1333)
    runs.close()
    assert recorder.records[-1]["attributes"]["status"] == "stopped"
    assert "refused" in runs.submit_run(1300)


FAKE_PYTHON = """#!/bin/sh
echo '["{package}", "{prefix}", "fake"]'
"""
FAKE_RECORDER = """
import json, sys
for number, line in enumerate(sys.stdin):
    with open(sys.argv[1], "a") as out:
        out.write(line)
    print(json.dumps({"event": {"chronicle": "melting", "story": json.loads(line)["story"], "time": str(number),
                                "client_id": "1", "index": "0"}}), flush=True)
"""


@pytest.fixture
def runner_process(tmp_path):
    package = tmp_path / "lammps"
    (package / "share/lammps/potentials").mkdir(parents=True)
    (package / "share/lammps/potentials/Cu_mishin1.eam.alloy").touch()
    (tmp_path / "lib").mkdir()
    (tmp_path / "lib/libmpi.so").touch()
    (package / "lmp").write_text('#!/bin/sh\necho $$ > lammps.pid\necho "Step Temp PotEng Volume c_f"\n'
                                 'echo "0 1300 -20000 76548 0.5"\nexec sleep 60\n')
    (tmp_path / "python").write_text(FAKE_PYTHON.format(package=package, prefix=tmp_path))
    (tmp_path / "fake_recorder.py").write_text(FAKE_RECORDER)
    for program in (package / "lmp", tmp_path / "python"):
        program.chmod(0o755)
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        port = probe.getsockname()[1]
    process = subprocess.Popen(
        [sys.executable, "-m", "melting_point.runner", "--agent", "agent-a", "--budget", "4", "--seed", "1",
         "--port", str(port), "--lammps-python", str(tmp_path / "python"), "--directory", str(tmp_path / "out"),
         "--recorder-command", f"{sys.executable} {tmp_path}/fake_recorder.py {tmp_path}/written.jsonl"],
        env=dict(os.environ, PYTHONPATH=str(DEMO), PYTHONDONTWRITEBYTECODE="1"))
    deadline = time.monotonic() + 15
    while True:
        try:
            socket.create_connection(("127.0.0.1", port), 0.2).close()
            break
        except OSError:
            assert process.poll() is None and time.monotonic() < deadline
            time.sleep(0.05)
    yield process, f"http://127.0.0.1:{port}/mcp"
    process.kill()
    process.wait()


def test_tools_over_http_and_sigterm(runner_process, tmp_path):
    from mcp import ClientSession
    from mcp.client.streamable_http import streamable_http_client
    process, url = runner_process

    async def use():
        async with streamable_http_client(url) as (read, write, _), ClientSession(read, write) as session:
            await session.initialize()
            tools = (await session.list_tools()).tools
            answer = await session.call_tool("submit_run", {"temperature_k": 1300})
            pid_file = tmp_path / "out/agent-a-1/lammps.pid"
            while not (pid_file.exists() and pid_file.read_text().strip()):
                await asyncio.sleep(0.02)
            # The session stays open, as an agent's does when the driver ends the runner.
            process.send_signal(signal.SIGTERM)
            code = await asyncio.to_thread(process.wait, 10)
            return tools, json.loads(answer.content[0].text), int(pid_file.read_text()), code

    tools, answer, lammps, code = asyncio.run(asyncio.wait_for(use(), 20))
    assert sorted(tool.name for tool in tools) == ["list_my_runs", "run_status", "stop_run", "submit_run"]
    assert not any("melt" in tool.description.lower() for tool in tools)
    assert answer["state"] == "running" and answer["start_event"]["time"] == "0"
    assert code == 0
    with pytest.raises(ProcessLookupError):
        os.kill(lammps, 0)
    written = [json.loads(line) for line in (tmp_path / "written.jsonl").read_text().splitlines()]
    assert written[-1]["attributes"] == {"run": "agent-a-1", "status": "stopped"}
    assert saved(tmp_path / "out")[0]["state"] == "stopped"
