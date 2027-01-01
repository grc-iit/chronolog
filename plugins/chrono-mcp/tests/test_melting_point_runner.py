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
        async with streamable_http_client(url) as (read, write), ClientSession(read, write) as session:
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


class FakeClaimRecorder(FakeRecorder):
    def __init__(self):
        super().__init__()
        self.started_claims = []
        self.finished_claims = []
        self.released_claims = []
        self.next_answer = None
        self._claim_seq = 10

    def start_task(self, task_type, parameters, steps, holder, seconds, note="", after=0):
        self.started_claims.append({"type": task_type, "parameters": parameters, "steps": steps,
                                    "holder": holder, "seconds": seconds, "note": note, "after": after})
        step = steps["temperature_k"]
        used = int(round(parameters["temperature_k"] / step) * step)
        task = f"{task_type}/temperature_k={used}"
        if self.next_answer is not None:
            reply = self.next_answer(task, holder, note, after)
            if reply is not None:
                return reply
        self._claim_seq += 1
        return {"answer": "start", "status": 0, "task": task, "now": 10**12, "reason": "",
                "claim": {"number": self._claim_seq, "holder": holder, "note": note, "state": "held",
                          "until": 10**12 + seconds * 10**9, "result": None}}

    def finish_task(self, task, number, outcome, result=None, text="", error_type=""):
        self.finished_claims.append({"task": task, "number": number, "outcome": outcome,
                                     "result": result, "text": text, "error_type": error_type})
        return {"answer": "failed_before" if outcome == "failed" else "done", "status": 0, "task": task}

    def release_task(self, task, number):
        self.released_claims.append({"task": task, "number": number})
        return {"status": 0}


@pytest.fixture
def claim_recorder():
    return FakeClaimRecorder()


@pytest.fixture
def claimed_runs(claim_recorder, tmp_path):
    FakeSimulation.started = []
    runs = Runs("agent-a", 4, 100, None, claim_recorder, tmp_path, simulate=FakeSimulation, claims=True)
    yield runs
    runs.close()


def _sentence_count(text):
    return len([part for part in text.strip().split(".") if part.strip()])


def test_claims_start_and_finish_for_completed_stopped_and_failed(claimed_runs, claim_recorder, tmp_path):
    answer = claimed_runs.submit_run(1348)
    assert "refused" not in answer and answer["run"] == "agent-a-1"
    finish(claimed_runs)
    assert claim_recorder.started_claims[0] == {
        "type": "melt", "parameters": {"temperature_k": 1348}, "steps": {"temperature_k": 5},
        "holder": "agent-a", "seconds": 1800, "note": "agent-a-1", "after": 0}
    end_event = claim_recorder.records[-1]["event"]
    assert claim_recorder.finished_claims[0] == {
        "task": "melt/temperature_k=1350", "number": 11, "outcome": "done",
        "result": end_event, "text": "agent-a-1", "error_type": ""}
    [line] = saved(tmp_path)
    assert (line["task"], line["claim_number"]) == ("melt/temperature_k=1350", 11)

    claimed_runs.submit_run(1333)
    claimed_runs.stop_run("agent-a-2")
    assert claim_recorder.finished_claims[1]["outcome"] == "done"

    claimed_runs.submit_run(1111)
    finish(claimed_runs)
    assert claim_recorder.finished_claims[2]["outcome"] == "failed"
    assert claim_recorder.finished_claims[2]["error_type"] == "lammps_exit"
    assert not (tmp_path / "claim_errors.jsonl").exists()


@pytest.mark.parametrize("answer,claim,expected_holder", [
    ("held", {"number": 5, "holder": "agent-b", "note": "agent-b-1", "until": 10**12 + 900 * 10**9, "result": None},
     "agent-b"),
    ("done", {"number": 6, "holder": "agent-b", "note": "agent-b-1", "until": 0,
              "result": {"chronicle": "melting", "story": "run-agent-b-1", "time": "1", "client_id": "1", "index": "1"}},
     "agent-b"),
    ("failed_before", {"number": 7, "holder": "agent-c", "note": "agent-c-1", "until": 0,
                       "result": {"chronicle": "melting", "story": "run-agent-c-1", "time": "2", "client_id": "1",
                                  "index": "1"}}, "agent-c"),
    ("unknown", None, None),
])
def test_claim_refusal_reports_details_and_uses_no_budget_or_run_number(claimed_runs, claim_recorder, answer, claim,
                                                                       expected_holder):
    claim_recorder.next_answer = lambda task, holder, note, after: {
        "answer": answer, "status": -33, "task": task, "now": 10**12, "reason": "visor unreachable", "claim": claim}
    refused = claimed_runs.submit_run(1350)
    assert "refused" in refused and refused["reason"] == answer
    assert 1 <= _sentence_count(refused["refused"]) <= 4
    assert refused["holder"] == expected_holder
    assert refused["number"] == (claim["number"] if claim else None)
    assert refused["note"] == (claim["note"] if claim else None)
    assert refused["result"] == (claim["result"] if claim else None)
    assert "minutes_left" in refused
    if answer == "held":
        assert refused["minutes_left"] == 15.0
    assert claimed_runs.list_my_runs() == {"runs": [], "left": 4}
    # Next run still gets number 1.
    claim_recorder.next_answer = None
    assert claimed_runs.submit_run(1350)["run"] == "agent-a-1"
    finish(claimed_runs)


def test_after_starts_the_task_again(claimed_runs, claim_recorder, tmp_path):
    answer = claimed_runs.submit_run(1350, after=6)
    assert "refused" not in answer
    finish(claimed_runs)
    assert claim_recorder.started_claims[0]["after"] == 6
    assert saved(tmp_path)[0]["after"] == 6


def test_start_record_failure_releases_the_claim(claimed_runs, claim_recorder):
    claim_recorder.refuse = lambda kind, count: kind == "run.start"
    answer = claimed_runs.submit_run(1350)
    assert "refused" in answer
    assert claim_recorder.released_claims == [{"task": "melt/temperature_k=1350", "number": 11}]


def test_a_run_whose_thread_does_not_start_ends_as_failed(claimed_runs, claim_recorder, tmp_path, monkeypatch):
    def no_thread(self):
        raise RuntimeError("can't start new thread")
    with monkeypatch.context() as patched:
        patched.setattr(threading.Thread, "start", no_thread)
        answer = claimed_runs.submit_run(1350)
    assert answer["state"] == "failed" and answer["error"] == "start_error: can't start new thread"
    assert claim_recorder.records[-1]["attributes"] == {"run": "agent-a-1", "status": "failed",
                                                        "error.type": "start_error"}
    assert claim_recorder.finished_claims == [{
        "task": "melt/temperature_k=1350", "number": 11, "outcome": "failed",
        "result": claim_recorder.records[-1]["event"], "text": "agent-a-1", "error_type": "start_error"}]
    assert [line["state"] for line in saved(tmp_path)] == ["failed"]
    assert claimed_runs.stop_run("agent-a-1")["state"] == "failed"
    assert claimed_runs.submit_run(1400)["run"] == "agent-a-2"
    claimed_runs.close()


def test_a_run_is_shown_as_running_until_the_next_one_may_start(runs):
    shown, finished = [], runs.finished

    def watched(run, **fields):
        shown.append(runs.run_status("agent-a-1")["state"])
        finished(run, **fields)
    runs.finished = watched
    runs.submit_run(1300)
    finish(runs)
    assert shown == ["running"]


def test_tool_list_with_and_without_claims(tmp_path):
    from mcp import ClientSession
    from mcp.client.streamable_http import streamable_http_client

    package = tmp_path / "lammps"
    (package / "share/lammps/potentials").mkdir(parents=True)
    (package / "share/lammps/potentials/Cu_mishin1.eam.alloy").touch()
    (tmp_path / "lib").mkdir()
    (tmp_path / "lib/libmpi.so").touch()
    (package / "lmp").write_text("#!/bin/sh\nexit 0\n")
    (tmp_path / "python").write_text(FAKE_PYTHON.format(package=package, prefix=tmp_path))
    (tmp_path / "fake_recorder.py").write_text(FAKE_RECORDER)
    for program in (package / "lmp", tmp_path / "python"):
        program.chmod(0o755)

    def inspect_tools(with_claims):
        with socket.socket() as probe:
            probe.bind(("127.0.0.1", 0))
            port = probe.getsockname()[1]
        cmd = [sys.executable, "-m", "melting_point.runner", "--agent", "agent-a", "--budget", "4", "--seed", "1",
               "--port", str(port), "--lammps-python", str(tmp_path / "python"),
               "--directory", str(tmp_path / ("claims" if with_claims else "plain")),
               "--recorder-command", f"{sys.executable} {tmp_path}/fake_recorder.py {tmp_path}/w.jsonl"]
        if with_claims:
            cmd.append("--claims")
        process = subprocess.Popen(cmd, env=dict(os.environ, PYTHONPATH=str(DEMO), PYTHONDONTWRITEBYTECODE="1"))
        try:
            deadline = time.monotonic() + 15
            while True:
                try:
                    socket.create_connection(("127.0.0.1", port), 0.2).close()
                    break
                except OSError:
                    assert process.poll() is None and time.monotonic() < deadline
                    time.sleep(0.05)

            async def fetch():
                async with streamable_http_client(f"http://127.0.0.1:{port}/mcp") as (r, w), ClientSession(r, w) as s:
                    await s.initialize()
                    return (await s.list_tools()).tools
            return asyncio.run(asyncio.wait_for(fetch(), 15))
        finally:
            process.terminate()
            process.wait(timeout=10)

    plain = {tool.name: tool for tool in inspect_tools(False)}
    claimed = {tool.name: tool for tool in inspect_tools(True)}
    assert set(plain) == set(claimed)
    assert plain["submit_run"].description == (
        "Start one LAMMPS run of a copper box that is half solid and half liquid, held at one temperature.\n\n"
        "Allowed: temperature_k 1000 to 1700, timestep_fs 1 to 20, length_ps 2 to 200. One of your runs can be active at\n"
        "a time, and your number of runs is limited (see list_my_runs). A run of 100 ps takes about two minutes.\n"
        "The run writes to the ChronoLog story named in the answer: run.start, a run.sample every 2 ps, and run.end.\n"
        "A sample holds step, time_ps, temperature_k, energy_ev (potential energy of the box), volume_a3 and solid (share\n"
        "of atoms in solid surroundings). start_event is the event id of run.start; records can link to it.\n"
    )
    assert plain["submit_run"].input_schema == {
        "properties": {
            "temperature_k": {"title": "Temperature K", "type": "number"},
            "timestep_fs": {"default": 2, "title": "Timestep Fs", "type": "number"},
            "length_ps": {"default": 100, "title": "Length Ps", "type": "number"},
        },
        "required": ["temperature_k"],
        "title": "submit_runArguments",
        "type": "object",
    }
    assert "after" in claimed["submit_run"].input_schema["properties"]
    assert "after" in claimed["submit_run"].description
    assert not any("melt" in tool.description.lower() for tool in claimed.values())
    for name in ("run_status", "stop_run", "list_my_runs"):
        assert plain[name].description == claimed[name].description
        assert plain[name].input_schema == claimed[name].input_schema


def test_plain_submit_run_raw_docstring_matches_original():
    import ast
    tree = ast.parse((DEMO / "melting_point/runner.py").read_text(encoding="utf-8"))
    docs = [node.body[0].value.value for node in ast.walk(tree)
            if isinstance(node, ast.FunctionDef) and node.name == "submit_run"
            and isinstance(node.body[0], ast.Expr) and isinstance(node.body[0].value, ast.Constant)]
    expected = (
        "Start one LAMMPS run of a copper box that is half solid and half liquid, held at one temperature.\n\n"
        "        Allowed: temperature_k 1000 to 1700, timestep_fs 1 to 20, length_ps 2 to 200. One of your runs can be active at\n"
        "        a time, and your number of runs is limited (see list_my_runs). A run of 100 ps takes about two minutes.\n"
        "        The run writes to the ChronoLog story named in the answer: run.start, a run.sample every 2 ps, and run.end.\n"
        "        A sample holds step, time_ps, temperature_k, energy_ev (potential energy of the box), volume_a3 and solid (share\n"
        "        of atoms in solid surroundings). start_event is the event id of run.start; records can link to it.\n"
        "        "
    )
    assert docs == [expected]


def test_claim_errors_are_saved_for_driver_and_normal_refusals_are_not(claimed_runs, claim_recorder, tmp_path):
    # Normal refusals do not create claim_errors.jsonl.
    for normal in ("held", "already_yours", "done", "failed_before"):
        claim_recorder.next_answer = lambda task, holder, note, after, ans=normal: {
            "answer": ans, "status": -33, "task": task, "now": 10**12, "reason": "",
            "claim": {"number": 5, "holder": "agent-b", "note": "agent-b-1", "until": 0, "result": None}}
        assert "refused" in claimed_runs.submit_run(1350)
    assert not (tmp_path / "claim_errors.jsonl").exists()

    # Unknown and refused starts are saved.
    for bad in ("unknown", "refused"):
        claim_recorder.next_answer = lambda task, holder, note, after, ans=bad: {
            "answer": ans, "status": -1, "task": task, "now": 10**12, "reason": f"visor {ans}", "claim": None}
        assert "refused" in claimed_runs.submit_run(1350)

    # Failed finish (bad answer, and non-zero status on done) is saved.
    claim_recorder.next_answer = None
    real_finish = claim_recorder.finish_task
    claim_recorder.finish_task = lambda *a, **k: (
        real_finish(*a, **k) and {"answer": "unknown", "reason": "finish not confirmed"})
    claimed_runs.submit_run(1350)
    finish(claimed_runs)
    claim_recorder.finish_task = lambda *a, **k: (
        real_finish(*a, **k) and {"answer": "done", "status": -24, "reason": "finish status error"})
    claimed_runs.submit_run(1360)
    finish(claimed_runs)
    claim_recorder.finish_task = real_finish

    # Failed release (with error key, and visor refusal with non-zero status only) is saved.
    claim_recorder.refuse = lambda kind, count: kind == "run.start"
    claim_recorder.release_task = lambda task, number: {"status": -1, "error": "recorder gone"}
    claimed_runs.submit_run(1400)
    claim_recorder.release_task = lambda task, number: {"status": -36, "claim": None}
    claimed_runs.submit_run(1410)

    entries = [json.loads(line) for line in (tmp_path / "claim_errors.jsonl").read_text().splitlines()]
    assert [(e["asked"], e["answer"], e["reason"]) for e in entries] == [
        ("start", "unknown", "visor unknown"),
        ("start", "refused", "visor refused"),
        ("finish", "unknown", "finish not confirmed"),
        ("finish", "done", "finish status error"),
        ("release", "error", "recorder gone"),
        ("release", "status -36", "status -36"),
    ]
    assert all(e["run"] and e["temperature_k"] for e in entries)


def test_lost_run_end_still_finishes_claim_as_failed(claimed_runs, claim_recorder):
    claim_recorder.refuse = lambda kind, count: kind == "run.end"
    claimed_runs.submit_run(1350)
    finish(claimed_runs)
    assert claim_recorder.finished_claims == [{
        "task": "melt/temperature_k=1350", "number": 11, "outcome": "failed",
        "result": None, "text": "agent-a-1", "error_type": "record_error"}]


def test_ended_at_is_before_slow_finish_and_run_stays_active_until_answered(claim_recorder, tmp_path):
    finished_at = {}
    real_finish = claim_recorder.finish_task

    def slow_finish(*args, **kwargs):
        finished_at["before_finish"] = time.time_ns()
        time.sleep(0.3)
        return real_finish(*args, **kwargs)

    claim_recorder.finish_task = slow_finish
    runs = Runs("agent-a", 4, 100, None, claim_recorder, tmp_path, simulate=FakeSimulation, claims=True)
    try:
        runs.submit_run(1350)
        deadline = time.monotonic() + 5
        while "before_finish" not in finished_at:
            assert time.monotonic() < deadline
            time.sleep(0.005)
        assert runs.run_status("agent-a-1")["state"] == "running"
        assert "is still running" in runs.submit_run(1500)["refused"]
        finish(runs)
        [line] = saved(tmp_path)
        assert line["ended_at_ns"] <= finished_at["before_finish"]
    finally:
        runs.close()


def test_late_finish_answer_causes_no_false_overlap(tmp_path):
    from melting_point import check

    table, lock, numbers = {}, threading.Lock(), iter(range(100, 999))

    class SharedTableRecorder(FakeRecorder):
        def __init__(self, delay=0.0):
            super().__init__()
            self.delay = delay

        def start_task(self, task_type, parameters, steps, holder, seconds, note="", after=0):
            task = f"{task_type}/temperature_k={int(round(parameters['temperature_k'] / 5) * 5)}"
            with lock:
                current = table.get(task)
                if current and not (current["state"] in ("done", "failed") and after == current["number"]) and current["state"] != "released":
                    ans = {"held": "already_yours" if current["holder"] == holder else "held",
                           "done": "done", "failed": "failed_before"}[current["state"]]
                    return {"answer": ans, "task": task, "now": time.time_ns(), "reason": "", "claim": dict(current)}
                current = table[task] = {
                    "number": next(numbers), "holder": holder, "note": note, "state": "held",
                    "until": time.time_ns() + seconds * 10**9, "result": None}
                return {"answer": "start", "task": task, "now": time.time_ns(), "reason": "", "claim": dict(current)}

        def finish_task(self, task, number, outcome, result=None, text="", error_type=""):
            with lock:
                table[task].update(state=outcome, result=result)
            if self.delay:
                time.sleep(self.delay)
            return {"answer": "failed_before" if outcome == "failed" else "done", "status": 0}

    da, db = tmp_path / "a", tmp_path / "b"
    da.mkdir()
    db.mkdir()
    a = Runs("agent-a", 4, 100, None, SharedTableRecorder(delay=0.3), da, simulate=FakeSimulation, claims=True)
    b = Runs("agent-b", 4, 200, None, SharedTableRecorder(delay=0.0), db, simulate=FakeSimulation, claims=True)
    try:
        a.submit_run(1500)
        deadline = time.monotonic() + 5
        while table.get("melt/temperature_k=1500", {}).get("state") != "done":
            assert time.monotonic() < deadline
            time.sleep(0.002)
        first = b.submit_run(1500)
        assert first["reason"] == "done"
        second = b.submit_run(1500, after=first["number"])
        assert "run" in second
        finish(a)
        finish(b)
    finally:
        a.close()
        b.close()
    all_runs = sorted(saved(da) + saved(db), key=lambda r: r["started_at_ns"])
    view = type("V", (), {"runs": {r["run"]: r for r in all_runs}})
    assert check._check_claims(view, None) == []


def test_refusal_message_omits_holder_for_earlier_record_and_notes_gone_recorder(claimed_runs, claim_recorder):
    earlier = {"number": 130, "holder": "agent-c", "note": "from an earlier record",
               "result": {"story": "run-agent-a-1"}}
    for ans in ("done", "failed_before"):
        claim_recorder.next_answer = lambda task, holder, note, after, a=ans: {
            "answer": a, "status": -34, "task": task, "now": 10**12, "reason": "", "claim": earlier}
        refused = claimed_runs.submit_run(1350)
        assert refused["holder"] is None
        assert "agent-c" not in refused["refused"] and "run-agent-a-1" in refused["refused"] and "after=130" in refused["refused"]

    claim_recorder.next_answer = lambda task, holder, note, after: {
        "answer": "unknown", "status": -1, "task": task, "now": 10**12, "reason": "no answer", "recorder_gone": True}
    gone = claimed_runs.submit_run(1350)
    assert "try again later" not in gone["refused"]
    assert "no more runs" in gone["refused"]
    assert 1 <= _sentence_count(gone["refused"]) <= 4


def test_after_out_of_range_is_refused_without_claim_error(claimed_runs, claim_recorder, tmp_path):
    for bad in (-1, 2**64):
        refused = claimed_runs.submit_run(1350, after=bad)
        assert "refused" in refused and "reason" not in refused
    assert claim_recorder.started_claims == []
    assert not (tmp_path / "claim_errors.jsonl").exists()
    assert claimed_runs.list_my_runs() == {"runs": [], "left": 4}

    ok = claimed_runs.submit_run(1350, after=2**64 - 1)
    assert "refused" not in ok
    finish(claimed_runs)
    assert claim_recorder.started_claims[0]["after"] == 2**64 - 1


def test_finish_record_missing_saved_only_when_true_and_not_claim_error(claimed_runs, claim_recorder, tmp_path):
    real_finish = claim_recorder.finish_task
    claim_recorder.finish_task = lambda *a, **k: {**real_finish(*a, **k), "record_missing": True}
    claimed_runs.submit_run(1350)
    finish(claimed_runs)
    claim_recorder.finish_task = lambda *a, **k: {**real_finish(*a, **k), "record_missing": False}
    claimed_runs.submit_run(1360)
    finish(claimed_runs)

    first, second = saved(tmp_path)
    assert first.get("record_missing") is True
    assert "record_missing" not in second
    assert not (tmp_path / "claim_errors.jsonl").exists()
