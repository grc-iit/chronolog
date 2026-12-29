"""Check the one-host demo without running ChronoLog daemons."""

import contextlib
import fcntl
import json
import os
from pathlib import Path
import shlex
import signal
import subprocess
import sys
import time
from types import SimpleNamespace

import pytest


DEMO = Path(__file__).resolve().parents[1] / "demo"
sys.path.insert(0, str(DEMO))

from failure_memory import background, demo, loader


def run_line(arm, seed, repeated=2, wrong=0, early=False):
    def agent(label):
        return {
            "known_failures_repeated": repeated if label != "A" else 0,
            "submissions_until_success": {f"job-{label}": 2 if not early else None},
            "input_tokens": 10,
            "output_tokens": 3,
            "tool_result_bytes": 20,
            "cut_replies": 2 if label == "B" else 0,
            "jobs_completed": 0 if early else 1,
            "last_job_completed_turn": None if early else 3,
            "end_reason": "output_limit" if early else "jobs_completed",
        }

    return json.dumps({
        "arm": arm, "seed": seed, "wrong_complete_answers": wrong, "end_reason": "agents_ended",
        "agents": {name: agent(name) for name in "ABC"},
    })


@pytest.mark.parametrize(
    "search_repeated,wrong,early,expected",
    [(1, 0, False, "Met."), (2, 0, False, "Not met. Recall alone did as well as search."),
     (1, 1, False, "Not met."), (1, 0, True, "A=output_limit, B=output_limit, C=output_limit")],
)
def test_table_from_run_lines(search_repeated, wrong, early, expected):
    lines = [run_line("search", 0, search_repeated, wrong, early), run_line("no-search", 0),
             run_line("search", 1, search_repeated + 1), run_line("no-search", 1, 3)]
    table = demo.format_table(lines)
    assert "simulated scheduler and simulated records" in table
    assert "model input tokens" in table
    assert "tool-result bytes" in table
    assert "cut replies" in table
    header = next(line for line in table.splitlines() if line.startswith("| Arm "))
    cut_column = header.split("|").index(" cut replies ")
    run_rows = [line for line in table.splitlines() if line.startswith("|") and ", seed " in line]
    assert len(run_rows) == 4
    assert all(line.split("|")[cut_column].strip() == "2" for line in run_rows)
    assert expected in table
    assert "5 [4–6]" in table
    if early:
        assert "A=output_limit ×1" in table
    if wrong:
        assert "0.5 [0–1]" in table
        assert "1 wrong complete answer" in table


def test_loader_halves_partition_the_records_evenly():
    first, second = loader.halves(42, 2000)
    assert first + second == list(background.records(42))
    assert len(first) == len(second) == 1001


def test_loader_halves_include_the_same_stories():
    first, second = loader.halves(42, 2000)
    assert {row["story"] for row in first} == {row["story"] for row in second}


def test_first_loader_half_includes_a_failure():
    first, _ = loader.halves(42, 2000)
    assert any(row["kind"] == "failure" for row in first)


def test_run_plan_alternates_arm_order():
    plan = list(demo.run_plan(2, 42))
    assert [row[:2] for row in plan] == [("search", 42), ("no-search", 42), ("no-search", 43), ("search", 43)]


def test_run_plan_gives_each_trial_its_own_chronicle():
    plan = list(demo.run_plan(2, 42))
    assert len({row[2] for row in plan}) == 4
    assert {row[2] for row in plan}.isdisjoint(row[2] for row in demo.run_plan(2, 42))


class Writer:
    timeout = 1

    def __init__(self, story, seen, refuse):
        self.story, self.seen, self.refuse = story, seen, refuse

    def call(self, tool, **args):
        if tool == "context_open":
            assert args == {"name": self.story, "create": True}
            return {"verdict": "open", "session_handle": self.story}
        raise AssertionError(tool)

    def begin(self, tool, **args):
        assert tool == "context_remember"
        assert args["session_handle"] == self.story
        operation = args["operation_id"]
        receipt = {"story": self.story, "time": "1", "client_id": "2", "index": str(len(self.seen))}
        self.seen.append((operation, args["links"]))
        return operation, receipt

    def finish(self, request, tool, deadline):
        operation, receipt = request
        return {"original_ack_received": operation != self.refuse, "receipt": receipt,
                "stored": "unknown" if operation == self.refuse else "durable"}


@pytest.mark.parametrize("refuse", [False, True])
def test_loader_logs_acknowledgements_and_resolves_links(tmp_path, refuse):
    rows = list(background.records(42, 12))
    boundary = next(i for i, row in enumerate(rows) if row.get('replaces_operation_id'))
    first, second = rows[:boundary], rows[boundary:]
    chronicle = "example"
    path = tmp_path / "receipts.jsonl"
    old = "sim-plankton-memory-old"
    new = "sim-plankton-memory-new"
    calls = []

    def writer(story, identity):
        assert identity == "sim-notes-" + story
        return contextlib.nullcontext(Writer(story, calls, new if refuse else None))

    loader.load(first, chronicle, path, writer)
    if refuse:
        with pytest.raises(RuntimeError, match=f"{new}.*unknown"):
            loader.load(second, chronicle, path, writer)
    else:
        loader.load(second, chronicle, path, writer)
    rows = {row["record"]["operation_id"]: row for row in map(json.loads, path.read_text().splitlines())}
    assert all(row["acknowledged_at_ns"] > 0 and row["record"]["chronicle"] == chronicle for row in rows.values())
    replaces = {"type": "replaces", "event_id": {**rows[old]["receipt"], "chronicle": chronicle}}
    assert (new, [replaces]) in calls
    if refuse:
        assert new not in rows
    else:
        assert len(rows) == len(first + second)
        assert rows[new]["record"]["links"] == [replaces]
        assert rows[new]["record"]["actor"] == 'agent-context/v1:["sim-notes-run-notes","self"]'


@pytest.mark.parametrize("outcome,code", [
    ("success", 0), ("error", 1), ("interrupt", 130), ("bad-reply", 1), ("cut-reply", 1), ("cut-with-call", 0),
])
def test_spawned_llama_exits(tmp_path, outcome, code):
    stand_in = tmp_path / "llama-stand-in"
    model_pid = tmp_path / "model.pid"
    ready = tmp_path / "ready"
    stand_in.write_text(
        f"#!{sys.executable}\n"
        "from http.server import BaseHTTPRequestHandler, HTTPServer\n"
        "import json, os, sys\n"
        "from pathlib import Path\n"
        "assert sys.argv[1] == '-m' and sys.argv[3:5] == ['--host', '127.0.0.1']\n"
        "assert sys.argv[7:] == ['--jinja', '-c', '65536', '--alias', 'quoted name']\n"
        "Path(os.environ['MODEL_PID']).write_text(str(os.getpid()))\n"
        "class Handler(BaseHTTPRequestHandler):\n"
        "    def do_GET(self):\n"
        "        assert self.path == '/health'\n"
        "        self.send_response(200)\n"
        "        self.end_headers()\n"
        "    def do_POST(self):\n"
        "        assert self.path == '/v1/chat/completions' and not self.headers.get('Authorization')\n"
        "        request = json.loads(self.rfile.read(int(self.headers['Content-Length'])))\n"
        "        assert request['max_tokens'] == 333\n"
        "        name = request['tools'][0]['function']['name']\n"
        "        message = {'content': 'tool template is disabled', 'role': 'assistant'}\n"
        "        cut = request['max_tokens'] < 225 or os.environ['OUTCOME'].startswith('cut-')\n"
        "        if os.environ['OUTCOME'] == 'cut-with-call' or (not cut and os.environ['OUTCOME'] != 'bad-reply'):\n"
        "            message['tool_calls'] = [{'id': '1', 'type': 'function',\n"
        "                'function': {'name': name, 'arguments': '{\"ready\": true}'}}]\n"
        "        self.send_response(200)\n"
        "        self.end_headers()\n"
        "        reason = 'length' if cut else 'stop'\n"
        "        self.wfile.write(json.dumps({'choices': [{'message': message, 'finish_reason': reason}]}).encode())\n"
        "HTTPServer(('127.0.0.1', int(sys.argv[6])), Handler).serve_forever()\n"
    )
    stand_in.chmod(0o700)
    wrapper = tmp_path / "llama-wrapper"
    wrapper.write_text(f"#!/bin/bash\n{shlex.quote(str(stand_in))} \"$@\"\necho done\n")
    wrapper.chmod(0o700)
    install = tmp_path / "install"
    for needed in ("bin/chronolog-mcp", "venv/bin/python"):
        path = install / needed
        path.parent.mkdir(parents=True)
        path.touch(mode=0o700)
    harness = """
from contextlib import nullcontext
from pathlib import Path
import json
import sys
import time
from failure_memory import demo

def trial(_args, _stack, _work, url, arm, seed, _chronicle):
    assert url.startswith('http://127.0.0.1:')
    Path(sys.argv[2]).touch()
    if sys.argv[3] == 'error':
        raise RuntimeError('test error')
    if sys.argv[3] == 'interrupt':
        while True:
            time.sleep(0.05)
            demo.check_interrupt()
    agent = {"known_failures_repeated": 1, "jobs_completed": 3, "submissions_until_success": {"job": 1},
             "input_tokens": 0, "output_tokens": 0, "tool_result_bytes": 0, "cut_replies": 0,
             "end_reason": "jobs_completed", "last_job_completed_turn": 1}
    return json.dumps({"arm": arm, "seed": seed, "agents": dict.fromkeys("ABC", agent),
                       "wrong_complete_answers": 0, "end_reason": "agents_ended"})

demo.daemon_lock = nullcontext
demo.deployment = lambda *_: nullcontext()
demo.run_trial = trial
sys.exit(demo.main(["--serve", "stand-in.gguf", "--llama-server", sys.argv[1], "--runs", "1",
                    "--llama-args=--jinja -c 65536 --alias 'quoted name'", "--load-timeout", "10",
                    "--max-tokens", "333", "--keep", sys.argv[4]]))
"""
    env = dict(os.environ, PYTHONPATH=str(DEMO), WORK_DIR=str(install), MODEL_PID=str(model_pid), OUTCOME=outcome)
    with subprocess.Popen(
        [sys.executable, "-c", harness, str(wrapper), str(ready), outcome, str(tmp_path / "saved")],
        env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
    ) as parent:
        deadline = time.monotonic() + 10
        try:
            while not ready.is_file() and parent.poll() is None and time.monotonic() < deadline:
                time.sleep(0.02)
            if outcome == "interrupt" and ready.is_file():
                parent.send_signal(signal.SIGINT)
            output, _ = parent.communicate(timeout=10)
            assert ready.is_file() == (outcome not in ("bad-reply", "cut-reply")), output
            assert parent.returncode == code, output
            if outcome == "bad-reply":
                assert "tool template is disabled" in output
            if outcome in ("cut-reply", "cut-with-call"):
                assert "preflight reply was cut off" in output
            log, = (tmp_path / "saved").glob("*/model.log")
            assert "POST /v1/chat/completions" in log.read_text()
            proc_stat = Path(f"/proc/{model_pid.read_text()}/stat")
            with contextlib.suppress(FileNotFoundError):
                assert proc_stat.read_text().rsplit(")", 1)[1].split()[0] == "Z"
        finally:
            if parent.poll() is None:
                parent.send_signal(signal.SIGINT)


def test_a_log_that_cannot_be_saved_does_not_hide_the_error(tmp_path, monkeypatch):
    """The work directory survives DaemonsLeft only if that is the error that arrives."""
    monkeypatch.setattr(demo, "scripted_model", lambda _: contextlib.nullcontext(("http://scripted/v1", None)))
    args = SimpleNamespace(serve=None, model_url=None)
    (tmp_path / "model.log").write_text("last words")
    with pytest.raises(demo.DaemonsLeft), demo.started_model(args, tmp_path, tmp_path / "full"):
        raise demo.DaemonsLeft("still there")
    with pytest.raises(FileNotFoundError), demo.started_model(args, tmp_path, tmp_path / "full"):
        pass


def test_scripted_model_reads_before_submitting_and_uses_the_returned_fix():
    from failure_memory.scripted_model import JOBS, next_calls

    jobs = JOBS["B"]
    messages = [{"role": "system", "content": ""}, {"role": "user", "content": json.dumps(jobs)}]
    request = {"messages": messages, "tools": [{"function": {"name": "context_search"}}]}
    reads = next_calls(request)
    assert [name for name, _ in reads] == ["context_search"]

    def answer(name, arguments, result):
        call_id = str(len(messages))
        messages.extend([
            {"role": "assistant", "tool_calls": [
                {"id": call_id, "function": {"name": name, "arguments": json.dumps(arguments)}},
            ]},
            {"role": "tool", "tool_call_id": call_id, "content": json.dumps(result)},
        ])

    def event(fix):
        return {"kind": "failure", "attributes": {"app": "plankton", "partition": "standard", "fix": fix}}

    answer("context_search", reads[0][1], {"events": [event("--mem=64G"), event("--mem=48G")]})
    assert next_calls(request) == [("submit_job", dict(jobs[0], memory_gb=64))]

    del messages[2:]
    request["tools"] = []
    opens = next_calls(request)
    assert {args["name"] for _, args in opens} == set(background.TOPICS)
    for name, args in opens:
        answer(name, args, {"verdict": "open", "session_handle": args["name"]})
    for name, args in next_calls(request):
        assert name == "context_latest"
        answer(name, args, {"events": [event("--mem=48G"), event("--mem=64G")]})
    for name, args in next_calls(request):
        assert name == "context_close"
        answer(name, args, {"verdict": "closed"})
    assert next_calls(request) == [("submit_job", dict(jobs[0], memory_gb=64))]


def test_deployment_requires_pidfd_before_creating_files(tmp_path, monkeypatch):
    monkeypatch.delattr(os, "pidfd_open", raising=False)
    work = tmp_path / "deployment"
    with pytest.raises(RuntimeError, match="pidfd"):
        with demo.deployment(tmp_path / "install", work):
            pytest.fail("deployment started without PID-safe cleanup")
    assert not work.exists()


@pytest.mark.parametrize("reason", [
    "model_error", "model_timeout", "server_error", "tool_timeout", "scheduler_error", "between_error", "missing",
])
def test_technical_ending_excludes_both_arms(reason):
    rows = [run_line(arm, seed, repeated=int(arm == "no-search"))
            for seed in range(5) for arm in demo.ARMS]
    row = json.loads(rows[-1])
    if reason == "between_error":
        row["end_reason"] = reason
    elif reason == "missing":
        del row["agents"]["B"]
    else:
        row["agents"]["A"]["end_reason"] = reason
    rows[-1] = json.dumps(row)
    table = demo.format_table(rows)
    assert "Not decided." in table
    assert "4 counted pairs" in table and "1 pair left out" in table
    assert reason in table
    assert "Recall alone did" not in table


@pytest.mark.parametrize("reason", ["stopped_early", "turn_limit", "token_limit", "output_limit"])
def test_model_ending_still_counts(reason):
    row = json.loads(run_line("search", 1, repeated=0))
    row["agents"]["B"]["end_reason"] = reason
    table = demo.format_table([json.dumps(row), run_line("no-search", 1)])
    assert "Met." in table
    assert "1 counted pair" in table and "rule asks for five" in table


@pytest.mark.parametrize("case,expected", [
    ("unpaired", "Not decided."), ("wrong-and-unpaired", "Not met."),
    ("fewer-jobs-search", "Not decided."), ("fewer-jobs-recall", "Not decided."),
    ("recall-better", "Not met. Recall alone did better than search."),
    ("tie", "Not met. Recall alone did as well as search."),
])
def test_comparison(case, expected):
    search = json.loads(run_line("search", 1, repeated=1))
    recall = json.loads(run_line("no-search", 1, repeated=2))
    if case in ("unpaired", "wrong-and-unpaired"):
        recall["seed"] = 2
        if case == "wrong-and-unpaired":
            recall["wrong_complete_answers"] = 3
    if case in ("fewer-jobs-search", "fewer-jobs-recall", "recall-better", "tie"):
        if case == "tie":
            for agent in search["agents"].values():
                agent["known_failures_repeated"] = 2
        if case in ("fewer-jobs-recall", "recall-better"):
            for agent in recall["agents"].values():
                agent["known_failures_repeated"] = 0
        if case.startswith("fewer-jobs"):
            target = search if case.endswith("search") else recall
            target["agents"]["B"]["jobs_completed"] = 0
            target["agents"]["B"]["end_reason"] = "turn_limit"
    table = demo.format_table(map(json.dumps, [search, recall]))
    assert expected in table
    if case == "wrong-and-unpaired":
        assert "3 wrong complete answers" in table and "no-search, seed 2" in table
        assert "comparison is not decided" in table
    if case.startswith("fewer-jobs"):
        assert "search had R=" in table and "recall had R=" in table


def test_loader_refuses_nondurable_ack(tmp_path, monkeypatch):
    original = Writer.finish

    def accepted(self, *args):
        return dict(original(self, *args), stored="ram_only_may_vanish")

    monkeypatch.setattr(Writer, "finish", accepted)
    path = tmp_path / "receipts"
    with pytest.raises(RuntimeError, match="ram_only_may_vanish"):
        loader.load([next(background.records())], "chronicle", path,
                    lambda story, _: contextlib.nullcontext(Writer(story, [], None)))
    assert path.read_text() == ""


def test_between_and_timeouts_and_retirement(tmp_path, monkeypatch):
    args = SimpleNamespace(model=None, serve=None, model_url=None, temperature=0.6, token_limit=400000,
                           max_tokens=4096, model_timeout=43, trial_timeout=123)
    stack = SimpleNamespace(env={}, install=tmp_path, work=tmp_path, client_conf=tmp_path / "conf")
    calls = []

    def command(argv, env, label, timeout):
        calls.append((argv, timeout))
        if "--out" in argv:
            Path(argv[argv.index("--out") + 1]).write_text(run_line("search", 1) + "\n")

    retired = []
    monkeypatch.setattr(demo, "run_command", command)
    monkeypatch.setattr(demo, "retire_run_children", retired.append)
    demo.run_trial(args, stack, tmp_path / "trial", "http://localhost/v1", "search", 1, "chronicle")
    (first, _), (runner, timeout) = calls
    assert first[-2:] == ["--phase", "1"]
    assert shlex.split(runner[runner.index("--between") + 1]) == first[:-1] + ["2"]
    assert runner[runner.index("--model-timeout") + 1] == "43"
    assert timeout == 123
    assert retired == ["chronicle"]


def test_daemon_check_refuses_live_deployment(tmp_path, monkeypatch):
    monkeypatch.setattr(demo, "LOCK", tmp_path / "lock")
    monkeypatch.setattr(demo.subprocess, "run", lambda *_, **__: SimpleNamespace(
        returncode=0, stdout="1234 chrono-visor --config owned.json", stderr=""))
    with pytest.raises(RuntimeError, match="1234"):
        with demo.daemon_lock():
            pytest.fail("started beside another deployment")


@pytest.mark.parametrize("survives", [False, True])
def test_deployment_cleans_before_releasing_lock(tmp_path, monkeypatch, survives):
    monkeypatch.setattr(os, "pidfd_open", object(), raising=False)
    monkeypatch.setattr(signal, "pidfd_send_signal", object(), raising=False)
    sys.path.insert(0, str(demo.PROBES))
    import mcp_probe

    lock = tmp_path / "lock"
    monkeypatch.setattr(demo, "LOCK", lock)
    monkeypatch.setattr(demo.subprocess, "run", lambda *_, **__: SimpleNamespace(returncode=1))
    cleaned = []

    class Stack:
        def __init__(self, install, work, hold):
            self.work = work
            self.work.mkdir()

        def start(self, label):
            pass

        def pids(self):
            return {1234: "mock.conf"} if survives else {}

        def clean(self):
            assert self.work.is_dir()
            with lock.open("a") as descriptor, pytest.raises(BlockingIOError):
                fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
            cleaned.append(True)
            if survives:
                raise TimeoutError("not stopped")

    monkeypatch.setattr(mcp_probe, "Stack", Stack)
    failure = pytest.raises(RuntimeError, match="1234") if survives else contextlib.nullcontext()
    work = None
    try:
        with failure, demo.daemon_lock(), demo.private_directory() as work:
            with demo.deployment(tmp_path, work / "deployment"):
                pass
        assert cleaned == [True]
        assert work.exists() == survives
        with lock.open("a") as descriptor:
            fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
    finally:
        if work and work.exists() and (work / "deployment").is_dir():
            (work / "deployment").rmdir()
            work.rmdir()


@pytest.mark.parametrize("failure,code", [
    (RuntimeError("later trial failed"), 1), (subprocess.TimeoutExpired("later trial", 10), 1),
    (KeyboardInterrupt("SIGINT"), 130), (None, 1),
])
def test_completed_trials_are_printed_and_kept(tmp_path, monkeypatch, capsys, failure, code):
    install = tmp_path / "install"
    for needed in ("bin/chronolog-mcp", "venv/bin/python"):
        path = install / needed
        path.parent.mkdir(parents=True)
        path.touch(mode=0o700)
    monkeypatch.setenv("WORK_DIR", str(install))
    monkeypatch.setattr(demo, "daemon_lock", contextlib.nullcontext)
    monkeypatch.setattr(demo, "deployment", lambda *_: contextlib.nullcontext())
    monkeypatch.setattr(demo, "scripted_model", lambda _: contextlib.nullcontext(("http://localhost", None)))

    def trial(args, stack, work, url, arm, seed, chronicle):
        if failure and work.name == "trial-3":
            raise failure
        work.mkdir()
        row = json.loads(run_line(arm, seed))
        row["agents"]["B"].update(end_reason="model_error", transcript="run.B.json")
        (work / "run.B.json").write_text(json.dumps({"error": "HTTP 400 " + ("x" * 500)}))
        (work / "run.jsonl").write_text(json.dumps(row) + "\n")
        return json.dumps(row)

    monkeypatch.setattr(demo, "run_trial", trial)
    assert demo.main(["--runs", "2", "--keep", str(tmp_path / "saved")]) == code
    output = capsys.readouterr()
    assert output.out.count(", seed ") >= 2
    assert "HTTP 400 " + "x" * 291 in output.out
    assert "x" * 292 not in output.out
    if failure:
        assert "later trial" in output.err or "SIGINT" in output.err
    else:
        assert "Not decided. 0 counted pairs" in output.out
        assert not output.err
    count = 2 if failure else 4
    assert len(list((tmp_path / "saved").rglob("run.jsonl"))) == count
    assert len(list((tmp_path / "saved").rglob("run.B.json"))) == count


def test_first_interrupt_at_child_cleanup(monkeypatch):
    stop = demo.stop_child

    def interrupted_stop(*args):
        signal.raise_signal(signal.SIGINT)
        stop(*args)

    monkeypatch.setattr(demo, "stop_child", interrupted_stop)
    process = None
    try:
        with pytest.raises(KeyboardInterrupt), demo.signal_handlers():
            with demo.child(["/usr/bin/sleep", "30"]) as process:
                pass
            demo.check_interrupt()
        assert process.poll() is not None
    finally:
        if process and process.poll() is None:
            process.kill()
            process.wait(3)


def test_table_shows_model_temperature_reader_jobs_and_script_scope():
    row = json.loads(run_line("search", 1))
    row.update(model="scripted", temperature=0.6)
    for label, count in zip("ABC", (3, 2, 3)):
        row["agents"][label]["jobs_completed"] = count
    table = demo.format_table([json.dumps(row)], seeds=range(1, 6))
    assert "Model scripted, temperature 0.6." in table
    assert "5 planned runs per arm, 1 finished run." in table
    assert "5 of 6" in table
    assert "gives no result about models" in table
    assert "only the three newest notes of each story" in table


@pytest.mark.parametrize("number", [signal.SIGINT, signal.SIGTERM, signal.SIGHUP])
def test_runner_signal_status_is_an_interrupt(number):
    command = [sys.executable, "-c", f"raise SystemExit({128 + number})"]
    with pytest.raises(KeyboardInterrupt, match=number.name) as caught:
        demo.run_command(command, os.environ.copy(), "agent runner", 3)
    assert caught.value.signum == number


@pytest.mark.parametrize("repeats,jobs,verdict", [
    ((1, 2), (2, 3), "undecided"), ((1, 2), (3, 3), "search"), ((1, 2), (3, 2), "search"),
    ((2, 2), (2, 3), "undecided"), ((2, 2), (3, 3), "tie"), ((2, 2), (3, 2), "undecided"),
    ((2, 1), (2, 3), "recall"), ((2, 1), (3, 3), "recall"), ((2, 1), (3, 2), "undecided"),
    ((1, 2), (0, 0), "undecided"), ((2, 2), (0, 0), "undecided"), ((2, 1), (0, 0), "undecided"),
    ((2, 2), (0, 3), "undecided"), ((2, 2), (3, 0), "undecided"),
    ((1, 2), (3, 0), "search"), ((2, 1), (0, 3), "recall"),
])
@pytest.mark.parametrize("wrong", [0, 1])
def test_last_line_compares_both_failures_and_jobs(repeats, jobs, verdict, wrong):
    rows = []
    for i, arm in enumerate(demo.ARMS):
        row = json.loads(run_line(arm, 7, wrong=wrong if i == 0 else 0))
        row["agents"]["B"].update(known_failures_repeated=repeats[i], jobs_completed=jobs[i])
        row["agents"]["C"].update(known_failures_repeated=0, jobs_completed=0)
        rows.append(row)
    last = demo.format_table(map(json.dumps, rows)).splitlines()
    comparison = {
        "search": "The comparison favors search.",
        "recall": "Recall alone did better than search.",
        "tie": "Recall alone did as well as search.",
        "undecided": f"search had R={repeats[0]} and J={jobs[0]}, and recall had R={repeats[1]} and J={jobs[1]}.",
    }[verdict]
    if wrong:
        assert last[-2].startswith("Not met. 1 wrong complete answer")
        assert comparison in last[-1]
    elif verdict == "search":
        assert last[-1].startswith("Met. 1 counted pair")
    elif verdict == "undecided":
        assert last[-1].startswith("Not decided.") and comparison in last[-1]
    else:
        assert last[-1].startswith("Not met.") and comparison in last[-1]


@pytest.mark.parametrize("model,serve,expected", [
    (None, Path("/tmp/other model.gguf"), "other model.gguf"),
    ("alias", Path("/tmp/other.gguf"), "alias"),
    (None, None, "scripted"),
])
def test_model_name_follows_serve_file_unless_overridden(model, serve, expected):
    assert demo.name_of_model(SimpleNamespace(model=model, serve=serve, model_url=None)) == expected


def test_signal_handlers_preserve_ignored_hup():
    previous = signal.signal(signal.SIGHUP, signal.SIG_IGN)
    try:
        with demo.signal_handlers():
            signal.raise_signal(signal.SIGHUP)
            try:
                demo.check_interrupt()
            except demo.Stopped:
                pytest.fail("the inherited ignored SIGHUP stopped the demo")
            assert signal.getsignal(signal.SIGHUP) == signal.SIG_IGN
        assert signal.getsignal(signal.SIGHUP) == signal.SIG_IGN
    finally:
        signal.signal(signal.SIGHUP, previous)


def test_interrupt_during_hung_deployment_start(tmp_path, monkeypatch):
    monkeypatch.setattr(os, "pidfd_open", object(), raising=False)
    monkeypatch.setattr(signal, "pidfd_send_signal", object(), raising=False)
    monkeypatch.syspath_prepend(str(demo.PROBES))
    import mcp_probe

    class Stack(mcp_probe.Stack):
        def __init__(self, install, work, hold):
            self.work = work
            self.work.mkdir()
            self.deploy = work / "deploy"
            self.deploy.write_text("#!/bin/bash\nkill -INT \"$PPID\"\nexec /usr/bin/sleep 30\n")
            self.deploy.chmod(0o700)
            self.deploy_env = os.environ.copy()

        def start(self, label):
            self.command(label, 3, "-d")

        def pids(self):
            return {}

        def clean(self):
            pass

    monkeypatch.setattr(mcp_probe, "Stack", Stack)
    began = time.monotonic()
    with pytest.raises(demo.Stopped, match="SIGINT"), demo.signal_handlers():
        with demo.deployment(tmp_path, tmp_path / "deployment"):
            pytest.fail("startup unexpectedly finished")
    assert time.monotonic() - began < 2


@pytest.mark.parametrize("number", [signal.SIGINT, signal.SIGTERM])
def test_runner_killed_after_complete_output_keeps_the_result(tmp_path, monkeypatch, capsys, number):
    install = tmp_path / "install"
    for needed in ("bin/chronolog-mcp", "venv/bin/python"):
        path = install / needed
        path.parent.mkdir(parents=True)
        path.touch(mode=0o700)
    stack = SimpleNamespace(env={}, install=install, work=tmp_path, client_conf=tmp_path / "conf")
    monkeypatch.setenv("WORK_DIR", str(install))
    monkeypatch.setattr(demo, "daemon_lock", contextlib.nullcontext)
    monkeypatch.setattr(demo, "deployment", lambda *_: contextlib.nullcontext(stack))
    monkeypatch.setattr(demo, "scripted_model", lambda _: contextlib.nullcontext(("http://localhost", None)))
    monkeypatch.setattr(demo, "retire_run_children", lambda _: None)
    command = demo.run_command

    def runner(argv, env, label, timeout):
        if "--out" not in argv:
            return
        arm = argv[argv.index("--arm") + 1]
        seed = int(argv[argv.index("--seed") + 1])
        out = argv[argv.index("--out") + 1]
        code = """
import os, signal, sys
from pathlib import Path
Path(sys.argv[1]).write_text(sys.argv[2] + '\\n')
if sys.argv[3] != '0':
    number = int(sys.argv[3])
    signal.signal(number, signal.SIG_DFL)
    os.kill(os.getpid(), number)
"""
        status = int(number) if arm == "no-search" else 0
        command([sys.executable, "-c", code, out, run_line(arm, seed, repeated=int(status != 0)), str(status)],
                os.environ.copy(), label, 3)

    monkeypatch.setattr(demo, "run_command", runner)
    assert demo.main(["--runs", "2"]) == 128 + number
    output = capsys.readouterr()
    assert "| search, seed 20261224" in output.out
    assert "| no-search, seed 20261224" in output.out
    assert "Met. 1 counted pair." in output.out
    assert f"Demo interrupted by {number.name}" in output.err
