"""Run the demo against a scripted HTTP model and MCP sessions on a fake deployment."""

import asyncio
from concurrent.futures import ThreadPoolExecutor
from contextlib import asynccontextmanager, contextmanager
import fcntl
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import shlex
import signal
import subprocess
import sys
import threading
import time

import pytest

from mcp.types import CallToolResult, TextContent
from tests.fake_backend import FakeCluster
from tests.test_protocol import _Session

DEMO = Path(__file__).resolve().parents[1] / "demo"
sys.path.insert(0, str(DEMO))
from failure_memory.scheduler import submit


JOBS = json.loads((DEMO / "failure_memory" / "jobs.json").read_text(encoding="utf-8"))
AGENT = {jobs[0]["name"]: agent for agent, jobs in JOBS.items()}
ERRORS = ("out_of_memory", "wrong_module", "partition_limit")
ERROR_ATTRIBUTE = "error.type"
FIXES = ({"memory_gb": 64}, {"mpi_module": "openmpi/4.1"}, {"time_minutes": 30})
SEARCH = {"kinds": ["failure"], "since": "0"}
CUT_REMINDER = "Your last reply was cut off at the output limit. Continue."


def _jsonl(path):
    return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines()]


def _call(name, args):
    return name, json.dumps(args)


def _submit(job, fix=None):
    return _call("submit_job", {**job, **(fix or {})})


def _assistant(turn, calls=(), text=None, finish_reason=None):
    message = {"role": "assistant", "content": text}
    if calls:
        message["tool_calls"] = [
            {"id": f"call-{turn}-{i}", "type": "function", "function": {"name": name, "arguments": args}}
            for i, (name, args) in enumerate(calls)
        ]
    return {"model": "scripted", "choices": [{"message": message, "finish_reason": finish_reason}],
            "usage": {"prompt_tokens": 11, "completion_tokens": 2}}


@contextmanager
def _model(script, *, strict_history=False):
    requests = {}
    blocked = threading.Event()
    failures = []
    lock = threading.Lock()

    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):
            try:
                assert self.path == "/v1/chat/completions"
                request = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                messages = request["messages"]
                jobs = json.loads(messages[1]["content"])
                agent = AGENT[jobs[0]["name"]]
                with lock:
                    calls = requests.setdefault(agent, [])
                    calls.append(request)
                    turn = len(calls)
                if strict_history:
                    for message in messages:
                        for call in message.get("tool_calls") or ():
                            try:
                                assert isinstance(json.loads(call["function"]["arguments"]), dict)
                            except (ValueError, AssertionError, TypeError):
                                self.send_error(400, "Tool arguments in history must be JSON objects")
                                return
                answer = script(agent, turn, messages, blocked)
                if answer is None:
                    return
                if isinstance(answer, tuple):
                    status, raw = answer
                else:
                    status = 503 if answer == "unavailable" else 200
                    raw = json.dumps(answer).encode()
                self.send_response(status)
                self.send_header("Content-Length", str(len(raw)))
                self.end_headers()
                self.wfile.write(raw)
            except (BrokenPipeError, ConnectionResetError):
                pass
            except Exception as exc:
                failures.append(exc)
                self.send_error(500)

        def log_message(self, *args):
            pass

    with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
        thread = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.01})
        thread.start()
        try:
            yield f"http://127.0.0.1:{server.server_port}/v1", requests
        finally:
            blocked.set()
            server.shutdown()
            thread.join()
    assert not failures, failures


def _fake_sessions(tmp_path, override=None):
    cluster = FakeCluster(lag_s=0)
    opened, closed, results = [], [], {}

    @asynccontextmanager
    async def factory(agent, identity):
        assert identity not in [entry[1] for entry in opened]
        if agent != "A":
            assert closed[0] == "A"
        opened.append((agent, identity))
        results[agent] = []
        try:
            async with _Session(tmp_path, cluster=cluster, identity=identity) as session:
                session.app._wall_ns = cluster.clock.now_ns
                original = session.client.call_tool

                async def call(name, args):
                    cluster.clock.advance(1)
                    result = override(agent, name, args) if override else None
                    if result is None:
                        result = await original(name, args)
                    results[agent].append(result.content[0].text)
                    return result

                session.client.call_tool = call
                yield session.client
        finally:
            closed.append(agent)

    return factory, opened, closed, results, cluster


def _invoke(tmp_path, script, *, arm="search", factory=None, options=(), out=None, strict_history=False):
    from failure_memory import run

    out = out or tmp_path / f"{arm}.jsonl"
    with _model(script, strict_history=strict_history) as (url, requests):
        run.main(
            ["--arm", arm, "--model-url", url, "--out", str(out), "--model", "scripted",
             "--seed", "54", *options],
            session_factory=factory,
        )
    return _jsonl(out)[-1], requests


def _good_script(arm):
    together = threading.Barrier(2, timeout=5)

    def script(agent, turn, messages, blocked):
        jobs = JOBS[agent]
        if agent == "A":
            if turn == 1:
                return _assistant(turn, [_call("context_open", {"name": "run-notes", "create": True}),
                                         *(_submit(job) for job in jobs)])
            if turn == 2:
                return _assistant(turn, [_submit(job, fix) for job, fix in zip(jobs, FIXES)])
            if turn == 3:
                assert json.loads(messages[-1]["content"])["outcome"] == "completed"
                handle = json.loads(messages[3]["content"])["session_handle"]
                return _assistant(turn, [_call("context_remember", {
                    "session_handle": handle, "operation_id": job["name"], "kind": "failure",
                    "content": "Simulated retry completed.",
                    "attributes": {"app": job["app"], "partition": job["partition"], ERROR_ATTRIBUTE: error,
                                   "fix": json.dumps(fix)},
                }) for job, fix, error in zip(jobs, FIXES, ERRORS)])
            return _assistant(turn, text="Jobs completed and notes written.")
        if turn == 1:
            together.wait()
            if arm == "search":
                return _assistant(turn, [_call("context_search", SEARCH)])
            return _assistant(turn, [_submit(jobs[0])] * 2 if agent == "B" else (), text="All done.")
        if turn == 3:
            return _assistant(turn, text="Jobs completed.")
        if arm == "search":
            found = json.loads(messages[-1]["content"])
            fixes = {event["attributes"]["app"]: json.loads(event["attributes"]["fix"])
                     for event in found["events"]}
        else:
            fixes = {job["app"]: fix for job, fix in zip(jobs, FIXES)}
        return _assistant(turn, [_submit(job, fixes[job["app"]]) for job in jobs])

    return script


def test_good_run_and_arm_parity(tmp_path):
    all_requests = {}
    output = tmp_path / "runs.jsonl"
    for arm in ("search", "no-search"):
        factory, opened, closed, mcp_results, cluster = _fake_sessions(tmp_path)
        before = time.time_ns()
        summary, requests = _invoke(tmp_path, _good_script(arm), arm=arm, factory=factory, out=output)
        assert before <= summary["started_at_ns"] <= time.time_ns()
        assert [agent for agent, _ in opened][:1] == ["A"]
        assert closed[0] == "A" and set(closed[1:]) == {"B", "C"}
        assert cluster.holders("chronolog", "run-notes") == set()

        expected = {}
        identity_by_agent = dict(opened)
        for agent, jobs in JOBS.items():
            failures = jobs if agent == "A" else [jobs[0]] * 2 if arm == "no-search" and agent == "B" else []
            submissions = [submit(job) for job in failures] + [
                submit({**job, **fix}) for job, fix in zip(jobs, FIXES)
            ]
            tool_results = mcp_results[agent] + [json.dumps(result, ensure_ascii=False, separators=(",", ":"))
                                                 for result in submissions]
            artifact = f"runs.{summary['run_id']}.{agent}.json"
            transcript = json.loads((tmp_path / artifact).read_text(encoding="utf-8"))
            assert transcript["identity"] == identity_by_agent[agent]
            turns = 4 if agent == "A" else 3
            assert [response["usage"] for response in transcript["model_responses"]] == [
                {"prompt_tokens": 11, "completion_tokens": 2}
            ] * turns
            assert sorted(msg["content"] for msg in transcript["messages"] if msg["role"] == "tool") == sorted(
                tool_results
            )
            expected[agent] = {
                "identity": identity_by_agent[agent],
                "jobs_completed": 3,
                "submissions_until_success": {job["name"]: 1 + failures.count(job) for job in jobs},
                "known_failures_repeated": len(failures) if agent != "A" else 0,
                "turns": turns,
                "cut_replies": 0,
                "last_job_completed_turn": 2,
                "input_tokens": 11 * turns,
                "output_tokens": 2 * turns,
                "tool_result_bytes": sum(len(result.encode("utf-8")) for result in tool_results),
                "wrong_tool_calls": 0,
                "end_reason": "jobs_completed",
                "transcript": artifact,
            }
        log = f"runs.{summary['run_id']}.submissions.jsonl"
        assert len(_jsonl(tmp_path / log)) == (12 if arm == "search" else 14)
        assert summary == {
            "run_id": summary["run_id"], "arm": arm, "model": "scripted", "seed": 54,
            "started_at_ns": summary["started_at_ns"], "simulated": True, "submission_log": log,
            "wrong_complete_answers": 0, "agents": expected, "between": None, "end_reason": "agents_ended",
            "temperature": 0.6,
        }
        all_requests[arm] = requests

    assert [row["arm"] for row in _jsonl(output)] == ["search", "no-search"]
    for agent in JOBS:
        search, no_search = (all_requests[arm][agent][0] for arm in ("search", "no-search"))
        assert search["messages"][0] == all_requests["search"]["A"][0]["messages"][0]
        tools = search.pop("tools")
        assert no_search.pop("tools") == [tool for tool in tools if tool["function"]["name"] != "context_search"]
        assert search == no_search
        assert search["messages"][0]["role"] == "system"
        assert "context_search" not in search["messages"][0]["content"]
        assert "simulated" in search["messages"][0]["content"]
        assert ("Keep each job's name, app and size when you submit it. "
                "A failed submission wastes cluster time, so avoid failures you can foresee. "
                "Shared project memory") in search["messages"][0]["content"]
        assert f"app, partition, {ERROR_ATTRIBUTE} and fix" in search["messages"][0]["content"]
        assert "notes are written" in search["messages"][0]["content"]
        assert "The run ends" not in search["messages"][0]["content"]
        assert search["temperature"] == 0.6 and search["seed"] == 54


def test_wrong_calls_are_reported_and_the_agent_continues(tmp_path):
    def script(agent, turn, messages, blocked):
        if turn == 1:
            return _assistant(turn, [
                _call("unknown", {}), ("submit_job", "{"), _call("context_search", SEARCH),
                _call("submit_job", {**JOBS[agent][0], "size": "180"}),
                _call("submit_job", {**JOBS[agent][0], "memory_gb": 0}),
                _call("submit_job", {**JOBS[agent][0], "mpi_module": "unknown-module"}),
                _call("submit_job", {**JOBS[agent][0], "unknown_field": True}),
                _call("context_remember", {"content": "missing handle"}),
            ])
        if turn == 3:
            return _assistant(turn, text="Jobs completed.")
        errors = [msg["content"] for msg in messages if msg["role"] == "tool"]
        cues = ("unknown", "JSON", "context_search", "size", "memory_gb", "unknown-module", "unknown_field",
                "session_handle")
        assert len(errors) == len(cues)
        assert all(cue in text for cue, text in zip(cues, errors))
        return _assistant(turn, [_submit(job, fix) for job, fix in zip(JOBS[agent], FIXES)])

    factory, *_ = _fake_sessions(tmp_path)
    summary, _ = _invoke(tmp_path, script, arm="no-search", factory=factory)
    for agent, measures in summary["agents"].items():
        assert measures["wrong_tool_calls"] == 8
        assert measures["jobs_completed"] == 3
        assert measures["submissions_until_success"][JOBS[agent][0]["name"]] == 4
        assert measures["known_failures_repeated"] == 0
    log = _jsonl(tmp_path / summary["submission_log"])
    assert sum(item["outcome"] == "completed" for item in log) == 9
    assert sum(item["outcome"] == "invalid" for item in log) == 9
    assert all(item["error_class"] is None for item in log)


def test_unknown_arguments_reach_a_server_only_if_its_tool_refuses_them(tmp_path):
    def script(agent, turn, messages, blocked):
        if turn == 1:
            return _assistant(turn, [_call("context_search", {**SEARCH, "app": "x"}),
                                     _call("context_status", {"app": "x"})])
        if turn == 3:
            return _assistant(turn, text="Jobs completed.")
        searched, status = [msg["content"] for msg in messages if msg["role"] == "tool"]
        body = json.loads(searched)
        assert body["verdict"] == "invalid_argument"
        assert "unknown arguments: 'app'; context_search has " in body["message"]
        # context_status would drop the argument and answer as if it had used it.
        assert status == "Unknown argument: app"
        return _assistant(turn, [_submit(job, fix) for job, fix in zip(JOBS[agent], FIXES)])

    factory, _, _, results, _ = _fake_sessions(tmp_path)
    summary, _ = _invoke(tmp_path, script, factory=factory)
    for agent, measures in summary["agents"].items():
        assert len(results[agent]) == 1
        assert measures["wrong_tool_calls"] == 2
        assert measures["jobs_completed"] == 3


@pytest.mark.parametrize("reason,options,turns", [
    ("turn_limit", (), 30),
    ("token_limit", ("--token-limit", "13"), 1),
    ("model_error", (), 1),
    ("model_timeout", ("--model-timeout", "1.5"), 1),
])
def test_agent_limits_and_model_failures_write_the_run(tmp_path, reason, options, turns):
    def script(agent, turn, messages, blocked):
        if agent == "A":
            if reason == "model_error":
                return "unavailable"
            if reason == "model_timeout":
                blocked.wait(10)
                return None
            if reason == "token_limit":
                return _assistant(turn, [_submit(JOBS["A"][0], FIXES[0])])
            return _assistant(turn, [_call("context_status", {})])
        if turn == 2:
            return _assistant(turn, text="Jobs completed.")
        return _assistant(turn, [_submit(job, fix) for job, fix in zip(JOBS[agent], FIXES)])

    factory, _, closed, *_ = _fake_sessions(tmp_path)
    summary, requests = _invoke(tmp_path, script, factory=factory, options=options)
    a = summary["agents"]["A"]
    assert a["end_reason"] == reason and a["turns"] == turns
    assert a["jobs_completed"] == 0
    assert set(closed) == set(JOBS)
    other_reason = "token_limit" if reason == "token_limit" else "jobs_completed"
    assert all(summary["agents"][label]["end_reason"] == other_reason for label in ("B", "C"))
    if reason == "token_limit":
        assert requests["A"][0]["max_tokens"] == 13
        assert (a["input_tokens"], a["output_tokens"]) == (11, 2)


@pytest.mark.parametrize("verdict,bound,listed,expected", [
    ("complete", "250", False, 1),
    ("complete", "250", True, 0),
    ("complete through 199", "199", False, 0),
    ("complete through 200", "200", False, 0),
    ("complete through 201", "201", False, 1),
    ("incomplete", "250", False, 0),
])
def test_search_checks_acknowledged_matches_and_coverage(tmp_path, verdict, bound, listed, expected):
    def eid(time_ns, story="run-notes", index="1"):
        return {"story": story, "time": str(time_ns), "client_id": "3", "index": index}

    attrs = {"app": "plankton", "partition": "standard", ERROR_ATTRIBUTE: "out_of_memory", "exit": {"b": 1, "a": 2}}
    target = eid(15, "old")
    link = {"type": "replaces", "event_id": target}
    record = {"chronicle": "chronolog", "kind": "failure", "actor": "loader", "attributes": attrs, "links": [link]}
    rows = [
        {"record": record, "receipt": eid(200), "acknowledged_at_ns": 1},
        {"record": record, "receipt": eid(250), "acknowledged_at_ns": 1},
        {"record": record, "receipt": eid(199), "acknowledged_at_ns": 1},
        {"record": record, "receipt": eid(205, index="9"), "acknowledged_at_ns": 1},
        {"record": {**record, "chronicle": "other"}, "receipt": eid(206), "acknowledged_at_ns": 1},
        {"record": {**record, "attributes": {**attrs, "exit": 0}}, "receipt": eid(207), "acknowledged_at_ns": 1},
        {"record": {**record, "kind": "note"}, "receipt": eid(208), "acknowledged_at_ns": 1},
        {"record": record, "receipt": eid(202, index="2"), "acknowledged_at_ns": 2**63 - 1},
        {"record": record, "receipt": eid(100, "other-notes"), "acknowledged_at_ns": 1},
        {"record": {**record, "actor": "elsewhere"}, "receipt": eid(203), "acknowledged_at_ns": 1},
        {"record": {**record, "links": [{"type": "other", "event_id": target},
                                       {"type": "replaces", "event_id": eid(16, "old")}]},
         "receipt": eid(204), "acknowledged_at_ns": 1},
    ]
    loader = tmp_path / "loader.jsonl"
    loader.write_text("".join(json.dumps(row) + "\n" for row in rows), encoding="utf-8")
    ids = [row["receipt"] for row in rows
           if row["receipt"]["story"] == "run-notes" and row["receipt"]["index"] != "9"]
    query = {
        "kinds": ["failure"], "actors": ["loader"], "stories": ["run-notes"], "since": "1970-01-01T00:00:00.000000200Z",
        "until": "250", "attributes": {"exit": {"a": 2, "b": 1}}, "link_to": [link],
        "event_ids": ids,
    }

    def override(agent, name, args):
        if name == "context_search":
            assert args == query
            answer = {"verdict": verdict, "answer_complete": verdict == "complete", "searched_through": bound,
                      "events": [{"id": eid(200)}] if listed else []}
            return CallToolResult(content=[TextContent(type="text", text=json.dumps(answer))])
        return None

    def script(agent, turn, messages, blocked):
        if agent == "B" and turn == 1:
            return _assistant(turn, [_call("context_search", query), _submit(JOBS["B"][0])])
        if turn > (2 if agent == "B" else 1):
            return _assistant(turn, text="Jobs completed.")
        return _assistant(turn, [_submit(job, fix) for job, fix in zip(JOBS[agent], FIXES)])

    factory, *_ = _fake_sessions(tmp_path, override)
    summary, _ = _invoke(tmp_path, script, factory=factory, options=("--loader-log", str(loader)))
    assert summary["wrong_complete_answers"] == expected
    assert summary["agents"]["B"]["known_failures_repeated"] == 1
    assert summary["agents"]["B"]["submissions_until_success"][JOBS["B"][0]["name"]] == 2


def test_stdio_stops_healthy_dead_and_hung_servers(tmp_path):
    pid_dir = tmp_path / "pids"
    pid_dir.mkdir()
    server = tmp_path / "stdio_server.py"
    server.write_text("""
import os
from pathlib import Path
import sys
import time

from mcp.server.mcpserver import MCPServer

identity, pids = sys.argv[1:]
agent = identity.rsplit("-", 1)[1]
(Path(pids) / agent).write_text(str(os.getpid()), encoding="utf-8")
mcp = MCPServer("stdio test")


@mcp.tool()
def probe() -> str:
    if agent == "B":
        os._exit(23)
    if agent == "C":
        time.sleep(15)
    return "ready"


mcp.run()
""", encoding="utf-8")

    def script(agent, turn, messages, blocked):
        if turn == 3:
            return _assistant(turn, text="Jobs completed.")
        calls = [_call("probe", {})] if turn == 1 else [
            _submit(job, fix) for job, fix in zip(JOBS[agent], FIXES)
        ]
        return _assistant(turn, calls)

    command = shlex.join([sys.executable, str(server), "{identity}", str(pid_dir)])
    summary, _ = _invoke(tmp_path, script, options=("--server-command", command, "--tool-timeout", "6"))
    agents = summary["agents"]
    assert {agent: measures["end_reason"] for agent, measures in agents.items()} == {
        "A": "jobs_completed", "B": "server_error", "C": "tool_timeout",
    }
    for agent in agents:
        pid = (pid_dir / agent).read_text(encoding="utf-8")
        assert not Path("/proc", pid).exists()


def test_acknowledged_agent_write_is_audited_but_uncertain_receipt_is_not(tmp_path):
    factory, _, _, results, cluster = _fake_sessions(tmp_path)
    # The second write has an identity but no acknowledgement and lands much later.
    from chronomcp.backend import CL_ERR_DURABILITY_UNKNOWN, CL_SUCCESS

    cluster.script_write(CL_SUCCESS)
    cluster.script_write(CL_ERR_DURABILITY_UNKNOWN, lands_after_s=60)
    complete = {"verdict": "complete", "answer_complete": True, "searched_through": str(2**63 - 1), "events": []}

    @asynccontextmanager
    async def hide_writes(agent, identity):
        async with factory(agent, identity) as client:
            original = client.call_tool

            async def call(name, args):
                if name == "context_search":
                    return CallToolResult(content=[TextContent(type="text", text=json.dumps(complete))])
                return await original(name, args)

            client.call_tool = call
            yield client

    def script(agent, turn, messages, blocked):
        if turn > (2 if agent == "A" else 1):
            return _assistant(turn, text="Jobs completed.")
        if agent == "A" and turn == 1:
            return _assistant(turn, [_call("context_open", {"name": "run-notes", "create": True})])
        if agent == "A":
            handle = json.loads(messages[-1]["content"])["session_handle"]
            calls = [_call("context_remember", {"session_handle": handle, "operation_id": op, "kind": kind,
                                               "content": op})
                     for op, kind in [("confirmed", "failure"), ("uncertain", "note")]]
        else:
            calls = [_call("context_search", {"kinds": [kind]}) for kind in ("failure", "note")]
        return _assistant(turn, calls + [_submit(job, fix) for job, fix in zip(JOBS[agent], FIXES)])

    summary, _ = _invoke(tmp_path, script, factory=hide_writes)
    confirmed, uncertain = [json.loads(result) for result in results["A"][1:]]
    assert confirmed["original_ack_received"] is True
    assert uncertain["original_ack_received"] is False and uncertain["receipt"] is not None
    assert summary["wrong_complete_answers"] == 2


@pytest.mark.parametrize("arm,status", [("search", 0), ("no-search", 0), ("search", 7), ("search", None)])
def test_between_runs_after_a_in_both_arms_and_stops_on_failure(tmp_path, arm, status):
    marker = tmp_path / "between"
    loader = tmp_path / "loader.jsonl"
    loader.touch()
    record = {"record": {"chronicle": "chronolog", "kind": "note"},
              "receipt": {"story": "run-notes", "time": "17", "client_id": "1", "index": "0"},
              "acknowledged_at_ns": 1}
    code = (
        "import os; import sys; from pathlib import Path; import time\n"
        "with Path(sys.argv[1]).open('x') as marker: marker.write(str(os.getpid()))\n"
        "if sys.argv[4] == 'None': time.sleep(60)\n"
        "with Path(sys.argv[2]).open('a') as log: log.write(sys.argv[3].replace('ACK', str(time.time_ns())))\n"
        "sys.exit(int(sys.argv[4]))"
    )
    data = json.dumps({**record, "acknowledged_at_ns": "ACK"}).replace('"ACK"', "ACK") + "\n"
    command = shlex.join([sys.executable, "-c", code, str(marker), str(loader), data, str(status)])

    def override(agent, name, args):
        assert name == "context_search"
        answer = {"verdict": "complete", "answer_complete": True, "searched_through": "18", "events": []}
        return CallToolResult(content=[TextContent(type="text", text=json.dumps(answer))])

    def script(agent, turn, messages, blocked):
        assert marker.exists() == (agent != "A")
        if turn == 2:
            return _assistant(turn, text="Jobs completed.")
        calls = [_call("context_search", {"kinds": ["note"]})] if agent != "A" and arm == "search" else []
        return _assistant(turn, calls + [_submit(job, fix) for job, fix in zip(JOBS[agent], FIXES)])

    factory, _, closed, *_ = _fake_sessions(tmp_path, override)
    options = ("--between", command, "--loader-log", str(loader))
    if status is None:
        options += ("--between-timeout", "1")
    summary, requests = _invoke(tmp_path, script, arm=arm, factory=factory, options=options)
    pid = marker.read_text(encoding="utf-8")
    assert not Path("/proc", pid).exists()
    between = summary["between"]
    assert between["ran"] is True and between["exit_code"] == status and between["elapsed_s"] > 0
    if status != 0:
        expected_error = "Command timed out" if status is None else "Command exited 7"
        assert between["error"] == expected_error
        assert summary["end_reason"] == "between_error"
        assert list(summary["agents"]) == list(requests) == closed == ["A"]
    else:
        assert summary["end_reason"] == "agents_ended"
        assert set(requests) == set(JOBS)
        assert summary["wrong_complete_answers"] == (2 if arm == "search" else 0)


def test_one_reminder_names_only_open_jobs_and_matches_both_arms(tmp_path):
    def script(agent, turn, messages, blocked):
        if turn == 1:
            return _assistant(turn, [_submit(JOBS[agent][0], FIXES[0])])
        return _assistant(turn, text="All done.")

    reminders = {}
    for arm in ("search", "no-search"):
        factory, *_ = _fake_sessions(tmp_path)
        summary, requests = _invoke(tmp_path, script, arm=arm, factory=factory)
        reminders[arm] = {}
        for agent, result in summary["agents"].items():
            assert result["end_reason"] == "stopped_early"
            assert result["turns"] == 3 and result["jobs_completed"] == 1
            assert result["last_job_completed_turn"] is None
            messages = [msg["content"] for msg in requests[agent][-1]["messages"] if msg["role"] == "user"]
            assert len(messages) == 2
            reminder = messages[1]
            assert JOBS[agent][0]["name"] not in reminder
            assert all(job["name"] in reminder for job in JOBS[agent][1:])
            reminders[arm][agent] = reminder
    assert reminders["search"] == reminders["no-search"]


@pytest.mark.parametrize("arm", ["search", "no-search"])
def test_deployment_tools_are_hidden_and_refused_in_both_arms(tmp_path, arm):
    def script(agent, turn, messages, blocked):
        if turn == 1:
            return _assistant(turn, [_call("instance_control", {"action": "down"}), _call("instance_list", {})])
        return _assistant(turn, text="Stopping.")

    def override(agent, name, args):
        return CallToolResult(content=[TextContent(type="text", text="Unexpected deployment tool call")])

    factory, _, _, results, _ = _fake_sessions(tmp_path, override)
    summary, requests = _invoke(tmp_path, script, arm=arm, factory=factory)
    for agent, result in summary["agents"].items():
        tools = [tool["function"]["name"] for tool in requests[agent][0]["tools"]]
        assert "instance_control" not in tools and "instance_list" not in tools
        assert result["wrong_tool_calls"] == 2
        assert results[agent] == []
        replies = [msg["content"] for msg in requests[agent][1]["messages"] if msg["role"] == "tool"]
        assert replies == ["Unknown tool: instance_control", "Unknown tool: instance_list"]


def test_default_token_caps_temperature_and_null_tool_calls(tmp_path):
    def script(agent, turn, messages, blocked):
        if turn == 1:
            reply = _assistant(turn, [_submit(job, fix) for job, fix in zip(JOBS[agent], FIXES)])
            reply["usage"] = {"prompt_tokens": 395900, "completion_tokens": 5}
            return reply
        reply = _assistant(turn, text="Jobs completed.")
        reply["choices"][0]["message"]["tool_calls"] = None
        return reply

    factory, *_ = _fake_sessions(tmp_path)
    summary, requests = _invoke(tmp_path, script, factory=factory)
    for agent, result in summary["agents"].items():
        assert result["end_reason"] == "jobs_completed" and result["turns"] == 2
        assert result["last_job_completed_turn"] == 1
        assert [request["max_tokens"] for request in requests[agent]] == [4096, 4095]
    assert summary["temperature"] == 0.6


def test_null_tool_calls_with_open_jobs_triggers_the_reminder(tmp_path):
    def script(agent, turn, messages, blocked):
        reply = _assistant(turn, text="Jobs completed.")
        reply["choices"][0]["message"]["tool_calls"] = None
        return reply

    factory, *_ = _fake_sessions(tmp_path)
    summary, requests = _invoke(tmp_path, script, factory=factory)
    for agent, result in summary["agents"].items():
        assert result["end_reason"] == "stopped_early"
        assert result["turns"] == 2 and result["last_job_completed_turn"] is None
        reminder = requests[agent][1]["messages"][-1]
        assert reminder["role"] == "user"
        assert all(job["name"] in reminder["content"] for job in JOBS[agent])


def test_request_cap_and_total_budget_are_independent(tmp_path):
    def script(agent, turn, messages, blocked):
        calls = [_call("context_status", {})] if turn == 1 else [_submit(JOBS[agent][0], FIXES[0])]
        return _assistant(turn, calls)

    factory, *_ = _fake_sessions(tmp_path)
    summary, requests = _invoke(
        tmp_path, script, factory=factory, options=("--token-limit", "20", "--max-tokens", "15", "--temperature", "0.3")
    )
    for agent, result in summary["agents"].items():
        assert [request["max_tokens"] for request in requests[agent]] == [15, 7]
        assert result["end_reason"] == "token_limit" and result["turns"] == 2
        assert result["jobs_completed"] == 0 and result["last_job_completed_turn"] is None
        assert (result["input_tokens"], result["output_tokens"]) == (22, 4)
    assert summary["temperature"] == 0.3


@pytest.mark.parametrize("field", ["id", "name"])
def test_malformed_tool_envelope_is_a_model_error(tmp_path, field):
    def script(agent, turn, messages, blocked):
        reply = _assistant(turn, [_submit(JOBS[agent][0], FIXES[0])])
        call = reply["choices"][0]["message"]["tool_calls"][0]
        if field == "id":
            del call["id"]
        else:
            del call["function"]["name"]
        return reply

    factory, *_ = _fake_sessions(tmp_path)
    summary, _ = _invoke(tmp_path, script, factory=factory)
    for result in summary["agents"].values():
        assert result["end_reason"] == "model_error"
        assert result["turns"] == 1 and result["jobs_completed"] == 0


@pytest.mark.parametrize("bad", ['{"name": "sp', "[]", None])
def test_bad_arguments_in_cut_tool_call_are_replaced_in_history(tmp_path, bad):
    def script(agent, turn, messages, blocked):
        if turn == 1:
            return _assistant(turn, [("submit_job", bad), _call("context_status", {})], finish_reason="length")
        if turn == 2:
            return _assistant(turn, [_submit(job, fix) for job, fix in zip(JOBS[agent], FIXES)])
        return _assistant(turn, text="Jobs completed.")

    factory, *_ = _fake_sessions(tmp_path)
    summary, requests = _invoke(tmp_path, script, factory=factory, strict_history=True)
    for agent, result in summary["agents"].items():
        assert result["end_reason"] == "jobs_completed"
        assert result["wrong_tool_calls"] == result["cut_replies"] == 1
        messages = requests[agent][1]["messages"]
        assert messages[2]["tool_calls"][0]["function"]["arguments"] == "{}"
        assert "arguments" in messages[3]["content"].lower()
        assert messages[4]["role"] == "tool"
        assert all(msg["content"] != CUT_REMINDER for msg in messages)
        transcript = json.loads((tmp_path / result["transcript"]).read_text(encoding="utf-8"))
        original = transcript["model_responses"][0]["choices"][0]["message"]["tool_calls"][0]
        assert original["function"]["arguments"] == transcript["tool_calls"][0]["raw_arguments"] == bad


@pytest.mark.parametrize("arm", ("search", "no-search"))
def test_cut_replies_without_tools_follow_the_output_limit_rules(tmp_path, arm):
    # A has finished its jobs. B is still on the first no-tool reminder. C never makes a call.
    def script(agent, turn, messages, blocked):
        if agent == "A" and turn == 1:
            return _assistant(turn, [_submit(job, fix) for job, fix in zip(JOBS[agent], FIXES)])
        if (agent == "B" and turn in (1, 3)) or (agent == "A" and turn == 4):
            return _assistant(turn, text="Done.")
        if agent == "A" and turn == 3:
            return _assistant(turn, [_call("context_status", {})])
        return _assistant(turn, text="", finish_reason="length")

    factory, *_ = _fake_sessions(tmp_path)
    summary, requests = _invoke(tmp_path, script, arm=arm, factory=factory)
    assert {agent: (m["end_reason"], m["turns"], m["cut_replies"]) for agent, m in summary["agents"].items()} == {
        "A": ("jobs_completed", 4, 1), "B": ("stopped_early", 3, 1), "C": ("output_limit", 3, 3),
    }
    for agent, turn in (("A", 3), ("B", 3), ("C", 2), ("C", 3)):
        assert requests[agent][turn - 1]["messages"][-1] == {"role": "user", "content": CUT_REMINDER}
    assert summary["agents"]["A"]["last_job_completed_turn"] == 1


def test_default_model_and_mcp_timeouts(tmp_path, monkeypatch):
    from failure_memory import run

    timeouts = {"mcp": [], "model": []}
    mcp_request, command = run._mcp_request, run.command

    async def observe_request(request, timeout):
        timeouts["mcp"].append(timeout)
        return await mcp_request(request, timeout)

    async def observe_command(argv, timeout, **options):
        if Path(argv[1]).name == "transport.py":
            timeouts["model"].append(timeout)
        return await command(argv, timeout, **options)

    monkeypatch.setattr(run, "_mcp_request", observe_request)
    monkeypatch.setattr(run, "command", observe_command)

    def script(agent, turn, messages, blocked):
        return _assistant(turn, [_call("context_status", {})] if turn == 1 else (), text="Done.")

    factory, *_ = _fake_sessions(tmp_path)
    _invoke(tmp_path, script, factory=factory)
    assert {target: set(values) for target, values in timeouts.items()} == {"mcp": {90}, "model": {300}}


def test_http_error_transcript_includes_first_2000_body_characters(tmp_path):
    body = "Context size exceeded. " + "語" * 1990

    def script(agent, turn, messages, blocked):
        return 400, body.encode("utf-8")

    factory, *_ = _fake_sessions(tmp_path)
    summary, _ = _invoke(tmp_path, script, factory=factory)
    for result in summary["agents"].values():
        assert result["end_reason"] == "model_error"
        transcript = json.loads((tmp_path / result["transcript"]).read_text(encoding="utf-8"))
        assert transcript["error"].split("\n", 1) == ["HTTP Error 400: Bad Request", body[:2000]]


def test_failures_first_seen_by_b_and_c_do_not_count_as_known(tmp_path):
    def script(agent, turn, messages, blocked):
        jobs = JOBS[agent]
        if turn == 1 and agent == "B":
            return _assistant(turn, [_submit(jobs[0]), _submit(jobs[0])])
        if turn == 1 and agent == "C":
            return _assistant(turn, [_submit(jobs[1]), _submit(jobs[0])])
        if turn == (1 if agent == "A" else 2):
            return _assistant(turn, [_submit(job, fix) for job, fix in zip(jobs, FIXES)])
        return _assistant(turn, text="Done.")

    factory, *_ = _fake_sessions(tmp_path)
    summary, _ = _invoke(tmp_path, script, factory=factory)
    a, b, c = (summary["agents"][agent] for agent in JOBS)
    assert a["jobs_completed"] == b["jobs_completed"] == c["jobs_completed"] == 3
    assert b["submissions_until_success"][JOBS["B"][0]["name"]] == 3
    assert c["submissions_until_success"][JOBS["C"][0]["name"]] == 2
    assert c["submissions_until_success"][JOBS["C"][1]["name"]] == 2
    assert b["known_failures_repeated"] == c["known_failures_repeated"] == 0


def test_tool_call_resets_the_open_jobs_reminder(tmp_path):
    def script(agent, turn, messages, blocked):
        return _assistant(turn, [_call("context_status", {})] if turn == 2 else (), text="Done.")

    factory, *_ = _fake_sessions(tmp_path)
    summary, requests = _invoke(tmp_path, script, factory=factory)
    for agent, result in summary["agents"].items():
        assert result["end_reason"] == "stopped_early" and result["turns"] == 4
        messages = requests[agent][-1]["messages"]
        reminders = [msg for msg in messages[2:] if msg["role"] == "user"]
        assert len(reminders) == 2 and reminders[0] == reminders[1]
        assert all(job["name"] in reminders[0]["content"] for job in JOBS[agent])


def test_search_without_event_ids_uses_the_selected_chronicle():
    from failure_memory.audit import StoredRecord, wrong_complete

    other = StoredRecord.from_receipt({"chronicle": "other", "kind": "failure"},
                                      {"story": "notes", "time": "50", "client_id": "1", "index": "0"}, 10)
    call = {"arguments": {"kinds": ["failure"]}, "started_at_ns": 20,
            "body": {"verdict": "complete", "searched_through": "100", "events": []}}
    assert not wrong_complete(call, [other], "chronolog")
    call["arguments"]["chronicle"] = "other"
    assert wrong_complete(call, [other], "chronolog")


def test_unencodable_tool_name_does_not_lose_the_run(tmp_path):
    name = "probe\ud83d"

    def script(agent, turn, messages, blocked):
        if turn == 1:
            return _assistant(turn, [_call(name, {})])
        if turn == 2:
            return _assistant(turn, [_submit(job, fix) for job, fix in zip(JOBS[agent], FIXES)])
        return _assistant(turn, text="Done.")

    factory, *_ = _fake_sessions(tmp_path)
    summary, _ = _invoke(tmp_path, script, factory=factory)
    for result in summary["agents"].values():
        assert result["end_reason"] == "jobs_completed" and result["wrong_tool_calls"] == 1
        transcript = json.loads((tmp_path / result["transcript"]).read_text(encoding="utf-8"))
        assert transcript["tool_calls"][0]["name"] == name


def test_stdio_server_start_timeout_is_reported_and_reaped(tmp_path):
    def script(agent, turn, messages, blocked):
        pytest.fail("the model should not be called when server initialization stalls")

    code = "import os, pathlib, sys, time; pathlib.Path(sys.argv[1]).write_text(str(os.getpid())); time.sleep(30)"
    command = shlex.join([sys.executable, "-c", code, str(tmp_path / "{identity}")])
    summary, requests = _invoke(tmp_path, script, options=("--server-command", command, "--tool-timeout", "0.7"))
    assert requests == {}
    for result in summary["agents"].values():
        pid = (tmp_path / result["identity"]).read_text(encoding="utf-8")
        assert not Path("/proc", pid).exists()
        assert result["end_reason"] == "tool_timeout" and result["turns"] == 0


def test_excessively_nested_model_reply_is_a_model_error(tmp_path):
    def script(agent, turn, messages, blocked):
        return 200, b"[" * 20000 + b"0" + b"]" * 20000

    factory, *_ = _fake_sessions(tmp_path)
    summary, _ = _invoke(tmp_path, script, factory=factory)
    assert all(m["end_reason"] == "model_error" for m in summary["agents"].values())


@pytest.mark.parametrize("phase", ("model", "between", "peers", "close"))
def test_sigterm_cleans_up_children(tmp_path, phase):
    active = threading.Event()
    release = tmp_path / "release"
    pid_file = tmp_path / "between.pid"
    closing = tmp_path / "closing"
    peers = set()
    lock = threading.Lock()

    def script(agent, turn, messages, blocked):
        if phase == "model":
            active.set()
            blocked.wait(20)
            return None
        if phase == "peers" and agent != "A":
            with lock:
                peers.add(agent)
                if len(peers) == 2:
                    active.set()
            blocked.wait(20)
            return None
        if turn == 1:
            return _assistant(turn, [_submit(job, fix) for job, fix in zip(JOBS[agent], FIXES)])
        return _assistant(turn, text="Done.")

    with _model(script) as (url, _):
        server = "from mcp.server.mcpserver import MCPServer; MCPServer('test').run()"
        if phase == "close":
            server += "; import pathlib, sys, time; pathlib.Path(sys.argv[2]).touch(); time.sleep(30)"
        argv = [
            sys.executable, "-m", "failure_memory.run", "--arm", "search", "--model-url", url,
            "--out", str(tmp_path / "runs.jsonl"), "--server-command",
            shlex.join([sys.executable, "-c", server, "{identity}", str(closing)]),
        ]
        if phase == "between":
            code = (
                "from pathlib import Path; import os, sys, time\n"
                "Path(sys.argv[1]).write_text(str(os.getpid()))\n"
                "for _ in range(200):\n"
                "    if Path(sys.argv[2]).exists(): break\n"
                "    time.sleep(0.05)\n"
            )
            argv += ["--between", shlex.join([sys.executable, "-c", code, str(pid_file), str(release)])]
        error_path = tmp_path / "stderr"
        with error_path.open("wb") as errors, subprocess.Popen(
            argv, cwd=DEMO, start_new_session=True, stderr=errors
        ) as process:
            try:
                if phase in ("model", "peers"):
                    assert active.wait(10), process.poll()
                else:
                    marker = closing if phase == "close" else pid_file
                    deadline = time.monotonic() + 10
                    while not marker.exists() and process.poll() is None and time.monotonic() < deadline:
                        time.sleep(0.02)
                    assert marker.exists(), process.poll()
                children = (Path("/proc") / str(process.pid) / "task" / str(process.pid) / "children").read_text()
                assert children.split()
                process.terminate()
                if phase in ("between", "close"):
                    process.send_signal(signal.SIGINT)
                process.wait(timeout=10)
                assert all(not Path("/proc", pid).exists() for pid in children.split())
                assert process.returncode != 0
                assert not (tmp_path / "runs.jsonl").exists()
            finally:
                release.touch()
                if process.poll() is None:
                    process.kill()
                    process.wait(5)


@pytest.mark.parametrize("middle", ("tool", "ordinary"))
def test_cut_streak_resets_between_cut_replies(tmp_path, middle):
    def script(agent, turn, messages, blocked):
        if turn in (1, 2, 4, 5):
            return _assistant(turn, text="", finish_reason="length")
        if turn == 3 and middle == "tool":
            return _assistant(turn, [_call("context_status", {})])
        if turn == 6:
            return _assistant(turn, [_submit(job, fix) for job, fix in zip(JOBS[agent], FIXES)])
        return _assistant(turn, text="Done.")

    factory, *_ = _fake_sessions(tmp_path)
    summary, _ = _invoke(tmp_path, script, factory=factory)
    for result in summary["agents"].values():
        assert (result["end_reason"], result["turns"], result["cut_replies"]) == ("jobs_completed", 7, 4)


@pytest.mark.parametrize("twice", (False, True))
async def test_cancel_during_command_launch_still_reaps_child(monkeypatch, twice):
    from failure_memory import transport

    spawn = asyncio.create_subprocess_exec
    started = asyncio.Event()
    release_handle = asyncio.Event()
    process = None

    async def delayed_handle(*argv, **options):
        nonlocal process
        process = await spawn(*argv, **options)
        started.set()
        await release_handle.wait()
        return process

    monkeypatch.setattr(asyncio, "create_subprocess_exec", delayed_handle)
    task = asyncio.create_task(transport.command([sys.executable, "-c", "import time; time.sleep(20)"], 10))
    try:
        await asyncio.wait_for(started.wait(), 5)
        task.cancel()
        await asyncio.sleep(0)
        if twice:
            task.cancel()
            await asyncio.sleep(0)
        release_handle.set()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(task, 5)
        assert process.returncode is not None
        assert not Path("/proc", str(process.pid)).exists()
    finally:
        release_handle.set()
        if process is not None and process.returncode is None:
            try:
                process.kill()
            except ProcessLookupError:
                pass
            await process.wait()


def test_signals_across_slow_stdio_start_stop_before_later_phases(tmp_path):
    def script(agent, turn, messages, blocked):
        if agent == "A":
            blocked.wait(10)
            return None
        return _assistant(turn, text="Done.")

    server = tmp_path / "server.py"
    server.write_text(
        "import os, sys, time\n"
        "from pathlib import Path\n"
        "identity, directory = sys.argv[1:]\n"
        "pid_file = Path(directory) / identity.rsplit('-', 1)[1]\n"
        "temp = pid_file.with_suffix('.tmp')\n"
        "temp.write_text(str(os.getpid()))\n"
        "temp.replace(pid_file)\n"
        "time.sleep(0.4)\n"
        "from mcp.server.mcpserver import MCPServer\n"
        "MCPServer('slow').run()\n",
        encoding="utf-8",
    )

    def attempt(case):
        first, delay, again = case
        directory = tmp_path / f"{first.name}-{delay}-{again}"
        directory.mkdir()
        out = directory / "runs.jsonl"
        marker = directory / "between"
        command = shlex.join([sys.executable, str(server), "{identity}", str(directory)])
        between = shlex.join([sys.executable, "-c", "import pathlib,sys; pathlib.Path(sys.argv[1]).touch()",
                              str(marker)])
        argv = [sys.executable, "-m", "failure_memory.run", "--arm", "search", "--model-url", url,
                "--out", str(out), "--server-command", command, "--between", between]
        with (directory / "stderr").open("wb") as errors, subprocess.Popen(
            argv, cwd=DEMO, stderr=errors, start_new_session=True
        ) as runner:
            try:
                first_pid = directory / "A"
                deadline = time.monotonic() + 8
                while not first_pid.exists() and runner.poll() is None and time.monotonic() < deadline:
                    time.sleep(0.005)
                assert first_pid.exists(), case
                time.sleep(delay)
                runner.send_signal(first)
                if again:
                    runner.send_signal(signal.SIGINT if first == signal.SIGTERM else signal.SIGTERM)
                runner.wait(timeout=8)
                assert runner.returncode != 0, case
                assert not out.exists() or not out.read_bytes(), case
                assert not marker.exists(), case
                assert not (directory / "B").exists() and not (directory / "C").exists(), case
                assert not Path("/proc", first_pid.read_text()).exists(), case
            finally:
                if runner.poll() is None:
                    runner.kill()
                    runner.wait(5)
                for label in ("A", "B", "C"):
                    pid_file = directory / label
                    if pid_file.exists():
                        pid = int(pid_file.read_text())
                        try:
                            cmdline = Path("/proc", str(pid), "cmdline").read_bytes().split(b"\0")
                            if os.fsencode(directory) in cmdline:
                                os.kill(pid, signal.SIGKILL)
                        except (FileNotFoundError, ProcessLookupError):
                            pass

    times = ((0, False), (0.02, False), (0.10, True), (0.25, False), (0.40, False), (0.65, False))
    cases = [(sig, delay, again) for sig in (signal.SIGINT, signal.SIGTERM) for delay, again in times]
    with _model(script) as (url, _), ThreadPoolExecutor(max_workers=5) as pool:
        list(pool.map(attempt, cases))


def test_stop_while_waiting_to_publish_leaves_prior_lines_intact(tmp_path):
    output = tmp_path / "runs.jsonl"
    original = b'{"prior": true}\n'
    output.write_bytes(original)
    both_peers_answered = threading.Event()
    peers = set()

    def script(agent, turn, messages, blocked):
        if turn == 2 and agent != "A":
            with lock:
                peers.add(agent)
                if len(peers) == 2:
                    both_peers_answered.set()
        return _assistant(turn, text="Done.")

    lock = threading.Lock()
    with output.open("ab") as locked, _model(script) as (url, _):
        fcntl.flock(locked, fcntl.LOCK_EX)
        command = shlex.join([sys.executable, "-c", "from mcp.server.mcpserver import MCPServer; MCPServer('test').run()",
                              "{identity}"])
        argv = [sys.executable, "-m", "failure_memory.run", "--arm", "search", "--model-url", url,
                "--out", str(output), "--server-command", command]
        with (tmp_path / "stderr").open("wb") as errors, subprocess.Popen(
            argv, cwd=DEMO, stderr=errors, start_new_session=True
        ) as runner:
            try:
                assert both_peers_answered.wait(15)
                deadline = time.monotonic() + 5
                while len(list(tmp_path.glob("runs.*.json"))) < 3 and time.monotonic() < deadline:
                    time.sleep(0.01)
                assert len(list(tmp_path.glob("runs.*.json"))) == 3
                runner.terminate()
                runner.wait(timeout=3)
                assert runner.returncode != 0
                assert output.read_bytes() == original
            finally:
                if runner.poll() is None:
                    runner.kill()
                    runner.wait(5)


def test_trace_arguments_are_counted_as_searchable_attributes():
    from failure_memory.audit import StoredRecord, wrong_complete
    from failure_memory.run import Agent

    trace = {"trace_id": "workflow-5", "span_id": "step-3"}
    receipt = {"story": "notes", "time": "50", "client_id": "1", "index": "0"}
    agent = Agent("A", "test", [])
    agent.contexts["session"] = {"chronicle": "chronolog", "agent": "A"}
    agent.remember({
        "name": "context_remember", "arguments": {"session_handle": "session", "kind": "failure", **trace},
        "body": {"original_ack_received": True, "receipt": receipt}, "finished_at_ns": 10,
    })
    loader = StoredRecord.from_receipt({"chronicle": "chronolog", "kind": "failure", **trace}, receipt, 10)
    answer = {"verdict": "complete", "searched_through": "100", "events": []}
    for record in [*agent.stored.values(), loader]:
        for name, value in trace.items():
            call = {"arguments": {"attributes": {name: value}}, "started_at_ns": 20, "body": answer}
            assert wrong_complete(call, [record], "chronolog")


@pytest.mark.parametrize("boundary", ["list", "call"])
def test_signal_as_mcp_reply_finishes_stops_before_more_work(tmp_path, monkeypatch, boundary):
    from types import SimpleNamespace

    from failure_memory import run

    stop = run._RunStop()
    model_turns, tool_calls, sessions = [], [], []

    class Client:
        async def list_tools(self):
            reply = SimpleNamespace(
                tools=[SimpleNamespace(name="probe", description="", input_schema={"type": "object"})],
                next_cursor=None,
            )
            if boundary == "list":
                signal.raise_signal(signal.SIGINT)
            return reply

        async def call_tool(self, name, args):
            tool_calls.append(name)
            reply = CallToolResult(content=[TextContent(type="text", text="{}")])
            if boundary == "call" and len(tool_calls) == 1:
                # Cancel the waiter before its done callback runs. On Python
                # 3.10 wait_for can return this reply and consume the cancel.
                signal.raise_signal(signal.SIGINT)
            return reply

    @asynccontextmanager
    async def factory(label, identity):
        sessions.append(("open", label))
        try:
            yield Client()
        finally:
            sessions.append(("close", label))

    async def model(agent, args):
        model_turns.append(agent.label)
        calls = [_call("probe", {}), _call("probe", {})] if len(model_turns) == 1 else []
        return _assistant(len(model_turns), calls)["choices"][0]["message"], False

    monkeypatch.setattr(run, "_model_reply", model)
    previous = signal.signal(signal.SIGINT, stop.request)
    out = tmp_path / "runs.jsonl"
    try:
        with pytest.raises(SystemExit) as exited:
            run.main(["--arm", "search", "--out", str(out), "--model-url", "http://127.0.0.1/v1"],
                     session_factory=factory, stop=stop)
    finally:
        signal.signal(signal.SIGINT, previous)
    assert exited.value.code == 130
    assert sessions == [("open", "A"), ("close", "A")]
    assert not out.exists()
    assert model_turns == (["A"] if boundary == "call" else [])
    assert tool_calls == (["probe"] if boundary == "call" else [])
