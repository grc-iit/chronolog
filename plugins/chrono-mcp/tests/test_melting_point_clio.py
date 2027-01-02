"""Check how the melting point demo drives CLIO, with a small server that answers like CLIO's."""

import copy
import json
import os
from pathlib import Path
import re
import socket
import sys
import time

import pytest


HERE = Path(__file__).resolve().parent
DEMO = HERE.parent / "demo"
sys.path[:0] = [str(DEMO), str(HERE)]

from failure_memory.demo import CHILD_TAG
from melting_point import clio, demo
from melting_point.clio import DENIED_TOOLS, ClioSessions, tool_calls, toolset_problems


DATA = HERE / "melting_point_clio_session.json"
GOOD = ["chronolog_context_open", "chronolog_context_remember", "chronolog_context_search", "chronolog_context_recall",
        "chronolog_context_follow", "chronolog_context_close", "lammps_submit_run", "lammps_run_status",
        "lammps_stop_run", "lammps_list_my_runs", "write_todos", "search_tools"]
SERVERS = {"chronolog": "http://127.0.0.1:1/mcp", "lammps": "http://127.0.0.1:2/mcp"}

# Stands in for CLIO's Python: "-c ... mcp trust --yes" and "-m clio_agent.gact". behaviour.json says what is slow.
FAKE_CLIO = f"""#!{sys.executable}
import json, os, sys
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
root = Path({{root!r}})
def note(**entry):
    with (root / "seen.jsonl").open("a") as out:
        out.write(json.dumps(entry) + "\\n")
arguments = sys.argv[1:]
if arguments[-2:] == ["trust", "--yes"]:
    note(what="trust", arguments=arguments, cwd=os.getcwd(), environment=dict(os.environ))
    sys.exit(0)
behaviour = json.loads((root / "behaviour.json").read_text())
note(what="server", arguments=arguments, environment=dict(os.environ), pid=os.getpid())
state = {{"polls": 0, "status": "idle", "sessions": 0}}
class Handler(BaseHTTPRequestHandler):
    def log_message(self, *_): pass
    def answer(self, code, body=None):
        data = b"" if body is None else json.dumps(body).encode()
        self.send_response(code); self.send_header("Content-Length", str(len(data))); self.end_headers()
        self.wfile.write(data)
    def do_GET(self):
        path = self.path
        if path.startswith("/v1/mcp/servers"):
            state["polls"] += 1
            ready = state["polls"] > behaviour.get("not_ready", 0)
            note(what="servers", path=path, ready=ready)
            return self.answer(200, {{"servers": [
                {{"name": name, "status": "ready" if ready else "starting", "tools_count": 4 if ready else 0}}
                for name in behaviour.get("servers", ["chronolog", "lammps"])]}})
        if path.endswith("/export"):
            return self.answer(200, json.loads((root / "export.json").read_text()))
        if path.startswith("/v1/sessions/"):
            return self.answer(200, {{"id": path.split("/")[3], "status": state["status"]}})
        self.answer(200, {{"workspaces": []}})
    def do_POST(self):
        body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        note(what="post", path=self.path, body=body)
        if self.path == "/v1/workspaces":
            return self.answer(200, {{"id": "ws_1"}})
        if self.path == "/v1/sessions":
            state["sessions"] += 1
            return self.answer(200, {{"id": "sess_%d" % state["sessions"]}})
        if self.path.endswith("/messages"):
            refusals = behaviour.get("refusals", [])
            if refusals:
                code, detail = refusals.pop(0)
                return self.answer(code, {{"detail": detail}})
            state["status"] = behaviour.get("status", "running")
            return self.answer(202, {{"id": "msg_1"}})
        state["status"] = "cancelled"
        self.answer(204)
ThreadingHTTPServer(("127.0.0.1", int(arguments[arguments.index("--port") + 1])), Handler).serve_forever()
"""


class Clio:
    def __init__(self, root):
        self.root = root
        self.python = root / "python3.14"
        self.python.write_text(FAKE_CLIO.replace("{root!r}", repr(str(root))).replace("{{", "{").replace("}}", "}"))
        self.python.chmod(0o755)
        self.behave()
        self.export(json.loads(DATA.read_text()))

    def behave(self, **behaviour):
        (self.root / "behaviour.json").write_text(json.dumps(behaviour))

    def export(self, export):
        (self.root / "export.json").write_text(json.dumps(export))

    def seen(self, what):
        return [entry for entry in map(json.loads, (self.root / "seen.jsonl").read_text().splitlines())
                if entry["what"] == what]

    def posted(self, end):
        return [entry["body"] for entry in self.seen("post") if entry["path"].endswith(end)]


@pytest.fixture
def fake(tmp_path, monkeypatch):
    monkeypatch.setattr(clio, "POLL_SECONDS", 0.01)
    monkeypatch.setattr(clio, "BUSY_SECONDS", 1)
    return Clio(tmp_path)


@pytest.fixture
def start(fake, tmp_path, monkeypatch):
    opened = []
    # What the user's own shell has set must not reach the server.
    monkeypatch.setenv("CLIO_AGENT_HOME", "/somewhere/else")
    monkeypatch.setenv("OPENAI_API_KEY", "secret")

    def launch(**options):
        opened.append(ClioSessions(fake.python, tmp_path / "home", tmp_path / "work", model_url="http://127.0.0.1:9/v1",
                                   model="a-model", context_window=131072, tag="tag-1", **options))
        return opened[-1]
    (tmp_path / "work").mkdir()
    yield launch
    for sessions in opened:
        sessions.close()


def test_the_thinking_level_is_passed_to_clio(start, fake):
    start(thinking="low")
    [server] = fake.seen("server")
    assert server["environment"]["CLIO_LM_THINKING_LEVEL"] == "low"


def test_the_server_gets_only_the_listed_environment(start, fake, tmp_path):
    start()
    [server] = fake.seen("server")
    environment = {key: value for key, value in server["environment"].items() if key != "LC_CTYPE"}  # Python sets it.
    permissions = json.loads(environment.pop("CLIO_TOOLS_PERMISSIONS"))
    assert permissions == dict.fromkeys((*DENIED_TOOLS, *clio.TASK_TOOLS), "deny")
    assert environment == {
        "PATH": "/usr/bin:/bin", "HOME": str(tmp_path / "home/user"), "CLIO_AGENT_HOME": str(tmp_path / "home/clio"),
        "TMPDIR": str(tmp_path / "work/clio-tmp"), "LANG": "C.UTF-8", "CLIO_LM_PROVIDER": "llama_cpp",
        "CLIO_LM_API_BASE": "http://127.0.0.1:9/v1", "CLIO_LM_MODEL": "a-model", "CLIO_LM_CONTEXT_WINDOW": "131072",
        "CLIO_MCP_INSTALL_PREBUILD": "0", "CLIO_BROWSER_PREPARE_AT_START": "0",
        "CLIO_TOOLS_DEFERRAL": "false", CHILD_TAG: "tag-1"}
    assert server["arguments"][:5] == ["-I", "-B", "-m", "clio_agent.gact", "--host"]
    assert server["arguments"][5] == "127.0.0.1"
    assert (tmp_path / "home").stat().st_mode & 0o777 == 0o700


def test_the_denied_tools_cover_what_matters():
    assert {"chronolog_instance_control", "spawn_agent_task", "spawn_agents_parallel", "fork", "session_search",
            "fs_read_file", "web_search", "browser_open", "shell_bash", "run_python"} <= set(DENIED_TOOLS)
    assert len(DENIED_TOOLS) == len(set(DENIED_TOOLS)) == 109
    assert not any(clio.allowed(name, SERVERS) for name in DENIED_TOOLS)


def test_a_session_gets_a_new_trusted_workspace(start, fake):
    sessions = start()
    names = [sessions.start(agent, SERVERS, "find it") for agent in ("agent-a", "agent-b", "agent-b")]
    assert names == ["agent-a-session-1", "agent-b-session-1", "agent-b-session-2"]
    roots = [body["root_path"] for body in fake.posted("/workspaces")]
    assert len(set(roots)) == 3 and [entry["cwd"] for entry in fake.seen("trust")] == roots
    text = (Path(roots[0]) / ".clio-agent/shared/mcp.yaml").read_text()
    assert text == ("mcp_servers:\n"
                    "  chronolog:\n    url: http://127.0.0.1:1/mcp\n    always_load: true\n"
                    "  lammps:\n    url: http://127.0.0.1:2/mcp\n    always_load: true\n")
    assert fake.posted("/sessions")[0] == {"workspace_id": "ws_1", "title": "agent-a-session-1",
                                           "approval_mode": "bypass"}
    assert fake.posted("/messages")[0] == {"parts": [{"type": "text", "text": "find it"}], "delivery": "start"}
    order = [entry["what"] if entry["what"] != "post" else entry["path"] for entry in map(
        json.loads, (fake.root / "seen.jsonl").read_text().splitlines())]
    assert order.index("trust") < order.index("/v1/workspaces")


def test_the_first_message_waits_for_the_servers_and_the_catalog(start, fake):
    fake.behave(not_ready=2, refusals=[(503, "agent_bootstrap_syncing"), (503, "agent_not_available")])
    sessions = start()
    session = sessions.start("agent-a", SERVERS, "find it")
    assert [entry["ready"] for entry in fake.seen("servers")][:3] == [False, False, True]
    assert len(fake.posted("/messages")) == 3
    assert sessions.running(session)


@pytest.mark.parametrize("behaviour,reason", [
    ({"not_ready": 10**6}, "its MCP servers were not ready"),
    ({"servers": ["chronolog"]}, "its MCP servers were not ready"),
    ({"refusals": [(503, "agent_bootstrap_syncing")] * 10**4}, "agent_bootstrap_syncing"),
    ({"refusals": [(400, "bad request")]}, "bad request")])
def test_no_start_within_the_limit_is_technical(start, fake, monkeypatch, behaviour, reason):
    monkeypatch.setattr(clio, "NEW_HOME_SECONDS", 0.3)
    fake.behave(**behaviour)
    sessions = start()
    session = sessions.start("agent-a", SERVERS, "find it")
    assert not sessions.running(session)
    [text] = sessions.technical(session)
    assert reason in text and sessions.calls(session) == [] and sessions.answer(session) == ""


def test_calls_from_an_export():
    calls = tool_calls(json.loads(DATA.read_text()), "agent-a")
    assert [call["tool"] for call in calls[:3]] == ["context_remember", "submit_run", "context_follow"]
    first = calls[0]
    assert first["agent"] == "agent-a" and first["arguments"]["kind"] == "plan"
    assert first["answer"]["verdict"] == "durable" and first["answer"]["receipt"]["story"] == "campaign"
    assert 1798499880 * 10**9 < first["started_at_ns"] <= first["finished_at_ns"] < 1798499881 * 10**9
    assert calls[1]["answer"]["run"] == "agent-a-1"


def test_a_call_that_did_not_finish_or_gave_no_json():
    export = json.loads(DATA.read_text())
    export["tool_records"][0]["event_ids"] = export["tool_records"][0]["event_ids"][:1]
    export["tool_records"][1]["output"] = "refused"
    calls = tool_calls(export, "agent-a")
    assert calls[0]["tool"] == "submit_run" and calls[0]["answer"] == "refused"
    assert len(calls) == len(export["tool_records"]) - 1


def test_a_call_that_clio_refused_has_an_error_and_no_output():
    export = json.loads(DATA.read_text())
    refused, history = export["tool_records"][:2]
    del refused["output"], refused["tool"]
    refused["error"] = "tasks must be a handle"
    del history["event_ids"], history["input"]  # From the messages alone, without times.
    calls = tool_calls(export, "agent-a")
    assert (calls[0]["tool"], calls[0]["answer"]) == ("", "tasks must be a handle")
    assert len(calls) == len(export["tool_records"]) - 1


def offered(*lists):
    return {"semantic_events": [{"event_type": "lm.call", "payload": {"prompt_shape": {
        "tools": [[name, 100] for name in names]}}} for names in lists]}


def test_the_right_tools_are_no_problem():
    assert toolset_problems(offered(GOOD, GOOD), SERVERS) == []


@pytest.mark.parametrize("tools,problem", [
    ([], "chronolog_context_open was not offered"), (GOOD[1:], "chronolog_context_open was not offered"),
    ([name for name in GOOD if name != "lammps_submit_run"], "lammps_submit_run was not offered"),
    (GOOD + ["web_search"], "web_search was offered"), (GOOD + ["new_tool"], "new_tool was offered")])
def test_wrong_tools_make_the_campaign_technical(tools, problem):
    assert problem in toolset_problems(offered(tools), SERVERS)
    assert problem in toolset_problems(offered(tools, tools), SERVERS)


def test_one_model_call_with_a_wrong_tool_is_enough():
    assert toolset_problems(offered(GOOD, GOOD + ["fork"], GOOD), SERVERS) == ["fork was offered"]


def test_a_model_call_without_tools_beside_good_ones_is_no_problem():
    assert toolset_problems(offered([], GOOD), SERVERS) == []


def test_a_session_without_a_model_call_is_a_problem():
    assert toolset_problems({"semantic_events": []}, SERVERS) == ["the model was never asked"]


def test_the_auditor_needs_no_runner_tools():
    only = {"chronolog": SERVERS["chronolog"]}
    assert toolset_problems(offered([name for name in GOOD if not name.startswith("lammps_")]), only) == []
    assert "lammps_submit_run was offered" in toolset_problems(offered(GOOD), only)


def test_the_trial_would_have_been_technical():
    found = toolset_problems(json.loads(DATA.read_text()), SERVERS)
    assert "fs_read_file was offered" in found and "chronolog_instance_control was offered" in found


def test_end_cancels_the_turn_and_keeps_the_calls(start, fake):
    export = json.loads(DATA.read_text())
    export["semantic_events"].pop()  # turn.completed
    for event in export["semantic_events"]:
        if event["event_type"] == "lm.call":
            event["payload"]["prompt_shape"]["tools"] = [[name, 1] for name in GOOD]
    fake.export(export)
    sessions = start()
    session = sessions.start("agent-a", SERVERS, "find it")
    before = time.monotonic()
    sessions.end(session)
    assert time.monotonic() - before < 5
    assert fake.posted("/cancel") == [{"children": "stop"}]
    assert not sessions.running(session)
    assert len(sessions.calls(session)) == 9
    assert sessions.technical(session) == []


@pytest.mark.parametrize("ended", [True, False])
def test_a_server_that_dies_after_a_session_makes_the_campaign_technical(ended, start, fake):
    sessions = start()
    session = sessions.start("agent-b", SERVERS, "find it")
    if ended:
        sessions._ended.add(session)
    sessions._process.kill()
    sessions._process.wait()
    assert (sessions.calls(session), sessions.answer(session)) == ([], "")
    assert sessions.tokens(session) == {"input": 0, "output": 0}
    [problem] = sessions.technical(session)
    assert "CLIO ended with status -9" in problem and session in problem


def test_answer_tokens_and_a_failed_turn(start, fake):
    sessions = start()
    session = sessions.start("agent-a", SERVERS, "find it")
    assert sessions.answer(session).startswith("All four runs are complete")
    # CLIO's own sum is 0 when a session was ended.
    export = json.loads(DATA.read_text())
    export["session"].update(tokens_input=0, tokens_output=0)
    for event in export["semantic_events"]:
        if event["event_type"] == "lm.call":
            event["payload"]["usage"] = {"input_tokens": 1000, "output_tokens": 20, "cache_read_tokens": 900}
    fake.export(export)
    assert sessions.tokens(session) == {"input": 2000, "output": 40}
    for event in export["semantic_events"]:
        if event["event_type"] == "turn.completed":
            event.update(event_type="turn.failed", summary="CLIO turn failed: model unreachable.")
    fake.export(export)
    assert any("model unreachable" in text for text in sessions.technical(session))


def test_a_session_whose_turn_failed_is_over(start, fake):
    fake.behave(status="error")
    sessions = start()
    assert not sessions.running(sessions.start("agent-a", SERVERS, "find it"))


def test_a_server_that_does_not_start_is_an_error(start, fake):
    fake.python.write_text("#!/bin/sh\necho no such module >&2\nexit 2\n")
    with pytest.raises(RuntimeError, match="CLIO.*status 2"):
        start()


def test_close_ends_the_server(start, fake):
    sessions = start()
    sessions.close()
    with pytest.raises(ProcessLookupError):
        os.kill(fake.seen("server")[0]["pid"], 0)


def test_the_data_names_no_person_or_path():
    text = DATA.read_text().lower()
    assert "/home/" not in text and "/tmp/" not in text
    assert not re.search(r"[\w.]+@[\w.]+\.\w+", text)
    assert socket.gethostname().lower() not in text


@pytest.mark.parametrize("arguments,text", [
    (["--agent", "clio"], "--model-url and --model"), (["--agent", "clio", "--model", "m"], "--model-url and --model"),
    (["--model", "m", "--model-url", "http://127.0.0.1:9/v1"], "--agent clio")])
def test_options(arguments, text, monkeypatch, capsys, tmp_path):
    monkeypatch.setenv("WORK_DIR", str(tmp_path))
    with pytest.raises(SystemExit):
        demo.main(["--lammps-python", "/x", *arguments])
    assert text in capsys.readouterr().err


def test_the_model_is_checked_before_the_lock(monkeypatch, tmp_path, capsys):
    asked = []
    monkeypatch.setenv("WORK_DIR", str(tmp_path))
    monkeypatch.setattr(demo, "required_programs", lambda install: None)
    monkeypatch.setattr(demo, "find_lammps", lambda python: None)
    monkeypatch.setattr(demo, "load_reference", lambda: {})
    monkeypatch.setattr(demo, "daemon_lock", lambda: pytest.fail("took the lock"))

    def refuse(url, model, timeout, max_tokens):
        asked.append((url, model))
        raise RuntimeError("Model preflight failed: nothing listens")
    monkeypatch.setattr(demo, "check_model", refuse)
    options = ["--lammps-python", "/x", "--agent", "clio", "--model", "m", "--model-url", "http://127.0.0.1:9/v1"]
    assert demo.main([*options, "--clio-python", "/no/such/python"]) == 1
    assert "/no/such/python" in capsys.readouterr().err and not asked
    assert demo.main([*options, "--clio-python", sys.executable]) == 1
    assert asked == [("http://127.0.0.1:9/v1", "m")]
    assert "nothing listens" in capsys.readouterr().err


def test_the_test_data_is_not_changed_by_reading_it():
    export = json.loads(DATA.read_text())
    before = copy.deepcopy(export)
    tool_calls(export, "agent-a"), toolset_problems(export, SERVERS)
    assert export == before


TASK_TOOL_NAMES = ("chronolog_context_task_claim", "chronolog_context_task_extend", "chronolog_context_task_end",
                   "chronolog_context_tasks")


def test_the_task_tools_are_denied_unless_the_agents_claim(start, fake):
    start()
    permissions = json.loads(fake.seen("server")[0]["environment"]["CLIO_TOOLS_PERMISSIONS"])
    assert all(permissions[name] == "deny" for name in TASK_TOOL_NAMES)
    assert not any(clio.allowed(name, SERVERS) for name in TASK_TOOL_NAMES)


def test_agents_that_claim_get_the_task_tools(start, fake):
    start(agent_claims=True)
    permissions = json.loads(fake.seen("server")[0]["environment"]["CLIO_TOOLS_PERMISSIONS"])
    assert not set(TASK_TOOL_NAMES) & set(permissions)
    assert permissions["web_search"] == "deny"
    assert all(clio.allowed(name, SERVERS, agent_claims=True) for name in TASK_TOOL_NAMES)
    assert not clio.allowed("web_search", SERVERS, agent_claims=True)


def test_a_missing_or_extra_task_tool_is_a_toolset_problem():
    servers = ("chronolog",)
    offered = [*clio.NEEDED["chronolog"]]

    def export(names):
        return {"semantic_events": [{"event_type": "lm.call", "payload": {"prompt_shape": {"tools": names}}}]}

    assert toolset_problems(export(offered), servers) == []
    assert toolset_problems(export(offered + [TASK_TOOL_NAMES[0]]), servers) == [
        "chronolog_context_task_claim was offered"]
    assert toolset_problems(export(offered + list(TASK_TOOL_NAMES)), servers, agent_claims=True) == []
    both = ("chronolog", "lammps")
    working = [name for server in both for name in clio.NEEDED[server]]
    assert toolset_problems(export(working), both, agent_claims=True) == [
        f"{name} was not offered" for name in TASK_TOOL_NAMES]
    # The auditor has no runner and no identity, so it need not be offered them.
    assert toolset_problems(export(offered), servers, agent_claims=True) == []
