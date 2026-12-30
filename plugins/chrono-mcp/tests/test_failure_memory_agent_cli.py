"""Exercise both program launchers with fake executables and a fake MCP server."""

from contextlib import asynccontextmanager
import json
import os
from pathlib import Path
import shlex
import sys
import time
from types import SimpleNamespace
from unittest.mock import AsyncMock

import anyio
from mcp.shared.message import SessionMessage
from mcp.types import JSONRPCNotification, JSONRPCRequest
import pytest

from tests.test_failure_memory_run import DEMO, FIXES, _assistant, _fake_sessions, _invoke, _submit
from failure_memory import agent_cli, demo, run


SERVER = """
import asyncio
import os
from pathlib import Path
import sys
from mcp.server.mcpserver import MCPServer
import time

pid_dir, identity = sys.argv[1:]
(Path(pid_dir) / (identity + ".server.pid")).write_text(str(os.getpid()))
(Path(pid_dir) / (identity + ".bridge.pid")).write_text(str(os.getppid()))
mode = (Path(pid_dir) / "mode").read_text()
if mode == "faults" and identity.endswith("-A"):
    sys.exit("fake ChronoLog startup failed")
mcp = MCPServer("fake ChronoLog")

@mcp.tool()
async def context_open():
    if mode in ("faults", "unfinished", "typed-faults"):
        await asyncio.sleep(30)
    return '{"verdict":"open","session_handle":"handle","chronicle":"chronolog","agent":"demo"}'

@mcp.tool()
def context_remember(session_handle: str, kind: str, note: str):
    time.sleep(0.05)
    return ('{"original_ack_received":true,"receipt":'
            '{"story":"notes","time":"123","client_id":1,"index":0}}')

@mcp.tool()
async def context_search(kinds: list[str]):
    if kinds == ["die-after-reply"]:
        asyncio.get_running_loop().call_later(0.05, os._exit, 3)
    return '{"verdict":"complete","answer_complete":true,"searched_through":"999","events":[]}'

@mcp.tool()
def instance_control():
    raise AssertionError("instance tool should be hidden")

@mcp.tool()
def instance_list():
    raise AssertionError("instance tool should be hidden")

mcp.run()
"""

PROGRAM = r"""
import asyncio
import json
import os
from pathlib import Path
import re
import sys

from mcp import ClientSession, StdioServerParameters, stdio_client

argv = sys.argv[1:]
claude = Path(sys.argv[0]).name == "claude"
here = Path(sys.argv[0]).parent
mode = (here / "mode").read_text()
jobs = json.load(sys.stdin)
label = {"spring-tow": "A", "summer-tow": "B", "autumn-tow": "C"}[jobs[0]["name"]]
keys = ("ANTHROPIC_API_KEY", "OPENAI_API_KEY", "CLAUDE_CODE_FAKE", "CODEX_API_KEY",
        "LD_LIBRARY_PATH", "PYTHONPATH")
assert all(key not in os.environ for key in keys)
assert not list(Path.cwd().iterdir())
(here / (label + ".cli.pid")).write_text(str(os.getpid()))

def event(type, **fields):
    print(json.dumps(dict(type=type, **fields), ensure_ascii=False), flush=True)

def initial(tools):
    if claude:
        names = ["mcp__demo__" + tool for tool in tools]
        event("system", subtype="init", tools=names + (["extra"] if mode == "tools" else []), apiKeySource="none")
    else:
        event("turn.started")
        if mode == "command":
            event("item.completed", item={"type": "command_execution"})

def finish():
    if claude:
        event("assistant", message={"id": "last", "model": "other" if mode == "model" else "test-model"})
        event("result", subtype="error_during_execution" if mode == "error" else "success",
              is_error=mode == "error", errors=["program error"] if mode == "error" else [],
              num_turns=30 if mode == "turns" else 2,
              usage={"input_tokens": 7, "cache_creation_input_tokens": 5,
                     "cache_read_input_tokens": 10, "output_tokens": 4})
    elif mode == "error":
        event("turn.failed", error={"message": "program error"})
    else:
        event("turn.completed", usage={"input_tokens": 22, "cached_input_tokens": 10, "output_tokens": 4})

async def submit(client):
    for job, fix in zip(jobs, ({"memory_gb": 64}, {"mpi_module": "openmpi/4.1"}, {"time_minutes": 30})):
        args = {**job, **fix}
        if claude:
            event("assistant", message={"id": "first", "model": "test-model",
                                       "content": [{"type": "tool_use", "name": "mcp__demo__submit_job",
                                                    "input": args}]})
        reply = await client.call_tool("submit_job", args)
        if mode != "faults":
            assert json.loads(reply.content[0].text)["outcome"] == "completed"

async def main():
    if claude:
        path = Path(argv[argv.index("--mcp-config") + 1])
        config = json.loads(path.read_text())["mcpServers"]["demo"]
        assert "fake-secret" not in path.read_text()
        assert argv[argv.index("--system-prompt") + 1].startswith("Complete all the assigned jobs.")
    else:
        settings = dict(argv[i + 1].split("=", 1) for i, arg in enumerate(argv) if arg == "-c")
        config = {key: json.loads(settings["mcp_servers.demo." + key]) for key in ("command", "args")}
        config["env"] = json.loads(re.sub(r'(\w+)=', r'"\1":', settings["mcp_servers.demo.env"]))
        assert json.loads(settings["developer_instructions"]).startswith("Complete all the assigned jobs.")
        assert "code_mode_host" not in argv
    assert "fake-secret" not in repr(argv)
    assert "UNRELATED" not in config["env"]
    assert config["env"]["CHRONOLOG_HOME"] == "fake-home"
    assert config["env"]["CHRONOLOG_FAILURE_MEMORY_RUN"] == "fake-tag"

    if mode == "startup-stderr" and label == "A":
        sys.exit("Error loading config.toml: unknown configuration field " + "x" * 300)
    if mode == "startup-stderr" and label == "B":
        initial([])
        if claude:
            event("assistant", message={"id": "login", "model": "<synthetic>",
                                       "content": [{"type": "text", "text": "Login expired"}]})
        else:
            event("turn.failed", error={"message": "Login expired"})
        return
    try:
        async with stdio_client(StdioServerParameters(**config)) as (read, write), ClientSession(read, write) as client:
            await client.initialize()
            offered = (await client.list_tools()).tools
            if mode == "complete":
                assert offered and all(tool.meta == {"anthropic/maxResultSizeChars": 200000} for tool in offered)
            tools = [tool.name for tool in offered]
            (here / (label + ".tools")).write_text(json.dumps(tools))
            initial(tools)
            if mode == "unreadable":
                print("unreadable event")
                return
            if mode == "timeout":
                event("assistant", message={"id": "partial", "model": "test-model", "usage": {"input_tokens": 3}})
                await asyncio.sleep(30)
            if mode == "unfinished":
                await client.call_tool("context_open", {})
            if mode == "faults":
                if label == "B":
                    first = await client.call_tool("context_search", {"kinds": ["die-after-reply"]})
                    assert not first.is_error
                    await asyncio.sleep(0.2)
                    await client.call_tool("context_search", {"kinds": ["failure"]})
                    await submit(client)
                elif label == "C":
                    try:
                        await asyncio.wait_for(client.call_tool("context_open", {}), 0.5)
                    except asyncio.TimeoutError:
                        finish()
                        os._exit(0)
            if mode == "typed-faults":
                if label == "A":
                    assert (await client.call_tool("context_open", {})).is_error
                elif label == "B":
                    log = Path(json.loads(Path(config["args"][-1]).read_text())["log"])
                    saved = log.with_suffix(".saved")
                    log.rename(saved)
                    log.mkdir()
                    try:
                        assert (await client.call_tool("submit_job", jobs[0])).is_error
                    finally:
                        log.rmdir()
                        saved.rename(log)
            if mode == "audit":
                if label == "A":
                    await client.call_tool("context_open", {})
                    await asyncio.gather(*(
                        client.call_tool("context_remember", {
                            "session_handle": "handle", "kind": "failure", "note": "a" + sep + "b"})
                        for sep in ("\u2028", "\u0085")
                    ))
                else:
                    await client.call_tool("context_search", {"kinds": ["failure"]})
            if mode == "wrong":
                reply = await client.call_tool("context_search", {"kinds": "wrong"})
                assert reply.is_error and reply.content[0].text.startswith("Error executing tool context_search")
                reply = await client.call_tool("submit_job", {**jobs[0], "name": "unknown"})
                assert reply.is_error and reply.content[0].text == "Use the name, app and size of an assigned job"
            if mode == "calls":
                for _ in range(57 if label == "C" else 60):
                    assert not (await client.call_tool("context_open", {})).is_error
                if label == "B":
                    reply = await client.call_tool("context_open", {})
                    assert reply.is_error and "60" in reply.content[0].text
            if mode in ("complete", "audit", "turns") or (mode == "calls" and label == "C"):
                await submit(client)
                if mode == "calls":
                    reply = await client.call_tool("context_open", {})
                    assert reply.is_error and "60" in reply.content[0].text
    except Exception:
        if mode != "faults" or label != "A":
            raise
        # A program can continue without tools if the server could not start.
        initial([])
    if mode == "nonzero":
        sys.exit("the program failed")
    finish()

asyncio.run(main())
"""


@pytest.fixture
def bridge(tmp_path, monkeypatch):
    args = SimpleNamespace(
        label="A",
        identity="test-A",
        jobs=[],
        calls=tmp_path / "calls",
        log=tmp_path / "log",
    )

    @asynccontextmanager
    async def client(*_):
        yield

    monkeypatch.setattr(agent_cli, "_stdio", client)
    monkeypatch.setattr(agent_cli, "_list_tools", AsyncMock(return_value=[]))
    return args


@pytest.mark.parametrize("raises", [False, True], ids=["returns", "raises"])
def test_cancelled_tool_call_keeps_only_started(bridge, monkeypatch, raises):
    @asynccontextmanager
    async def stdio_server():
        yield read, write

    async def send_call():
        await stdin.send(SessionMessage(JSONRPCRequest(jsonrpc="2.0", id=1, method="initialize", params={
            "protocolVersion": "2025-03-26", "capabilities": {}, "clientInfo": {"name": "test", "version": "1"},
        })))
        response = await stdout.receive()
        assert response.message.id == 1
        await stdin.send(SessionMessage(JSONRPCNotification(jsonrpc="2.0", method="notifications/initialized")))
        await stdin.send(SessionMessage(JSONRPCRequest(jsonrpc="2.0", id=2, method="tools/call", params={
            "name": "context_open", "arguments": {},
        })))
        async for _ in stdout:
            pass

    async def tool_call(detail, *_, started):
        started()
        stdin.close()
        try:
            await anyio.sleep_forever()
        except anyio.get_cancelled_exc_class():
            if raises:
                raise RuntimeError("tool failed")
            detail.update(wrong=False, result="tool returned")

    stdin, read = anyio.create_memory_object_stream(0)
    write, stdout = anyio.create_memory_object_stream(0)
    monkeypatch.setattr(agent_cli, "stdio_server", stdio_server)
    monkeypatch.setattr(agent_cli, "_tool_call", tool_call)

    async def serve():
        with anyio.fail_after(3):
            async with stdin, stdout, anyio.create_task_group() as group:
                group.start_soon(send_call)
                await agent_cli._serve(bridge)

    anyio.run(serve)

    assert [json.loads(line) for line in bridge.calls.read_text().splitlines()] == [
        {"tools": []},
        {"started": {"id": "1", "name": "context_open", "arguments": {}}},
    ]


def test_serve_ends_when_the_server_ends_first(bridge, monkeypatch):
    @asynccontextmanager
    async def stdio_server():
        yield read, write

    async def run_server(*_):
        await anyio.wait_all_tasks_blocked()

    async def serve():
        with anyio.fail_after(1):
            await agent_cli._serve(bridge)

    stdin, read = anyio.create_memory_object_stream(0)
    write, stdout = anyio.create_memory_object_stream(0)
    monkeypatch.setattr(agent_cli, "stdio_server", stdio_server)
    monkeypatch.setattr(agent_cli.Server, "run", run_server)
    with stdin, read, write, stdout:
        anyio.run(serve)
        assert stdin.statistics().open_receive_streams == 0


@pytest.fixture
def launch(tmp_path, monkeypatch):
    bindir = tmp_path / "bin"
    bindir.mkdir()
    for name in ("claude", "codex"):
        exe = bindir / name
        exe.write_text(f"#!{sys.executable}\n" + PROGRAM)
        exe.chmod(0o700)
    server = tmp_path / "server.py"
    server.write_text(SERVER)
    monkeypatch.setenv("PATH", str(bindir) + os.pathsep + os.environ["PATH"])
    monkeypatch.setenv("CHRONOLOG_HOME", "fake-home")
    monkeypatch.setenv(demo.CHILD_TAG, "fake-tag")
    monkeypatch.setenv("PYTHONPATH", str(DEMO))
    for key in ("ANTHROPIC_API_KEY", "OPENAI_API_KEY", "CLAUDE_CODE_FAKE", "CODEX_API_KEY", "UNRELATED"):
        monkeypatch.setenv(key, "fake-secret")

    def invoke(program, mode, arm="search"):
        (bindir / "mode").write_text(mode)
        if mode in ("timeout", "unfinished"):
            # The CLI, bridge, and fake server all start before the tested timeout.
            monkeypatch.setattr(agent_cli, "AGENT_TIMEOUT", 15)
        out = tmp_path / "run.jsonl"
        command = shlex.join([sys.executable, str(server), str(bindir), "{identity}"])
        def run_demo(args):
            with demo.started_model(args, tmp_path, None) as url:
                runner = demo.runner_command(args, sys.executable, url, arm, 54, "chronolog", shlex.split(command),
                                             [sys.executable, "-c", "pass"], tmp_path / "loader.jsonl", out)
                index = runner.index("--loader-log")
                timeout = ["--tool-timeout", "3"] if mode == "typed-faults" else []
                run.main(runner[3:index] + ["--out", str(out), *timeout])
            return 0

        monkeypatch.setenv("WORK_DIR", str(tmp_path))
        monkeypatch.setattr(demo, "run_demo", run_demo)
        assert demo.main(["--agent-cli", program, "--model", "test-model"]) == 0
        row = json.loads(out.read_text())
        return row, {label: json.loads((tmp_path / agent["transcript"]).read_text())
                     for label, agent in row["agents"].items()}

    return invoke


@pytest.mark.parametrize("program", ["claude", "codex"])
@pytest.mark.parametrize("arm", ["search", "no-search"])
def test_same_measures_and_tools(launch, tmp_path, program, arm):
    row, transcripts = launch(program, "complete", arm)
    factory, *_ = _fake_sessions(tmp_path)

    def script(agent, turn, messages, blocked):
        jobs = json.loads(messages[1]["content"])
        return _assistant(turn, [_submit(job, fix) for job, fix in zip(jobs, FIXES)] if turn == 1 else [])

    expected, _ = _invoke(tmp_path, script, arm=arm, factory=factory)
    assert row["temperature"] is None
    assert row["seed"] == 54
    assert "set by the program" in demo.format_table([json.dumps(row)])
    keep = tmp_path / "keep"
    keep.mkdir()
    demo.save_trial(tmp_path, keep)
    for label, agent in row["agents"].items():
        for key in ("jobs_completed", "submissions_until_success", "known_failures_repeated", "input_tokens",
                    "output_tokens", "tool_result_bytes", "wrong_tool_calls", "cut_replies", "end_reason",
                    "last_job_completed_turn"):
            assert agent[key] == expected["agents"][label][key], key
        assert agent["cached_input_tokens"] == 10
        assert agent["turns"] == (2 if program == "claude" else 1)
        names = {"context_open", "context_remember", "submit_job"}
        if arm == "search":
            names.add("context_search")
        assert {tool["function"]["name"] for tool in transcripts[label]["tools"]} == names
        assert (keep / tmp_path.name / Path(agent["transcript"]).with_suffix(".cli.jsonl")).stat().st_size > 0


def test_parallel_notes_with_unicode_reach_audit(launch):
    row, transcripts = launch("claude", "audit")
    calls = transcripts["A"]["tool_calls"]
    assert [call["id"] for call in calls] == list(map(str, range(1, 7)))
    assert {call["arguments"]["note"] for call in calls if call["name"] == "context_remember"} == {
        "a\u2028b", "a\u0085b",
    }
    assert all(a["finished_at_ns"] <= b["started_at_ns"] for a, b in zip(calls, calls[1:]))
    assert row["wrong_complete_answers"] == 2
    assert all(agent["end_reason"] == "jobs_completed" for agent in row["agents"].values())


@pytest.mark.parametrize("program", ["claude", "codex"])
def test_mcp_errors_exclude_the_run(launch, program):
    row, transcripts = launch(program, "faults")
    pairs, _, _ = demo.compare_runs([{**row, "arm": arm} for arm in demo.ARMS], [row["seed"]])
    assert not pairs
    assert {agent["end_reason"] for agent in row["agents"].values()} == {"server_error"}
    assert not transcripts["A"]["tools"]
    first, failed = transcripts["B"]["tool_calls"]
    assert first["name"] == "context_search" and not first["wrong"]
    assert failed["name"] == "context_search" and failed["error"]
    assert row["agents"]["B"]["jobs_completed"] == 0
    unanswered, = transcripts["C"]["tool_calls"]
    assert unanswered["name"] == "context_open" and "result" not in unanswered


def test_failed_startup_includes_program_diagnostics(launch):
    row, transcripts = launch("codex", "startup-stderr")
    assert row["agents"]["A"]["end_reason"] == row["agents"]["B"]["end_reason"] == "server_error"
    error = transcripts["A"]["error"]
    assert "MCP server did not list tools" in error
    assert "Error loading config.toml: unknown configuration field" in error
    assert len(error) == 300
    assert "Login expired" in transcripts["B"]["error"]


def test_tool_timeout_and_scheduler_error_keep_their_reason(launch):
    row, transcripts = launch("codex", "typed-faults")
    assert [row["agents"][label]["end_reason"] for label in "ABC"] == [
        "tool_timeout", "scheduler_error", "stopped_early",
    ]
    for label in "AB":
        call, = transcripts[label]["tool_calls"]
        assert call["end_reason"] == row["agents"][label]["end_reason"]


def test_call_limit_requires_refusal_and_open_jobs(launch, tmp_path):
    row, transcripts = launch("claude", "calls")
    assert [row["agents"][label]["end_reason"] for label in "ABC"] == [
        "stopped_early", "turn_limit", "jobs_completed",
    ]
    assert all(len(transcripts[label]["tool_calls"]) == 60 for label in "ABC")
    limit = {**_CLAUDE_RESULT, "subtype": "error_max_turns", "is_error": True}
    reason, _ = _events(tmp_path, "claude", [_INIT, limit], status=1, called=True)
    assert reason == "turn_limit"


def test_wrong_calls_keep_demo_answers(launch):
    row, transcripts = launch("codex", "wrong")
    for label, agent in row["agents"].items():
        assert agent["wrong_tool_calls"] == 2
        assert transcripts[label]["tool_calls"][0]["result"].startswith("Error executing tool context_search")
        assert "kinds" in transcripts[label]["tool_calls"][0]["result"]
        assert transcripts[label]["tool_calls"][1]["result"] == "Use the name, app and size of an assigned job"


@pytest.mark.parametrize("program,mode,reason,detail", [
    ("claude", "open", "stopped_early", None),
    ("claude", "error", "model_error", "program error"),
    ("codex", "error", "model_error", "program error"),
    ("codex", "nonzero", "model_error", "the program failed"),
    ("codex", "unreadable", "model_error", "output"),
    ("claude", "timeout", "model_timeout", None),
    ("codex", "unfinished", "model_timeout", None),
    ("claude", "turns", "jobs_completed", None),
    ("claude", "tools", "model_error", "extra"),
    ("claude", "model", "model_error", "other"),
    ("codex", "command", "model_error", "command_execution"),
])
def test_end_reasons(launch, tmp_path, program, mode, reason, detail):
    row, transcripts = launch(program, mode)
    for label, agent in row["agents"].items():
        assert agent["end_reason"] == reason, transcripts[label]["error"]
        if detail is not None:
            assert detail in transcripts[label]["error"]
        if mode == "timeout":
            assert agent["input_tokens"] == 3
        if mode == "unfinished":
            call, = transcripts[label]["tool_calls"]
            assert call["name"] == "context_open" and "result" not in call
    if mode in ("timeout", "unfinished"):
        pids = [int(path.read_text()) for path in (tmp_path / "bin").glob("*.pid")]
        assert len(pids) == 9
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline and any(_live(pid) for pid in pids):
            time.sleep(0.05)
        assert not any(_live(pid) for pid in pids)


def _live(pid):
    path = Path(f"/proc/{pid}/stat")
    try:
        return path.read_text().rsplit(")", 1)[1].split()[0] != "Z"
    except FileNotFoundError:
        return False


@pytest.mark.parametrize("options,diagnostic", [
    ([], "--model is required"),
    (["--model", "test-model", "--serve", "model.gguf"], "argument --serve: not allowed with argument --agent-cli"),
    (["--model", "test-model", "--model-url", "http://localhost"],
     "argument --model-url: not allowed with argument --agent-cli"),
])
def test_demo_cli_options(options, diagnostic, capsys):
    with pytest.raises(SystemExit, match="2"):
        demo.main(["--agent-cli", "claude", *options])
    assert diagnostic in capsys.readouterr().err


_INIT = {"type": "system", "subtype": "init", "tools": ["mcp__demo__submit_job"], "apiKeySource": "none"}
_CLAUDE_RESULT = {"type": "result", "subtype": "success", "num_turns": 30,
                  "usage": {"input_tokens": 7, "output_tokens": 4, "cache_read_input_tokens": 10}}
_CODEX_RESULT = {"type": "turn.completed", "usage": {"input_tokens": 17, "output_tokens": 4, "cached_input_tokens": 10}}
_RECONNECT = {"type": "error", "message": "Reconnecting... 1/5"}
_ITEM_ERROR = {"type": "item.completed", "item": {"type": "error", "message": "Code Mode is unavailable"}}


def _events(tmp_path, program, events, *, called=False, status=0, error=None, reason="model_error", refused=False):
    agent = run.Agent("A", "identity", [{"name": "job"}], cached_input_tokens=0)
    agent.tools = [{"function": {"name": "submit_job"}}]
    if called:
        agent.calls = [{"name": "submit_job", "arguments": {"name": "job"}, "body": {"outcome": "completed"},
                        "finished_at_ns": 1}]
    path = tmp_path / "events.jsonl"
    path.write_text("".join(json.dumps(event, ensure_ascii=False) + "\n" for event in events), encoding="utf-8")
    args = SimpleNamespace(cli_program=program, model="test-model")
    if error:
        with pytest.raises(run._EndAgent, match=error) as raised:
            agent_cli._read_events(path, agent, args, status=status, refused=refused)
        assert raised.value.reason == reason
        return agent
    return agent_cli._read_events(path, agent, args, status=status, refused=refused), agent


def test_claude_isolation_options(tmp_path):
    argv, _ = agent_cli._launch_options("claude", "test-model", {}, tmp_path)
    assert argv[4:-2] == [
        "--output-format", "stream-json", "--verbose", "--setting-sources", "", "--strict-mcp-config",
        "--mcp-config", str(tmp_path / "mcp.json"), "--tools", "", "--allowedTools", "mcp__demo",
        "--permission-mode", "dontAsk", "--disable-slash-commands", "--no-session-persistence",
        "--no-chrome", "--max-turns", "30",
    ]


def test_claude_missing_key_source_is_rejected(tmp_path):
    missing = {key: value for key, value in _INIT.items() if key != "apiKeySource"}
    _events(tmp_path, "claude", [missing, _CLAUDE_RESULT], error="apiKeySource")


def test_codex_isolation_options_and_required_mcp_server(tmp_path):
    argv, _ = agent_cli._launch_options("codex", "test-model", {"env": {}}, tmp_path)
    assert argv[2:15] == [
        "--json", "--ephemeral", "--skip-git-repo-check", "--ignore-user-config", "--ignore-rules",
        "--strict-config", "-m", "test-model", "-s", "read-only", "--web-search", "disabled", "--no-subagents",
    ]
    assert argv[15] == "--no-read-memories"
    assert [argv[i + 1] for i, arg in enumerate(argv) if arg == "--disable"] == [
        "shell_tool", "unified_exec", "apps", "plugins", "image_generation", "view_image", "multi_agent",
        "goals", "hooks", "browser_use", "computer_use", "in_app_browser", "tool_suggest", "sleep_tool",
    ]
    settings = [argv[i + 1] for i, arg in enumerate(argv) if arg == "-c"]
    assert settings[:8] == [
        "project_doc_max_bytes=0",
        'approval_policy="never"',
        "skills.include_instructions=false",
        "include_environment_context=false",
        "include_permissions_instructions=false",
        "include_collaboration_mode_instructions=false",
        "include_apps_instructions=false",
        "tool_output_token_limit=100000",
    ]
    config = dict(setting.split("=", 1) for setting in settings)
    assert config["tool_output_token_limit"] == "100000"
    assert config["mcp_servers.demo.required"] == "true"
    assert json.loads(config["developer_instructions"]) == (
        run._SYSTEM_PROMPT + '\n\nStart the source of every exec call with the line '
        '// @exec: {"max_output_tokens": 100000} so that long tool results are not cut.'
    )


def test_codex_reconnect_is_only_an_error_if_unrecovered(tmp_path):
    events = [_RECONNECT, _CODEX_RESULT]
    reason, agent = _events(tmp_path, "codex", events)
    assert reason == "stopped_early" and agent.input_tokens == 17
    agent = _events(tmp_path, "codex", events, status=1, error="Reconnecting")
    assert agent.input_tokens == 17
    _events(tmp_path, "codex", [_RECONNECT], error="Reconnecting")


@pytest.mark.parametrize("called", [False, True])
def test_codex_error_item_only_fails_run_without_calls(tmp_path, called):
    events = [_ITEM_ERROR]
    if called:
        events.append({"type": "item.completed", "item": {"type": "agent_message", "text": "a\u2028b\u0085c"}})
    events.append(_CODEX_RESULT)
    result = _events(tmp_path, "codex", events, called=called, error=None if called else "Code Mode is unavailable")
    if called:
        assert result[0] == "jobs_completed"


def test_codex_foreign_server_fails_but_keeps_usage(tmp_path):
    event = {"type": "item.started", "item": {"type": "mcp_tool_call", "tool": "probe", "server": "other"}}
    agent = _events(tmp_path, "codex", [event, _CODEX_RESULT], error="other")
    assert agent.input_tokens == 17


@pytest.mark.parametrize("key", ["none", "user"])
def test_claude_synthetic_error_and_failed_init_keep_usage(tmp_path, key):
    def assistant(ident, usage, model="test-model", text=""):
        return {"type": "assistant", "message": {
            "id": ident, "model": model, "usage": usage, "content": [{"type": "text", "text": text}],
        }}

    events = [{**_INIT, "apiKeySource": key}, assistant("a", {"input_tokens": 1}),
              assistant("a", {"input_tokens": 2, "cache_read_input_tokens": 3}),
              assistant("b", {"input_tokens": 5, "cache_creation_input_tokens": 7, "output_tokens": 4}),
              assistant("limit", {}, "<synthetic>", "You have reached your usage limit")]
    agent = _events(tmp_path, "claude", events, error="usage limit" if key == "none" else "apiKeySource")
    assert (agent.input_tokens, agent.cached_input_tokens, agent.output_tokens) == (17, 3, 4)


def test_restarted_stdio_server_is_rejected(tmp_path):
    path = tmp_path / "calls.jsonl"
    path.write_text('{"tools":[{"function":{"name":"submit_job"}}]}\n' * 2)
    agent = run.Agent("A", "identity", [])
    with pytest.raises(run._EndAgent, match="more than once") as raised:
        agent_cli._read_calls(path, agent)
    assert raised.value.reason == "server_error"


def _demo_call_events(program, started, replied):
    if program == "claude":
        uses = [{"type": "tool_use", "id": ident, "name": "mcp__demo__context_open"} for ident in started]
        results = [{"type": "tool_result", "tool_use_id": ident} for ident in (*replied, "non-demo")]
        return [_INIT, {"type": "assistant", "message": {"id": "assistant", "model": "test-model", "content": uses}},
                {"type": "user", "message": {"content": results}}, _CLAUDE_RESULT]

    def event(kind, ident, server="demo"):
        return {"type": f"item.{kind}", "item": {"id": ident, "type": "mcp_tool_call", "server": server}}

    return [*(event("started", ident) for ident in started), *(event("completed", ident) for ident in replied),
            event("completed", "non-demo", "codex"), _CODEX_RESULT]


@pytest.mark.parametrize("program", ["claude", "codex"])
def test_demo_calls_must_have_replies(tmp_path, program):
    events = _demo_call_events(program, ("first", "second", "second"), ("first",))
    _events(tmp_path, program, events, called=True, reason="server_error", error="1 demo call.*without a reply")


@pytest.mark.parametrize("program", ["claude", "codex"])
def test_duplicate_demo_replies_count_once(tmp_path, program):
    events = _demo_call_events(program, ("first",), ("first", "first"))
    reason, _ = _events(tmp_path, program, events, called=True)
    assert reason == "jobs_completed"


@pytest.mark.parametrize("program", ["claude", "codex"])
def test_finished_demo_calls_cannot_be_missing_from_call_file(tmp_path, program):
    events = _demo_call_events(program, ("first", "second"), ("first", "second"))
    _events(tmp_path, program, events, called=True, reason="server_error", error="more finished demo calls")
    reason, _ = _events(tmp_path, program, events, called=True, refused=True)
    assert reason == "jobs_completed"


def test_claude_turn_limit_can_leave_a_demo_call_open(tmp_path):
    events = _demo_call_events("claude", ("first", "second"), ("first",))
    events[-1] = dict(_CLAUDE_RESULT, subtype="error_max_turns", is_error=True)
    reason, _ = _events(tmp_path, "claude", events, called=True)
    assert reason == "turn_limit"


@pytest.mark.parametrize("tail", [b'{"type":"result"', b'unreadable event\n'])
def test_unreadable_output_preserves_prior_usage(tmp_path, tail):
    path = tmp_path / "events.jsonl"
    path.write_bytes((json.dumps(_INIT) + "\n" + json.dumps({
        "type": "assistant", "message": {"id": "a", "model": "test-model",
                                        "usage": {"input_tokens": 2, "cache_read_input_tokens": 3, "output_tokens": 1}},
    }) + "\n").encode() + tail)
    agent = run.Agent("A", "identity", [], cached_input_tokens=0)
    agent.tools = [{"function": {"name": "submit_job"}}]
    with pytest.raises(ValueError):
        agent_cli._read_events(path, agent, SimpleNamespace(cli_program="claude", model="test-model"))
    assert (agent.input_tokens, agent.cached_input_tokens, agent.output_tokens) == (5, 3, 1)
