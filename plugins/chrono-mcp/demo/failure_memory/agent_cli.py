"""Run a subscription CLI with only the demo's MCP tools."""

import asyncio
from collections import defaultdict, deque
import json
import os
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
from types import SimpleNamespace

import anyio.lowlevel
from mcp.server import Server
from mcp.server.stdio import stdio_server
from mcp.types import CallToolResult, TextContent, Tool

from .demo import CHILD_TAG
from .run import Agent, _EndAgent, _RunStop, _SYSTEM_PROMPT, _TURN_LIMIT, _json, _list_tools, _stdio, _tool_call
from .transport import command


AGENT_TIMEOUT = 900
_CALL_LIMIT = 60
_MCP_ENV = ("LD_LIBRARY_PATH", "PYTHONPATH", "FI_TCP_IFACE", "CHRONOLOG_HOME", "PYTHONDONTWRITEBYTECODE", CHILD_TAG)
_CODEX_DISABLED = (
    "shell_tool unified_exec apps plugins image_generation view_image multi_agent goals hooks "
    "browser_use computer_use in_app_browser tool_suggest sleep_tool"
).split()
_CODEX_SETTINGS = {
    "project_doc_max_bytes": 0,
    "approval_policy": "never",
    "skills.include_instructions": False,
    "include_environment_context": False,
    "include_permissions_instructions": False,
    "include_collaboration_mode_instructions": False,
    "include_apps_instructions": False,
    "tool_output_token_limit": 100000,
    # Both this limit and the per-call directive are needed to keep long tool results whole.
    "developer_instructions": (
        _SYSTEM_PROMPT + '\n\nStart the source of every exec call with the line '
        '// @exec: {"max_output_tokens": 100000} so that long tool results are not cut.'
    ),
}


async def _serve(args):
    agent = Agent(args.label, args.identity, args.jobs)
    calls = Path(args.calls)
    log = Path(args.log)
    lock = asyncio.Lock()
    server = Server("demo")

    def record(value):
        with calls.open("a", encoding="utf-8") as stream:
            stream.write(_json(value) + "\n")

    async with _stdio(args, agent.identity, _RunStop()) as client:
        tools = await _list_tools(client, args)
        record({"tools": tools})
        functions = [tool["function"] for tool in tools]
        schemas = {tool["name"]: tool["parameters"] for tool in functions}

        @server.list_tools()
        async def list_tools():
            return [Tool(name=tool["name"], description=tool["description"], inputSchema=tool["parameters"],
                         _meta={"anthropic/maxResultSizeChars": 200000})
                    for tool in functions]

        failure = None
        refused = False

        def tool_error(message):
            return CallToolResult(isError=True, content=[TextContent(type="text", text=message)])

        @server.call_tool(validate_input=False)
        async def call_tool(name, arguments):
            nonlocal failure, refused
            async with lock:
                if failure is not None:
                    return tool_error(failure)
                if len(agent.calls) >= _CALL_LIMIT:
                    if not refused:
                        record({"limit_refused": True})
                        refused = True
                    return tool_error(f"Agent tool call limit of {_CALL_LIMIT} reached")
                detail = {"id": str(len(agent.calls) + 1), "name": name, "arguments": arguments}
                try:
                    await _tool_call(detail, None, agent, client, schemas, args, log,
                                     started=lambda: record({"started": detail}))
                except Exception as error:
                    await anyio.lowlevel.checkpoint_if_cancelled()
                    failure = str(error) or repr(error)
                    detail.update(error=failure, end_reason=error.reason if isinstance(error, _EndAgent)
                                  else "server_error")
                    record({"ended": detail})
                    return tool_error(failure)
                await anyio.lowlevel.checkpoint_if_cancelled()
                record({"ended": detail})
                return CallToolResult(isError=detail["wrong"],
                                      content=[TextContent(type="text", text=detail["result"])])

        async with stdio_server() as (read, write):
            send, receive = anyio.create_memory_object_stream(0)
            async with read, write, send, receive, anyio.create_task_group() as group:

                async def forward():
                    async for message in read:
                        await send.send(message)
                    # Cancel handlers even when the MCP SDK waits for them at EOF.
                    group.cancel_scope.cancel()

                group.start_soon(forward)
                await server.run(receive, write, server.create_initialization_options())
                group.cancel_scope.cancel()


def _launch_options(program, model, config, directory):
    env = {key: value for key, value in os.environ.items()
           if (key == "CLAUDE_CONFIG_DIR" or not key.startswith(("CLAUDE", "ANTHROPIC_", "OPENAI_")))
           and key not in ("CODEX_API_KEY", "LD_LIBRARY_PATH", "PYTHONPATH")}
    if program == "claude":
        path = directory / "mcp.json"
        path.write_text(_json({"mcpServers": {"demo": config}}), encoding="utf-8")
        env.update(CLAUDE_CODE_DISABLE_AUTO_MEMORY="1", ENABLE_TOOL_SEARCH="false", MCP_TIMEOUT="60000",
                   MCP_TOOL_TIMEOUT="120000", MAX_MCP_OUTPUT_TOKENS="100000")
        return [
            "claude", "-p", "--model", model, "--output-format", "stream-json", "--verbose",
            "--setting-sources", "", "--strict-mcp-config", "--mcp-config", str(path), "--tools", "",
            "--allowedTools", "mcp__demo", "--permission-mode", "dontAsk", "--disable-slash-commands",
            "--no-session-persistence", "--no-chrome", "--max-turns", str(_TURN_LIMIT),
            "--system-prompt", _SYSTEM_PROMPT,
        ], env

    argv = [
        "codex", "exec", "--json", "--ephemeral", "--skip-git-repo-check", "--ignore-user-config",
        "--ignore-rules", "--strict-config", "-m", model, "-s", "read-only", "--web-search", "disabled",
        "--no-subagents", "--no-read-memories",
    ]
    for feature in _CODEX_DISABLED:
        argv.extend(("--disable", feature))
    server = dict(config, required=True, default_tools_approval_mode="approve",
                  startup_timeout_sec=60, tool_timeout_sec=120)
    settings = {**_CODEX_SETTINGS, **{f"mcp_servers.demo.{key}": value for key, value in server.items()}}
    for key, value in settings.items():
        # JSON strings and arrays are valid TOML here. The environment is a TOML inline table.
        encoded = ("{" + ", ".join(f"{k}={_json(v)}" for k, v in value.items()) + "}"
                   if isinstance(value, dict) else _json(value))
        argv.extend(("-c", f"{key}={encoded}"))
    return [*argv, "-"], env


def _read_calls(path, agent):
    calls = {}
    tools = None
    refused = restarted = False
    if path.exists():
        with path.open("rb") as stream:
            for line in stream:
                if not line.endswith(b"\n"):
                    break  # The program can stop the server while it is writing.
                row = json.loads(line)
                if "tools" in row:
                    if tools is not None:
                        restarted = True
                        break
                    tools = row["tools"]
                elif row.get("limit_refused"):
                    refused = True
                else:
                    call = row.get("ended") or row["started"]
                    calls[call["id"]] = call
    agent.tools = tools or []
    agent.calls = list(calls.values())
    for call in agent.calls:
        if call.get("wrong") is False:
            agent.remember(call)
    if restarted:
        raise _EndAgent("server_error", "MCP server listed tools more than once")
    return refused


def _check_calls(agent, timed_out, diagnostic=""):
    if not agent.tools:
        message = "MCP server did not list tools"
        if diagnostic:
            message += f": {diagnostic}"
        raise _EndAgent("server_error", message[:300])
    for call in agent.calls:
        if not timed_out and "finished_at_ns" not in call and "error" not in call:
            call.update(error=f"MCP call to {call['name']} ended without a reply", end_reason="server_error")
        if call.get("error"):
            raise _EndAgent(call["end_reason"], call["error"])


def _model_error(message):
    raise _EndAgent("model_error", str(message)[:300])


def _event_error(event):
    error = event.get("error") or event.get("message") or event.get("errors") or event.get("result")
    if isinstance(error, dict):
        return error.get("message") or error
    if isinstance(error, list):
        return "\n".join(map(str, error))
    return error


def _read_events(path, agent, args, *, timed_out=False, status=0, stderr="", refused=False):
    offered = {f"mcp__demo__{tool['function']['name']}" for tool in agent.tools}
    initialized = terminal = limited = False
    failure = reconnect = pending = item_error = None
    claude_turns, tool_turns, message_usage = {}, defaultdict(deque), {}
    result_usage = unreadable = None
    demo_tool_uses, demo_replies = set(), set()
    completed_turns = 0
    with path.open("rb") as stream:
        for line in stream:
            if timed_out and not line.endswith(b"\n"):
                break
            try:
                event = json.loads(line)
                kind = event["type"]
            except (ValueError, KeyError, TypeError, RecursionError) as error:
                unreadable = unreadable or error
                continue
            if args.cli_program == "claude":
                if kind == "system" and event.get("subtype") == "init":
                    actual = set(event["tools"])
                    if actual != offered:
                        failure = failure or (f"Claude tool list differs. Extra {sorted(actual - offered)}. "
                                              f"Missing {sorted(offered - actual)}.")
                    if event.get("apiKeySource") != "none":
                        failure = failure or f"Unexpected Claude apiKeySource {event.get('apiKeySource')!r}"
                    initialized = True
                elif kind == "assistant":
                    message = event["message"]
                    ident = message.get("id")
                    if message.get("usage") is not None:
                        message_usage[ident] = message["usage"]
                    turn = claude_turns.setdefault(ident, len(claude_turns) + 1)
                    agent.turns = len(claude_turns)
                    if message["model"] == "<synthetic>":
                        text = "\n".join(block["text"] for block in message.get("content", ())
                                         if block.get("type") == "text")
                        failure = failure or text or "Claude reported an error"
                    elif message["model"] != args.model:
                        failure = failure or f"Claude used model {message['model']}, expected {args.model}"
                    for block in message.get("content", ()):
                        name = block.get("name", "")
                        if block.get("type") == "tool_use" and name.startswith("mcp__demo__") and block.get("id"):
                            demo_tool_uses.add(block["id"])
                        if name == "mcp__demo__submit_job":
                            name = block["input"].get("name")
                            if isinstance(name, str):
                                tool_turns[name].append(turn)
                elif kind == "user":
                    content = event["message"].get("content")
                    if isinstance(content, list):
                        demo_replies.update(block["tool_use_id"] for block in content
                                            if block.get("type") == "tool_result" and block.get("tool_use_id"))
                elif kind == "result":
                    terminal = True
                    subtype = event.get("subtype", "")
                    limited = subtype == "error_max_turns"
                    agent.turns = event.get("num_turns", agent.turns)
                    result_usage = event.get("usage") or {}
                    if not limited and (event.get("is_error") or subtype.startswith("error_")):
                        failure = failure or _event_error(event) or subtype or "Claude reported an error"
            elif kind == "turn.started":
                terminal = False
                agent.turns = completed_turns + 1
            elif kind.startswith("item."):
                item = event["item"]
                item_type = item["type"]
                if (item_type in {"command_execution", "file_change", "web_search"}
                        or item_type == "mcp_tool_call" and item["server"] not in {"demo", "codex"}):
                    failure = failure or f"Codex used {item_type} ({item.get('server', 'outside the demo')})"
                if (kind in {"item.started", "item.completed"} and item_type == "mcp_tool_call"
                        and item["server"] == "demo" and item.get("id")):
                    demo_tool_uses.add(item["id"])
                    if kind == "item.completed":
                        demo_replies.add(item["id"])
                if item_type == "error":
                    item_error = _event_error(item) or item_error or "Codex reported a tool error"
            elif kind == "turn.completed":
                terminal = True
                pending = None
                completed_turns += 1
                agent.turns = completed_turns
                usage = event["usage"]
                agent.input_tokens += usage["input_tokens"]
                agent.output_tokens += usage["output_tokens"]
                agent.cached_input_tokens += usage.get("cached_input_tokens", 0)
            elif kind == "error":
                reconnect = pending = _event_error(event) or "Codex reported an error"
            elif kind == "turn.failed":
                failure = failure or _event_error(event) or kind

    if args.cli_program == "claude":
        demo_replies.intersection_update(demo_tool_uses)
        usage_rows = [result_usage] if result_usage is not None else message_usage.values()
        for usage in usage_rows:
            cached = usage.get("cache_read_input_tokens", 0)
            agent.input_tokens += usage.get("input_tokens", 0) + usage.get("cache_creation_input_tokens", 0) + cached
            agent.cached_input_tokens += cached
            agent.output_tokens += usage.get("output_tokens", 0)

    remaining = {job["name"] for job in agent.jobs}
    for call in agent.calls:
        if call["name"] == "submit_job":
            name = call["arguments"].get("name")
            turns = tool_turns[name] if isinstance(name, str) else ()
            turn = turns.popleft() if turns else max(1, agent.turns)
            if call.get("body", {}).get("outcome") == "completed":
                remaining.discard(name)
                if not remaining and agent.last_job_completed_turn is None:
                    agent.last_job_completed_turn = turn
    if not timed_out and not refused and not any(call.get("error") for call in agent.calls):
        finished = sum("finished_at_ns" in call for call in agent.calls)
        if len(demo_replies) > finished:
            raise _EndAgent("server_error", f"{args.cli_program} reported more finished demo calls than the MCP log "
                            f"({len(demo_replies)} vs {finished})")
    if unreadable is not None:
        raise unreadable
    if failure:
        _model_error(failure)
    if timed_out:
        return "model_timeout"
    if pending or (status and reconnect):
        _model_error(pending or reconnect)
    if not agent.calls and item_error:
        _model_error(item_error)
    if status and not limited:
        _model_error(stderr or f"{args.cli_program} exited {status}")
    if args.cli_program == "claude" and not initialized:
        _model_error("Claude output has no tool list")
    if not terminal:
        _model_error("CLI output has no completed result")
    missing = len(demo_tool_uses - demo_replies)
    if missing and not limited:
        raise _EndAgent("server_error", f"{args.cli_program} left {missing} demo call(s) without a reply")
    if limited or (refused and remaining):
        return "turn_limit"
    # A CLI that leaves jobs open gets no reminder.
    return "stopped_early" if remaining else "jobs_completed"


async def run_agent(agent, args, log, stop, prefix):
    agent.cached_input_tokens = 0
    raw = prefix.with_name(f"{prefix.name}.{agent.label}.cli.jsonl")
    with TemporaryDirectory(prefix=f"{agent.label}-", dir=prefix.parent) as temporary:
        directory = Path(temporary)
        cwd = directory / "work"
        cwd.mkdir()
        calls = directory / "calls.jsonl"
        settings = directory / "settings.json"
        settings.write_text(_json({
            "label": agent.label, "identity": agent.identity, "jobs": agent.jobs, "arm": args.arm,
            "chronicle": args.chronicle, "server_command": args.server_command, "tool_timeout": args.tool_timeout,
            "log": str(log.resolve()), "calls": str(calls.resolve()),
        }), encoding="utf-8")
        config = {"command": sys.executable, "args": ["-m", "failure_memory.agent_cli", str(settings.resolve())],
                  "env": {key: os.environ[key] for key in _MCP_ENV if key in os.environ}}
        argv, env = _launch_options(args.cli_program, args.model, config, directory.resolve())
        timed_out = False
        try:
            with raw.open("wb") as stdout, stop.cancellable():
                status, _, stderr = await command(argv, AGENT_TIMEOUT, cwd=cwd, env=env, stdout=stdout,
                                                  payload=_json(agent.jobs).encode("utf-8"), capture=True)
        except asyncio.TimeoutError:
            timed_out = True
            status, stderr = 0, b""
        except OSError as error:
            agent.stop("model_error", str(error)[:300])
            return agent
        stop.check()
        stderr = stderr.decode("utf-8", errors="replace").strip()
        try:
            refused = _read_calls(calls, agent)
            diagnostic = stderr
            try:
                reason = _read_events(raw, agent, args, timed_out=timed_out, status=status, stderr=stderr,
                                      refused=refused)
            except _EndAgent as error:
                diagnostic = diagnostic or str(error)
                raise
            finally:
                _check_calls(agent, timed_out, diagnostic)
            detail = f"{args.cli_program} exceeded {AGENT_TIMEOUT} seconds" if timed_out else None
            agent.stop(reason, detail)
        except _EndAgent as error:
            agent.stop(error.reason, str(error))
        except (OSError, ValueError, TypeError, KeyError, AttributeError, RecursionError) as error:
            agent.stop("model_error", ((stderr if status else "") or f"Unreadable CLI output: {error}")[:300])
    return agent


if __name__ == "__main__":
    asyncio.run(_serve(SimpleNamespace(**json.loads(Path(sys.argv[1]).read_text(encoding="utf-8")))))
