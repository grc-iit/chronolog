"""Run the simulated failure memory demo against an OpenAI-compatible model."""

import argparse
import asyncio
from contextlib import asynccontextmanager, contextmanager
from dataclasses import dataclass, field
import fcntl
import json
import math
import os
from pathlib import Path
import shlex
import signal
import sys
import time
from urllib.parse import urlsplit, urlunsplit
from uuid import uuid4

from mcp import ClientSession, StdioServerParameters, stdio_client
from mcp.shared.exceptions import McpError
from mcp.types import INVALID_PARAMS

from .audit import ERROR_ATTRIBUTE, StoredRecord, load_records, submission_measures, wrong_complete
from .transport import command


_HERE = Path(__file__).resolve().parent
_TURN_LIMIT = 30
_CUT_REMINDER = "Your last reply was cut off at the output limit. Continue."
_SYSTEM_PROMPT = (
    "Complete all the assigned jobs. Keep each job's name, app and size when you submit it. "
    "A failed submission wastes cluster time, so avoid failures you can foresee. "
    "Shared project memory holds notes from other agents. When a job fails, record what you ran, what happened "
    "and how you checked the fix that worked. "
    f"Use kind failure and the attributes app, partition, {ERROR_ATTRIBUTE} and fix. "
    "Use one of these error names: out_of_memory, time_limit, wrong_module, partition_limit, missing_file, other. "
    "The scheduler and the background records are simulated. "
    "Answer without a tool call when your jobs are completed and your notes are written."
)
_JOB_FIELDS = {
    "name": "string", "app": "string", "partition": "string", "size": "integer",
    "memory_gb": "integer", "mpi_module": "string", "time_minutes": "integer",
}
_SUBMIT_SCHEMA = {
    "type": "object", "properties": {key: {"type": value} for key, value in _JOB_FIELDS.items()},
    "required": list(_JOB_FIELDS), "additionalProperties": False,
}


def _json(value):
    return json.dumps(value, ensure_ascii=False, allow_nan=False, separators=(",", ":"))


def _function(name, description, schema):
    return {"type": "function", "function": {"name": name, "description": description, "parameters": schema}}


async def _write_json_line(path, value, stop):
    line = json.dumps(value) + "\n"
    with path.open("a", encoding="utf-8") as stream:
        while True:
            stop.check()
            try:
                fcntl.flock(stream.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
                break
            except BlockingIOError:
                await asyncio.sleep(0.05)
        stop.commit_output()
        stream.write(line)


class _RunStop:
    def __init__(self):
        self._active = set()
        self._decision = {}

    @property
    def signum(self):
        stopped = self._decision.get("run")
        return stopped[0] if stopped is not None else None

    def request(self, signum, _frame):
        # A signal handler can interrupt another one. Only the first decision takes effect.
        requested = (signum,)
        if self._decision.setdefault("run", requested) is not requested:
            return
        for task in tuple(self._active):
            task.get_loop().call_soon_threadsafe(self._cancel_active, task)

    def _cancel_active(self, task):
        if task in self._active:
            task.cancel()

    @contextmanager
    def cancellable(self):
        task = asyncio.current_task()
        self._active.add(task)
        try:
            self.check()
            yield
        finally:
            self._active.remove(task)

    def check(self):
        if self.signum is not None:
            raise asyncio.CancelledError

    def commit_output(self):
        if self._decision.setdefault("run", None) is not None:
            raise asyncio.CancelledError


class _EndAgent(Exception):
    def __init__(self, reason, detail):
        super().__init__(detail)
        self.reason = reason


class _WrongCall(ValueError):
    pass


@dataclass
class Agent:
    label: str
    identity: str
    jobs: list
    messages: list = field(init=False)
    model_responses: list = field(default_factory=list)
    tools: list = field(default_factory=list)
    calls: list = field(default_factory=list)
    contexts: dict = field(default_factory=dict)
    stored: dict = field(default_factory=dict)
    turns: int = 0
    cut_replies: int = 0
    last_job_completed_turn: int | None = None
    input_tokens: int = 0
    output_tokens: int = 0
    cached_input_tokens: int | None = None
    end_reason: str = ""
    error: str | None = None

    def __post_init__(self):
        self.messages = [{"role": "system", "content": _SYSTEM_PROMPT},
                         {"role": "user", "content": _json(self.jobs)}]

    def stop(self, reason, error=None):
        self.end_reason = reason
        self.error = error

    def remember(self, call):
        args, body = call["arguments"], call["body"]
        name = call["name"]
        if name == "context_open" and body.get("verdict") == "open":
            self.contexts[body["session_handle"]] = body
        if name != "context_remember" or body.get("original_ack_received") is not True or not body.get("receipt"):
            return
        ctx = self.contexts.get(args.get("session_handle"))
        receipt = body["receipt"]
        if ctx is None or receipt["client_id"] is None or receipt["index"] is None:
            return
        record = {
            "chronicle": ctx["chronicle"], "actor": "agent-context/v1:" + _json([self.identity, ctx["agent"]]),
            "kind": args.get("kind"), "attributes": args.get("attributes"), "links": args.get("links"),
            "trace_id": args.get("trace_id"), "span_id": args.get("span_id"),
        }
        stored = StoredRecord.from_receipt(record, receipt, call["finished_at_ns"])
        self.stored.setdefault(stored.event_id, stored)

    def finish(self, transcript_path, submissions, known):
        transcript = {
            "agent": self.label, "identity": self.identity, "tools": self.tools,
            "messages": self.messages, "model_responses": self.model_responses,
            "tool_calls": self.calls, "end_reason": self.end_reason, "error": self.error,
        }
        transcript_path.write_text(json.dumps(transcript, indent=2) + "\n", encoding="utf-8")
        return {
            "identity": self.identity,
            **submission_measures(self.label, self.jobs, submissions, known),
            "turns": self.turns, "cut_replies": self.cut_replies,
            "last_job_completed_turn": self.last_job_completed_turn,
            "input_tokens": self.input_tokens, "output_tokens": self.output_tokens,
            **({"cached_input_tokens": self.cached_input_tokens} if self.cached_input_tokens is not None else {}),
            "tool_result_bytes": sum(len(call.get("result", "").encode("utf-8", errors="replace"))
                                     for call in self.calls),
            "wrong_tool_calls": sum(call.get("wrong", False) for call in self.calls),
            "end_reason": self.end_reason, "transcript": transcript_path.name,
        }


async def _mcp_request(request, timeout):
    try:
        return await asyncio.wait_for(request, timeout)
    except asyncio.TimeoutError as error:
        raise _EndAgent("tool_timeout", "MCP request timed out") from error
    except McpError as error:
        if error.error.code == INVALID_PARAMS:
            raise _WrongCall(str(error)) from error
        raise _EndAgent("server_error", str(error)) from error


async def _list_tools(client, args):
    hidden = {"instance_control", "instance_list"}
    if args.arm == "no-search":
        hidden.add("context_search")
    tools = []
    page = await _mcp_request(client.list_tools(), args.tool_timeout)
    while True:
        tools.extend(_function(tool.name, tool.description or "", tool.inputSchema) for tool in page.tools
                     if tool.name not in hidden)
        if page.nextCursor is None:
            break
        page = await _mcp_request(client.list_tools(cursor=page.nextCursor), args.tool_timeout)
    tools.append(_function("submit_job", "Submit an assigned job to the simulated scheduler.", _SUBMIT_SCHEMA))
    return tools


@asynccontextmanager
async def _stdio(args, identity, stop):
    argv = [part.replace("{identity}", identity).replace("{chronicle}", args.chronicle)
            for part in args.server_command]
    parameters = StdioServerParameters(command=argv[0], args=argv[1:], env=os.environ.copy())
    async with stdio_client(parameters) as (read, write), ClientSession(read, write) as client:
        try:
            with stop.cancellable():
                await _mcp_request(client.initialize(), args.tool_timeout)
        except (_EndAgent, asyncio.CancelledError) as error:
            startup_error = error
        else:
            yield client
            return
    # Let the MCP task groups close before raising the startup error.
    raise startup_error


async def _model_reply(agent, args):
    request = {
        "model": args.model, "messages": agent.messages, "tools": agent.tools,
        "temperature": args.temperature, "seed": args.seed,
        "max_tokens": min(args.max_tokens, args.token_limit - agent.input_tokens - agent.output_tokens),
    }
    agent.turns += 1
    try:
        status, stdout, stderr = await command(
            [sys.executable, str(_HERE / "transport.py"), args.model_url],
            args.model_timeout, payload=json.dumps(request).encode("utf-8"), capture=True,
        )
    except asyncio.TimeoutError as error:
        raise _EndAgent("model_timeout", "Chat completion timed out") from error
    except OSError as error:
        raise _EndAgent("model_error", str(error)) from error
    if status:
        detail = stderr.decode("utf-8", errors="replace").removesuffix("\n")
        raise _EndAgent("model_error", detail or f"Request exited {status}")
    try:
        response = json.loads(stdout)
        agent.model_responses.append(response)
        usage = response["usage"]
        tokens_in, tokens_out = usage["prompt_tokens"], usage["completion_tokens"]
        if any(type(count) is not int or count < 0 for count in (tokens_in, tokens_out)):
            raise ValueError("model usage must report non-negative prompt and completion token counts")
        agent.input_tokens += tokens_in
        agent.output_tokens += tokens_out
        choice = response["choices"][0]
        cut = choice.get("finish_reason") == "length"
        agent.cut_replies += cut
        message = choice["message"]
        calls = message.get("tool_calls")
        if message["role"] != "assistant" or (calls is not None and not isinstance(calls, list)):
            raise ValueError("model response must contain an assistant message")
        if calls is None:
            # Keep the raw reply in the transcript. Omit null tool calls from conversation history.
            message = {key: value for key, value in message.items() if key != "tool_calls"}
        for call in calls or ():
            call_id = call.get("id")
            name = (call.get("function") or {}).get("name")
            if not isinstance(call_id, str) or not call_id or not isinstance(name, str) or not name:
                raise ValueError("each tool call must have an id and function name")
        return message, cut
    except (ValueError, KeyError, TypeError, IndexError, AttributeError, RecursionError) as error:
        raise _EndAgent("model_error", f"Invalid chat completion: {error}") from error


def _call_arguments(raw):
    try:
        args = json.loads(raw)
        # JSON from the model must be finite and valid UTF-8 before sending it to either server.
        _json(args).encode("utf-8")
    except (TypeError, ValueError, RecursionError) as error:
        raise _WrongCall(f"Invalid JSON arguments: {error}") from error
    if not isinstance(args, dict):
        raise _WrongCall("Tool arguments must be a JSON object")
    return args


def _prepare_call(call):
    function = call["function"]
    raw = function.get("arguments")
    detail = {"id": call["id"], "name": function["name"], "raw_arguments": raw}
    try:
        detail["arguments"] = _call_arguments(raw)
    except _WrongCall as error:
        # A model can reparse the whole history. Keep the invalid arguments only in the transcript.
        return {**call, "function": {**function, "arguments": "{}"}}, detail, error
    return call, detail, None


async def _submit(job, agent, log, timeout):
    assigned = next((assigned for assigned in agent.jobs if assigned["name"] == job.get("name")), None)
    if (assigned is None or job.get("app") != assigned["app"]
            or type(job.get("size")) is not int or job["size"] != assigned["size"]):
        raise _WrongCall("Use the name, app and size of an assigned job")
    try:
        status, stdout, stderr = await command(
            [sys.executable, str(_HERE / "scheduler.py"), "submit", "--agent", agent.label, "--log", str(log),
             "--job", _json(job)],
            timeout, capture=True,
        )
    except asyncio.TimeoutError as error:
        raise _EndAgent("tool_timeout", "submit_job timed out") from error
    except OSError as error:
        raise _EndAgent("scheduler_error", str(error)) from error
    if status:
        raise _EndAgent("scheduler_error", stderr.decode("utf-8", errors="replace").strip())
    return json.loads(stdout)


def _tool_body(text):
    try:
        body = json.loads(text)
    except (ValueError, RecursionError):
        return {}
    return body if isinstance(body, dict) else {}


async def _dispatch(name, arguments, schema, agent, client, args, log):
    if name == "submit_job":
        reply = await _submit(arguments, agent, log, args.tool_timeout)
        return _json(reply), reply, reply["outcome"] == "invalid"

    unknown = arguments.keys() - schema.get("properties", arguments)
    # A tool whose schema is closed refuses them itself, so the model gets the server's answer. Others drop them.
    if unknown and not isinstance(schema.get("additionalProperties"), bool):
        raise _WrongCall(f"Unknown argument: {', '.join(sorted(unknown))}")
    reply = await _mcp_request(client.call_tool(name, arguments), args.tool_timeout)
    if reply.content and all(block.type == "text" for block in reply.content):
        text = "\n".join(block.text for block in reply.content)
    else:
        text = reply.model_dump_json(by_alias=True, exclude_none=True)
    body = _tool_body(text)
    return text, body, body.get("verdict") == "invalid_argument" or reply.isError


async def _tool_call(detail, argument_error, agent, client, schemas, args, log, *, started=None):
    # Add timing before dispatch. A timed-out call has no result and may still have reached the server.
    detail["started_at_ns"] = time.time_ns()
    agent.calls.append(detail)
    if started is not None:
        started()
    name = detail["name"]
    try:
        if name not in schemas:
            raise _WrongCall(f"Unknown tool: {name}")
        if argument_error is not None:
            raise argument_error
        text, body, wrong = await _dispatch(name, detail["arguments"], schemas[name], agent, client, args, log)
    except _WrongCall as error:
        text, body, wrong = str(error), {}, True
    except _EndAgent as error:
        detail["error"] = str(error)
        raise
    detail.update(result=text, body=body, wrong=wrong, finished_at_ns=time.time_ns())
    agent.messages.append({"role": "tool", "tool_call_id": detail["id"], "content": text})
    if not wrong:
        agent.remember(detail)
    if name == "submit_job" and body.get("outcome") == "completed":
        return detail["arguments"]["name"]
    return None


async def _agent_loop(agent, client, args, log, stop):
    agent.tools = await _list_tools(client, args)
    schemas = {tool["function"]["name"]: tool["function"]["parameters"] for tool in agent.tools}
    remaining = {job["name"] for job in agent.jobs}
    reminded = False
    consecutive_cuts = 0
    for _ in range(_TURN_LIMIT):
        # Older asyncio.wait_for can return a ready reply and consume cancellation.
        stop.check()
        message, cut = await _model_reply(agent, args)
        calls = [_prepare_call(call) for call in message.get("tool_calls", [])]
        if calls:
            message = {**message, "tool_calls": [history_call for history_call, _, _ in calls]}
        agent.messages.append(message)
        if agent.input_tokens + agent.output_tokens >= args.token_limit:
            agent.stop("token_limit")
            return
        if calls:
            reminded = False
            consecutive_cuts = 0
            for _, detail, argument_error in calls:
                stop.check()
                completed = await _tool_call(detail, argument_error, agent, client, schemas, args, log)
                if completed in remaining:
                    remaining.remove(completed)
                    if not remaining:
                        agent.last_job_completed_turn = agent.turns
            continue
        if cut:
            consecutive_cuts += 1
            if consecutive_cuts == 3:
                agent.stop("output_limit")
                return
            agent.messages.append({"role": "user", "content": _CUT_REMINDER})
            continue
        consecutive_cuts = 0
        if not remaining:
            agent.stop("jobs_completed")
            return
        if reminded:
            agent.stop("stopped_early")
            return
        agent.messages.append({"role": "user", "content": f"Jobs still open: {', '.join(sorted(remaining))}."})
        reminded = True
    agent.stop("turn_limit")


async def _run_agent(agent, factory, args, log, stop):
    stop.check()
    cancelled = None
    try:
        async with factory(agent.label, agent.identity) as client:
            try:
                with stop.cancellable():
                    await _agent_loop(agent, client, args, log, stop)
            except asyncio.CancelledError as error:
                # Allow the session and transport to close before propagating cancellation.
                cancelled = error
            except _EndAgent as error:
                if stop.signum is None:
                    agent.stop(error.reason, str(error))
    except _EndAgent as error:
        stop.check()
        agent.stop(error.reason, str(error))
    except Exception as error:
        # MCP teardown can replace cancellation with a broken-pipe error.
        stop.check()
        agent.stop("server_error", repr(error))
    if cancelled is not None:
        raise cancelled
    stop.check()
    return agent


async def _between(args):
    started = time.monotonic()
    result = {"ran": True, "exit_code": None}
    try:
        result["exit_code"], _, _ = await command(args.between, args.between_timeout)
        if result["exit_code"] != 0:
            result["error"] = f"Command exited {result['exit_code']}"
    except asyncio.TimeoutError:
        result["error"] = "Command timed out"
    except OSError as error:
        result.update(ran=False, error=str(error))
    result["elapsed_s"] = time.monotonic() - started
    return result


async def _run(args, session_factory, stop):
    stop.check()
    started = time.time_ns()
    run_id = uuid4().hex
    prefix = args.out.with_name(f"{args.out.stem}.{run_id}")
    log = prefix.with_name(f"{prefix.name}.submissions.jsonl")
    jobs = json.loads((_HERE / "jobs.json").read_text(encoding="utf-8"))
    loaded = load_records(args.loader_log)
    log.touch(exist_ok=False)
    known = {record.failure() for record in loaded if record.acknowledged_at_ns < started} - {None}

    def agent(label):
        return Agent(label, f"failure-memory-{run_id}-{label}", jobs[label])

    def stdio_factory(label, identity):
        return _stdio(args, identity, stop)

    factory = session_factory or stdio_factory
    async def run_one(label):
        if args.cli_program:
            from .agent_cli import run_agent

            return await run_agent(agent(label), args, log, stop, prefix)
        return await _run_agent(agent(label), factory, args, log, stop)

    agents = [await run_one("A")]
    stop.check()
    between = None
    if args.between:
        with stop.cancellable():
            between = await _between(args)
        stop.check()
        if "error" not in between:
            try:
                loaded = load_records(args.loader_log)
            except (OSError, ValueError) as error:
                between["error"] = str(error)
    stop.check()
    if between is None or "error" not in between:
        peers = await asyncio.gather(*(
            run_one(label) for label in ("B", "C")
        ), return_exceptions=True)
        stop.check()
        for peer in peers:
            if isinstance(peer, BaseException):
                raise peer
            agents.append(peer)
    stop.check()

    submissions = [json.loads(line) for line in log.read_text(encoding="utf-8").splitlines()]
    known.update(
        (row["job"]["app"], row["job"]["partition"], row["error_class"])
        for row in submissions if row["agent"] == "A" and row["error_class"] is not None
    )
    records = loaded + [record for agent_run in agents for record in agent_run.stored.values()]
    wrong = sum(wrong_complete(call, records, args.chronicle) for agent_run in agents for call in agent_run.calls
                if call["name"] == "context_search" and call.get("body"))
    summary = {
        "run_id": run_id, "arm": args.arm, "model": args.model, "seed": args.seed,
        "temperature": args.temperature,
        "started_at_ns": started, "simulated": True, "submission_log": log.name,
        "wrong_complete_answers": wrong,
        "agents": {
            agent_run.label: agent_run.finish(prefix.with_name(f"{prefix.name}.{agent_run.label}.json"),
                                              submissions, known)
            for agent_run in agents
        },
        "between": between, "end_reason": "between_error" if between and "error" in between else "agents_ended",
    }
    with stop.cancellable():
        await _write_json_line(args.out, summary, stop)


def _seconds(value):
    seconds = float(value)
    if seconds <= 0 or not math.isfinite(seconds):
        raise argparse.ArgumentTypeError("must be a positive finite number of seconds")
    return seconds


def _endpoint(base):
    parts = urlsplit(base)
    if parts.scheme not in ("http", "https") or not parts.hostname:
        raise argparse.ArgumentTypeError("use an HTTP or HTTPS URL")
    path = parts.path.rstrip("/")
    if not path.endswith("/chat/completions"):
        path += "/chat/completions"
    return urlunsplit(parts._replace(path=path))


def main(argv=None, *, session_factory=None, stop=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--arm", choices=("search", "no-search"), required=True)
    model_source = parser.add_mutually_exclusive_group(required=True)
    model_source.add_argument("--model-url", type=_endpoint)
    model_source.add_argument("--cli-program", choices=("claude", "codex"), help=argparse.SUPPRESS)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--model", default="Qwen4-35B-A3B")
    parser.add_argument("--temperature", type=float, default=0.6)
    parser.add_argument("--seed", type=int, default=0)
    parser.add_argument("--token-limit", type=int, default=400000,
                        help="total reported input and output tokens per agent")
    parser.add_argument("--max-tokens", type=int, default=4096, help="maximum output tokens per request")
    parser.add_argument("--model-timeout", type=_seconds, default=300)
    parser.add_argument("--tool-timeout", type=_seconds, default=90)
    parser.add_argument("--chronicle", default="chronolog", help="the MCP servers' default chronicle")
    parser.add_argument("--server-command", type=shlex.split,
                        default="chronolog-mcp --transport stdio --identity {identity} --chronicle {chronicle}",
                        help="stdio server command with {identity} and optional {chronicle} placeholders")
    parser.add_argument("--loader-log", type=Path, help="JSON lines with background records and their write receipts")
    parser.add_argument("--between", type=shlex.split, help="command to run after A and before B and C")
    parser.add_argument("--between-timeout", type=_seconds, default=300)
    args = parser.parse_args(argv)
    if args.cli_program:
        args.temperature = None
    if args.token_limit <= 0:
        parser.error("--token-limit must be positive")
    if args.max_tokens <= 0:
        parser.error("--max-tokens must be positive")
    if args.temperature is not None and (not math.isfinite(args.temperature) or args.temperature < 0):
        parser.error("--temperature must be finite and non-negative")
    if not any("{identity}" in part for part in args.server_command):
        parser.error("--server-command must contain {identity}")
    if args.between == []:
        parser.error("--between must name a command")
    stop = stop if stop is not None else _RunStop()
    try:
        asyncio.run(_run(args, session_factory, stop))
    except asyncio.CancelledError:
        if stop.signum is None:
            raise
        parser.exit(128 + stop.signum, f"Interrupted by {signal.Signals(stop.signum).name}\n")
    except (OSError, ValueError) as error:
        parser.exit(1, f"{parser.prog}: {error}\n")


if __name__ == "__main__":
    stop = _RunStop()
    signal.signal(signal.SIGINT, stop.request)
    signal.signal(signal.SIGTERM, stop.request)
    main(stop=stop)
