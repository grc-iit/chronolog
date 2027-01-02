"""Check schemas, JSON results, and structured errors in both MCP protocol modes."""
from __future__ import annotations

import asyncio
import hashlib
import importlib.util
import json

import pytest

from chronomcp.backend import CL_ERR_DURABILITY_UNKNOWN, Event
from tests import data_3_10_0 as old
from tests.fake_backend import FakeBackend, FakeCluster

pytestmark = pytest.mark.skipif(importlib.util.find_spec("mcp") is None, reason="mcp is not installed")

_READ_TIMEOUT = 20

# Arguments the published schema requires. Every other parameter has a default.
_REQUIRED = {
    "context_open": set(),
    "context_close": {"session_handle"},
    "context_list": set(),
    "context_status": set(),
    "context_recall": {"session_handle"},
    "context_latest": {"session_handle"},
    "context_follow": {"subscriptions"},
    "context_checkpoint": set(),
    "context_remember": {"session_handle", "operation_id", "content"},
    "context_reconcile": {"session_handle"},
    "context_search": set(),
    "context_task_claim": set(),
    "context_task_extend": {"task", "number", "minutes"},
    "context_task_end": {"task", "number", "outcome"},
    "context_tasks": set(),
    "instance_list": set(),
    "instance_control": {"action"},
}

_PROPERTIES = {
    "context_open": {"name", "ref_token", "agent", "create", "access", "resume", "checkpoint_id"},
    "context_close": {"session_handle"},
    "context_list": {"chronicle"},
    "context_status": {"session_handle", "agent"},
    "context_recall": {
        "session_handle", "cursor", "start", "end", "since", "until", "max_events", "max_json_bytes",
        "max_read_calls", "view",
    },
    "context_latest": {"session_handle", "n", "before", "until", "max_json_bytes", "max_read_calls", "view"},
    "context_follow": {"subscriptions", "timeout_s", "max_events", "max_json_bytes", "view"},
    "context_checkpoint": {"session_handle", "processed"},
    "context_remember": {
        "session_handle", "operation_id", "content", "content_type", "attributes", "kind", "links",
        "durability", "trace_id", "span_id", "resend_after_absent",
    },
    "context_reconcile": {"session_handle", "operation_ids", "max_read_calls"},
    "context_search": {
        "chronicle", "stories", "kinds", "actors", "attributes", "link_to", "event_ids", "since", "until",
        "max_results", "max_json_bytes", "view",
    },
    "context_task_claim": {
        "task", "type", "parameters", "steps", "minutes", "note", "after", "agent", "chronicle",
    },
    "context_task_extend": {"task", "number", "minutes", "note", "agent", "chronicle"},
    "context_task_end": {
        "task", "number", "outcome", "event_id", "error_type", "text", "agent", "chronicle",
    },
    "context_tasks": {"prefix", "states", "max_results", "after", "chronicle"},
    "instance_list": {"probe"},
    "instance_control": {
        "action", "name", "create", "keepers", "groups", "wal", "live_tail", "keeper", "force",
        "on_last_detach", "idle_grace_s",
    },
}


class _Clock:
    def __init__(self) -> None:
        self.now = 0.0

    def __call__(self) -> float:
        return self.now


def _run(coro):
    return asyncio.run(coro)


def _text(result) -> str:
    assert result.content, result
    block = result.content[0]
    assert getattr(block, "type", None) == "text", block
    return block.text


def _body(result) -> dict:
    """The tool's JSON object, as the protocol delivered it."""
    assert result.is_error is False, _text(result)
    text = _text(result)
    structured = result.structured_content
    assert isinstance(structured, dict) and structured.get("result") == text, structured
    body = json.loads(text)
    assert list(body)[:4] == ["verdict", "answer_complete", "has_more", "next_cursor"], body
    assert body["json_bytes"] == len(text.encode("utf-8"))
    return body


def _protocol_error(result, tool: str, field: str) -> None:
    """A missing field or a wrong type is the tool JSON, and it names the field.

    The generic MCP fallback (``Error executing tool``) is not this envelope.
    """
    text = _text(result)
    assert "Error executing tool" not in text, (tool, text)
    body = _body(result)
    assert body["verdict"] == "invalid_argument", (tool, body)
    assert field in body["message"], (tool, field, body["message"])


def _texts(body: dict) -> list[str]:
    return [event["content"]["data"] for event in body["events"]]


def _page_texts(body: dict, handle: str) -> list[str]:
    pages = [page for page in body["pages"] if page["session_handle"] == handle]
    assert len(pages) == 1, body
    return [event["content"]["data"] for event in pages[0]["events"]]


def _follow_token(body: dict, handle: str) -> str:
    pages = [page for page in body["pages"] if page["session_handle"] == handle]
    assert len(pages) == 1, body
    token = pages[0]["next_follow_token"]
    assert isinstance(token, str) and token
    return token


def _seal(cluster: FakeCluster) -> None:
    cluster.clock.advance(cluster.lag_s + 1)


def _types(prop: dict) -> set[str]:
    found: set[str] = set()
    if "type" in prop:
        value = prop["type"]
        found.update(value if isinstance(value, list) else [value])
    for key in ("anyOf", "oneOf"):
        for item in prop.get(key, []):
            if isinstance(item, dict) and "type" in item:
                value = item["type"]
                found.update(value if isinstance(value, list) else [value])
    return found


class _Session:
    """One in-process client wired to a server on the fake backend."""

    def __init__(self, tmp_path, *, mode="legacy", portal_up=True, cluster=None, identity="writer-a"):
        self.tmp_path = tmp_path
        self.mode = mode
        self.portal_up = portal_up
        self.cluster = cluster
        self.identity = identity
        self._stack = None

    async def __aenter__(self):
        from mcp.client import Client

        from chronomcp.server import ChronologApp, build_mcp

        if self.cluster is None:
            self.cluster = FakeCluster(portal_up=self.portal_up)
        self.backend = FakeBackend(self.cluster)
        self.app = ChronologApp(
            self.backend,
            identity=self.identity,
            chronicle="chronolog",
            home=self.tmp_path,
            idle_close_s=0.0,
            work_dir=str(self.tmp_path / "work"),
        )
        clock = _Clock()

        async def sleep(seconds: float) -> None:
            clock.now += float(seconds)
            await asyncio.sleep(0)

        # Idle follow must not wait on the wall clock. A reply that already has events returns at once.
        self.app._follow_clock = clock
        self.app._follow_sleep = sleep
        self.mcp = build_mcp(self.app)
        self._stack = Client(self.mcp, mode=self.mode, read_timeout_seconds=_READ_TIMEOUT)
        self.client = await self._stack.__aenter__()
        return self

    async def __aexit__(self, exc_type, exc, tb):
        try:
            if self._stack is not None:
                await self._stack.__aexit__(exc_type, exc, tb)
        finally:
            # Release story holds before the next server on this home opens the state file.
            await self.app.shutdown()
            if self.app.state is not None:
                self.app.state.close()

    async def call(self, name: str, arguments: dict | None = None):
        return await self.client.call_tool(name, arguments or {})


@pytest.fixture(params=["legacy", "2026-07-28"])
def open_session(request):
    def open_session(tmp_path, **kwargs):
        return _Session(tmp_path, mode=request.param, **kwargs)

    return open_session


def test_list_tools_returns_the_seventeen_schemas(tmp_path, open_session):
    async def scenario():
        async with open_session(tmp_path, portal_up=False) as session:
            assert (session.client.protocol_version == "2026-07-28") == (session.mode == "2026-07-28")
            listed = await session.client.list_tools()
            return session.cluster.connects, listed

    connects, listed = _run(scenario())
    assert connects == 0
    tools = {tool.name: tool for tool in listed.tools}
    assert set(tools) == set(_REQUIRED)
    for name, tool in tools.items():
        assert tool.description
        schema = tool.input_schema
        assert schema["type"] == "object", name
        assert set(schema["properties"]) == _PROPERTIES[name], name
        assert set(schema.get("required", [])) == _REQUIRED[name], name
        output = tool.output_schema
        assert output["type"] == "object", name
        assert "string" in _types(output["properties"]["result"]), name
        assert "result" in output.get("required", []), name
    assert "string" in _types(tools["context_close"].input_schema["properties"]["session_handle"])
    assert "boolean" in _types(tools["context_open"].input_schema["properties"]["create"])
    assert "boolean" in _types(tools["instance_list"].input_schema["properties"]["probe"])
    assert "string" in _types(tools["instance_control"].input_schema["properties"]["action"])
    assert "integer" in _types(tools["context_recall"].input_schema["properties"]["max_events"])
    assert "number" in _types(tools["context_follow"].input_schema["properties"]["timeout_s"])
    assert len(tools["context_search"].description.split()) <= 120, tools["context_search"].description
    assert 'start also takes "beginning"' in " ".join(tools["context_recall"].description.split())
    # Agents see only this text; without it they never pass from and miss what came before the call.
    follow = " ".join(tools["context_follow"].description.split())
    for told in ("{session_handle, from}", '"now" (the default)', '"beginning"', "next_follow_token", "followed_from",
                 "begins at the frontier", "just before this call can still arrive"):
        assert told in follow, (told, follow)
    assert tools["context_search"].input_schema["properties"]["max_results"]["default"] == 20
    words = " ".join(tools["context_search"].description.split())
    for said in ("no matching record in the requested range is missing", "A nonempty replaced_by",
                 "only records at or after <time> may be missing",
                 "replacements_checked_through null: checking for replacements failed"):
        assert said in words, said
    for name, field in (("context_recall", "since"), ("context_recall", "until"), ("context_latest", "until"),
                        ("context_search", "since"), ("context_search", "until")):
        types = _types(tools[name].input_schema["properties"][field])
        assert "string" in types, (name, field, types)
        assert "integer" not in types, (name, field, types)
    said = {
        "context_task_claim": ("before expensive work", "unknown", "do not start", "claims the task itself",
                               "already_yours", "different agent values"),
        "context_task_extend": ("your own task claim",),
        "context_task_end": ("done", "failed", "released", "event_id"),
        "context_tasks": ("no identity",),
    }
    for name, phrases in said.items():
        words = " ".join(tools[name].description.split())
        assert len(words.split()) <= 120, words
        assert "take over" not in words and "take-over" not in words, words
        for phrase in phrases:
            assert phrase in words, (name, phrase, words)
    # The validation envelope does not change the published schemas of the tools without task claims.
    blob = [{
        "name": tool.name,
        "input": tool.input_schema,
        "output": tool.output_schema,
    } for tool in sorted(listed.tools, key=lambda item: item.name) if tool.name not in said]
    forms = "pass as a string: a decimal string of int64 nanoseconds, or RFC 3339"
    # recall and latest accept the string "now" only on until (reads._recall_start, _latest_upper).
    until_forms = forms + ', or "now"'
    for name in ("context_recall", "context_latest", "context_search"):
        tool = tools[name]
        assert until_forms in tool.description, tool.description
        until_prop = tool.input_schema["properties"]["until"]
        assert until_prop.get("description") == until_forms, (name, until_prop)
        since_prop = tool.input_schema["properties"].get("since")
        if name != "context_latest":
            assert since_prop.get("description") == forms, since_prop
        else:
            assert since_prop is None
    digest = hashlib.sha256(json.dumps(blob, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
    assert digest == "913cd7f22f988b6a32459345272d0b78ecb87c4f97d8eb345a0c2f1f37aa47c0", digest


def test_argument_checks_return_structured_errors(tmp_path, open_session):
    """Missing fields and wrong types are invalid_argument JSON that names the field."""

    async def scenario():
        async with open_session(tmp_path) as session:
            schema_errors = [
                ("context_open", {"create": {"no": 1}}, "create"),
                ("context_close", {"session_handle": 1}, "session_handle"),
                ("context_close", {}, "session_handle"),
                ("context_list", {"chronicle": 1}, "chronicle"),
                ("context_status", {"agent": 1}, "agent"),
                ("context_recall", {"session_handle": 1}, "session_handle"),
                ("context_recall", {}, "session_handle"),
                ("context_latest", {"session_handle": "h", "n": "ten"}, "n"),
                ("context_latest", {}, "session_handle"),
                ("context_follow", {"subscriptions": "nope"}, "subscriptions"),
                ("context_follow", {}, "subscriptions"),
                ("context_checkpoint", {"processed": "nope"}, "processed"),
                ("context_remember", {"session_handle": "h", "operation_id": "op", "content": 1}, "content"),
                ("context_remember", {}, "session_handle"),
                ("context_reconcile", {"operation_ids": "op-1"}, "operation_ids"),
                ("context_reconcile", {}, "session_handle"),
                ("instance_list", {"probe": {"no": 1}}, "probe"),
                ("instance_control", {"action": "up", "keepers": "one"}, "keepers"),
                ("instance_control", {}, "action"),
            ]
            for tool, arguments, field in schema_errors:
                _protocol_error(await session.call(tool, arguments), tool, field)

            opened = _body(await session.call("context_open", {"name": "notes", "create": True}))
            assert opened["verdict"] == "open", opened
            handle = opened["session_handle"]
            tool_errors = [
                ("context_open", {"name": "bad label", "create": True}, "invalid_argument"),
                ("context_close", {"session_handle": "missing"}, "invalid_argument"),
                ("context_list", {"chronicle": "bad label"}, "invalid_argument"),
                ("context_status", {"agent": "bad label"}, "invalid_argument"),
                ("context_checkpoint", {"session_handle": handle, "processed": ["not-a-token"]},
                 "invalid_argument"),
                ("context_remember", {
                    "session_handle": handle, "operation_id": "bad-durability", "content": "x",
                    "durability": "magic",
                }, "invalid_argument"),
                ("context_reconcile", {"session_handle": handle, "max_read_calls": 0}, "invalid_argument"),
                ("instance_control", {"action": "sideways"}, "invalid_argument"),
                ("instance_control", {"action": "up", "keepers": 0}, "invalid_argument"),
                ("instance_control", {"action": "up", "on_last_detach": "exit"}, "unsupported"),
            ]
            # Recall, latest, and follow reject ranges before any tail.
            ranged = [
                ("context_recall", {"session_handle": handle, "max_events": 0}, "invalid_argument"),
                ("context_latest", {"session_handle": handle, "n": 0}, "invalid_argument"),
                ("context_follow", {"subscriptions": [{"session_handle": handle}], "timeout_s": 0},
                 "invalid_argument"),
                ("context_follow", {"subscriptions": [{"session_handle": handle}], "timeout_s": 61},
                 "invalid_argument"),
            ]
            tails = session.cluster.read_calls["tail"]
            for tool, arguments, verdict in ranged:
                body = _body(await session.call(tool, arguments))
                assert body["verdict"] == verdict, (tool, arguments, body)
            assert session.cluster.read_calls["tail"] == tails
            for tool, arguments, verdict in tool_errors:
                body = _body(await session.call(tool, arguments))
                assert body["verdict"] == verdict, (tool, arguments, body)
            # A schema error must not drop the session.
            _protocol_error(await session.call("context_recall", {}), "context_recall", "session_handle")
            listed = await session.client.list_tools()
            assert {tool.name for tool in listed.tools} == set(_REQUIRED)
            status = _body(await session.call("context_status", {}))
            assert status["verdict"]

    _run(scenario())


def test_task_tools_through_the_protocol(tmp_path, open_session):
    """A misspelt argument would name another task or drop a result, so nothing is sent."""

    async def scenario():
        async with open_session(tmp_path) as session:
            named = {"type": "melt", "parameters": {"t": 1348}}
            refused = _body(await session.call("context_task_claim", {**named, "step": {"t": 5}}))
            assert refused["verdict"] == "invalid_argument" and "step" in refused["message"], refused
            for tool, arguments, field in (
                ("context_task_claim", {"task": 1}, "task"),
                ("context_task_claim", {"task": "a", "minutes": "ten"}, "minutes"),
                ("context_task_extend", {"task": "a", "number": True, "minutes": 1}, "number"),
                ("context_task_end", {"task": "a", "number": 1}, "outcome"),
                ("context_tasks", {"states": "held"}, "states"),
            ):
                _protocol_error(await session.call(tool, arguments), tool, field)
            assert session.cluster.task_calls == []
            started = _body(await session.call("context_task_claim", {
                **named, "steps": {"t": 5}, "wait_for_previous": True}))
            assert (started["verdict"], started["task"]) == ("start", "melt/t=1350"), started
            target = {"task": started["task"], "number": started["number"]}
            assert _body(await session.call("context_task_extend", {**target, "minutes": 20}))["verdict"] == "extended"
            ended = _body(await session.call("context_task_end", {**target, "outcome": "released"}))
            assert ended["verdict"] == "ended"
            listed = _body(await session.call("context_tasks"))
            assert [task["state"] for task in listed["tasks"]] == ["released"]

    _run(scenario())


def test_time_bounds_refuse_integers_above_2_53_through_the_protocol(tmp_path, open_session):
    """A JSON integer a double cannot hold is invalid_argument; the decimal string of it is accepted."""

    async def scenario():
        async with open_session(tmp_path) as session:
            opened = _body(await session.call("context_open", {"name": "notes", "create": True}))
            handle = opened["session_handle"]
            nineteen = 1_797_653_203_030_199_400
            for tool, field, value in (
                ("context_recall", "until", 2**53),
                ("context_recall", "since", -(2**53)),
                ("context_latest", "until", 2**53),
            ):
                body = _body(await session.call(tool, {"session_handle": handle, field: value}))
                assert body["verdict"] == "ok", (tool, field, value, body)
            for tool, field, value in (
                ("context_recall", "until", 2**53 + 1),
                ("context_recall", "since", 2**53 + 1),
                ("context_latest", "until", nineteen),
                ("context_recall", "until", nineteen),
            ):
                body = _body(await session.call(tool, {"session_handle": handle, field: value}))
                assert body["verdict"] == "invalid_argument", (tool, field, value, body)
                assert field in body["message"], (tool, field, body["message"])
                assert "decimal string" in body["message"], body["message"]
            for tool, field in (("context_recall", "until"), ("context_latest", "until")):
                body = _body(await session.call(tool, {"session_handle": handle, field: str(nineteen)}))
                assert body["verdict"] != "invalid_argument", (tool, field, body)

    _run(scenario())


def test_time_bounds_refuse_floats_and_bools_through_the_protocol(tmp_path, open_session):
    """A float, a bool, or a non-integer number is invalid_argument with the field named."""

    async def scenario():
        async with open_session(tmp_path) as session:
            opened = _body(await session.call("context_open", {"name": "notes", "create": True}))
            handle = opened["session_handle"]
            rounded = 1.7976532030301993e18
            for tool, field, value, message in (
                ("context_recall", "since", 5.0, "since: pass the time as a decimal string"),
                ("context_recall", "until", 5.0, "until: pass the time as a decimal string"),
                ("context_latest", "until", 5.0, "until: pass the time as a decimal string"),
                ("context_recall", "since", rounded, "since: pass the time as a decimal string"),
                ("context_recall", "until", rounded, "until: pass the time as a decimal string"),
                ("context_latest", "until", rounded, "until: pass the time as a decimal string"),
                ("context_recall", "since", True, "since: does not match the tool schema"),
                ("context_recall", "until", True, "until: does not match the tool schema"),
                ("context_latest", "until", True, "until: does not match the tool schema"),
                ("context_recall", "since", 1.5, "since: does not match the tool schema"),
                ("context_recall", "until", 1.5, "until: does not match the tool schema"),
                ("context_latest", "until", 1.5, "until: does not match the tool schema"),
                ("context_recall", "start", 123, 'start: does not match the tool schema; pass "beginning" or the at '
                                                 "of an event as start, and a time as since"),
                ("context_recall", "end", 123, "end: does not match the tool schema"),
            ):
                body = _body(await session.call(tool, {"session_handle": handle, field: value}))
                assert body["verdict"] == "invalid_argument", (tool, field, value, body)
                assert body["message"] == message, (tool, field, value, body)

    _run(scenario())


@pytest.mark.parametrize(("tool", "arguments", "field"), [
    ("instance_control", {"action": "up", "keepers": True}, "keepers"),
    ("instance_control", {"action": "up", "keepers": "2"}, "keepers"),
    ("context_open", {"name": "notes", "create": "true"}, "create"),
    ("context_follow", {"subscriptions": [], "timeout_s": "1.5"}, "timeout_s"),
    ("context_follow", {"subscriptions": "[]"}, "subscriptions"),
    ("context_remember", {"session_handle": "h", "operation_id": "op", "content": "x",
                          "links": ["{}"]}, "links"),
])
def test_schema_types_are_checked_before_dispatch(tmp_path, monkeypatch, tool, arguments, field, open_session):
    from unittest.mock import AsyncMock

    async def scenario():
        async with open_session(tmp_path) as session:
            deployment = _Deployment(session.cluster, tmp_path / "work")
            session.app._instance = deployment
            handler = AsyncMock(wraps=getattr(session.app, tool))
            monkeypatch.setattr(session.app, tool, handler)

            reply = await session.call(tool, arguments)
            assert deployment.calls == []
            assert session.cluster.connects == 0
            handler.assert_not_called()
            _protocol_error(reply, tool, field)

    _run(scenario())


def test_schema_valid_json_text_is_passed_as_a_string(tmp_path, open_session):
    async def scenario():
        async with open_session(tmp_path) as session:
            opened = _body(await session.call("context_open", {"name": "notes", "create": True}))
            handle = opened["session_handle"]
            content = '{"temperature": 21}'
            saved = _body(await session.call("context_remember", {
                "session_handle": handle, "operation_id": "text", "content": content,
            }))
            assert saved["stored"] == "durable"
            latest = _body(await session.call("context_latest", {"session_handle": handle, "n": 1.0}))
            assert _texts(latest) == [content]

    _run(scenario())


def test_validation_error_inside_tool_stays_an_execution_error(tmp_path, monkeypatch, open_session, caplog):
    from pydantic import BaseModel

    class InternalRecord(BaseModel):
        internal_id: int

    async def close(session_handle):
        assert session_handle == "h"
        InternalRecord.model_validate({})

    async def scenario():
        async with open_session(tmp_path) as session:
            monkeypatch.setattr(session.app, "context_close", close)
            _protocol_error(await session.call("context_close", {}), "context_close", "session_handle")
            assert not any(record.exc_info for record in caplog.records)

            reply = await session.call("context_close", {"session_handle": "h"})
            assert reply.is_error is True
            assert "Error executing tool context_close" in _text(reply)
            assert "internal_id" in _text(reply)
            logged, = [record for record in caplog.records if record.exc_info]
            assert "context_close" in logged.message
            assert "Traceback" in caplog.text
            assert "internal_id" in caplog.text

    _run(scenario())


def test_budgets_are_honored_through_the_protocol(tmp_path, open_session):
    async def scenario():
        async with open_session(tmp_path) as session:
            opened = _body(await session.call("context_open", {"name": "notes", "create": True}))
            handle = opened["session_handle"]
            for op, text in (("page-a", "a"), ("page-b", "b")):
                stored = _body(await session.call("context_remember", {
                    "session_handle": handle, "operation_id": op, "content": text,
                }))
                assert stored["stored"] == "durable", stored
            _seal(session.cluster)
            page = _body(await session.call("context_recall", {"session_handle": handle, "max_events": 1}))
            assert _texts(page) == ["a"]
            assert page["has_more"] is True and page["next_cursor"]
            rest = _body(await session.call("context_recall", {
                "session_handle": handle, "cursor": page["next_cursor"], "max_events": 1,
            }))
            assert _texts(rest) == ["b"]

            wide = _body(await session.call("context_open", {"name": "wide", "create": True}))
            wide_handle = wide["session_handle"]
            big = _body(await session.call("context_remember", {
                "session_handle": wide_handle, "operation_id": "page-big", "content": "x" * 4000,
            }))
            assert big["stored"] == "durable", big
            after = _body(await session.call("context_remember", {
                "session_handle": wide_handle, "operation_id": "page-after", "content": "after",
            }))
            assert after["stored"] == "durable", after
            _seal(session.cluster)
            overrun = _body(await session.call("context_recall", {
                "session_handle": wide_handle, "max_json_bytes": 1024,
            }))
            assert overrun["json_overrun"] == "single event exceeds max_json_bytes"
            assert _texts(overrun) == ["x" * 4000]
            assert overrun["has_more"] is True

            # One native read is not enough once part of the story is archived.
            start = session.cluster.clock.now_ns()
            session.cluster.clock.set_ns(start)
            archived = _body(await session.call("context_remember", {
                "session_handle": handle, "operation_id": "arch-0", "content": "archived-0",
            }))
            assert archived["stored"] == "durable", archived
            session.cluster.clock.set_ns(start + 10 * 1_000_000_000)
            archived_1 = _body(await session.call("context_remember", {
                "session_handle": handle, "operation_id": "arch-1", "content": "archived-1",
            }))
            assert archived_1["stored"] == "durable", archived_1
            _seal(session.cluster)
            session.cluster.archive("chronolog", "notes", session.cluster.frontier("chronolog", "notes"))
            hot = _body(await session.call("context_remember", {
                "session_handle": handle, "operation_id": "hot", "content": "hot",
            }))
            assert hot["stored"] == "durable", hot
            _seal(session.cluster)
            short = _body(await session.call("context_recall", {
                "session_handle": handle, "max_read_calls": 1, "max_events": 10,
            }))
            assert short["has_more"] is True and short["answer_complete"] is False
            assert "hot" not in _texts(short)
            before = dict(session.cluster.read_calls)
            latest = _body(await session.call("context_latest", {
                "session_handle": handle, "n": 1, "max_read_calls": 1,
            }))
            after = session.cluster.read_calls
            # One playback is the whole budget. Replay would mean the limit was dropped.
            assert _texts(latest) == ["hot"], latest
            assert latest["has_more"] is True
            assert latest["selection_complete"] is False
            assert after["playback"] == before["playback"] + 1
            assert after["replay"] == before["replay"]
            assert after["tail"] == before["tail"]

            # Two subscriptions share max_events and max_json_bytes. The event that does not
            # fit is still the next one when the caller resumes.
            left = _body(await session.call("context_open", {"name": "left", "create": True}))
            right = _body(await session.call("context_open", {"name": "right", "create": True}))
            left_handle, right_handle = left["session_handle"], right["session_handle"]
            for handle_i, op, text in (
                    (left_handle, "cut-1", "n1"), (left_handle, "cut-2", "n2"),
                    (right_handle, "cut-big", "x" * 4000)):
                stored = _body(await session.call("context_remember", {
                    "session_handle": handle_i, "operation_id": op, "content": text,
                }))
                assert stored["stored"] == "durable", stored
            _seal(session.cluster)
            followed = _body(await session.call("context_follow", {
                "subscriptions": [
                    {"session_handle": left_handle, "from": "beginning"},
                    {"session_handle": right_handle, "from": "beginning"},
                ],
                "timeout_s": 10, "max_events": 1, "max_json_bytes": 3072,
            }))
            assert _page_texts(followed, left_handle) == ["n1"]
            assert _page_texts(followed, right_handle) == []
            left_token = _follow_token(followed, left_handle)
            right_token = _follow_token(followed, right_handle)
            rest_left = _body(await session.call("context_follow", {
                "subscriptions": [{"session_handle": left_handle, "from": left_token}],
                "timeout_s": 10, "max_events": 10, "max_json_bytes": 4096,
            }))
            assert _page_texts(rest_left, left_handle) == ["n2"]
            rest_right = _body(await session.call("context_follow", {
                "subscriptions": [{"session_handle": right_handle, "from": right_token}],
                "timeout_s": 10, "max_events": 10, "max_json_bytes": 8192,
            }))
            assert _page_texts(rest_right, right_handle) == ["x" * 4000]

    _run(scenario())


def test_remember_then_recall_and_latest(tmp_path, open_session):
    async def scenario():
        async with open_session(tmp_path) as session:
            opened = _body(await session.call("context_open", {"name": "notes", "create": True}))
            handle = opened["session_handle"]
            for op, text in (("mem-1", "alpha"), ("mem-2", "beta")):
                stored = _body(await session.call("context_remember", {
                    "session_handle": handle, "operation_id": op, "content": text,
                }))
                assert stored["stored"] == "durable", stored
                assert stored["receipt"]["story"] == "notes"
                assert stored["receipt"]["time"]
            _seal(session.cluster)
            recalled = _body(await session.call("context_recall", {"session_handle": handle}))
            assert _texts(recalled) == ["alpha", "beta"]
            assert recalled["answer_complete"] is True and recalled["has_more"] is False
            latest = _body(await session.call("context_latest", {"session_handle": handle, "n": 1}))
            assert _texts(latest) == ["beta"]
            assert "selection_complete" in latest

    _run(scenario())


@pytest.mark.parametrize(
    "extra, invalid",
    [({"app": "x"}, {}), ({"app": "x", "partition": "gpu"}, {}), ({"app": "x"}, {"attributes": []})],
    ids=["one", "several", "with-invalid-known"],
)
async def test_remember_refuses_unknown_arguments(tmp_path, extra, invalid, open_session):
    async with open_session(tmp_path) as session:
        opened = _body(await session.call("context_open", {"name": "notes", "create": True}))
        body = _body(await session.call("context_remember", {
            "session_handle": opened["session_handle"], "operation_id": "op", "content": "text",
            **extra, **invalid,
        }))

        assert (body["verdict"], body["answer_complete"], body["session_handle"]) == (
            "invalid_argument", True, None,
        )
        for name in extra:
            assert repr(name) in body["message"]
        _, _, arguments = body["message"].partition("context_remember has ")
        known = arguments.split(";", 1)[0].split(".", 1)[0]
        assert set(known.split(", ")) == _PROPERTIES["context_remember"]
        assert "extra facts in attributes" in body["message"]
        for name in invalid:
            assert f"{name}: does not match the tool schema" in body["message"]
        assert session.cluster.write_calls == 0


async def test_remember_shortens_a_long_unknown_name(tmp_path, open_session):
    async with open_session(tmp_path) as session:
        opened = _body(await session.call("context_open", {"name": "notes", "create": True}))
        name = "a" * 100_000
        body = _body(await session.call("context_remember", {
            "session_handle": opened["session_handle"], "operation_id": "op", "content": "text", name: 1,
        }))

        assert body["verdict"] == "invalid_argument", body["message"][:200]
        assert f"{name[:64]!r}..." in body["message"]
        assert len(body["message"]) < 1000
        assert session.cluster.write_calls == 0


async def test_remember_can_reuse_an_operation_id_after_refusing_unknown_arguments(tmp_path, open_session):
    async with open_session(tmp_path) as session:
        opened = _body(await session.call("context_open", {"name": "notes", "create": True}))
        handle = opened["session_handle"]
        arguments = {"session_handle": handle, "operation_id": "op", "content": "text"}
        refused = _body(await session.call("context_remember", {**arguments, "app": "x"}))
        stored = _body(await session.call("context_remember", {**arguments, "attributes": {"app": "x"}}))
        _seal(session.cluster)
        recalled = _body(await session.call("context_recall", {"session_handle": handle, "view": "full"}))

        assert stored["stored"] == "durable", (refused, stored)
        assert refused["verdict"] == "invalid_argument", refused
        assert stored["operation_id"] == "op"
        assert session.cluster.write_calls == 1
        assert _texts(recalled) == ["text"]
        assert recalled["events"][0]["attributes"] == {"app": "x"}


async def test_remember_accepts_every_argument_in_its_closed_schema(tmp_path, open_session):
    async with open_session(tmp_path) as session:
        listed = await session.client.list_tools()
        schemas = {tool.name: tool.input_schema for tool in listed.tools}
        remember_schema = schemas["context_remember"]
        opened = _body(await session.call("context_open", {"name": "notes", "create": True}))
        arguments = {
            "session_handle": opened["session_handle"], "operation_id": "op", "content": "text",
            "content_type": "text/plain", "attributes": {"app": "x"}, "kind": "failure", "links": [],
            "durability": "durable", "trace_id": "trace", "span_id": "span", "resend_after_absent": False,
        }
        assert set(arguments) == set(remember_schema["properties"])
        stored = _body(await session.call("context_remember", arguments))

        assert stored["stored"] == "durable", stored
        assert stored["receipt"]["story"] == "notes"
        assert session.cluster.write_calls == 1
        assert remember_schema.get("additionalProperties") is schemas["context_search"]["additionalProperties"] is False


@pytest.mark.parametrize("wait", [True, False])
async def test_remember_ignores_wait_for_previous(tmp_path, wait, open_session):
    async with open_session(tmp_path) as session:
        opened = _body(await session.call("context_open", {"name": "notes", "create": True}))
        handle = opened["session_handle"]
        arguments = {"session_handle": handle, "operation_id": "op", "content": "text"}
        stored = _body(await session.call("context_remember", {**arguments, "wait_for_previous": wait}))
        # The same operation without it: the argument is not part of the operation.
        retried = _body(await session.call("context_remember", arguments))
        _seal(session.cluster)
        recalled = _body(await session.call("context_recall", {"session_handle": handle, "view": "full"}))

        assert stored["stored"] == "durable", stored
        assert (retried["stored"], retried["receipt"]) == ("durable", stored["receipt"]), retried
        assert session.cluster.write_calls == 1
        assert _texts(recalled) == ["text"]
        assert "wait_for_previous" not in json.dumps(recalled)


@pytest.mark.parametrize("wait", [True, False])
async def test_search_ignores_wait_for_previous(tmp_path, wait, open_session):
    async with open_session(tmp_path, cluster=FakeCluster()) as session:
        session.app._wall_ns = session.cluster.clock.now_ns
        opened = _body(await session.call("context_open", {"name": "notes", "create": True}))
        _body(await session.call("context_remember", {
            "session_handle": opened["session_handle"], "operation_id": "op", "content": "oom", "kind": "failure",
        }))
        session.cluster.clock.advance(1)
        arguments = {"kinds": ["failure"], "since": "0"}
        found = _body(await session.call("context_search", {**arguments, "wait_for_previous": wait}))
        plain = _body(await session.call("context_search", arguments))

        assert [event["content"]["data"] for event in found["events"]] == ["oom"], found
        assert found == plain


@pytest.mark.parametrize("tool", ["context_remember", "context_search"])
@pytest.mark.parametrize(
    "extra, named",
    [
        ({"wait_for_previous": True, "app": "x"}, ["app"]),
        ({"wait_for_previous": "true"}, ["wait_for_previous"]),
        ({"wait_for_previous": 1}, ["wait_for_previous"]),
        ({"wait_for_previous": None}, ["wait_for_previous"]),
    ],
    ids=["beside-unknown", "string", "integer", "null"],
)
async def test_only_a_boolean_wait_for_previous_is_ignored(tmp_path, tool, extra, named, open_session):
    async with open_session(tmp_path) as session:
        opened = _body(await session.call("context_open", {"name": "notes", "create": True}))
        arguments = {
            "context_remember": {
                "session_handle": opened["session_handle"], "operation_id": "op", "content": "text",
            },
            "context_search": {"kinds": ["failure"]},
        }[tool]
        body = _body(await session.call(tool, {**arguments, **extra}))

        assert body["verdict"] == "invalid_argument", body
        unknown, _, known = body["message"].partition(f"; {tool} has ")
        assert unknown == f"unknown arguments: {', '.join(map(repr, named))}"
        assert "wait_for_previous" not in known
        assert session.cluster.write_calls == 0


def test_follow_token_is_reused_across_a_server_restart(tmp_path, open_session):
    async def first():
        async with open_session(tmp_path) as session:
            opened = _body(await session.call("context_open", {"name": "notes", "create": True}))
            handle = opened["session_handle"]
            for op, text in (("fol-a", "a"), ("fol-b", "b")):
                stored = _body(await session.call("context_remember", {
                    "session_handle": handle, "operation_id": op, "content": text,
                }))
                assert stored["stored"] == "durable", stored
            _seal(session.cluster)
            followed = _body(await session.call("context_follow", {
                "subscriptions": [{"session_handle": handle, "from": "beginning"}], "timeout_s": 10,
            }))
            assert _page_texts(followed, handle) == ["a", "b"]
            assert followed["answer_complete"] is False
            token = _follow_token(followed, handle)
            stored = _body(await session.call("context_remember", {
                "session_handle": handle, "operation_id": "fol-c", "content": "c",
            }))
            assert stored["stored"] == "durable", stored
            _seal(session.cluster)
            return session.cluster, token

    cluster, token = _run(first())
    assert cluster.holders("chronolog", "notes") == set()

    async def second():
        async with open_session(tmp_path, cluster=cluster) as session:
            opened = _body(await session.call("context_open", {"name": "notes", "create": True}))
            handle = opened["session_handle"]
            followed = _body(await session.call("context_follow", {
                "subscriptions": [{"session_handle": handle, "from": token}], "timeout_s": 10,
            }))
            assert _page_texts(followed, handle) == ["c"]
            assert "a" not in _page_texts(followed, handle)
            assert "b" not in _page_texts(followed, handle)

    _run(second())


def test_checkpoint_and_resume_round_trip(tmp_path, open_session):
    async def first():
        async with open_session(tmp_path) as session:
            opened = _body(await session.call("context_open", {"name": "notes", "create": True}))
            handle = opened["session_handle"]
            stored = _body(await session.call("context_remember", {
                "session_handle": handle, "operation_id": "ck-a", "content": "a",
            }))
            assert stored["stored"] == "durable", stored
            _seal(session.cluster)
            followed = _body(await session.call("context_follow", {
                "subscriptions": [{"session_handle": handle, "from": "beginning"}], "timeout_s": 10,
            }))
            token = _follow_token(followed, handle)
            saved = _body(await session.call("context_checkpoint", {
                "session_handle": handle, "processed": [token],
            }))
            assert saved["stored"] == "durable", saved
            assert saved["checkpoint_id"]
            later = _body(await session.call("context_remember", {
                "session_handle": handle, "operation_id": "ck-b", "content": "b",
            }))
            assert later["stored"] == "durable", later
            _seal(session.cluster)
            return session.cluster, token, saved["checkpoint_id"]

    cluster, token, checkpoint_id = _run(first())
    assert cluster.holders("chronolog", "notes") == set()

    async def second():
        async with open_session(tmp_path, cluster=cluster) as session:
            named = _body(await session.call("context_open", {
                "name": "notes", "checkpoint_id": checkpoint_id,
            }))
            assert named["verdict"] == "open", named
            assert named["processed"]["token"] == token
            closed = _body(await session.call("context_close", {"session_handle": named["session_handle"]}))
            assert closed["verdict"] == "closed", closed
            resumed = _body(await session.call("context_open", {"name": "notes", "resume": True}))
            assert resumed["verdict"] == "open", resumed
            assert resumed["processed"]["token"] == token
            followed = _body(await session.call("context_follow", {
                "subscriptions": [{"session_handle": resumed["session_handle"], "from": token}],
                "timeout_s": 10,
            }))
            assert _page_texts(followed, resumed["session_handle"]) == ["b"]

    _run(second())


def test_reconcile_after_an_uncertain_write(tmp_path, open_session):
    async def scenario():
        async with open_session(tmp_path) as session:
            opened = _body(await session.call("context_open", {"name": "notes", "create": True}))
            handle = opened["session_handle"]
            session.cluster.script_write(CL_ERR_DURABILITY_UNKNOWN, lands_after_s=5)
            first = _body(await session.call("context_remember", {
                "session_handle": handle, "operation_id": "op-uncertain", "content": "delayed",
            }))
            assert first["stored"] == "unknown", first
            assert first["outcome"] == "UNKNOWN"
            assert "context_reconcile" in first["verdict"]
            early = _body(await session.call("context_reconcile", {
                "session_handle": handle, "operation_ids": ["op-uncertain"],
            }))
            assert early["answer_complete"] is False
            assert early["operations"][0]["outcome"] == "UNKNOWN"
            session.cluster.clock.advance(5)
            landed = _body(await session.call("context_reconcile", {
                "session_handle": handle, "operation_ids": ["op-uncertain"],
            }))
            assert landed["answer_complete"] is True
            assert landed["operations"][0]["outcome"] == "LANDED"
            assert landed["operations"][0]["event_id"]["story"] == "notes"

    _run(scenario())


class _Deployment:
    """A deployment record the instance tools can list, start, and then open a context on."""

    def __init__(self, cluster, work):
        self.cluster = cluster
        self.work_dir = work
        self.identity = "writer-a"
        self.lease_error = None
        self._lease = None
        self.calls: list[tuple] = []

    @property
    def lease(self):
        return self._lease

    def template_portal(self):
        return "ofi+tcp://fake:5555/55"

    def deployment_id(self):
        return "fa" * 16

    def run(self, *arguments, **options):
        self.calls.append(arguments)
        on_start = options.get("on_start")
        if on_start is not None:
            on_start()
        command = arguments[0] if arguments else ""
        if command == "up":
            self.cluster.portal_up = True
            return self._record("ready", changed=True)
        if command == "status":
            if self.cluster.portal_up:
                return self._record("ready", changed=False)
            return self._record("stopped", changed=False)
        return {"ok": False, "verdict": "invalid_argument", "message": f"unknown command {command}"}

    def claim(self, portal):
        if portal != "ofi+tcp://fake:5555/55":
            self.lease_error = f"other deployment {portal}"
            return False
        if not self.cluster.portal_up:
            from chronomcp.instance import LeaseError
            raise LeaseError(f"no ChronoVisor of {self.work_dir} runs (deployment is stopped)")
        self._lease = "lease-a.json"
        self.lease_error = None
        return True

    def attach(self):
        self._lease = "lease-a.json"
        return True

    def detach(self):
        self._lease = None

    def release(self):
        self._lease = None

    def _record(self, state, *, changed):
        attached = []
        if self._lease is not None:
            attached = [{"lease": self._lease, "pid": 1, "identity": self.identity}]
        return {
            "ok": True, "state": state, "changed": changed, "reason": None,
            "attached": attached, "operation": None, "daemons": [],
            "endpoints": {"portal": "ofi+tcp://fake:5555/55", "query": None},
        }


def test_unbound_context_tool_reaches_instance_tools(tmp_path, open_session):
    """A fake deployment's record is usable, and up on that session opens a context."""

    async def scenario():
        async with open_session(tmp_path, portal_up=False) as session:
            work = tmp_path / "work"
            work.mkdir(exist_ok=True)
            session.app._instance = _Deployment(session.cluster, work)
            opened = _body(await session.call("context_open", {"name": "notes", "create": True}))
            assert opened["verdict"] == "unbound", opened
            assert "no ChronoVisor" in opened["message"]
            assert session.cluster.connects == 0
            listed = _body(await session.call("instance_list", {}))
            assert listed["verdict"] == "ok", listed
            assert len(listed["instances"]) == 1
            record = listed["instances"][0]
            assert record["state"] == "stopped" and record["bound"] is True
            assert record["id"] == str(work)
            assert record["connected"] is False
            up = _body(await session.call("instance_control", {
                "action": "up", "name": "default", "create": True,
            }))
            assert up["verdict"] == "ready", up
            assert up["changed"] is True and up["instance"]["connected"] is True
            assert any(call[:1] == ("up",) for call in session.app._instance.calls)
            opened = _body(await session.call("context_open", {"name": "notes", "create": True}))
            assert opened["verdict"] == "open", opened
            assert session.cluster.connects == 1
            refused = _body(await session.call("instance_control", {"action": "sideways"}))
            assert refused["verdict"] == "invalid_argument", refused
            again = _body(await session.call("context_recall", {"session_handle": "missing"}))
            assert again["verdict"] == "invalid_argument", again

    _run(scenario())


def test_search_through_the_protocol(tmp_path, open_session):
    async def scenario():
        async with open_session(tmp_path, cluster=FakeCluster()) as session:
            session.app._wall_ns = session.cluster.clock.now_ns
            opened = _body(await session.call("context_open", {"name": "notes", "create": True}))
            _body(await session.call("context_remember", {
                "session_handle": opened["session_handle"], "operation_id": "op", "content": "oom",
                "kind": "failure", "attributes": {"exit_code": 137},
            }))
            session.cluster.clock.advance(1)
            found = _body(await session.call("context_search", {
                "attributes": {"exit_code": 137}, "since": 0, "max_results": 5}))
            refused = _body(await session.call("context_search", {"kinds": "failure"}))
            return found, refused

    found, refused = _run(scenario())
    assert [event["content"]["data"] for event in found["events"]] == ["oom"]
    assert refused["verdict"] == "invalid_argument" and "kinds" in refused["message"]
    # Refused by the schema, before the tool ran: still not a complete search.
    assert refused["answer_complete"] is False


def test_search_refuses_an_argument_it_does_not_have(tmp_path, open_session):
    misspelled = {"story": "notes", "attribute": {"exit_code": 137}, "limit": 1}

    async def scenario():
        async with open_session(tmp_path, cluster=FakeCluster()) as session:
            listed = await session.client.list_tools()
            schema = next(tool for tool in listed.tools if tool.name == "context_search").input_schema
            refused = {
                name: _body(await session.call("context_search", {"kinds": ["failure"], name: value}))
                for name, value in misspelled.items()
            }
            long_name = _body(await session.call("context_search", {"x" * 1400: 1, "max_json_bytes": 1024}))
            many = _body(await session.call(
                "context_search", {**{f"unknown{i:03}": i for i in range(200)}, "max_json_bytes": 1024}))
            return schema, refused, long_name, many

    schema, refused, long_name, many = _run(scenario())
    assert schema["additionalProperties"] is False
    for name, body in refused.items():
        assert (body["verdict"], body["answer_complete"]) == ("invalid_argument", False), body
        assert repr(name) in body["message"]
        for known in _PROPERTIES["context_search"]:
            assert known in body["message"]
    assert long_name["json_bytes"] <= 1024 and "json_overrun" not in long_name
    assert "x" * 64 in long_name["message"]
    assert many["json_overrun"] == "metadata exceeds max_json_bytes"


def test_search_accepts_every_argument_it_publishes(tmp_path, open_session):
    async def scenario():
        async with open_session(tmp_path, cluster=FakeCluster()) as session:
            session.app._wall_ns = session.cluster.clock.now_ns
            event = {"story": "notes", "time": "1", "client_id": "1", "index": "0"}
            arguments = {
                "chronicle": "chronolog", "stories": ["notes"], "kinds": ["failure"], "actors": ["a"],
                "attributes": {"k": "v"}, "link_to": [{"type": "replaces"}], "event_ids": [event], "since": "0",
                "until": "now", "max_results": 1, "max_json_bytes": 4096, "view": "full",
            }
            assert set(arguments) == _PROPERTIES["context_search"]
            return _body(await session.call("context_search", arguments))

    assert _run(scenario())["verdict"] not in ("invalid_argument", "unbound")


def test_search_finds_a_3_10_0_record_by_its_id_only_as_described(tmp_path, open_session):
    async def scenario():
        async with open_session(tmp_path, cluster=FakeCluster()) as session:
            cluster = session.cluster
            session.app._wall_ns = cluster.clock.now_ns
            _body(await session.call("context_open", {"name": "notes", "create": True}))
            time, index, record = old.RECORDS[3]
            cluster._store(cluster._chronicles["chronolog"]["notes"],
                           Event(time, old.CLIENT_ID, index, record.encode()), "keeper-1")
            cluster.clock.set_ns(old.CLOCK_NS + 60_000_000_000)
            event = {"story": "notes", "time": str(time), "client_id": str(old.CLIENT_ID), "index": str(index)}
            by_id = _body(await session.call("context_search", {"event_ids": [event]}))
            by_kind = _body(await session.call("context_search", {"kinds": ["failure"]}))
            listed = await session.client.list_tools()
            tool = next(tool for tool in listed.tools if tool.name == "context_search")
            return by_id, by_kind, tool.description

    by_id, by_kind, description = _run(scenario())
    assert [event["kind"] for event in by_id["events"]] == ["failure"]
    assert by_kind["events"] == []
    assert "3.10.0 records match only event_ids" in description
    assert "Records written by 3.10.0 are not found" not in description


def test_search_refusal_before_binding_reads_the_byte_limit_as_a_call_does(tmp_path, open_session):
    name = "x" * 1400

    async def scenario():
        async with open_session(tmp_path, cluster=FakeCluster()) as session:
            async def refused(limit):
                return _body(await session.call("context_search", {name: 1, "max_json_bytes": limit}))

            whole_float = await refused(1024.0)
            others = [await refused(limit) for limit in (True, "1024", 1024.5, 512.0, 1e300)]
            return whole_float, others

    whole_float, others = _run(scenario())
    assert whole_float["json_bytes"] <= 1024 and "json_overrun" not in whole_float
    for body in others:
        assert name in body["message"] and "json_overrun" not in body, body
