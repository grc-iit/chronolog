"""Tests for context_remember and context_reconcile on the fake backend."""
from __future__ import annotations

import asyncio
import base64
import errno
import importlib.util
import json
import os
import pathlib
import signal
import stat
import subprocess
import sys
import textwrap
import threading
import time

import pytest

from chronomcp.backend import (
    BackendUnbound,
    CL_ERR_DEADLINE_EXCEEDED,
    CL_ERR_DURABILITY_UNKNOWN,
    CL_ERR_EVENT_TOO_EARLY,
    CL_ERR_EVENT_TOO_LATE,
    CL_ERR_FRONTIER_UNAVAILABLE,
    CL_ERR_OUTCOME_UNCONFIRMED,
    CL_ERR_QUERY_TIMED_OUT,
    CL_ERR_RPC_CAPACITY,
    CL_SUCCESS,
    Event,
    Fields,
    Position,
    TailResult,
)
from chronomcp.envelope import MAX_RECORD_BYTES, Memory, decode, digest, encode
from chronomcp.state import MAX_OPERATIONS, state_directory
from chronomcp.tokens import decode_at, decode_follow
from tests.fake_backend import FAKE_DEPLOYMENT, NS, FakeBackend, FakeCluster, bind_fake, open_state

PLUGIN = pathlib.Path(__file__).resolve().parents[1]
_MCP_MISSING = importlib.util.find_spec("mcp") is None


class MonoClock:
    def __init__(self, now: float = 0.0):
        self.now = now

    def __call__(self) -> float:
        return self.now


class WallClock:
    def __init__(self, now_ns: int = 1_700_000_000 * NS):
        self.now_ns = now_ns

    def __call__(self) -> int:
        return self.now_ns


def _loads(raw: str) -> dict:
    body = json.loads(raw)
    assert list(body)[:4] == ["verdict", "answer_complete", "has_more", "next_cursor"]
    assert body["next_cursor"] is None
    assert "json_bytes" in body
    return body


def _run(coro):
    return asyncio.run(asyncio.wait_for(coro, timeout=15.0))


def _make(
    tmp_path,
    *,
    cluster: FakeCluster | None = None,
    identity: str | None = "team/planner",
    chronicle: str = "chronolog",
    timeout_s: float = 10.0,
    monotonic=None,
    wall_ns=None,
    reconcile_margin_s: float = 46.0,
    write_timeout_ms: int = 10000,
    write_attempts: int = 3,
    reconcile_page_size: int = 500,
):
    from chronomcp.server import ChronologApp

    cluster = cluster or FakeCluster()
    backend = FakeBackend(cluster)
    app = ChronologApp(
        backend,
        identity=identity,
        chronicle=chronicle,
        home=tmp_path,
        idle_close_s=0.0,
        timeout_s=timeout_s,
        monotonic=monotonic,
        wall_ns=wall_ns,
        reconcile_margin_s=reconcile_margin_s,
        write_timeout_ms=write_timeout_ms,
        write_attempts=write_attempts,
        reconcile_page_size=reconcile_page_size,
    )
    bind_fake(app)
    return cluster, backend, app


def _seed_ops(home, identity, operations):
    directory = state_directory(identity, home)
    directory.mkdir(parents=True, exist_ok=True)
    os.chmod(directory, 0o700)
    contexts = {}
    for (agent, story), ops in operations.items():
        tagged = [dict(op, deployment=FAKE_DEPLOYMENT) for op in ops]
        contexts.setdefault(agent, {})[story] = {"operations": tagged, "processed": None, "deployment": None}
    doc = {"version": 2, "contexts": contexts, "frontiers": {}, "checkpoints": {}}
    path = directory / "state.json"
    path.write_text(json.dumps(doc), encoding="utf-8")
    os.chmod(path, 0o600)


# 1. Basic remember, envelope, two-point fsync, retry, conflict


def test_remember_durable_and_accepted_fsyncs_at_both_points_and_retries_without_sending(tmp_path, monkeypatch):
    cluster, backend, app = _make(tmp_path)

    async def scenario():
        opened = _loads(await app.context_open(name="notes", agent="self", create=True))
        handle = opened["session_handle"]

        events: list[str] = []
        real_fsync = os.fsync
        real_write = backend._native_write

        def spy_fsync(fd):
            if not stat.S_ISDIR(os.fstat(fd).st_mode):
                events.append("state_fsync")
            return real_fsync(fd)

        def spy_write(*args, **kwargs):
            events.append("native_write")
            return real_write(*args, **kwargs)

        monkeypatch.setattr(os, "fsync", spy_fsync)
        monkeypatch.setattr(backend, "_native_write", spy_write)

        first = _loads(await app.context_remember(
            session_handle=handle,
            operation_id="op-1",
            content="alpha",
            kind="observation",
            attributes={"k": "v"},
            trace_id="t1",
            span_id="s1",
        ))
        retry = _loads(await app.context_remember(
            session_handle=handle,
            operation_id="op-1",
            content="alpha",
            kind="observation",
            attributes={"k": "v"},
            trace_id="t1",
            span_id="s1",
        ))
        conflict = _loads(await app.context_remember(
            session_handle=handle,
            operation_id="op-1",
            content="changed",
            kind="observation",
        ))
        accepted = _loads(await app.context_remember(
            session_handle=handle,
            operation_id="op-2",
            content={"encoding": "base64", "data": base64.b64encode(b"\xff\x00").decode("ascii")},
            durability="accepted",
        ))
        return first, retry, conflict, accepted, events

    first, retry, conflict, accepted, events = _run(scenario())
    assert first["verdict"] == "durable"
    assert first["answer_complete"] is True
    assert first["operation_id"] == "op-1"
    assert first["stored"] == "durable"
    assert first["outcome"] == "DURABLE"
    assert first["original_ack_received"] is True
    assert first["receipt"]["story"] == "notes"
    assert first["receipt"]["time"].isdigit() and int(first["receipt"]["time"]) > 0
    assert set(first["receipt"]) == {"story", "time", "client_id", "index"}

    # Exact two-point fsync order around native_write for op-1 (plus op-2)
    assert events[:3] == ["state_fsync", "native_write", "state_fsync"]
    assert cluster.write_calls == 2

    assert retry["stored"] == "durable"
    assert retry["outcome"] == "DURABLE"
    assert retry["receipt"] == first["receipt"]

    assert conflict["stored"] == "rejected"
    assert conflict["outcome"] == "REJECTED"
    assert conflict["receipt"] is None
    assert "operation_id reused with other content" in conflict["message"]

    assert accepted["stored"] == "ram_only_may_vanish"
    assert accepted["outcome"] == "RAM_ONLY_MAY_VANISH"
    assert accepted["receipt"]["story"] == "notes"

    stored = cluster.stored("chronolog", "notes")
    assert len(stored) == 2
    dec0 = decode(stored[0])
    assert dec0.op == "op-1"
    assert dec0.kind == "observation"
    assert dec0.actor == 'agent-context/v1:["team/planner","self"]'
    assert dec0.attributes == {"k": "v", "trace_id": "t1", "span_id": "s1"}
    assert dec0.trace_id == "t1"
    assert dec0.span_id == "s1"
    dec1 = decode(stored[1])
    assert dec1.op == "op-2"
    assert dec1.encoding == "base64"
    assert base64.b64decode(dec1.data) == b"\xff\x00"


def test_remember_never_returns_durable_when_step3_fsync_fails(tmp_path, monkeypatch):
    cluster, _backend, app = _make(tmp_path)

    async def scenario():
        opened = _loads(await app.context_open(name="notes", create=True))
        handle = opened["session_handle"]
        real_replace = os.replace
        calls = [0]

        def fail_step3_replace(src, dst):
            calls[0] += 1
            if calls[0] == 2:
                raise OSError(errno.ENOSPC, "disk full on step 3")
            return real_replace(src, dst)

        monkeypatch.setattr(os, "replace", fail_step3_replace)
        res = _loads(await app.context_remember(session_handle=handle, operation_id="op-1", content="important"))
        monkeypatch.setattr(os, "replace", real_replace)
        # Reconcile finds it landed because ChronoLog stored it while state stayed unknown.
        cluster.clock.advance(20)
        rec = _loads(await app.context_reconcile(session_handle=handle, operation_ids=["op-1"]))
        return res, rec

    res, rec = _run(scenario())
    assert res["stored"] == "unknown"
    assert res["outcome"] == "UNKNOWN"
    assert res["answer_complete"] is False
    # The receipt names the event. It does not say that the write was acknowledged.
    written = cluster.stored("chronolog", "notes")[0]
    assert res["receipt"] == {
        "story": "notes", "time": str(written.time), "client_id": str(written.client_id), "index": str(written.index)}
    assert res["original_ack_received"] is False
    assert "disk full" in res["message"]
    assert len(cluster.stored("chronolog", "notes")) == 1
    assert rec["operations"][0]["outcome"] == "LANDED"


def test_remember_step2_failure_sends_nothing(tmp_path, monkeypatch):
    cluster, _backend, app = _make(tmp_path)

    async def scenario():
        opened = _loads(await app.context_open(name="notes", create=True))
        handle = opened["session_handle"]

        def boom(src, dst):
            raise OSError(errno.ENOSPC, "disk full on step 2")

        monkeypatch.setattr(os, "replace", boom)
        return _loads(await app.context_remember(session_handle=handle, operation_id="op-1", content="never-sent"))

    res = _run(scenario())
    assert res["stored"] == "rejected"
    assert res["outcome"] == "REJECTED"
    assert res["receipt"] is None
    assert cluster.write_calls == 0
    assert app.state.operation("self", "chronolog/notes", "op-1") is None


def test_remember_resource_exhausted_at_10000_unresolved_sends_nothing(tmp_path):
    ops = [
        {"op": f"u{i}", "digest": f"d{i}", "outcome": "unknown", "time": None, "client_id": None, "floor": 0}
        for i in range(MAX_OPERATIONS)
    ]
    _seed_ops(tmp_path, "team/planner", {("self", "chronolog/notes"): ops})
    cluster, _backend, app = _make(tmp_path)

    async def scenario():
        opened = _loads(await app.context_open(name="notes", create=True))
        return _loads(await app.context_remember(
            session_handle=opened["session_handle"], operation_id="overflow", content="x",
        ))

    res = _run(scenario())
    assert res["verdict"] == "resource_exhausted"
    assert res["stored"] == "rejected"
    assert cluster.write_calls == 0


def test_remember_rejects_invalid_inputs_and_backend_errors_cleanly(tmp_path):
    cluster, _backend, app = _make(tmp_path)

    async def scenario():
        opened = _loads(await app.context_open(name="notes", create=True))
        ro = _loads(await app.context_open(name="notes", agent="reader", create=True, access="read_only"))
        h = opened["session_handle"]
        out = {}
        out["ro"] = _loads(await app.context_remember(
            session_handle=ro["session_handle"], operation_id="r", content="x",
        ))
        out["reserved_kind"] = _loads(await app.context_remember(
            session_handle=h, operation_id="k1", content="x", kind="chronolog.internal",
        ))
        out["too_many_links"] = _loads(await app.context_remember(
            session_handle=h, operation_id="l1", content="x",
            links=[{"type": "ref", "event_id": {"story": "notes", "time": "1", "client_id": "1", "index": "0"}}] * 17,
        ))
        out["bad_durability"] = _loads(await app.context_remember(
            session_handle=h, operation_id="d1", content="x", durability="magic",
        ))
        out["bad_b64"] = _loads(await app.context_remember(
            session_handle=h, operation_id="b1", content={"encoding": "base64", "data": "!!!not-base64!!!"},
        ))
        cluster.wal = False
        out["wal_off"] = _loads(await app.context_remember(session_handle=h, operation_id="w1", content="x"))
        cluster.wal = True
        cluster.script_write(CL_ERR_EVENT_TOO_LATE)
        out["too_late"] = _loads(await app.context_remember(session_handle=h, operation_id="t1", content="x"))
        cluster.script_write(CL_ERR_EVENT_TOO_EARLY)
        out["too_early"] = _loads(await app.context_remember(session_handle=h, operation_id="t2", content="x"))
        return out

    out = _run(scenario())
    assert "read_only" in out["ro"]["verdict"]
    assert out["ro"]["stored"] == "rejected"
    assert out["reserved_kind"]["stored"] == "rejected"
    assert out["too_many_links"]["stored"] == "rejected"
    assert out["bad_durability"]["stored"] == "rejected"
    assert out["bad_b64"]["stored"] == "rejected"
    # Validation errors did not touch state or send writes.
    assert app.state.operation("self", "chronolog/notes", "k1") is None
    assert out["wal_off"]["verdict"] == "rejected"
    assert out["wal_off"]["stored"] == "rejected"
    assert "--wal" in out["wal_off"]["message"]
    assert out["too_late"]["verdict"] == "rejected"
    assert "ingest window" in out["too_late"]["message"]
    assert out["too_early"]["verdict"] == "rejected"
    assert "ingest window" in out["too_early"]["message"]


def test_remember_rejects_oversize_record_before_sending(tmp_path, monkeypatch):
    from chronomcp import envelope as env_mod

    cluster, _backend, app = _make(tmp_path)
    monkeypatch.setattr(env_mod, "MAX_RECORD_BYTES", 200)

    async def scenario():
        opened = _loads(await app.context_open(name="notes", create=True))
        return _loads(await app.context_remember(
            session_handle=opened["session_handle"], operation_id="big", content="x" * 250,
        ))

    res = _run(scenario())
    assert res["stored"] == "rejected"
    assert cluster.write_calls == 0
    # What the WAL leaves for the record next to the largest fields block.
    assert MAX_RECORD_BYTES == (256 << 20) - 36 - 6 - 65536


# 2. Per-(agent, story) serialization and cancellation / timeout


def test_one_operation_in_flight_per_agent_story_and_second_returns_blocked_behind(tmp_path):
    cluster, _backend, app = _make(tmp_path, timeout_s=0.12)

    async def scenario():
        opened = _loads(await app.context_open(name="notes", agent="a", create=True))
        other_agent = _loads(await app.context_open(name="notes", agent="b", create=True))
        h_a, h_b = opened["session_handle"], other_agent["session_handle"]

        cluster.gate_writes()
        first_task = asyncio.create_task(app.context_remember(
            session_handle=h_a, operation_id="op-1", content="first",
        ))
        deadline = time.monotonic() + 2.0
        while cluster.writes_waiting == 0:
            if time.monotonic() > deadline:
                cluster.open_writes()
                raise AssertionError("first write did not reach gate")
            await asyncio.sleep(0.01)

        # Second op on same (agent, story) waits up to timeout then returns blocked behind op-1.
        blocked = _loads(await app.context_remember(
            session_handle=h_a, operation_id="op-2", content="second",
        ))
        # Different agent on same story is NOT blocked by agent a's slot (enters backend gate too).
        other_task = asyncio.create_task(app.context_remember(
            session_handle=h_b, operation_id="op-b", content="from-b",
        ))
        deadline = time.monotonic() + 2.0
        while cluster.writes_waiting < 2:
            if time.monotonic() > deadline:
                cluster.open_writes()
                raise AssertionError("other agent write did not enter backend concurrently")
            await asyncio.sleep(0.01)

        # First call itself timed out at 0.12s because write is gated -> unknown!
        first_res = _loads(await first_task)
        cluster.open_writes()
        other_res = _loads(await other_task)
        # Wait briefly for background step 3 of op-1 to settle and release slot.
        deadline = time.monotonic() + 2.0
        while time.monotonic() < deadline:
            rec = app.state.operation("a", "chronolog/notes", "op-1")
            if rec is not None and rec["outcome"] == "durable":
                break
            await asyncio.sleep(0.01)
        # Retrying op-1 now sees durable without sending a second copy!
        retried_op1 = _loads(await app.context_remember(
            session_handle=h_a, operation_id="op-1", content="first",
        ))
        # And op-2 can now succeed!
        after_op2 = _loads(await app.context_remember(
            session_handle=h_a, operation_id="op-2", content="second",
        ))
        return blocked, first_res, other_res, retried_op1, after_op2

    blocked, first_res, other_res, retried_op1, after_op2 = _run(scenario())
    assert blocked["stored"] == "rejected"
    assert "blocked behind op-1" in blocked["verdict"]
    assert blocked["blocking_operation_id"] == "op-1"
    # Dispatched op-1 timed out: reported unknown, NEVER rejected/error hiding it.
    assert first_res["stored"] == "unknown"
    assert first_res["outcome"] == "UNKNOWN"
    assert "context_reconcile" in first_res["verdict"]
    assert other_res["stored"] in ("durable", "unknown")
    assert retried_op1["stored"] == "durable"
    assert after_op2["stored"] == "durable"
    assert [decode(e).op for e in cluster.stored("chronolog", "notes")].count("op-1") == 1


def test_cancelled_remember_completes_step3_and_releases_slot(tmp_path):
    cluster, _backend, app = _make(tmp_path, timeout_s=5.0)

    async def scenario():
        opened = _loads(await app.context_open(name="notes", create=True))
        handle = opened["session_handle"]
        cluster.gate_writes()
        task = asyncio.create_task(app.context_remember(
            session_handle=handle, operation_id="op-cancel", content="keep-me",
        ))
        deadline = time.monotonic() + 2.0
        while cluster.writes_waiting == 0:
            if time.monotonic() > deadline:
                cluster.open_writes()
                raise AssertionError("write did not reach gate")
            await asyncio.sleep(0.01)

        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

        cluster.open_writes()
        # Next op waits for op-cancel's shielded Step 3 to finish, then succeeds cleanly.
        second = _loads(await app.context_remember(
            session_handle=handle, operation_id="op-after", content="after",
        ))
        retry = _loads(await app.context_remember(
            session_handle=handle, operation_id="op-cancel", content="keep-me",
        ))
        return second, retry

    second, retry = _run(scenario())
    assert second["stored"] == "durable"
    assert retry["stored"] == "durable"
    assert cluster.write_calls == 2


def test_concurrent_same_op_different_digest_refused_and_same_digest_dedupes(tmp_path):
    cluster, _backend, app = _make(tmp_path, timeout_s=5.0)

    async def scenario():
        opened = _loads(await app.context_open(name="notes", create=True))
        handle = opened["session_handle"]
        cluster.gate_writes()
        first = asyncio.create_task(app.context_remember(
            session_handle=handle, operation_id="op-same", content="v1",
        ))
        deadline = time.monotonic() + 2.0
        while cluster.writes_waiting == 0:
            if time.monotonic() > deadline:
                cluster.open_writes()
                raise AssertionError("write did not reach gate")
            await asyncio.sleep(0.01)

        conflict = _loads(await app.context_remember(
            session_handle=handle, operation_id="op-same", content="v2",
        ))
        dup = asyncio.create_task(app.context_remember(
            session_handle=handle, operation_id="op-same", content="v1",
        ))
        await asyncio.sleep(0.03)
        cluster.open_writes()
        r1 = _loads(await first)
        r2 = _loads(await dup)
        return conflict, r1, r2

    conflict, r1, r2 = _run(scenario())
    assert conflict["stored"] == "rejected"
    assert "operation_id reused with other content" in conflict["message"]
    assert r1["stored"] == "durable"
    assert r2["stored"] == "durable"
    assert r2["receipt"] == r1["receipt"]
    assert cluster.write_calls == 1


# 3. DURABILITY_UNKNOWN (with time T): LANDED, ABSENT, UNKNOWN, partial replay, resend_after_absent


def test_durability_unknown_reconciles_to_landed_and_retry_does_not_resend(tmp_path):
    cluster, _backend, app = _make(tmp_path)

    async def scenario():
        opened = _loads(await app.context_open(name="notes", create=True))
        h = opened["session_handle"]
        cluster.script_write(CL_ERR_DURABILITY_UNKNOWN, lands_after_s=5)
        first = _loads(await app.context_remember(session_handle=h, operation_id="op-u1", content="delayed"))
        # Retrying before reconcile returns unknown; call context_reconcile without resending.
        before = _loads(await app.context_remember(session_handle=h, operation_id="op-u1", content="delayed"))
        # Before it lands (and frontier held below it), reconcile returns UNKNOWN.
        still_unknown = _loads(await app.context_reconcile(session_handle=h, operation_ids=["op-u1"]))
        # Advance clock so it lands.
        cluster.clock.advance(5)
        landed = _loads(await app.context_reconcile(session_handle=h, operation_ids=["op-u1"]))
        # Retrying after LANDED does not resend.
        after = _loads(await app.context_remember(session_handle=h, operation_id="op-u1", content="delayed"))
        return first, before, still_unknown, landed, after

    first, before, still_unknown, landed, after = _run(scenario())
    assert first["stored"] == "unknown"
    assert first["outcome"] == "UNKNOWN"
    assert first["verdict"] == "unknown; call context_reconcile"
    assert first["receipt"] is not None and first["original_ack_received"] is False
    assert before["receipt"] == first["receipt"] and before["original_ack_received"] is False
    assert before["stored"] == "unknown"
    assert before["verdict"] == "unknown; call context_reconcile"
    assert cluster.write_calls == 1

    assert still_unknown["answer_complete"] is False
    assert still_unknown["operations"][0]["outcome"] == "UNKNOWN"

    assert landed["answer_complete"] is True
    op_entry = landed["operations"][0]
    assert op_entry["outcome"] == "LANDED"
    assert op_entry["event_id"] == first["receipt"]
    assert decode_at(op_entry["at"], expected_story="chronolog/notes")
    assert decode_follow(op_entry["landed"], expected_story="chronolog/notes")

    assert after["stored"] == "ram_only_may_vanish"
    assert after["outcome"] == "LANDED"
    assert after["receipt"] == first["receipt"]
    assert after["original_ack_received"] is False
    assert cluster.write_calls == 1


def test_durability_unknown_absent_once_complete_through_passes_and_resend_after_absent(tmp_path):
    cluster, _backend, app = _make(tmp_path)

    async def scenario():
        opened = _loads(await app.context_open(name="notes", create=True))
        h = opened["session_handle"]
        cluster.script_write(CL_ERR_DURABILITY_UNKNOWN, lands_after_s=None)
        first = _loads(await app.context_remember(session_handle=h, operation_id="op-lost", content="retry-me"))
        # Frontier is still below T -> UNKNOWN.
        early = _loads(await app.context_reconcile(session_handle=h))
        # Advance clock so complete_through passes T (lag_s = 16).
        cluster.clock.advance(20)
        # Partial replay must NEVER yield ABSENT!
        cluster.truncate_next_replay(0)
        partial = _loads(await app.context_reconcile(session_handle=h))
        outcome_after_partial = app.state.operation("self", "chronolog/notes", "op-lost")["outcome"]
        # Clean replay with complete_through > T -> ABSENT!
        absent = _loads(await app.context_reconcile(session_handle=h))
        outcome_after_absent = app.state.operation("self", "chronolog/notes", "op-lost")["outcome"]
        # Retry without resend_after_absent does not send.
        no_resend = _loads(await app.context_remember(session_handle=h, operation_id="op-lost", content="retry-me"))
        # Retry with resend_after_absent and different content is refused.
        bad_resend = _loads(await app.context_remember(
            session_handle=h, operation_id="op-lost", content="different", resend_after_absent=True,
        ))
        # Retry with resend_after_absent and same content sends as new write.
        resent = _loads(await app.context_remember(
            session_handle=h, operation_id="op-lost", content="retry-me", resend_after_absent=True,
        ))
        return (first, early, partial, outcome_after_partial, absent, outcome_after_absent,
                no_resend, bad_resend, resent)

    (first, early, partial, outcome_after_partial, absent, outcome_after_absent,
     no_resend, bad_resend, resent) = _run(scenario())
    assert first["stored"] == "unknown"
    assert early["operations"][0]["outcome"] == "UNKNOWN"
    assert early["answer_complete"] is False

    assert partial["operations"][0]["outcome"] == "UNKNOWN"
    assert partial["answer_complete"] is False
    assert outcome_after_partial == "unknown"

    assert absent["operations"][0]["outcome"] == "ABSENT"
    assert absent["operations"][0]["absence_provable"] is True
    assert absent["answer_complete"] is True
    assert outcome_after_absent == "absent"

    assert no_resend["outcome"] == "ABSENT"
    assert no_resend["stored"] == "rejected"
    assert bad_resend["stored"] == "rejected"
    assert "operation_id reused with other content" in bad_resend["message"]
    assert resent["stored"] == "durable"
    assert resent["outcome"] == "DURABLE"
    assert resent["receipt"] is not None
    assert cluster.write_calls == 2
    assert len(cluster.stored("chronolog", "notes")) == 1


def test_partial_replay_from_unanswered_keeper_or_unreadable_archive_never_yields_absent(tmp_path):
    cluster = FakeCluster(keepers=["keeper-1", "keeper-2"])
    _cluster, _backend, app = _make(tmp_path, cluster=cluster)

    async def scenario():
        opened = _loads(await app.context_open(name="notes", create=True))
        h = opened["session_handle"]
        cluster.script_write(CL_ERR_DURABILITY_UNKNOWN, lands_after_s=None)
        await app.context_remember(session_handle=h, operation_id="op-k", content="hello")
        cluster.clock.advance(30)
        # One keeper unanswered -> CL_ERR_PARTIAL_RESULT -> must stay UNKNOWN, never ABSENT!
        cluster.set_keeper("keeper-2", "no_answer")
        r1 = _loads(await app.context_reconcile(session_handle=h, operation_ids=["op-k"]))
        # Archive unreadable with boundary > T -> CL_ERR_PARTIAL_RESULT -> must stay UNKNOWN!
        cluster.set_keeper("keeper-2", "claim")
        cluster.archive("chronolog", "notes", cluster.frontier("chronolog", "notes"))
        cluster.archive_unreadable = True
        r2 = _loads(await app.context_reconcile(session_handle=h, operation_ids=["op-k"]))
        cluster.archive_unreadable = False
        r3 = _loads(await app.context_reconcile(session_handle=h, operation_ids=["op-k"]))
        return r1, r2, r3

    r1, r2, r3 = _run(scenario())
    assert r1["operations"][0]["outcome"] == "UNKNOWN"
    assert {"keeper": "keeper-2", "reason": "no_answer"} in r1["holding_back"]
    assert r2["operations"][0]["outcome"] == "UNKNOWN"
    assert {"keeper": None, "reason": "archive_unreadable"} in r2["holding_back"]
    assert r3["operations"][0]["outcome"] == "ABSENT"
    assert r3["holding_back"] == []


def test_reconcile_never_seen_id_is_unknown_with_absence_provable_false(tmp_path):
    _cluster, _backend, app = _make(tmp_path)

    async def scenario():
        opened = _loads(await app.context_open(name="notes", create=True))
        return _loads(await app.context_reconcile(
            session_handle=opened["session_handle"], operation_ids=["never-seen"],
        ))

    res = _run(scenario())
    assert res["answer_complete"] is False
    assert res["operations"] == [{
        "operation_id": "never-seen",
        "outcome": "UNKNOWN",
        "absence_provable": False,
        "permanently_unknown": False,
        "event_id": None,
        "at": None,
        "landed": None,
        "reason": "operation_id never recorded in state file",
    }]
    assert app.state.operation("self", "chronolog/notes", "never-seen") is None


# 4. Crash after step 2 (real SIGKILL subprocess) and no-time reconcile


_CRASH_CHILD = textwrap.dedent(
    """
    import asyncio, json, os, signal, sys

    from chronomcp.server import ChronologApp
    from tests.fake_backend import FakeBackend, FakeCluster, bind_fake, open_state

    async def main():
        home, dump_path, should_land = sys.argv[1:4]
        cluster = FakeCluster()
        backend = FakeBackend(cluster)
        app = ChronologApp(backend, identity="team/planner", home=home, idle_close_s=0)
        opened = json.loads(await app.context_open(name="notes", create=True))
        h = opened["session_handle"]
        real_write = backend._native_write

        def crash_on_write(handle, record, durability, timeout_ms, attempts, fields):
            if should_land == "1":
                real_write(handle, record, durability, timeout_ms, attempts, fields)
            stored = [
                {"time": e.time, "client_id": e.client_id, "index": e.index, "record": e.record.decode("utf-8"),
                 "actor": e.fields.actor}
                for e in cluster.stored("chronolog", "notes")
            ]
            with open(dump_path, "w", encoding="utf-8") as f:
                json.dump({"clock_ns": cluster.clock.now_ns(), "stored": stored}, f)
                f.flush()
                os.fsync(f.fileno())
            os.kill(os.getpid(), signal.SIGKILL)

        backend._native_write = crash_on_write
        await app.context_remember(session_handle=h, operation_id="op-crash", content="after-step-2")

    asyncio.run(main())
    """
)


@pytest.mark.parametrize("should_land", ["1", "0"])
def test_crash_after_step2_sigkill_then_reconcile_from_floor(tmp_path, should_land):
    home = tmp_path / "home"
    dump_path = tmp_path / "cluster.json"
    proc = subprocess.run(
        [sys.executable, "-c", _CRASH_CHILD, str(home), str(dump_path), should_land],
        cwd=PLUGIN,
        env={**os.environ, "PYTHONPATH": str(PLUGIN / "src")},
        capture_output=True,
        timeout=15,
    )
    assert proc.returncode == -signal.SIGKILL, proc.stderr.decode()
    snapshot = json.loads(dump_path.read_text(encoding="utf-8"))

    # Rebuild the surviving cluster state in the restarted server process.
    cluster = FakeCluster()
    cluster.clock.set_ns(snapshot["clock_ns"])
    mono = MonoClock(0.0)
    _cluster, _backend, app = _make(home, cluster=cluster, monotonic=mono)

    async def scenario():
        opened = _loads(await app.context_open(name="notes", create=True))
        assert opened["unresolved_operation_ids"] == ["op-crash"]
        op_rec = app.state.operation("self", "chronolog/notes", "op-crash")
        assert op_rec["outcome"] == "unknown"
        assert op_rec["time"] is None
        assert op_rec["floor"] > 0

        # Restore any events that landed in the cluster before the crash.
        story_obj = cluster._chronicles["chronolog"]["notes"]
        for item in snapshot["stored"]:
            ev = Event(item["time"], item["client_id"], item["index"], item["record"].encode("utf-8"),
                       Fields(actor=item["actor"]))
            cluster._store(story_obj, ev, cluster.keepers[0])

        h = opened["session_handle"]
        # First reconcile establishes F; advance clock enough for the event to seal (or F + margin).
        r1 = _loads(await app.context_reconcile(session_handle=h))
        cluster.clock.advance(50)
        mono.now = 35.0  # past attempts * timeout_ms (30s)
        r2 = _loads(await app.context_reconcile(session_handle=h))
        return r1, r2

    r1, r2 = _run(scenario())
    assert r1["operations"][0]["outcome"] == "UNKNOWN"
    if should_land == "1":
        assert r2["operations"][0]["outcome"] == "LANDED"
        assert app.state.operation("self", "chronolog/notes", "op-crash")["outcome"] == "landed"
    else:
        assert r2["operations"][0]["outcome"] == "ABSENT"
        assert app.state.operation("self", "chronolog/notes", "op-crash")["outcome"] == "absent"


def test_d18_host_clock_step_backward_by_one_hour_between_step2_and_stamp_still_finds_event(tmp_path):
    cluster = FakeCluster()
    keeper_t0 = cluster.clock.now_ns()
    # Host wall clock starts 1 hour ahead of keeper clock when step 2 runs.
    wall = WallClock(keeper_t0 + 3600 * NS)
    mono = MonoClock(100.0)
    _cluster, backend, app = _make(tmp_path, cluster=cluster, monotonic=mono, wall_ns=wall)

    async def scenario():
        opened = _loads(await app.context_open(name="notes", create=True))
        h = opened["session_handle"]
        real_write = backend._native_write

        def step_clock_back_and_write(handle, record, durability, timeout_ms, attempts, fields):
            # Step host wall clock back by 1 hour between step 2 and stamping!
            wall.now_ns -= 3600 * NS
            cluster.script_write(CL_ERR_OUTCOME_UNCONFIRMED, lands_after_s=0)
            return real_write(handle, record, durability, timeout_ms, attempts, fields)

        backend._native_write = step_clock_back_and_write
        rem = _loads(await app.context_remember(
            session_handle=h, operation_id="op-step-back", content="after-ntp-step", durability="accepted",
        ))
        assert rem["stored"] == "unknown"
        op_rec = app.state.operation("self", "chronolog/notes", "op-step-back")
        assert op_rec["time"] is None
        assert op_rec["floor"] == keeper_t0 - 16 * NS

        # Advance keeper clock so the event seals and becomes visible to TailStory.
        cluster.clock.advance(20)
        rec = _loads(await app.context_reconcile(session_handle=h, operation_ids=["op-step-back"]))
        return rec

    rec = _run(scenario())
    assert rec["answer_complete"] is True
    assert rec["operations"][0]["outcome"] == "LANDED"


def test_d18_absent_only_at_f_plus_margin_with_clean_holding_back_and_unknown_before(tmp_path):
    cluster = FakeCluster(keepers=["keeper-1", "keeper-2"])
    mono = MonoClock(0.0)
    _cluster, _backend, app = _make(tmp_path, cluster=cluster, monotonic=mono, reconcile_margin_s=46.0)

    async def scenario():
        opened = _loads(await app.context_open(name="notes", create=True))
        h = opened["session_handle"]
        cluster.script_write(CL_ERR_OUTCOME_UNCONFIRMED, lands_after_s=None)
        await app.context_remember(session_handle=h, operation_id="op-nt", content="gone", durability="accepted")

        mono.now = 40.0  # past attempts * timeout_ms (30s)
        # First reconcile establishes F.
        r0 = _loads(await app.context_reconcile(session_handle=h, operation_ids=["op-nt"]))
        # Advance 45s (< 46s margin) -> UNKNOWN.
        cluster.clock.advance(45)
        r45 = _loads(await app.context_reconcile(session_handle=h, operation_ids=["op-nt"]))
        # Advance 1 more second (reaches F + 46s), but stall keeper-2 -> MUST stay UNKNOWN!
        cluster.clock.advance(1)
        cluster.set_keeper("keeper-2", "no_answer")
        r_stalled = _loads(await app.context_reconcile(session_handle=h, operation_ids=["op-nt"]))
        # Restore keeper-2 -> clean holding_back (only claim) and frontier >= F + 46s -> ABSENT!
        cluster.set_keeper("keeper-2", "claim")
        r_absent = _loads(await app.context_reconcile(session_handle=h, operation_ids=["op-nt"]))
        return r0, r45, r_stalled, r_absent

    r0, r45, r_stalled, r_absent = _run(scenario())
    assert r0["operations"][0]["outcome"] == "UNKNOWN"
    assert r45["operations"][0]["outcome"] == "UNKNOWN"
    assert r_stalled["operations"][0]["outcome"] == "UNKNOWN"
    assert {"keeper": "keeper-2", "reason": "no_answer"} in r_stalled["holding_back"]
    assert r_absent["operations"][0]["outcome"] == "ABSENT"
    assert r_absent["holding_back"] == []
    assert r_absent["answer_complete"] is True


def test_d18_early_bound_event_just_below_f_plus_margin_is_found(tmp_path):
    cluster = FakeCluster(lag_s=16, early_bound_s=30)
    mono = MonoClock(0.0)
    _cluster, backend, app = _make(tmp_path, cluster=cluster, monotonic=mono, reconcile_margin_s=46.0)

    async def scenario():
        opened = _loads(await app.context_open(name="notes", create=True))
        h = opened["session_handle"]
        # Stamp event at early bound ahead of keeper clock, just below F + 46s (= K + 30s).
        backend.host_offset_ns = 30 * NS - 1
        cluster.script_write(CL_ERR_OUTCOME_UNCONFIRMED, lands_after_s=0)
        rem = _loads(await app.context_remember(
            session_handle=h, operation_id="op-early", content="future-ish", durability="accepted",
        ))
        assert rem["stored"] == "unknown"
        mono.now = 40.0
        # First reconcile establishes F = K - 16s; target = F + 46s = K + 30s.
        r1 = _loads(await app.context_reconcile(session_handle=h, operation_ids=["op-early"]))
        # Advance clock by 46s -> frontier becomes K + 30s, strictly above event time (K + 30s - 1ns)!
        cluster.clock.advance(46)
        r2 = _loads(await app.context_reconcile(session_handle=h, operation_ids=["op-early"]))
        return r1, r2

    r1, r2 = _run(scenario())
    assert r1["operations"][0]["outcome"] == "UNKNOWN"
    assert r2["operations"][0]["outcome"] == "LANDED"


def test_d18_search_cut_by_max_read_calls_continues_from_where_it_stopped(tmp_path):
    cluster = FakeCluster()
    mono = MonoClock(0.0)
    _cluster, _backend, app = _make(tmp_path, cluster=cluster, monotonic=mono, reconcile_page_size=2)

    async def scenario():
        opened = _loads(await app.context_open(name="notes", create=True))
        h = opened["session_handle"]
        # Write 5 filler events, then our no-time unknown event as the 6th!
        for i in range(5):
            r = _loads(await app.context_remember(session_handle=h, operation_id=f"fill-{i}", content=f"f{i}"))
            assert r["stored"] == "durable"
        # Capture floor BEFORE filler events to force a multi-page scan from floor=0, or put unknown with floor=0.
        cluster.script_write(CL_ERR_OUTCOME_UNCONFIRMED, lands_after_s=0)
        rem = _loads(await app.context_remember(
            session_handle=h, operation_id="op-needle", content="needle", durability="accepted",
        ))
        assert rem["stored"] == "unknown"
        # Force floor=0 in state? No: our fillers were stamped AFTER open's floor, so op-needle's floor
        # from open is already BELOW all 5 filler events! Let's verify:
        op_rec = app.state.operation("self", "chronolog/notes", "op-needle")
        assert op_rec["floor"] < cluster.stored("chronolog", "notes")[0].time

        cluster.clock.advance(25)
        mono.now = 40.0
        # Page size is 2; 6 events total -> needs 3 pages to reach op-needle!
        # Call 1 with max_read_calls=1 scans events 1..2 -> UNKNOWN, has_more=True.
        t0 = cluster.read_calls["tail"]
        r1 = _loads(await app.context_reconcile(session_handle=h, operation_ids=["op-needle"], max_read_calls=1))
        t1 = cluster.read_calls["tail"]
        # Call 2 with max_read_calls=1 continues from event 2 -> scans events 3..4 -> UNKNOWN, has_more=True.
        r2 = _loads(await app.context_reconcile(session_handle=h, operation_ids=["op-needle"], max_read_calls=1))
        t2 = cluster.read_calls["tail"]
        # Call 3 with max_read_calls=1 continues from event 4 -> scans events 5..6 -> LANDED!
        r3 = _loads(await app.context_reconcile(session_handle=h, operation_ids=["op-needle"], max_read_calls=1))
        t3 = cluster.read_calls["tail"]
        return r1, r2, r3, (t1 - t0, t2 - t1, t3 - t2)

    r1, r2, r3, counts = _run(scenario())
    assert counts == (1, 1, 1)
    assert r1["operations"][0]["outcome"] == "UNKNOWN" and r1["has_more"] is True
    assert r2["operations"][0]["outcome"] == "UNKNOWN" and r2["has_more"] is True
    assert r3["operations"][0]["outcome"] == "LANDED" and r3["has_more"] is False


def test_d18_truncated_first_page_does_not_lock_premature_target_frontier(tmp_path):
    """If page 1 is truncated on old events, F must NOT be taken from the truncated event's time."""
    cluster = FakeCluster()
    mono = MonoClock(0.0)
    _cluster, _backend, app = _make(tmp_path, cluster=cluster, monotonic=mono, reconcile_page_size=2)

    async def scenario():
        opened = _loads(await app.context_open(name="notes", create=True))
        h = opened["session_handle"]
        for i in range(4):
            await app.context_remember(session_handle=h, operation_id=f"old-{i}", content=f"old-{i}")
        # Advance 100s so live frontier is far ahead of old-0..old-3, then write op-late (no time).
        cluster.clock.advance(100)
        # Keep old floor by setting floor=0 directly on an unknown op that WILL land right now.
        mem = Memory(
            op="op-late", kind=None, actor='agent-context/v1:["team/planner","self"]',
            content_type="text/plain; charset=utf-8", content="late-body",
            attributes={}, links=[],
        )
        app.state.record_unknown("self", "chronolog/notes", "op-late", digest(mem), floor=0)
        # Land op-late at current clock (not yet sealed until +16s).
        story_obj = cluster._chronicles["chronolog"]["notes"]
        record, fields = encode(mem)
        ev = Event(cluster.clock.now_ns(), 9999, 0, record.encode("utf-8"), fields)
        cluster._store(story_obj, ev, cluster.keepers[0])

        mono.now = 40.0
        # Reconcile scans past old-0..old-3 (truncated pages!) and reaches live frontier; must NOT
        # declare ABSENT prematurely from old-1's timestamp + 46s!
        r1 = _loads(await app.context_reconcile(session_handle=h, operation_ids=["op-late"]))
        # Advance 20s so op-late seals -> LANDED!
        cluster.clock.advance(20)
        r2 = _loads(await app.context_reconcile(session_handle=h, operation_ids=["op-late"]))
        return r1, r2

    r1, r2 = _run(scenario())
    assert r1["operations"][0]["outcome"] == "UNKNOWN"
    assert r2["operations"][0]["outcome"] == "LANDED"


def test_d18_floor_zero_still_finds_landed_and_proves_absent(tmp_path):
    cluster = FakeCluster()
    mono = MonoClock(0.0)
    _cluster, _backend, app = _make(tmp_path, cluster=cluster, monotonic=mono)

    async def scenario():
        # Fail the frontier reads (non-retryable timeout) so floor stays 0!
        cluster.read_statuses["tail"].append(CL_ERR_QUERY_TIMED_OUT)
        opened = _loads(await app.context_open(name="notes", create=True))
        h = opened["session_handle"]
        assert app.state.frontier("chronolog/notes") is None

        # Write op-a (lands) and op-b (never lands), both with failed frontier refresh so floor=0!
        cluster.read_statuses["tail"].append(CL_ERR_QUERY_TIMED_OUT)
        cluster.script_write(CL_ERR_OUTCOME_UNCONFIRMED, lands_after_s=0)
        await app.context_remember(session_handle=h, operation_id="op-a", content="a", durability="accepted")

        cluster.read_statuses["tail"].append(CL_ERR_QUERY_TIMED_OUT)
        cluster.script_write(CL_ERR_OUTCOME_UNCONFIRMED, lands_after_s=None)
        await app.context_remember(session_handle=h, operation_id="op-b", content="b", durability="accepted")

        assert app.state.operation("self", "chronolog/notes", "op-a")["floor"] == 0
        assert app.state.operation("self", "chronolog/notes", "op-b")["floor"] == 0

        mono.now = 40.0
        r1 = _loads(await app.context_reconcile(session_handle=h))
        cluster.clock.advance(50)
        r2 = _loads(await app.context_reconcile(session_handle=h))
        return r1, r2

    r1, r2 = _run(scenario())
    assert {o["operation_id"]: o["outcome"] for o in r1["operations"]} == {"op-a": "UNKNOWN", "op-b": "UNKNOWN"}
    assert {o["operation_id"]: o["outcome"] for o in r2["operations"]} == {"op-a": "LANDED", "op-b": "ABSENT"}


def test_d18_no_absent_within_attempts_times_timeout_ms_of_server_start(tmp_path):
    cluster = FakeCluster()
    mono = MonoClock(10.0)
    _cluster, _backend, app = _make(
        tmp_path, cluster=cluster, monotonic=mono, write_attempts=3, write_timeout_ms=10000,
    )

    async def scenario():
        opened = _loads(await app.context_open(name="notes", create=True))
        h = opened["session_handle"]
        cluster.script_write(CL_ERR_OUTCOME_UNCONFIRMED, lands_after_s=None)
        await app.context_remember(session_handle=h, operation_id="op-grace", content="x", durability="accepted")

        # Establish F at t=10.0.
        r0 = _loads(await app.context_reconcile(session_handle=h, operation_ids=["op-grace"]))
        # Advance keeper clock past F + 46s, but server uptime is only 29.9s (< 30.0s = 3 * 10000ms).
        cluster.clock.advance(60)
        mono.now = 39.9
        r_within = _loads(await app.context_reconcile(session_handle=h, operation_ids=["op-grace"]))
        # Once uptime reaches 30.0s -> ABSENT!
        mono.now = 40.0
        r_after = _loads(await app.context_reconcile(session_handle=h, operation_ids=["op-grace"]))
        return r0, r_within, r_after

    r0, r_within, r_after = _run(scenario())
    assert r0["operations"][0]["outcome"] == "UNKNOWN"
    assert r_within["operations"][0]["outcome"] == "UNKNOWN"
    assert r_after["operations"][0]["outcome"] == "ABSENT"


def test_frontier_cache_refreshed_by_open_reads_and_remember_after_60s(tmp_path):
    cluster = FakeCluster()
    wall = WallClock(1_700_000_000 * NS)
    _cluster, _backend, app = _make(tmp_path, cluster=cluster, wall_ns=wall)

    async def scenario():
        # 1. read_write open refreshes frontier with one TailStory.
        opened = _loads(await app.context_open(name="notes", create=True))
        h = opened["session_handle"]
        f_after_open = app.state.frontier("chronolog/notes")
        tails_after_open = cluster.read_calls["tail"]

        # 2. Remember within 60s does NOT refresh frontier.
        cluster.clock.advance(30)
        wall.now_ns += 30 * NS
        await app.context_remember(session_handle=h, operation_id="op-1", content="a")
        tails_after_op1 = cluster.read_calls["tail"]
        floor_op1 = app.state.operation("self", "chronolog/notes", "op-1")["floor"]

        # 3. Remember after 60s DOES refresh frontier!
        cluster.clock.advance(31)
        wall.now_ns += 31 * NS
        await app.context_remember(session_handle=h, operation_id="op-2", content="b")
        tails_after_op2 = cluster.read_calls["tail"]
        floor_op2 = app.state.operation("self", "chronolog/notes", "op-2")["floor"]

        # 4. A read (observe_frontier / reconcile) refreshes frontier cache too.
        cluster.clock.advance(25)
        wall.now_ns += 25 * NS
        await app.observe_frontier("chronolog", "notes", cluster.frontier("chronolog", "notes"))
        f_after_read = app.state.frontier("chronolog/notes")
        # Next remember within 60s of that read reuses the refreshed frontier without extra TailStory.
        tails_before_op3 = cluster.read_calls["tail"]
        await app.context_remember(session_handle=h, operation_id="op-3", content="c")
        tails_after_op3 = cluster.read_calls["tail"]
        floor_op3 = app.state.operation("self", "chronolog/notes", "op-3")["floor"]

        return (f_after_open, tails_after_open, tails_after_op1, floor_op1,
                tails_after_op2, floor_op2, f_after_read, tails_before_op3, tails_after_op3, floor_op3)

    (f_after_open, tails_after_open, tails_after_op1, floor_op1,
     tails_after_op2, floor_op2, f_after_read, tails_before_op3, tails_after_op3, floor_op3) = _run(scenario())
    assert tails_after_open == 1
    assert f_after_open is not None and f_after_open["value"] > 0
    assert tails_after_op1 == 1
    assert floor_op1 == f_after_open["value"]
    assert tails_after_op2 == 2
    assert floor_op2 == f_after_open["value"] + 61 * NS
    assert f_after_read["value"] == floor_op2 + 25 * NS
    assert tails_after_op3 == tails_before_op3
    assert floor_op3 == f_after_read["value"]


# 5. permanently_unknown and mode_off reporting in context_status


def test_mode_off_status_and_permanently_unknown_persistence(tmp_path):
    cluster = FakeCluster()
    cluster.mode_off = True
    mono = MonoClock(100.0)
    _cluster, _backend, app = _make(tmp_path, cluster=cluster, monotonic=mono)

    async def scenario():
        # Before any read: context_status says not yet known and sends ZERO read/probe RPCs!
        ro = _loads(await app.context_open(name="notes", agent="observer", create=True, access="read_only"))
        s_before = _loads(await app.context_status(session_handle=ro["session_handle"]))
        reads_before = dict(cluster.read_calls)

        # Writable open refreshes frontier -> observes CL_ERR_FRONTIER_UNAVAILABLE.
        rw = _loads(await app.context_open(name="notes", agent="self", create=True, access="read_write"))
        h = rw["session_handle"]
        s_after_open = _loads(await app.context_status(session_handle=h))

        # Write two uncertain ops under mode off: one never lands, one lands via accepted unconfirmed!
        cluster.script_write(CL_ERR_DURABILITY_UNKNOWN, lands_after_s=None)
        await app.context_remember(session_handle=h, operation_id="op-off-lost", content="lost")
        cluster.script_write(CL_ERR_OUTCOME_UNCONFIRMED, lands_after_s=0)
        await app.context_remember(
            session_handle=h, operation_id="op-off-landed", content="found", durability="accepted",
        )

        # Reconcile under mode off: op-off-landed is LANDED, op-off-lost becomes permanently_unknown.
        cluster.clock.advance(100)
        rec = _loads(await app.context_reconcile(session_handle=h))
        s_after_rec = _loads(await app.context_status(session_handle=h))
        await app.shutdown()
        return s_before, reads_before, s_after_open, rec, s_after_rec

    s_before, reads_before, s_after_open, rec, s_after_rec = _run(scenario())
    assert reads_before == {"replay": 0, "tail": 0, "playback": 0}
    assert s_before["ingest_window_mode"] == "not yet known"
    assert s_before["sessions"][0]["ingest_window_mode"] == "not yet known"

    assert s_after_open["ingest_window_mode"] == "off"
    assert s_after_open["sessions"][0]["ingest_window_mode"] == "off"

    by_id = {o["operation_id"]: o for o in rec["operations"]}
    assert by_id["op-off-landed"]["outcome"] == "LANDED"
    assert by_id["op-off-lost"]["outcome"] == "UNKNOWN"
    assert by_id["op-off-lost"]["permanently_unknown"] is True
    assert rec["permanently_unknown_operation_ids"] == ["op-off-lost"]
    assert s_after_rec["permanently_unknown_operation_ids"] == ["op-off-lost"]
    assert s_after_rec["sessions"][0]["permanently_unknown_operation_ids"] == ["op-off-lost"]
    assert s_after_rec["unresolved_operation_ids"] == []

    # Restart server: permanently_unknown survives in state.json and shows in open & status!
    _c2, _b2, app2 = _make(tmp_path, cluster=cluster, monotonic=MonoClock(100.0))

    async def after_restart():
        reopened = _loads(await app2.context_open(name="notes", agent="self", create=True))
        st = _loads(await app2.context_status(session_handle=reopened["session_handle"]))
        await app2.shutdown()
        return reopened, st

    reopened, st = _run(after_restart())
    assert reopened["permanently_unknown_operation_ids"] == ["op-off-lost"]
    assert st["permanently_unknown_operation_ids"] == ["op-off-lost"]


def test_no_roster_persists_permanently_unknown_and_recovers_once_roster_returns(tmp_path):
    cluster = FakeCluster()
    mono = MonoClock(0.0)
    _cluster, _backend, app = _make(tmp_path, cluster=cluster, monotonic=mono)

    async def scenario():
        opened = _loads(await app.context_open(name="notes", create=True))
        h = opened["session_handle"]
        cluster.script_write(CL_ERR_DURABILITY_UNKNOWN, lands_after_s=None)
        await app.context_remember(session_handle=h, operation_id="op-nr", content="body")
        # Simulate player restart dropping roster while session is open.
        cluster.drop_rosters()
        rec1 = _loads(await app.context_reconcile(session_handle=h, operation_ids=["op-nr"]))
        st1 = _loads(await app.context_status(session_handle=h))
        # Closing and reopening (or another client acquiring) sends a real AcquireStory, restoring roster.
        await app.context_close(h)
        reopened = _loads(await app.context_open(name="notes"))
        h2 = reopened["session_handle"]
        cluster.clock.advance(30)
        rec2 = _loads(await app.context_reconcile(session_handle=h2, operation_ids=["op-nr"]))
        st2 = _loads(await app.context_status(session_handle=h2))
        return rec1, st1, rec2, st2

    rec1, st1, rec2, st2 = _run(scenario())
    assert rec1["operations"][0]["outcome"] == "UNKNOWN"
    assert rec1["operations"][0]["permanently_unknown"] is True
    assert {"keeper": None, "reason": "no_roster"} in rec1["holding_back"]
    assert st1["permanently_unknown_operation_ids"] == ["op-nr"]
    assert rec2["operations"][0]["outcome"] == "ABSENT"
    assert st2["permanently_unknown_operation_ids"] == []


def test_actor_isolation_prevents_cross_agent_false_landed(tmp_path):
    cluster = FakeCluster()
    mono = MonoClock(100.0)
    _cluster, _backend, app = _make(tmp_path, cluster=cluster, monotonic=mono)

    async def scenario():
        open_a = _loads(await app.context_open(name="notes", agent="agent-a", create=True))
        open_b = _loads(await app.context_open(name="notes", agent="agent-b", create=True))
        # Agent A's write is lost (DURABILITY_UNKNOWN, never lands).
        cluster.script_write(CL_ERR_DURABILITY_UNKNOWN, lands_after_s=None)
        await app.context_remember(
            session_handle=open_a["session_handle"], operation_id="shared-op", content="same text",
        )
        # Agent B writes the exact same operation_id and content at a nearby time (or same story).
        res_b = _loads(await app.context_remember(
            session_handle=open_b["session_handle"], operation_id="shared-op", content="same text",
        ))
        assert res_b["stored"] == "durable"
        cluster.clock.advance(25)
        rec_a = _loads(await app.context_reconcile(session_handle=open_a["session_handle"]))
        return rec_a

    rec_a = _run(scenario())
    assert rec_a["operations"][0]["outcome"] == "ABSENT"


def test_reconcile_while_remember_in_flight_never_declares_absent(tmp_path):
    cluster = FakeCluster()
    mono = MonoClock(100.0)
    _cluster, _backend, app = _make(tmp_path, cluster=cluster, monotonic=mono, timeout_s=0.1)

    async def scenario():
        opened = _loads(await app.context_open(name="notes", create=True))
        h = opened["session_handle"]
        cluster.gate_writes()
        rem_task = asyncio.create_task(app.context_remember(
            session_handle=h, operation_id="op-fly", content="flying",
        ))
        deadline = time.monotonic() + 2.0
        while cluster.writes_waiting == 0:
            if time.monotonic() > deadline:
                cluster.open_writes()
                raise AssertionError("write did not reach gate")
            await asyncio.sleep(0.01)

        cluster.clock.advance(60)
        rec_blocked = _loads(await app.context_reconcile(session_handle=h, operation_ids=["op-fly"]))
        rem_res = _loads(await rem_task)
        cluster.open_writes()
        # Once write finishes, reconcile sees it resolved -> LANDED!
        deadline = time.monotonic() + 2.0
        while time.monotonic() < deadline:
            rec_done = _loads(await app.context_reconcile(session_handle=h, operation_ids=["op-fly"]))
            if rec_done["operations"][0]["outcome"] == "LANDED":
                break
            await asyncio.sleep(0.02)
        return rec_blocked, rem_res, rec_done

    rec_blocked, rem_res, rec_done = _run(scenario())
    assert rec_blocked["operations"][0]["outcome"] == "UNKNOWN"
    assert rec_blocked["blocking_operation_id"] == "op-fly"
    assert rem_res["stored"] == "unknown"
    assert rec_done["operations"][0]["outcome"] == "LANDED"


def test_cli_reconcile_margin_flag_and_validation():
    from chronomcp.server import parse_args

    defaults = parse_args([])
    assert defaults.reconcile_margin_s == 46.0
    custom = parse_args(["--reconcile-margin-s", "12.5"])
    assert custom.reconcile_margin_s == 12.5
    with pytest.raises(ValueError):
        parse_args(["--reconcile-margin-s", "-1"])
    with pytest.raises(ValueError):
        parse_args(["--reconcile-margin-s", "nan"])


@pytest.mark.skipif(_MCP_MISSING, reason="mcp is not installed")
def test_mcp_exposes_remember_and_reconcile_tools(tmp_path):
    from chronomcp.server import build_mcp

    _cluster, _backend, app = _make(tmp_path)
    mcp = build_mcp(app)

    async def scenario():
        tools = {t.name for t in await mcp.list_tools()}
        assert {"context_remember", "context_reconcile"} <= tools
        opened_reply = await mcp.call_tool("context_open", {"name": "notes", "create": True})
        opened = _loads(opened_reply.content[0].text)
        rem_reply = await mcp.call_tool("context_remember", {
            "session_handle": opened["session_handle"],
            "operation_id": "mcp-1",
            "content": "via-mcp",
        })
        rem = _loads(rem_reply.content[0].text)
        rec_reply = await mcp.call_tool("context_reconcile", {
            "session_handle": opened["session_handle"],
            "operation_ids": ["mcp-1"],
        })
        rec = _loads(rec_reply.content[0].text)
        return rem, rec

    rem, rec = _run(scenario())
    assert rem["stored"] == "durable"
    assert rec["operations"][0]["outcome"] == "LANDED"


# 6. Additional failure, teardown, cancellation, and archive interleaving modes


def test_remember_and_reconcile_on_unbound_readonly_and_closed_sessions(tmp_path):
    cluster = FakeCluster(portal_up=False)
    _cluster, _backend, app_down = _make(tmp_path / "down", cluster=cluster)

    async def unbound_scenario():
        r1 = _loads(await app_down.context_remember(session_handle="h-x", operation_id="op-1", content="a"))
        r2 = _loads(await app_down.context_reconcile(session_handle="h-x"))
        return r1, r2

    r1, r2 = _run(unbound_scenario())
    assert r1["verdict"] == "unbound" and r1["stored"] == "rejected"
    assert r2["verdict"] == "unbound"

    c2, _b2, app_up = _make(tmp_path / "up")

    async def session_errors():
        rw = _loads(await app_up.context_open(name="notes", create=True))
        ro = _loads(await app_up.context_open(name="notes", agent="reader", create=True, access="read_only"))
        ro_rec = _loads(await app_up.context_reconcile(session_handle=ro["session_handle"]))
        await app_up.context_close(rw["session_handle"])
        closed_rem = _loads(await app_up.context_remember(
            session_handle=rw["session_handle"], operation_id="op-c", content="no",
        ))
        closed_rec = _loads(await app_up.context_reconcile(session_handle=rw["session_handle"]))
        bad_max = _loads(await app_up.context_reconcile(session_handle=rw["session_handle"], max_read_calls=0))
        bad_ids = _loads(await app_up.context_reconcile(session_handle=rw["session_handle"], operation_ids=[""]))
        return ro_rec, closed_rem, closed_rec, bad_max, bad_ids

    ro_rec, closed_rem, closed_rec, bad_max, bad_ids = _run(session_errors())
    assert "read_only" in ro_rec["verdict"]
    assert closed_rem["verdict"] == "invalid_argument" and closed_rem["stored"] == "rejected"
    assert closed_rec["verdict"] == "invalid_argument"
    assert bad_max["verdict"] == "invalid_argument"
    assert bad_ids["verdict"] == "invalid_argument"
    assert c2.write_calls == 0


def test_pre_dispatch_capacity_and_deadline_refusals_record_rejected(tmp_path):
    cluster, backend, app = _make(tmp_path, timeout_s=0.10)
    # Use a deterministic retry pause (35ms) so attempt 1 (0ms) -> sleep 35ms -> attempt 2 (35ms)
    # -> sleep 35ms -> attempt 3 (70ms) -> 70+35=105 >= 100ms stops cleanly before tool_deadline.
    backend._rng = type("FixedRng", (), {"uniform": staticmethod(lambda a, b: 0.035)})()

    async def scenario():
        opened = _loads(await app.context_open(name="notes", create=True))
        h = opened["session_handle"]
        for _ in range(20):
            cluster.script_write(CL_ERR_RPC_CAPACITY)
        cap = _loads(await app.context_remember(session_handle=h, operation_id="op-cap", content="a"))
        cluster._writes.clear()
        cluster.script_write(CL_ERR_DEADLINE_EXCEEDED)
        ddl = _loads(await app.context_remember(session_handle=h, operation_id="op-ddl", content="b"))
        return cap, ddl

    cap, ddl = _run(scenario())
    assert cap["stored"] == "rejected" and cap["outcome"] == "REJECTED"
    assert cap["verdict"] == "unavailable"
    assert cluster.write_calls >= 2
    assert ddl["stored"] == "rejected" and ddl["outcome"] == "REJECTED"
    assert ddl["verdict"] == "timeout"
    assert app.state.operation("self", "chronolog/notes", "op-cap")["outcome"] == "rejected"
    assert app.state.operation("self", "chronolog/notes", "op-ddl")["outcome"] == "rejected"
    assert cluster.stored("chronolog", "notes") == []


def test_step2_directory_fsync_failure_sends_nothing_and_reports_unknown(tmp_path, monkeypatch):
    cluster, _backend, app = _make(tmp_path)

    async def scenario():
        opened = _loads(await app.context_open(name="notes", create=True))
        h = opened["session_handle"]
        real_fsync = os.fsync

        def fail_dir_fsync(fd):
            if stat.S_ISDIR(os.fstat(fd).st_mode):
                raise OSError(errno.EIO, "dir fsync failed")
            return real_fsync(fd)

        monkeypatch.setattr(os, "fsync", fail_dir_fsync)
        res = _loads(await app.context_remember(session_handle=h, operation_id="op-dir", content="x"))
        return res

    res = _run(scenario())
    assert cluster.write_calls == 0
    assert res["stored"] == "unknown"
    assert res["outcome"] == "UNKNOWN"
    assert res["answer_complete"] is False
    assert app.state.operation("self", "chronolog/notes", "op-dir")["outcome"] == "unknown"


def test_reconcile_persist_failure_does_not_report_final_outcome(tmp_path, monkeypatch):
    cluster, _backend, app = _make(tmp_path)

    async def scenario():
        opened = _loads(await app.context_open(name="notes", create=True))
        h = opened["session_handle"]
        cluster.script_write(CL_ERR_DURABILITY_UNKNOWN, lands_after_s=0)
        await app.context_remember(session_handle=h, operation_id="op-p1", content="landed-item")
        cluster.script_write(CL_ERR_DURABILITY_UNKNOWN, lands_after_s=None)
        await app.context_remember(session_handle=h, operation_id="op-p2", content="absent-item")
        cluster.clock.advance(25)

        def fail_replace(src, dst):
            raise OSError(errno.ENOSPC, "no space")

        monkeypatch.setattr(os, "replace", fail_replace)
        return _loads(await app.context_reconcile(session_handle=h, operation_ids=["op-p1", "op-p2"]))

    res = _run(scenario())
    assert res["answer_complete"] is False
    assert [o["outcome"] for o in res["operations"]] == ["UNKNOWN", "UNKNOWN"]
    assert all("no space" in (o["reason"] or "") for o in res["operations"])


def test_shutdown_drains_inflight_write_step3_before_closing_state(tmp_path):
    cluster, _backend, app = _make(tmp_path, timeout_s=0.08)

    async def scenario():
        opened = _loads(await app.context_open(name="notes", create=True))
        h = opened["session_handle"]
        cluster.gate_writes()
        rem = _loads(await app.context_remember(session_handle=h, operation_id="op-shut", content="persisted"))
        assert rem["stored"] == "unknown"

        async def release_soon():
            await asyncio.sleep(0.05)
            cluster.open_writes()

        unblock = asyncio.create_task(release_soon())
        try:
            await app.shutdown(budget_s=2.0)
        finally:
            cluster.open_writes()
            await unblock

    _run(scenario())
    reopened = open_state("team/planner", tmp_path)
    try:
        assert reopened.writable is True
        rec = reopened.operation("self", "chronolog/notes", "op-shut")
        assert rec is not None and rec["outcome"] == "durable"
    finally:
        reopened.close()


def test_cancelled_slot_waiter_leaves_active_write_slot_intact(tmp_path):
    cluster, _backend, app = _make(tmp_path, timeout_s=5.0)

    async def scenario():
        opened = _loads(await app.context_open(name="notes", create=True))
        h = opened["session_handle"]
        cluster.gate_writes()
        t1 = asyncio.create_task(app.context_remember(session_handle=h, operation_id="op-1", content="one"))
        deadline = time.monotonic() + 2.0
        while cluster.writes_waiting == 0:
            if time.monotonic() > deadline:
                cluster.open_writes()
                raise AssertionError("t1 did not reach write gate")
            await asyncio.sleep(0.01)

        t2 = asyncio.create_task(app.context_remember(session_handle=h, operation_id="op-2", content="two"))
        await asyncio.sleep(0.03)
        t2.cancel()
        with pytest.raises(asyncio.CancelledError):
            await t2

        # Slot is STILL held by op-1, so op-3 does NOT enter the write gate!
        t3 = asyncio.create_task(app.context_remember(session_handle=h, operation_id="op-3", content="three"))
        await asyncio.sleep(0.03)
        waiting_before_open = cluster.writes_waiting
        cluster.open_writes()
        r1 = _loads(await t1)
        r3 = _loads(await t3)
        return waiting_before_open, r1, r3

    waiting_before_open, r1, r3 = _run(scenario())
    assert waiting_before_open == 1
    assert r1["stored"] == "durable"
    assert r3["stored"] == "durable"
    assert app.state.operation("self", "chronolog/notes", "op-2") is None


def test_resend_after_absent_resets_stale_notime_scan_state(tmp_path):
    cluster = FakeCluster()
    mono = MonoClock(100.0)
    _cluster, _backend, app = _make(tmp_path, cluster=cluster, monotonic=mono)

    async def scenario():
        opened = _loads(await app.context_open(name="notes", create=True))
        h = opened["session_handle"]
        # First attempt: no time, never lands -> ABSENT after F + 46s.
        cluster.script_write(CL_ERR_OUTCOME_UNCONFIRMED, lands_after_s=None)
        await app.context_remember(session_handle=h, operation_id="op-re", content="payload", durability="accepted")
        await app.context_reconcile(session_handle=h, operation_ids=["op-re"])
        cluster.clock.advance(50)
        mono.now = 140.0
        first_rec = _loads(await app.context_reconcile(session_handle=h, operation_ids=["op-re"]))
        assert first_rec["operations"][0]["outcome"] == "ABSENT"

        # Resend after absent: also returns OUTCOME_UNCONFIRMED, but THIS time it lands!
        cluster.script_write(CL_ERR_OUTCOME_UNCONFIRMED, lands_after_s=0)
        resent = _loads(await app.context_remember(
            session_handle=h, operation_id="op-re", content="payload",
            durability="accepted", resend_after_absent=True,
        ))
        assert resent["stored"] == "unknown"
        cluster.clock.advance(25)
        second_rec = _loads(await app.context_reconcile(session_handle=h, operation_ids=["op-re"]))
        return second_rec

    second_rec = _run(scenario())
    assert second_rec["operations"][0]["outcome"] == "LANDED"


def test_mode_off_timed_op_that_landed_still_reconciles_to_landed(tmp_path):
    cluster = FakeCluster()
    cluster.mode_off = True
    _cluster, _backend, app = _make(tmp_path, cluster=cluster)

    async def scenario():
        opened = _loads(await app.context_open(name="notes", create=True))
        h = opened["session_handle"]
        cluster.script_write(CL_ERR_DURABILITY_UNKNOWN, lands_after_s=0)
        await app.context_remember(session_handle=h, operation_id="op-timed-off", content="ok")
        return _loads(await app.context_reconcile(session_handle=h, operation_ids=["op-timed-off"]))

    rec = _run(scenario())
    assert rec["answer_complete"] is True
    assert rec["operations"][0]["outcome"] == "LANDED"


def test_d18_bounded_archive_files_and_multi_op_max_read_calls(tmp_path):
    cluster = FakeCluster(archive_file_s=10)
    mono = MonoClock(100.0)
    _cluster, _backend, app = _make(tmp_path, cluster=cluster, monotonic=mono, reconcile_page_size=2)

    async def scenario():
        opened = _loads(await app.context_open(name="notes", create=True))
        h = opened["session_handle"]
        # Write events across 3 distinct 10s archive files, then an untimed op in file 3.
        for file_idx in range(2):
            for j in range(2):
                await app.context_remember(session_handle=h, operation_id=f"arc-{file_idx}-{j}", content="old")
            cluster.clock.advance(11)
        cluster.script_write(CL_ERR_OUTCOME_UNCONFIRMED, lands_after_s=0)
        await app.context_remember(
            session_handle=h, operation_id="op-in-arc", content="archived", durability="accepted",
        )
        cluster.clock.advance(25)
        cluster.archive("chronolog", "notes", cluster.frontier("chronolog", "notes"))

        # Also add an already-durable op and a never-seen op in one mixed reconcile call.
        await app.context_remember(session_handle=h, operation_id="op-done", content="done")
        # Force op-in-arc's floor to 0 so scan traverses all 3 archive files.
        rec_raw = app.state._doc["contexts"]["self"]["chronolog/notes"]["operations"]
        for item in rec_raw:
            if item["op"] == "op-in-arc":
                item["floor"] = 0
        app.state._persist(app.state._doc)

        mono.now = 140.0
        r1 = _loads(await app.context_reconcile(
            session_handle=h, operation_ids=["op-done", "op-in-arc", "ghost"], max_read_calls=1,
        ))
        # Continue until op-in-arc is found across the remaining archive files.
        r2 = _loads(await app.context_reconcile(
            session_handle=h, operation_ids=["op-in-arc"], max_read_calls=10,
        ))
        return r1, r2

    r1, r2 = _run(scenario())
    m1 = {o["operation_id"]: o["outcome"] for o in r1["operations"]}
    assert m1 == {"op-done": "LANDED", "op-in-arc": "UNKNOWN", "ghost": "UNKNOWN"}
    assert r1["has_more"] is True
    assert r1["reads_used"] == 1
    assert r2["operations"][0]["outcome"] == "LANDED"
    assert r2["has_more"] is False


def test_write_retry_cannot_use_another_sessions_hold_after_own_session_closes(tmp_path):
    """A write stays tied to its session's hold token across capacity retries."""
    cluster, backend, app = _make(tmp_path, timeout_s=5.0)

    async def scenario():
        s1 = _loads(await app.context_open(name="notes", agent="a", create=True))
        # Second session holds the same story so backend story stays HELD even after s1 closes!
        s2 = _loads(await app.context_open(name="notes", agent="b", create=True, access="read_only"))
        h1 = s1["session_handle"]
        cluster.script_write(CL_ERR_RPC_CAPACITY)

        real_sleep = backend._sleep
        retry_entered = asyncio.Event()
        resume_retry = asyncio.Event()

        async def paused_sleep(delay):
            retry_entered.set()
            await resume_retry.wait()
            await real_sleep(0)

        backend._sleep = paused_sleep
        write_task = asyncio.create_task(app.context_remember(
            session_handle=h1, operation_id="op-stale-hold", content="must-not-land",
        ))
        await asyncio.wait_for(retry_entered.wait(), timeout=2.0)
        # Close s1 while its write is paused between retries; s2 still keeps the story HELD!
        closed = _loads(await app.context_close(h1))
        assert closed["verdict"] == "closed"
        assert backend.held() == {("chronolog", "notes"): 1}
        resume_retry.set()
        res = _loads(await write_task)
        await app.context_close(s2["session_handle"])
        return res

    res = _run(scenario())
    assert res["stored"] == "rejected"
    assert res["verdict"] == "not_acquired"
    assert cluster.stored("chronolog", "notes") == []
    assert app.state.operation("a", "chronolog/notes", "op-stale-hold")["outcome"] == "rejected"


def test_mode_off_untimed_reconcile_reports_has_more_when_max_read_calls_blocks_replay_fallback(tmp_path):
    cluster = FakeCluster()
    cluster.mode_off = True
    _cluster, _backend, app = _make(tmp_path, cluster=cluster)

    async def scenario():
        opened = _loads(await app.context_open(name="notes", create=True))
        h = opened["session_handle"]
        cluster.script_write(CL_ERR_OUTCOME_UNCONFIRMED, lands_after_s=0)
        await app.context_remember(
            session_handle=h, operation_id="op-off-1", content="present", durability="accepted",
        )
        r1 = _loads(await app.context_reconcile(session_handle=h, operation_ids=["op-off-1"], max_read_calls=1))
        r2 = _loads(await app.context_reconcile(session_handle=h, operation_ids=["op-off-1"], max_read_calls=2))
        return r1, r2

    r1, r2 = _run(scenario())
    assert r1["operations"][0]["outcome"] == "UNKNOWN"
    assert r1["has_more"] is True
    assert r1["reads_used"] == 1
    assert r2["operations"][0]["outcome"] == "LANDED"
    assert r2["has_more"] is False


# 7. Round 2 review regression tests (blockers 1-3 and should-fix 4-7)


def test_retry_after_reconcile_landed_never_promotes_accepted_to_durable(tmp_path):
    cluster, _backend, app = _make(tmp_path)

    async def scenario():
        opened = _loads(await app.context_open(name="notes", create=True))
        h = opened["session_handle"]
        cluster.script_write(CL_ERR_OUTCOME_UNCONFIRMED, lands_after_s=0)
        first = _loads(await app.context_remember(
            session_handle=h, operation_id="op-acc", content="ram-only", durability="accepted",
        ))
        cluster.clock.advance(25)
        rec = _loads(await app.context_reconcile(session_handle=h, operation_ids=["op-acc"]))
        # Retrying with default durability="durable" must NOT promote LANDED to stored="durable".
        retried = _loads(await app.context_remember(
            session_handle=h, operation_id="op-acc", content="ram-only", durability="durable",
        ))
        return first, rec, retried

    first, rec, retried = _run(scenario())
    assert first["stored"] == "unknown"
    assert rec["operations"][0]["outcome"] == "LANDED"
    assert retried["outcome"] == "LANDED"
    assert retried["stored"] == "ram_only_may_vanish"
    # The first answer could not name the event. The reconcile read it.
    assert first["receipt"] is None
    assert retried["receipt"] == rec["operations"][0]["event_id"]
    assert retried["original_ack_received"] is False
    assert cluster.write_calls == 1


def test_step3_directory_fsync_failure_leaves_retry_unknown_until_synced(tmp_path, monkeypatch):
    cluster, _backend, app = _make(tmp_path)

    async def scenario():
        opened = _loads(await app.context_open(name="notes", create=True))
        h = opened["session_handle"]
        real_fsync = os.fsync
        dir_fsyncs = [0]

        def fail_step3_dir_fsync(fd):
            if stat.S_ISDIR(os.fstat(fd).st_mode):
                dir_fsyncs[0] += 1
                if dir_fsyncs[0] == 2:
                    raise OSError(errno.EIO, "dir fsync failed on step 3")
            return real_fsync(fd)

        monkeypatch.setattr(os, "fsync", fail_step3_dir_fsync)
        first = _loads(await app.context_remember(session_handle=h, operation_id="op-s3dir", content="body"))
        # Retry immediately with no intervening sync: must stay unknown, never report durable.
        retried = _loads(await app.context_remember(session_handle=h, operation_id="op-s3dir", content="body"))
        monkeypatch.setattr(os, "fsync", real_fsync)
        # Reconcile finds it landed and completes a full sync.
        cluster.clock.advance(25)
        rec = _loads(await app.context_reconcile(session_handle=h, operation_ids=["op-s3dir"]))
        return first, retried, rec

    first, retried, rec = _run(scenario())
    assert first["stored"] == "unknown" and first["outcome"] == "UNKNOWN"
    assert retried["stored"] == "unknown" and retried["outcome"] == "UNKNOWN"
    assert retried["verdict"] == "unknown; call context_reconcile"
    assert cluster.write_calls == 1
    assert rec["operations"][0]["outcome"] == "LANDED"


def test_cancelled_writable_open_during_frontier_seed_cleans_up_session_and_hold(tmp_path):
    cluster, backend, app = _make(tmp_path, timeout_s=5.0)

    async def scenario():
        tail_entered = threading.Event()
        release_tail = threading.Event()
        real_tail = backend._native_tail

        def blocked_tail(chronicle, story, position, max_events, predicate):
            tail_entered.set()
            release_tail.wait(timeout=5.0)
            return real_tail(chronicle, story, position, max_events, predicate)

        backend._native_tail = blocked_tail
        task = asyncio.create_task(app.context_open(name="notes", create=True, access="read_write"))
        deadline = time.monotonic() + 2.0
        while not tail_entered.is_set():
            if time.monotonic() > deadline:
                release_tail.set()
                raise AssertionError("open frontier seed did not enter _native_tail")
            await asyncio.sleep(0.01)

        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

        release_tail.set()
        deadline = time.monotonic() + 2.0
        while (backend.held() or cluster.holders("chronolog", "notes")) and time.monotonic() < deadline:
            await asyncio.sleep(0.01)

        status = _loads(await app.context_status())
        return dict(app._sessions), dict(backend.held()), set(cluster.holders("chronolog", "notes")), status

    sessions, held, visor, status = _run(scenario())
    assert sessions == {}
    assert held == {}
    assert visor == set()
    assert status["sessions"] == []


def test_reconcile_replay_timeout_bounds_wait_and_releases_slot(tmp_path):
    cluster, backend, app = _make(tmp_path, timeout_s=0.06)

    async def scenario():
        opened = _loads(await app.context_open(name="notes", create=True))
        h = opened["session_handle"]
        cluster.script_write(CL_ERR_DURABILITY_UNKNOWN, lands_after_s=None)
        await app.context_remember(session_handle=h, operation_id="op-t", content="hello")

        replay_entered = threading.Event()
        release_replay = threading.Event()
        real_replay = backend._native_replay

        def blocked_replay(chronicle, story, start, end, predicate):
            replay_entered.set()
            release_replay.wait(timeout=5.0)
            return real_replay(chronicle, story, start, end, predicate)

        backend._native_replay = blocked_replay
        try:
            t0 = time.monotonic()
            rec = _loads(await app.context_reconcile(session_handle=h, operation_ids=["op-t"]))
            elapsed = time.monotonic() - t0
            assert replay_entered.is_set()
            # Slot must be free even while the abandoned native replay is still blocked!
            after = _loads(await app.context_remember(session_handle=h, operation_id="op-next", content="next"))
        finally:
            release_replay.set()
        deadline = time.monotonic() + 2.0
        while backend._inflight > 0 and time.monotonic() < deadline:
            await asyncio.sleep(0.01)
        return rec, elapsed, after, backend._inflight

    rec, elapsed, after, inflight = _run(scenario())
    assert elapsed < 0.5
    assert rec["answer_complete"] is False
    assert rec["operations"][0]["outcome"] == "UNKNOWN"
    assert after["stored"] == "durable"
    assert inflight == 0


def test_reconcile_untimed_tail_timeout_bounds_wait_and_releases_slot(tmp_path):
    cluster, backend, app = _make(tmp_path, timeout_s=0.06)

    async def scenario():
        opened = _loads(await app.context_open(name="notes", create=True))
        h = opened["session_handle"]
        cluster.script_write(CL_ERR_OUTCOME_UNCONFIRMED, lands_after_s=None)
        await app.context_remember(session_handle=h, operation_id="op-ut", content="hello", durability="accepted")

        tail_entered = threading.Event()
        release_tail = threading.Event()
        real_tail = backend._native_tail

        def blocked_tail(chronicle, story, position, max_events, predicate):
            tail_entered.set()
            release_tail.wait(timeout=5.0)
            return real_tail(chronicle, story, position, max_events, predicate)

        backend._native_tail = blocked_tail
        try:
            t0 = time.monotonic()
            rec = _loads(await app.context_reconcile(session_handle=h, operation_ids=["op-ut"]))
            elapsed = time.monotonic() - t0
            assert tail_entered.is_set()
            after = _loads(await app.context_remember(session_handle=h, operation_id="op-next2", content="next2"))
        finally:
            release_tail.set()
        deadline = time.monotonic() + 2.0
        while backend._inflight > 0 and time.monotonic() < deadline:
            await asyncio.sleep(0.01)
        return rec, elapsed, after, backend._inflight

    rec, elapsed, after, inflight = _run(scenario())
    assert elapsed < 0.5
    assert rec["answer_complete"] is False
    assert rec["operations"][0]["outcome"] == "UNKNOWN"
    assert after["stored"] == "durable"
    assert inflight == 0


def test_open_seed_and_remember_frontier_refresh_respect_timeout(tmp_path):
    cluster = FakeCluster()
    wall = WallClock(1_700_000_000 * NS)
    _cluster, backend, app = _make(tmp_path, cluster=cluster, timeout_s=0.06, wall_ns=wall)

    async def scenario():
        release_tail = threading.Event()
        real_tail = backend._native_tail

        def blocked_tail(chronicle, story, position, max_events, predicate):
            release_tail.wait(timeout=5.0)
            return real_tail(chronicle, story, position, max_events, predicate)

        backend._native_tail = blocked_tail
        try:
            t0 = time.monotonic()
            opened = _loads(await app.context_open(name="notes", create=True, access="read_write"))
            open_elapsed = time.monotonic() - t0
            h = opened["session_handle"]

            # Frontier cache is still empty (seed timed out), so remember tries to refresh and must
            # bound its refresh wait cleanly and still store the write!
            wall.now_ns += 120 * NS
            t1 = time.monotonic()
            rem = _loads(await app.context_remember(session_handle=h, operation_id="op-fast", content="still-writes"))
            rem_elapsed = time.monotonic() - t1
        finally:
            release_tail.set()
        deadline = time.monotonic() + 2.0
        while backend._inflight > 0 and time.monotonic() < deadline:
            await asyncio.sleep(0.01)
        return opened, open_elapsed, rem, rem_elapsed, backend._inflight

    opened, open_elapsed, rem, rem_elapsed, inflight = _run(scenario())
    assert opened["verdict"] == "open"
    assert open_elapsed < 0.5
    assert rem["stored"] == "durable"
    assert rem_elapsed < 0.5
    assert inflight == 0


def test_replay_holding_back_mode_off_does_not_flip_status_without_frontier_unavailable(tmp_path):
    cluster, _backend, app = _make(tmp_path)

    async def scenario():
        opened = _loads(await app.context_open(name="notes", create=True))
        h = opened["session_handle"]
        cluster.script_write(CL_ERR_DURABILITY_UNKNOWN, lands_after_s=None)
        await app.context_remember(session_handle=h, operation_id="op-mo", content="x")
        # Switch cluster to mode_off; timed reconcile runs ONLY ReplayStoryInfo (CL_SUCCESS with
        # holding_back mode_off, NOT CL_ERR_FRONTIER_UNAVAILABLE).
        cluster.mode_off = True
        rec = _loads(await app.context_reconcile(session_handle=h, operation_ids=["op-mo"]))
        status_after_replay = _loads(await app.context_status(session_handle=h))
        mode_after_replay = app.frontier_mode("chronolog", "notes")
        # Now an untimed op runs TailStory which returns CL_ERR_FRONTIER_UNAVAILABLE -> flips to off!
        cluster.script_write(CL_ERR_OUTCOME_UNCONFIRMED, lands_after_s=None)
        await app.context_remember(session_handle=h, operation_id="op-mo-ut", content="y", durability="accepted")
        await app.context_reconcile(session_handle=h, operation_ids=["op-mo-ut"])
        status_after_tail = _loads(await app.context_status(session_handle=h))
        mode_after_tail = app.frontier_mode("chronolog", "notes")
        return rec, status_after_replay, mode_after_replay, status_after_tail, mode_after_tail

    rec, status_after_replay, mode_after_replay, status_after_tail, mode_after_tail = _run(scenario())
    assert rec["operations"][0]["outcome"] == "UNKNOWN"
    assert rec["operations"][0]["permanently_unknown"] is True
    assert status_after_replay["ingest_window_mode"] == "available"
    assert status_after_replay["sessions"][0]["ingest_window_mode"] == "available"
    assert mode_after_replay == "available"
    assert status_after_tail["ingest_window_mode"] == "off"
    assert mode_after_tail == "off"


def test_mode_off_untimed_reconcile_makes_progress_at_max_read_calls_1(tmp_path):
    cluster = FakeCluster()
    cluster.mode_off = True
    _cluster, _backend, app = _make(tmp_path, cluster=cluster)

    async def scenario():
        opened = _loads(await app.context_open(name="notes", create=True))
        h = opened["session_handle"]
        cluster.script_write(CL_ERR_OUTCOME_UNCONFIRMED, lands_after_s=0)
        await app.context_remember(
            session_handle=h, operation_id="op-m1-landed", content="present", durability="accepted",
        )
        cluster.script_write(CL_ERR_OUTCOME_UNCONFIRMED, lands_after_s=None)
        await app.context_remember(
            session_handle=h, operation_id="op-m1-lost", content="absent", durability="accepted",
        )

        # Call 1 at max_read_calls=1 runs TailStory (-31), sets has_more=True.
        r1 = _loads(await app.context_reconcile(session_handle=h, operation_ids=["op-m1-landed"], max_read_calls=1))
        # Call 2 at the SAME max_read_calls=1 MUST run replay fallback and find LANDED!
        r2 = _loads(await app.context_reconcile(session_handle=h, operation_ids=["op-m1-landed"], max_read_calls=1))

        # Absent op in mode_off at max_read_calls=1: Call 1 tail -> has_more=True; Call 2 replay -> has_more=False.
        replays_before = cluster.read_calls["replay"]
        l1 = _loads(await app.context_reconcile(session_handle=h, operation_ids=["op-m1-lost"], max_read_calls=1))
        l2 = _loads(await app.context_reconcile(session_handle=h, operation_ids=["op-m1-lost"], max_read_calls=1))
        replays_after = cluster.read_calls["replay"]
        return r1, r2, l1, l2, replays_after - replays_before

    r1, r2, l1, l2, lost_replays = _run(scenario())
    assert r1["operations"][0]["outcome"] == "UNKNOWN" and r1["has_more"] is True and r1["reads_used"] == 1
    assert r2["operations"][0]["outcome"] == "LANDED" and r2["has_more"] is False and r2["reads_used"] == 1
    assert l1["operations"][0]["outcome"] == "UNKNOWN" and l1["has_more"] is True
    assert l2["operations"][0]["outcome"] == "UNKNOWN" and l2["has_more"] is False
    assert l2["operations"][0]["permanently_unknown"] is True
    assert lost_replays == 1


def test_d18_untimed_reconcile_never_declares_absent_after_truncated_page(tmp_path):
    cluster = FakeCluster()
    mono = MonoClock(0.0)
    _cluster, _backend, app = _make(tmp_path, cluster=cluster, monotonic=mono, reconcile_page_size=2)

    async def scenario():
        opened = _loads(await app.context_open(name="notes", create=True))
        h = opened["session_handle"]
        # Seed 4 old events so scanning from floor=0 hits truncated keeper pages!
        for i in range(4):
            await app.context_remember(session_handle=h, operation_id=f"fill-{i}", content=f"v{i}")
        mem = Memory(
            op="op-never-sent", kind=None, actor='agent-context/v1:["team/planner","self"]',
            content_type="text/plain; charset=utf-8", content="missing",
            attributes={}, links=[],
        )
        app.state.record_unknown("self", "chronolog/notes", "op-never-sent", digest(mem), floor=0)

        cluster.clock.advance(25)
        mono.now = 40.0  # past attempts * timeout_ms (30s)
        # First call scans truncated pages (fill-0..fill-1, fill-2..fill-3) then a clean page setting F.
        r1 = _loads(await app.context_reconcile(session_handle=h, operation_ids=["op-never-sent"]))
        # Advance past F + 46s so the next page is clean and at >= F + margin.
        cluster.clock.advance(60)
        r2 = _loads(await app.context_reconcile(session_handle=h, operation_ids=["op-never-sent"]))
        return r1, r2

    r1, r2 = _run(scenario())
    assert r1["operations"][0]["outcome"] == "UNKNOWN"
    assert r2["operations"][0]["outcome"] == "UNKNOWN"
    assert app.state.operation("self", "chronolog/notes", "op-never-sent")["outcome"] == "unknown"


def test_reopen_after_step3_directory_fsync_failure_stays_unknown_until_synced(tmp_path, monkeypatch):
    """Dropping the identity lock and reopening must not publish an unsynced Step 3 outcome."""
    cluster, _backend, app = _make(tmp_path)

    async def scenario():
        opened = _loads(await app.context_open(name="notes", create=True))
        h = opened["session_handle"]
        real_fsync = os.fsync
        dir_fsyncs = [0]

        def fail_dir_fsync_after_step2(fd):
            if stat.S_ISDIR(os.fstat(fd).st_mode):
                dir_fsyncs[0] += 1
                if dir_fsyncs[0] >= 2:
                    raise OSError(errno.EIO, "dir fsync failed after rename")
            return real_fsync(fd)

        monkeypatch.setattr(os, "fsync", fail_dir_fsync_after_step2)
        first = _loads(await app.context_remember(session_handle=h, operation_id="op-reopen", content="body"))
        same_process = _loads(await app.context_remember(
            session_handle=h, operation_id="op-reopen", content="body",
        ))
        # Drop the identity lock without shutting the server down, then reopen the visible file.
        app.state.close()
        app.state = open_state(app.identity, app.home)
        reopened = _loads(await app.context_remember(
            session_handle=h, operation_id="op-reopen", content="body",
        ))
        monkeypatch.setattr(os, "fsync", real_fsync)
        confirmed = _loads(await app.context_remember(
            session_handle=h, operation_id="op-reopen", content="body",
        ))
        return first, same_process, reopened, confirmed

    first, same_process, reopened, confirmed = _run(scenario())
    assert first["stored"] == "unknown" and first["outcome"] == "UNKNOWN"
    assert same_process["stored"] == "unknown" and same_process["outcome"] == "UNKNOWN"
    assert reopened["stored"] == "unknown" and reopened["outcome"] == "UNKNOWN"
    assert reopened["verdict"] == "unknown; call context_reconcile"
    assert confirmed["stored"] == "durable" and confirmed["outcome"] == "DURABLE"
    assert cluster.write_calls == 1


def test_truncated_pass_can_prove_absent_on_a_later_clean_pass_from_floor(tmp_path):
    """A truncated page blocks that pass only. A later clean pass from floor may reach ABSENT."""
    cluster = FakeCluster()
    mono = MonoClock(0.0)
    _cluster, _backend, app = _make(tmp_path, cluster=cluster, monotonic=mono, reconcile_page_size=2)

    async def scenario():
        opened = _loads(await app.context_open(name="notes", create=True))
        h = opened["session_handle"]
        for i in range(4):
            await app.context_remember(session_handle=h, operation_id=f"fill-{i}", content=f"v{i}")
        mem = Memory(
            op="op-archived-gap", kind=None, actor='agent-context/v1:["team/planner","self"]',
            content_type="text/plain; charset=utf-8", content="missing",
            attributes={}, links=[],
        )
        app.state.record_unknown("self", "chronolog/notes", "op-archived-gap", digest(mem), floor=0)
        cluster.clock.advance(25)
        mono.now = 40.0
        blocked = _loads(await app.context_reconcile(session_handle=h, operation_ids=["op-archived-gap"]))
        # The truncated prefix moves into the archive, so a pass from floor is all-claim.
        cluster.archive("chronolog", "notes", cluster.frontier("chronolog", "notes"))
        fresh = _loads(await app.context_reconcile(session_handle=h, operation_ids=["op-archived-gap"]))
        cluster.clock.advance(50)
        proved = _loads(await app.context_reconcile(session_handle=h, operation_ids=["op-archived-gap"]))
        return blocked, fresh, proved

    blocked, fresh, proved = _run(scenario())
    assert blocked["operations"][0]["outcome"] == "UNKNOWN"
    assert fresh["operations"][0]["outcome"] == "UNKNOWN"
    assert proved["operations"][0]["outcome"] == "ABSENT"
    assert app.state.operation("self", "chronolog/notes", "op-archived-gap")["outcome"] == "absent"


def test_deferred_mode_off_replay_drops_permanently_unknown_on_partial_frontier(tmp_path):
    """A deferred replay that observes a positive frontier clears permanently_unknown."""
    cluster = FakeCluster()
    cluster.mode_off = True
    _cluster, _backend, app = _make(tmp_path, cluster=cluster)

    async def scenario():
        opened = _loads(await app.context_open(name="notes", create=True))
        h = opened["session_handle"]
        await app.context_remember(session_handle=h, operation_id="fill", content="present")
        cluster.script_write(CL_ERR_OUTCOME_UNCONFIRMED, lands_after_s=None)
        await app.context_remember(
            session_handle=h, operation_id="op-partial", content="maybe", durability="accepted",
        )
        deferred = _loads(await app.context_reconcile(
            session_handle=h, operation_ids=["op-partial"], max_read_calls=1,
        ))
        cluster.mode_off = False
        cluster.truncate_next_replay(1)
        partial = _loads(await app.context_reconcile(
            session_handle=h, operation_ids=["op-partial"], max_read_calls=1,
        ))
        mode = app.frontier_mode("chronolog", "notes")
        stored = app.state.operation("self", "chronolog/notes", "op-partial")
        return deferred, partial, mode, stored

    deferred, partial, mode, stored = _run(scenario())
    assert deferred["operations"][0]["outcome"] == "UNKNOWN"
    assert deferred["operations"][0]["permanently_unknown"] is True
    assert deferred["has_more"] is True
    assert partial["operations"][0]["outcome"] == "UNKNOWN"
    assert partial["operations"][0]["permanently_unknown"] is False
    reason = partial["operations"][0]["reason"] or ""
    assert "no frontier obtainable" not in reason
    assert mode == "available"
    assert stored["outcome"] == "unknown"


def test_writable_open_seed_budget_starts_after_acquisition(tmp_path):
    """Connect and acquire keep the backend budget. The seed gets a fresh --timeout after them."""
    cluster = FakeCluster()
    cluster.metadata_delay_s = 0.08
    _cluster, _backend, app = _make(tmp_path, cluster=cluster, timeout_s=0.03)

    async def scenario():
        before = cluster.read_calls["tail"]
        started = time.monotonic()
        opened = _loads(await app.context_open(name="notes", create=True, access="read_write"))
        elapsed = time.monotonic() - started
        return opened, cluster.read_calls["tail"] - before, elapsed

    opened, tails, elapsed = _run(scenario())
    assert opened["verdict"] == "open"
    assert tails >= 1
    assert elapsed < 2.0


def test_unconfirmed_outcome_is_not_evicted_at_the_operation_cap(tmp_path, monkeypatch):
    """A masked durable outcome counts as unresolved, so a new write cannot evict it."""
    monkeypatch.setattr("chronomcp.state.MAX_OPERATIONS", 2)
    cluster, _backend, app = _make(tmp_path)

    async def scenario():
        opened = _loads(await app.context_open(name="notes", create=True))
        h = opened["session_handle"]
        app.state.record_unknown("self", "chronolog/notes", "op-keep", "digest-keep", floor=0)
        real_fsync = os.fsync
        dir_fsyncs = [0]

        def fail_second_dir_fsync(fd):
            if stat.S_ISDIR(os.fstat(fd).st_mode):
                dir_fsyncs[0] += 1
                if dir_fsyncs[0] >= 2:
                    raise OSError(errno.EIO, "directory fsync failed")
            return real_fsync(fd)

        monkeypatch.setattr(os, "fsync", fail_second_dir_fsync)
        masked = _loads(await app.context_remember(
            session_handle=h, operation_id="op-masked", content="masked",
        ))
        app.state.close()
        app.state = open_state(app.identity, app.home)

        def fail_every_dir_fsync(fd):
            if stat.S_ISDIR(os.fstat(fd).st_mode):
                raise OSError(errno.EIO, "directory fsync failed")
            return real_fsync(fd)

        monkeypatch.setattr(os, "fsync", fail_every_dir_fsync)
        before = cluster.write_calls
        new = _loads(await app.context_remember(session_handle=h, operation_id="op-new", content="new"))
        retry = _loads(await app.context_remember(
            session_handle=h, operation_id="op-masked", content="masked",
        ))
        still = app.state.operation("self", "chronolog/notes", "op-masked")
        return masked, new, retry, cluster.write_calls - before, still

    masked, new, retry, sent, still = _run(scenario())
    assert masked["stored"] == "unknown" and masked["outcome"] == "UNKNOWN"
    assert new["verdict"] == "resource_exhausted"
    assert retry["verdict"] == "unknown; call context_reconcile"
    assert sent == 0
    assert still is not None and still["outcome"] == "unknown"
    assert cluster.write_calls == 1


def test_frontier_seen_at_does_not_block_outcome_confirmation(tmp_path, monkeypatch):
    """A seed that only refreshes seen_at must not skip confirmation of loaded outcomes."""
    cluster, _backend, app = _make(tmp_path)

    async def scenario():
        opened = _loads(await app.context_open(name="notes", create=True))
        h = opened["session_handle"]
        first = _loads(await app.context_remember(session_handle=h, operation_id="op-seed", content="body"))
        real_fsync = os.fsync

        def fail_dir_fsync(fd):
            if stat.S_ISDIR(os.fstat(fd).st_mode):
                raise OSError(errno.EIO, "directory fsync failed")
            return real_fsync(fd)

        monkeypatch.setattr(os, "fsync", fail_dir_fsync)
        app.state.close()
        app.state = open_state(app.identity, app.home)
        cached = app.state.frontier("chronolog/notes")
        assert cached is not None
        # Same value, newer seen_at: the writable-open seed's repeat observation.
        app.state.set_frontier("chronolog/notes", cached["value"], cached["seen_at"] + 1)
        syncs = [0]

        def count_dir_fsync(fd):
            if stat.S_ISDIR(os.fstat(fd).st_mode):
                syncs[0] += 1
            return real_fsync(fd)

        monkeypatch.setattr(os, "fsync", count_dir_fsync)
        reconciled = _loads(await app.context_reconcile(session_handle=h, operation_ids=["op-seed"]))
        retries = []
        for _ in range(3):
            retries.append(_loads(await app.context_remember(
                session_handle=h, operation_id="op-seed", content="body",
            )))
        return first, reconciled, retries, syncs[0]

    first, reconciled, retries, syncs = _run(scenario())
    assert first["stored"] == "durable"
    report = reconciled["operations"][0]
    assert report["outcome"] == "LANDED"
    assert "only an unknown operation can record an outcome" not in (report.get("reason") or "")
    assert "op-seed" not in reconciled["unresolved_operation_ids"]
    assert [item["outcome"] for item in retries] == ["DURABLE", "DURABLE", "DURABLE"]
    assert syncs >= 1
    assert cluster.write_calls == 1


def _unconfirmed_state(app, monkeypatch):
    """Reopen the app's state while the directory cannot be synced. Returns the real os.fsync."""
    real_fsync = os.fsync

    def fail_dir_fsync(fd):
        if stat.S_ISDIR(os.fstat(fd).st_mode):
            raise OSError(errno.EIO, "directory fsync failed")
        return real_fsync(fd)

    monkeypatch.setattr(os, "fsync", fail_dir_fsync)
    app.state.close()
    app.state = open_state(app.identity, app.home)
    return real_fsync


class _Contention:
    """Reports when a second caller blocks on the lock the first caller already holds."""

    def __init__(self, inner):
        self._inner = inner
        self.waiting = threading.Event()

    def acquire(self, blocking=True, timeout=-1):
        if self._inner.locked():
            self.waiting.set()
        return self._inner.acquire(blocking, timeout)

    def release(self):
        return self._inner.release()

    def __enter__(self):
        self.acquire()
        return self

    def __exit__(self, *exc):
        self.release()


@pytest.mark.parametrize("call", ["open", "status", "resume"])
def test_open_and_status_confirm_state_off_the_event_loop(tmp_path, monkeypatch, call):
    """Each call gets its own unconfirmed state, so each one runs the slow sync itself."""
    _cluster, _backend, app = _make(tmp_path)

    async def scenario():
        opened = _loads(await app.context_open(name="notes", create=True))
        h = opened["session_handle"]
        await app.context_remember(session_handle=h, operation_id="op-loop", content="body")
        real_fsync = _unconfirmed_state(app, monkeypatch)
        loop = asyncio.get_running_loop()
        syncing = threading.Event()
        slow_syncs = [0]

        checked = threading.Event()
        release_sleep = threading.Event()

        def slow_dir_fsync(fd):
            if stat.S_ISDIR(os.fstat(fd).st_mode):
                slow_syncs[0] += 1
                syncing.set()
                # The stall starts only after the loop has sampled a gap, and for resume only
                # after the open is already waiting on this lock.
                release_sleep.wait(2)
                time.sleep(0.12)
            return real_fsync(fd)

        monkeypatch.setattr(os, "fsync", slow_dir_fsync)
        gaps: list[float] = []

        async def ticker():
            last = loop.time()
            while True:
                await asyncio.sleep(0.01)
                gaps.append(loop.time() - last)
                checked.set()
                last = loop.time()

        ticking = asyncio.create_task(ticker())
        assert await asyncio.to_thread(checked.wait, 2)
        reader = None
        if call == "resume":
            # The sync holds the state lock and does not sleep until this open is waiting on it.
            waiting = _Contention(app.state._mutex)
            app.state._mutex = waiting
            reader = threading.Thread(target=app.state.unresolved, args=("self", "chronolog/notes"))
            reader.start()
            assert syncing.wait(timeout=2)

            async def invoke():
                return _loads(await app.context_open(name="notes", resume=True))

            task = asyncio.create_task(invoke())
            assert await asyncio.to_thread(waiting.waiting.wait, 2)
            release_sleep.set()
            body = await task
        else:
            async def invoke():
                if call == "status":
                    return _loads(await app.context_status(session_handle=h))
                return _loads(await app.context_open(name="notes", resume=False))

            task = asyncio.create_task(invoke())
            assert await asyncio.to_thread(syncing.wait, 2)
            release_sleep.set()
            body = await task
        await asyncio.sleep(0.02)
        ticking.cancel()
        if reader is not None:
            reader.join(timeout=2)
        return body, slow_syncs[0], max(gaps)

    body, slow_syncs, longest_gap = _run(scenario())
    assert body["verdict"] in ("open", "ok")
    assert body["unresolved_operation_ids"] == []
    assert slow_syncs == 1
    assert longest_gap < 0.10


def test_query_timeout_after_truncated_page_keeps_the_cursor(tmp_path):
    """A native query timeout is not a finished pass. The next call continues past the prefix."""
    cluster = FakeCluster()
    mono = MonoClock(0.0)
    _cluster, _backend, app = _make(tmp_path, cluster=cluster, monotonic=mono, reconcile_page_size=2)

    async def scenario():
        opened = _loads(await app.context_open(name="notes", create=True))
        h = opened["session_handle"]
        for i in range(2):
            stored = _loads(await app.context_remember(
                session_handle=h, operation_id=f"fill-{i}", content=f"f{i}",
            ))
            assert stored["stored"] == "durable"
        cluster.script_write(CL_ERR_OUTCOME_UNCONFIRMED, lands_after_s=0)
        needle = _loads(await app.context_remember(
            session_handle=h, operation_id="op-needle", content="needle", durability="accepted",
        ))
        assert needle["stored"] == "unknown"
        cluster.clock.advance(25)
        mono.now = 40.0
        real_tail = cluster.tail
        calls = [0]

        def timeout_every_second(client_id, chronicle, story, after, max_events, predicate):
            calls[0] += 1
            if calls[0] % 2 == 0:
                return TailResult(CL_ERR_QUERY_TIMED_OUT, [], after, 0, [])
            return real_tail(client_id, chronicle, story, after, max_events, predicate)

        cluster.tail = timeout_every_second
        first = _loads(await app.context_reconcile(session_handle=h, operation_ids=["op-needle"]))
        second = _loads(await app.context_reconcile(session_handle=h, operation_ids=["op-needle"]))
        return first, second

    first, second = _run(scenario())
    assert first["operations"][0]["outcome"] == "UNKNOWN"
    assert "QUERY_TIMED_OUT" in (first["operations"][0]["reason"] or "")
    assert second["operations"][0]["outcome"] == "LANDED"


def test_timed_partial_frontier_drops_permanently_unknown(tmp_path):
    """A timed partial replay with a positive frontier clears permanently_unknown."""
    cluster = FakeCluster()
    cluster.mode_off = True
    _cluster, _backend, app = _make(tmp_path, cluster=cluster)

    async def scenario():
        opened = _loads(await app.context_open(name="notes", create=True))
        h = opened["session_handle"]
        cluster.script_write(CL_ERR_DURABILITY_UNKNOWN, lands_after_s=None)
        await app.context_remember(session_handle=h, operation_id="op-timed", content="lost")
        marked = _loads(await app.context_reconcile(session_handle=h, operation_ids=["op-timed"]))
        cluster.mode_off = False
        cluster.clock.advance(30)
        cluster.archive("chronolog", "notes", cluster.frontier("chronolog", "notes"))
        cluster.archive_unreadable = True
        partial = _loads(await app.context_reconcile(session_handle=h, operation_ids=["op-timed"]))
        mode = app.frontier_mode("chronolog", "notes")
        stored = app.state.operation("self", "chronolog/notes", "op-timed")
        return marked, partial, mode, stored

    marked, partial, mode, stored = _run(scenario())
    assert marked["operations"][0]["permanently_unknown"] is True
    report = partial["operations"][0]
    assert report["outcome"] == "UNKNOWN"
    assert report["permanently_unknown"] is False
    assert report["absence_provable"] is False
    assert "no frontier obtainable" not in (report.get("reason") or "")
    assert mode == "available"
    assert stored["outcome"] == "unknown"


# 8. Round 5: one test per transition of the open, state and scan machines


async def _until(condition, what, timeout_s=2.0):
    deadline = time.monotonic() + timeout_s
    while not condition():
        if time.monotonic() > deadline:
            raise AssertionError(f"timed out waiting for {what}")
        await asyncio.sleep(0.005)


async def _assert_no_hold(cluster, backend, app):
    await _until(lambda: not backend.held() and not cluster.holders("chronolog", "notes") and not app._orphan_holds,
                 "the hold to be released")
    assert app._sessions == {}


def _gate_recovery_lookup(app):
    """Block the first State.operations/unresolved read made in a worker thread."""
    entered, release = threading.Event(), threading.Event()
    state = app.state
    real_masked = state._masked_ops

    def gated(*args, **kwargs):
        if not entered.is_set():
            entered.set()
            assert release.wait(timeout=5)
        return real_masked(*args, **kwargs)

    state._masked_ops = gated
    return entered, release


@pytest.mark.parametrize("access", ["read_write", "read_only"])
def test_open_cancelled_during_the_state_lookup_releases_the_hold(tmp_path, access):
    cluster, backend, app = _make(tmp_path)

    async def scenario():
        entered, release = _gate_recovery_lookup(app)
        task = asyncio.create_task(app.context_open(name="notes", create=True, access=access))
        try:
            await _until(entered.is_set, "the state lookup")
            assert app._sessions == {}
            assert backend.held() == {("chronolog", "notes"): 1}
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
            await _assert_no_hold(cluster, backend, app)
        finally:
            release.set()
        return _loads(await app.context_open(name="notes", access=access))

    again = _run(scenario())
    assert again["verdict"] == "open" and again["already_open"] is False


@pytest.mark.parametrize("access", ["read_write", "read_only"])
def test_open_cancelled_while_the_lookup_confirms_a_slow_sync(tmp_path, monkeypatch, access):
    """The reviews' interleaving: the lookup is inside the directory sync when the request is cancelled."""
    cluster, backend, app = _make(tmp_path)

    async def scenario():
        opened = _loads(await app.context_open(name="notes", create=True))
        await app.context_remember(session_handle=opened["session_handle"], operation_id="op-1", content="body")
        await app.context_close(opened["session_handle"])
        app._sessions.clear()
        real_fsync = _unconfirmed_state(app, monkeypatch)
        # The seed would confirm the state by itself. Keep it from finding a new frontier.
        cluster.read_statuses["tail"].append(CL_ERR_QUERY_TIMED_OUT)
        entered, release = threading.Event(), threading.Event()

        def gated_dir_fsync(fd):
            if stat.S_ISDIR(os.fstat(fd).st_mode):
                entered.set()
                assert release.wait(timeout=5)
            return real_fsync(fd)

        monkeypatch.setattr(os, "fsync", gated_dir_fsync)
        task = asyncio.create_task(app.context_open(name="notes", access=access))
        try:
            await _until(entered.is_set, "the directory sync")
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
            await _assert_no_hold(cluster, backend, app)
        finally:
            release.set()

    _run(scenario())


def test_open_whose_lookup_raises_releases_the_hold(tmp_path):
    cluster, backend, app = _make(tmp_path)

    async def scenario():
        def broken(*_args, **_kwargs):
            raise RuntimeError("lookup failed")

        app.state._masked_ops = broken
        with pytest.raises(RuntimeError, match="lookup failed"):
            await app.context_open(name="notes", create=True)
        await _assert_no_hold(cluster, backend, app)

    _run(scenario())


@pytest.mark.parametrize("tool", ["open", "remember"])
def test_frontier_cache_write_does_not_outlast_the_refresh_deadline(tmp_path, tool):
    """The refresh has its tail reply. A slow cache write costs its deadline, not more, and not the floor."""
    now = [time.time_ns()]
    cluster, _backend, app = _make(tmp_path, timeout_s=0.4, wall_ns=lambda: now[0])
    entered, release = threading.Event(), threading.Event()

    async def scenario():
        handle = None
        if tool == "remember":
            handle = _loads(await app.context_open(name="notes", create=True))["session_handle"]
            now[0] += 61 * NS
            cluster.clock.advance(61)
        original = app.state.set_frontier

        def blocked(*args, **kwargs):
            entered.set()
            assert release.wait(10)
            return original(*args, **kwargs)

        app.state.set_frontier = blocked
        started = time.monotonic()
        try:
            if tool == "open":
                call = app.context_open(name="notes", create=True)
            else:
                call = app.context_remember(handle, "op-1", "x")
            body = _loads(await asyncio.wait_for(call, 5))
            return body, time.monotonic() - started
        finally:
            release.set()

    body, elapsed = _run(scenario())
    assert entered.is_set()
    assert elapsed < 3
    if tool == "open":
        assert body["verdict"] == "open"
        return
    assert body["stored"] == "durable"
    # The floor is the frontier the tail reported, although the cache does not have it yet.
    floor = app.state.operation("self", "chronolog/notes", "op-1")["floor"]
    assert floor == cluster.frontier("chronolog", "notes")


def test_open_whose_connection_is_lost_during_the_seed_releases_the_hold(tmp_path):
    cluster, backend, app = _make(tmp_path)

    async def scenario():
        async def lost(*_args, **_kwargs):
            raise BackendUnbound("connection lost", permanent=True)

        app._remember.refresh_frontier = lost
        body = _loads(await app.context_open(name="notes", create=True))
        await _assert_no_hold(cluster, backend, app)
        return body

    body = _run(scenario())
    assert body["verdict"] == "unbound" and body["message"] == "connection lost"


def test_shutdown_during_the_open_lookup_returns_unbound_without_a_session(tmp_path):
    cluster, backend, app = _make(tmp_path)

    async def scenario():
        entered, release = _gate_recovery_lookup(app)
        task = asyncio.create_task(app.context_open(name="notes", create=True, access="read_only"))
        try:
            await _until(entered.is_set, "the state lookup")
            await app.shutdown()
        finally:
            release.set()
        return _loads(await task)

    body = _run(scenario())
    assert body["verdict"] == "unbound"
    assert body["session_handle"] is None
    assert app._sessions == {}
    assert backend.held() == {}
    assert cluster.holders("chronolog", "notes") == set()


def test_reused_session_closed_during_the_lookup_is_not_returned(tmp_path):
    """The open acquires again instead of returning a handle that has been closed."""
    cluster, backend, app = _make(tmp_path)

    async def scenario():
        first = _loads(await app.context_open(name="notes", create=True))
        entered, release = _gate_recovery_lookup(app)
        task = asyncio.create_task(app.context_open(name="notes"))
        try:
            await _until(entered.is_set, "the state lookup")
            closed = _loads(await app.context_close(first["session_handle"]))
        finally:
            release.set()
        second = _loads(await task)
        return first, closed, second, app._sessions[second["session_handle"]].closed

    first, closed, second, second_closed = _run(scenario())
    assert closed["verdict"] == "closed"
    assert second["verdict"] == "open" and second["already_open"] is False
    assert second["session_handle"] != first["session_handle"]
    assert second_closed is False
    assert backend.held() == {("chronolog", "notes"): 1}


def test_winner_closed_while_the_redundant_hold_is_released_is_not_returned(tmp_path):
    cluster, backend, app = _make(tmp_path)

    async def scenario():
        entered, release = _gate_recovery_lookup(app)
        loser = asyncio.create_task(app.context_open(name="notes", create=True, access="read_only"))
        try:
            await _until(entered.is_set, "the loser's state lookup")
            winner = _loads(await app.context_open(name="notes", access="read_only"))
            real_release = app._release_orphan

            async def close_winner_first(orphan, **kwargs):
                outcome = await real_release(orphan, **kwargs)
                await app.context_close(winner["session_handle"])
                return outcome

            app._release_orphan = close_winner_first
        finally:
            release.set()
        body = _loads(await loser)
        return winner, body, app._sessions[body["session_handle"]].closed

    winner, body, closed = _run(scenario())
    assert body["verdict"] == "open" and body["already_open"] is False
    assert body["session_handle"] != winner["session_handle"]
    assert closed is False
    assert backend.held() == {("chronolog", "notes"): 1}


@pytest.mark.parametrize("trigger", ["higher_frontier", "failed_step2", "missing_file"])
def test_unsynced_outcome_is_published_once_the_sync_recovers(tmp_path, monkeypatch, trigger):
    """Every way the reviews left a reopened durable outcome unknown for good, through the tools."""
    cluster, _backend, app = _make(tmp_path)

    async def scenario():
        opened = _loads(await app.context_open(name="notes", create=True))
        h = opened["session_handle"]
        first = _loads(await app.context_remember(session_handle=h, operation_id="op-1", content="body"))
        assert first["stored"] == "durable"
        await app.context_close(h)
        real_fsync = _unconfirmed_state(app, monkeypatch)
        if trigger == "higher_frontier":
            cluster.clock.advance(20)
        h = _loads(await app.context_open(name="notes"))["session_handle"]
        if trigger == "failed_step2":
            failed = _loads(await app.context_remember(session_handle=h, operation_id="op-2", content="two"))
            assert failed["outcome"] == "UNKNOWN"
        if trigger == "missing_file":
            app.state.path.unlink(missing_ok=True)
        reads = dict(cluster.read_calls)
        masked = _loads(await app.context_remember(session_handle=h, operation_id="op-1", content="body"))
        held = _loads(await app.context_reconcile(session_handle=h, operation_ids=["op-1"]))
        assert cluster.read_calls == reads
        monkeypatch.setattr(os, "fsync", real_fsync)
        reconciled = _loads(await app.context_reconcile(session_handle=h, operation_ids=["op-1"]))
        retried = _loads(await app.context_remember(session_handle=h, operation_id="op-1", content="body"))
        status = _loads(await app.context_status(session_handle=h))
        return masked, held, reconciled, retried, status

    masked, held, reconciled, retried, status = _run(scenario())
    assert masked["outcome"] == "UNKNOWN"
    assert held["operations"][0]["outcome"] == "UNKNOWN"
    assert "not synced" in held["operations"][0]["reason"]
    assert reconciled["operations"][0]["outcome"] == "LANDED"
    assert retried["stored"] == "durable"
    assert "op-1" not in status["unresolved_operation_ids"]
    assert cluster.write_calls == 1


def test_sync_that_recovers_during_reconcile_does_not_rewrite_a_final_outcome(tmp_path, monkeypatch):
    """Mode off would mark an unknown op permanently_unknown. A masked durable op must not reach that."""
    cluster, _backend, app = _make(tmp_path)

    async def scenario():
        h = _loads(await app.context_open(name="notes", create=True))["session_handle"]
        await app.context_remember(session_handle=h, operation_id="op-1", content="body")
        app.state.record_unknown("self", "chronolog/notes", "op-2", "digest-2", floor=0)
        real_fsync = _unconfirmed_state(app, monkeypatch)
        cluster.mode_off = True
        real_tail = cluster.tail

        def tail_then_recover(*args):
            monkeypatch.setattr(os, "fsync", real_fsync)
            return real_tail(*args)

        cluster.tail = tail_then_recover
        mixed = _loads(await app.context_reconcile(session_handle=h))
        return mixed, app.state.operations("self", "chronolog/notes")

    mixed, stored = _run(scenario())
    assert {item["operation_id"]: item["permanently_unknown"] for item in mixed["operations"]} == {
        "op-1": False, "op-2": True,
    }
    assert [item["outcome"] for item in stored] == ["durable", "permanently_unknown"]


# The scan machine on scripted pages


def _page(next_time, frontier, *reasons, has_id=False, events=()):
    position = Position(next_time, True, 1, 0) if has_id else Position(next_time)
    return TailResult(CL_SUCCESS, list(events), position, frontier, list(reasons) or [("keeper-1", "claim")])


_TRUNCATED = ("keeper-1", "truncated")
_NO_ANSWER = ("keeper-2", "no_answer")


def _scan_app(tmp_path, *, mono=None, timeout_s=10.0):
    cluster = FakeCluster()
    _cluster, backend, app = _make(tmp_path, cluster=cluster, monotonic=mono or MonoClock(0.0), timeout_s=timeout_s)
    app._remember._started_at = -1000.0
    return cluster, backend, app


async def _scan_setup(app, backend, pages, *, floor=100 * NS):
    """One untimed unknown op, and a tail that serves ``pages`` and records the cursor of each read."""
    h = _loads(await app.context_open(name="notes", create=True))["session_handle"]
    memory = Memory(op="op-x", kind=None, actor='agent-context/v1:["team/planner","self"]',
                    content_type="text/plain; charset=utf-8", content="x", attributes={}, links=[])
    app.state.record_unknown("self", "chronolog/notes", "op-x", digest(memory), floor=floor)
    cursors: list[int] = []
    served = iter(pages)

    def scripted(_chronicle, _story, position, _max_events, _predicate):
        cursors.append(position.time // NS)
        page = next(served)
        if callable(page):
            return page(position)
        return page

    backend._native_tail = scripted

    async def reconcile(**kwargs):
        return _loads(await app.context_reconcile(session_handle=h, operation_ids=["op-x"], **kwargs))["operations"][0]

    return reconcile, cursors, memory


def _stall(position):
    return TailResult(CL_SUCCESS, [], position, 0, [_NO_ANSWER])


def _timeout(position):
    return TailResult(CL_ERR_QUERY_TIMED_OUT, [], position, 0, [])


@pytest.mark.parametrize("interruption", [_stall, _timeout], ids=["no_answer", "query_timeout"])
def test_scan_keeps_the_cursor_over_every_unfinished_page(tmp_path, interruption):
    """Truncated and interrupted pages alternate. Each call goes on from the last delivered event."""
    _cluster, backend, app = _scan_app(tmp_path)

    async def scenario():
        pages = []
        for step in (110, 120, 130):
            pages += [_page(step * NS, step * NS, _TRUNCATED, has_id=True), interruption]
        reconcile, cursors, memory = await _scan_setup(app, backend, pages)
        record, fields = encode(memory)
        pages.append(_page(140 * NS, 140 * NS, events=[Event(135 * NS, 1, 0, record.encode("utf-8"), fields)]))
        reports = [await reconcile() for _ in range(4)]
        return reports, cursors

    reports, cursors = _run(scenario())
    assert [r["outcome"] for r in reports] == ["UNKNOWN", "UNKNOWN", "UNKNOWN", "LANDED"]
    assert cursors == [100, 110, 110, 120, 120, 130, 130]


def test_scan_stall_at_one_read_per_call_keeps_the_cursor(tmp_path):
    """The round 4 review's sequence: truncated page, stalled page, then recovery, one read each."""
    _cluster, backend, app = _scan_app(tmp_path)

    async def scenario():
        reconcile, cursors, _ = await _scan_setup(app, backend, [
            _page(110 * NS, 110 * NS, _TRUNCATED, has_id=True), _stall, _page(120 * NS, 200 * NS, has_id=True),
        ])
        reports = [await reconcile(max_read_calls=1) for _ in range(3)]
        return reports, cursors

    reports, cursors = _run(scenario())
    assert cursors == [100, 110, 110]
    assert all(r["outcome"] == "UNKNOWN" and r["absence_provable"] is False for r in reports)


def test_scan_finished_unclean_pass_restarts_from_floor_and_takes_a_new_frontier(tmp_path):
    _cluster, backend, app = _scan_app(tmp_path)

    async def scenario():
        reconcile, cursors, _ = await _scan_setup(app, backend, [
            _page(110 * NS, 110 * NS, _TRUNCATED, has_id=True), _page(200 * NS, 200 * NS),
            # new pass: F = 300, target 346
            _page(300 * NS, 300 * NS), _page(345 * NS, 345 * NS), _page(346 * NS, 346 * NS),
        ])
        return [await reconcile() for _ in range(4)], cursors

    reports, cursors = _run(scenario())
    assert cursors == [100, 110, 100, 300, 345]
    assert [r["outcome"] for r in reports] == ["UNKNOWN", "UNKNOWN", "UNKNOWN", "ABSENT"]
    assert [r["absence_provable"] for r in reports] == [False, True, True, True]


def test_scan_stall_does_not_spoil_or_advance_a_clean_pass(tmp_path):
    """A page that delivered nothing is read again, so a later all-claim pass still proves absence."""
    _cluster, backend, app = _scan_app(tmp_path)

    async def scenario():
        reconcile, cursors, _ = await _scan_setup(app, backend, [
            _page(200 * NS, 200 * NS), _stall, _timeout, _page(246 * NS, 246 * NS),
        ])
        return [await reconcile() for _ in range(4)], cursors

    reports, cursors = _run(scenario())
    assert cursors == [100, 200, 200, 200]
    assert [r["outcome"] for r in reports] == ["UNKNOWN", "UNKNOWN", "UNKNOWN", "ABSENT"]


def test_scan_truncated_page_after_the_target_is_set_drops_the_target(tmp_path):
    """A pass that turns non-claim past F cannot prove absence even when it later passes F + margin."""
    _cluster, backend, app = _scan_app(tmp_path)

    async def scenario():
        reconcile, cursors, _ = await _scan_setup(app, backend, [
            _page(200 * NS, 200 * NS), _page(210 * NS, 210 * NS, _TRUNCATED, has_id=True), _page(300 * NS, 300 * NS),
            _page(300 * NS, 300 * NS),
        ])
        return [await reconcile() for _ in range(3)], cursors

    reports, cursors = _run(scenario())
    assert [r["outcome"] for r in reports] == ["UNKNOWN", "UNKNOWN", "UNKNOWN"]
    assert cursors == [100, 200, 210, 100]


def test_scan_proof_inside_the_grace_window_is_taken_again_from_a_fresh_page(tmp_path):
    mono = MonoClock(0.0)
    _cluster, backend, app = _scan_app(tmp_path, mono=mono)
    app._remember._started_at = 0.0

    async def scenario():
        reconcile, cursors, _ = await _scan_setup(app, backend, [
            _page(200 * NS, 200 * NS), _page(250 * NS, 250 * NS), _stall, _page(251 * NS, 251 * NS),
        ])
        early = [await reconcile(), await reconcile()]
        mono.now = 31.0
        return early + [await reconcile(), await reconcile()], cursors

    reports, cursors = _run(scenario())
    assert [r["outcome"] for r in reports] == ["UNKNOWN", "UNKNOWN", "UNKNOWN", "ABSENT"]
    assert cursors == [100, 200, 250, 250]


def test_scan_cancelled_before_the_page_is_applied_reads_the_page_again(tmp_path):
    _cluster, backend, app = _scan_app(tmp_path)

    async def scenario():
        entered, release = threading.Event(), threading.Event()

        def slow(_position):
            entered.set()
            assert release.wait(timeout=5)
            return _page(200 * NS, 200 * NS)

        reconcile, cursors, _ = await _scan_setup(app, backend, [slow, _page(300 * NS, 300 * NS)])
        task = asyncio.create_task(reconcile())
        try:
            await _until(entered.is_set, "the tail read")
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
        finally:
            release.set()
        await _until(lambda: backend._inflight == 0, "the native read to finish")
        return await reconcile(), cursors

    report, cursors = _run(scenario())
    assert report["outcome"] == "UNKNOWN"
    assert cursors == [100, 100]


def test_scan_absence_whose_sync_fails_is_proved_again(tmp_path, monkeypatch):
    _cluster, backend, app = _scan_app(tmp_path)

    async def scenario():
        reconcile, cursors, _ = await _scan_setup(app, backend, [
            _page(200 * NS, 200 * NS), _page(246 * NS, 246 * NS), _page(247 * NS, 247 * NS),
        ])
        first = await reconcile()
        real_fsync = os.fsync

        def fail_dir_fsync(fd):
            if stat.S_ISDIR(os.fstat(fd).st_mode):
                raise OSError(errno.EIO, "directory fsync failed")
            return real_fsync(fd)

        monkeypatch.setattr(os, "fsync", fail_dir_fsync)
        failed = await reconcile()
        monkeypatch.setattr(os, "fsync", real_fsync)
        return [first, failed, await reconcile()], cursors

    reports, cursors = _run(scenario())
    assert [r["outcome"] for r in reports] == ["UNKNOWN", "UNKNOWN", "ABSENT"]
    assert "failed to persist absent outcome" in reports[1]["reason"]
    assert cursors == [100, 200, 246]


def test_scan_tool_deadline_keeps_the_cursor(tmp_path):
    _cluster, backend, app = _scan_app(tmp_path, timeout_s=0.3)

    async def scenario():
        release = threading.Event()

        def slow(position):
            assert release.wait(timeout=5)
            return _page(120 * NS, 120 * NS)

        reconcile, cursors, _ = await _scan_setup(app, backend, [
            _page(110 * NS, 110 * NS, _TRUNCATED, has_id=True), slow, _stall,
        ])
        try:
            first = await reconcile()
        finally:
            release.set()
        await _until(lambda: backend._inflight == 0, "the native read to finish")
        return first, await reconcile(), cursors

    first, second, cursors = _run(scenario())
    assert "DEADLINE_EXCEEDED" in first["reason"]
    assert second["outcome"] == "UNKNOWN"
    assert cursors == [100, 110, 110]


@pytest.mark.parametrize("max_reads, calls", [(2, 3), (3, 2)], ids=["deferred_replay", "same_call"])
def test_scan_goes_on_from_the_cursor_after_mode_off_and_its_replay(tmp_path, max_reads, calls):
    """The replay fallback is not a page of the pass."""
    cluster, backend, app = _scan_app(tmp_path)

    async def scenario():
        reconcile, cursors, _ = await _scan_setup(app, backend, [
            _page(110 * NS, 110 * NS, _TRUNCATED, has_id=True),
            lambda position: TailResult(CL_ERR_FRONTIER_UNAVAILABLE, [], position, 0, [("keeper-1", "mode_off")]),
            _stall,
        ])
        replays = cluster.read_calls["replay"]
        reports = [await reconcile(max_read_calls=max_reads) for _ in range(calls)]
        return reports, cursors, cluster.read_calls["replay"] - replays

    reports, cursors, replays = _run(scenario())
    assert [r["outcome"] for r in reports] == ["UNKNOWN"] * calls
    assert replays == 1
    assert cursors == [100, 110, 110]


@pytest.mark.parametrize("frontier", [0, 200 * NS], ids=["zero_frontier", "below_frontier"])
def test_scan_claim_page_that_does_not_move_is_read_once_per_call(tmp_path, frontier):
    _cluster, backend, app = _scan_app(tmp_path)

    async def scenario():
        def unmoved(position):
            return TailResult(CL_SUCCESS, [], position, frontier, [("keeper-1", "claim")])

        reconcile, cursors, _ = await _scan_setup(app, backend, [
            _page(110 * NS, 110 * NS, _TRUNCATED, has_id=True), unmoved, unmoved,
        ])
        return await reconcile(), await reconcile(), cursors

    first, second, cursors = _run(scenario())
    assert first["outcome"] == second["outcome"] == "UNKNOWN"
    assert cursors == [100, 110, 110]


# 9. Round 6: backend loss, seeding a replacement session, one view per reconcile reply


@pytest.mark.parametrize("access", ["read_write", "read_only"])
@pytest.mark.parametrize("reuse", [False, True], ids=["fresh", "reuse"])
def test_open_whose_backend_closes_during_the_lookup_returns_unbound(tmp_path, access, reuse):
    _cluster, backend, app = _make(tmp_path)

    async def scenario():
        if reuse:
            await app.context_open(name="notes", create=True, access=access)
        before = set(app._sessions)
        entered, release = _gate_recovery_lookup(app)
        task = asyncio.create_task(app.context_open(name="notes", create=True, access=access))
        try:
            await _until(entered.is_set, "the state lookup")
            await backend.close()
            assert backend.held() == {}
        finally:
            release.set()
        return _loads(await task), set(app._sessions) - before

    body, published = _run(scenario())
    assert body["verdict"] == "unbound"
    assert body["session_handle"] is None
    assert "closed" in body["message"]
    assert published == set()


def test_duplicate_open_seeds_before_it_replaces_the_session_it_would_have_reused(tmp_path):
    """The winner's seed failed and it closed, so the duplicate publishes and must seed first."""
    cluster, backend, app = _make(tmp_path)

    async def scenario():
        real_ensure = app._ensure_acquired
        acquired, proceed = asyncio.Event(), asyncio.Event()

        async def held_ensure(*args):
            answer = await real_ensure(*args)
            acquired.set()
            await proceed.wait()
            return answer

        app._ensure_acquired = held_ensure
        duplicate = asyncio.create_task(app.context_open(name="notes", create=True))
        await asyncio.wait_for(acquired.wait(), timeout=2)
        app._ensure_acquired = real_ensure
        cluster.read_statuses["tail"].append(CL_ERR_QUERY_TIMED_OUT)
        winner = _loads(await app.context_open(name="notes"))
        assert app.state.frontier("chronolog/notes") is None
        tails = cluster.read_calls["tail"]
        entered, release = _gate_recovery_lookup(app)
        proceed.set()
        try:
            await _until(entered.is_set, "the duplicate's state lookup")
            assert cluster.read_calls["tail"] == tails
            await app.context_close(winner["session_handle"])
        finally:
            release.set()
        return _loads(await duplicate), cluster.read_calls["tail"] - tails

    body, tails = _run(scenario())
    assert body["verdict"] == "open" and body["already_open"] is False
    assert tails == 1
    assert app.state.frontier("chronolog/notes") is not None
    assert backend.held() == {("chronolog", "notes"): 1}


def test_reconcile_reports_and_id_lists_agree_when_the_sync_recovers_midway(tmp_path, monkeypatch):
    cluster, _backend, app = _make(tmp_path)

    async def scenario():
        h = _loads(await app.context_open(name="notes", create=True))["session_handle"]
        await app.context_remember(session_handle=h, operation_id="op-1", content="body")
        real_fsync = _unconfirmed_state(app, monkeypatch)
        real_view = app.state.operations_view

        def view_then_recover(*args):
            view = real_view(*args)
            monkeypatch.setattr(os, "fsync", real_fsync)
            return view

        app.state.operations_view = view_then_recover
        first = _loads(await app.context_reconcile(session_handle=h, operation_ids=["op-1"]))
        second = _loads(await app.context_reconcile(session_handle=h, operation_ids=["op-1"]))
        return first, second

    first, second = _run(scenario())
    assert first["operations"][0]["outcome"] == "UNKNOWN"
    assert first["unresolved_operation_ids"] == ["op-1"]
    assert second["operations"][0]["outcome"] == "LANDED"
    assert second["unresolved_operation_ids"] == []
    assert cluster.write_calls == 1


def test_reconcile_id_lists_follow_each_report(tmp_path):
    """One op lands, one turns permanently unknown, one is not asked about."""
    cluster, _backend, app = _make(tmp_path)

    async def scenario():
        h = _loads(await app.context_open(name="notes", create=True))["session_handle"]
        cluster.script_write(CL_ERR_DURABILITY_UNKNOWN, lands_after_s=0)
        await app.context_remember(session_handle=h, operation_id="op-lands", content="a")
        for name in ("op-lost", "op-other"):
            app.state.record_unknown("self", "chronolog/notes", name, "digest-" + name, floor=0)
        cluster.mode_off = True
        body = _loads(await app.context_reconcile(session_handle=h, operation_ids=["op-lands", "op-lost"]))
        status = _loads(await app.context_status(session_handle=h))
        return body, status

    body, status = _run(scenario())
    assert [item["outcome"] for item in body["operations"]] == ["LANDED", "UNKNOWN"]
    assert body["unresolved_operation_ids"] == status["unresolved_operation_ids"] == ["op-other"]
    assert body["permanently_unknown_operation_ids"] == status["permanently_unknown_operation_ids"] == ["op-lost"]


def test_blocked_reconcile_reports_recorded_outcomes_from_the_same_view(tmp_path):
    cluster, _backend, app = _make(tmp_path, timeout_s=0.3)

    async def scenario():
        h = _loads(await app.context_open(name="notes", create=True))["session_handle"]
        await app.context_remember(session_handle=h, operation_id="op-done", content="a")
        cluster.gate_writes()
        try:
            await app.context_remember(session_handle=h, operation_id="op-slow", content="b")
            return _loads(await app.context_reconcile(session_handle=h, operation_ids=["op-done", "op-slow"]))
        finally:
            cluster.open_writes()
            await app._remember.drain(time.monotonic() + 2)

    body = _run(scenario())
    assert body["blocking_operation_id"] == "op-slow"
    assert [item["outcome"] for item in body["operations"]] == ["LANDED", "UNKNOWN"]
    assert body["unresolved_operation_ids"] == ["op-slow"]


def test_resume_lookup_uses_one_state_object(tmp_path, monkeypatch):
    """Shutdown drops app.state. A lookup already running in its thread must not read it twice."""
    _cluster, _backend, app = _make(tmp_path)
    app.state.set_processed("self", "chronolog/notes", [1, 2])
    state = app.state

    def drop_state(chronicle, story):
        app.state = None
        return f"{chronicle}/{story}"

    monkeypatch.setattr("chronomcp.server._recovery_story", drop_state)
    try:
        assert app._lookup_processed("self", "chronolog", "notes", True, None) == [1, 2]
    finally:
        state.close()


# 10. Round 7: blocked reconcile uses the post-wait snapshot for the old blocker too


@pytest.mark.parametrize("operation_ids", [["op-slow"], None], ids=["explicit", "implicit"])
def test_blocked_reconcile_reports_blocker_completed_before_snapshot(tmp_path, operation_ids):
    cluster, _backend, app = _make(tmp_path, timeout_s=0.1)

    async def scenario():
        h = _loads(await app.context_open(name="notes", create=True))["session_handle"]
        cluster.gate_writes()
        try:
            rem = _loads(await app.context_remember(session_handle=h, operation_id="op-slow", content="body"))
            assert rem["stored"] == "unknown"
            entered, release = _gate_recovery_lookup(app)
            rec_task = asyncio.create_task(app.context_reconcile(session_handle=h, operation_ids=operation_ids))
            try:
                await _until(entered.is_set, "the blocked reconcile's state lookup")
                cluster.open_writes()
                await app._remember.drain(time.monotonic() + 2)
                assert app.state.operation("self", "chronolog/notes", "op-slow")["outcome"] == "durable"
            finally:
                release.set()
            return _loads(await rec_task)
        finally:
            cluster.open_writes()
            await app._remember.drain(time.monotonic() + 2)

    body = _run(scenario())
    if operation_ids is not None:
        assert [item["outcome"] for item in body["operations"]] == ["LANDED"]
        assert body["operations"][0]["operation_id"] == "op-slow"
        assert body["operations"][0]["absence_provable"] is True
        assert body["operations"][0]["event_id"]["time"] == str(cluster.stored("chronolog", "notes")[0].time)
    else:
        assert body["operations"] == []
    assert body["unresolved_operation_ids"] == []
    assert body["permanently_unknown_operation_ids"] == []
    assert body["verdict"] == "reconciled"
    assert body["answer_complete"] is True
    assert body["blocking_operation_id"] is None
    assert "still in flight" not in body.get("message", "")


def test_blocked_reconcile_reports_completed_blocker_alongside_other_unknown(tmp_path):
    cluster, _backend, app = _make(tmp_path, timeout_s=0.1)

    async def scenario():
        h = _loads(await app.context_open(name="notes", create=True))["session_handle"]
        app.state.record_unknown("self", "chronolog/notes", "op-other", "digest-other", floor=0)
        cluster.gate_writes()
        try:
            rem = _loads(await app.context_remember(session_handle=h, operation_id="op-slow", content="body"))
            assert rem["stored"] == "unknown"
            entered, release = _gate_recovery_lookup(app)
            rec_task = asyncio.create_task(
                app.context_reconcile(session_handle=h, operation_ids=["op-slow", "op-other"]),
            )
            try:
                await _until(entered.is_set, "the blocked reconcile's state lookup")
                cluster.open_writes()
                await app._remember.drain(time.monotonic() + 2)
            finally:
                release.set()
            return _loads(await rec_task)
        finally:
            cluster.open_writes()
            await app._remember.drain(time.monotonic() + 2)

    body = _run(scenario())
    assert [(item["operation_id"], item["outcome"]) for item in body["operations"]] == [
        ("op-slow", "LANDED"),
        ("op-other", "UNKNOWN"),
    ]
    assert body["unresolved_operation_ids"] == ["op-other"]
    assert body["permanently_unknown_operation_ids"] == []
    assert body["answer_complete"] is False
    assert body["verdict"] == "incomplete; unresolved operations remain"
    assert body["blocking_operation_id"] is None
    assert "still in flight" not in body.get("message", "")


# 11. Round 8: blocked reconcile reads slot holder and state snapshot in one critical section


@pytest.mark.parametrize("handoff", [False, True], ids=["direct", "after_earlier_write"])
def test_blocked_reconcile_reports_active_resend_as_unknown_not_absent(tmp_path, handoff):
    """An active resend_after_absent paused before Step 2 must report UNKNOWN, never the old ABSENT."""
    cluster, _backend, app = _make(tmp_path, timeout_s=0.1)

    async def scenario():
        h = _loads(await app.context_open(name="notes", create=True))["session_handle"]
        cluster.script_write(CL_ERR_DURABILITY_UNKNOWN, lands_after_s=None)
        first = _loads(await app.context_remember(session_handle=h, operation_id="op-resend", content="retry-me"))
        assert first["stored"] == "unknown"
        cluster.clock.advance(20)
        proved = _loads(await app.context_reconcile(session_handle=h, operation_ids=["op-resend"]))
        assert proved["operations"][0]["outcome"] == "ABSENT"

        entered_refresh = asyncio.Event()
        release_refresh = asyncio.Event()
        real_refresh = app._remember.refresh_frontier

        async def paused_refresh(*args, **kwargs):
            entered_refresh.set()
            await release_refresh.wait()
            return await real_refresh(*args, **kwargs)

        if not handoff:
            app._remember.refresh_frontier = paused_refresh
            app.timeout_s = 2.0
            resend_task = asyncio.create_task(app.context_remember(
                session_handle=h, operation_id="op-resend", content="retry-me", resend_after_absent=True,
            ))
            try:
                await asyncio.wait_for(entered_refresh.wait(), timeout=2)
                assert app.state.operation("self", "chronolog/notes", "op-resend")["outcome"] == "absent"
                app.timeout_s = 0.08
                rec_body = _loads(await app.context_reconcile(session_handle=h, operation_ids=["op-resend"]))
            finally:
                release_refresh.set()
                app._remember.refresh_frontier = real_refresh
            resend_body = _loads(await resend_task)
            return rec_body, resend_body

        cluster.gate_writes()
        try:
            app.timeout_s = 0.08
            earlier = _loads(await app.context_remember(session_handle=h, operation_id="op-earlier", content="a"))
            assert earlier["stored"] == "unknown"
            entered_lookup, release_lookup = _gate_recovery_lookup(app)
            rec_task = asyncio.create_task(app.context_reconcile(session_handle=h, operation_ids=["op-resend"]))
            resend_task = None
            try:
                await _until(entered_lookup.is_set, "the blocked reconcile's state lookup")
                cluster.open_writes()
                await app._remember.drain(time.monotonic() + 2)
                app._remember.refresh_frontier = paused_refresh
                app.timeout_s = 2.0
                resend_task = asyncio.create_task(app.context_remember(
                    session_handle=h, operation_id="op-resend", content="retry-me", resend_after_absent=True,
                ))
                await asyncio.wait_for(entered_refresh.wait(), timeout=2)
                assert app.state.operation("self", "chronolog/notes", "op-resend")["outcome"] == "absent"
            finally:
                release_lookup.set()
            rec_body = _loads(await rec_task)
        finally:
            cluster.open_writes()
            release_refresh.set()
            app._remember.refresh_frontier = real_refresh
            await app._remember.drain(time.monotonic() + 2)
        assert resend_task is not None
        resend_body = _loads(await resend_task)
        return rec_body, resend_body

    rec_body, resend_body = _run(scenario())
    assert [(item["operation_id"], item["outcome"]) for item in rec_body["operations"]] == [
        ("op-resend", "UNKNOWN"),
    ]
    assert rec_body["operations"][0]["absence_provable"] is False
    # The recorded id is the lost event's, not the one being sent.
    assert rec_body["operations"][0]["event_id"] is None
    assert rec_body["verdict"] == "unknown; blocked behind op-resend"
    assert rec_body["answer_complete"] is False
    assert rec_body["blocking_operation_id"] == "op-resend"
    assert "still in flight" in rec_body["message"]
    assert resend_body["outcome"] == "DURABLE"


def test_blocked_reconcile_for_other_durable_id_keeps_blocked_verdict_and_blocker(tmp_path):
    """Asking explicitly for a different durable id still reports the active write holding the slot."""
    cluster, _backend, app = _make(tmp_path, timeout_s=0.1)

    async def scenario():
        h = _loads(await app.context_open(name="notes", create=True))["session_handle"]
        done = _loads(await app.context_remember(session_handle=h, operation_id="op-done", content="a"))
        assert done["outcome"] == "DURABLE"
        cluster.gate_writes()
        try:
            slow = _loads(await app.context_remember(session_handle=h, operation_id="op-slow", content="b"))
            assert slow["stored"] == "unknown"
            return _loads(await app.context_reconcile(session_handle=h, operation_ids=["op-done"]))
        finally:
            cluster.open_writes()
            await app._remember.drain(time.monotonic() + 2)

    body = _run(scenario())
    assert [(item["operation_id"], item["outcome"]) for item in body["operations"]] == [("op-done", "LANDED")]
    assert body["operations"][0]["absence_provable"] is True
    assert body["unresolved_operation_ids"] == ["op-slow"]
    assert body["permanently_unknown_operation_ids"] == []
    assert body["verdict"] == "unknown; blocked behind op-slow"
    assert body["answer_complete"] is False
    assert body["blocking_operation_id"] == "op-slow"
    assert "still in flight" in body["message"]


def test_step3_commit_and_slot_drop_are_atomic_for_blocked_reconcile(tmp_path):
    """Once Step 3 commits durable, blocked reconcile never sees the old holder even before finally runs."""
    cluster, _backend, app = _make(tmp_path, timeout_s=0.1)

    async def scenario():
        h = _loads(await app.context_open(name="notes", create=True))["session_handle"]
        cluster.gate_writes()
        real_finish = app._remember._finish_inflight_write
        deferred: list[tuple] = []
        finish_called = asyncio.Event()

        def defer_finish(*args):
            deferred.append(args)
            finish_called.set()

        try:
            rem = _loads(await app.context_remember(session_handle=h, operation_id="op-slow", content="body"))
            assert rem["stored"] == "unknown"
            entered, release = _gate_recovery_lookup(app)
            app._remember._finish_inflight_write = defer_finish
            rec_task = asyncio.create_task(app.context_reconcile(session_handle=h, operation_ids=["op-slow"]))
            try:
                await _until(entered.is_set, "the blocked reconcile's state lookup")
                cluster.open_writes()
                await asyncio.wait_for(finish_called.wait(), timeout=2)
                assert app.state.operation("self", "chronolog/notes", "op-slow")["outcome"] == "durable"
            finally:
                release.set()
            return _loads(await rec_task)
        finally:
            cluster.open_writes()
            app._remember._finish_inflight_write = real_finish
            for args in deferred:
                real_finish(*args)
            await app._remember.drain(time.monotonic() + 2)

    body = _run(scenario())
    assert [(item["operation_id"], item["outcome"]) for item in body["operations"]] == [("op-slow", "LANDED")]
    assert body["unresolved_operation_ids"] == []
    assert body["verdict"] == "reconciled"
    assert body["answer_complete"] is True
    assert body["blocking_operation_id"] is None
    assert "still in flight" not in body.get("message", "")


def test_an_operation_id_older_than_the_cap_is_treated_as_new(tmp_path, monkeypatch):
    """Ids are remembered for the last MAX_OPERATIONS operations per agent and story only."""
    import chronomcp.state as state_module

    # The README, the 3.10.0 plugin page, the skill and the tool description all state the rule.
    assert MAX_OPERATIONS == 10000
    paths = [PLUGIN / "README.md", PLUGIN / "skills" / "chronolog" / "SKILL.md",
             PLUGIN / "src" / "chronomcp" / "server.py"]
    page = PLUGIN.parents[1] / "docs" / "versioned_docs" / "version-3.10.0" / "plugins" / "chrono-mcp.md"
    if (PLUGIN.parents[1] / "docs").is_dir():  # absent in an unpacked sdist
        paths.append(page)
    for path in paths:
        text = " ".join(path.read_text().split()).lower()
        assert "for up to 10,000 operations per agent and story" in text, path
        assert "unresolved records are always kept" in text, path
        assert "no longer retained is treated as new" in text, path
    monkeypatch.setattr(state_module, "MAX_OPERATIONS", 2)
    cluster, _backend, app = _make(tmp_path)

    async def scenario():
        handle = _loads(await app.context_open(name="notes", create=True))["session_handle"]

        async def remember(op, text):
            return _loads(await app.context_remember(session_handle=handle, operation_id=op, content=text))

        first = await remember("op-a", "one")
        await remember("op-b", "two")
        kept = await remember("op-a", "other")
        await remember("op-c", "three")
        dropped = await remember("op-a", "other")
        return first, kept, dropped

    first, kept, dropped = _run(scenario())
    assert first["stored"] == "durable"
    # Within the cap, reuse with other content is rejected and nothing is written.
    assert kept["stored"] == "rejected"
    assert "operation_id reused with other content" in kept["message"]
    # op-c pushed op-a out of the two remembered ids, so op-a is a new write.
    assert dropped["stored"] == "durable"
    ops = [decode(event).op for event in cluster.stored("chronolog", "notes")]
    assert ops == ["op-a", "op-b", "op-c", "op-a"]
