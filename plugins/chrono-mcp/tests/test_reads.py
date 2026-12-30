"""context_recall and context_latest on the fake backend."""
from __future__ import annotations

import asyncio
import gc
import json
import threading
import time

import pytest

from chronomcp import reads
from chronomcp.backend import (
    CL_ERR_DURABILITY_UNKNOWN,
    CL_ERR_QUERY_TIMED_OUT,
    CL_ERR_RPC_CAPACITY,
    Event,
    ReplayResult,
)
from chronomcp.envelope import Memory, encode
from chronomcp.tokens import decode_cursor, encode_at, encode_cursor, encode_ref
from tests.fake_backend import NS, FakeBackend, FakeCluster, bind_fake


def _run(coro):
    return asyncio.run(coro)


def _loads(raw: str) -> dict:
    body = json.loads(raw)
    assert list(body)[:4] == ["verdict", "answer_complete", "has_more", "next_cursor"]
    assert body["json_bytes"] == len(raw.encode("utf-8"))
    return body


def _make(tmp_path, *, identity="writer-a", portal_up=True, **cluster_kwargs):
    cluster = FakeCluster(portal_up=portal_up, **cluster_kwargs)
    backend = FakeBackend(cluster)
    from chronomcp.server import ChronologApp

    app = ChronologApp(
        backend,
        identity=identity,
        chronicle="chronolog",
        home=tmp_path,
        idle_close_s=0.0,
        work_dir=str(tmp_path / "work"),
    )
    bind_fake(app)
    return cluster, backend, app


def _record(text: str) -> str:
    return encode(Memory(
        op="", kind="note", actor="self", content_type="text/plain", content=text, attributes={}, links=[],
    ))[0]


def _texts(body: dict) -> list[str]:
    return [event["content"]["data"] for event in body["events"]]


async def _open(app, name="notes", **kwargs):
    body = _loads(await app.context_open(name=name, create=True, **kwargs))
    assert body["verdict"] == "open"
    return body["session_handle"]


def _write(backend, record: str):
    return _run(backend.write("chronolog", "notes", record))


def _seal(cluster: FakeCluster) -> None:
    cluster.clock.advance(cluster.lag_s + 1)


def _insert(cluster: FakeCluster, event: Event, keeper: str = "keeper-1") -> None:
    story = cluster._chronicles["chronolog"]["notes"]
    with cluster._lock:
        story.events[event.key()] = event
        story.owner[event.key()] = keeper


def test_unknown_session_does_not_connect(tmp_path):
    cluster, _backend, app = _make(tmp_path, portal_up=False)
    body = _loads(_run(app.context_recall("missing")))
    assert body["verdict"] == "invalid_argument"
    assert cluster.connects == 0
    latest = _loads(_run(app.context_latest("missing")))
    assert latest["verdict"] == "invalid_argument"
    assert cluster.connects == 0


def test_bad_recall_arguments_send_no_read(tmp_path):
    cluster, _backend, app = _make(tmp_path)
    handle = _run(_open(app))
    before = dict(cluster.read_calls)
    other = encode_cursor("other", 1, False, 0, 0, 2, "bounded")
    foreign = encode_at("other", 5, 1, 0)

    async def scenario():
        return [
            _loads(await app.context_recall(handle, since=5, start=foreign)),
            _loads(await app.context_recall(handle, cursor=other)),
            _loads(await app.context_recall(handle, until="not-a-time")),
            _loads(await app.context_recall(handle, max_events=0)),
            _loads(await app.context_recall(handle, since=10, until=10)),
            _loads(await app.context_latest(handle, n=0)),
            _loads(await app.context_latest(handle, before=foreign, until=3)),
            _loads(await app.context_latest(handle, view="wide")),
        ]

    bodies = _run(scenario())
    assert all(body["verdict"] == "invalid_argument" for body in bodies)
    assert cluster.read_calls == before


def test_empty_story_is_complete_up_to_the_frontier(tmp_path):
    cluster, _backend, app = _make(tmp_path)
    handle = _run(_open(app))
    body = _loads(_run(app.context_recall(handle)))
    assert body["events"] == []
    assert body["answer_complete"] is True
    assert body["has_more"] is False
    assert body["next_cursor"] is None
    assert body["holding_back"] == []
    assert cluster.frontier("chronolog", "notes") > 0
    assert _loads(_run(app.context_status()))["ingest_window_mode"] == "available"


def test_exact_page_boundaries(tmp_path):
    cluster, backend, app = _make(tmp_path)
    handle = _run(_open(app))
    for name in ("a", "b", "c", "d"):
        assert _write(backend, _record(name)).status == 0
    _seal(cluster)
    first = _loads(_run(app.context_recall(handle, max_events=2)))
    assert _texts(first) == ["a", "b"]
    assert first["answer_complete"] is False and first["has_more"] is True
    cursor = decode_cursor(first["next_cursor"], expected_story="chronolog/notes")
    assert cursor.has_id is True
    second = _loads(_run(app.context_recall(handle, cursor=first["next_cursor"])))
    assert _texts(second) == ["c", "d"]
    assert second["answer_complete"] is True
    assert second["has_more"] is False
    assert second["next_cursor"] is None
    assert _texts(first) + _texts(second) == ["a", "b", "c", "d"]


def test_start_beginning_reads_like_an_omitted_start(tmp_path):
    cluster, backend, app = _make(tmp_path)
    handle = _run(_open(app))
    for name in ("a", "b", "c", "d"):
        assert _write(backend, _record(name)).status == 0
    _seal(cluster)
    omitted = _loads(_run(app.context_recall(handle)))
    assert _loads(_run(app.context_recall(handle, start="beginning"))) == omitted
    assert _texts(omitted) == ["a", "b", "c", "d"]
    end = omitted["events"][3]["at"]
    first = _loads(_run(app.context_recall(handle, start="beginning", end=end, max_events=2)))
    second = _loads(_run(app.context_recall(handle, cursor=first["next_cursor"])))
    assert _texts(first) + _texts(second) == ["a", "b", "c"]


def test_only_start_takes_beginning_and_only_without_a_cursor_or_times(tmp_path):
    cluster, backend, app = _make(tmp_path)
    handle = _run(_open(app))
    for name in ("a", "b"):
        assert _write(backend, _record(name)).status == 0
    _seal(cluster)
    cursor = _loads(_run(app.context_recall(handle, max_events=1)))["next_cursor"]
    before = dict(cluster.read_calls)
    for arguments, said in (
            ({"end": "beginning"}, "end token"), ({"start": "Beginning"}, 'pass "beginning"'),
            ({"start": "beginning", "cursor": cursor}, "a cursor carries its range"),
            ({"start": "beginning", "since": "5"}, "since/until are exclusive of start")):
        body = _loads(_run(app.context_recall(handle, **arguments)))
        assert body["verdict"] == "invalid_argument" and said in body["message"], (arguments, body)
    assert cluster.read_calls == before


def test_same_nanosecond_events_cross_a_page_boundary(tmp_path):
    cluster, backend, app = _make(tmp_path)
    handle = _run(_open(app))
    writers = [backend]
    for _ in range(2):
        extra = FakeBackend(cluster)
        assert _run(extra.ensure_story("chronolog", "notes")) == 0
        assert _run(extra.acquire("chronolog", "notes")) == 0
        writers.append(extra)
    for index, writer in enumerate(writers):
        written = _run(writer.write("chronolog", "notes", _record(f"w{index}")))
        assert written.status == 0
        assert written.event_time == cluster.clock.now_ns()
    _seal(cluster)
    first = _loads(_run(app.context_recall(handle, max_events=2)))
    assert _texts(first) == ["w0", "w1"]
    second = _loads(_run(app.context_recall(handle, cursor=first["next_cursor"], max_events=2)))
    assert _texts(second) == ["w2"]
    assert second["answer_complete"] is True
    assert _texts(first) + _texts(second) == ["w0", "w1", "w2"]


def test_oversize_event_is_delivered_whole(tmp_path):
    _cluster, backend, app = _make(tmp_path)
    app.max_json_bytes = 1024
    handle = _run(_open(app))
    assert _write(backend, _record("x" * 4000)).status == 0
    assert _write(backend, _record("after")).status == 0
    _seal(backend.cluster)
    body = _loads(_run(app.context_recall(handle, max_json_bytes=1024)))
    assert _texts(body) == ["x" * 4000]
    assert body["json_overrun"] == "single event exceeds max_json_bytes"
    assert body["answer_complete"] is False and body["has_more"] is True
    rest = _loads(_run(app.context_recall(handle, cursor=body["next_cursor"], max_json_bytes=1024)))
    assert _texts(rest) == ["after"]


def test_receipt_time_round_trips_as_since_and_until(tmp_path):
    """A remember receipt's time is the decimal string since and until must accept as written."""
    cluster, _backend, app = _make(tmp_path)
    handle = _run(_open(app))
    stored = _loads(_run(app.context_remember(handle, "op-receipt", "alpha")))
    assert stored["stored"] == "durable"
    stamp = stored["receipt"]["time"]
    assert isinstance(stamp, str) and stamp.isdigit()
    _seal(cluster)
    page = _loads(_run(app.context_recall(handle, since=stamp, until=str(int(stamp) + 1))))
    assert _texts(page) == ["alpha"]
    assert page["answer_complete"] is True
    latest = _loads(_run(app.context_latest(handle, n=1, until=str(int(stamp) + 1))))
    assert _texts(latest) == ["alpha"]


def test_until_accepts_rfc3339_offsets_and_nanoseconds(tmp_path):
    cluster, backend, app = _make(tmp_path)
    handle = _run(_open(app))
    cluster.clock.set_ns(1_700_000_000 * NS)
    assert _write(backend, _record("early")).event_time == 1_700_000_000 * NS
    cluster.clock.set_ns(1_700_000_001 * NS + 500_000_000)
    assert _write(backend, _record("late")).event_time == 1_700_000_001 * NS + 500_000_000
    _seal(cluster)
    # 2023-11-14T22:13:21.5Z == 17:13:21.5-05:00, exclusive, so "late" is dropped.
    cut = _loads(_run(app.context_recall(
        handle, until="2023-11-14T17:13:21.500000000-05:00",
    )))
    assert _texts(cut) == ["early"]
    assert cut["answer_complete"] is True
    kept = _loads(_run(app.context_recall(
        handle, until="2023-11-14T22:13:21.500000001Z",
    )))
    assert _texts(kept) == ["early", "late"]
    assert kept["answer_complete"] is True


def test_stalled_tail_and_partial_replay_name_the_keeper(tmp_path):
    cluster, backend, app = _make(tmp_path, keepers=["keeper-1", "keeper-2"])
    handle = _run(_open(app))
    assert _write(backend, _record("kept")).status == 0
    _seal(cluster)
    end = cluster.clock.now_ns() + 60 * NS
    cluster.set_keeper("keeper-2", "no_answer")
    stalled = _loads(_run(app.context_recall(handle, until=str(end))))
    assert stalled["answer_complete"] is False
    assert {"keeper": "keeper-2", "reason": "no_answer"} in stalled["holding_back"]
    assert "keeper-2" in stalled["verdict"]
    cluster.set_keeper("keeper-2", "claim")
    _seal(cluster)
    cluster.truncate_next_replay(keep=0)
    partial = _loads(_run(app.context_recall(handle, until="now")))
    assert partial["answer_complete"] is False
    # A partial replay whose native hold is only claim is incomplete, without an invented keeper.
    assert all(item["reason"] != "truncated" for item in partial["holding_back"])


def test_omitted_end_stops_at_the_first_frontiers_and_keeps_that_range(tmp_path):
    cluster, backend, app = _make(tmp_path)
    handle = _run(_open(app))
    for name in ("a", "b", "c", "d"):
        assert _write(backend, _record(name)).status == 0
    _seal(cluster)
    pinned = cluster.frontier("chronolog", "notes")
    page = _loads(_run(app.context_recall(handle, max_events=2)))
    assert _texts(page) == ["a", "b"]
    cursor = decode_cursor(page["next_cursor"], expected_story="chronolog/notes")
    assert cursor.mode == "frontier"
    assert cursor.end == pinned
    whole = _loads(_run(app.context_recall(handle, max_events=10)))
    assert _texts(whole) == ["a", "b", "c", "d"]
    assert whole["answer_complete"] is True
    assert whole["holding_back"] == []
    cluster.clock.advance(30)
    assert _write(backend, _record("later")).status == 0
    _seal(cluster)
    assert cluster.frontier("chronolog", "notes") > pinned
    rest = _loads(_run(app.context_recall(handle, cursor=page["next_cursor"])))
    assert _texts(rest) == ["c", "d"]
    assert rest["answer_complete"] is True
    fresh = _loads(_run(app.context_recall(handle)))
    assert "later" in _texts(fresh)
    assert fresh["answer_complete"] is True


def test_frontier_zero_names_until_now_and_no_roster_json(tmp_path):
    cluster, _backend, app = _make(tmp_path)
    handle = _run(_open(app))
    assert _write(app.backend, _record("hidden")).status == 0
    _seal(cluster)
    cluster.drop_rosters()
    body = _loads(_run(app.context_recall(handle)))
    assert body["events"] == []
    assert body["answer_complete"] is False
    assert body["holding_back"] == [{"keeper": None, "reason": "no_roster"}]
    assert 'until="now"' in body["verdict"]
    assert all(item["reason"] != "claim" for item in body["holding_back"])


def test_until_now_repeats_events_above_the_frontier_without_skipping(tmp_path):
    cluster, backend, app = _make(tmp_path)
    handle = _run(_open(app))
    assert _write(backend, _record("sealed")).status == 0
    _seal(cluster)
    assert _write(backend, _record("high-1")).status == 0
    first_high = cluster.clock.now_ns()
    cluster.clock.advance(10)
    assert _write(backend, _record("high-2")).status == 0
    second_high = cluster.clock.now_ns()
    assert cluster.frontier("chronolog", "notes") < first_high
    page = _loads(_run(app.context_recall(handle, until="now")))
    assert _texts(page) == ["sealed", "high-1", "high-2"]
    assert page["answer_complete"] is False and page["has_more"] is True
    cursor = decode_cursor(page["next_cursor"], expected_story="chronolog/notes")
    assert cursor.mode == "now" and cursor.end is not None
    midpoint = first_high + (second_high - first_high) // 2
    _insert(cluster, Event(midpoint, backend.client_id, 50, _record("between").encode("utf-8")))
    again = _loads(_run(app.context_recall(handle, cursor=page["next_cursor"])))
    assert _texts(again) == ["high-1", "between", "high-2"]
    assert "sealed" not in _texts(again)
    assert again["answer_complete"] is False


def test_max_read_calls_stops_a_long_recall(tmp_path):
    cluster, backend, app = _make(tmp_path)
    handle = _run(_open(app))
    start = cluster.clock.now_ns()
    cluster.clock.set_ns(start)
    assert _write(backend, _record("archived-0")).status == 0
    cluster.clock.set_ns(start + 10 * NS)
    assert _write(backend, _record("archived-1")).status == 0
    _seal(cluster)
    cluster.archive("chronolog", "notes", cluster.frontier("chronolog", "notes"))
    assert _write(backend, _record("hot")).status == 0
    _seal(cluster)
    before = cluster.read_calls["tail"]
    short = _loads(_run(app.context_recall(handle, max_read_calls=1, max_events=10)))
    assert short["has_more"] is True
    assert short["answer_complete"] is False
    assert _texts(short) == ["archived-0", "archived-1"]
    assert cluster.read_calls["tail"] == before + 1
    full = _loads(_run(app.context_recall(handle, max_read_calls=4, max_events=10)))
    assert _texts(full) == ["archived-0", "archived-1", "hot"]
    assert full["answer_complete"] is True


def test_mode_off_returns_events_through_the_fallback(tmp_path):
    cluster, backend, app = _make(tmp_path)
    handle = _run(_open(app))
    reading = _run(_open(app, access="read_only"))
    assert _write(backend, _record("visible")).status == 0
    cluster.mode_off = True
    recalled = _loads(_run(app.context_recall(handle)))
    assert _texts(recalled) == ["visible"]
    assert recalled["answer_complete"] is False
    assert {"keeper": "keeper-1", "reason": "mode_off"} in recalled["holding_back"]
    assert cluster.read_calls["replay"] >= 1
    latest = _loads(_run(app.context_latest(reading, n=5)))
    assert _texts(latest) == ["visible"]
    assert latest["selection_complete"] is False
    assert latest["answer_complete"] is False
    assert cluster.read_calls["playback"] >= 1
    status = _loads(_run(app.context_status()))
    assert status["ingest_window_mode"] == "off"


def test_latest_crosses_the_playback_archive_boundary_once(tmp_path):
    cluster, backend, app = _make(tmp_path)
    handle = _run(_open(app))
    start = cluster.clock.now_ns()
    cluster.clock.set_ns(start)
    assert _write(backend, _record("old")).status == 0
    _seal(cluster)
    cluster.archive("chronolog", "notes", cluster.frontier("chronolog", "notes"))
    assert _write(backend, _record("new")).status == 0
    _seal(cluster)
    body = _loads(_run(app.context_latest(handle, n=10)))
    assert _texts(body) == ["old", "new"]
    assert len(body["events"]) == len({event["id"]["time"] + ":" + event["id"]["index"] for event in body["events"]})
    assert body["selection_complete"] is True
    assert body["as_of"]
    assert cluster.read_calls["playback"] >= 1
    assert cluster.read_calls["replay"] >= 1


def test_read_only_latest_uses_playback(tmp_path):
    cluster, _backend, app = _make(tmp_path)
    handle = _run(_open(app, access="read_only"))
    assert _write(app.backend, _record("one")).status == 0
    _seal(cluster)
    before = cluster.read_calls["playback"]
    body = _loads(_run(app.context_latest(handle, n=4)))
    assert _texts(body) == ["one"]
    assert cluster.read_calls["playback"] > before
    assert body["selection_complete"] is True
    assert cluster.holders("chronolog", "notes")


def test_read_failure_is_reported_and_the_hold_stays(tmp_path):
    cluster, backend, app = _make(tmp_path)
    handle = _run(_open(app))
    assert _write(backend, _record("kept")).status == 0
    _seal(cluster)
    cluster.read_statuses["tail"].append(CL_ERR_QUERY_TIMED_OUT)
    failed = _loads(_run(app.context_recall(handle)))
    assert failed["verdict"] == "timeout"
    assert failed["answer_complete"] is False
    assert failed["events"] == []
    assert backend.held()[("chronolog", "notes")] == 1
    recovered = _loads(_run(app.context_recall(handle)))
    assert _texts(recovered) == ["kept"]
    assert recovered["answer_complete"] is True


def test_capacity_retry_still_returns_the_page(tmp_path):
    cluster, backend, app = _make(tmp_path)
    handle = _run(_open(app))
    assert _write(backend, _record("kept")).status == 0
    _seal(cluster)
    cluster.read_statuses["tail"].append(CL_ERR_RPC_CAPACITY)
    before = cluster.read_calls["tail"]
    body = _loads(_run(app.context_recall(handle)))
    assert _texts(body) == ["kept"]
    assert body["answer_complete"] is True
    assert cluster.read_calls["tail"] == before + 2


def test_timeout_stops_before_a_second_read(tmp_path):
    cluster, backend, app = _make(tmp_path)
    handle = _run(_open(app))
    start = cluster.clock.now_ns()
    cluster.clock.set_ns(start)
    assert _write(backend, _record("archived")).status == 0
    _seal(cluster)
    cluster.archive("chronolog", "notes", cluster.frontier("chronolog", "notes"))
    assert _write(backend, _record("hot")).status == 0
    _seal(cluster)
    app.timeout_s = 0.05
    original = cluster.tail
    calls = {"n": 0}
    entered = threading.Event()
    release = threading.Event()
    finished = threading.Event()

    def slow(client_id, chronicle, story, after, max_events, predicate):
        calls["n"] += 1
        if calls["n"] == 1:
            entered.set()
            assert release.wait(5)
            finished.set()
        return original(client_id, chronicle, story, after, max_events, predicate)

    cluster.tail = slow

    async def scenario():
        try:
            raw = await app.context_recall(handle, max_events=10, max_read_calls=4)
            returned_early = not finished.is_set()
        finally:
            release.set()
        await asyncio.to_thread(finished.wait, 5)
        return raw, returned_early

    raw, returned_early = _run(scenario())
    body = _loads(raw)
    assert entered.is_set()
    assert returned_early is True
    assert calls["n"] == 1
    assert body["events"] == []
    assert body["answer_complete"] is False
    assert body["verdict"] == "timeout"
    assert backend.held()[("chronolog", "notes")] == 1
    assert finished.is_set()


def test_cancelled_recall_keeps_the_acquisition(tmp_path):
    cluster, backend, app = _make(tmp_path)
    handle = _run(_open(app))
    assert _write(backend, _record("kept")).status == 0
    _seal(cluster)
    entered = threading.Event()
    release = threading.Event()
    original = cluster.tail

    def blocked(client_id, chronicle, story, after, max_events, predicate):
        entered.set()
        assert release.wait(5)
        return original(client_id, chronicle, story, after, max_events, predicate)

    cluster.tail = blocked

    async def scenario():
        task = asyncio.create_task(app.context_recall(handle))
        await asyncio.to_thread(entered.wait, 5)
        task.cancel()
        cancelled = await asyncio.gather(task, return_exceptions=True)
        release.set()
        await asyncio.sleep(0.05)
        return cancelled

    cancelled = _run(scenario())
    assert isinstance(cancelled[0], asyncio.CancelledError)
    assert backend.held()[("chronolog", "notes")] == 1
    cluster.tail = original
    body = _loads(_run(app.context_recall(handle)))
    assert _texts(body) == ["kept"]
    assert body["answer_complete"] is True


def test_status_mode_is_unknown_before_any_read(tmp_path):
    _cluster, _backend, app = _make(tmp_path)
    # A read_write open seeds the frontier. read_only does not, so no read has been observed.
    _run(_open(app, access="read_only"))
    status = _loads(_run(app.context_status()))
    assert status["ingest_window_mode"] == "not yet known"


def test_unbound_recall_names_the_verdict(tmp_path):
    cluster, _backend, app = _make(tmp_path, portal_up=False)
    body = _loads(_run(app.context_recall("h-missing")))
    assert body["verdict"] == "invalid_argument"
    assert cluster.connects == 0


def _extra_writers(cluster, backend, count):
    writers = [backend]
    for _ in range(count - 1):
        extra = FakeBackend(cluster)
        assert _run(extra.ensure_story("chronolog", "notes")) == 0
        assert _run(extra.acquire("chronolog", "notes")) == 0
        writers.append(extra)
    return writers


def test_omitted_end_sample_keeps_a_hot_event_when_the_archive_is_unreadable(tmp_path):
    cluster, backend, app = _make(tmp_path)
    handle = _run(_open(app))
    cluster.clock.set_ns(cluster.clock.now_ns())
    assert _write(backend, _record("old")).status == 0
    _seal(cluster)
    cluster.archive("chronolog", "notes", cluster.frontier("chronolog", "notes"))
    assert _write(backend, _record("hot-1")).status == 0
    hot = cluster.clock.now_ns()
    cluster.clock.advance(5)
    assert _write(backend, _record("hot-2")).status == 0
    _seal(cluster)
    cluster.archive_unreadable = True
    page = _loads(_run(app.context_recall(handle, since=str(hot), max_events=1)))
    assert _texts(page) == ["hot-1"]
    cursor = decode_cursor(page["next_cursor"], expected_story="chronolog/notes")
    assert cursor.end is not None and cursor.end > hot
    rest = _loads(_run(app.context_recall(handle, cursor=page["next_cursor"])))
    assert _texts(rest) == ["hot-2"]


def test_one_read_pins_the_omitted_end_before_a_later_write(tmp_path):
    cluster, backend, app = _make(tmp_path)
    handle = _run(_open(app))
    assert _write(backend, _record("first")).status == 0
    assert _write(backend, _record("second")).status == 0
    _seal(cluster)
    page = _loads(_run(app.context_recall(handle, max_events=1, max_read_calls=1)))
    assert _texts(page) == ["first"]
    assert page["has_more"] is True
    cursor = decode_cursor(page["next_cursor"], expected_story="chronolog/notes")
    assert cursor.end is not None
    pinned = cursor.end
    cluster.clock.advance(30)
    assert _write(backend, _record("later")).status == 0
    _seal(cluster)
    rest = _loads(_run(app.context_recall(handle, cursor=page["next_cursor"], max_read_calls=4)))
    assert "later" not in _texts(rest)
    if rest["next_cursor"] is not None:
        assert decode_cursor(rest["next_cursor"], expected_story="chronolog/notes").end == pinned


def test_end_token_identity_survives_the_cursor(tmp_path):
    cluster, backend, app = _make(tmp_path)
    handle = _run(_open(app))
    writers = _extra_writers(cluster, backend, 5)
    for index, writer in enumerate(writers):
        written = _run(writer.write("chronolog", "notes", _record(f"e{index}")))
        assert written.status == 0
        assert written.event_time == cluster.clock.now_ns()
    _seal(cluster)
    full = _loads(_run(app.context_recall(handle, max_events=10)))
    assert _texts(full) == ["e0", "e1", "e2", "e3", "e4"]
    page = _loads(_run(app.context_recall(handle, end=full["events"][4]["at"], max_events=2)))
    assert _texts(page) == ["e0", "e1"]
    nxt = _loads(_run(app.context_recall(handle, cursor=page["next_cursor"], max_events=2)))
    assert _texts(nxt) == ["e2", "e3"]


def test_time_only_cursor_for_this_chronicle_still_reads(tmp_path):
    cluster, backend, app = _make(tmp_path)
    handle = _run(_open(app))
    assert _write(backend, _record("early")).status == 0
    early = cluster.clock.now_ns()
    cluster.clock.advance(5)
    assert _write(backend, _record("late")).status == 0
    _seal(cluster)
    cursor = encode_cursor("chronolog/notes", 0, False, 0, 0, early + 1, "bounded")
    body = _loads(_run(app.context_recall(handle, cursor=cursor)))
    assert _texts(body) == ["early"]
    assert body["answer_complete"] is True


def test_open_replay_starts_at_the_frontier(tmp_path):
    cluster, backend, app = _make(tmp_path)
    handle = _run(_open(app))
    assert _write(backend, _record("sealed")).status == 0
    _seal(cluster)
    assert _write(backend, _record("open")).status == 0
    page = _loads(_run(app.context_recall(handle, until="now", max_events=1)))
    assert _texts(page) == ["sealed"]
    nxt = _loads(_run(app.context_recall(handle, cursor=page["next_cursor"], max_events=1)))
    assert _texts(nxt) == ["open"]


def test_recall_is_not_complete_while_replay_rows_remain(tmp_path):
    cluster, backend, app = _make(tmp_path)
    handle = _run(_open(app))
    assert _write(backend, _record("sealed")).status == 0
    _seal(cluster)
    last = 0
    for name in ("a", "b", "c"):
        written = _write(backend, _record(name))
        assert written.status == 0
        last = written.event_time
    # Stamp advances by one nanosecond per write while the cluster clock stays put, so now+1
    # would exclude b and c. The exclusive end has to cover every event that is already in range.
    until = last + 1
    original = cluster.tail

    def advance_after(client_id, chronicle, story, after, max_events, predicate):
        result = original(client_id, chronicle, story, after, max_events, predicate)
        cluster.clock.advance(cluster.lag_s + 30)
        return result

    cluster.tail = advance_after
    page = _loads(_run(app.context_recall(handle, until=str(until), max_events=2)))
    assert page["answer_complete"] is False
    assert page["has_more"] is True
    assert page["next_cursor"] is not None
    assert len(page["events"]) == 2
    rest = _loads(_run(app.context_recall(handle, cursor=page["next_cursor"], max_events=2)))
    assert _texts(page) + _texts(rest) == ["sealed", "a", "b", "c"]


def test_mode_off_pages_same_timestamp_events_within_one_read(tmp_path):
    cluster, backend, app = _make(tmp_path)
    handle = _run(_open(app))
    writers = _extra_writers(cluster, backend, 3)
    for index, writer in enumerate(writers):
        written = _run(writer.write("chronolog", "notes", _record(f"m{index}")))
        assert written.status == 0
    cluster.mode_off = True
    page = _loads(_run(app.context_recall(handle, max_events=1, max_read_calls=1)))
    # The only read found the mode off. The cursor says so, and every later read is a replay.
    assert _texts(page) == []
    assert page["answer_complete"] is False and page["has_more"] is True
    first = _loads(_run(app.context_recall(handle, cursor=page["next_cursor"], max_events=1, max_read_calls=1)))
    assert _texts(first) == ["m0"]
    nxt = _loads(_run(app.context_recall(handle, cursor=first["next_cursor"], max_events=1, max_read_calls=1)))
    assert _texts(nxt) == ["m1"]
    assert nxt["has_more"] is True


def test_latest_keeps_replay_rows_when_mode_is_off(tmp_path):
    cluster, backend, app = _make(tmp_path)
    handle = _run(_open(app))
    assert _write(backend, _record("old")).status == 0
    _seal(cluster)
    cluster.archive("chronolog", "notes", cluster.frontier("chronolog", "notes"))
    assert _write(backend, _record("new")).status == 0
    _seal(cluster)
    cluster.mode_off = True
    body = _loads(_run(app.context_latest(handle, n=10)))
    assert _texts(body) == ["old", "new"]
    assert body["selection_complete"] is False
    short = _loads(_run(app.context_latest(handle, n=1, max_read_calls=1)))
    assert short["selection_complete"] is False
    assert short["answer_complete"] is False


def test_latest_does_not_finish_while_older_windows_are_unread(tmp_path):
    cluster, backend, app = _make(tmp_path)
    handle = _run(_open(app))
    assert _write(backend, _record("old")).status == 0
    _seal(cluster)
    cluster.archive("chronolog", "notes", cluster.frontier("chronolog", "notes"))
    assert _write(backend, _record("recent")).status == 0
    _seal(cluster)
    body = _loads(_run(app.context_latest(handle, n=2, max_read_calls=2)))
    assert _texts(body) == ["recent"]
    assert body["selection_complete"] is False
    assert body["has_more"] is True
    assert body["answer_complete"] is False


def test_recall_retry_does_not_use_a_newer_hold(tmp_path):
    cluster, backend, app = _make(tmp_path)
    handle = _run(_open(app))
    assert _write(backend, _record("kept")).status == 0
    _seal(cluster)
    cluster.read_statuses["tail"].append(CL_ERR_RPC_CAPACITY)
    paused = threading.Event()
    resume = threading.Event()
    original_sleep = backend._sleep

    async def pause_once(_delay: float) -> None:
        paused.set()
        await asyncio.to_thread(resume.wait, 5)

    backend._sleep = pause_once

    async def scenario():
        task = asyncio.create_task(app.context_recall(handle))
        assert await asyncio.to_thread(paused.wait, 5)
        closed = _loads(await app.context_close(handle))
        assert closed["verdict"] == "closed"
        other = await _open(app)
        after_reopen = cluster.read_calls["tail"]
        resume.set()
        body = _loads(await task)
        return body, other, after_reopen

    body, other, after_reopen = _run(scenario())
    assert body["verdict"] == "not_acquired"
    assert body["events"] == []
    assert cluster.read_calls["tail"] == after_reopen
    again = _loads(_run(app.context_recall(other)))
    assert _texts(again) == ["kept"]
    del original_sleep


def test_latest_and_recall_pass_the_session_hold_token(tmp_path):
    cluster, backend, app = _make(tmp_path)
    handle = _run(_open(app))
    hold = app._sessions[handle].hold_token
    assert _write(backend, _record("one")).status == 0
    _seal(cluster)
    seen: list[tuple[str, int | None]] = []
    original_tail = backend.tail
    original_replay = backend.replay
    original_playback = backend.playback

    async def watch_tail(*args, **kwargs):
        seen.append(("tail", kwargs.get("hold_token")))
        return await original_tail(*args, **kwargs)

    async def watch_replay(*args, **kwargs):
        seen.append(("replay", kwargs.get("hold_token")))
        return await original_replay(*args, **kwargs)

    async def watch_playback(*args, **kwargs):
        seen.append(("playback", kwargs.get("hold_token")))
        return await original_playback(*args, **kwargs)

    backend.tail = watch_tail
    backend.replay = watch_replay
    backend.playback = watch_playback
    recalled = _loads(_run(app.context_recall(handle, max_events=10)))
    latest = _loads(_run(app.context_latest(handle, n=4)))
    assert _texts(recalled) == ["one"]
    assert _texts(latest) == ["one"]
    assert seen
    assert {token for _kind, token in seen} == {hold}


def test_mode_off_hold_does_not_set_status_off(tmp_path):
    cluster, backend, app = _make(tmp_path)
    _run(_open(app))
    reader = _run(_open(app, access="read_only"))
    assert _write(backend, _record("visible")).status == 0
    cluster.mode_off = True
    body = _loads(_run(app.context_latest(reader, n=5)))
    assert _texts(body) == ["visible"]
    assert body["selection_complete"] is False
    assert body["answer_complete"] is False
    status = _loads(_run(app.context_status()))
    assert status["ingest_window_mode"] == "available"


def test_tokens_are_bound_to_the_chronicle_and_story(tmp_path):
    cluster, backend, app = _make(tmp_path)
    handle = _run(_open(app))
    other = _loads(_run(app.context_open(ref_token=encode_ref("other", "notes"), create=True)))
    assert other["verdict"] == "open"
    other_handle = other["session_handle"]
    assert _write(backend, _record("kept")).status == 0
    assert _write(backend, _record("next")).status == 0
    _seal(cluster)
    page = _loads(_run(app.context_recall(handle, max_events=1)))
    assert _texts(page) == ["kept"]
    before = cluster.read_calls["tail"]
    foreign = _loads(_run(app.context_recall(other_handle, cursor=page["next_cursor"])))
    assert foreign["verdict"] == "invalid_argument"
    foreign_at = _loads(_run(app.context_recall(other_handle, start=page["events"][0]["at"])))
    assert foreign_at["verdict"] == "invalid_argument"
    assert cluster.read_calls["tail"] == before


# The paging and delivery rules


def _reads(cluster: FakeCluster) -> int:
    return sum(cluster.read_calls.values())


def _walk(app, cluster, handle, *, max_read_calls, max_events, **first) -> list[dict]:
    """Every page of one recall. No call may send more reads than its budget."""
    pages: list[dict] = []
    arguments = dict(first)
    for _ in range(30):
        before = _reads(cluster)
        page = _loads(_run(app.context_recall(
            handle, max_read_calls=max_read_calls, max_events=max_events, **arguments)))
        assert 0 < _reads(cluster) - before <= max_read_calls
        assert len(page["events"]) <= max_events
        pages.append(page)
        if page["next_cursor"] is None:
            return pages
        arguments = {"cursor": page["next_cursor"]}
    raise AssertionError("the recall did not end")


def _all_texts(pages: list[dict]) -> list[str]:
    return [text for page in pages for text in _texts(page)]


def _same_time_events(cluster, backend, count: int) -> None:
    for index, writer in enumerate(_extra_writers(cluster, backend, count)):
        written = _run(writer.write("chronolog", "notes", _record(f"e{index}")))
        assert written.status == 0 and written.event_time == cluster.clock.now_ns()


def _pause(target, name):
    """Run ``target.name`` and hold its result back until ``resume`` is set."""
    done, resume = threading.Event(), threading.Event()
    original = getattr(target, name)

    def paused(*args, **kwargs):
        reply = original(*args, **kwargs)
        done.set()
        assert resume.wait(10)
        return reply

    setattr(target, name, paused)
    return done, resume


@pytest.mark.parametrize("tool, native", [("context_recall", "tail"), ("context_latest", "playback")])
def test_result_is_not_delivered_to_a_session_that_closed(tmp_path, tool, native):
    cluster, backend, app = _make(tmp_path)
    handle = _run(_open(app))
    other = _run(_open(app, agent="other"))
    assert _write(backend, _record("kept")).status == 0
    _seal(cluster)
    original = getattr(cluster, native)
    done, resume = _pause(cluster, native)

    async def scenario():
        task = asyncio.create_task(getattr(app, tool)(handle))
        assert await asyncio.to_thread(done.wait, 5)
        assert _loads(await app.context_close(handle))["verdict"] == "closed"
        resume.set()
        return _loads(await task)

    body = _run(scenario())
    assert backend.held()[("chronolog", "notes")] == 1
    assert body["verdict"] == "not_acquired"
    assert body["events"] == []
    assert body["answer_complete"] is False and body["next_cursor"] is None
    setattr(cluster, native, original)
    assert _texts(_loads(_run(getattr(app, tool)(other)))) == ["kept"]


def test_result_is_not_delivered_while_the_close_is_still_running(tmp_path):
    cluster, backend, app = _make(tmp_path)
    handle = _run(_open(app))
    assert _write(backend, _record("kept")).status == 0
    _seal(cluster)
    done, resume = _pause(cluster, "tail")

    async def scenario():
        task = asyncio.create_task(app.context_recall(handle))
        assert await asyncio.to_thread(done.wait, 5)
        cluster.gate_metadata()
        closing = asyncio.create_task(app.context_close(handle))
        for _ in range(500):
            if cluster.metadata_waiting:
                break
            await asyncio.sleep(0.01)
        assert cluster.metadata_waiting == 1
        resume.set()
        body = _loads(await task)
        cluster.open_metadata()
        return body, _loads(await closing)

    body, closed = _run(scenario())
    assert body["verdict"] == "not_acquired" and body["events"] == []
    assert closed["verdict"] == "closed"


def test_result_is_not_delivered_after_the_backend_closed(tmp_path):
    cluster, backend, app = _make(tmp_path)
    handle = _run(_open(app))
    assert _write(backend, _record("kept")).status == 0
    _seal(cluster)
    entered, release = threading.Event(), threading.Event()

    async def slow_cache(*_args, **_kwargs):
        entered.set()
        await asyncio.to_thread(release.wait, 10)

    app._remember.observe_frontier = slow_cache

    async def scenario():
        task = asyncio.create_task(app.context_recall(handle))
        assert await asyncio.to_thread(entered.wait, 5)
        await backend.close()
        release.set()
        return _loads(await task)

    body = _run(scenario())
    assert body["verdict"] == "unbound"
    assert "events" not in body


@pytest.mark.parametrize("tool", ["context_recall", "context_latest"])
def test_frontier_cache_write_does_not_outlast_the_timeout(tmp_path, tool):
    cluster, backend, app = _make(tmp_path)
    handle = _run(_open(app))
    assert _write(backend, _record("kept")).status == 0
    _seal(cluster)
    app.timeout_s = 0.3
    entered, release = threading.Event(), threading.Event()
    original = app.state.set_frontier

    def blocked(*args, **kwargs):
        entered.set()
        assert release.wait(10)
        return original(*args, **kwargs)

    app.state.set_frontier = blocked

    async def scenario():
        started = time.monotonic()
        try:
            raw = await asyncio.wait_for(getattr(app, tool)(handle), 5)
            return raw, time.monotonic() - started
        finally:
            release.set()

    raw, elapsed = _run(scenario())
    assert entered.is_set()
    assert elapsed < 3
    # The native reply had arrived, so it is not thrown away because the cache is slow.
    assert _texts(_loads(raw)) == ["kept"]


@pytest.mark.parametrize("budget", [1, 2, 32])
def test_omitted_end_is_the_frontier_of_the_first_page_at_every_budget(tmp_path, budget):
    cluster, backend, app = _make(tmp_path)
    handle = _run(_open(app))
    for name in ("a", "b", "c"):
        assert _write(backend, _record(name)).status == 0
    _seal(cluster)
    pinned = cluster.frontier("chronolog", "notes")
    replays = cluster.read_calls["replay"]
    page = _loads(_run(app.context_recall(handle, max_events=1, max_read_calls=budget)))
    assert _texts(page) == ["a"]
    assert page["answer_complete"] is False
    assert decode_cursor(page["next_cursor"]).end == pinned
    cluster.clock.advance(30)
    assert _write(backend, _record("later")).status == 0
    _seal(cluster)
    rest = _walk(app, cluster, handle, max_read_calls=budget, max_events=1, cursor=page["next_cursor"])
    assert _all_texts(rest) == ["b", "c"]
    assert rest[-1]["answer_complete"] is True
    # The frontier is asked for with a tail. No replay scans the rest of the story for it.
    assert cluster.read_calls["replay"] == replays


def test_single_read_budget_pins_before_it_delivers_when_a_full_page_is_truncated(tmp_path, monkeypatch):
    monkeypatch.setattr(reads, "_MAX_PAGE_EVENTS", 2)
    cluster, backend, app = _make(tmp_path)
    handle = _run(_open(app))
    for name in ("a", "b", "c", "d"):
        assert _write(backend, _record(name)).status == 0
    _seal(cluster)
    pages = _walk(app, cluster, handle, max_read_calls=1, max_events=1)
    assert _all_texts(pages) == ["a", "b", "c", "d"]
    assert pages[-1]["answer_complete"] is True
    for page in pages[:-1]:
        assert page["answer_complete"] is False and page["has_more"] is True
        if page["events"]:
            assert decode_cursor(page["next_cursor"]).end == cluster.frontier("chronolog", "notes")


def test_cursor_without_an_end_is_pinned_and_read_in_one_call(tmp_path):
    cluster, backend, app = _make(tmp_path)
    handle = _run(_open(app))
    for name in ("a", "b"):
        assert _write(backend, _record(name)).status == 0
    _seal(cluster)
    cursor = encode_cursor("chronolog/notes", 0)
    page = _loads(_run(app.context_recall(handle, cursor=cursor, max_read_calls=2)))
    assert _texts(page) == ["a", "b"]
    assert page["answer_complete"] is True


def test_frontier_that_cannot_be_pinned_delivers_nothing(tmp_path):
    cluster, backend, app = _make(tmp_path, keepers=["keeper-1", "keeper-2"])
    handle = _run(_open(app))
    for name in ("a", "b", "c", "d"):
        assert _write(backend, _record(name)).status == 0
    _seal(cluster)
    original = cluster.tail

    def fail_after(*args):
        reply = original(*args)
        cluster.set_keeper("keeper-2", "no_answer")
        return reply

    cluster.tail = fail_after
    body = _loads(_run(app.context_recall(handle, max_events=1)))
    assert body["events"] == []
    assert body["answer_complete"] is False
    assert {"keeper": "keeper-2", "reason": "no_answer"} in body["holding_back"]


@pytest.mark.parametrize("mode_off", [False, True])
@pytest.mark.parametrize("max_events", [1, 10])
def test_exclusive_end_token_is_applied_by_identity(tmp_path, mode_off, max_events):
    cluster, backend, app = _make(tmp_path)
    handle = _run(_open(app))
    _same_time_events(cluster, backend, 3)
    _seal(cluster)
    end = _loads(_run(app.context_recall(handle)))["events"][2]["at"]
    cluster.mode_off = mode_off
    pages = _walk(app, cluster, handle, max_read_calls=2, max_events=max_events, end=end)
    assert _all_texts(pages) == ["e0", "e1"]
    assert pages[-1]["answer_complete"] is (not mode_off)


def test_exclusive_end_token_above_the_frontier_is_applied_by_identity(tmp_path):
    cluster, backend, app = _make(tmp_path)
    handle = _run(_open(app))
    _same_time_events(cluster, backend, 3)
    newest = _loads(_run(app.context_latest(handle)))
    assert _texts(newest) == ["e0", "e1", "e2"]
    end = newest["events"][2]["at"]
    page = _loads(_run(app.context_recall(handle, end=end)))
    assert _texts(page) == ["e0", "e1"]
    assert page["answer_complete"] is False
    _seal(cluster)
    final = _loads(_run(app.context_recall(handle, end=end)))
    assert _texts(final) == ["e0", "e1"]
    assert final["answer_complete"] is True


@pytest.mark.parametrize("budget", [1, 2, 3])
@pytest.mark.parametrize("mode_off", [False, True])
def test_start_token_identity_survives_the_cursor(tmp_path, budget, mode_off):
    cluster, backend, app = _make(tmp_path)
    handle = _run(_open(app))
    _same_time_events(cluster, backend, 5)
    _seal(cluster)
    start = _loads(_run(app.context_recall(handle)))["events"][3]["at"]
    cluster.mode_off = mode_off
    pages = _walk(app, cluster, handle, max_read_calls=budget, max_events=1, start=start)
    assert _all_texts(pages) == ["e3", "e4"]


def test_position_before_an_event_covers_every_identity():
    for event in (Event(5, 7, 3, b""), Event(5, 7, 0, b""), Event(5, 0, 0, b"")):
        before = reads._just_before(event)
        assert before.checked().key() < event.key()
        assert before.time == 5
    assert reads._just_before(Event(5, 7, 0, b"")).key() == (5, 1, 6, (1 << 32) - 1)


@pytest.mark.parametrize("budget", [1, 2])
def test_mode_off_counts_the_tail_that_finds_it(tmp_path, budget):
    cluster, backend, app = _make(tmp_path)
    handle = _run(_open(app))
    for name in ("a", "b", "c"):
        assert _write(backend, _record(name)).status == 0
    cluster.mode_off = True
    pages = _walk(app, cluster, handle, max_read_calls=budget, max_events=1)
    assert _all_texts(pages) == ["a", "b", "c"]
    assert all(page["answer_complete"] is False for page in pages)
    assert cluster.read_calls["tail"] == 2  # the open's seed and one discovery


def test_mode_off_found_after_a_first_tail_keeps_its_events(tmp_path):
    cluster, backend, app = _make(tmp_path)
    handle = _run(_open(app))
    assert _write(backend, _record("archived")).status == 0
    _seal(cluster)
    cluster.archive("chronolog", "notes", cluster.frontier("chronolog", "notes"))
    for name in ("hot-1", "hot-2"):
        assert _write(backend, _record(name)).status == 0
    _seal(cluster)
    original = cluster.tail

    def then_off(*args):
        reply = original(*args)
        cluster.mode_off = True
        return reply

    cluster.tail = then_off
    body = _loads(_run(app.context_recall(handle, until=str(cluster.clock.now_ns()))))
    assert _texts(body) == ["archived", "hot-1", "hot-2"]
    assert body["answer_complete"] is False


def test_reconciled_event_token_is_accepted_by_recall_and_latest(tmp_path):
    cluster, _backend, app = _make(tmp_path)
    handle = _run(_open(app))

    async def scenario():
        cluster.script_write(CL_ERR_DURABILITY_UNKNOWN, lands_after_s=0)
        unknown = _loads(await app.context_remember(handle, "op-1", "landed"))
        assert unknown["outcome"] == "UNKNOWN"
        cluster.clock.advance(1)
        assert _loads(await app.context_remember(handle, "op-2", "next"))["stored"] == "durable"
        _seal(cluster)
        report = _loads(await app.context_reconcile(handle, ["op-1"]))["operations"][0]
        assert report["outcome"] == "LANDED"
        recalled = _loads(await app.context_recall(handle, start=report["at"], view="full"))
        before = _loads(await app.context_latest(handle, before=report["at"]))
        return report, recalled, before

    report, recalled, before = _run(scenario())
    assert _texts(recalled) == ["landed", "next"]
    assert recalled["events"][0]["at"] == report["at"]
    assert recalled["events"][0]["follow_token"] == report["landed"]
    assert report["event_id"]["story"] == "notes"
    assert before["verdict"] == "ok" and before["events"] == []


def test_latest_playback_alone_is_never_complete(tmp_path):
    cluster, backend, app = _make(tmp_path, keepers=["keeper-1", "keeper-2"])
    handle = _run(_open(app))
    for name in ("a", "b"):
        assert _write(backend, _record(name)).status == 0
    assert _loads(_run(app.context_status()))["ingest_window_mode"] == "available"
    before = dict(cluster.read_calls)
    body = _loads(_run(app.context_latest(handle, n=1, max_read_calls=1)))
    assert cluster.read_calls == {**before, "playback": before["playback"] + 1}
    assert _texts(body) == ["b"]
    # Playback alone never makes selection_complete true.
    assert body["selection_complete"] is False and body["answer_complete"] is False
    assert body["has_more"] is True
    short = _loads(_run(app.context_latest(handle, n=3, max_read_calls=1)))
    assert short["selection_complete"] is False and short["has_more"] is True
    cluster.set_keeper("keeper-1", "no_answer")
    partial = _loads(_run(app.context_latest(handle, n=1, max_read_calls=1)))
    assert partial["selection_complete"] is False


def test_latest_is_not_complete_when_its_replay_adds_a_newer_event(tmp_path):
    cluster, backend, app = _make(tmp_path)
    handle = _run(_open(app))
    first = _write(backend, _record("a")).event_time
    original = cluster.playback

    def then_a_write(*args):
        reply = original(*args)
        # Playback has not seen this one, and the frontier has not reached it.
        _insert(cluster, Event(first + 5, backend.client_id, 50, _record("newer").encode("utf-8")))
        return reply

    cluster.playback = then_a_write
    body = _loads(_run(app.context_latest(handle, n=1, until=str(first + NS))))
    assert _texts(body) == ["newer"]
    assert body["selection_complete"] is False


def test_latest_is_complete_only_once_a_replay_covers_sealed_events(tmp_path):
    cluster, backend, app = _make(tmp_path)
    reader = _run(_open(app, access="read_only"))
    assert _write(backend, _record("only")).status == 0
    body = _loads(_run(app.context_latest(reader, n=1, max_read_calls=1)))
    assert _texts(body) == ["only"]
    assert body["selection_complete"] is False
    # Unsealed events above complete_through are never selection_complete, even with a replay.
    unsealed = _loads(_run(app.context_latest(
        reader, n=1, until=str(cluster.clock.now_ns() + NS), max_read_calls=2,
    )))
    assert _texts(unsealed) == ["only"]
    assert unsealed["selection_complete"] is False
    _seal(cluster)
    sealed = _loads(_run(app.context_latest(reader, n=1, until=str(cluster.clock.now_ns()), max_read_calls=2)))
    assert _texts(sealed) == ["only"]
    assert sealed["selection_complete"] is True
    cluster.mode_off = True
    off = _loads(_run(app.context_latest(reader, n=1)))
    assert off["selection_complete"] is False


def test_bounded_end_above_the_frontier_does_not_skip_a_late_event(tmp_path):
    cluster, backend, app = _make(tmp_path)
    handle = _run(_open(app))
    first = _write(backend, _record("high-1")).event_time
    cluster.clock.advance(10)
    last = _write(backend, _record("high-2")).event_time
    page = _loads(_run(app.context_recall(handle, until=str(last + 1))))
    assert _texts(page) == ["high-1", "high-2"]
    assert page["answer_complete"] is False
    _insert(cluster, Event(first + 5, backend.client_id, 50, _record("between").encode("utf-8")))
    _seal(cluster)
    again = _loads(_run(app.context_recall(handle, cursor=page["next_cursor"])))
    assert _texts(again) == ["high-1", "between", "high-2"]
    assert again["answer_complete"] is True


def test_json_trim_above_the_frontier_keeps_the_cursor_below_it(tmp_path):
    cluster, backend, app = _make(tmp_path)
    handle = _run(_open(app))
    assert _write(backend, _record("sealed")).status == 0
    _seal(cluster)
    last = 0
    for name in ("x", "y"):
        last = _write(backend, _record(name * 2000)).event_time
    page = _loads(_run(app.context_recall(handle, until=str(last + 1), max_json_bytes=3500)))
    assert [text[:6] for text in _texts(page)] == ["sealed", "xxxxxx"]
    again = _loads(_run(app.context_recall(handle, cursor=page["next_cursor"])))
    assert [text[0] for text in _texts(again)] == ["x", "y"]


def test_bounded_end_is_reached_while_newer_events_truncate_the_tail(tmp_path):
    cluster, backend, app = _make(tmp_path)
    handle = _run(_open(app))
    times = [_write(backend, _record(name)).event_time for name in ("a", "b", "c", "d", "e")]
    _seal(cluster)
    pages = _walk(app, cluster, handle, max_read_calls=32, max_events=2, until=str(times[2]))
    assert _all_texts(pages) == ["a", "b"]
    assert pages[-1]["answer_complete"] is True
    assert pages[-1]["holding_back"] == []


def test_until_now_reads_past_a_frontier_of_zero(tmp_path):
    cluster, backend, app = _make(tmp_path, keepers=["keeper-1", "keeper-2"])
    handle = _run(_open(app))
    for name in ("a", "b"):
        assert _write(backend, _record(name)).status == 0
    cluster.set_keeper("keeper-2", "no_answer")
    named = _loads(_run(app.context_recall(handle)))
    assert named["events"] == [] and 'until="now"' in named["verdict"]
    body = _loads(_run(app.context_recall(handle, until="now")))
    assert _texts(body) == ["a"]
    assert body["answer_complete"] is False
    assert {"keeper": "keeper-2", "reason": "no_answer"} in body["holding_back"]


# Round 4: the next step of a cursor, and the ingest window mode changing between pages


def _mode_off_first_page(tmp_path, names=("a", "b", "c")):
    """A recall of events 2 s apart whose first page was read while the mode was off."""
    cluster, backend, app = _make(tmp_path)
    handle = _run(_open(app))
    times = []
    for name in names:
        times.append(_write(backend, _record(name)).event_time)
        cluster.clock.advance(2)
    cluster.mode_off = True
    page = _loads(_run(app.context_recall(handle, until=str(times[-1] + 1), max_events=1)))
    assert _texts(page) == ["a"] and page["answer_complete"] is False
    return cluster, backend, app, handle, times, page["next_cursor"]


@pytest.mark.parametrize("budget", [1, 2, 32])
def test_mode_back_on_between_pages_resumes_the_frontier_rules(tmp_path, budget):
    cluster, backend, app, handle, times, cursor = _mode_off_first_page(tmp_path)
    cluster.mode_off = False
    page = _loads(_run(app.context_recall(handle, cursor=cursor, max_events=1, max_read_calls=budget)))
    assert _texts(page) == ["b"] and page["answer_complete"] is False
    # b is above the frontier, so it comes again, after a late event below it.
    _insert(cluster, Event(times[1] - 5, backend.client_id, 50, _record("late").encode("utf-8")))
    _seal(cluster)
    rest = _walk(app, cluster, handle, max_read_calls=budget, max_events=1, cursor=page["next_cursor"])
    assert _all_texts(rest) == ["late", "b", "c"]
    assert rest[-1]["answer_complete"] is True


def test_mode_back_on_and_range_sealed_before_the_resume_is_complete(tmp_path):
    cluster, _backend, app, handle, _times, cursor = _mode_off_first_page(tmp_path)
    cluster.mode_off = False
    _seal(cluster)
    last = _loads(_run(app.context_recall(handle, cursor=cursor)))
    assert _texts(last) == ["b", "c"]
    assert last["answer_complete"] is True and last["verdict"] == "ok"
    assert last["has_more"] is False and last["next_cursor"] is None


@pytest.mark.parametrize("budget", [1, 2])
def test_mode_off_between_pages_goes_on_with_replays(tmp_path, budget):
    cluster, backend, app = _make(tmp_path)
    handle = _run(_open(app))
    for name in ("a", "b", "c"):
        last = _write(backend, _record(name)).event_time
    _seal(cluster)
    page = _loads(_run(app.context_recall(handle, until=str(last + 1), max_events=1, max_read_calls=budget)))
    assert _texts(page) == ["a"]
    cluster.mode_off = True
    rest = _walk(app, cluster, handle, max_read_calls=budget, max_events=1, cursor=page["next_cursor"])
    assert _all_texts(rest) == ["b", "c"]
    assert all(item["answer_complete"] is False for item in rest)


@pytest.mark.parametrize("mode_off", [False, True])
def test_single_read_budget_reads_the_open_events_in_the_next_page(tmp_path, mode_off):
    cluster, backend, app = _make(tmp_path)
    handle = _run(_open(app))
    assert _write(backend, _record("sealed")).status == 0
    _seal(cluster)
    last = _write(backend, _record("open")).event_time
    first = _loads(_run(app.context_recall(handle, until="now", max_read_calls=1)))
    assert _texts(first) == ["sealed"] and first["has_more"] is True
    cluster.mode_off = mode_off  # the replay that is owed may find the mode off
    before = dict(cluster.read_calls)
    second = _loads(_run(app.context_recall(handle, cursor=first["next_cursor"], max_read_calls=1)))
    assert _texts(second) == ["open"] and second["answer_complete"] is False
    assert cluster.read_calls == {**before, "replay": before["replay"] + 1}
    assert second["has_more"] is (not mode_off)
    if mode_off:
        return
    # The open event comes again, and a range whose end has sealed finishes at this budget.
    third = _loads(_run(app.context_recall(handle, cursor=second["next_cursor"], max_read_calls=1)))
    fourth = _loads(_run(app.context_recall(handle, cursor=third["next_cursor"], max_read_calls=1)))
    assert _texts(third) + _texts(fourth) == ["open"]
    bounded = _loads(_run(app.context_recall(handle, until=str(last + 1), max_read_calls=1)))
    _seal(cluster)
    rest = _walk(app, cluster, handle, max_read_calls=1, max_events=5, cursor=bounded["next_cursor"])
    assert _all_texts(rest) == ["open"] and rest[-1]["answer_complete"] is True


def test_partial_mode_off_replay_does_not_end_the_range(tmp_path, monkeypatch):
    monkeypatch.setattr(reads, "_REPLAY_KEEPER_CAP", 1)
    cluster, backend, app = _make(tmp_path)
    handle = _run(_open(app))
    for name in ("a", "b", "c"):
        assert _write(backend, _record(name)).status == 0
    cluster.mode_off = True
    cluster.truncate_next_replay(1)
    page = _loads(_run(app.context_recall(handle, max_events=5)))
    assert _texts(page) == ["a"]
    assert page["answer_complete"] is False and page["has_more"] is True
    assert "CL_ERR_PARTIAL_RESULT" in page["message"]
    rest = _walk(app, cluster, handle, max_read_calls=1, max_events=5, cursor=page["next_cursor"])
    assert _all_texts(rest) == ["b", "c"]


def test_mode_off_replay_with_a_missing_source_keeps_its_cursor(tmp_path):
    cluster, backend, app = _make(tmp_path)
    handle = _run(_open(app))
    assert _write(backend, _record("archived")).status == 0
    _seal(cluster)
    cluster.archive("chronolog", "notes", cluster.frontier("chronolog", "notes"))
    assert _write(backend, _record("hot")).status == 0
    cluster.mode_off = True
    cluster.archive_unreadable = True
    page = _loads(_run(app.context_recall(handle)))
    assert _texts(page) == ["hot"] and page["has_more"] is True
    assert {"keeper": None, "reason": "archive_unreadable"} in page["holding_back"]
    cluster.archive_unreadable = False
    rest = _walk(app, cluster, handle, max_read_calls=1, max_events=5, cursor=page["next_cursor"])
    assert _all_texts(rest) == ["archived", "hot"]


# Round 5: capped mode-off replays and frontier-filling tail pages


@pytest.mark.parametrize("other_keeper", ["newer", "same_timestamp", "none"])
def test_capped_mode_off_replay_does_not_advance_past_omitted_event(tmp_path, monkeypatch, other_keeper):
    cap = 3
    monkeypatch.setattr(reads, "_REPLAY_KEEPER_CAP", cap)
    cluster, _backend, app = _make(tmp_path, keepers=["keeper-1", "keeper-2"], replay_max_events=cap)
    handle = _run(_open(app))
    stamp = cluster.clock.now_ns()
    for index in range(cap + 1):
        _insert(cluster, Event(stamp, 10, index, _record(f"k1-{index}").encode("utf-8")), keeper="keeper-1")
    if other_keeper == "newer":
        _insert(cluster, Event(stamp + 10, 20, 0, _record("k2-newer").encode("utf-8")), keeper="keeper-2")
    elif other_keeper == "same_timestamp":
        _insert(cluster, Event(stamp, 20, 0, _record("k2-same").encode("utf-8")), keeper="keeper-2")
    cluster.mode_off = True

    first = _loads(_run(app.context_recall(handle, until=str(stamp + 100), max_events=2)))
    assert _texts(first) == ["k1-0", "k1-1"]
    assert first["has_more"] is True and first["answer_complete"] is False

    second = _loads(_run(app.context_recall(handle, cursor=first["next_cursor"], max_events=2)))
    assert _texts(second) == ["k1-2"]
    assert second["has_more"] is True and second["answer_complete"] is False
    cursor = decode_cursor(second["next_cursor"], expected_story="chronolog/notes")
    assert cursor.time == stamp and cursor.mode == "replay"

    # Every slot of keeper-1's cap at `stamp` is now filled by already-delivered events.
    blocked = _loads(_run(app.context_recall(handle, cursor=second["next_cursor"], max_events=2)))
    assert _texts(blocked) == []
    assert blocked["answer_complete"] is False
    assert blocked["has_more"] is False
    assert blocked["next_cursor"] is None
    assert blocked["cursor_cannot_advance"] is True
    assert blocked["blocked_timestamp"] == str(stamp)
    assert str(stamp) in blocked["verdict"]
    assert "cannot advance" in blocked["verdict"]
    assert "CL_ERR_PARTIAL_RESULT" in blocked["message"]


def test_capped_mode_off_replay_advances_across_timestamps_without_skipping(tmp_path, monkeypatch):
    cap = 3
    monkeypatch.setattr(reads, "_REPLAY_KEEPER_CAP", cap)
    cluster, _backend, app = _make(tmp_path, keepers=["keeper-1", "keeper-2"], replay_max_events=cap)
    handle = _run(_open(app))
    stamp = cluster.clock.now_ns()
    _insert(cluster, Event(stamp, 10, 0, _record("a0").encode("utf-8")), keeper="keeper-1")
    _insert(cluster, Event(stamp, 10, 1, _record("a1").encode("utf-8")), keeper="keeper-1")
    _insert(cluster, Event(stamp + 10, 10, 2, _record("b0").encode("utf-8")), keeper="keeper-1")
    _insert(cluster, Event(stamp + 10, 10, 3, _record("b1").encode("utf-8")), keeper="keeper-1")
    _insert(cluster, Event(stamp + 20, 20, 0, _record("z").encode("utf-8")), keeper="keeper-2")
    cluster.mode_off = True

    first = _loads(_run(app.context_recall(handle, until=str(stamp + 100), max_events=10)))
    assert _texts(first) == ["a0", "a1", "b0"]
    assert first["has_more"] is True and first["answer_complete"] is False
    assert decode_cursor(first["next_cursor"], expected_story="chronolog/notes").time == stamp + 10

    second = _loads(_run(app.context_recall(handle, cursor=first["next_cursor"], max_events=10)))
    assert _texts(second) == ["b1", "z"]
    assert second["has_more"] is False and second["next_cursor"] is None
    assert second["answer_complete"] is False


def test_capped_mode_off_replay_with_exclusive_end_before_cut_finishes_range(tmp_path, monkeypatch):
    cap = 3
    monkeypatch.setattr(reads, "_REPLAY_KEEPER_CAP", cap)
    cluster, _backend, app = _make(tmp_path, keepers=["keeper-1"], replay_max_events=cap)
    handle = _run(_open(app))
    stamp = cluster.clock.now_ns()
    for index in range(cap + 1):
        _insert(cluster, Event(stamp, 10, index, _record(f"e{index}").encode("utf-8")), keeper="keeper-1")
    end = encode_at("chronolog/notes", stamp, 10, 2)
    cluster.mode_off = True

    page = _loads(_run(app.context_recall(handle, end=end, max_events=10)))
    assert _texts(page) == ["e0", "e1"]
    assert page["has_more"] is False and page["next_cursor"] is None
    assert page["answer_complete"] is False
    assert "cursor_cannot_advance" not in page


def test_partial_mode_off_replay_below_cap_reports_cursor_cannot_advance(tmp_path, monkeypatch):
    monkeypatch.setattr(reads, "_REPLAY_KEEPER_CAP", 4)
    cluster, _backend, app = _make(tmp_path, keepers=["keeper-1", "keeper-2"])
    handle = _run(_open(app))
    stamp = cluster.clock.now_ns()
    _insert(cluster, Event(stamp + 10, 20, 0, _record("late").encode("utf-8")), keeper="keeper-2")
    cluster.mode_off = True
    cluster.truncate_next_replay(1)

    page = _loads(_run(app.context_recall(handle, since=str(stamp), until=str(stamp + 100), max_events=10)))
    assert _texts(page) == []
    assert page["has_more"] is False and page["next_cursor"] is None
    assert page["answer_complete"] is False
    assert page["cursor_cannot_advance"] is True
    assert page["blocked_timestamp"] == str(stamp)


def test_tail_filling_page_at_frontier_schedules_replay(tmp_path):
    cluster, backend, app = _make(tmp_path)
    handle = _run(_open(app))
    assert _write(backend, _record("sealed")).status == 0
    _seal(cluster)
    assert _write(backend, _record("open")).status == 0

    first = _loads(_run(app.context_recall(handle, until="now", max_events=1, max_read_calls=1)))
    assert _texts(first) == ["sealed"]
    assert first["has_more"] is True and first["answer_complete"] is False
    assert decode_cursor(first["next_cursor"], expected_story="chronolog/notes").mode == "replay"

    before = dict(cluster.read_calls)
    second = _loads(_run(app.context_recall(handle, cursor=first["next_cursor"], max_events=1, max_read_calls=1)))
    assert _texts(second) == ["open"]
    assert cluster.read_calls == {**before, "replay": before["replay"] + 1}


def test_json_trim_on_frontier_filling_tail_schedules_tail(tmp_path):
    cluster, backend, app = _make(tmp_path)
    handle = _run(_open(app))
    assert _write(backend, _record("a" * 2000)).status == 0
    assert _write(backend, _record("b" * 2000)).status == 0
    _seal(cluster)
    assert _write(backend, _record("open")).status == 0

    first = _loads(_run(app.context_recall(
        handle, until="now", max_events=2, max_read_calls=1, max_json_bytes=3000,
    )))
    assert [text[0] for text in _texts(first)] == ["a"]
    assert decode_cursor(first["next_cursor"], expected_story="chronolog/notes").mode == "now"

    before = dict(cluster.read_calls)
    second = _loads(_run(app.context_recall(
        handle, cursor=first["next_cursor"], max_events=1, max_read_calls=1, max_json_bytes=3000,
    )))
    assert [text[0] for text in _texts(second)] == ["b"]
    assert cluster.read_calls == {**before, "tail": before["tail"] + 1}
    assert decode_cursor(second["next_cursor"], expected_story="chronolog/notes").mode == "replay"

    before = dict(cluster.read_calls)
    third = _loads(_run(app.context_recall(
        handle, cursor=second["next_cursor"], max_events=2, max_read_calls=1, max_json_bytes=3000,
    )))
    assert _texts(third) == ["open"]
    assert cluster.read_calls == {**before, "replay": before["replay"] + 1}


# Round 6: context_latest completeness, live_tail_read playback, pinned end, and cleared holds


def test_latest_widens_past_playback_event_after_partial_playback(tmp_path):
    cluster, _backend, app = _make(tmp_path, keepers=["keeper-1", "keeper-2"])
    handle = _run(_open(app))
    stamp = cluster.clock.now_ns()
    _insert(cluster, Event(stamp, 10, 0, _record("older").encode("utf-8")), keeper="keeper-2")
    _insert(cluster, Event(stamp + 5 * NS, 10, 1, _record("newer").encode("utf-8")), keeper="keeper-1")
    cluster.clock.advance(120)
    end = cluster.clock.now_ns()
    original_playback = cluster.playback

    def drop_keeper_1_during_playback(*args):
        cluster.set_keeper("keeper-1", "no_answer")
        try:
            return original_playback(*args)
        finally:
            cluster.set_keeper("keeper-1", "claim")

    cluster.playback = drop_keeper_1_during_playback
    # First replay stays narrow (1 minute), so max_read_calls=2 stops short of T and stays incomplete.
    narrow = _loads(_run(app.context_latest(handle, n=1, until=str(end), max_read_calls=2)))
    assert _texts(narrow) == ["older"]
    assert narrow["selection_complete"] is False and narrow["answer_complete"] is False
    assert narrow["has_more"] is True

    # With 3 reads, the second replay jumps to T, finds T+5s, and completes cleanly.
    body = _loads(_run(app.context_latest(handle, n=1, until=str(end), max_read_calls=3)))
    assert _texts(body) == ["newer"]
    assert body["selection_complete"] is True and body["answer_complete"] is True
    assert body["verdict"] == "ok" and body["holding_back"] == []
    assert body["has_more"] is False

    # With n=2, partial playback has only 1 event (< n), so the 1-minute window stops short of T.
    short = _loads(_run(app.context_latest(handle, n=2, until=str(end), max_read_calls=2)))
    assert _texts(short) == ["older"]
    assert short["selection_complete"] is False and short["answer_complete"] is False
    assert short["has_more"] is True

    # With budget to widen past the 1-minute window, latest finds both events and completes cleanly.
    both = _loads(_run(app.context_latest(handle, n=2, until=str(end))))
    assert _texts(both) == ["older", "newer"]
    assert both["selection_complete"] is True and both["answer_complete"] is True
    assert both["verdict"] == "ok" and both["holding_back"] == []
    assert both["has_more"] is False


def test_latest_finds_newer_archived_event_and_never_completes_from_playback_alone(tmp_path):
    cluster, _backend, app = _make(tmp_path, keepers=["keeper-1", "keeper-2"])
    handle = _run(_open(app))
    stamp = cluster.clock.now_ns()
    older = Event(stamp, 10, 0, _record("older").encode("utf-8"))
    newer = Event(stamp + 5 * NS, 10, 1, _record("newer").encode("utf-8"))
    story = cluster._chronicles["chronolog"]["notes"]
    with cluster._lock:
        # keeper-2 still retains T in memory, while T+5s exists only in the archive (e.g. keeper-1 restarted).
        story.events[older.key()] = older
        story.owner[older.key()] = "keeper-2"
        story.events[newer.key()] = newer
        story.owner[newer.key()] = "keeper-1"
        story.archived.add(newer.key())
        story.files = [(stamp, stamp + 10 * NS)]
        story.boundary = stamp + 10 * NS
    cluster.clock.advance(120)
    end = cluster.clock.now_ns()

    one_read = _loads(_run(app.context_latest(handle, n=1, until=str(end), max_read_calls=1)))
    assert _texts(one_read) == ["older"]
    assert one_read["selection_complete"] is False and one_read["answer_complete"] is False
    assert one_read["has_more"] is True
    assert one_read["complete_through"] is None

    full = _loads(_run(app.context_latest(handle, n=1, until=str(end), max_read_calls=32)))
    assert _texts(full) == ["newer"]
    assert full["selection_complete"] is True and full["answer_complete"] is True
    assert full["verdict"] == "ok" and full["has_more"] is False


def test_latest_with_live_tail_read_off_does_not_claim_as_of_now_complete(tmp_path):
    cluster, backend, app = _make(tmp_path, live_tail_read=False)
    handle = _run(_open(app))
    assert _write(backend, _record("sealed")).status == 0
    _seal(cluster)
    frontier = cluster.frontier("chronolog", "notes")
    assert _write(backend, _record("open")).status == 0
    now = cluster.clock.now_ns()

    # Fake playback itself must omit open chunks when live_tail_read is false.
    played = _run(backend.playback("chronolog", "notes", 1))
    assert [reads.decode(e).data for e in played.events] == ["sealed"]

    one_read = _loads(_run(app.context_latest(handle, n=1, until=str(now), max_read_calls=1)))
    assert _texts(one_read) == ["sealed"]
    assert one_read["selection_complete"] is False and one_read["answer_complete"] is False
    assert one_read["complete_through"] is None

    two_reads = _loads(_run(app.context_latest(handle, n=1, until=str(now), max_read_calls=2)))
    assert _texts(two_reads) == ["sealed"]
    assert two_reads["selection_complete"] is True and two_reads["answer_complete"] is True
    assert two_reads["complete_through"] == str(frontier)
    assert two_reads["as_of"] == str(frontier)


@pytest.mark.parametrize("kind", ["since", "start", "unpinned_cursor"])
def test_omitted_end_with_start_or_since_above_frontier_reports_pinned_end(tmp_path, kind):
    cluster, backend, app = _make(tmp_path)
    handle = _run(_open(app))
    written = _write(backend, _record("fresh"))
    assert written.status == 0
    frontier = cluster.frontier("chronolog", "notes")
    assert written.event_time >= frontier > 0
    open_view = _loads(_run(app.context_recall(handle, until="now")))
    assert _texts(open_view) == ["fresh"]
    at_token = open_view["events"][0]["at"]

    if kind == "since":
        kwargs = {"since": str(written.event_time)}
    elif kind == "start":
        kwargs = {"start": at_token}
    else:
        kwargs = {"cursor": encode_cursor("chronolog/notes", written.event_time)}

    body = _loads(_run(app.context_recall(handle, **kwargs)))
    assert body["events"] == []
    assert body["answer_complete"] is False
    assert body["has_more"] is False and body["next_cursor"] is None
    assert body["pinned_end"] == str(frontier)
    assert 'until="now"' in body["verdict"]
    assert str(frontier) in body["verdict"]

    # Once sealed, the frontier passes the event and the same recall returns it with pinned_end.
    _seal(cluster)
    sealed_frontier = cluster.frontier("chronolog", "notes")
    after = _loads(_run(app.context_recall(handle, **kwargs)))
    assert _texts(after) == ["fresh"]
    assert after["answer_complete"] is True and after["verdict"] == "ok"
    assert after["pinned_end"] == str(sealed_frontier)


def test_full_omitted_end_page_clears_earlier_truncated_hold(tmp_path):
    cluster, backend, app = _make(tmp_path)
    handle = _run(_open(app))
    for name in ("a", "b", "c", "d"):
        assert _write(backend, _record(name)).status == 0
    _seal(cluster)
    frontier = cluster.frontier("chronolog", "notes")

    page = _loads(_run(app.context_recall(handle, max_events=2)))
    assert _texts(page) == ["a", "b"]
    assert page["has_more"] is True and page["answer_complete"] is False
    assert page["holding_back"] == []
    assert page["verdict"] == "incomplete"
    assert page["pinned_end"] == str(frontier)


# Round 7: preserve non-disproved holds, jump latest replay window to oldest chosen event


def test_omitted_end_frontier_probe_keeps_archive_unreadable_hold(tmp_path):
    cluster, backend, app = _make(tmp_path)
    handle = _run(_open(app))
    assert _write(backend, _record("archived")).status == 0
    _seal(cluster)
    cluster.archive("chronolog", "notes", cluster.frontier("chronolog", "notes"))
    for name in ("h0", "h1", "h2", "h3"):
        assert _write(backend, _record(name)).status == 0
    _seal(cluster)
    frontier = cluster.frontier("chronolog", "notes")
    cluster.archive_unreadable = True

    page = _loads(_run(app.context_recall(handle, max_events=2)))
    assert _texts(page) == []
    assert page["has_more"] is True and page["answer_complete"] is False
    assert page["holding_back"] == [{"keeper": None, "reason": "archive_unreadable"}]
    assert page["verdict"] == "incomplete: archive_unreadable"
    assert page["pinned_end"] == str(frontier)


@pytest.mark.parametrize("budget", [3, 32])
def test_latest_jumps_to_oldest_chosen_event_avoiding_truncation(tmp_path, budget):
    cluster, _backend, app = _make(tmp_path, replay_max_events=5)
    handle = _run(_open(app))
    stamp = cluster.clock.now_ns()
    for offset in range(9):
        _insert(cluster, Event(stamp + offset * NS, 10, offset, _record(f"e{offset}").encode("utf-8")))
    _insert(cluster, Event(stamp + 400 * NS, 10, 9, _record("e9").encode("utf-8")))
    cluster.clock.set_ns(stamp + 430 * NS)
    end = cluster.clock.now_ns()

    body = _loads(_run(app.context_latest(handle, n=2, until=str(end), max_read_calls=budget)))
    assert _texts(body) == ["e8", "e9"]
    assert body["selection_complete"] is True and body["answer_complete"] is True
    assert body["verdict"] == "ok" and body["holding_back"] == []
    assert body["has_more"] is False


def test_latest_jumps_to_old_playback_event_in_at_most_two_replays(tmp_path):
    cluster, backend, app = _make(tmp_path)
    handle = _run(_open(app))
    assert _write(backend, _record("old")).status == 0
    cluster.clock.advance(2 * 86400)
    end = cluster.clock.now_ns()
    replays_before = cluster.read_calls["replay"]

    body = _loads(_run(app.context_latest(handle, n=1, until=str(end))))
    assert _texts(body) == ["old"]
    assert body["selection_complete"] is True and body["answer_complete"] is True
    assert body["verdict"] == "ok" and body["has_more"] is False
    assert cluster.read_calls["replay"] - replays_before <= 2


# Round 8: narrow first replay after partial playback, scoped hold preservation


@pytest.mark.parametrize("budget", [3, 32])
def test_latest_first_replay_stays_narrow_after_partial_playback(tmp_path, budget):
    cluster, _backend, app = _make(tmp_path, keepers=["keeper-1", "keeper-2"], replay_max_events=5)
    handle = _run(_open(app))
    stamp = cluster.clock.now_ns()
    _insert(cluster, Event(stamp, 10, 0, _record("e0").encode("utf-8")), keeper="keeper-2")
    for idx in range(1, 10):
        _insert(cluster, Event(stamp + idx * 200 * NS, 20, idx, _record(f"e{idx}").encode("utf-8")), keeper="keeper-1")
    cluster.clock.set_ns(stamp + 1830 * NS)
    end = cluster.clock.now_ns()
    original_playback = cluster.playback

    def drop_keeper_1_during_playback(*args):
        cluster.set_keeper("keeper-1", "no_answer")
        try:
            return original_playback(*args)
        finally:
            cluster.set_keeper("keeper-1", "claim")

    cluster.playback = drop_keeper_1_during_playback
    replays_before = cluster.read_calls["replay"]
    body = _loads(_run(app.context_latest(handle, n=1, until=str(end), max_read_calls=budget)))
    assert _texts(body) == ["e9"]
    assert body["selection_complete"] is True and body["answer_complete"] is True
    assert body["verdict"] == "ok" and body["holding_back"] == []
    assert body["has_more"] is False
    assert cluster.read_calls["replay"] - replays_before == 1


def test_latest_second_replay_jumps_to_oldest_chosen_without_overshooting(tmp_path):
    cluster, _backend, app = _make(tmp_path, keepers=["keeper-1", "keeper-2"], replay_max_events=5)
    handle = _run(_open(app))
    stamp = cluster.clock.now_ns()
    for offset in range(9):
        _insert(cluster, Event(stamp + offset * NS, 10, offset, _record(f"e{offset}").encode("utf-8")),
                keeper="keeper-1")
    _insert(cluster, Event(stamp + 400 * NS, 20, 9, _record("e9").encode("utf-8")), keeper="keeper-2")
    cluster.clock.set_ns(stamp + 430 * NS)
    end = cluster.clock.now_ns()
    e8 = Event(stamp + 8 * NS, 10, 8, _record("e8").encode("utf-8"))
    from chronomcp.backend import CL_SUCCESS, PlaybackResult

    cluster.playback = lambda *_args: PlaybackResult(CL_SUCCESS, [e8])
    body = _loads(_run(app.context_latest(handle, n=2, until=str(end))))
    assert _texts(body) == ["e8", "e9"]
    assert body["selection_complete"] is True and body["answer_complete"] is True
    assert body["verdict"] == "ok" and body["holding_back"] == []
    assert body["has_more"] is False


@pytest.mark.parametrize("n, expected", [(1, ["r1"]), (2, ["r0", "r1"])])
def test_latest_dense_prefix_does_not_hide_recent_events_after_partial_playback(tmp_path, n, expected):
    cluster, _backend, app = _make(tmp_path, keepers=["keeper-1", "keeper-2"], replay_max_events=5)
    handle = _run(_open(app))
    stamp = cluster.clock.now_ns()
    _insert(cluster, Event(stamp, 10, 0, _record("old-0").encode("utf-8")), keeper="keeper-2")
    _insert(cluster, Event(stamp + NS, 10, 1, _record("old-1").encode("utf-8")), keeper="keeper-2")
    for idx in range(6):
        _insert(cluster, Event(stamp + (10 + idx) * NS, 20, idx, _record(f"d{idx}").encode("utf-8")),
                keeper="keeper-1")
    _insert(cluster, Event(stamp + 200 * NS, 20, 10, _record("r0").encode("utf-8")), keeper="keeper-1")
    _insert(cluster, Event(stamp + 205 * NS, 20, 11, _record("r1").encode("utf-8")), keeper="keeper-1")
    cluster.clock.set_ns(stamp + 230 * NS)
    end = cluster.clock.now_ns()
    original_playback = cluster.playback

    def drop_keeper_1_during_playback(*args):
        cluster.set_keeper("keeper-1", "no_answer")
        try:
            return original_playback(*args)
        finally:
            cluster.set_keeper("keeper-1", "claim")

    cluster.playback = drop_keeper_1_during_playback
    body = _loads(_run(app.context_latest(handle, n=n, until=str(end), max_read_calls=32)))
    assert _texts(body) == expected
    assert body["selection_complete"] is True and body["answer_complete"] is True
    assert body["verdict"] == "ok" and body["holding_back"] == []
    assert body["has_more"] is False


def test_latest_truncated_widened_replay_keeps_narrower_newer_events(tmp_path):
    cluster, _backend, app = _make(tmp_path, replay_max_events=5)
    handle = _run(_open(app))
    stamp = cluster.clock.now_ns()
    for idx in range(6):
        _insert(cluster, Event(stamp, 10, idx, _record(f"d{idx}").encode("utf-8")))
    _insert(cluster, Event(stamp + 400 * NS, 10, 10, _record("newest").encode("utf-8")))
    cluster.clock.set_ns(stamp + 430 * NS)
    cluster.playback_window_s = 1
    end = cluster.clock.now_ns()

    body = _loads(_run(app.context_latest(handle, n=2, until=str(end), max_read_calls=32)))
    assert _texts(body) == ["d4", "newest"]
    assert body["selection_complete"] is False and body["answer_complete"] is False
    assert body["has_more"] is False
    assert {"keeper": "keeper-1", "reason": "truncated"} in body["holding_back"]


def test_latest_clears_earlier_no_answer_hold_after_covering_replay(tmp_path):
    cluster, _backend, app = _make(tmp_path, keepers=["keeper-1", "keeper-2"])
    handle = _run(_open(app))
    stamp = cluster.clock.now_ns()
    _insert(cluster, Event(stamp, 10, 0, _record("old").encode("utf-8")), keeper="keeper-1")
    cluster.clock.set_ns(stamp + 120 * NS)
    _insert(cluster, Event(stamp + 120 * NS, 20, 1, _record("open").encode("utf-8")), keeper="keeper-2")
    end = stamp + 121 * NS
    cluster.playback_window_s = 1
    original_replay = cluster.replay
    calls = {"n": 0}

    def miss_keeper_1_on_first_replay(*args):
        calls["n"] += 1
        if calls["n"] == 1:
            cluster.set_keeper("keeper-1", "no_answer")
            try:
                return original_replay(*args)
            finally:
                cluster.set_keeper("keeper-1", "claim")
        return original_replay(*args)

    cluster.replay = miss_keeper_1_on_first_replay
    body = _loads(_run(app.context_latest(handle, n=2, until=str(end))))
    assert _texts(body) == ["old", "open"]
    assert body["selection_complete"] is False and body["answer_complete"] is False
    assert body["holding_back"] == []
    assert body["verdict"] == "incomplete"


def test_recall_clears_earlier_no_answer_hold_after_covering_replay(tmp_path):
    cluster, backend, app = _make(tmp_path, keepers=["keeper-1", "keeper-2"])
    handle = _run(_open(app))
    assert _write(backend, _record("open")).status == 0
    original_tail = cluster.tail

    def miss_keeper_2_on_tail(*args):
        cluster.set_keeper("keeper-2", "no_answer")
        try:
            return original_tail(*args)
        finally:
            cluster.set_keeper("keeper-2", "claim")

    cluster.tail = miss_keeper_2_on_tail
    body = _loads(_run(app.context_recall(handle, until="now")))
    assert _texts(body) == ["open"]
    assert body["answer_complete"] is False
    assert body["holding_back"] == []
    assert body["verdict"] == "incomplete"


# Round 9: has_more while narrowing a truncated window, bounded accepted set in latest


def test_latest_narrowing_truncated_window_reports_has_more_when_budget_runs_out(tmp_path):
    cluster, _backend, app = _make(tmp_path, replay_max_events=5)
    handle = _run(_open(app))
    stamp = cluster.clock.now_ns()
    for idx in range(15):
        _insert(cluster, Event(stamp + idx * NS, 10, idx, _record(f"e{idx}").encode("utf-8")))
    _insert(cluster, Event(stamp + 25 * NS, 10, 20, _record("later-0").encode("utf-8")))
    _insert(cluster, Event(stamp + 26 * NS, 10, 21, _record("later-1").encode("utf-8")))
    cluster.clock.set_ns(stamp + 60 * NS)
    end = stamp + 20 * NS

    short = _loads(_run(app.context_latest(handle, n=2, until=str(end), max_read_calls=2)))
    assert _texts(short) == ["e3", "e4"]
    assert short["selection_complete"] is False and short["answer_complete"] is False
    assert short["has_more"] is True
    assert {"keeper": "keeper-1", "reason": "truncated"} in short["holding_back"]

    mid = _loads(_run(app.context_latest(handle, n=2, until=str(end), max_read_calls=4)))
    assert _texts(mid) == ["e9", "e10"]
    assert mid["selection_complete"] is False and mid["answer_complete"] is False
    assert mid["has_more"] is True
    assert {"keeper": "keeper-1", "reason": "truncated"} in mid["holding_back"]

    full = _loads(_run(app.context_latest(handle, n=2, until=str(end), max_read_calls=32)))
    assert _texts(full) == ["e13", "e14"]
    assert full["selection_complete"] is True and full["answer_complete"] is True
    assert full["verdict"] == "ok" and full["holding_back"] == []
    assert full["has_more"] is False


def test_latest_chain_of_truncated_narrowings_keeps_accepted_bounded(tmp_path):
    live = [0]

    class _TrackedRecord(bytes):
        def __new__(cls, data: bytes):
            live[0] += 1
            return super().__new__(cls, data)

        def __del__(self):
            live[0] -= 1

    cluster, _backend, app = _make(tmp_path, replay_max_events=5)
    handle = _run(_open(app))
    stamp = cluster.clock.now_ns()
    for idx in range(30):
        _insert(cluster, Event(stamp + idx * NS, 10, idx, _record(f"e{idx}").encode("utf-8")))
    _insert(cluster, Event(stamp + 45 * NS, 10, 40, _record("later-0").encode("utf-8")))
    _insert(cluster, Event(stamp + 46 * NS, 10, 41, _record("later-1").encode("utf-8")))
    cluster.clock.set_ns(stamp + 80 * NS)
    end = stamp + 40 * NS

    original_replay = cluster.replay
    live_before_replay: list[int] = []
    window_starts: list[int] = []

    def tracking_replay(client_id, chronicle, story, start, stop, predicate):
        gc.collect()
        live_before_replay.append(live[0])
        window_starts.append(start)
        reply = original_replay(client_id, chronicle, story, start, stop, predicate)
        wrapped = [
            Event(event.time, event.client_id, event.index, _TrackedRecord(event.record))
            for event in reply.events
        ]
        return ReplayResult(reply.status, wrapped, reply.complete_through, reply.holding_back)

    cluster.replay = tracking_replay
    body = _loads(_run(app.context_latest(handle, n=2, until=str(end), max_read_calls=32)))
    assert _texts(body) == ["e28", "e29"]
    assert body["selection_complete"] is True and body["answer_complete"] is True
    assert body["verdict"] == "ok" and body["holding_back"] == []
    assert body["has_more"] is False
    assert len(window_starts) == 10
    assert all(earlier < later for earlier, later in zip(window_starts, window_starts[1:]))
    assert max(live_before_replay) <= 2
