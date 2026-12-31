"""context_follow and context_checkpoint on the fake backend."""
from __future__ import annotations

import asyncio
import errno
import json
import threading
import time

import pytest

from chronomcp.backend import (
    CL_ERR_FRONTIER_UNAVAILABLE,
    CL_ERR_NO_PLAYERS,
    CL_ERR_RPC_CAPACITY,
    CL_SUCCESS,
    Event,
    Position,
    TailResult,
)
from chronomcp.envelope import Memory, encode
from chronomcp.tokens import context_id, decode_follow, encode_follow
from tests.fake_backend import FakeBackend, FakeCluster, bind_fake


class Clock:
    def __init__(self, now: float = 0.0):
        self.now = now

    def __call__(self) -> float:
        return self.now


def _loads(raw: str) -> dict:
    body = json.loads(raw)
    assert list(body)[:4] == ["verdict", "answer_complete", "has_more", "next_cursor"]
    assert body["json_bytes"] == len(raw.encode("utf-8"))
    return body


def _run(coro):
    return asyncio.run(coro)


def _record(text: str) -> str:
    return encode(Memory(
        op="", kind="note", actor="self", content_type="text/plain", content=text, attributes={}, links=[],
    ))[0]


def _bind(cluster, tmp_path, *, identity="writer-a"):
    """A new server process on an existing deployment. The state lock must be free."""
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
    clock = Clock()

    async def sleep(seconds: float) -> None:
        clock.now += seconds
        await asyncio.sleep(0)

    app._follow_clock = clock
    app._follow_sleep = sleep
    return backend, app, clock


def _make(tmp_path, *, identity="writer-a", portal_up=True, **cluster_kwargs):
    cluster = FakeCluster(portal_up=portal_up, **cluster_kwargs)
    backend, app, clock = _bind(cluster, tmp_path, identity=identity)
    return cluster, backend, app, clock


def _texts(page: dict) -> list[str]:
    return [event["content"]["data"] for event in page["events"]]


def _page(body: dict, handle: str) -> dict:
    matches = [page for page in body["pages"] if page["session_handle"] == handle]
    assert len(matches) == 1
    return matches[0]


def _seal(cluster: FakeCluster) -> None:
    cluster.clock.advance(cluster.lag_s + 1)


def _write(backend, story: str, text: str):
    return _run(backend.write("chronolog", story, _record(text)))


async def _open(app, name="notes", **kwargs):
    body = _loads(await app.context_open(name=name, create=True, **kwargs))
    assert body["verdict"] == "open", body
    return body["session_handle"]


def test_unknown_session_does_not_connect(tmp_path):
    cluster, _backend, app, _clock = _make(tmp_path, portal_up=False)
    body = _loads(_run(app.context_follow([{"session_handle": "missing"}])))
    assert body["verdict"] == "invalid_argument"
    assert cluster.connects == 0


def test_bad_follow_arguments_send_no_tail(tmp_path):
    cluster, _backend, app, _clock = _make(tmp_path)
    handle = _run(_open(app))
    before = cluster.read_calls["tail"]
    foreign = encode_follow("chronolog/other", 1, False, 0, 0)

    async def scenario():
        return [
            _loads(await app.context_follow([])),
            _loads(await app.context_follow([{"session_handle": handle}], timeout_s=0)),
            _loads(await app.context_follow([{"session_handle": handle}], timeout_s=61)),
            _loads(await app.context_follow([{"session_handle": handle}], timeout_s=float("nan"))),
            _loads(await app.context_follow([{"session_handle": handle}], max_events=0)),
            _loads(await app.context_follow([{"session_handle": handle}], view="wide")),
            _loads(await app.context_follow([{"session_handle": handle, "from": foreign}])),
            _loads(await app.context_follow([{"session_handle": handle, "from": "later"}])),
            _loads(await app.context_follow([
                {"session_handle": handle}, {"session_handle": handle},
            ])),
        ]

    bodies = _run(scenario())
    assert all(body["verdict"] == "invalid_argument" for body in bodies)
    assert "another context" in bodies[6]["message"]
    assert cluster.read_calls["tail"] == before


@pytest.mark.parametrize("extra", ["next_follow_token", "story", "since"])
def test_an_unknown_subscription_field_is_refused(tmp_path, extra):
    """An agent that passes its token in the wrong field must not silently start at now."""
    cluster, _backend, app, _clock = _make(tmp_path)
    handle = _run(_open(app))
    before = cluster.read_calls["tail"]
    token = encode_follow("chronolog/notes", 1, False, 0, 0)
    body = _loads(_run(app.context_follow([{"session_handle": handle, extra: token}])))
    assert body["verdict"] == "invalid_argument"
    assert repr(extra) in body["message"]
    assert "pass a next_follow_token as from" in body["message"]
    assert cluster.read_calls["tail"] == before


def test_each_page_says_where_the_wait_began(tmp_path):
    cluster, backend, app, _clock = _make(tmp_path)
    notes, other, third = (_run(_open(app, name)) for name in ("notes", "other", "third"))
    assert _write(backend, "notes", "old").status == CL_SUCCESS
    _seal(cluster)
    now = cluster.frontier("chronolog", "notes")
    token = encode_follow("chronolog/third", 1234, False, 0, 0)
    body = _loads(_run(app.context_follow([
        {"session_handle": notes}, {"session_handle": other, "from": "beginning"},
        {"session_handle": third, "from": token},
    ], timeout_s=1)))
    assert body["idle"] is True
    assert _page(body, notes)["followed_from"] == str(now)
    assert _page(body, other)["followed_from"] == "0"
    assert _page(body, third)["followed_from"] == "1234"


def test_an_idle_wait_from_now_says_that_older_events_are_left_out(tmp_path):
    """An event stored between the last read and the follow is not reported, so the answer must say so."""
    cluster, backend, app, _clock = _make(tmp_path)
    handle = _run(_open(app))
    assert _write(backend, "notes", "missed").status == CL_SUCCESS
    _seal(cluster)
    idle = _loads(_run(app.context_follow([{"session_handle": handle}], timeout_s=1)))
    assert idle["idle"] is True
    assert "a time before followed_from" in idle["message"] and '"beginning"' in idle["message"]
    resumed = _loads(_run(app.context_follow(
        [{"session_handle": handle, "from": _page(idle, handle)["next_follow_token"]}], timeout_s=1,
    )))
    assert resumed["idle"] is True
    assert "message" not in resumed
    everything = _loads(_run(app.context_follow([{"session_handle": handle, "from": "beginning"}], timeout_s=1)))
    assert _texts(_page(everything, handle)) == ["missed"]
    assert "message" not in everything


def test_now_still_delivers_an_event_written_shortly_before_the_call(tmp_path):
    """now is the frontier, which trails the clock, so an event above it becomes final during the wait."""
    cluster, backend, app, clock = _make(tmp_path)
    handle = _run(_open(app))
    assert _write(backend, "notes", "old").status == CL_SUCCESS
    _seal(cluster)
    assert _write(backend, "notes", "recent").status == CL_SUCCESS
    called_at = cluster.clock.now_ns()

    async def sleep(seconds: float) -> None:
        clock.now += seconds
        cluster.clock.advance(seconds)
        await asyncio.sleep(0)

    app._follow_sleep = sleep
    body = _loads(_run(app.context_follow([{"session_handle": handle, "from": "now"}], timeout_s=60)))
    page = _page(body, handle)
    assert _texts(page) == ["recent"]
    assert int(page["followed_from"]) <= int(page["events"][0]["id"]["time"]) <= called_at


def test_idle_return_uses_the_shared_deadline(tmp_path):
    """No events: one deadline, the default 10 s, and no wall-clock wait."""
    cluster, _backend, app, clock = _make(tmp_path)
    handle = _run(_open(app))
    body = _loads(_run(app.context_follow([{"session_handle": handle, "from": "beginning"}])))
    assert body["answer_complete"] is False
    assert body["idle"] is True
    assert body["verdict"].startswith("idle")
    assert _texts(_page(body, handle)) == []
    token = decode_follow(_page(body, handle)["next_follow_token"], expected_story="chronolog/notes")
    # An empty TailStory still advances next to the frontier. There is no event to skip.
    assert token.has_id is False
    assert token.time == cluster.frontier("chronolog", "notes")
    assert clock.now == 10
    assert cluster.read_calls["tail"] > 0
    at_limit = _loads(_run(app.context_follow(
        [{"session_handle": handle, "from": "beginning"}], timeout_s=60,
    )))
    assert at_limit["idle"] is True
    assert clock.now == 70


def test_events_on_two_contexts_and_a_cut_page_resumes(tmp_path):
    cluster, backend, app, _clock = _make(tmp_path)
    notes = _run(_open(app, "notes"))
    other = _run(_open(app, "other"))
    assert _write(backend, "notes", "n1").status == CL_SUCCESS
    assert _write(backend, "notes", "n2").status == CL_SUCCESS
    assert _write(backend, "other", "o1").status == CL_SUCCESS
    _seal(cluster)
    body = _loads(_run(app.context_follow(
        [{"session_handle": notes, "from": "beginning"}, {"session_handle": other, "from": "beginning"}],
        max_events=1, timeout_s=10,
    )))
    assert body["answer_complete"] is False
    assert body["idle"] is False
    assert _texts(_page(body, notes)) == ["n1"]
    assert _texts(_page(body, other)) == ["o1"]
    token = _page(body, notes)["next_follow_token"]
    rest = _loads(_run(app.context_follow(
        [{"session_handle": notes, "from": token}], max_events=10, timeout_s=10,
    )))
    assert _texts(_page(rest, notes)) == ["n2"]
    assert "n1" not in _texts(_page(rest, notes))


def test_follow_token_survives_a_server_restart_without_loss_or_repeat(tmp_path):
    cluster, backend, app, _clock = _make(tmp_path)
    handle = _run(_open(app))
    assert _write(backend, "notes", "a").status == CL_SUCCESS
    assert _write(backend, "notes", "b").status == CL_SUCCESS
    _seal(cluster)
    first = _loads(_run(app.context_follow(
        [{"session_handle": handle, "from": "beginning"}], timeout_s=10,
    )))
    assert _texts(_page(first, handle)) == ["a", "b"]
    token = _page(first, handle)["next_follow_token"]
    assert _write(backend, "notes", "c").status == CL_SUCCESS
    _seal(cluster)
    app.state.close()
    _backend2, restarted, _clock2 = _bind(cluster, tmp_path)
    again = _run(_open(restarted))
    second = _loads(_run(restarted.context_follow(
        [{"session_handle": again, "from": token}], timeout_s=10,
    )))
    assert _texts(_page(second, again)) == ["c"]


def test_now_then_a_later_event_is_delivered_once(tmp_path):
    cluster, backend, app, _clock = _make(tmp_path)
    handle = _run(_open(app))
    assert _write(backend, "notes", "old").status == CL_SUCCESS
    _seal(cluster)
    idle = _loads(_run(app.context_follow(
        [{"session_handle": handle, "from": "now"}], timeout_s=1,
    )))
    assert _texts(_page(idle, handle)) == []
    token = decode_follow(_page(idle, handle)["next_follow_token"], expected_story="chronolog/notes")
    assert token.time == cluster.frontier("chronolog", "notes")
    assert _write(backend, "notes", "new").status == CL_SUCCESS
    _seal(cluster)
    body = _loads(_run(app.context_follow(
        [{"session_handle": handle, "from": _page(idle, handle)["next_follow_token"]}], timeout_s=10,
    )))
    assert _texts(_page(body, handle)) == ["new"]


def test_a_stall_returns_no_events_and_holding_back(tmp_path):
    cluster, backend, app, _clock = _make(tmp_path, keepers=["keeper-1", "keeper-2"])
    handle = _run(_open(app))
    assert _write(backend, "notes", "kept").status == CL_SUCCESS
    _seal(cluster)
    cluster.set_keeper("keeper-2", "no_answer")
    body = _loads(_run(app.context_follow(
        [{"session_handle": handle, "from": "beginning"}], timeout_s=1,
    )))
    assert _texts(_page(body, handle)) == []
    assert body["answer_complete"] is False
    assert {"keeper": "keeper-2", "reason": "no_answer"} in body["holding_back"]
    assert all(item["reason"] != "claim" for item in body["holding_back"])


def test_a_stalled_context_does_not_hold_back_events_on_another(tmp_path):
    cluster, backend, app, _clock = _make(tmp_path)
    notes = _run(_open(app, "notes"))
    assert _write(backend, "notes", "old").status == CL_SUCCESS
    _seal(cluster)
    parked = _loads(_run(app.context_follow(
        [{"session_handle": notes, "from": "now"}], timeout_s=1,
    )))
    token = _page(parked, notes)["next_follow_token"]
    other = _run(_open(app, "other"))
    assert _write(backend, "other", "bee").status == CL_SUCCESS
    _seal(cluster)
    # Freeze after bee is sealed, then write notes. The new story is in the snapshot, so its
    # event stays visible, and the notes event written after the freeze does not.
    cluster.freeze_keeper("keeper-1")
    assert _write(backend, "notes", "held").status == CL_SUCCESS
    body = _loads(_run(app.context_follow([
        {"session_handle": notes, "from": token},
        {"session_handle": other, "from": "beginning"},
    ], timeout_s=10)))
    assert _texts(_page(body, notes)) == []
    assert _texts(_page(body, other)) == ["bee"]
    cluster.unfreeze_keeper("keeper-1")
    _seal(cluster)
    released = _loads(_run(app.context_follow(
        [{"session_handle": notes, "from": token}], timeout_s=10,
    )))
    assert _texts(_page(released, notes)) == ["held"]


def test_mode_off_gives_frontier_unavailable(tmp_path):
    cluster, backend, app, _clock = _make(tmp_path)
    handle = _run(_open(app))
    assert _write(backend, "notes", "hidden").status == CL_SUCCESS
    _seal(cluster)
    cluster.mode_off = True
    body = _loads(_run(app.context_follow(
        [{"session_handle": handle, "from": "beginning"}], timeout_s=10,
    )))
    assert body["verdict"] == "frontier_unavailable"
    assert body["answer_complete"] is False
    assert _texts(_page(body, handle)) == []
    assert _loads(_run(app.context_status()))["ingest_window_mode"] == "off"


def test_empty_reply_below_the_frontier_is_polled_again_at_once(tmp_path):
    _cluster, backend, app, clock = _make(tmp_path)
    handle = _run(_open(app))
    seen: list[float] = []
    original = backend.tail

    async def scripted(chronicle, story, position, max_events, **kwargs):
        seen.append(clock.now)
        if len(seen) == 1:
            return TailResult(CL_SUCCESS, [], Position(10, True, 1, 0), 100, [])
        event = Event(20, 1, 0, _record("later").encode())
        return TailResult(CL_SUCCESS, [event], Position.after(event), 100, [])

    backend.tail = scripted
    body = _loads(_run(app.context_follow(
        [{"session_handle": handle, "from": "beginning"}], timeout_s=10,
    )))
    assert seen[0] == seen[1] == 0
    assert _texts(_page(body, handle)) == ["later"]
    backend.tail = original


def test_a_stall_near_the_deadline_lasts_at_most_timeout_plus_attempt(tmp_path, monkeypatch):
    """The tail that is in flight at the deadline finishes, and the call stops by attempt_s."""
    import chronomcp.follow as follow

    monkeypatch.setattr(follow, "ATTEMPT_S", 0.5)
    cluster, _backend, app, clock = _make(tmp_path)
    handle = _run(_open(app))
    entered, release = threading.Event(), threading.Event()
    starts: list[float] = []
    original = cluster.tail

    def stalled(client_id, chronicle, story, after, max_events, predicate):
        starts.append(clock.now)
        if clock.now >= 0.75:
            entered.set()
            assert release.wait(2)
        return original(client_id, chronicle, story, after, max_events, predicate)

    cluster.tail = stalled

    async def scenario():
        # Release the worker before the loop shuts down. asyncio.run joins that thread,
        # and release.wait would otherwise run out during shutdown.
        text = await app.context_follow(
            [{"session_handle": handle, "from": "beginning"}], timeout_s=1,
        )
        release.set()
        await asyncio.sleep(0)
        return text

    try:
        body = _loads(_run(scenario()))
    finally:
        release.set()
        cluster.tail = original
    assert entered.is_set()
    assert body["answer_complete"] is False
    assert _texts(_page(body, handle)) == []
    assert starts
    assert all(start < 1 for start in starts)
    assert clock.now > 1
    assert clock.now <= 1 + 0.5
    assert clock.now >= starts[-1] + 0.5


def test_result_is_not_delivered_to_a_session_that_closed(tmp_path):
    cluster, backend, app, _clock = _make(tmp_path)
    handle = _run(_open(app))
    other = _run(_open(app, agent="other"))
    assert _write(backend, "notes", "kept").status == CL_SUCCESS
    _seal(cluster)
    done, resume = threading.Event(), threading.Event()
    original = cluster.tail

    def paused(*args, **kwargs):
        reply = original(*args, **kwargs)
        done.set()
        assert resume.wait(5)
        return reply

    cluster.tail = paused

    async def scenario():
        task = asyncio.create_task(app.context_follow(
            [{"session_handle": handle, "from": "beginning"}], timeout_s=10,
        ))
        assert await asyncio.to_thread(done.wait, 5)
        assert _loads(await app.context_close(handle))["verdict"] == "closed"
        resume.set()
        return _loads(await task)

    try:
        body = _run(scenario())
    finally:
        resume.set()
        cluster.tail = original
    assert body["verdict"] == "not_acquired"
    assert body["events"] == []
    assert body["answer_complete"] is False
    kept = _loads(_run(app.context_follow(
        [{"session_handle": other, "from": "beginning"}], timeout_s=10,
    )))
    assert _texts(_page(kept, other)) == ["kept"]


def test_result_is_not_delivered_after_the_backend_closed(tmp_path):
    _cluster, backend, app, _clock = _make(tmp_path)
    handle = _run(_open(app))
    assert _write(backend, "notes", "kept").status == CL_SUCCESS
    _seal(backend.cluster)
    entered, release = asyncio.Event(), asyncio.Event()

    async def slow_cache(*_args, **_kwargs):
        entered.set()
        await release.wait()

    app.observe_frontier = slow_cache

    async def scenario():
        task = asyncio.create_task(app.context_follow(
            [{"session_handle": handle, "from": "beginning"}], timeout_s=10,
        ))
        assert await asyncio.wait_for(entered.wait(), 5)
        await backend.close()
        release.set()
        return _loads(await task)

    body = _run(scenario())
    assert body["verdict"] == "unbound"
    assert "events" not in body


def test_shared_json_budget_does_not_skip_the_event_it_could_not_fit(tmp_path):
    cluster, backend, app, _clock = _make(tmp_path)
    notes = _run(_open(app, "notes"))
    other = _run(_open(app, "other"))
    assert _write(backend, "notes", "x" * 4000).status == CL_SUCCESS
    assert _write(backend, "other", "small").status == CL_SUCCESS
    _seal(cluster)
    body = _loads(_run(app.context_follow(
        [{"session_handle": notes, "from": "beginning"}, {"session_handle": other, "from": "beginning"}],
        max_json_bytes=1024, timeout_s=10,
    )))
    assert _texts(_page(body, notes)) == ["x" * 4000]
    assert body["json_overrun"] == "single event exceeds max_json_bytes"
    assert _texts(_page(body, other)) == []
    origin = decode_follow(_page(body, other)["next_follow_token"], expected_story="chronolog/other")
    assert origin.time == 0 and origin.has_id is False
    rest = _loads(_run(app.context_follow(
        [{"session_handle": other, "from": _page(body, other)["next_follow_token"]}],
        max_json_bytes=4096, timeout_s=10,
    )))
    assert _texts(_page(rest, other)) == ["small"]


def test_checkpoint_resume_and_a_foreign_token(tmp_path):
    cluster, backend, app, _clock = _make(tmp_path)
    handle = _run(_open(app))
    reader = _run(_open(app, agent="reader", access="read_only"))
    assert _write(backend, "notes", "a").status == CL_SUCCESS
    _seal(cluster)
    followed = _loads(_run(app.context_follow(
        [{"session_handle": handle, "from": "beginning"}], timeout_s=10,
    )))
    token = _page(followed, handle)["next_follow_token"]
    foreign = encode_follow(context_id("chronolog", "other"), 1, False, 0, 0)
    refused = _loads(_run(app.context_checkpoint(handle, processed=[foreign])))
    assert refused["verdict"] == "invalid_argument"
    assert app.state.checkpoint(refused.get("checkpoint_id") or "") is None
    readonly = _loads(_run(app.context_checkpoint(reader, processed=[token])))
    assert readonly["stored"] == "none"
    assert readonly["checkpoint_id"] is None
    saved = _loads(_run(app.context_checkpoint(handle, processed=[token])))
    assert saved["stored"] == "durable"
    assert saved["answer_complete"] is True
    checkpoint_id = saved["checkpoint_id"]
    assert app.state.processed("self", "chronolog/notes")["token"] == token
    app.state.close()

    _backend2, resumed_app, _clock2 = _bind(cluster, tmp_path)
    named = _loads(_run(resumed_app.context_open(name="notes", checkpoint_id=checkpoint_id)))
    assert named["verdict"] == "open"
    assert named["processed"]["token"] == token
    wrong = _loads(_run(resumed_app.context_open(
        name="other", create=True, access="read_only", checkpoint_id=checkpoint_id,
    )))
    assert wrong["verdict"] == "not_found"
    resumed_app.state.close()

    backend2, resume_app, _clock3 = _bind(cluster, tmp_path)
    opened = _loads(_run(resume_app.context_open(name="notes", resume=True)))
    assert opened["processed"]["token"] == token
    assert _write(backend2, "notes", "b").status == CL_SUCCESS
    _seal(cluster)
    body = _loads(_run(resume_app.context_follow(
        [{"session_handle": opened["session_handle"], "from": opened["processed"]["token"]}],
        timeout_s=10,
    )))
    assert _texts(_page(body, opened["session_handle"])) == ["b"]


def test_fastmcp_registers_follow_and_checkpoint(tmp_path):
    pytest.importorskip("mcp")
    from chronomcp.server import build_mcp

    _cluster, _backend, app, _clock = _make(tmp_path)
    listed = _run(build_mcp(app).list_tools())
    names = {tool.name for tool in listed}
    assert {"context_follow", "context_checkpoint"} <= names


def test_one_cutoff_bounds_several_subscriptions_on_the_real_clock(tmp_path, monkeypatch):
    """Several from=now tails share one real deadline: one in-flight attempt, no second sleep, no later probe."""
    import chronomcp.follow as follow

    attempt_s = 0.25
    timeout_s = 0.02
    bound = timeout_s + attempt_s + 0.12
    monkeypatch.setattr(follow, "ATTEMPT_S", attempt_s)
    monkeypatch.setattr(follow, "POLL_S", 0.01)
    cluster, _backend, app, _clock = _make(tmp_path)
    app._follow_clock = time.monotonic
    app._follow_sleep = asyncio.sleep
    handles = [_run(_open(app, name)) for name in ("notes", "other", "third")]
    subs = [{"session_handle": handle, "from": "now"} for handle in handles]
    calls = {"n": 0}
    original = cluster.tail
    release = threading.Event()

    def stalled(*args, **kwargs):
        calls["n"] += 1
        assert release.wait(2)
        return original(*args, **kwargs)

    cluster.tail = stalled
    elapsed = {}

    async def stalled_follow():
        # Time the follow itself. asyncio.run joins the abandoned worker after it returns.
        started = time.monotonic()
        text = await app.context_follow(subs, timeout_s=timeout_s)
        elapsed["stalled"] = time.monotonic() - started
        release.set()
        return text

    try:
        body = _loads(_run(stalled_follow()))
    finally:
        release.set()
        cluster.tail = original
    assert body["answer_complete"] is False
    assert calls["n"] == 1
    assert elapsed["stalled"] <= bound

    calls["n"] = 0
    observed = {"n": 0}
    real_observe = app.observe_frontier

    async def slow_observe(*args, **kwargs):
        observed["n"] += 1
        await asyncio.sleep(0.50)
        return await real_observe(*args, **kwargs)

    def counting(*args, **kwargs):
        calls["n"] += 1
        return original(*args, **kwargs)

    app.observe_frontier = slow_observe
    cluster.tail = counting

    async def scenario():
        started = time.monotonic()
        text = await app.context_follow(subs, timeout_s=timeout_s)
        elapsed["cache"] = time.monotonic() - started
        return text

    try:
        _loads(_run(scenario()))
    finally:
        cluster.tail = original
        app.observe_frontier = real_observe
    assert calls["n"] < len(subs)
    assert observed["n"] < len(subs)
    assert elapsed["cache"] <= bound


def test_mode_off_keeps_a_later_token_at_its_input(tmp_path):
    cluster, _backend, app, _clock = _make(tmp_path)
    first = _run(_open(app, "notes"))
    second = _run(_open(app, "other"))
    token = encode_follow(context_id("chronolog", "other"), 123, False, 0, 0)
    cluster.mode_off = True
    body = _loads(_run(app.context_follow([
        {"session_handle": first, "from": "now"},
        {"session_handle": second, "from": token},
    ], timeout_s=10)))
    assert body["verdict"] == "frontier_unavailable"
    assert _texts(_page(body, second)) == []
    resumed = decode_follow(_page(body, second)["next_follow_token"])
    assert resumed.time == 123
    assert resumed.has_id is False


def test_a_session_closed_during_shaping_is_not_delivered(tmp_path, monkeypatch):
    import chronomcp.server as server_mod

    cluster, backend, app, _clock = _make(tmp_path)
    handle = _run(_open(app))
    assert _write(backend, "notes", "kept").status == CL_SUCCESS
    _seal(cluster)
    started, release = threading.Event(), threading.Event()
    original = server_mod.shape_follow

    def paused(gathered, dropped, budget, view):
        started.set()
        assert release.wait(5)
        return original(gathered, dropped, budget, view)

    monkeypatch.setattr(server_mod, "shape_follow", paused)

    def close_during_shape():
        assert started.wait(5)
        with app._lock:
            app._sessions[handle].closed = True
        release.set()

    thread = threading.Thread(target=close_during_shape)
    thread.start()
    try:
        body = _loads(_run(app.context_follow(
            [{"session_handle": handle, "from": "beginning"}], timeout_s=10,
        )))
    finally:
        release.set()
        thread.join(5)
    assert body["verdict"] == "not_acquired"
    assert body["events"] == []
    assert body["answer_complete"] is False


def test_checkpoint_without_a_handle_refuses_two_writers(tmp_path):
    _cluster, _backend, app, _clock = _make(tmp_path)
    alice = _run(_open(app, agent="alice"))
    bob = _run(_open(app, agent="bob"))
    token = encode_follow(context_id("chronolog", "notes"), 100, False, 0, 0)
    body = _loads(_run(app.context_checkpoint(None, processed=[token])))
    assert body["verdict"] == "invalid_argument"
    assert alice in body["message"]
    assert bob in body["message"]
    assert app.state.processed("alice", "chronolog/notes") is None
    assert app.state.processed("bob", "chronolog/notes") is None


def test_a_regressing_checkpoint_is_refused_under_the_lock(tmp_path, monkeypatch):
    from chronomcp.state import State

    _cluster, _backend, app, _clock = _make(tmp_path)
    handle = _run(_open(app))
    story = context_id("chronolog", "notes")
    token_100 = encode_follow(story, 100, False, 0, 0)
    token_80 = encode_follow(story, 80, False, 0, 0)
    saved = _loads(_run(app.context_checkpoint(handle, processed=[token_100])))
    assert saved["stored"] == "durable"
    regressed = _loads(_run(app.context_checkpoint(handle, processed=[token_80])))
    assert regressed["verdict"] == "processed position regressed"
    assert app.state.processed("self", story)["time"] == "100"

    other = _run(_open(app, "other"))
    other_story = context_id("chronolog", "other")
    hi = encode_follow(other_story, 100, False, 0, 0)
    lo = encode_follow(other_story, 80, False, 0, 0)
    gate = {"block": False, "entered": threading.Event(), "release": threading.Event()}
    original = State._persist

    def blocking(self, document, *args, **kwargs):
        if gate["block"]:
            gate["block"] = False
            gate["entered"].set()
            assert gate["release"].wait(5)
        return original(self, document, *args, **kwargs)

    monkeypatch.setattr(State, "_persist", blocking)
    gate["block"] = True

    async def race():
        hi_task = asyncio.create_task(app.context_checkpoint(other, processed=[hi]))
        assert await asyncio.to_thread(gate["entered"].wait, 5)
        lo_task = asyncio.create_task(app.context_checkpoint(other, processed=[lo]))
        await asyncio.sleep(0.1)
        gate["release"].set()
        return _loads(await hi_task), _loads(await lo_task)

    try:
        higher, lower = _run(race())
    finally:
        gate["release"].set()
    assert higher["stored"] == "durable"
    assert lower["verdict"] == "processed position regressed"
    assert app.state.processed("self", other_story)["time"] == "100"


def test_capacity_on_one_story_retries_and_keeps_the_other_page(tmp_path, monkeypatch):
    import chronomcp.follow as follow

    monkeypatch.setattr(follow, "ATTEMPT_S", 0.30)
    cluster, backend, app, _clock = _make(tmp_path)
    notes = _run(_open(app, "notes"))
    other = _run(_open(app, "other"))
    assert _write(backend, "notes", "kept").status == CL_SUCCESS
    assert _write(backend, "other", "gone").status == CL_SUCCESS
    _seal(cluster)
    calls = {"other": 0}
    original = cluster.tail

    def capacity_on_other(client_id, chronicle, story, after, max_events, predicate):
        if story == "other":
            calls["other"] += 1
            return TailResult(CL_ERR_RPC_CAPACITY, [], after, 0, [])
        return original(client_id, chronicle, story, after, max_events, predicate)

    cluster.tail = capacity_on_other
    try:
        body = _loads(_run(app.context_follow([
            {"session_handle": notes, "from": "beginning"},
            {"session_handle": other, "from": "beginning"},
        ], timeout_s=10)))
    finally:
        cluster.tail = original
    assert calls["other"] >= 2
    assert _texts(_page(body, notes)) == ["kept"]
    assert _texts(_page(body, other)) == []


def test_checkpoint_oserror_is_a_structured_failure(tmp_path, monkeypatch):
    from chronomcp.state import State

    _cluster, _backend, app, _clock = _make(tmp_path)
    handle = _run(_open(app))
    token = encode_follow(context_id("chronolog", "notes"), 100, False, 0, 0)

    def full(self, contexts, checkpoint_id):
        raise OSError(errno.ENOSPC, "No space left on device")

    monkeypatch.setattr(State, "save_checkpoint", full)
    body = _loads(_run(app.context_checkpoint(handle, processed=[token])))
    assert body["verdict"] == "error"
    assert "No space left on device" in body["message"]
    assert body.get("stored") != "durable"
    assert app.state.processed("self", "chronolog/notes") is None
    assert app._sessions[handle].processed is None


def test_shutdown_is_unbound_before_the_handle(tmp_path):
    cluster, _backend, app, _clock = _make(tmp_path)
    handle = _run(_open(app))
    connects = cluster.connects
    app._stop.set()
    with app._lock:
        app._sessions[handle].closed = True
    body = _loads(_run(app.context_follow([{"session_handle": handle}])))
    assert body["verdict"] == "unbound"
    assert "restart" in body["message"]
    assert cluster.connects == connects


@pytest.mark.parametrize("queued", [True, False], ids=["worker-queue", "capacity-retry"])
def test_follow_cutoff_stops_native_dispatch(tmp_path, monkeypatch, queued):
    cluster, backend, app, clock = _make(tmp_path)
    handle = _run(_open(app))
    monkeypatch.setattr(backend, "_monotonic", clock)
    dispatch = backend._dispatch
    tail = cluster.tail
    starts = []

    def dispatch_after_queue(*args, **kwargs):
        clock.now = 0.15
        return dispatch(*args, **kwargs)

    def tail_with_capacity(client_id, chronicle, story, after, max_events, predicate):
        starts.append(clock())
        if not queued and len(starts) == 1:
            clock.now = 0.15
            return TailResult(CL_ERR_RPC_CAPACITY, [], after, 0, [])
        return tail(client_id, chronicle, story, after, max_events, predicate)

    monkeypatch.setattr(cluster, "tail", tail_with_capacity)
    if queued:
        monkeypatch.setattr(backend, "_dispatch", dispatch_after_queue)
    body = _loads(_run(app.context_follow(
        [{"session_handle": handle, "from": "beginning"}], timeout_s=0.10,
    )))
    assert body["answer_complete"] is False
    assert starts == ([] if queued else [0])
    if not queued:
        assert body["verdict"] == "unavailable"


@pytest.mark.parametrize("refusal", [None, CL_ERR_RPC_CAPACITY, CL_ERR_NO_PLAYERS],
                         ids=["stalled", "capacity", "no-players"])
def test_unavailable_now_start_keeps_other_events_and_can_be_retried(tmp_path, monkeypatch, refusal):
    import chronomcp.follow as follow

    monkeypatch.setattr(follow, "ATTEMPT_S", 0.025)
    cluster, backend, app, clock = _make(tmp_path)
    alpha = _run(_open(app, "alpha"))
    beta = _run(_open(app, "beta"))
    assert _write(backend, "alpha", "old-alpha").status == CL_SUCCESS
    assert _write(backend, "beta", "ready-beta").status == CL_SUCCESS
    _seal(cluster)
    tail = cluster.tail
    release = threading.Event()
    beta_starts = []

    def probe_problem(client_id, chronicle, story, after, max_events, predicate):
        if story == "alpha":
            if refusal is not None:
                return TailResult(refusal, [], after, 0, [])
            assert release.wait(2)
        else:
            beta_starts.append(clock())
        return tail(client_id, chronicle, story, after, max_events, predicate)

    async def first_follow():
        try:
            return _loads(await app.context_follow([
                {"session_handle": alpha, "from": "now"},
                {"session_handle": beta, "from": "beginning"},
            ], timeout_s=0.25))
        finally:
            release.set()

    with monkeypatch.context() as patch:
        patch.setattr(backend._rng, "uniform", lambda *_: 0.04)
        patch.setattr(cluster, "tail", probe_problem)
        body = _run(asyncio.wait_for(first_follow(), timeout=2))

    assert len(beta_starts) == 1
    assert beta_starts[0] < 0.25
    assert _texts(_page(body, beta)) == ["ready-beta"]
    page = _page(body, alpha)
    assert _texts(page) == []
    assert page["start_unavailable"] is True
    assert page["start_error"]
    assert page["next_follow_token"] == "now"
    assert "followed_from" not in page

    def read_alpha(origin):
        return _page(_loads(_run(app.context_follow(
            [{"session_handle": alpha, "from": origin}], timeout_s=0.25,
        ))), alpha)

    resumed = read_alpha(page["next_follow_token"])
    assert _texts(resumed) == []
    assert _write(backend, "alpha", "new-alpha").status == CL_SUCCESS
    _seal(cluster)
    assert _texts(read_alpha(resumed["next_follow_token"])) == ["new-alpha"]


def test_delayed_checkpoint_completion_keeps_newer_cached_position(tmp_path, monkeypatch):
    _cluster, _backend, app, _clock = _make(tmp_path)
    handle = _run(_open(app))
    story = context_id("chronolog", "notes")
    earlier, later = (encode_follow(story, mark, False, 0, 0) for mark in (100, 200))
    committed, release = threading.Event(), threading.Event()
    save = app.state.save_checkpoint

    def delay_completion(contexts, checkpoint_id):
        saved = save(contexts, checkpoint_id)
        if contexts[0]["position"]["token"] == earlier:
            committed.set()
            assert release.wait(5)
        return saved

    monkeypatch.setattr(app.state, "save_checkpoint", delay_completion)

    async def scenario():
        first = asyncio.create_task(app.context_checkpoint(handle, processed=[earlier]))
        try:
            assert await asyncio.to_thread(committed.wait, 5)
            mid = _loads(await app.context_open(name="notes", resume=True))
            second = _loads(await app.context_checkpoint(handle, processed=[later]))
        finally:
            release.set()
        assert _loads(await first)["stored"] == second["stored"] == "durable"
        assert app.state.processed("self", story)["token"] == later
        assert app._sessions[handle].processed["token"] == later
        reopened = _loads(await app.context_open(name="notes", resume=True))
        return mid, reopened

    mid, reopened = _run(asyncio.wait_for(scenario(), timeout=5))
    assert mid["session_handle"] == reopened["session_handle"] == handle
    assert mid["processed"]["token"] == earlier
    assert reopened["processed"]["token"] == later


def test_follow_records_mode_off_during_overrun(tmp_path, monkeypatch):
    cluster, _backend, app, clock = _make(tmp_path)
    handle = _run(_open(app))
    assert _loads(_run(app.context_status()))["ingest_window_mode"] == "available"

    def mode_off_after_cutoff(client_id, chronicle, story, after, max_events, _predicate):
        clock.now = 0.15
        return TailResult(CL_ERR_FRONTIER_UNAVAILABLE, [], after, 0, [("keeper-1", "mode_off")])

    def unexpected_cache_write(*args, **kwargs):
        pytest.fail("mode-off observation tried to write the frontier cache")

    monkeypatch.setattr(cluster, "tail", mode_off_after_cutoff)
    monkeypatch.setattr(app.state, "set_frontier", unexpected_cache_write)
    body = _loads(_run(app.context_follow(
        [{"session_handle": handle, "from": "beginning"}], timeout_s=0.10,
    )))
    assert body["verdict"] == "frontier_unavailable"
    assert _loads(_run(app.context_status()))["ingest_window_mode"] == "off"


def test_checkpoint_after_teardown_is_unbound_before_handle_lookup(tmp_path):
    cluster, _backend, app, _clock = _make(tmp_path)
    handle = _run(_open(app))
    connects = cluster.connects
    _run(asyncio.wait_for(app._teardown(), timeout=5))
    for requested in (handle, "missing"):
        body = _loads(_run(app.context_checkpoint(requested)))
        assert body["verdict"] == "unbound"
        assert "restart" in body["message"]
    assert cluster.connects == connects
