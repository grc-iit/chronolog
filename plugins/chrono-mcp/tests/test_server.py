"""Server skeleton: open, close, list, and status on the fake backend."""
from __future__ import annotations

import asyncio
import concurrent.futures
import contextlib
import errno
import importlib.util
import json
import os
import pathlib
import signal
import subprocess
import sys
import textwrap
import threading
import time
from random import Random

import pytest

from chronomcp import backend as backend_module
from chronomcp.backend import (
    CL_ERR_DEADLINE_EXCEEDED,
    CL_ERR_RPC_CAPACITY,
    CL_SUCCESS,
    BackendUnbound,
    Event,
    EventKey,
    Fields,
    ListResult,
)
from chronomcp.results import finalize_result, result
from chronomcp.tokens import decode_ref, encode_at, encode_ref
from tests.fake_backend import NS, FakeBackend, FakeCluster, bind_fake, open_state

PLUGIN = pathlib.Path(__file__).resolve().parents[1]
LABEL_NOTE = "[A-Za-z0-9][A-Za-z0-9._-]{0,63}"


class Clock:
    def __init__(self, now: float = 0.0):
        self.now = now

    def __call__(self) -> float:
        return self.now


def _loads(raw: str) -> dict:
    body = json.loads(raw)
    assert list(body)[:4] == ["verdict", "answer_complete", "has_more", "next_cursor"]
    assert body["answer_complete"] is True
    assert body["has_more"] is False
    assert body["next_cursor"] is None
    return body


def _holders(cluster: FakeCluster, chronicle: str, story: str) -> set[int]:
    try:
        return cluster.holders(chronicle, story)
    except KeyError:
        return set()


def _make(tmp_path, *, portal_up=True, identity="writer-a", chronicle="chronolog", idle_close_s=0.0,
          clock=None):
    cluster = FakeCluster(portal_up=portal_up)
    backend = FakeBackend(cluster)
    from chronomcp.server import ChronologApp

    app = ChronologApp(
        backend,
        identity=identity,
        chronicle=chronicle,
        home=tmp_path,
        idle_close_s=idle_close_s,
        monotonic=clock,
        work_dir=str(tmp_path / "work"),
    )
    bind_fake(app)
    return cluster, backend, app


def _run(coro):
    return asyncio.run(coro)


def test_constructing_the_server_does_not_connect(tmp_path):
    cluster, backend, _app = _make(tmp_path, portal_up=False)
    assert cluster.connects == 0
    assert backend.state == "unbound"


def test_unbound_tools_name_the_verdict_without_a_stack(tmp_path):
    cluster, _backend, app = _make(tmp_path, portal_up=False)

    async def scenario():
        listed = _loads(await app.context_list())
        opened = _loads(await app.context_open(name="notes", create=True))
        status = _loads(await app.context_status())
        return listed, opened, status

    listed, opened, status = _run(scenario())
    for body in (listed, opened, status):
        assert body["verdict"] == "unbound"
        assert "instance_control" in body["message"]
        assert "deploy_local.sh" in body["message"]
    assert cluster.acquires == 0
    assert _holders(cluster, "chronolog", "notes") == set()


def test_writable_open_without_identity_refuses_and_reads_still_open(tmp_path):
    cluster, backend, app = _make(tmp_path, identity=None)

    async def scenario():
        refused = _loads(await app.context_open(name="notes", create=True))
        opened = _loads(await app.context_open(name="notes", create=True, access="read_only"))
        status = _loads(await app.context_status())
        return refused, opened, status

    refused, opened, status = _run(scenario())
    assert "--identity" in refused["verdict"]
    assert refused["session_handle"] is None
    assert cluster.acquires == 1
    assert opened["verdict"] == "open"
    assert opened["access"] == "read_only"
    assert opened["session_handle"]
    assert _holders(cluster, "chronolog", "notes") == {backend.client_id}
    assert status["identity"] is None
    assert status["state_path"] is None
    guard = _run(app.require_writable(opened["session_handle"]))
    assert guard is not None
    assert "read_only" in _loads(guard)["verdict"]


def test_open_acquires_reports_unresolved_ids_and_lists_ref_tokens(tmp_path):
    cluster, backend, app = _make(tmp_path)
    app.state.record_unknown("self", "chronolog/notes", "op-1", "digest", 0)

    async def scenario():
        opened = _loads(await app.context_open(name="notes", agent="self", create=True))
        again = _loads(await app.context_open(name="notes", agent="self", create=True))
        listed = _loads(await app.context_list())
        status = _loads(await app.context_status(session_handle=opened["session_handle"]))
        return opened, again, listed, status

    opened, again, listed, status = _run(scenario())
    assert opened["verdict"] == "open"
    assert opened["access"] == "read_write"
    assert opened["agent"] == "self"
    assert opened["chronicle"] == "chronolog"
    assert opened["story"] == "notes"
    assert opened["unresolved_operation_ids"] == ["op-1"]
    assert opened["permanently_unknown_operation_ids"] == []
    assert decode_ref(opened["ref_token"]) == decode_ref(encode_ref("chronolog", "notes"))
    assert again["session_handle"] == opened["session_handle"]
    assert backend.held()[("chronolog", "notes")] == 1
    assert listed["verdict"] == "ok"
    assert listed["chronicle"] == "chronolog"
    assert listed["stories"] == [{
        "name": "notes",
        "ref_token": opened["ref_token"],
    }]
    assert cluster.acquires == 1
    assert status["verdict"] == "ok"
    assert status["endpoints"]
    assert status["state_path"] == str(app.state.path)
    assert status["work_dir"] == str(tmp_path / "work")
    assert status["sessions"][0]["session_handle"] == opened["session_handle"]
    assert status["sessions"][0]["unresolved_operation_ids"] == ["op-1"]
    assert status["sessions"][0]["state"] == "open"
    assert _run(app.require_writable(opened["session_handle"])) is None


def test_create_false_does_not_acquire_a_missing_story(tmp_path):
    cluster, _backend, app = _make(tmp_path)
    body = _loads(_run(app.context_open(name="notes", create=False)))
    assert body["verdict"] == "not_found"
    assert "notes" in body["message"]
    assert body["session_handle"] is None
    assert cluster.acquires == 0


def test_open_without_create_refuses_a_deleted_story_this_server_still_counts_as_held(tmp_path):
    cluster, backend, app = _make(tmp_path)

    async def scenario():
        first = _loads(await app.context_open(name="notes", agent="a", create=True))
        # The visor expires the hold, and then another client deletes the story.
        cluster.expire_holds("chronolog", "notes")
        cluster.destroy_story("chronolog", "notes")
        second = _loads(await app.context_open(name="notes", agent="b", access="read_only"))
        return first, second, await backend.list_stories("chronolog")

    first, second, listed = _run(scenario())
    assert first["session_handle"]
    assert second["verdict"] == "not_found"
    assert second["message"] == "no story 'notes' in chronicle 'chronolog'"
    assert second["session_handle"] is None
    assert list(app._sessions) == [first["session_handle"]]
    assert backend.held()[("chronolog", "notes")] == 1
    assert listed == (CL_SUCCESS, [])


def test_open_without_create_does_not_bring_back_a_story_deleted_meanwhile(tmp_path, monkeypatch):
    cluster, backend, app = _make(tmp_path)
    acquire = backend.acquire_hold

    async def deleted_first(chronicle, story, **options):
        cluster.destroy_story(chronicle, story)
        return await acquire(chronicle, story, **options)

    async def scenario():
        assert await backend.ensure_story("chronolog", "notes") == CL_SUCCESS
        assert (await backend.acquire("chronolog", "notes")) == CL_SUCCESS
        assert (await backend.release("chronolog", "notes")) == CL_SUCCESS
        monkeypatch.setattr(backend, "acquire_hold", deleted_first)
        body = _loads(await app.context_open(name="notes"))
        return body, await backend.list_stories("chronolog")

    body, listed = _run(scenario())
    assert body["verdict"] == "not_found"
    assert body["message"] == "no story 'notes' in chronicle 'chronolog'"
    assert listed == (CL_SUCCESS, [])
    assert app._orphan_holds == {}


def test_labels_are_refused_before_any_connection(tmp_path):
    cluster, _backend, app = _make(tmp_path)
    samples = ["", " has-space", "-leading", "_leading", ".hidden", "a" * 65, "café", "a/b"]

    async def scenario():
        bodies = []
        for label in samples:
            bodies.append(_loads(await app.context_open(name="notes", agent=label, create=True)))
            bodies.append(_loads(await app.context_open(name=label, create=True)))
            bodies.append(_loads(await app.context_list(chronicle=label)))
        bodies.append(_loads(await app.context_open(ref_token="not-a-token", create=True)))
        ref = encode_ref("chronolog", "notes")
        bodies.append(_loads(await app.context_open(name="other", ref_token=ref, create=True)))
        return bodies

    for body in _run(scenario()):
        assert body["verdict"] == "invalid_argument"
        assert LABEL_NOTE in body["message"] or "token" in body["message"] or "name" in body["message"]
        assert body["session_handle"] is None
    assert cluster.connects == 0
    assert cluster.acquires == 0


def test_ref_token_opens_the_named_chronicle(tmp_path):
    _cluster, backend, app = _make(tmp_path)
    ref = encode_ref("other", "notes")
    body = _loads(_run(app.context_open(ref_token=ref, create=True, access="read_only")))
    assert body["verdict"] == "open"
    assert body["chronicle"] == "other"
    assert body["story"] == "notes"
    assert decode_ref(body["ref_token"], expected_chronicle="other", expected_story="notes")
    assert backend.held()[("other", "notes")] == 1


def test_close_drops_one_hold_and_a_second_close_is_refused(tmp_path):
    cluster, backend, app = _make(tmp_path)

    async def scenario():
        writable = _loads(await app.context_open(name="notes", create=True))
        reading = _loads(await app.context_open(name="notes", create=True, access="read_only"))
        closed_read = _loads(await app.context_close(reading["session_handle"]))
        still = backend.held().get(("chronolog", "notes"), 0)
        visor = _holders(cluster, "chronolog", "notes")
        closed = _loads(await app.context_close(writable["session_handle"]))
        again = _loads(await app.context_close(writable["session_handle"]))
        status = _loads(await app.context_status(session_handle=writable["session_handle"]))
        return still, visor, closed_read, closed, again, status

    still, visor, closed_read, closed, again, status = _run(scenario())
    assert closed_read["verdict"] == "closed"
    assert still == 1
    assert visor == {backend.client_id}
    assert closed["verdict"] == "closed"
    assert backend.held() == {}
    assert _holders(cluster, "chronolog", "notes") == set()
    assert cluster.disconnects == 0
    assert again["verdict"] == "invalid_argument"
    assert status["sessions"][0]["state"] == "closed"


def test_status_filters_by_agent(tmp_path):
    _cluster, _backend, app = _make(tmp_path)
    app.state.record_unknown("self", "chronolog/notes", "op-1", "digest", 0)

    async def scenario():
        own = _loads(await app.context_open(name="notes", agent="self", create=True))
        other = _loads(await app.context_open(name="notes", agent="other", create=True, access="read_only"))
        filtered = _loads(await app.context_status(agent="other"))
        missing = _loads(await app.context_status(session_handle="h-missing"))
        return own, other, filtered, missing

    own, other, filtered, missing = _run(scenario())
    assert [item["session_handle"] for item in filtered["sessions"]] == [other["session_handle"]]
    assert own["unresolved_operation_ids"] == ["op-1"]
    assert other["unresolved_operation_ids"] == []
    assert missing["verdict"] == "invalid_argument"


def test_resume_and_checkpoint_restore_processed_positions(tmp_path):
    cluster, backend, app = _make(tmp_path)
    app.state.save_checkpoint(
        [{"agent": "self", "story": "chronolog/other", "position": {"at": 4}}],
        "checkpoint-other",
    )
    app.state.save_checkpoint(
        [{"agent": "reader", "story": "chronolog/notes", "position": {"at": 5}}],
        "checkpoint-notes",
    )
    # save_checkpoint also stores that position as the context's processed value.
    app.state.set_processed("self", "chronolog/notes", {"at": 9})

    async def scenario():
        plain = _loads(await app.context_open(name="notes", agent="plain", create=True))
        resumed = _loads(await app.context_open(name="notes", agent="self", create=True, resume=True))
        named = _loads(await app.context_open(
            name="notes", agent="reader", create=True, access="read_only", checkpoint_id="checkpoint-notes"))
        missing = _loads(await app.context_open(name="notes", agent="missing", checkpoint_id="missing", create=True))
        wrong = _loads(await app.context_open(name="notes", agent="reader2", checkpoint_id="checkpoint-other",
                                              create=True, access="read_only"))
        return plain, resumed, named, missing, wrong

    plain, resumed, named, missing, wrong = _run(scenario())
    assert plain["processed"] is None
    assert resumed["verdict"] == "open"
    assert resumed["processed"] == {"at": 9}
    assert named["processed"] == {"at": 5}
    assert missing["verdict"] == "not_found"
    assert "checkpoint" in missing["message"]
    assert wrong["verdict"] == "not_found"
    # A story already held is counted locally; the visor is acquired once.
    assert cluster.acquires == 1
    assert backend.held()[("chronolog", "notes")] == 3


def test_checkpoint_open_on_an_open_context_is_refused(tmp_path):
    cluster, backend, app = _make(tmp_path)
    app.state.save_checkpoint(
        [{"agent": "self", "story": "chronolog/notes", "position": {"at": 5}}],
        "checkpoint-notes",
    )
    app.state.set_processed("self", "chronolog/notes", {"at": 9})

    async def scenario():
        first = _loads(await app.context_open(name="notes", create=True, resume=True))
        refused = _loads(await app.context_open(name="notes", checkpoint_id="checkpoint-notes"))
        # The open context is refused before the checkpoint is looked up, so an unknown id gets the
        # same answer rather than not_found.
        unknown = _loads(await app.context_open(name="notes", checkpoint_id="checkpoint-missing"))
        again = _loads(await app.context_open(name="notes"))
        closed = _loads(await app.context_close(first["session_handle"]))
        reopened = _loads(await app.context_open(name="notes", checkpoint_id="checkpoint-notes"))
        return first, refused, unknown, again, closed, reopened

    first, refused, unknown, again, closed, reopened = _run(scenario())
    assert first["processed"] == {"at": 9}
    for answer in (refused, unknown):
        assert answer["verdict"] == "invalid_argument"
        assert answer["session_handle"] is None
        assert "close it before opening it at a checkpoint" in answer["message"]
    # The open session keeps its position; the refusal does not move it or count another holder.
    assert again["already_open"] is True and again["session_handle"] == first["session_handle"]
    assert again["processed"] == {"at": 9}
    assert closed["verdict"] == "closed"
    assert reopened["verdict"] == "open"
    assert reopened["already_open"] is False
    assert reopened["processed"] == {"at": 5}
    assert cluster.acquires == 2
    assert backend.held()[("chronolog", "notes")] == 1


def test_resume_on_an_open_context_only_moves_it_forward(tmp_path):
    _cluster, backend, app = _make(tmp_path)
    app.state.set_processed("self", "chronolog/notes", {"time": 5})

    async def scenario():
        first = _loads(await app.context_open(name="notes", create=True))
        ahead = _loads(await app.context_open(name="notes", resume=True))
        app.state.set_processed("self", "chronolog/notes", {"time": 3})
        behind = _loads(await app.context_open(name="notes", resume=True))
        plain = _loads(await app.context_open(name="notes"))
        return first, ahead, behind, plain

    first, ahead, behind, plain = _run(scenario())
    assert first["processed"] is None
    assert ahead["already_open"] is True and ahead["session_handle"] == first["session_handle"]
    assert ahead["processed"] == {"time": 5}
    # A saved position behind the session's does not move it back.
    assert behind["already_open"] is True and behind["processed"] == {"time": 5}
    assert plain["already_open"] is True and plain["processed"] == {"time": 5}
    assert backend.held()[("chronolog", "notes")] == 1


def test_resume_without_identity_is_refused(tmp_path):
    cluster, _backend, app = _make(tmp_path, identity=None)
    body = _loads(_run(app.context_open(name="notes", create=True, access="read_only", resume=True)))
    assert "--identity" in body["verdict"]
    assert body["session_handle"] is None
    assert cluster.acquires == 0


def test_writable_open_reports_a_read_only_state_lock(tmp_path):
    holder = open_state("writer-a", tmp_path)
    try:
        cluster, _backend, app = _make(tmp_path)
        assert app.state.writable is False
        body = _loads(_run(app.context_open(name="notes", create=True)))
        assert "read-only" in body["verdict"]
        assert str(holder.holder_pid or os.getpid()) in body["verdict"]
        assert body["session_handle"] is None
        assert cluster.acquires == 0
        reading = _loads(_run(app.context_open(name="notes", create=True, access="read_only")))
        assert reading["verdict"] == "open"
        assert cluster.acquires == 1
    finally:
        holder.close()


def test_idle_close_releases_both_access_modes(tmp_path):
    clock = Clock()
    cluster, backend, app = _make(tmp_path, idle_close_s=10, clock=clock)

    async def scenario():
        await app.context_open(name="notes", create=True)
        await app.context_open(name="other", create=True, access="read_only")
        clock.now = 10
        await app.close_idle()
        held_at_limit = dict(backend.held())
        clock.now = 10.1
        await app.close_idle()
        return held_at_limit

    held_at_limit = _run(scenario())
    assert held_at_limit == {("chronolog", "notes"): 1, ("chronolog", "other"): 1}
    assert backend.held() == {}
    assert _holders(cluster, "chronolog", "notes") == set()
    assert _holders(cluster, "chronolog", "other") == set()
    assert cluster.disconnects == 0
    assert backend.state == "connected"


def test_status_refreshes_the_idle_timer(tmp_path):
    clock = Clock()
    _cluster, backend, app = _make(tmp_path, idle_close_s=10, clock=clock)

    async def scenario():
        opened = _loads(await app.context_open(name="notes", create=True))
        clock.now = 10
        await app.context_status(session_handle=opened["session_handle"])
        clock.now = 20
        await app.close_idle()
        still = backend.held().get(("chronolog", "notes"), 0)
        clock.now = 20.1
        await app.close_idle()
        return still

    assert _run(scenario()) == 1
    assert backend.held() == {}


def test_idle_close_zero_disables_expiry(tmp_path):
    clock = Clock()
    _cluster, backend, app = _make(tmp_path, idle_close_s=0, clock=clock)

    async def scenario():
        await app.context_open(name="notes", create=True)
        clock.now = 10_000
        await app.close_idle()

    _run(scenario())
    assert backend.held()[("chronolog", "notes")] == 1


def test_close_reports_a_refused_release_and_a_later_close_settles(tmp_path, monkeypatch):
    monkeypatch.setattr(backend_module, "METADATA_RETRY_S", 0.01)
    cluster, backend, app = _make(tmp_path)

    async def scenario():
        opened = _loads(await app.context_open(name="notes", create=True))
        cluster.release_statuses.append(CL_ERR_RPC_CAPACITY)
        refused = _loads(await app.context_close(opened["session_handle"]))
        held_after_refusal = _holders(cluster, "chronolog", "notes")
        still = _loads(await app.context_status(session_handle=opened["session_handle"]))
        settled = _loads(await app.context_close(opened["session_handle"]))
        again = _loads(await app.context_close(opened["session_handle"]))
        return opened, refused, held_after_refusal, still, settled, again

    opened, refused, held_after_refusal, still, settled, again = _run(scenario())
    assert refused["verdict"] == "unavailable"
    assert refused["session_handle"] is None
    assert held_after_refusal == {backend.client_id}
    assert still["sessions"][0]["state"] == "open"
    assert settled["verdict"] == "closed"
    assert settled["session_handle"] == opened["session_handle"]
    assert _holders(cluster, "chronolog", "notes") == set()
    assert again["verdict"] == "invalid_argument"


def test_cancelled_close_does_not_strand_the_hold(tmp_path):
    cluster, backend, app = _make(tmp_path)

    async def scenario():
        opened = _loads(await app.context_open(name="notes", create=True))
        cluster.gate_metadata()
        task = asyncio.create_task(app.context_close(opened["session_handle"]))
        deadline = time.monotonic() + 5
        while cluster.metadata_waiting == 0:
            if time.monotonic() > deadline:
                raise AssertionError("close did not reach the metadata gate")
            await asyncio.sleep(0.01)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        mid = _loads(await app.context_status(session_handle=opened["session_handle"]))
        releases_while_queued = cluster.releases
        cluster.open_metadata()
        deadline = time.monotonic() + 5
        final = mid
        while time.monotonic() < deadline:
            final = _loads(await app.context_status(session_handle=opened["session_handle"]))
            if final["sessions"][0]["state"] == "closed" and cluster.releases >= 1:
                break
            await asyncio.sleep(0.02)
        return mid, releases_while_queued, final

    mid, releases_while_queued, final = _run(scenario())
    assert mid["sessions"][0]["state"] == "open"
    assert releases_while_queued == 0
    assert _holders(cluster, "chronolog", "notes") == set()
    assert final["sessions"][0]["state"] == "closed"
    assert backend.held() == {}


def test_shutdown_retries_a_failed_disconnect(tmp_path, capsys):
    cluster, backend, app = _make(tmp_path)

    async def scenario():
        await app.context_open(name="notes", create=True)
        cluster.release_statuses.append(CL_ERR_RPC_CAPACITY)
        cluster.disconnect_statuses.append(CL_ERR_DEADLINE_EXCEEDED)
        await app.shutdown()
        after_first = (cluster.disconnects, backend.teardown_settled, _holders(cluster, "chronolog", "notes"))
        await app.shutdown()
        after_second = (cluster.disconnects, backend.teardown_settled, _holders(cluster, "chronolog", "notes"))
        return after_first, after_second

    after_first, after_second = _run(scenario())
    assert after_first == (2, True, set())
    assert after_second == (2, True, set())
    assert capsys.readouterr().err == ""
    reopened = open_state("writer-a", tmp_path)
    try:
        assert reopened.writable is True
    finally:
        reopened.close()


def test_recovery_lookups_are_scoped_to_chronicle_and_story(tmp_path):
    _cluster, _backend, app = _make(tmp_path)
    app.state.record_unknown("self", "notes", "op-shared", "digest", 0)
    app.state.record_unknown("self", "chronolog/notes", "op-chronolog", "digest", 0)
    app.state.record_unknown("self", "other/notes", "op-other", "digest", 0)
    app.state.save_checkpoint(
        [{"agent": "self", "story": "notes", "position": {"at": 3}}],
        "checkpoint-plain",
    )
    app.state.save_checkpoint(
        [{"agent": "keeper", "story": "chronolog/notes", "position": {"at": 1}}],
        "checkpoint-chronolog",
    )
    app.state.set_processed("self", "chronolog/notes", {"at": 1})
    app.state.set_processed("self", "other/notes", {"at": 2})

    async def scenario():
        first = _loads(await app.context_open(name="notes", agent="self", create=True, resume=True))
        second = _loads(await app.context_open(
            ref_token=encode_ref("other", "notes"), agent="self", create=True, access="read_only", resume=True))
        plain = _loads(await app.context_open(
            ref_token=encode_ref("other", "notes"), agent="reader", create=True, access="read_only",
            checkpoint_id="checkpoint-plain"))
        named = _loads(await app.context_open(
            name="notes", agent="keeper", create=True, access="read_only", checkpoint_id="checkpoint-chronolog"))
        stolen = _loads(await app.context_open(
            ref_token=encode_ref("other", "notes"), agent="reader3", create=True, access="read_only",
            checkpoint_id="checkpoint-chronolog"))
        return first, second, plain, named, stolen

    first, second, plain, named, stolen = _run(scenario())
    assert first["unresolved_operation_ids"] == ["op-chronolog"]
    assert first["processed"] == {"at": 1}
    assert second["unresolved_operation_ids"] == ["op-other"]
    assert second["processed"] == {"at": 2}
    assert plain["verdict"] == "not_found"
    assert named["verdict"] == "open"
    assert named["processed"] == {"at": 1}
    assert stolen["verdict"] == "not_found"


def test_status_rejects_an_invalid_agent_filter(tmp_path):
    cluster, _backend, app = _make(tmp_path, portal_up=False)
    unbound = _loads(_run(app.context_status(agent="*")))
    assert unbound["verdict"] == "invalid_argument"
    assert LABEL_NOTE in unbound["message"]
    assert cluster.connects == 0

    _cluster, _backend, connected = _make(tmp_path / "up")

    async def scenario():
        await connected.context_open(name="notes", agent="self", create=True)
        bad = _loads(await connected.context_status(agent="*"))
        empty = _loads(await connected.context_status(agent=""))
        good = _loads(await connected.context_status(agent="self"))
        return bad, empty, good

    bad, empty, good = _run(scenario())
    assert bad["verdict"] == "invalid_argument"
    assert LABEL_NOTE in bad["message"]
    assert empty["verdict"] == "invalid_argument"
    assert good["verdict"] == "ok"
    assert [item["agent"] for item in good["sessions"]] == ["self"]


@pytest.mark.parametrize("count", [1, 10])
async def test_persistent_release_refusal_bounds_context_close(tmp_path, count):
    cluster, backend, app = _make(tmp_path)
    handles = [
        _loads(await app.context_open(name=f"story-{i}", create=True))["session_handle"] for i in range(count)
    ]
    cluster.release_statuses.extend([CL_ERR_RPC_CAPACITY] * 1000)
    try:
        started = time.monotonic()
        for handle in handles:
            assert _loads(await app.context_close(session_handle=handle))["verdict"] == "unavailable"
        assert time.monotonic() - started < 0.25 * count + 0.5
        assert cluster.releases >= 3 * count
        assert all(backend.story_state("chronolog", f"story-{i}") == "uncertain" for i in range(count))
    finally:
        await app.shutdown(budget_s=0)


@pytest.mark.parametrize("count", [1, 10])
async def test_shutdown_owns_retries_when_all_releases_are_refused(tmp_path, monkeypatch, count):
    cluster, backend, app = _make(tmp_path)
    stories = [f"story-{i}" for i in range(count)]
    for story in stories:
        assert _loads(await app.context_open(name=story, create=True))["verdict"] == "open"

    releases = []
    attempts = []
    release_hold = backend.release_hold_sync

    def track(chronicle, story, token, **kwargs):
        status = release_hold(chronicle, story, token, **kwargs)
        if status is not None:
            attempts.append(story)
        return status

    def refuse(chronicle, story):
        releases.append(story)
        return CL_ERR_RPC_CAPACITY

    monkeypatch.setattr(backend, "release_hold_sync", track)
    monkeypatch.setattr(backend, "_native_release", refuse)
    app.shutdown_retry_pause_s = 0.01
    await asyncio.wait_for(app.shutdown(budget_s=0.4), timeout=1.0)
    assert releases == attempts
    assert releases[:count] == stories
    assert len(releases) > count
    assert backend.state == "closed"
    assert all(not _holders(cluster, "chronolog", story) for story in stories)


def test_shutdown_releases_every_session_and_flushes_state(tmp_path):
    cluster, backend, app = _make(tmp_path)
    app.state.record_unknown("self", "notes", "op-1", "digest", 0)

    async def scenario():
        await app.context_open(name="notes", create=True)
        await app.context_open(name="other", create=True, access="read_only")
        await app.shutdown()

    _run(scenario())
    assert backend.held() == {}
    assert backend.state == "closed"
    assert _holders(cluster, "chronolog", "notes") == set()
    assert _holders(cluster, "chronolog", "other") == set()
    reopened = open_state("writer-a", tmp_path)
    try:
        assert reopened.writable is True
        assert reopened.unresolved("self", "notes") == ["op-1"]
    finally:
        reopened.close()


def test_shutdown_stops_the_idle_thread(tmp_path):
    _cluster, _backend, app = _make(tmp_path, idle_close_s=1800)
    app.start_background()
    assert app.idle_thread.is_alive()
    _run(app.shutdown())
    app.idle_thread.join(timeout=2)
    assert not app.idle_thread.is_alive()


def test_parse_args_reads_flags_and_environment(monkeypatch):
    from chronomcp.server import parse_args, select_transport

    for name in ("CHRONOLOG_CHRONICLE", "CHRONOLOG_MCP_IDENTITY", "CHRONOLOG_WORK_DIR", "CHRONOLOG_CLIENT_CONF"):
        monkeypatch.delenv(name, raising=False)
    args = parse_args([])
    assert args.chronicle == "chronolog"
    assert args.identity is None
    assert args.max_json_bytes == 24 << 10
    assert args.timeout == 10
    assert args.idle_close_s == 1800
    assert args.transport == "stdio"
    assert args.host == "127.0.0.1"
    assert args.port == 8000
    assert args.allowed_host == []
    assert args.client_conf is None
    assert args.work_dir == str(pathlib.Path.home() / "chronolog-install" / "chronolog")
    monkeypatch.setenv("CHRONOLOG_CHRONICLE", "from-env")
    monkeypatch.setenv("CHRONOLOG_MCP_IDENTITY", "env-id")
    monkeypatch.setenv("CHRONOLOG_WORK_DIR", "/tmp/from-env")
    from_env = parse_args([])
    assert from_env.chronicle == "from-env"
    assert from_env.identity == "env-id"
    assert from_env.work_dir == "/tmp/from-env"
    overridden = parse_args([
        "--chronicle", "flag",
        "--identity", "flag-id",
        "--work-dir", "/tmp/flag",
        "--client-conf", "/tmp/client.json",
        "--max-json-bytes", "14336",
        "--timeout", "5",
        "--idle-close-s", "0",
        "--transport", "http",
        "--host", "0.0.0.0",
        "--port", "9000",
        "--allowed-host", "10.1.2.3",
        "--allowed-host", "mcp.internal:9000",
    ])
    assert overridden.chronicle == "flag"
    assert overridden.identity == "flag-id"
    assert overridden.work_dir == "/tmp/flag"
    assert overridden.client_conf == "/tmp/client.json"
    assert overridden.max_json_bytes == 14336
    assert overridden.timeout == 5
    assert overridden.idle_close_s == 0
    assert overridden.transport == "http"
    assert overridden.host == "0.0.0.0"
    assert overridden.port == 9000
    assert overridden.allowed_host == ["10.1.2.3", "mcp.internal:9000"]
    assert select_transport("stdio") == "stdio"
    assert select_transport("http") == "streamable-http"
    with pytest.raises(ValueError):
        parse_args(["--max-json-bytes", "10"])
    with pytest.raises(ValueError):
        parse_args(["--timeout", "0"])
    with pytest.raises(ValueError):
        parse_args(["--idle-close-s", "-1"])
    with pytest.raises(ValueError):
        parse_args(["--chronicle", "bad label"])
    for bad in ("", "*", "0.0.0.0", "::", "[::]", "http://example.com", "host:0", "host:99999", "a b"):
        with pytest.raises(ValueError):
            parse_args(["--allowed-host", bad])


_MCP_MISSING = importlib.util.find_spec("mcp") is None


_INITIALIZE_REQUEST = {
    "jsonrpc": "2.0",
    "id": 1,
    "method": "initialize",
    "params": {
        "protocolVersion": "2025-03-26",
        "capabilities": {},
        "clientInfo": {"name": "test", "version": "1"},
    },
}


async def _initialize_legacy_http(client, url):
    response = await client.post(url, json=_INITIALIZE_REQUEST)
    assert response.status_code == 200
    client.headers["mcp-session-id"] = response.headers["mcp-session-id"]
    client.headers["mcp-protocol-version"] = _INITIALIZE_REQUEST["params"]["protocolVersion"]
    ready = await client.post(url, json={"jsonrpc": "2.0", "method": "notifications/initialized"})
    assert ready.status_code == 202


async def _http_initialize(http_app, probes: list[tuple[str, str | None]]) -> list[int]:
    from httpx2 import ASGITransport, AsyncClient

    codes = []
    async with http_app.router.lifespan_context(http_app), AsyncClient(
        transport=ASGITransport(app=http_app), base_url="http://127.0.0.1"
    ) as client:
        for host_header, origin in probes:
            headers = {"host": host_header, "accept": "application/json, text/event-stream"}
            if origin is not None:
                headers["origin"] = origin
            response = await client.post("/mcp", headers=headers, json=_INITIALIZE_REQUEST)
            codes.append(response.status_code)
    return codes


@pytest.mark.skipif(_MCP_MISSING, reason="mcp is not installed")
async def test_bind_host_and_allowed_host_agree(tmp_path):
    from chronomcp.server import build_http_app, build_mcp

    _cluster, _backend, app = _make(tmp_path)
    loop = build_http_app(build_mcp(app), "127.0.0.1")
    assert await _http_initialize(loop, [("10.1.2.3:8000", None), ("127.0.0.1:8000", None)]) == [421, 200]

    specific = build_http_app(build_mcp(app), "10.1.2.3")
    assert await _http_initialize(specific, [
        ("10.1.2.3:9000", "http://10.1.2.3:9000"),
        ("10.9.9.9:9000", None),
        ("127.0.0.1:9000", None),
        ("10.1.2.3:9000", "http://10.9.9.9:9000"),
    ]) == [200, 421, 200, 403]


@pytest.mark.skipif(_MCP_MISSING, reason="mcp is not installed")
async def test_wildcard_http_bind_enforces_explicit_host_and_origin_allowlist(tmp_path):
    from chronomcp.server import build_http_app, build_mcp

    _cluster, _backend, app = _make(tmp_path)
    wide = build_http_app(build_mcp(app), "0.0.0.0")
    assert await _http_initialize(wide, [
        ("10.1.2.3:8000", None),
        ("0.0.0.0:8000", None),
        ("127.0.0.1:8000", "http://evil.example:8000"),
        ("127.0.0.1:8000", "http://127.0.0.1:8000"),
    ]) == [421, 421, 403, 200]

    wide_v6 = build_http_app(build_mcp(app), "::")
    assert await _http_initialize(wide_v6, [
        ("10.1.2.3:8000", None),
        ("[::1]:8000", "http://[::1]:8000"),
    ]) == [421, 200]

    explicit = build_http_app(build_mcp(app), "0.0.0.0", ["10.1.2.3", "mcp.internal:9000", "2001:db8::1"])
    assert await _http_initialize(explicit, [
        ("10.1.2.3:8000", "http://10.1.2.3:8000"),
        ("10.1.2.3:8000", "https://10.1.2.3:8000"),
        ("10.1.2.3", "https://10.1.2.3"),
        ("mcp.internal:9000", "https://mcp.internal:9000"),
        ("mcp.internal:8000", None),
        ("[2001:db8::1]:8000", "http://[2001:db8::1]:8000"),
        ("10.9.9.9:8000", None),
        ("10.1.2.3:8000", "http://evil.example:8000"),
        ("127.0.0.1:8000", None),
    ]) == [200, 200, 200, 200, 421, 200, 421, 403, 200]


@pytest.mark.skipif(_MCP_MISSING, reason="mcp is not installed")
@pytest.mark.parametrize(("headers", "status"), [
    ([(b"host", b"other.example")], 421),
    ([(b"host", b"127.0.0.1"), (b"origin", b"http://other.example")], 403),
])
@pytest.mark.parametrize(("method", "path"), [("POST", "/mcp"), ("POST", "/other"), ("GET", "/mcp")])
async def test_http_refuses_bad_host_or_origin_without_reading_body(tmp_path, headers, status, method, path):
    from chronomcp.server import build_http_app, build_mcp

    _cluster, _backend, app = _make(tmp_path)
    http_app = build_http_app(build_mcp(app), "127.0.0.1")
    scope = {
        "type": "http", "method": method, "path": path,
        "headers": [*headers, (b"content-type", b"application/json")],
    }
    messages = []

    async def receive():
        pytest.fail("The rejected request read from the body stream")

    async def send(message):
        messages.append(message)

    async with http_app.router.lifespan_context(http_app):
        await http_app(scope, receive, send)
    assert messages[0]["status"] == status


@pytest.mark.skipif(_MCP_MISSING, reason="mcp is not installed")
def test_http_has_no_idle_timeout_or_session_limit(tmp_path):
    from chronomcp.server import build_http_app, build_mcp

    _cluster, _backend, app = _make(tmp_path)
    mcp = build_mcp(app)
    build_http_app(mcp, "127.0.0.1")
    assert mcp.session_manager.session_idle_timeout is None
    assert mcp.session_manager.max_sessions is None
    assert mcp.session_manager.max_request_body_size == sys.maxsize


@pytest.mark.skipif(_MCP_MISSING, reason="mcp is not installed")
async def test_http_request_over_four_mib_reaches_tool(tmp_path, monkeypatch):
    from httpx2 import ASGITransport, AsyncClient

    from chronomcp.server import build_http_app, build_mcp

    async def remember(_session, _operation, content, *_):
        return str(len(content))

    _cluster, _backend, app = _make(tmp_path)
    monkeypatch.setattr(app, "context_remember", remember)
    http_app = build_http_app(build_mcp(app), "127.0.0.1")
    payload = "x" * (4 * 1024 * 1024 + 1)
    async with http_app.router.lifespan_context(http_app), AsyncClient(
        transport=ASGITransport(app=http_app), base_url="http://127.0.0.1",
        headers={"accept": "application/json, text/event-stream"},
    ) as client:
        await _initialize_legacy_http(client, "/mcp")
        reply = await client.post("/mcp", json={
            "jsonrpc": "2.0", "id": 2, "method": "tools/call", "params": {
                "name": "context_remember",
                "arguments": {"session_handle": "h", "operation_id": "large", "content": payload},
            },
        })
        assert reply.status_code == 200, reply.text
        data = next(line.removeprefix("data: ") for line in reply.text.splitlines() if line.startswith("data: "))
        assert json.loads(data)["result"]["structuredContent"] == {"result": str(len(payload))}


@pytest.mark.skipif(_MCP_MISSING, reason="mcp is not installed")
async def test_server_reports_chronolog_mcp_version(tmp_path):
    from mcp.client import Client

    from chronomcp import __version__
    from chronomcp.server import build_mcp

    _cluster, _backend, app = _make(tmp_path)
    async with Client(build_mcp(app), mode="legacy") as client:
        assert client.server_info.name == "chronolog"
        assert client.server_info.version == __version__


@pytest.mark.skipif(_MCP_MISSING, reason="mcp is not installed")
def test_mcp_registers_chronolog_tools(tmp_path):
    from chronomcp.server import build_mcp

    _cluster, _backend, app = _make(tmp_path)
    mcp = build_mcp(app)
    assert mcp.name == "chronolog"
    listed = asyncio.run(mcp.list_tools())
    names = {tool.name for tool in listed}
    assert names == {
        "context_open",
        "context_close",
        "context_list",
        "context_status",
        "context_recall",
        "context_latest",
        "context_follow",
        "context_checkpoint",
        "context_remember",
        "context_reconcile",
        "context_search",
        "context_task_claim",
        "context_task_extend",
        "context_task_end",
        "context_tasks",
        "instance_list",
        "instance_control",
    }


_CHILD = textwrap.dedent(
    """
    import asyncio, json, os, sys

    from chronomcp.server import ChronologApp, build_mcp, serve_stdio
    from chronomcp.state import State
    from tests.fake_backend import FakeBackend, FakeCluster, bind_fake, open_state

    async def main():
        home, marker, result = sys.argv[1:4]
        cluster = FakeCluster()
        backend = FakeBackend(cluster)
        app = ChronologApp(backend, identity="writer-a", home=home, chronicle="chronolog", idle_close_s=0)
        opened = json.loads(await app.context_open(name="notes", create=True))
        app.state.record_unknown("self", "chronolog/notes", "op-1", "digest", 0)
        mcp = build_mcp(app)

        def ready():
            open(marker, "w").write(opened["session_handle"])

        await serve_stdio(mcp, app, ready=ready)
        again = open_state("writer-a", home)
        try:
            payload = {
                "holders": sorted(cluster.holders("chronolog", "notes")),
                "backend": backend.state,
                "writable": again.writable,
                "unresolved": again.unresolved("self", "chronolog/notes"),
            }
        finally:
            again.close()
        open(result, "w").write(json.dumps(payload))

    asyncio.run(main())
    """
)


@pytest.mark.skipif(_MCP_MISSING, reason="mcp is not installed")
async def test_stdio_eof_cancels_running_call(tmp_path):
    script = textwrap.dedent("""
        import asyncio, os, subprocess, sys

        from chronomcp.server import ChronologApp, build_mcp, serve_stdio
        from tests.fake_backend import FakeBackend, FakeCluster

        async def held_call(_chronicle):
            assert os.read(0, 1) == b""
            subprocess.run([sys.executable, "-c", 'import os; assert os.read(0, 1) == b""'],
                           check=True, timeout=2)
            print("call started", file=sys.stderr, flush=True)
            try:
                await asyncio.sleep(60)
            finally:
                print("call stopped", file=sys.stderr, flush=True)

        async def main():
            app = ChronologApp(FakeBackend(FakeCluster()), home=sys.argv[1], idle_close_s=0)
            app.context_list = held_call
            await serve_stdio(build_mcp(app), app)

        asyncio.run(main())
    """)
    proc = await asyncio.create_subprocess_exec(
        sys.executable, "-c", script, str(tmp_path),
        cwd=PLUGIN,
        env={**os.environ, "PYTHONPATH": str(PLUGIN / "src")},
        stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
    )

    async def send(message):
        proc.stdin.write((json.dumps(message) + "\n").encode())
        await proc.stdin.drain()

    try:
        await send(_INITIALIZE_REQUEST)
        initialized = await asyncio.wait_for(proc.stdout.readline(), 10)
        assert "result" in json.loads(initialized)
        await send({"jsonrpc": "2.0", "method": "notifications/initialized"})
        await send({"jsonrpc": "2.0", "id": 2, "method": "tools/call", "params": {"name": "context_list"}})
        await asyncio.wait_for(proc.stderr.readuntil(b"call started\n"), 5)
        proc.stdin.close()
        output, errors = await asyncio.wait_for(proc.communicate(), 5)
        assert proc.returncode == 0, errors.decode()
        assert b"call stopped\n" in errors
        assert output, "No response to the cancelled call"
        reply = json.loads(output)
        assert reply["id"] == 2
        assert reply["error"]["code"] == -32000
    finally:
        if proc.returncode is None:
            proc.kill()
            await proc.communicate()


@pytest.mark.skipif(_MCP_MISSING, reason="mcp is not installed")
@pytest.mark.parametrize("mode", ["eof", "sigterm", "sigint"])
@pytest.mark.slow
def test_stdio_stop_closes_sessions_and_flushes_state(tmp_path, mode):
    home = tmp_path / "home"
    marker = tmp_path / "ready"
    result = tmp_path / "result"
    proc = subprocess.Popen(
        [sys.executable, "-c", _CHILD, str(home), str(marker), str(result)],
        cwd=PLUGIN,
        env={**os.environ, "PYTHONPATH": str(PLUGIN / "src")},
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    deadline = time.monotonic() + 15
    while not marker.exists():
        if proc.poll() is not None or time.monotonic() > deadline:
            out, err = proc.communicate()
            raise AssertionError(f"child exited {proc.returncode} before ready\\n{out!r}\\n{err!r}")
        time.sleep(0.05)
    if mode == "eof":
        proc.stdin.close()
        proc.stdin = None
    elif mode == "sigterm":
        proc.send_signal(signal.SIGTERM)
    else:
        proc.send_signal(signal.SIGINT)
    try:
        proc.wait(timeout=15)
    except subprocess.TimeoutExpired:
        proc.kill()
        _out, err = proc.communicate()
        raise AssertionError(f"child timed out after {mode}\\n{err!r}")
    _out, err = proc.communicate()
    assert proc.returncode == 0, err.decode()
    body = json.loads(result.read_text())
    assert body["holders"] == []
    assert body["backend"] == "closed"
    assert body["writable"] is True
    assert body["unresolved"] == ["op-1"]


_HTTP_CHILD = textwrap.dedent(
    """
    import asyncio, json, os, sys

    from chronomcp.server import ChronologApp, build_mcp, serve_http
    from tests.fake_backend import FakeBackend, FakeCluster, open_state

    async def main():
        home, result, calling, port = sys.argv[1:5]
        cluster = FakeCluster()
        backend = FakeBackend(cluster)
        app = ChronologApp(backend, identity="writer-a", home=home, chronicle="chronolog", idle_close_s=0)
        stories = ("notes", "second")
        for story in stories:
            opened = json.loads(await app.context_open(name=story, create=True))
            assert opened["verdict"] == "open"
            assert cluster.holders("chronolog", story)
        app.state.record_unknown("self", "chronolog/notes", "op-1", "digest", 0)

        async def list_stories(_chronicle):
            with open(calling, "w"):
                pass
            await asyncio.sleep(30)

        app.context_list = list_stories
        mcp = build_mcp(app)
        real_shutdown = app.shutdown

        async def shutdown():
            await real_shutdown()
            again = open_state("writer-a", home)
            try:
                payload = {
                    "holders": sorted(client for story in stories for client in cluster.holders("chronolog", story)),
                    "backend": backend.state,
                    "writable": again.writable,
                    "unresolved": again.unresolved("self", "chronolog/notes"),
                }
            finally:
                again.close()
            with open(result, "w") as handle:
                handle.write(json.dumps(payload))
                handle.flush()
                os.fsync(handle.fileno())

        app.shutdown = shutdown

        await serve_http(mcp, app, "127.0.0.1", int(port))

    asyncio.run(main())
    """
)


def _free_port() -> int:
    import socket

    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


@contextlib.asynccontextmanager
async def _http_process(args, port, home):
    proc = subprocess.Popen(
        [sys.executable, *args],
        cwd=PLUGIN,
        env={**os.environ, "PYTHONPATH": str(PLUGIN / "src"), "CHRONOLOG_HOME": str(home)},
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    try:
        deadline = time.monotonic() + 15
        while True:
            try:
                _reader, writer = await asyncio.open_connection("127.0.0.1", port)
                writer.close()
                await writer.wait_closed()
                break
            except ConnectionRefusedError:
                if proc.poll() is not None or time.monotonic() >= deadline:
                    if proc.poll() is None:
                        proc.kill()
                    _out, err = proc.communicate(timeout=5)
                    pytest.fail(f"HTTP server did not start:\n{err.decode()}")
                await asyncio.sleep(0.05)
        yield proc, f"http://127.0.0.1:{port}/mcp"
    finally:
        if proc.poll() is None:
            proc.kill()
        proc.communicate(timeout=5)


@pytest.fixture
async def running_http(tmp_path):
    home = tmp_path / "home"
    result = tmp_path / "result"
    calling = tmp_path / "calling"
    port = _free_port()
    args = ["-c", _HTTP_CHILD, str(home), str(result), str(calling), str(port)]
    async with _http_process(args, port, home) as (proc, url):
        yield proc, url, result, calling


@contextlib.asynccontextmanager
async def _http_activity(url, activity, calling):
    from httpx2 import AsyncClient

    if activity == "idle":
        yield
        return

    accept = "application/json, text/event-stream"
    async with AsyncClient(headers={"accept": accept}, timeout=10) as client:
        meta = {}
        modern = activity in ("modern-call", "modern-listen")
        if activity in ("legacy-call", "legacy-get"):
            await _initialize_legacy_http(client, url)
        elif modern:
            client.headers["mcp-protocol-version"] = "2026-07-28"
            meta = {"_meta": {
                "io.modelcontextprotocol/protocolVersion": "2026-07-28",
                "io.modelcontextprotocol/clientCapabilities": {},
                "io.modelcontextprotocol/clientInfo": {"name": "test", "version": "1"},
            }}
        else:
            pytest.fail(f"Unknown HTTP activity: {activity!r}")
        if activity == "legacy-get":
            async with client.stream("GET", url, headers={"accept": "text/event-stream"}) as stream:
                assert stream.status_code == 200
                yield
        elif activity == "modern-listen":
            request = {"jsonrpc": "2.0", "id": 2, "method": "subscriptions/listen",
                       "params": {"notifications": {"toolsListChanged": True}, **meta}}
            async with client.stream("POST", url, headers={"mcp-method": "subscriptions/listen"},
                                     json=request) as stream:
                assert stream.status_code == 200
                assert stream.headers["content-type"].startswith("text/event-stream")
                # Keep the iterator alive until the server stops.
                lines = stream.aiter_lines()
                async for line in lines:
                    if line.startswith("data:"):
                        assert json.loads(line[5:])["method"] == "notifications/subscriptions/acknowledged"
                        break
                else:
                    pytest.fail("The listen stream closed before acknowledgment")
                yield
        else:
            if modern:
                client.headers.update({"mcp-method": "tools/call", "mcp-name": "context_list"})
            request = {"jsonrpc": "2.0", "id": 2, "method": "tools/call",
                       "params": {"name": "context_list", "arguments": {}, **meta}}
            call = asyncio.create_task(client.post(url, json=request))
            try:
                deadline = time.monotonic() + 10
                while not calling.exists() and not call.done() and time.monotonic() < deadline:
                    await asyncio.sleep(0.01)
                assert calling.exists() and not call.done()
                yield
            finally:
                call.cancel()
                await asyncio.gather(call, return_exceptions=True)


@pytest.mark.skipif(_MCP_MISSING, reason="mcp is not installed")
@pytest.mark.parametrize("stop", [signal.SIGTERM, signal.SIGINT], ids=["sigterm", "sigint"])
@pytest.mark.parametrize("activity", ["idle", "legacy-call", "legacy-get", "modern-call", "modern-listen"])
async def test_http_stop_closes_sessions_and_flushes_state(running_http, stop, activity):
    proc, url, result, calling = running_http
    async with _http_activity(url, activity, calling):
        proc.send_signal(stop)
        try:
            _out, err = await asyncio.to_thread(proc.communicate, timeout=10)
        except subprocess.TimeoutExpired:
            proc.kill()
            _out, err = proc.communicate(timeout=5)
            pytest.fail(f"HTTP server did not stop after {stop.name}:\n{err.decode()}")

    assert proc.returncode == -stop, err.decode()
    assert b"Exception in ASGI application" not in err, err.decode()
    body = json.loads(result.read_text())
    assert body["holders"] == []
    assert body["backend"] == "closed"
    assert body["writable"] is True
    assert body["unresolved"] == ["op-1"]


@pytest.mark.skipif(_MCP_MISSING, reason="mcp is not installed")
async def test_http_cli_exits_on_sigint_without_traceback(tmp_path):
    from mcp.client import Client

    config = tmp_path / "client.json"
    config.write_text('{"chrono_client": {}}')
    port = _free_port()
    args = ["-m", "chronomcp.server", "--transport", "http", "--port", str(port),
            "--client-conf", str(config), "--work-dir", str(tmp_path), "--identity", "writer-a"]
    async with _http_process(args, port, tmp_path / "home") as (proc, url):
        async with Client(url, read_timeout_seconds=10) as client:
            assert (await client.list_tools()).tools
        proc.send_signal(signal.SIGINT)
        _out, err = await asyncio.to_thread(proc.communicate, timeout=10)
        assert proc.returncode == -signal.SIGINT, err.decode()
        assert b"Traceback" not in err, err.decode()


@contextlib.asynccontextmanager
async def _modern_http_client(running_http):
    from mcp.client import Client

    _proc, url, _result, _calling = running_http
    async with Client(url, read_timeout_seconds=10) as client:
        assert client.protocol_version == "2026-07-28"
        yield client


@pytest.mark.skipif(_MCP_MISSING, reason="mcp is not installed")
async def test_modern_http_lists_tools(running_http):
    async with _modern_http_client(running_http) as client:
        assert len((await client.list_tools()).tools) == 17


@pytest.mark.skipif(_MCP_MISSING, reason="mcp is not installed")
async def test_modern_http_refuses_unknown_search_argument(running_http):
    async with _modern_http_client(running_http) as client:
        refused = await client.call_tool("context_search", {"kindz": ["failure"]})
    assert refused.is_error is False
    bad = json.loads(refused.content[0].text)
    assert bad["verdict"] == "invalid_argument"
    assert "kindz" in bad["message"]


@pytest.mark.skipif(_MCP_MISSING, reason="mcp is not installed")
async def test_modern_http_opens_story(running_http):
    async with _modern_http_client(running_http) as client:
        opened = await client.call_tool("context_open", {"name": "other", "create": True})
    assert _loads(opened.content[0].text)["verdict"] == "open"


def test_retrying_old_close_does_not_release_newer_session_hold(tmp_path, monkeypatch):
    monkeypatch.setattr(backend_module, "METADATA_RETRY_S", 0.01)
    cluster, backend, app = _make(tmp_path)

    async def scenario():
        first = _loads(await app.context_open(name="notes", agent="a", create=True))
        cluster.release_statuses.append(CL_ERR_RPC_CAPACITY)
        refused = _loads(await app.context_close(first["session_handle"]))
        second = _loads(await app.context_open(name="notes", agent="b", create=True, access="read_only"))
        releases_before = cluster.releases
        retried = _loads(await app.context_close(first["session_handle"]))
        releases_after = cluster.releases
        second_status = _loads(await app.context_status(session_handle=second["session_handle"]))
        held_after_retry = dict(backend.held())
        visor_after_retry = set(_holders(cluster, "chronolog", "notes"))
        closed_second = _loads(await app.context_close(second["session_handle"]))
        return (refused, second, releases_before, retried, releases_after,
                second_status, held_after_retry, visor_after_retry, closed_second)

    (refused, second, releases_before, retried, releases_after,
     second_status, held_after_retry, visor_after_retry, closed_second) = _run(scenario())
    assert refused["verdict"] == "unavailable"
    assert second["verdict"] == "open"
    assert retried["verdict"] == "closed"
    assert releases_after == releases_before
    assert second_status["sessions"][0]["state"] == "open"
    assert held_after_retry == {("chronolog", "notes"): 1}
    assert visor_after_retry == {backend.client_id}
    assert closed_second["verdict"] == "closed"
    assert backend.held() == {}
    assert _holders(cluster, "chronolog", "notes") == set()


def test_retrying_old_close_does_not_touch_newer_uncertain_release(tmp_path, monkeypatch):
    monkeypatch.setattr(backend_module, "METADATA_RETRY_S", 0.01)
    cluster, backend, app = _make(tmp_path)

    async def scenario():
        first = _loads(await app.context_open(name="notes", agent="a", create=True))
        cluster.release_statuses.append(CL_ERR_RPC_CAPACITY)
        assert _loads(await app.context_close(first["session_handle"]))["verdict"] == "unavailable"
        second = _loads(await app.context_open(name="notes", agent="b", create=True, access="read_only"))
        cluster.release_statuses.append(CL_ERR_RPC_CAPACITY)
        assert _loads(await app.context_close(second["session_handle"]))["verdict"] == "unavailable"
        releases_before = cluster.releases
        retried_first = _loads(await app.context_close(first["session_handle"]))
        releases_after = cluster.releases
        story_state_after = backend.story_state("chronolog", "notes")
        retried_second = _loads(await app.context_close(second["session_handle"]))
        return retried_first, releases_before, releases_after, story_state_after, retried_second

    retried_first, releases_before, releases_after, story_state_after, retried_second = _run(scenario())
    assert retried_first["verdict"] == "closed"
    assert releases_after == releases_before
    assert story_state_after == "uncertain"
    assert retried_second["verdict"] == "closed"
    assert _holders(cluster, "chronolog", "notes") == set()


def test_reopening_same_context_after_refused_close_does_not_reuse_unsettled_session(tmp_path, monkeypatch):
    monkeypatch.setattr(backend_module, "METADATA_RETRY_S", 0.01)
    cluster, backend, app = _make(tmp_path)

    async def scenario():
        first = _loads(await app.context_open(name="notes", agent="self", create=True))
        cluster.release_statuses.append(CL_ERR_RPC_CAPACITY)
        assert _loads(await app.context_close(first["session_handle"]))["verdict"] == "unavailable"
        reopened = _loads(await app.context_open(name="notes", agent="self", create=True))
        retried_old = _loads(await app.context_close(first["session_handle"]))
        writable_check = await app.require_writable(reopened["session_handle"])
        return first, reopened, retried_old, writable_check

    first, reopened, retried_old, writable_check = _run(scenario())
    assert reopened["verdict"] == "open"
    assert reopened["already_open"] is False
    assert reopened["session_handle"] != first["session_handle"]
    assert retried_old["verdict"] == "closed"
    assert writable_check is None
    assert backend.held() == {("chronolog", "notes"): 1}
    assert _holders(cluster, "chronolog", "notes") == {backend.client_id}


def test_writable_close_fsyncs_existing_state_and_read_only_does_not(tmp_path, monkeypatch):
    _cluster, _backend, app = _make(tmp_path)
    app.state.record_unknown("self", "chronolog/notes", "op-1", "digest", 0)

    async def scenario():
        writable = _loads(await app.context_open(name="notes", agent="w", create=True, access="read_write"))
        readonly = _loads(await app.context_open(name="notes", agent="r", create=True, access="read_only"))
        before = app.state.path.read_bytes()
        real_fsync = os.fsync
        calls: list[int] = []

        def spy_fsync(fd: int) -> None:
            calls.append(fd)
            real_fsync(fd)

        monkeypatch.setattr(os, "fsync", spy_fsync)
        ro_closed = _loads(await app.context_close(readonly["session_handle"]))
        ro_fsyncs = len(calls)
        rw_closed = _loads(await app.context_close(writable["session_handle"]))
        rw_fsyncs = len(calls) - ro_fsyncs
        return before, ro_closed, ro_fsyncs, rw_closed, rw_fsyncs

    before, ro_closed, ro_fsyncs, rw_closed, rw_fsyncs = _run(scenario())
    assert ro_closed["verdict"] == "closed"
    assert ro_fsyncs == 0
    assert rw_closed["verdict"] == "closed"
    assert rw_fsyncs >= 1
    assert app.state.path.read_bytes() == before


def test_writable_close_fails_if_state_fsync_fails_and_retry_succeeds(tmp_path, monkeypatch):
    cluster, _backend, app = _make(tmp_path)
    app.state.record_unknown("self", "chronolog/notes", "op-1", "digest", 0)

    async def scenario():
        writable = _loads(await app.context_open(name="notes", create=True, access="read_write"))
        real_fsync = os.fsync
        fail_once = [True]

        def flaky_fsync(fd: int) -> None:
            if fail_once[0]:
                fail_once[0] = False
                raise OSError(errno.EIO, "simulated fsync failure")
            real_fsync(fd)

        monkeypatch.setattr(os, "fsync", flaky_fsync)
        failed = _loads(await app.context_close(writable["session_handle"]))
        releases_after_fail = cluster.releases
        mid = _loads(await app.context_status(session_handle=writable["session_handle"]))
        retried = _loads(await app.context_close(writable["session_handle"]))
        releases_after_retry = cluster.releases
        return failed, releases_after_fail, mid, retried, releases_after_retry

    failed, releases_after_fail, mid, retried, releases_after_retry = _run(scenario())
    assert failed["verdict"] != "closed"
    assert mid["sessions"][0]["state"] == "open"
    assert retried["verdict"] == "closed"
    assert releases_after_retry == releases_after_fail


def test_manual_close_joins_idle_close_running_on_another_event_loop(tmp_path):
    clock = Clock()
    cluster, _backend, app = _make(tmp_path, idle_close_s=10, clock=clock)

    async def scenario():
        opened = _loads(await app.context_open(name="notes", create=True))
        clock.now = 11.0
        cluster.gate_metadata()
        idle_errors: list[BaseException] = []

        def run_idle():
            try:
                asyncio.run(app.close_idle())
            except BaseException as exc:
                idle_errors.append(exc)

        thread = threading.Thread(target=run_idle)
        thread.start()
        deadline = time.monotonic() + 5
        while cluster.metadata_waiting == 0:
            if time.monotonic() > deadline:
                cluster.open_metadata()
                thread.join(timeout=5)
                raise AssertionError("idle close did not reach the metadata gate")
            await asyncio.sleep(0.01)

        async def release_gate():
            await asyncio.sleep(0.05)
            cluster.open_metadata()

        unblock = asyncio.create_task(release_gate())
        try:
            closed = _loads(await app.context_close(opened["session_handle"]))
        finally:
            cluster.open_metadata()
            await unblock
            thread.join(timeout=5)
        return closed, idle_errors

    closed, idle_errors = _run(scenario())
    assert idle_errors == []
    assert closed["verdict"] == "closed"
    assert cluster.releases == 1
    assert _holders(cluster, "chronolog", "notes") == set()


def test_idle_close_rechecks_deadline_after_first_release_blocks(tmp_path):
    clock = Clock()
    cluster, backend, app = _make(tmp_path, idle_close_s=10, clock=clock)

    async def scenario():
        first = _loads(await app.context_open(name="notes", create=True))
        second = _loads(await app.context_open(name="other", create=True))
        clock.now = 11.0
        cluster.gate_metadata()
        idle_task = asyncio.create_task(app.close_idle())
        deadline = time.monotonic() + 5
        while cluster.metadata_waiting == 0:
            if time.monotonic() > deadline:
                cluster.open_metadata()
                await idle_task
                raise AssertionError("idle close did not reach the metadata gate")
            await asyncio.sleep(0.01)
        await app.context_status(session_handle=second["session_handle"])
        cluster.open_metadata()
        await idle_task
        first_status = _loads(await app.context_status(session_handle=first["session_handle"]))
        second_status = _loads(await app.context_status(session_handle=second["session_handle"]))
        return first_status, second_status

    first_status, second_status = _run(scenario())
    assert first_status["sessions"][0]["state"] == "closed"
    assert second_status["sessions"][0]["state"] == "open"
    assert _holders(cluster, "chronolog", "notes") == set()
    assert _holders(cluster, "chronolog", "other") == {backend.client_id}
    assert backend.held() == {("chronolog", "other"): 1}


def test_shutdown_reports_unresolved_teardown_to_stderr_when_budget_exhausted(tmp_path, capsys):
    cluster, backend, app = _make(tmp_path)
    app.shutdown_budget_s = 0.06
    app.shutdown_retry_pause_s = 0.01

    async def scenario():
        await app.context_open(name="notes", create=True)
        await app.context_open(name="other", create=True, access="read_only")
        cluster.release_statuses.extend([CL_ERR_RPC_CAPACITY] * 50)
        cluster.disconnect_statuses.extend([CL_ERR_DEADLINE_EXCEEDED] * 50)
        await app.shutdown()

    _run(scenario())
    err = capsys.readouterr().err
    assert backend.teardown_settled is False
    assert cluster.disconnects >= 2
    assert "chronolog/notes" in err
    assert "chronolog/other" in err
    assert "CL_ERR_DEADLINE_EXCEEDED" in err
    assert "CL_ERR_RPC_CAPACITY" in err
    still_locked = open_state("writer-a", tmp_path)
    try:
        assert still_locked.writable is False
    finally:
        still_locked.close()

    cluster.release_statuses.clear()
    cluster.disconnect_statuses.clear()
    _run(app.shutdown())
    assert backend.teardown_settled is True
    assert _holders(cluster, "chronolog", "notes") == set()
    assert _holders(cluster, "chronolog", "other") == set()


_UNRESOLVED_STDIO_CHILD = textwrap.dedent(
    """
    import asyncio, json, sys

    from chronomcp.backend import CL_ERR_DEADLINE_EXCEEDED, CL_ERR_RPC_CAPACITY
    from chronomcp.server import ChronologApp, build_mcp, serve_stdio
    from tests.fake_backend import FakeBackend, FakeCluster, bind_fake, open_state

    async def main():
        home, marker = sys.argv[1:3]
        cluster = FakeCluster()
        backend = FakeBackend(cluster)
        app = ChronologApp(
            backend, identity="writer-a", home=home, chronicle="chronolog", idle_close_s=0,
            shutdown_budget_s=0.06, shutdown_retry_pause_s=0.01,
        )
        opened = json.loads(await app.context_open(name="notes", create=True))
        cluster.release_statuses.extend([CL_ERR_RPC_CAPACITY] * 50)
        cluster.disconnect_statuses.extend([CL_ERR_DEADLINE_EXCEEDED] * 50)
        mcp = build_mcp(app)

        def ready():
            open(marker, "w").write(opened["session_handle"])

        await serve_stdio(mcp, app, ready=ready)

    asyncio.run(main())
    """
)


@pytest.mark.skipif(_MCP_MISSING, reason="mcp is not installed")
@pytest.mark.slow
def test_stdio_stop_reports_unresolved_teardown_on_stderr_before_exit(tmp_path):
    home = tmp_path / "home"
    marker = tmp_path / "ready"
    proc = subprocess.Popen(
        [sys.executable, "-c", _UNRESOLVED_STDIO_CHILD, str(home), str(marker)],
        cwd=PLUGIN,
        env={**os.environ, "PYTHONPATH": str(PLUGIN / "src")},
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    deadline = time.monotonic() + 15
    while not marker.exists():
        if proc.poll() is not None or time.monotonic() > deadline:
            out, err = proc.communicate()
            raise AssertionError(f"child exited {proc.returncode} before ready\\n{out!r}\\n{err!r}")
        time.sleep(0.05)
    proc.send_signal(signal.SIGTERM)
    try:
        _out, err = proc.communicate(timeout=15)
    except subprocess.TimeoutExpired:
        proc.kill()
        _out, err = proc.communicate()
        raise AssertionError(f"child timed out after sigterm\\n{err!r}")
    assert proc.returncode == 0
    text = err.decode("utf-8", errors="replace")
    assert "chronolog/notes" in text
    assert "CL_ERR_DEADLINE_EXCEEDED" in text
    assert "CL_ERR_RPC_CAPACITY" in text


def test_cancelled_duplicate_open_releases_extra_hold_token(tmp_path):
    cluster, backend, app = _make(tmp_path)

    async def scenario():
        loop = asyncio.get_running_loop()
        executor = concurrent.futures.ThreadPoolExecutor(max_workers=1)
        loop.set_default_executor(executor)
        try:
            real_ensure = app._ensure_acquired
            both_acquired = asyncio.Event()
            release_second = asyncio.Event()
            acquired_count = 0
            second_holder: list[asyncio.Task[str]] = []

            async def gated_ensure(chronicle, story, create):
                nonlocal acquired_count
                res = await real_ensure(chronicle, story, create)
                acquired_count += 1
                if acquired_count == 2:
                    both_acquired.set()
                await both_acquired.wait()
                if second_holder and asyncio.current_task() is second_holder[0]:
                    await release_second.wait()
                return res

            app._ensure_acquired = gated_ensure
            first = asyncio.create_task(app.context_open(name="notes", agent="self", create=True))
            second = asyncio.create_task(app.context_open(name="notes", agent="self", create=True))
            second_holder.append(second)
            opened = _loads(await first)
            assert backend.held() == {("chronolog", "notes"): 2}

            cluster.gate_metadata()
            blocker = asyncio.create_task(app.context_list())
            deadline = time.monotonic() + 2.0
            while cluster.metadata_waiting == 0:
                if time.monotonic() > deadline:
                    raise AssertionError("list did not reach metadata gate")
                await asyncio.sleep(0.01)

            release_second.set()
            await asyncio.sleep(0.05)
            second.cancel()
            with pytest.raises(asyncio.CancelledError):
                await second

            cluster.open_metadata()
            await blocker

            closed = _loads(await app.context_close(opened["session_handle"]))
            deadline = time.monotonic() + 0.5
            while backend.held() and time.monotonic() < deadline:
                await asyncio.sleep(0.01)
            return closed, dict(backend.held()), set(_holders(cluster, "chronolog", "notes"))
        finally:
            cluster.open_metadata()
            executor.shutdown(wait=True)

    closed, held, visor = _run(asyncio.wait_for(scenario(), timeout=5.0))
    assert closed["verdict"] == "closed"
    assert held == {}
    assert visor == set()


def test_shutdown_checks_release_deadline_before_starting_each_retry(tmp_path):
    cluster, backend, app = _make(tmp_path)
    app.shutdown_budget_s = 0.16
    app.shutdown_retry_pause_s = 0.01

    async def scenario():
        await app.context_open(name="notes", create=True)
        await app.context_open(name="other", create=True)
        cluster.release_statuses.extend([CL_ERR_RPC_CAPACITY] * 10)
        real_release = backend.release_hold_sync
        calls: list[tuple[str, float]] = []
        started_at = [0.0]

        def slow_first_retry(chronicle, story, token, **kwargs):
            elapsed = time.monotonic() - started_at[0]
            calls.append((story, elapsed))
            result = real_release(chronicle, story, token, **kwargs)
            if len(calls) == 3:
                time.sleep(0.10)
            return result

        backend.release_hold_sync = slow_first_retry
        started_at[0] = time.monotonic()
        await app.shutdown()
        return calls

    calls = _run(asyncio.wait_for(scenario(), timeout=5.0))
    stories = [story for story, _elapsed in calls]
    assert stories == ["notes", "other", "notes"]
    assert all(elapsed < 0.08 for _story, elapsed in calls[2:])


def test_close_worker_start_failure_leaves_close_and_shutdown_retryable(tmp_path, monkeypatch):
    cluster, backend, app = _make(tmp_path)

    async def scenario():
        first = _loads(await app.context_open(name="notes", create=True))
        second = _loads(await app.context_open(name="other", create=True))
        real_start = threading.Thread.start
        fail_next = [True]

        def flaky_start(self):
            if fail_next[0]:
                fail_next[0] = False
                raise RuntimeError("can't start new thread")
            return real_start(self)

        monkeypatch.setattr(threading.Thread, "start", flaky_start)
        with pytest.raises(RuntimeError, match="can't start new thread"):
            await app.context_close(first["session_handle"])

        retried = _loads(await asyncio.wait_for(app.context_close(first["session_handle"]), timeout=0.5))

        fail_next[0] = True
        with pytest.raises(RuntimeError, match="can't start new thread"):
            await app.context_close(second["session_handle"])

        await asyncio.wait_for(app.shutdown(), timeout=0.5)
        return retried

    retried = _run(asyncio.wait_for(scenario(), timeout=5.0))
    assert retried["verdict"] == "closed"
    assert backend.teardown_settled is True
    assert backend.held() == {}
    assert _holders(cluster, "chronolog", "notes") == set()
    assert _holders(cluster, "chronolog", "other") == set()


def test_orphan_hold_survives_worker_start_failure_and_shutdown_cleans_it(tmp_path, monkeypatch):
    cluster, backend, app = _make(tmp_path)

    async def scenario():
        real_ensure = app._ensure_acquired
        both_acquired = asyncio.Event()
        release_second = asyncio.Event()
        acquired_count = 0
        second_holder: list[asyncio.Task[str]] = []

        async def gated_ensure(chronicle, story, create):
            nonlocal acquired_count
            res = await real_ensure(chronicle, story, create)
            acquired_count += 1
            if acquired_count == 2:
                both_acquired.set()
            await both_acquired.wait()
            if second_holder and asyncio.current_task() is second_holder[0]:
                await release_second.wait()
            return res

        app._ensure_acquired = gated_ensure
        first = asyncio.create_task(app.context_open(name="notes", agent="self", create=True))
        second = asyncio.create_task(app.context_open(name="notes", agent="self", create=True))
        second_holder.append(second)
        opened = _loads(await first)
        assert backend.held() == {("chronolog", "notes"): 2}

        real_start = threading.Thread.start
        fail_next = [True]

        def flaky_start(self):
            if fail_next[0]:
                fail_next[0] = False
                raise RuntimeError("can't start orphan thread")
            return real_start(self)

        monkeypatch.setattr(threading.Thread, "start", flaky_start)
        release_second.set()
        with pytest.raises(RuntimeError, match="can't start orphan thread"):
            await second

        closed = _loads(await app.context_close(opened["session_handle"]))
        assert closed["verdict"] == "closed"
        assert backend.held() == {("chronolog", "notes"): 1}

        await app.shutdown()
        return dict(backend.held()), set(_holders(cluster, "chronolog", "notes")), backend.teardown_settled

    held, visor, settled = _run(asyncio.wait_for(scenario(), timeout=5.0))
    assert settled is True
    assert held == {}
    assert visor == set()


def test_shutdown_retry_cutoff_is_atomic_with_inflight_close_completion(tmp_path):
    cluster, backend, app = _make(tmp_path)
    app.shutdown_budget_s = 0.16
    app.shutdown_retry_pause_s = 0.01

    async def scenario():
        first = _loads(await app.context_open(name="notes", create=True))
        second = _loads(await app.context_open(name="other", create=True))
        second_session = app._sessions[second["session_handle"]]
        cluster.release_statuses.extend([CL_ERR_RPC_CAPACITY] * 10)
        real_release = backend.release_hold_sync
        real_close = app._close_session
        calls: list[tuple[str, float]] = []
        started_at = [0.0]
        injected_fut: list[concurrent.futures.Future] = []

        def slow_first_retry(chronicle, story, token, **kwargs):
            elapsed = time.monotonic() - started_at[0]
            calls.append((story, elapsed))
            result = real_release(chronicle, story, token, **kwargs)
            if len(calls) == 3:
                time.sleep(0.10)
                # Simulate a concurrent close finishing right after shutdown's pre-check.
                dummy = concurrent.futures.Future()
                with app._lock:
                    second_session.close_future = dummy
                injected_fut.append(dummy)
            return result

        async def racing_close(session, *args, **kwargs):
            if session is second_session and injected_fut:
                with app._lock:
                    if session.close_future is injected_fut[0]:
                        session.close_future = None
                injected_fut.clear()
            return await real_close(session, *args, **kwargs)

        backend.release_hold_sync = slow_first_retry
        app._close_session = racing_close
        started_at[0] = time.monotonic()
        await app.shutdown()
        assert first["session_handle"] in app._sessions
        return calls

    calls = _run(asyncio.wait_for(scenario(), timeout=5.0))
    stories = [story for story, _elapsed in calls]
    assert stories == ["notes", "other", "notes"]


@pytest.mark.slow
def test_idle_thread_survives_worker_start_failure_and_retries_next_scan(tmp_path, monkeypatch, capsys):
    clock = Clock()
    cluster, backend, app = _make(tmp_path, idle_close_s=0.05, clock=clock)

    async def scenario():
        await app.context_open(name="notes", create=True)
        clock.now = 1.0
        real_start = threading.Thread.start
        failed_once = [False]

        def flaky_close_start(self):
            if self.name.startswith("chronolog-mcp-close-") and not failed_once[0]:
                failed_once[0] = True
                raise RuntimeError("can't start idle close worker")
            return real_start(self)

        monkeypatch.setattr(threading.Thread, "start", flaky_close_start)
        app.start_background()
        try:
            deadline = time.monotonic() + 2.5
            while time.monotonic() < deadline:
                if not app.idle_thread.is_alive():
                    raise AssertionError("idle thread died after worker start failure")
                if not backend.held():
                    break
                await asyncio.sleep(0.02)
            alive_after = app.idle_thread.is_alive()
            held_after = dict(backend.held())
            visor_after = set(_holders(cluster, "chronolog", "notes"))
            return failed_once[0], alive_after, held_after, visor_after
        finally:
            await app.shutdown()

    failed_once, alive_after, held_after, visor_after = _run(asyncio.wait_for(scenario(), timeout=5.0))
    assert failed_once is True
    assert alive_after is True
    assert held_after == {}
    assert visor_after == set()
    assert "can't start idle close worker" in capsys.readouterr().err


def test_cancelled_acquire_with_failed_undo_thread_stays_tracked_as_orphan(tmp_path, monkeypatch):
    cluster, backend, app = _make(tmp_path)

    async def scenario():
        loop = asyncio.get_running_loop()
        real_acquire_sync = backend._acquire_sync
        real_start = threading.Thread.start
        fail_undo = [False]
        first_task: list[asyncio.Task[str]] = []
        cancel_done = threading.Event()

        def flaky_start(self):
            if fail_undo[0]:
                fail_undo[0] = False
                raise RuntimeError("can't start undo thread")
            return real_start(self)

        def hook_acquire_sync(chronicle, story, attempt=None, create=True):
            status = real_acquire_sync(chronicle, story, attempt, create)
            if first_task and not cancel_done.is_set():
                fail_undo[0] = True
                loop.call_soon_threadsafe(first_task[0].cancel)
                cancel_done.wait(timeout=2.0)
            return status

        monkeypatch.setattr(threading.Thread, "start", flaky_start)
        backend._acquire_sync = hook_acquire_sync

        task = asyncio.create_task(app.context_open(name="notes", agent="a", create=True))
        first_task.append(task)
        try:
            await task
            raise AssertionError("expected cancelled open")
        except asyncio.CancelledError:
            cancel_done.set()
        except BaseException:
            cancel_done.set()
            raise

        second = _loads(await app.context_open(name="notes", agent="b", create=True, access="read_only"))
        closed = _loads(await app.context_close(second["session_handle"]))
        assert closed["verdict"] == "closed"
        assert len(app._orphan_holds) == 1

        await app.close_idle()
        return dict(backend.held()), set(_holders(cluster, "chronolog", "notes")), dict(app._orphan_holds)

    held, visor, orphans = _run(asyncio.wait_for(scenario(), timeout=5.0))
    assert held == {}
    assert visor == set()
    assert orphans == {}


def test_shutdown_orphan_retry_cutoff_is_atomic_with_inflight_completion(tmp_path):
    cluster, backend, app = _make(tmp_path)
    app.shutdown_budget_s = 0.16
    app.shutdown_retry_pause_s = 0.01

    async def scenario():
        assert await backend.ensure_story("chronolog", "notes") == 0
        assert await backend.ensure_story("chronolog", "other") == 0
        first_acq = await backend.acquire_hold("chronolog", "notes")
        second_acq = await backend.acquire_hold("chronolog", "other")
        app._register_orphan("chronolog", "notes", first_acq.token)
        app._register_orphan("chronolog", "other", second_acq.token)
        second_orphan = app._orphan_holds[second_acq.token]
        cluster.release_statuses.extend([CL_ERR_RPC_CAPACITY] * 10)
        real_release = backend.release_hold_sync
        real_release_orphan = app._release_orphan
        calls: list[str] = []
        injected_fut: list[concurrent.futures.Future] = []

        def slow_first_retry(chronicle, story, token, **kwargs):
            calls.append(story)
            result = real_release(chronicle, story, token, **kwargs)
            if len(calls) == 3:
                time.sleep(0.10)
                dummy = concurrent.futures.Future()
                with app._lock:
                    second_orphan.close_future = dummy
                injected_fut.append(dummy)
            return result

        async def racing_release_orphan(orphan, *args, **kwargs):
            if orphan is second_orphan and injected_fut:
                with app._lock:
                    if orphan.close_future is injected_fut[0]:
                        orphan.close_future = None
                injected_fut.clear()
            return await real_release_orphan(orphan, *args, **kwargs)

        backend.release_hold_sync = slow_first_retry
        app._release_orphan = racing_release_orphan
        await app.shutdown()
        return calls

    calls = _run(asyncio.wait_for(scenario(), timeout=5.0))
    assert calls == ["notes", "other", "notes"]


# context_search

_HEAD = ["verdict", "answer_complete", "has_more", "next_cursor", "searched_from", "searched_through",
         "replacements_checked_from",
         "replacements_checked_through", "not_covered", "events"]


def _server(tmp_path, cluster, identity):
    from chronomcp.server import ChronologApp

    app = ChronologApp(FakeBackend(cluster), identity=identity, chronicle="chronolog", home=tmp_path,
                       idle_close_s=0.0, work_dir=str(tmp_path / "work"), wall_ns=cluster.clock.now_ns)
    bind_fake(app)
    return app


async def _write(app, story, operation_id, **fields):
    opened = json.loads(await app.context_open(name=story, create=True))
    written = json.loads(await app.context_remember(
        opened["session_handle"], operation_id, fields.pop("content", operation_id), **fields))
    assert written["verdict"] == "durable", written
    await app.context_close(opened["session_handle"])
    return written["receipt"]


async def _seed(cluster, app, story, *times, record=b"record", kind="failure"):
    """Store events with chosen times, which a write through the server cannot choose."""
    opened = json.loads(await app.context_open(name=story, create=True, access="read_only"))
    await app.context_close(opened["session_handle"])
    for index, at in enumerate(times):
        stored = cluster._chronicles["chronolog"][story]
        cluster._store(stored, Event(at, 7, len(stored.events) + index, record, Fields(kind)), "keeper-1")


async def _search(app, **arguments):
    raw = await app.context_search(**arguments)
    body = json.loads(raw)
    assert body["json_bytes"] == len(raw.encode("utf-8"))
    return body


def _held(cluster):
    return {(chronicle, story): set(found.holders) for chronicle, stories in cluster._chronicles.items()
            for story, found in stories.items() if found.holders}


def _row(receipt, operation_id, *, kind, actor_identity, attributes, links, replaced_by, final=True):
    story, at = receipt["story"], receipt["time"]
    client, index = receipt["client_id"], receipt["index"]
    return {
        "id": receipt,
        "at": encode_at(f"chronolog/{story}", int(at), int(client), int(index)),
        "content_type": "text/plain; charset=utf-8",
        "content": {"encoding": "utf8", "data": operation_id},
        "kind": kind,
        "actor": f'agent-context/v1:["{actor_identity}","self"]',
        "links": links,
        "attributes": attributes,
        "story": story,
        "final": final,
        "replaced_by": replaced_by,
    }


def test_context_search_result_and_empty_answer_as_a_whole(tmp_path):
    cluster = FakeCluster()
    writer = _server(tmp_path, cluster, "writer-a")
    reader = _server(tmp_path, cluster, "writer-b")

    async def scenario():
        cause = await _write(writer, "runs", "cause")
        cluster.clock.advance(1)
        old = await _write(writer, "notes", "old", kind="failure", attributes={"exit_code": 137},
                           links=[{"type": "caused_by", "event_id": cause}])
        cluster.clock.advance(1)
        fix = await _write(writer, "fixes", "new", kind="fix",
                           links=[{"type": "replaces", "event_id": old}])
        cluster.clock.advance(60)
        since, until = str(int(cause["time"])), str(int(fix["time"]) + 1)
        found = await _search(reader, kinds=["failure"], since=since, until=until)
        empty = await _search(reader, kinds=["nothing"], until=until)
        return cause, old, fix, since, until, found, empty

    cause, old, fix, since, until, found, empty = _run(scenario())
    checked = str(cluster.clock.now_ns() - 16 * NS)
    expected = {
        "verdict": "complete", "answer_complete": True, "has_more": False, "next_cursor": None,
        "searched_from": since, "searched_through": until,
        "replacements_checked_from": str(int(old["time"]) - 60 * NS), "replacements_checked_through": checked,
        "not_covered": [],
        "events": [_row(old, "old", kind="failure", actor_identity="writer-a", attributes={"exit_code": "137"},
                        links=[{"type": "caused_by", "event_id": {"chronicle": "chronolog", **cause}}],
                        replaced_by=[{"chronicle": "chronolog", **fix}])],
    }
    expected["json_bytes"] = found["json_bytes"]
    assert list(found) == [*_HEAD, "json_bytes"]
    assert found == expected
    assert empty == {
        "verdict": "complete", "answer_complete": True, "has_more": False, "next_cursor": None,
        "searched_from": "0", "searched_through": until,
        "replacements_checked_from": str(cluster.clock.now_ns()),
        "replacements_checked_through": str(cluster.clock.now_ns()), "not_covered": [], "events": [],
        "json_bytes": empty["json_bytes"],
    }
    assert _held(cluster) == {}


def test_context_search_full_view_and_event_ids_pass_back(tmp_path):
    cluster = FakeCluster()
    writer = _server(tmp_path, cluster, "writer-a")

    async def scenario():
        old = await _write(writer, "notes", "old", kind="failure", trace_id="t")
        cluster.clock.advance(1)
        await _write(writer, "fixes", "new", kind="fix", links=[{"type": "replaces", "event_id": old}])
        cluster.clock.advance(60)
        first = (await _search(writer, kinds=["failure"], view="full"))["events"][0]
        again = (await _search(writer, event_ids=first["replaced_by"]))["events"]
        return first, again

    first, again = _run(scenario())
    assert (first["trace_id"], first["operation_id"]) == ("t", "old")
    assert "follow_token" in first
    assert [event["content"]["data"] for event in again] == ["new"]


def test_context_search_finds_another_identity_and_turns_final(tmp_path):
    cluster = FakeCluster()
    writer = _server(tmp_path, cluster, "writer-a")
    reader = _server(tmp_path, cluster, "writer-b")

    async def scenario():
        cause = await _write(writer, "runs", "cause")
        cluster.clock.advance(20)
        wrote = await _write(writer, "notes", "op", kind="failure", attributes={"exit_code": 137},
                             links=[{"type": "caused_by", "event_id": cause}])
        filters = [{"kinds": ["failure"]}, {"attributes": {"exit_code": "137"}},
                   {"link_to": [{"type": "caused_by", "event_id": cause}]}]
        # A write is stamped with the clock's time, and until (now) is exclusive.
        cluster.clock.advance(1)
        early = [await _search(reader, **one) for one in filters]
        cluster.clock.advance(30)
        late = [await _search(reader, **one) for one in filters]
        return wrote, early, late

    wrote, early, late = _run(scenario())
    for body in early:
        assert [(e["id"], e["final"]) for e in body["events"]] == [(wrote, False)]
        assert body["answer_complete"] is False
        assert body["verdict"] == f"complete through {body['searched_through']}"
    for body in late:
        assert [(e["id"], e["final"]) for e in body["events"]] == [(wrote, True)]


def test_context_search_until_searched_from_gives_every_match_once_under_a_byte_limit(tmp_path):
    cluster = FakeCluster()
    app = _server(tmp_path, cluster, "writer-a")
    now = cluster.clock.now_ns()
    times = [now - 100 * NS, now - 101 * NS, now - 102 * NS]

    async def scenario():
        await _seed(cluster, app, "a", times[0], times[1], times[1], times[2], record=b"x" * 300)
        await _seed(cluster, app, "b", times[1], times[2], record=b"y" * 300)
        pages = []
        until = None
        while True:
            page = await _search(app, kinds=["failure"], until=until, since=str(now - 200 * NS),
                                 max_json_bytes=2048)
            pages.append(page)
            if not page["has_more"]:
                return pages
            until = page["searched_from"]
            assert len(pages) < 10

    pages = _run(scenario())
    ids = [tuple(event["id"].values()) for page in pages for event in page["events"]]
    assert len(ids) == len(set(ids)) == 6
    # The four events of one time cannot be split, so their page alone is over the limit and says so.
    assert [len(page["events"]) for page in pages] == [1, 3, 2]
    assert "json_overrun" not in pages[0] and pages[1]["json_overrun"] == "events of one time exceed max_json_bytes"
    for page in pages[:-1]:
        assert page["answer_complete"] is False
        assert page["verdict"].startswith("incomplete: results cut at ")
        assert page["searched_from"] == page["events"][-1]["id"]["time"]
    assert all(page["json_bytes"] <= 2048 for page in (pages[0], pages[2]))


def test_context_search_byte_cut_keeps_replacement_marks(tmp_path):
    cluster = FakeCluster()
    writer = _server(tmp_path, cluster, "writer-a")

    async def scenario():
        older = await _write(writer, "notes", "older", kind="failure", content="x" * 600)
        cluster.clock.advance(1)
        newest = await _write(writer, "notes", "newest", kind="failure", content="y" * 600)
        cluster.clock.advance(1)
        await _write(writer, "fixes", "fix", kind="fix", links=[{"type": "replaces", "event_id": newest}])
        cluster.clock.advance(60)
        return older, newest, await _search(writer, kinds=["failure"], until="now", max_json_bytes=1800)

    older, newest, body = _run(scenario())
    # The range is the one that was read, which began before the row the reply dropped.
    assert body["replacements_checked_from"] == str(int(older["time"]) - 60 * NS)
    assert body["json_bytes"] <= 1800
    assert [event["id"] for event in body["events"]] == [newest]
    assert [key["story"] for key in body["events"][0]["replaced_by"]] == ["fixes"]
    assert (body["has_more"], body["answer_complete"], body["searched_from"]) == (True, False, newest["time"])


def test_context_search_max_results_cut_and_metadata_overrun(tmp_path):
    cluster = FakeCluster()
    app = _server(tmp_path, cluster, "writer-a")
    now = cluster.clock.now_ns()

    async def scenario():
        await _seed(cluster, app, "a", now - 100 * NS, now - 101 * NS)
        cut = await _search(app, kinds=["failure"], until="now", max_results=1)
        empty = await _search(app, kinds=["failure"], stories=[f"missing-{i}-{'m' * 60}" for i in range(20)],
                              max_json_bytes=1024)
        return cut, empty

    cut, empty = _run(scenario())
    assert cut["verdict"] == f"incomplete: results cut at {cut['searched_from']}"
    assert empty["events"] == []
    assert empty["json_overrun"] == "metadata exceeds max_json_bytes"
    assert empty["verdict"].startswith("incomplete: ") and "(not_found)" in empty["verdict"]
    assert "and 15 more stories" in empty["verdict"]
    assert empty["not_covered"][0]["reason"] == "not_found"
    assert len(empty["not_covered"]) == 20


def test_context_search_names_a_missing_story_that_no_event_id_names(tmp_path):
    cluster = FakeCluster()
    app = _server(tmp_path, cluster, "writer-a")

    async def scenario():
        receipt = await _write(app, "a", "op", kind="failure")
        cluster.clock.advance(60)
        return await _search(app, stories=["a", "missing"], event_ids=[receipt], until="now")

    body = _run(scenario())
    assert [event["content"]["data"] for event in body["events"]] == ["op"]
    assert body["not_covered"] == [{"story": "missing", "reason": "not_found"}]
    assert body["answer_complete"] is False
    assert body["verdict"] == "incomplete: missing (not_found)"


def test_context_search_refusal_keeps_the_byte_limit_of_the_call(tmp_path):
    app = _server(tmp_path, FakeCluster(), "writer-a")
    name = "c" * 1400

    async def scenario():
        cut = await _search(app, kinds=["failure"], chronicle=name, max_json_bytes=1024)
        whole = await _search(app, kinds=["failure"], chronicle=name)
        return cut, whole

    cut, whole = _run(scenario())
    assert cut["verdict"] == whole["verdict"] == "not_found"
    assert cut["json_bytes"] <= 1024 and "json_overrun" not in cut
    assert "c" * 64 in cut["message"] and name not in cut["message"]
    # A name is cut only when the message would not fit.
    assert name in whole["message"]


def test_context_search_does_not_decode_records_that_cannot_fit(tmp_path, monkeypatch):
    from chronomcp import server

    cluster = FakeCluster()
    app = _server(tmp_path, cluster, "writer-a")
    now = cluster.clock.now_ns()
    decoded = []
    real = server.decode
    monkeypatch.setattr(server, "decode", lambda event: decoded.append(event.time) or real(event))

    async def scenario():
        newest = now - 100 * NS
        await _seed(cluster, app, "a", newest, newest, *(now - (101 + i) * NS for i in range(30)),
                    record=b"x" * 4096)
        return await _search(app, kinds=["failure"], until="now", max_results=50, max_json_bytes=1024)

    body = _run(scenario())
    assert [int(e["id"]["time"]) for e in body["events"]] == [now - 100 * NS] * 2
    assert body["json_overrun"] == "events of one time exceed max_json_bytes"
    assert decoded == [now - 100 * NS] * 2


def test_context_search_stops_inside_an_older_group_that_cannot_fit(tmp_path, monkeypatch):
    from chronomcp import server

    cluster = FakeCluster()
    app = _server(tmp_path, cluster, "writer-a")
    now = cluster.clock.now_ns()
    newest, older = now - 100 * NS, now - 101 * NS
    decoded = []
    real = server.decode
    monkeypatch.setattr(server, "decode", lambda event: decoded.append(event.time) or real(event))

    async def scenario():
        await _seed(cluster, app, "a", newest)
        await _seed(cluster, app, "b", older, older, older, older, record=b"x" * 4096)
        return await _search(app, kinds=["failure"], until="now", max_json_bytes=2048)

    body = _run(scenario())
    assert [int(e["id"]["time"]) for e in body["events"]] == [newest]
    assert "json_overrun" not in body
    assert decoded == [newest, older]


def test_context_search_answer_is_the_same_as_when_every_row_was_formatted(monkeypatch):
    from chronomcp import server
    from chronomcp.search import SearchAnswer, SearchResult
    from chronomcp.search_query import parse_search

    def every_row(chronicle, results, view, budget):
        return {id(row): server._search_row(chronicle, row, view) for row in results}

    random = Random(5)
    seen = set()
    for _ in range(600):
        limit = random.randint(1, 14)
        budget = random.choice([1024, 2000, 4000, 8000, 100000])
        query = parse_search("chronolog", None, ["failure"], None, None, None, None, None, "100", limit, budget,
                             random.choice(["compact", "full"]), default_chronicle=None, now_ns=1000)
        results = [
            SearchResult(Event(random.randint(1, 6), 7, index, b"x" * random.choice([0, 20, 300, 1500, 9000])),
                         random.choice("ab"), random.random() < 0.8)
            for index in range(random.randint(0, 12))
        ]
        answer = SearchAnswer(results, 0, random.choice([[], [("c", "deadline")]]), *random.choice([(None, None), (900, 1000)]),
                              0, 100, True, [], True, False)
        answer.cut(limit)
        for row in answer.results:
            if random.random() < 0.3:
                row.replaced_by = [EventKey("chronolog", "fixes", 50, 7, 0)]
        answer.results.sort(key=lambda row: bool(row.replaced_by))
        new = server._finish_search(query, answer, 1000, budget)
        with monkeypatch.context() as old:
            old.setattr(server, "_search_rows", every_row)
            assert server._finish_search(query, answer, 1000, budget) == new
        body = json.loads(new)
        seen.add((body.get("json_overrun"), len(body["events"]) < len(answer.results)))
    # Everything fits, a cut, and a newest group over the limit with and without older rows.
    assert {(None, False), (None, True), ("single event exceeds max_json_bytes", True),
            ("events of one time exceed max_json_bytes", True)} <= seen


def test_context_search_answers_within_its_deadline_and_names_what_is_missing(tmp_path, monkeypatch):
    cluster = FakeCluster()
    app = _server(tmp_path, cluster, "writer-a")
    app.timeout_s = 0.3

    async def scenario():
        await _write(app, "notes", "op", kind="failure")

        async def never(*args, **kwargs):
            await asyncio.sleep(30)

        monkeypatch.setattr(app.backend, "replay", never)
        started = time.monotonic()
        body = await _search(app, kinds=["failure"])
        return body, time.monotonic() - started

    body, elapsed = _run(scenario())
    assert elapsed < 2
    assert body["events"] == []
    assert body["not_covered"] == [{"story": "notes", "reason": "deadline"}]
    assert body["has_more"] is True
    assert body["verdict"].startswith("incomplete: notes (deadline); not searched before ")


def test_context_search_answers_within_its_deadline_while_connecting(tmp_path, monkeypatch):
    app = _server(tmp_path, FakeCluster(), "writer-a")
    app.timeout_s = 0.3
    release = threading.Event()
    monkeypatch.setattr(app, "_connect_leased", lambda own: release.wait(30))

    async def scenario():
        started = time.monotonic()
        body = await _search(app, kinds=["failure"])
        elapsed = time.monotonic() - started
        release.set()
        return body, elapsed

    body, elapsed = _run(scenario())
    assert elapsed < 2
    assert (body["verdict"], body["answer_complete"]) == ("timeout", False)


def test_context_search_on_a_read_only_server(tmp_path):
    cluster = FakeCluster()
    writer = _server(tmp_path, cluster, "writer-a")
    reader = _server(tmp_path, cluster, None)

    async def scenario():
        await _write(writer, "notes", "op", kind="failure")
        cluster.clock.advance(1)
        return await _search(reader, kinds=["failure"])

    assert [e["content"]["data"] for e in _run(scenario())["events"]] == ["op"]
    assert _held(cluster) == {}


def test_context_search_refusals_leave_no_hold(tmp_path):
    cluster = FakeCluster()
    app = _server(tmp_path, cluster, "writer-a")

    async def scenario():
        await _write(app, "notes", "op", kind="failure")
        acquired = cluster.acquires
        refused = [
            await _search(app),
            await _search(app, kinds=["failure"], view="wide"),
            await _search(app, kinds=["failure"], chronicle="absent"),
        ]
        cluster.portal_up = False
        down = _server(tmp_path / "other", cluster, None)
        refused.append(await _search(down, kinds=["failure"]))
        return acquired, refused

    acquired, refused = _run(scenario())
    assert [body["verdict"] for body in refused] == ["invalid_argument", "invalid_argument", "not_found", "unbound"]
    assert "at least one of" in refused[0]["message"]
    assert refused[1]["message"] == "view must be compact or full"
    assert "absent" in refused[2]["message"]
    for body in refused:
        assert "events" not in body and body["session_handle"] is None
        assert body["answer_complete"] is False
    assert cluster.acquires == acquired
    assert _held(cluster) == {}


@pytest.mark.parametrize("lost", [False, True], ids=["refused listing", "lost connection"])
def test_context_search_that_failed_is_not_complete(tmp_path, monkeypatch, lost):
    app = _server(tmp_path, FakeCluster(), "writer-a")

    async def failing(chronicle):
        if lost:
            raise BackendUnbound("the connection is gone")
        return ListResult(CL_ERR_RPC_CAPACITY, [])

    monkeypatch.setattr(app.backend, "list_stories", failing)
    body = _run(_search(app, kinds=["failure"]))
    assert body["verdict"] == ("unbound" if lost else "unavailable")
    assert body["answer_complete"] is False


def test_context_search_leaves_a_session_on_the_same_story_working(tmp_path):
    cluster = FakeCluster()
    app = _server(tmp_path, cluster, "writer-a")

    async def scenario():
        opened = json.loads(await app.context_open(name="notes", create=True))
        handle = opened["session_handle"]
        await app.context_remember(handle, "one", "one", kind="failure")
        cluster.clock.advance(1)
        found = await _search(app, kinds=["failure"])
        written = json.loads(await app.context_remember(handle, "two", "two", kind="failure"))
        cluster.clock.advance(20)
        recalled = json.loads(await app.context_recall(handle))
        return found, written, recalled

    found, written, recalled = _run(scenario())
    assert len(found["events"]) == 1
    assert written["verdict"] == "durable"
    assert len(recalled["events"]) == 2
    assert set(_held(cluster)) == {("chronolog", "notes")}


def test_context_search_keeps_an_unsettled_release_as_an_orphan(tmp_path, monkeypatch):
    monkeypatch.setattr(backend_module, "METADATA_RETRY_S", 0.01)
    cluster = FakeCluster()
    app = _server(tmp_path, cluster, "writer-a")
    callbacks = []
    acquire = app.backend.acquire_hold

    async def record(chronicle, story, **options):
        callbacks.append(options)
        return await acquire(chronicle, story, **options)

    async def scenario():
        await _write(app, "notes", "op", kind="failure")
        monkeypatch.setattr(app.backend, "acquire_hold", record)
        cluster.release_statuses.append(CL_ERR_RPC_CAPACITY)
        await _search(app, kinds=["failure"])
        return [(orphan.chronicle, orphan.story) for orphan in app._orphan_holds.values()]

    assert _run(scenario()) == [("chronolog", "notes")]
    assert callbacks == [{"create": False, "on_orphan": app._register_orphan, "on_orphan_settled": app._clear_orphan}]


def test_context_search_leaves_no_story_acquired_when_the_server_closes(tmp_path, monkeypatch):
    cluster = FakeCluster()
    app = _server(tmp_path, cluster, "writer-a")

    async def scenario():
        await _write(app, "notes", "op", kind="failure")
        reading, resume = asyncio.Event(), asyncio.Event()
        replay = app.backend.replay

        async def gated(*args, **kwargs):
            reading.set()
            await resume.wait()
            return await replay(*args, **kwargs)

        monkeypatch.setattr(app.backend, "replay", gated)
        searching = asyncio.ensure_future(_search(app, kinds=["failure"]))
        await asyncio.wait([searching, asyncio.ensure_future(reading.wait())], return_when=asyncio.FIRST_COMPLETED)
        assert reading.is_set(), searching.result()
        assert set(_held(cluster)) == {("chronolog", "notes")}
        shutting = asyncio.ensure_future(app.shutdown(budget_s=1))
        await asyncio.sleep(0.1)
        resume.set()
        await shutting
        body = await searching
        after = await _search(app, kinds=["failure"])
        return body, after

    body, after = _run(scenario())
    assert body["verdict"] != "complete"
    assert after["verdict"] == "unbound"
    assert _held(cluster) == {}


def test_only_events_of_one_time_may_exceed_the_budget_together():
    rows = [{"id": {"time": "5"}, "data": "x" * 100}, {"id": {"time": "5"}, "data": "y" * 100}]
    payload = result("ok", True, events=rows)
    with pytest.raises(ValueError):
        finalize_result(payload, 100)
    assert json.loads(finalize_result(payload, 1024, one_time=True))["events"] == rows
    over = json.loads(finalize_result(payload, 200, one_time=True))
    assert over["json_overrun"] == "events of one time exceed max_json_bytes"
    with pytest.raises(ValueError):
        finalize_result(result("ok", True, events=[rows[0], {"id": {"time": "6"}}]), 100, one_time=True)
