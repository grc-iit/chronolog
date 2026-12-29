"""Memories stored with event fields: receipts, limits, retries across 3.10.0, and what the reads show."""
from __future__ import annotations

import errno
import json
import os

import pytest

from chronomcp.backend import (
    CL_ERR_DURABILITY_UNKNOWN,
    CL_ERR_OUTCOME_UNCONFIRMED,
    CL_SUCCESS,
    Event,
    EventKey,
    Fields,
    Link,
    WriteResult,
)
from chronomcp.envelope import Memory, decode, digest_v1, encode
from chronomcp.results import COMPACT_OMITTED
from chronomcp.search import search
from chronomcp.search_query import parse_search
from chronomcp.state import state_directory
from chronomcp.tokens import decode_at, decode_follow
from tests import data_3_10_0 as old
from tests.fake_backend import NS, FakeBackend, FakeCluster
from tests.test_envelope import REFUSED
from tests.test_remember import MonoClock, _loads, _make, _run

STORY = ("chronolog", "notes")
ACTOR = 'agent-context/v1:["team/planner","self"]'
LINK = {"type": "caused_by", "event_id": {"story": "runs", "time": "17", "client_id": "18", "index": "19"}}


async def _open(app, name="notes", **kwargs):
    body = _loads(await app.context_open(name=name, create=True, **kwargs))
    assert body["verdict"] == "open", body
    return body["session_handle"]


async def _remember(app, handle, operation_id, content="body", **kwargs):
    return _loads(await app.context_remember(
        session_handle=handle, operation_id=operation_id, content=content, **kwargs))


async def _reconcile(app, handle, *operation_ids):
    return _loads(await app.context_reconcile(session_handle=handle, operation_ids=list(operation_ids)))["operations"]


def _recorded(app, operation_id):
    return app.state.operation("self", "chronolog/notes", operation_id)


def _id(event, story="notes"):
    return {"story": story, "time": str(event.time), "client_id": str(event.client_id), "index": str(event.index)}


# 1. Receipts


@pytest.mark.parametrize(("durability", "status", "outcome", "acknowledged"), [
    ("durable", CL_SUCCESS, "DURABLE", True),
    ("accepted", CL_SUCCESS, "RAM_ONLY_MAY_VANISH", True),
    ("durable", CL_ERR_DURABILITY_UNKNOWN, "UNKNOWN", False),
])
def test_receipt_is_the_event_id_and_a_retry_repeats_it(tmp_path, durability, status, outcome, acknowledged):
    cluster, _backend, app = _make(tmp_path)

    async def scenario():
        h = await _open(app)
        cluster.script_write(status)
        first = await _remember(app, h, "op", durability=durability)
        return first, await _remember(app, h, "op", durability=durability)

    first, retry = _run(scenario())
    stored, = cluster.stored(*STORY)
    # Index 0 is a real index.
    assert first["receipt"] == _id(stored) and stored.index == 0 and stored.client_id > 0
    assert first["outcome"] == outcome and first["original_ack_received"] is acknowledged
    assert retry == {key: value for key, value in first.items() if key != "message"} | {
        "json_bytes": retry["json_bytes"]}

    # A new server process has only the state file.
    _run(app.shutdown())
    _cluster, _backend, app = _make(tmp_path, cluster=cluster)

    async def restarted():
        return await _remember(app, await _open(app), "op", durability=durability)

    assert _run(restarted())["receipt"] == first["receipt"]
    assert cluster.write_calls == 1


@pytest.mark.parametrize("status", [CL_SUCCESS, CL_ERR_DURABILITY_UNKNOWN, CL_ERR_OUTCOME_UNCONFIRMED])
def test_receipt_of_a_backend_without_the_identity(tmp_path, status):
    """Zeros mean unknown. They are not shown and not recorded as an identity."""
    _cluster, backend, app = _make(tmp_path)
    time = 0 if status == CL_ERR_OUTCOME_UNCONFIRMED else 55

    async def scenario():
        h = await _open(app)
        backend._native_write = lambda *args: WriteResult(status, time)
        return await _remember(app, h, "op"), await _remember(app, h, "op")

    first, retry = _run(scenario())
    expected = {"story": "notes", "time": "55", "client_id": None, "index": None} if status == CL_SUCCESS else None
    assert first["receipt"] == retry["receipt"] == expected
    recorded = _recorded(app, "op")
    assert (recorded["time"], recorded["client_id"], recorded["index"]) == (time or None, None, None)


def test_an_unknown_write_without_a_time_has_no_identity(tmp_path):
    """The native write reports its client id also when the event's time is 0. That does not name an event."""
    _cluster, backend, app = _make(tmp_path)

    async def scenario():
        h = await _open(app)
        backend._native_write = lambda *args: WriteResult(CL_ERR_DURABILITY_UNKNOWN, 0, 1001, 0)
        return await _remember(app, h, "op"), await _remember(app, h, "op")

    first, retry = _run(scenario())
    assert first["outcome"] == "UNKNOWN" and first["receipt"] is retry["receipt"] is None
    recorded = _recorded(app, "op")
    assert (recorded["time"], recorded["client_id"], recorded["index"]) == (None, None, None)


def test_a_write_the_state_file_missed_has_a_receipt_only_with_the_full_identity(tmp_path, monkeypatch):
    """The outcome is unknown, so a receipt is the full event id or None."""
    _cluster, backend, app = _make(tmp_path)

    def disk_full(*args, **kwargs):
        raise OSError(errno.ENOSPC, "disk full on step 3")

    async def scenario():
        h = await _open(app)
        backend._native_write = lambda *args: WriteResult(CL_SUCCESS, 55)
        monkeypatch.setattr(app.state, "record_outcome", disk_full)
        return await _remember(app, h, "op")

    answer = _run(scenario())
    assert "disk full" in answer["message"] and answer["outcome"] == "UNKNOWN"
    assert answer["receipt"] is None


def test_unconfirmed_write_is_unknown_until_it_is_reconciled(tmp_path):
    cluster, _backend, app = _make(tmp_path)

    async def scenario():
        h = await _open(app)
        cluster.script_write(CL_ERR_OUTCOME_UNCONFIRMED)
        first = await _remember(app, h, "op")
        cluster.clock.advance(20)
        report, = await _reconcile(app, h, "op")
        return first, report

    first, report = _run(scenario())
    assert (first["verdict"], first["stored"], first["receipt"]) == ("unknown; call context_reconcile", "unknown", None)
    assert report["outcome"] == "LANDED" and report["event_id"] == _id(cluster.stored(*STORY)[0])


def test_reconcile_reports_the_recorded_identity(tmp_path):
    cluster, _backend, app = _make(tmp_path)

    async def scenario():
        h = await _open(app)
        await _remember(app, h, "done")
        cluster.script_write(CL_ERR_DURABILITY_UNKNOWN, None)
        lost = await _remember(app, h, "lost")
        before = await _reconcile(app, h, "done", "lost")
        cluster.clock.advance(20)
        after = await _reconcile(app, h, "lost")
        return lost, before, after

    lost, (done, unknown), (absent,) = _run(scenario())
    stored, = cluster.stored(*STORY)
    assert done["outcome"] == "LANDED" and done["event_id"] == _id(stored)
    position = decode_at(done["at"], expected_story="chronolog/notes")
    assert (position.time, position.client_id, position.index) == stored[:3]
    follow = decode_follow(done["landed"], expected_story="chronolog/notes")
    assert (follow.time, follow.has_id, follow.client_id, follow.index) == (stored.time, True, *stored[1:3])
    # The id of an unknown write names an event that may not exist, so there is no position to read from.
    assert unknown["outcome"] == "UNKNOWN" and unknown["event_id"] == lost["receipt"] is not None
    assert (unknown["at"], unknown["landed"]) == (None, None)
    assert absent["outcome"] == "ABSENT" and absent["event_id"] is None


def test_blocked_reconcile_reports_the_recorded_identity(tmp_path):
    cluster, _backend, app = _make(tmp_path, timeout_s=0.1)

    async def scenario():
        h = await _open(app)
        await _remember(app, h, "done")
        cluster.gate_writes()
        try:
            slow = await _remember(app, h, "slow")
            assert slow["stored"] == "unknown"
            return await _reconcile(app, h, "done", "slow")
        finally:
            cluster.open_writes()

    done, slow = _run(scenario())
    assert done["event_id"] == _id(cluster.stored(*STORY)[0]) and done["at"] and done["landed"]
    assert slow["outcome"] == "UNKNOWN" and slow["event_id"] is None


# 2. Limits


ARGUMENTS = {"op": "operation_id"}
TOOL_REFUSED = {
    name: ({ARGUMENTS.get(key, key): value for key, value in changes.items()}, message)
    for name, (changes, message) in REFUSED.items() if not {"actor", "chronicle", "op"} & set(changes)
}


@pytest.mark.parametrize(("arguments", "message"), TOOL_REFUSED.values(), ids=TOOL_REFUSED)
def test_a_value_over_a_limit_is_refused_before_it_is_recorded(tmp_path, arguments, message):
    cluster, backend, app = _make(tmp_path)
    # The fake does not count a write that it refuses with -2.
    sent, native_write = [], backend._native_write
    backend._native_write = lambda *args: sent.append(args) or native_write(*args)

    async def scenario():
        h = await _open(app)
        before = app.state.path.read_bytes()
        refused = await _remember(app, h, **{"operation_id": "op", **arguments})
        assert not sent and app.state.path.read_bytes() == before
        # The id is free: the corrected memory is a new operation.
        return refused, await _remember(app, h, "op")

    refused, corrected = _run(scenario())
    assert (refused["verdict"], refused["stored"], refused["outcome"]) == ("rejected", "rejected", "REJECTED")
    assert message in refused["message"] and refused["receipt"] is None
    assert corrected["stored"] == "durable" and cluster.write_calls == 1


@pytest.mark.parametrize(("identity", "agent"), [("i" * 229, "self"), ("i" * 169, "a" * 64)])
def test_an_actor_over_its_limit_names_identity_and_agent(tmp_path, identity, agent):
    """The actor is agent-context/v1:["identity","agent"], 24 bytes with both names empty. These have 257."""
    cluster, _backend, app = _make(tmp_path, identity=identity)

    async def scenario():
        h = await _open(app, agent=agent)
        before = app.state.path.read_bytes()
        refused = await _remember(app, h, "op")
        assert app.state.path.read_bytes() == before
        return refused, await _remember(app, await _open(app, agent=agent[:-1]), "op")

    refused, shorter = _run(scenario())
    assert refused["stored"] == "rejected"
    assert "the server's identity and the session's agent" in refused["message"]
    assert "256 bytes" in refused["message"]
    assert shorter["stored"] == "durable" and cluster.write_calls == 1


def test_a_refused_value_is_answered_while_another_write_is_in_flight(tmp_path):
    cluster, _backend, app = _make(tmp_path, timeout_s=0.1)

    async def scenario():
        h = await _open(app)
        cluster.gate_writes()
        try:
            await _remember(app, h, "slow")
            return await _remember(app, h, "op", kind="k" * 65)
        finally:
            cluster.open_writes()

    assert "kind must be at most 64 bytes" in _run(scenario())["message"]


# 3. Operations of 3.10.0

ANSWERS_3_10_0 = {
    "durable": ("durable", "DURABLE", "durable"),
    "accepted": ("ram_only_may_vanish", "RAM_ONLY_MAY_VANISH", "ram_only_may_vanish"),
    "rejected": ("rejected", "REJECTED", "rejected"),
    "landed": ("landed", "LANDED", "ram_only_may_vanish"),
    "absent": ("absent; pass resend_after_absent=true to send again", "ABSENT", "rejected"),
    "permanent": ("unknown; call context_reconcile", "UNKNOWN", "unknown"),
    "timed": ("unknown; call context_reconcile", "UNKNOWN", "unknown"),
    "untimed": ("unknown; call context_reconcile", "UNKNOWN", "unknown"),
}
# The same arguments with one value changed.
OTHER_CONTENT = {
    "op": [{"attributes": {"exit_code": 138}}, {"attributes": {"exit_code": "137"}}, {"content": "x"}, {"links": []}],
    "old": [{"attributes": {"": 2}}, {"content": "x"}, {"links": []}, {"attributes": {}, "links": []}],
}


def _old_state(home):
    directory = state_directory("team/planner", home)
    directory.mkdir(parents=True)
    os.chmod(directory, 0o700)
    path = directory / "state.json"
    path.write_text(old.STATE, encoding="utf-8")
    os.chmod(path, 0o600)


async def _upgraded(tmp_path, **kwargs):
    """This server on the state file and the events that 3.10.0 left, 20 s later."""
    _old_state(tmp_path)
    cluster, backend, app = _make(tmp_path, **kwargs)
    cluster.clock.set_ns(old.CLOCK_NS + 20 * NS)
    h = await _open(app)
    story = cluster._chronicles["chronolog"]["notes"]
    for time, index, record in old.RECORDS:
        cluster._store(story, Event(time, old.CLIENT_ID, index, record.encode()), "keeper-1")
    return cluster, backend, app, h


@pytest.mark.parametrize("outcome", ANSWERS_3_10_0)
@pytest.mark.parametrize("prefix", ["op", "old"])
def test_a_retry_of_an_operation_of_3_10_0(tmp_path, prefix, outcome):
    """Recognised by its arguments, also when a write would refuse them now. Other content is still refused."""
    arguments = old.FAILURE if prefix == "op" else old.REFUSED_TODAY
    operation_id = f"{prefix}-{outcome}"

    async def scenario():
        cluster, _backend, app, h = await _upgraded(tmp_path)
        recorded = _recorded(app, operation_id)
        retry = await _remember(app, h, operation_id, **arguments)
        others = [await _remember(app, h, operation_id, **{**arguments, **change}) for change in OTHER_CONTENT[prefix]]
        assert _recorded(app, operation_id) == recorded
        assert cluster.write_calls == 0
        return recorded, retry, others

    recorded, retry, others = _run(scenario())
    assert (retry["verdict"], retry["outcome"], retry["stored"]) == ANSWERS_3_10_0[outcome]
    assert retry["permanently_unknown"] is (outcome == "permanent")
    # 3.10.0 did not record the client id and index, and gave a receipt only for an acknowledged write.
    assert retry["receipt"] == (
        {"story": "notes", "time": str(recorded["time"]), "client_id": None, "index": None}
        if outcome in ("durable", "accepted") else None)
    for other in others:
        assert (other["stored"], other["outcome"], other["receipt"]) == ("rejected", "REJECTED", None)
    assert "operation_id reused with other content" in others[-1]["message"]


@pytest.mark.parametrize("prefix", ["op", "old"])
def test_a_reconcile_finds_the_events_of_3_10_0(tmp_path, prefix):
    arguments = old.FAILURE if prefix == "op" else old.REFUSED_TODAY
    unresolved = [f"{prefix}-{outcome}" for outcome in ("timed", "untimed", "permanent")]
    mono = MonoClock(0.0)

    async def scenario():
        cluster, _backend, app, h = await _upgraded(tmp_path, monotonic=mono)
        reports = {item["operation_id"]: item for item in await _reconcile(app, h, *unresolved, f"{prefix}-durable")}
        retry = await _remember(app, h, unresolved[0], **arguments)
        cluster.clock.advance(60)
        mono.now = 100.0
        lost, = await _reconcile(app, h, unresolved[2])
        return cluster, reports, retry, lost

    cluster, reports, retry, lost = _run(scenario())
    events = {decode(event).op: event for event in cluster.stored(*STORY)}
    for operation_id in unresolved[:2]:
        assert reports[operation_id]["outcome"] == "LANDED"
        assert reports[operation_id]["event_id"] == _id(events[operation_id])
    # The retry now has the id that the reconcile read.
    assert retry["outcome"] == "LANDED" and retry["receipt"] == _id(events[unresolved[0]])
    # No event has this id. It is not taken for another operation with the same digest.
    assert reports[unresolved[2]]["outcome"] == "UNKNOWN" and lost["outcome"] == "ABSENT"
    # Nothing recorded the client id and index of this one.
    durable = reports[f"{prefix}-durable"]
    assert (durable["outcome"], durable["event_id"], durable["at"]) == ("LANDED", None, None)


def test_an_operation_of_3_10_0_is_sent_again_as_version_2(tmp_path):
    async def scenario():
        cluster, _backend, app, h = await _upgraded(tmp_path)
        before = _recorded(app, "op-absent")["digest"]
        other = await _remember(app, h, "op-absent", resend_after_absent=True,
                                **{**old.FAILURE, "attributes": {"exit_code": 138}})
        assert _recorded(app, "op-absent")["digest"] == before
        sent = await _remember(app, h, "op-absent", resend_after_absent=True, **old.FAILURE)
        assert _recorded(app, "op-absent")["digest"] != before
        # The record now has the digest of what is stored, for which 137 and "137" are the same.
        retries = [await _remember(app, h, "op-absent", **{**old.FAILURE, "attributes": {"exit_code": value}})
                   for value in (137, "137", 138)]
        return cluster, other, sent, retries

    cluster, other, sent, retries = _run(scenario())
    assert "operation_id reused with other content" in other["message"]
    assert sent["outcome"] == "DURABLE" and cluster.write_calls == 1
    event = cluster.stored(*STORY)[-1]
    assert decode(event).version == 2 and decode(event).op == "op-absent"
    assert event.fields == Fields("failure", ACTOR, {"exit_code": "137"},
                                  (Link("caused_by", EventKey("chronolog", "runs", 17, 18, 19)),))
    assert [retry["receipt"] for retry in retries] == [_id(event), _id(event), None]
    assert "operation_id reused with other content" in retries[2]["message"]


@pytest.mark.parametrize("lands", ["version 2", "version 1"])
def test_reconcile_of_an_operation_of_3_10_0_that_was_sent_again(tmp_path, lands):
    """The new write is unconfirmed. Its own event is found, and so is a late event of the first attempt."""
    async def scenario():
        cluster, _backend, app, h = await _upgraded(tmp_path)
        cluster.script_write(CL_ERR_OUTCOME_UNCONFIRMED, 0 if lands == "version 2" else None)
        sent = await _remember(app, h, "op-absent", resend_after_absent=True, **old.FAILURE)
        assert sent["outcome"] == "UNKNOWN"
        if lands == "version 1":
            record = old.RECORDS[3][2].replace('"op-durable"', '"op-absent"')
            late = Event(cluster.clock.now_ns(), old.CLIENT_ID, 6, record.encode())
            cluster._store(cluster._chronicles["chronolog"]["notes"], late, "keeper-1")
        cluster.clock.advance(20)
        report, = await _reconcile(app, h, "op-absent")
        return report, cluster.stored(*STORY)[-1]

    report, event = _run(scenario())
    assert decode(event).version == int(lands[-1])
    assert report["outcome"] == "LANDED" and report["event_id"] == _id(event)


@pytest.mark.parametrize(("version", "outcome"), [(1, "LANDED"), (2, "ABSENT")])
def test_only_a_version_1_event_matches_a_digest_of_3_10_0(tmp_path, version, outcome):
    """The same memory in both forms. An operation with the old digest was sent by 3.10.0, as version 1."""
    cluster, _backend, app = _make(tmp_path)
    memory = Memory("op", "failure", ACTOR, "text/plain; charset=utf-8", "srun failed", {}, [])
    record, fields = encode(memory)
    if version == 1:
        record, fields = json.dumps({
            "chronolog_mcp": 1, "op": "op", "kind": "failure", "actor": ACTOR, "ct": "text/plain; charset=utf-8",
            "enc": "utf8", "body": "srun failed", "attrs": {}, "links": [], "trace": "", "span": ""}), Fields()

    async def scenario():
        h = await _open(app)
        event = Event(cluster.clock.now_ns(), old.CLIENT_ID, 0, record.encode(), fields)
        app.state.record_unknown("self", "chronolog/notes", "op", digest_v1(memory), floor=0)
        app.state.record_outcome("self", "chronolog/notes", "op", "unknown", time=event.time)
        cluster._store(cluster._chronicles["chronolog"]["notes"], event, "keeper-1")
        cluster.clock.advance(20)
        return await _reconcile(app, h, "op")

    report, = _run(scenario())
    assert report["outcome"] == outcome


def _left_by_3_10_0(cluster, app, operation_id, digest, record, *, timed):
    """An unknown operation in the state file, and its event."""
    event = Event(cluster.clock.now_ns(), old.CLIENT_ID, 0, record.encode())
    app.state.record_unknown("self", "chronolog/notes", operation_id, digest, floor=0)
    if timed:
        app.state.record_outcome("self", "chronolog/notes", operation_id, "unknown", time=event.time)
    cluster._store(cluster._chronicles["chronolog"]["notes"], event, "keeper-1")


@pytest.mark.parametrize("timed", [True, False], ids=["timed", "untimed"])
@pytest.mark.parametrize("version", [1, 2])
@pytest.mark.parametrize(
    ("operation_id", "content", "record", "digest"), old.BASE64, ids=[item[0] for item in old.BASE64])
def test_a_reconcile_finds_content_stored_as_base64(tmp_path, operation_id, content, record, digest, version, timed):
    """An event reported absent would be sent again and stored twice."""
    cluster, _backend, app = _make(tmp_path)

    async def scenario():
        h = await _open(app)
        if version == 1:
            _left_by_3_10_0(cluster, app, operation_id, digest, record, timed=timed)
        else:
            cluster.script_write(CL_ERR_DURABILITY_UNKNOWN if timed else CL_ERR_OUTCOME_UNCONFIRMED)
            assert (await _remember(app, h, operation_id, content))["outcome"] == "UNKNOWN"
        cluster.clock.advance(20)
        report, = await _reconcile(app, h, operation_id)
        return report, await _remember(app, h, operation_id, content, resend_after_absent=True)

    report, retry = _run(scenario())
    event, = cluster.stored(*STORY)
    assert (decode(event).version, decode(event).encoding) == (version, "base64")
    assert report["outcome"] == retry["outcome"] == "LANDED"
    assert report["event_id"] == retry["receipt"] == _id(event)


@pytest.mark.parametrize("position", [0, 1], ids=["kind null", "kind empty"])
def test_an_operation_of_3_10_0_with_an_actor_over_the_limit(tmp_path, position):
    """3.10.0 had no limit on the actor, and null and "" were two kinds."""
    operation_id, kind, record, digest = old.LONG_ACTOR[position]
    other_kind = old.LONG_ACTOR[1 - position][1]
    cluster, _backend, app = _make(tmp_path, identity=old.LONG_IDENTITY)

    async def scenario():
        h = await _open(app)
        _left_by_3_10_0(cluster, app, operation_id, digest, record, timed=True)
        retry = await _remember(app, h, operation_id, "srun failed", kind=kind)
        other = await _remember(app, h, operation_id, "srun failed", kind=other_kind)
        cluster.clock.advance(20)
        report, = await _reconcile(app, h, operation_id)
        return retry, other, report, await _remember(app, h, operation_id, "srun failed", kind=kind)

    retry, other, report, landed = _run(scenario())
    event, = cluster.stored(*STORY)
    assert (retry["stored"], retry["outcome"]) == ("unknown", "UNKNOWN")
    assert (other["stored"], other["outcome"]) == ("rejected", "REJECTED")
    assert report["outcome"] == landed["outcome"] == "LANDED"
    assert report["event_id"] == landed["receipt"] == _id(event)


def test_a_refused_memory_of_3_10_0_is_not_sent_again(tmp_path):
    async def scenario():
        cluster, _backend, app, h = await _upgraded(tmp_path)
        before = app.state.path.read_bytes()
        refused = await _remember(app, h, "old-absent", resend_after_absent=True, **old.REFUSED_TODAY)
        assert app.state.path.read_bytes() == before
        return cluster, refused

    cluster, refused = _run(scenario())
    assert (refused["verdict"], refused["outcome"]) == ("rejected", "REJECTED")
    assert "attributes key '' must be 1 to 256 bytes" in refused["message"]
    assert cluster.write_calls == 0


def test_arguments_stored_the_same_are_one_operation(tmp_path):
    cluster, _backend, app = _make(tmp_path)
    number = {"attributes": {"exit_code": 137}, "kind": None, "links": [LINK]}
    text = {"attributes": {"exit_code": "137"}, "kind": "",
            "links": [{"type": "caused_by", "event_id": {"chronicle": "chronolog", **LINK["event_id"]}}]}

    async def scenario():
        h = await _open(app)
        return [await _remember(app, h, "op", **arguments) for arguments in (number, text, number)]

    first, *retries = _run(scenario())
    assert [retry["receipt"] for retry in retries] == [first["receipt"]] * 2
    assert cluster.write_calls == 1


# 4. Reads


async def _read_all(app, handle, view):
    """The same events from context_recall, context_latest and context_follow."""
    recalled = _loads(await app.context_recall(handle, view=view))["events"]
    latest = _loads(await app.context_latest(handle, n=len(recalled), view=view))["events"]
    followed = json.loads(await app.context_follow(
        [{"session_handle": handle, "from": "beginning"}], timeout_s=5, view=view))["pages"][0]["events"]
    assert recalled == latest == followed
    return recalled


def test_every_field_is_stored_read_and_found(tmp_path):
    cluster, backend, app = _make(tmp_path)

    async def scenario():
        h = await _open(app)
        cause = await _remember(app, h, "cause")
        other = {"type": "seen_in", "event_id": {"chronicle": "autre é", "story": "s", "time": "1", "client_id": "0",
                                                 "index": "4294967295"}}
        written = await _remember(
            app, h, "op", {"encoding": "base64", "data": "/wBh"}, content_type="application/x-core", kind="échec",
            attributes={"exit_code": 137, "app": "漢字", "nested": {"b": 1, "a": None}},
            links=[{"type": "replaces", "event_id": cause["receipt"]}, other], trace_id="t", span_id="s")
        cluster.clock.advance(20)
        views = {view: (await _read_all(app, h, view))[1] for view in ("full", "compact")}

        async def find(**filters):
            arguments = dict.fromkeys(
                ("stories", "kinds", "actors", "attributes", "link_to", "event_ids", "since", "until"))
            now = cluster.clock.now_ns()
            query = parse_search("chronolog", **{**arguments, **filters}, default_chronicle=None, now_ns=now)
            answer = await search(backend, query, deadline=backend._monotonic() + 10, now_ns=now)
            return [(result.event.index, [key.index for key in result.replaced_by]) for result in answer.results]

        shown = views["full"]["links"]
        found = [
            await find(kinds=["échec"]),
            await find(attributes={"exit_code": 137, "nested": {"a": None, "b": 1}}),
            await find(attributes={"exit_code": "137", "app": "漢字"}),
            await find(link_to=[{"type": "replaces", "event_id": cause["receipt"]}]),
            await find(link_to=[{"event_id": shown[0]["event_id"]}, {"event_id": shown[1]["event_id"]}]),
            await find(event_ids=[written["receipt"]]),
        ]
        by_actor = await find(actors=[ACTOR])
        return cause, written, other, views, found, by_actor

    cause, written, other, views, found, by_actor = _run(scenario())
    event = views["full"]
    tokens = {name: event.pop(name) for name in ("at", "follow_token")}
    assert event == {
        "id": written["receipt"],
        "content_type": "application/x-core",
        "content": {"encoding": "base64", "data": "/wBh"},
        "kind": "échec",
        "actor": ACTOR,
        "links": [{"type": "replaces", "event_id": {"chronicle": "chronolog", **cause["receipt"]}}, other],
        "attributes": {"exit_code": "137", "app": "漢字", "nested": '{"a":null,"b":1}', "trace_id": "t",
                       "span_id": "s"},
        "trace_id": "t",
        "span_id": "s",
        "operation_id": "op",
    }
    assert views["compact"] == {
        **{key: value for key, value in event.items() if key not in COMPACT_OMITTED}, "at": tokens["at"]}
    replaced, replacing = int(cause["receipt"]["index"]), int(written["receipt"]["index"])
    assert found == [[(replacing, [])]] * 6
    assert by_actor == [(replacing, []), (replaced, [replacing])]


V1 = json.loads(old.RECORDS[0][2])
V2 = {"chronolog_mcp": 2, "op": "o", "ct": "t", "enc": "utf8", "body": "b"}
FOREIGN = {
    "text": b"sacct: OUT_OF_MEMORY",
    "not utf-8": b"\xff\xfe\x00core",
    "broken version 1": json.dumps({**V1, "links": [{}]}).encode(),
    "broken version 2": json.dumps({**V2, "enc": "rot13"}).encode(),
    "newer version": b'{"chronolog_mcp":3,"op":"x"}',
}


@pytest.mark.parametrize("record", FOREIGN.values(), ids=FOREIGN)
@pytest.mark.parametrize("fields", [
    None, Fields("failure", "slurm", {"error": "out_of_memory"}, (Link("replaces", EventKey("c", "s", 1, 2, 3)),)),
], ids=["no fields", "fields"])
def test_an_event_of_a_plain_client(tmp_path, record, fields):
    cluster = FakeCluster()
    _cluster, _backend, app = _make(tmp_path, cluster=cluster)
    writer = FakeBackend(cluster)

    async def scenario():
        h = await _open(app)
        assert await writer.acquire(*STORY) == CL_SUCCESS
        written = await writer.write(*STORY, record, fields=fields)
        assert written.status == CL_SUCCESS
        cluster.clock.advance(20)
        return {view: (await _read_all(app, h, view))[0] for view in ("full", "compact")}

    views = _run(scenario())
    text = not record.startswith(b"\xff")
    for view, event in views.items():
        assert event["content"] == ({"encoding": "utf8", "data": record.decode()} if text
                                    else {"encoding": "base64", "data": "//4AY29yZQ=="})
        assert event["content_type"] == ("text/plain" if text else "application/octet-stream")
        assert (event["kind"], event["actor"]) == (("failure", "slurm") if fields else (None, None))
        assert event["links"] == ([{"type": "replaces", "event_id": {
            "chronicle": "c", "story": "s", "time": "1", "client_id": "2", "index": "3"}}] if fields else [])
        assert ("attributes" in event) is (view == "full")
    assert views["full"]["attributes"] == ({"error": "out_of_memory"} if fields else {})
    assert views["full"]["operation_id"] is None


def test_records_of_3_10_0_are_recalled_as_before(tmp_path):
    async def scenario():
        _cluster, _backend, app, h = await _upgraded(tmp_path)
        return {view: await _read_all(app, h, view) for view in ("full", "compact")}

    views = _run(scenario())
    assert views["full"][:3] == old.RECALLED
    assert views["compact"][:3] == [
        {key: value for key, value in event.items() if key not in COMPACT_OMITTED} for event in old.RECALLED]


# 5. Trace and span are event attributes

TRACE = {"trace_id": "t-1", "span_id": "s-1"}
# The three ways to give them. An empty argument is not given.
GIVEN = {
    "arguments": TRACE,
    "attributes": {"attributes": TRACE},
    "both": {**TRACE, "attributes": TRACE},
    "attributes and empty arguments": {"trace_id": "", "span_id": None, "attributes": TRACE},
}


async def _found(app, **filters):
    body = _loads(await app.context_search(**filters))
    return [(item["content"]["data"], item["attributes"]) for item in body["events"]]


@pytest.mark.parametrize("given", GIVEN.values(), ids=GIVEN)
def test_trace_and_span_are_attributes_that_search_finds(tmp_path, given):
    cluster = FakeCluster()
    _cluster, _backend, app = _make(tmp_path, cluster=cluster)
    writer = FakeBackend(cluster)

    async def scenario():
        h = await _open(app)
        first = await _remember(app, h, "op", "memory", **given)
        # The same operation, given the other ways.
        retries = [await _remember(app, h, "op", "memory", **other) for other in GIVEN.values()]
        assert await writer.acquire(*STORY) == CL_SUCCESS
        await writer.write(*STORY, b"program", fields=Fields(attributes={"trace_id": "t-1"}))
        await _remember(app, h, "untraced", "untraced")
        cluster.clock.advance(20)
        views = {view: (await _read_all(app, h, view))[0] for view in ("full", "compact")}
        return first, retries, views, await _found(app, attributes={"trace_id": "t-1"})

    first, retries, views, found = _run(scenario())
    assert [retry["receipt"] for retry in retries] == [first["receipt"]] * len(GIVEN)
    event = cluster.stored(*STORY)[0]
    assert event.fields.attributes == TRACE
    assert set(json.loads(event.record)) == {"chronolog_mcp", "op", "ct", "enc", "body"}
    assert {name: views["full"][name] for name in TRACE} == TRACE
    assert views["full"]["attributes"] == TRACE
    assert not set(views["compact"]) & {"attributes", *TRACE}
    # context_search shows attributes in its compact view too.
    assert sorted(found) == [("memory", TRACE), ("program", {"trace_id": "t-1"})]


@pytest.mark.parametrize("name", ["trace_id", "span_id"])
@pytest.mark.parametrize("value", ["other", 137])
def test_a_trace_argument_and_attribute_that_differ_are_refused(tmp_path, name, value):
    cluster, backend, app = _make(tmp_path)
    sent, native_write = [], backend._native_write
    backend._native_write = lambda *args: sent.append(args) or native_write(*args)

    async def scenario():
        h = await _open(app)
        before = app.state.path.read_bytes()
        refused = await _remember(app, h, "op", attributes={name: value}, **{name: "138"})
        assert not sent and app.state.path.read_bytes() == before
        return refused, await _remember(app, h, "op", attributes={name: 137}, **{name: "137"})

    refused, equal = _run(scenario())
    assert (refused["verdict"], refused["stored"], refused["outcome"]) == ("invalid_argument", "rejected", "REJECTED")
    assert f"{name} and attributes['{name}'] differ" in refused["message"] and refused["receipt"] is None
    assert equal["stored"] == "durable"
    assert cluster.stored(*STORY)[0].fields.attributes == {name: "137"}


def test_64_attributes_and_a_trace_id(tmp_path):
    cluster, _backend, app = _make(tmp_path)
    full = {str(i): "" for i in range(63)}

    async def scenario():
        h = await _open(app)
        over = await _remember(app, h, "over", attributes={**full, "63": ""}, trace_id="t")
        fits = await _remember(app, h, "fits", attributes=full, trace_id="t")
        named = await _remember(app, h, "named", attributes={**full, "trace_id": "t"}, trace_id="t")
        return over, fits, named

    over, fits, named = _run(scenario())
    assert over["verdict"] == "rejected"
    assert "at most 64 attributes are allowed, trace_id and span_id included" in over["message"]
    assert fits["stored"] == named["stored"] == "durable"
    assert [len(event.fields.attributes) for event in cluster.stored(*STORY)] == [64, 64]


TRACED = {item[0]: item[1:] for item in old.TRACED}


def _refused_now(name):
    """A call of 3.10.0 whose trace argument and attribute differ."""
    return name.endswith("-differ")


@pytest.mark.parametrize("timed", [True, False], ids=["timed", "untimed"])
@pytest.mark.parametrize("name", TRACED)
def test_a_traced_operation_of_3_10_0_is_recognised(tmp_path, name, timed):
    """By a retry and by a reconcile. One that a write refuses now is never answered "rejected"."""
    cluster, _backend, app = _make(tmp_path)
    changes, record, digest = TRACED[name]
    call = {**old.FAILURE, **changes}

    async def scenario():
        h = await _open(app)
        _left_by_3_10_0(cluster, app, name, digest, record, timed=timed)
        before = await _remember(app, h, name, **call)
        cluster.clock.advance(20)
        report, = await _reconcile(app, h, name)
        return before, report, await _remember(app, h, name, **call)

    before, report, after = _run(scenario())
    assert (before["outcome"], after["outcome"]) == ("UNKNOWN", "LANDED")
    assert report["outcome"] == "LANDED" and report["event_id"] == after["receipt"]
    assert cluster.write_calls == 0


@pytest.mark.parametrize("name", TRACED)
def test_a_traced_operation_of_3_10_0_after_absence(tmp_path, name):
    """Sent again, unconfirmed, and the event that lands late is the one of 3.10.0: it has the trace of the
    new call, also when that one gives it as attributes only. A call refused now is not sent."""
    cluster, _backend, app = _make(tmp_path)
    changes, record, digest = TRACED[name]
    call = {**old.FAILURE, **changes}
    given = {key: value for key, value in changes.items() if key != "attributes"}
    as_attributes = {**old.FAILURE, "attributes": {**call["attributes"], **given}}

    async def scenario():
        h = await _open(app)
        app.state.record_unknown("self", "chronolog/notes", name, digest, floor=0)
        app.state.record_outcome("self", "chronolog/notes", name, "absent")
        retry = await _remember(app, h, name, **call)
        cluster.script_write(CL_ERR_OUTCOME_UNCONFIRMED, None)
        sent = await _remember(app, h, name, resend_after_absent=True, **call)
        if _refused_now(name):
            return retry, sent, None
        assert _recorded(app, name)["digest"] != digest
        cluster._store(cluster._chronicles["chronolog"]["notes"],
                       Event(cluster.clock.now_ns(), old.CLIENT_ID, 0, record.encode()), "keeper-1")
        cluster.clock.advance(20)
        report, = await _reconcile(app, h, name)
        return retry, sent, (report, await _remember(app, h, name, **as_attributes))

    retry, sent, landed = _run(scenario())
    assert retry["outcome"] == "ABSENT"
    if _refused_now(name):
        assert (sent["verdict"], sent["outcome"]) == ("invalid_argument", "REJECTED")
        assert cluster.write_calls == 0 and _recorded(app, name)["outcome"] == "absent"
        return
    report, again = landed
    event, = cluster.stored(*STORY)
    assert sent["outcome"] == "UNKNOWN" and cluster.write_calls == 1
    assert report["outcome"] == again["outcome"] == "LANDED"
    assert report["event_id"] == again["receipt"] == _id(event)


def test_a_mismatch_is_named_among_64_attributes(tmp_path):
    """With span_id they are also one over the count."""
    _cluster, _backend, app = _make(tmp_path)
    attributes = {**{str(i): "" for i in range(63)}, "trace_id": "attribute"}

    async def scenario():
        h = await _open(app)
        return await _remember(app, h, "op", attributes=attributes, trace_id="argument", span_id="s")

    refused = _run(scenario())
    assert refused["verdict"] == "invalid_argument"
    assert "trace_id and attributes['trace_id'] differ" in refused["message"]
