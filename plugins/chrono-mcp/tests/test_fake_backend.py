"""The fake backend's model of 3.x: stamping, durable outcomes, the frontier, the tail cut, partial replays."""

import asyncio

import pytest

from chronomcp import backend as backend_module
from chronomcp.backend import (
    CL_ERR_DEADLINE_EXCEEDED,
    CL_ERR_DURABILITY_UNKNOWN,
    CL_ERR_EVENT_TOO_EARLY,
    CL_ERR_EVENT_TOO_LATE,
    CL_ERR_FRONTIER_UNAVAILABLE,
    CL_ERR_INVALID_ARG,
    CL_ERR_NOT_ACQUIRED,
    CL_ERR_NOT_EXIST,
    CL_ERR_OUTCOME_UNCONFIRMED,
    CL_ERR_PARTIAL_RESULT,
    CL_ERR_QUERY_TIMED_OUT,
    CL_ERR_RPC_CAPACITY,
    CL_SUCCESS,
    Position,
)
from tests.fake_backend import NS, FakeBackend, FakeCluster

END = (1 << 64) - 1


def run(coro):
    return asyncio.run(coro)


def opened(cluster=None, **kwargs):
    cluster = cluster or FakeCluster(**kwargs)
    backend = FakeBackend(cluster)
    run(backend.ensure_story("c", "s"))
    assert run(backend.acquire("c", "s")) == CL_SUCCESS
    return cluster, backend


def write(backend, record="x", **kwargs):
    return run(backend.write("c", "s", record, **kwargs))


def tail(backend, position, max_events=100):
    return run(backend.tail("c", "s", position, max_events))


# Stamping


def test_events_are_stamped_from_the_host_clock_and_never_repeat():
    cluster, backend = opened()
    start = cluster.clock.now_ns()
    first = write(backend, "a")
    second = write(backend, "b")
    assert first.status == second.status == CL_SUCCESS
    assert first.event_time == start
    assert second.event_time == start + 1
    events = cluster.stored("c", "s")
    assert [(e.time, e.client_id, e.index, e.record) for e in events] == [
        (start, backend.client_id, 0, b"a"),
        (start + 1, backend.client_id, 1, b"b"),
    ]


def test_host_clock_offset_moves_the_stamp_and_the_keeper_refuses_it():
    cluster, backend = opened()
    backend.host_offset_ns = -3600 * NS
    assert write(backend) == (CL_ERR_EVENT_TOO_LATE, 0, 0, 0)
    backend.host_offset_ns = 29 * NS
    assert write(backend).status == CL_SUCCESS
    backend.host_offset_ns = 31 * NS
    assert write(backend) == (CL_ERR_EVENT_TOO_EARLY, 0, 0, 0)
    assert len(cluster.stored("c", "s")) == 1
    # stamps stay increasing in one process, so a refused stamp ahead of the clock carries on
    backend.host_offset_ns = 0
    assert write(backend) == (CL_ERR_EVENT_TOO_EARLY, 0, 0, 0)


def test_a_new_process_stamps_from_the_clock_again():
    """A restarted server (a new FakeBackend) has a new client id and no memory of earlier stamps."""
    cluster, backend = opened()
    write(backend)
    restarted = FakeBackend(cluster)
    run(restarted.acquire("c", "s"))
    assert restarted.client_id != backend.client_id
    assert write(restarted).event_time == cluster.clock.now_ns()


# Durable outcomes


def test_durability_unknown_with_a_delayed_landing():
    cluster, backend = opened()
    cluster.script_write(status=CL_ERR_DURABILITY_UNKNOWN, lands_after_s=120)
    result = write(backend, "late")
    assert result.status == CL_ERR_DURABILITY_UNKNOWN
    assert result.event_time == cluster.clock.now_ns()
    assert cluster.stored("c", "s") == []
    cluster.clock.advance(60)
    # the frontier waits for the landing, so it cannot pass the event while it is missing
    replay = run(backend.replay("c", "s", 0, END))
    assert replay.events == []
    assert replay.complete_through <= result.event_time
    cluster.clock.set_ns(result.event_time + 120 * NS)
    replay = run(backend.replay("c", "s", result.event_time, result.event_time + 1))
    assert [e.record for e in replay.events] == [b"late"]


def test_durability_unknown_that_never_lands_lets_the_frontier_pass():
    cluster, backend = opened()
    cluster.script_write(status=CL_ERR_DURABILITY_UNKNOWN, lands_after_s=None)
    result = write(backend, "lost")
    cluster.clock.advance(cluster.lag_s + 1)
    replay = run(backend.replay("c", "s", result.event_time, result.event_time + 1))
    assert replay.status == CL_SUCCESS
    assert replay.events == []
    assert replay.complete_through == result.event_time + 1


def test_land_pending_lands_every_landing_event_at_once():
    cluster, backend = opened()
    cluster.script_write(status=CL_ERR_DURABILITY_UNKNOWN, lands_after_s=1000)
    write(backend, "held")
    cluster.land_pending()
    assert [e.record for e in cluster.stored("c", "s")] == [b"held"]


@pytest.mark.parametrize("lands", [True, False])
def test_outcome_unconfirmed_returns_no_time_and_may_land(lands):
    cluster, backend = opened()
    cluster.script_write(status=CL_ERR_OUTCOME_UNCONFIRMED, lands_after_s=5 if lands else None)
    assert write(backend, "maybe", durability="accepted") == (CL_ERR_OUTCOME_UNCONFIRMED, 0, 0, 0)
    cluster.clock.advance(cluster.lag_s + 6)
    replay = run(backend.replay("c", "s", 0, END))
    assert [e.record for e in replay.events] == ([b"maybe"] if lands else [])
    assert replay.complete_through > cluster.clock.now_ns() - (cluster.lag_s + 7) * NS


def test_keeper_that_does_not_answer_makes_replay_and_playback_partial():
    cluster = FakeCluster(keepers=["keeper-1", "keeper-2"])
    cluster, backend = opened(cluster)
    for i in range(4):
        write(backend, str(i))  # keepers 1, 2, 1, 2
    cluster.set_keeper("keeper-2", "no_answer")
    replay = run(backend.replay("c", "s", 0, END))
    assert replay.status == CL_ERR_PARTIAL_RESULT
    assert [e.record for e in replay.events] == [b"0", b"2"]
    playback = run(backend.playback("c", "s", 10))
    assert playback.status == CL_ERR_PARTIAL_RESULT
    assert [e.record for e in playback.events] == [b"0", b"2"]
    cluster.set_keeper("keeper-1", "no_answer")
    assert run(backend.playback("c", "s", 10)) == (CL_ERR_QUERY_TIMED_OUT, [])
    assert run(backend.replay("c", "s", 0, END)).status == CL_ERR_PARTIAL_RESULT


def test_scripted_rejection_stores_nothing():
    cluster, backend = opened()
    cluster.script_write(status=-99)
    assert write(backend) == (-99, 0, 0, 0)
    assert cluster.stored("c", "s") == []


# complete_through and the frontier


def test_complete_through_follows_the_clock_and_never_decreases():
    cluster, backend = opened()
    t0 = cluster.clock.now_ns()
    first = run(backend.replay("c", "s", 0, END))
    assert first.complete_through == t0 - cluster.lag_s * NS
    assert first.holding_back == [("keeper-1", "claim")]
    cluster.clock.advance(5)
    assert run(backend.replay("c", "s", 0, END)).complete_through == t0 + 5 * NS - cluster.lag_s * NS
    cluster.clock.set_ns(t0)
    assert run(backend.replay("c", "s", 0, END)).complete_through == t0 + 5 * NS - cluster.lag_s * NS
    assert run(backend.replay("c", "s", 0, 10)).complete_through == 10


def test_replay_returns_events_above_the_frontier_only_with_live_tail_read():
    for live in (True, False):
        cluster, backend = opened(live_tail_read=live)
        write(backend, "new")
        replay = run(backend.replay("c", "s", 0, END))
        assert replay.complete_through < cluster.clock.now_ns()
        assert [e.record for e in replay.events] == ([b"new"] if live else [])


def test_playback_returns_events_above_the_frontier_only_with_live_tail_read():
    for live in (True, False):
        cluster, backend = opened(live_tail_read=live)
        write(backend, "sealed")
        cluster.clock.advance(cluster.lag_s + 1)
        write(backend, "open")
        played = run(backend.playback("c", "s", 1))
        assert [e.record for e in played.events] == ([b"open"] if live else [b"sealed"])


def test_mode_off_playback_with_live_tail_read_off_returns_sealed_events():
    cluster, backend = opened(live_tail_read=False)
    write(backend, "sealed")
    cluster.clock.advance(cluster.lag_s + 1)
    write(backend, "open")
    cluster.mode_off = True
    played = run(backend.playback("c", "s", 2))
    assert [e.record for e in played.events] == [b"sealed"]
    replayed = run(backend.replay("c", "s", 0, END))
    assert [e.record for e in replayed.events] == [b"sealed"]
    assert replayed.holding_back == [("keeper-1", "mode_off")]
    # Decayed chunks continue to seal in mode off (KeeperDataStore.cpp:296).
    cluster.clock.advance(cluster.lag_s + 1)
    later = run(backend.playback("c", "s", 2))
    assert [e.record for e in later.events] == [b"sealed", b"open"]


def test_restart_gate_with_live_tail_read_off_returns_sealed_events():
    cluster, backend = opened(live_tail_read=False)
    write(backend, "sealed")
    cluster.clock.advance(cluster.lag_s + 1)
    write(backend, "open")
    cluster.set_keeper("keeper-1", "restart_gate")
    played = run(backend.playback("c", "s", 2))
    assert [e.record for e in played.events] == [b"sealed"]
    replayed = run(backend.replay("c", "s", 0, END))
    assert [e.record for e in replayed.events] == [b"sealed"]
    assert replayed.complete_through == 0
    assert replayed.holding_back == [("keeper-1", "restart_gate")]


def test_stalled_keeper_holds_the_frontier_and_is_named():
    cluster, backend = opened(keepers=["keeper-1", "keeper-2"])
    cluster.freeze_keeper("keeper-2")
    held = run(backend.replay("c", "s", 0, END)).complete_through
    cluster.clock.advance(100)
    replay = run(backend.replay("c", "s", 0, END))
    assert replay.complete_through == held
    assert replay.holding_back == [("keeper-2", "claim")]
    cluster.set_keeper("keeper-2", "no_answer")
    replay = run(backend.replay("c", "s", 0, END))
    assert replay.status == CL_ERR_PARTIAL_RESULT
    assert replay.complete_through == 0
    assert replay.holding_back == [("keeper-2", "no_answer")]
    cluster.set_keeper("keeper-2", "claim")
    replay = run(backend.replay("c", "s", 0, END))
    assert replay.complete_through == cluster.clock.now_ns() - cluster.lag_s * NS
    assert replay.holding_back == [("keeper-1", "claim"), ("keeper-2", "claim")]


def test_no_roster_until_someone_acquires():
    cluster = FakeCluster()
    backend = FakeBackend(cluster)
    run(backend.ensure_story("c", "s"))
    run(backend.acquire("c", "s"))
    cluster.drop_rosters()
    replay = run(backend.replay("c", "s", 0, END))
    assert (replay.complete_through, replay.holding_back) == (0, [("", "no_roster")])
    other = FakeBackend(cluster)
    run(other.acquire("c", "s"))
    assert run(backend.replay("c", "s", 0, END)).complete_through > 0


def test_mode_off_gives_no_frontier():
    cluster, backend = opened()
    write(backend, "a")
    cluster.mode_off = True
    replay = run(backend.replay("c", "s", 0, END))
    assert replay.status == CL_SUCCESS
    assert replay.complete_through == 0
    assert replay.holding_back == [("keeper-1", "mode_off")]
    assert [e.record for e in replay.events] == [b"a"]
    result = tail(backend, Position.from_start())
    assert result == (CL_ERR_FRONTIER_UNAVAILABLE, [], Position.from_start(), 0, [("keeper-1", "mode_off")])


def test_mode_off_with_no_roster_keeps_the_cursor():
    """PlaybackService.cpp:610 sets mode off only when a rostered keeper answers MODE_OFF.
    An empty roster (ReplayCoverage.h:124-128) returns CL_SUCCESS, frontier 0, the unchanged cursor
    and holding_back no_roster. TailCut.h:138-142 is the rostered case."""
    cluster, backend = opened()
    cluster.mode_off = True
    cluster.drop_rosters()
    assert tail(backend, Position.from_start()) == (
        CL_SUCCESS, [], Position.from_start(), 0, [("", "no_roster")])
    later = Position.from_time(cluster.clock.now_ns())
    assert tail(backend, later) == (CL_SUCCESS, [], later, 0, [("", "no_roster")])


# Partial replays


def test_partial_replay_keeps_its_claim_up_to_the_last_served_event():
    cluster, backend = opened()
    times = [write(backend, str(i)).event_time for i in range(4)]
    cluster.clock.advance(cluster.lag_s + 1)
    cluster.truncate_next_replay(keep=2)
    replay = run(backend.replay("c", "s", 0, END))
    assert replay.status == CL_ERR_PARTIAL_RESULT
    assert [e.record for e in replay.events] == [b"0", b"1"]
    assert replay.complete_through == times[1]
    assert replay.holding_back == [("keeper-1", "truncated")]
    cluster.truncate_next_replay(keep=0)
    replay = run(backend.replay("c", "s", times[0], END))
    assert replay.events == []
    assert replay.complete_through == times[0]
    assert run(backend.replay("c", "s", 0, END)).status == CL_SUCCESS


# The tail cut (TailCut.h cutTail)


def _settled(n):
    cluster, backend = opened()
    times = [write(backend, str(i)).event_time for i in range(n)]
    cluster.clock.advance(cluster.lag_s + 1)
    return cluster, backend, times


def test_tail_delivers_below_the_frontier_and_next_is_the_frontier():
    cluster, backend, times = _settled(3)
    result = tail(backend, Position.from_start())
    frontier = cluster.clock.now_ns() - cluster.lag_s * NS
    assert result.status == CL_SUCCESS
    assert [e.record for e in result.events] == [b"0", b"1", b"2"]
    assert result.next == Position.from_time(frontier)
    assert result.frontier == frontier
    again = tail(backend, result.next)
    assert again.events == []
    assert again.next == result.next


def test_tail_cut_at_max_events_resumes_after_the_last_delivered_event():
    cluster, backend, times = _settled(5)
    first = tail(backend, Position.from_start(), max_events=2)
    assert [e.record for e in first.events] == [b"0", b"1"]
    assert first.next == Position.after(first.events[-1])
    second = tail(backend, first.next, max_events=2)
    assert [e.record for e in second.events] == [b"2", b"3"]
    third = tail(backend, second.next, max_events=2)
    assert [e.record for e in third.events] == [b"4"]
    assert not third.next.has_id


def test_tail_from_a_time_includes_every_event_at_that_time():
    cluster = FakeCluster()
    writers = [FakeBackend(cluster) for _ in range(3)]
    for writer in writers:
        run(writer.ensure_story("c", "s"))
        run(writer.acquire("c", "s"))
    at = cluster.clock.now_ns()
    for i, writer in enumerate(writers):
        assert write(writer, f"w{i}").event_time == at
    cluster.clock.advance(cluster.lag_s + 1)
    result = tail(writers[0], Position.from_time(at), max_events=2)
    assert [e.record for e in result.events] == [b"w0", b"w1"]
    rest = tail(writers[0], result.next)
    assert [e.record for e in rest.events] == [b"w2"]
    assert tail(writers[0], Position.from_time(at + 1)).events == []


def test_tail_stall_returns_nothing_and_names_the_keeper():
    cluster, backend, _ = _settled(2)
    first = tail(backend, Position.from_start())
    cluster.freeze_keeper("keeper-1")
    write(backend, "stuck")
    cluster.clock.advance(100)
    stalled = tail(backend, first.next)
    assert stalled.status == CL_SUCCESS
    assert stalled.events == []
    assert stalled.next == first.next
    assert stalled.frontier == first.frontier
    assert stalled.holding_back == [("keeper-1", "claim")]
    cluster.unfreeze_keeper("keeper-1")
    assert [e.record for e in tail(backend, first.next).events] == [b"stuck"]


def test_tail_with_a_keeper_that_does_not_answer_stalls_at_after():
    cluster, backend, _ = _settled(2)
    cluster.set_keeper("keeper-1", "no_answer")
    result = tail(backend, Position.from_start())
    assert (result.events, result.next, result.frontier) == ([], Position.from_start(), 0)
    assert result.holding_back == [("keeper-1", "no_answer")]


def _archived(times_s, file_s=10):
    """One event at each offset (seconds) from the clock's start, all archived."""
    cluster, backend = opened(archive_file_s=file_s)
    t0 = cluster.clock.now_ns()
    times = []
    for offset in times_s:
        cluster.clock.set_ns(t0 + int(offset * NS))
        times.append(write(backend, f"a{offset}").event_time)
    cluster.clock.advance(cluster.lag_s + 1)
    below = times[-1] + 1
    cluster.archive("c", "s", below)
    return cluster, backend, times, below


def test_tail_with_an_unreadable_archive_holds_at_after():
    cluster, backend, _, _ = _archived([0, 1])
    cluster.archive_unreadable = True
    result = tail(backend, Position.from_start())
    assert result.events == []
    assert result.next == Position.from_start()
    assert result.holding_back == [("keeper-1", "claim"), ("", "archive_unreadable")]


def test_replay_of_an_unreadable_archive_is_partial_and_caps_coverage():
    """QueryResponseTransferAgent.cpp:64-68: a failed archive read is partial, complete_through is capped
    at the read start (1 when the request started at 0, HotRangeSplit.h:65), and holding_back gains
    archive_unreadable (chronolog_client.h:341-343). The archived event is not in the reply."""
    cluster, backend, times, _ = _archived([0])
    event_time = times[0]
    readable = run(backend.replay("c", "s", event_time, event_time + 1))
    assert readable.status == CL_SUCCESS
    assert [e.record for e in readable.events] == [b"a0"]
    cluster.archive_unreadable = True
    exact = run(backend.replay("c", "s", event_time, event_time + 1))
    assert exact.status == CL_ERR_PARTIAL_RESULT
    assert exact.events == []
    assert exact.complete_through == event_time
    assert exact.holding_back == [("keeper-1", "claim"), ("", "archive_unreadable")]
    from_zero = run(backend.replay("c", "s", 0, END))
    assert from_zero.status == CL_ERR_PARTIAL_RESULT
    assert from_zero.events == []
    assert from_zero.complete_through == 1
    assert ("", "archive_unreadable") in from_zero.holding_back


def test_tail_truncated_keeper_bound_is_its_last_served_identity():
    """PlaybackService.cpp:605: one keeper with three sealed events and max_events 2 is truncated at the
    second, which then sets the frontier, and is named as truncated."""
    cluster, backend, times = _settled(3)
    result = tail(backend, Position.from_start(), max_events=2)
    assert [e.record for e in result.events] == [b"0", b"1"]
    assert result.next == Position.after(result.events[-1])
    assert result.next.has_id
    assert result.frontier == times[1]
    assert result.holding_back == [("keeper-1", "truncated")]
    rest = tail(backend, result.next, max_events=2)
    assert [e.record for e in rest.events] == [b"2"]
    assert rest.holding_back == [("keeper-1", "claim")]


def test_tail_per_keeper_limit_with_two_keepers():
    cluster = FakeCluster(keepers=["keeper-1", "keeper-2"])
    cluster, backend = opened(cluster)
    times = [write(backend, str(i)).event_time for i in range(4)]  # keepers 1, 2, 1, 2
    cluster.clock.advance(cluster.lag_s + 1)
    result = tail(backend, Position.from_start(), max_events=1)
    # each keeper serves one event; both are truncated, keeper-1 lowest, so U is its first event
    assert [e.record for e in result.events] == [b"0"]
    assert result.frontier == times[0]
    assert result.holding_back == [("keeper-1", "truncated")]


def test_bounded_archive_read_sets_next_at_the_first_file_not_read():
    cluster, backend, times, below = _archived([0, 10, 20])
    first = tail(backend, Position.from_start(), max_events=1)
    assert [e.record for e in first.events] == [b"a0"]
    second_file = times[1] - times[1] % (10 * NS)
    assert first.next == Position.from_time(second_file)
    assert first.frontier == cluster.frontier("c", "s")
    second = tail(backend, first.next, max_events=1)
    assert [e.record for e in second.events] == [b"a10"]
    third = tail(backend, second.next, max_events=1)
    assert [e.record for e in third.events] == [b"a20"]
    assert third.next == Position.from_time(below)


def test_tail_reads_the_archive_then_the_keepers():
    cluster, backend, times, below = _archived([0, 10])
    later = write(backend, "hot").event_time
    cluster.clock.advance(cluster.lag_s + 1)
    # a call that read the archive stops at its end, B (TailCut.h:77-79: X is the read's end when every
    # file was read); the keepers' events come on the next call
    result = tail(backend, Position.from_start())
    assert [e.record for e in result.events] == [b"a0", b"a10"]
    assert result.next == Position.from_time(below)
    result = tail(backend, result.next)
    assert [e.record for e in result.events] == [b"hot"]
    assert result.events[-1].time == later
    assert result.next == Position.from_time(cluster.frontier("c", "s"))
    # playback sees only the keepers' memory
    assert [e.record for e in run(backend.playback("c", "s", 10)).events] == [b"hot"]
    # a replay reads both
    assert [e.record for e in run(backend.replay("c", "s", 0, END)).events] == [b"a0", b"a10", b"hot"]


def test_tail_refuses_zero_max_events():
    _, backend, _ = _settled(1)
    assert tail(backend, Position.from_start(), max_events=0).status == CL_ERR_INVALID_ARG


# Playback


def test_playback_returns_the_newest_events_and_honours_the_window():
    cluster, backend = opened()
    for i in range(5):
        write(backend, str(i))
        cluster.clock.advance(10)
    result = run(backend.playback("c", "s", 3))
    assert result.status == CL_SUCCESS
    assert [e.record for e in result.events] == [b"2", b"3", b"4"]
    cluster.playback_window_s = 25
    assert [e.record for e in run(backend.playback("c", "s", 5)).events] == [b"3", b"4"]


@pytest.mark.parametrize("value", [-1, 1 << 64])
def test_positions_are_checked(value):
    with pytest.raises(ValueError):
        Position.from_time(value)


# Scripted acquire and release results (round 3 should-fix 2)


def test_scripted_acquire_success_keeps_holder_and_writes_work():
    cluster = FakeCluster()
    backend = FakeBackend(cluster)
    assert run(backend.ensure_story("c", "s")) == CL_SUCCESS
    cluster.acquire_statuses.append(CL_SUCCESS)
    assert run(backend.acquire("c", "s")) == CL_SUCCESS
    assert cluster.holders("c", "s") == {backend.client_id}
    assert write(backend, "ok").status == CL_SUCCESS


def test_scripted_acquire_pre_dispatch_refusal_changes_no_catalog_roster_or_holders(monkeypatch):
    monkeypatch.setattr(backend_module, "METADATA_RETRY_S", 0.01)
    cluster = FakeCluster()
    writer = FakeBackend(cluster)
    reader = FakeBackend(cluster)
    assert run(writer.ensure_story("c", "s1")) == CL_SUCCESS

    # Pre-dispatch refusal on a missing story creates no catalog entry.
    cluster.acquire_statuses.append(CL_ERR_RPC_CAPACITY)
    assert run(writer.acquire("c", "missing")) == CL_ERR_RPC_CAPACITY
    assert run(writer.list_stories("c")) == (CL_SUCCESS, [])

    # Pre-dispatch refusal on an existing story with no roster leaves roster and holders intact.
    assert run(writer.acquire("c", "s1")) == CL_SUCCESS
    cluster.drop_rosters()
    cluster.acquire_statuses.append(CL_ERR_RPC_CAPACITY)
    assert run(reader.acquire("c", "s1")) == CL_ERR_RPC_CAPACITY
    assert cluster.holders("c", "s1") == {writer.client_id}
    replay = run(writer.replay("c", "s1", 0, END))
    assert replay.holding_back == [("", "no_roster")]


@pytest.mark.parametrize("status", [CL_ERR_RPC_CAPACITY, CL_ERR_DEADLINE_EXCEEDED])
def test_scripted_release_pre_dispatch_refusal_keeps_holder(status, monkeypatch):
    monkeypatch.setattr(backend_module, "METADATA_RETRY_S", 0.01)
    cluster, backend = opened()
    cluster.release_statuses.append(status)
    assert run(backend.release("c", "s")) == status
    assert cluster.holders("c", "s") == {backend.client_id}
    assert backend.story_state("c", "s") == "uncertain"


@pytest.mark.parametrize("status", [CL_SUCCESS, CL_ERR_NOT_ACQUIRED, CL_ERR_NOT_EXIST])
def test_scripted_settled_release_replies_drop_fake_holder(status):
    """Round 5 finding 3: any settled release reply leaves the fake visor holder absent so the
    backend never considers cleanup settled while the fake still holds the story."""
    cluster, backend = opened()
    cluster.release_statuses.append(status)
    assert run(backend.release("c", "s")) == status
    assert backend.story_state("c", "s") == "none"
    assert backend.held() == {}
    assert cluster.holders("c", "s") == set()
