"""Backend behaviour shared by the real and the fake backend: connection, retries, acquisitions, status names."""

import asyncio
import concurrent.futures
import os
import subprocess
import sys
import threading
import time

import pytest

from chronomcp import backend as backend_module
from chronomcp.backend import (
    CL_ERR_CHRONICLE_EXISTS,
    CL_ERR_DEADLINE_EXCEEDED,
    CL_ERR_DURABILITY_UNAVAILABLE,
    CL_ERR_EVENT_TOO_LATE,
    CL_ERR_FRONTIER_UNAVAILABLE,
    CL_ERR_NO_CONNECTION,
    CL_ERR_NO_PLAYERS,
    CL_ERR_NOT_ACQUIRED,
    CL_ERR_NOT_EXIST,
    CL_ERR_OUTCOME_UNCONFIRMED,
    CL_ERR_PARTIAL_RESULT,
    CL_ERR_PROTOCOL_VERSION_MISMATCH,
    CL_ERR_QUERY_SERVICE_UNAVAILABLE,
    CL_ERR_RPC_CAPACITY,
    CL_ERR_UNKNOWN,
    CL_SUCCESS,
    BackendUnbound,
    Position,
    describe,
    status_name,
    verdict_of,
)
from tests.fake_backend import FakeBackend, FakeCluster

PLUGIN_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def run(coro):
    return asyncio.run(coro)


class _Pauses:
    """Records retry pauses instead of sleeping."""

    def __init__(self, clock):
        self.clock = clock
        self.pauses = []

    async def __call__(self, seconds):
        self.pauses.append(seconds)
        self.clock[0] += seconds


def _backend_with_fake_time(cluster):
    now = [100.0]
    pauses = _Pauses(now)
    backend = FakeBackend(cluster, sleep=pauses, monotonic=lambda: now[0])
    return backend, now, pauses


async def _open(backend, chronicle="c", story="s"):
    assert await backend.ensure_story(chronicle, story) == CL_SUCCESS
    assert await backend.acquire(chronicle, story) == CL_SUCCESS


# Connection (one connection per server process)


def test_backend_does_not_connect_until_first_use():
    cluster = FakeCluster()
    backend = FakeBackend(cluster)
    assert backend.state == "unbound"
    assert cluster.connects == 0
    run(backend.list_stories("c"))
    assert backend.state == "connected"
    assert cluster.connects == 1


def test_closed_portal_keeps_backend_unbound_without_calling_connect():
    cluster = FakeCluster(portal_up=False)
    backend = FakeBackend(cluster)
    with pytest.raises(BackendUnbound) as info:
        run(backend.ensure_story("c", "s"))
    assert not info.value.permanent
    assert "instance_control action=up" in str(info.value)
    assert "deploy_local.sh" in str(info.value)
    assert cluster.connects == 0
    assert backend.state == "unbound"

    cluster.portal_up = True
    assert run(backend.ensure_story("c", "s")) == CL_SUCCESS
    assert backend.state == "connected"
    assert cluster.connects == 1


def test_failed_connect_with_an_answer_can_be_tried_again():
    cluster = FakeCluster()
    cluster.connect_statuses.append(CL_ERR_PROTOCOL_VERSION_MISMATCH)
    backend = FakeBackend(cluster)
    with pytest.raises(BackendUnbound) as info:
        run(backend.connect())
    assert not info.value.permanent
    assert "CL_ERR_PROTOCOL_VERSION_MISMATCH (-13)" in str(info.value)
    run(backend.connect())
    assert backend.state == "connected"
    assert cluster.connects == 2


@pytest.mark.parametrize("status", [CL_ERR_OUTCOME_UNCONFIRMED, CL_ERR_QUERY_SERVICE_UNAVAILABLE])
def test_connect_outcome_that_locks_the_process_is_permanent(status):
    cluster = FakeCluster()
    cluster.connect_statuses.append(status)
    backend = FakeBackend(cluster)
    with pytest.raises(BackendUnbound) as info:
        run(backend.connect())
    assert info.value.permanent
    assert "restart the MCP server" in str(info.value)
    with pytest.raises(BackendUnbound):
        run(backend.connect())
    assert cluster.connects == 1


def test_close_disconnects_and_stays_unbound_for_good():
    cluster = FakeCluster()
    backend = FakeBackend(cluster)
    run(_open(backend))
    assert cluster.holders("c", "s") == {backend.client_id}
    assert run(backend.close()) == CL_SUCCESS
    assert cluster.disconnects == 1
    assert cluster.holders("c", "s") == set()
    assert backend.state == "closed"
    with pytest.raises(BackendUnbound) as info:
        run(backend.list_stories("c"))
    assert info.value.permanent
    assert "restart the MCP server" in str(info.value)
    assert cluster.connects == 1
    assert run(backend.close()) == CL_SUCCESS
    assert cluster.disconnects == 1


def test_close_before_connect_sends_nothing_and_closes():
    cluster = FakeCluster()
    backend = FakeBackend(cluster)
    assert run(backend.close()) == CL_SUCCESS
    assert cluster.disconnects == 0
    with pytest.raises(BackendUnbound):
        run(backend.connect())
    assert cluster.connects == 0


# Stories and acquisitions


_METADATA_METHODS = [
    ("ensure_story", "create_chronicle", ("c", "s"), False),
    ("list_stories", "show_stories", ("c",), True),
    ("acquire", "acquire", ("c", "s"), True),
    ("release", "release", ("c", "s"), False),
]


async def _script_metadata(monkeypatch, method, statuses):
    public, native, args, pair = method
    backend = FakeBackend(FakeCluster())
    if public in ("list_stories", "acquire"):
        assert await backend.ensure_story("c", "s") == CL_SUCCESS
    elif public == "release":
        await _open(backend)
    else:
        await backend.connect()

    name = f"_native_{native}"
    original = getattr(backend, name)
    results = []

    def scripted(*args):
        status = next(statuses, CL_SUCCESS)
        result = ((status, None) if pair else status) if status != CL_SUCCESS else original(*args)
        results.append(result[0] if pair else result)
        return result

    monkeypatch.setattr(backend, name, scripted)

    async def call():
        result = await getattr(backend, public)(*args)
        return result.status if public == "list_stories" else result

    return backend, call, results


@pytest.mark.parametrize("method", _METADATA_METHODS, ids=[method[1] for method in _METADATA_METHODS])
@pytest.mark.parametrize("refusals", [1, 2])
async def test_metadata_retries_capacity_then_succeeds(monkeypatch, method, refusals):
    backend, call, results = await _script_metadata(monkeypatch, method, iter([CL_ERR_RPC_CAPACITY] * refusals))
    monkeypatch.setattr(backend._rng, "uniform", lambda low, high: high)
    assert await call() == CL_SUCCESS
    assert results == [CL_ERR_RPC_CAPACITY] * refusals + [CL_SUCCESS]
    if method[0] == "acquire":
        assert backend.held() == {("c", "s"): 1}
    if method[0] == "release":
        assert backend.story_state("c", "s") == "none"


@pytest.mark.parametrize("method", _METADATA_METHODS, ids=[method[1] for method in _METADATA_METHODS])
async def test_metadata_capacity_retry_is_bounded(monkeypatch, method):
    backend, call, results = await _script_metadata(monkeypatch, method, iter([CL_ERR_RPC_CAPACITY] * 1000))
    started = time.monotonic()
    assert await asyncio.wait_for(call(), 1.5) == CL_ERR_RPC_CAPACITY
    assert 0.14 <= time.monotonic() - started < 0.75
    assert len(results) >= 3
    assert set(results) == {CL_ERR_RPC_CAPACITY}
    if method[0] == "release":
        assert backend.story_state("c", "s") == "uncertain"


@pytest.mark.parametrize("method", _METADATA_METHODS, ids=[method[1] for method in _METADATA_METHODS])
@pytest.mark.parametrize("status", [CL_ERR_OUTCOME_UNCONFIRMED, CL_ERR_DEADLINE_EXCEEDED, CL_ERR_NO_CONNECTION])
async def test_metadata_stops_retrying_at_other_statuses(monkeypatch, method, status):
    _, call, results = await _script_metadata(monkeypatch, method, iter([CL_ERR_RPC_CAPACITY, status]))
    assert await call() == status
    assert results == [CL_ERR_RPC_CAPACITY, status]


@pytest.mark.parametrize("method", [_METADATA_METHODS[2], _METADATA_METHODS[3]], ids=["acquire", "release"])
@pytest.mark.parametrize("interrupt", ["cancel", "close"])
async def test_metadata_capacity_pause_interrupted(monkeypatch, method, interrupt):
    backend, call, results = await _script_metadata(monkeypatch, method, iter([CL_ERR_RPC_CAPACITY]))
    monkeypatch.setattr(backend_module, "METADATA_RETRY_S", 1.0)
    monkeypatch.setattr(backend_module, "RETRY_PAUSE_S", (0.75, 0.75))
    loop = asyncio.get_running_loop()
    paused = asyncio.Event()
    wait = backend._state_lock.wait

    def observe_wait(timeout=None):
        loop.call_soon_threadsafe(paused.set)
        return wait(timeout)

    monkeypatch.setattr(backend._state_lock, "wait", observe_wait)
    task = asyncio.create_task(call())
    try:
        await asyncio.wait_for(paused.wait(), 0.5)
        state = "acquiring" if method[0] == "acquire" else "releasing"
        assert backend.story_state("c", "s") == state
        if interrupt == "cancel":
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
            await backend.list_stories("c")
            expected = [CL_ERR_RPC_CAPACITY, CL_SUCCESS] if state == "releasing" else [CL_ERR_RPC_CAPACITY]
            assert results == expected
            assert backend.story_state("c", "s") == "none"
            if state == "releasing":
                assert backend.cluster.holders("c", "s") == set()
            else:
                assert backend.cluster.acquires == 0
        else:
            assert await asyncio.wait_for(backend.close(), 0.5) == CL_SUCCESS
            if state == "acquiring":
                with pytest.raises(BackendUnbound):
                    await task
            else:
                assert await task == CL_ERR_RPC_CAPACITY
            assert results == [CL_ERR_RPC_CAPACITY]
            assert backend.story_state("c", "s") == "none"
            if state == "releasing":
                assert backend.cluster.holders("c", "s") == set()
            else:
                assert backend.cluster.acquires == 0
    finally:
        await asyncio.gather(task, return_exceptions=True)


def test_ensure_story_treats_an_existing_chronicle_as_success():
    cluster = FakeCluster()
    backend = FakeBackend(cluster)
    assert run(backend.ensure_story("c", "s")) == CL_SUCCESS
    assert run(backend.ensure_story("c", "s")) == CL_SUCCESS
    assert cluster.create_chronicle_statuses == [CL_SUCCESS, CL_ERR_CHRONICLE_EXISTS]


def test_acquire_creates_the_story_in_an_existing_chronicle_and_list_shows_it():
    cluster = FakeCluster()
    backend = FakeBackend(cluster)
    assert run(backend.acquire("missing", "s")) == CL_ERR_NOT_EXIST
    run(_open(backend, "c", "s1"))
    status, names = run(backend.list_stories("c"))
    assert status == CL_SUCCESS
    assert names == ["s1"]
    assert run(backend.list_stories("missing")).status == CL_ERR_NOT_EXIST


def test_acquisitions_are_counted_and_the_last_release_releases():
    cluster = FakeCluster()
    backend = FakeBackend(cluster)
    run(_open(backend))
    assert run(backend.acquire("c", "s")) == CL_SUCCESS
    assert cluster.acquires == 1
    assert run(backend.release("c", "s")) == CL_SUCCESS
    assert cluster.releases == 0
    assert cluster.holders("c", "s") == {backend.client_id}
    assert run(backend.release("c", "s")) == CL_SUCCESS
    assert cluster.releases == 1
    assert cluster.holders("c", "s") == set()
    assert run(backend.release("c", "s")) == CL_ERR_NOT_ACQUIRED


def test_uncertain_release_is_sent_again_before_the_next_acquire():
    cluster = FakeCluster()
    backend = FakeBackend(cluster)
    run(_open(backend))
    cluster.release_statuses.append(CL_ERR_OUTCOME_UNCONFIRMED)
    assert run(backend.release("c", "s")) == CL_ERR_OUTCOME_UNCONFIRMED
    assert run(backend.write("c", "s", "x")).status == CL_ERR_NOT_ACQUIRED
    assert run(backend.acquire("c", "s")) == CL_SUCCESS
    assert cluster.releases == 2
    assert cluster.acquires == 2
    assert run(backend.write("c", "s", "x")).status == CL_SUCCESS


def test_reads_need_the_clients_own_acquisition():
    """Replay, tail and playback return CL_ERR_NOT_ACQUIRED without the client's acquisition."""
    cluster = FakeCluster()
    writer = FakeBackend(cluster)
    reader = FakeBackend(cluster)
    run(_open(writer))
    assert run(reader.ensure_story("c", "s")) == CL_SUCCESS
    assert run(reader.replay("c", "s", 0, 1 << 63)).status == CL_ERR_NOT_ACQUIRED
    assert run(reader.tail("c", "s", Position.from_start(), 10)).status == CL_ERR_NOT_ACQUIRED
    assert run(reader.playback("c", "s", 10)).status == CL_ERR_NOT_ACQUIRED
    assert run(reader.acquire("c", "s")) == CL_SUCCESS
    assert run(reader.replay("c", "s", 0, 1 << 63)).status == CL_SUCCESS


def test_write_rejects_an_unknown_durability():
    backend = FakeBackend(FakeCluster())
    run(_open(backend))
    with pytest.raises(ValueError):
        run(backend.write("c", "s", "x", durability="sometimes"))


# Retries


@pytest.mark.parametrize("status", [CL_ERR_RPC_CAPACITY, CL_ERR_NO_PLAYERS])
def test_read_is_retried_after_a_jittered_pause_until_it_succeeds(status):
    cluster = FakeCluster()
    backend, now, pauses = _backend_with_fake_time(cluster)
    run(_open(backend))
    cluster.read_statuses["tail"].extend([status, status])
    result = run(backend.tail("c", "s", Position.from_start(), 10, deadline=now[0] + 5))
    assert result.status == CL_SUCCESS
    assert len(pauses.pauses) == 2
    assert all(0.020 <= pause <= 0.100 for pause in pauses.pauses)
    assert cluster.read_calls["tail"] == 3


def test_read_retry_stops_before_the_deadline():
    cluster = FakeCluster()
    backend, now, pauses = _backend_with_fake_time(cluster)
    run(_open(backend))
    cluster.read_statuses["replay"].extend([CL_ERR_RPC_CAPACITY] * 1000)
    deadline = now[0] + 1.0
    result = run(backend.replay("c", "s", 0, 10, deadline=deadline))
    assert result.status == CL_ERR_RPC_CAPACITY
    assert now[0] <= deadline
    assert 10 <= len(pauses.pauses) <= 50


def test_read_without_deadline_is_tried_once():
    cluster = FakeCluster()
    backend, _, pauses = _backend_with_fake_time(cluster)
    run(_open(backend))
    cluster.read_statuses["playback"].append(CL_ERR_NO_PLAYERS)
    assert run(backend.playback("c", "s", 5)).status == CL_ERR_NO_PLAYERS
    assert pauses.pauses == []


def test_other_read_failures_are_not_retried():
    cluster = FakeCluster()
    backend, now, pauses = _backend_with_fake_time(cluster)
    run(_open(backend))
    cluster.read_statuses["replay"].append(CL_ERR_DEADLINE_EXCEEDED)
    assert run(backend.replay("c", "s", 0, 10, deadline=now[0] + 5)).status == CL_ERR_DEADLINE_EXCEEDED
    assert pauses.pauses == []


def test_write_refused_for_capacity_is_retried_and_stores_once():
    cluster = FakeCluster()
    backend, now, pauses = _backend_with_fake_time(cluster)
    run(_open(backend))
    cluster.script_write(status=CL_ERR_RPC_CAPACITY)
    result = run(backend.write("c", "s", "once", deadline=now[0] + 5))
    assert result.status == CL_SUCCESS
    assert len(pauses.pauses) == 1
    assert [event.record for event in cluster.stored("c", "s")] == [b"once"]


def test_write_failures_other_than_capacity_are_returned_at_once():
    cluster = FakeCluster(wal=False)
    backend, now, pauses = _backend_with_fake_time(cluster)
    run(_open(backend))
    result = run(backend.write("c", "s", "x", durability="durable", deadline=now[0] + 5))
    assert result == (CL_ERR_DURABILITY_UNAVAILABLE, 0, 0, 0)
    assert pauses.pauses == []
    assert run(backend.write("c", "s", "x", durability="accepted")).status == CL_SUCCESS


# Threads and the event loop


def test_blocking_calls_leave_the_event_loop_free():
    cluster = FakeCluster()
    backend = FakeBackend(cluster)

    async def scenario():
        await _open(backend)
        cluster.gate_writes()
        write = asyncio.ensure_future(backend.write("c", "s", "held"))
        ticks = 0
        while cluster.writes_waiting == 0:
            await asyncio.sleep(0.005)
            ticks += 1
            assert ticks < 400
        for _ in range(5):
            await asyncio.sleep(0.005)
        assert not write.done()
        replay = await backend.replay("c", "s", 0, 1 << 63)
        cluster.open_writes()
        return await write, replay

    written, replay = run(_guarded(cluster, scenario()))
    assert written.status == CL_SUCCESS
    assert replay.status == CL_SUCCESS


def test_metadata_calls_are_serialized():
    cluster = FakeCluster()
    backend = FakeBackend(cluster)
    cluster.metadata_delay_s = 0.05

    async def scenario():
        await backend.connect()
        await asyncio.gather(*(backend.ensure_story(f"c{i}", "s") for i in range(4)),
                             *(backend.list_stories("c0") for _ in range(2)))

    run(scenario())
    assert cluster.max_concurrent_metadata == 1


# Status names


def test_status_names_and_unknown_codes():
    assert status_name(CL_ERR_RPC_CAPACITY) == "CL_ERR_RPC_CAPACITY"
    assert status_name(CL_ERR_QUERY_SERVICE_UNAVAILABLE) == "CL_ERR_QUERY_SERVICE_UNAVAILABLE"
    assert status_name(-99) == "status -99"
    assert describe(CL_ERR_PARTIAL_RESULT).startswith("CL_ERR_PARTIAL_RESULT (-18)")
    assert "-99" in describe(-99)
    assert verdict_of(-99) == "error"


@pytest.mark.parametrize(
    "status, verdict, words",
    [
        (CL_SUCCESS, "ok", ""),
        (CL_ERR_EVENT_TOO_LATE, "rejected", "clock differs from the keeper's"),
        (CL_ERR_DURABILITY_UNAVAILABLE, "rejected", "--wal"),
        (CL_ERR_FRONTIER_UNAVAILABLE, "frontier_unavailable", "ingest_window_mode"),
        (CL_ERR_NO_PLAYERS, "unavailable", ""),
        (CL_ERR_RPC_CAPACITY, "unavailable", ""),
        (CL_ERR_NO_CONNECTION, "unbound", ""),
        (CL_ERR_OUTCOME_UNCONFIRMED, "unknown", ""),
        (CL_ERR_PARTIAL_RESULT, "partial", ""),
    ],
)
def test_verdicts(status, verdict, words):
    assert verdict_of(status) == verdict
    assert words in describe(status)


def test_fake_backend_runs_without_the_native_module():
    script = (
        "import asyncio, sys\n"
        "from chronomcp.backend import Position\n"
        "from tests.fake_backend import FakeBackend, FakeCluster\n"
        "cluster = FakeCluster()\n"
        "backend = FakeBackend(cluster)\n"
        "async def main():\n"
        "    await backend.ensure_story('c', 's')\n"
        "    await backend.acquire('c', 's')\n"
        "    await backend.write('c', 's', 'x')\n"
        "    await backend.tail('c', 's', Position.from_start(), 5)\n"
        "    await backend.close()\n"
        "asyncio.run(main())\n"
        "assert 'py_chronolog_client' not in sys.modules, 'native module imported'\n"
    )
    env = dict(os.environ, PYTHONPATH=os.pathsep.join([os.path.join(PLUGIN_DIR, "src"), PLUGIN_DIR]))
    done = subprocess.run([sys.executable, "-c", script], cwd=PLUGIN_DIR, env=env, capture_output=True, text=True,
                          timeout=60)
    assert done.returncode == 0, done.stderr
    assert "py_chronolog_client" not in backend_module.__dict__


def test_backend_threads_do_not_outlive_close():
    before = threading.active_count()
    backend = FakeBackend(FakeCluster())
    run(_open(backend))
    run(backend.close())
    deadline = time.monotonic() + 5
    while threading.active_count() > before and time.monotonic() < deadline:
        time.sleep(0.01)
    assert threading.active_count() <= before


# Deadlines at worker dispatch (review round 1)


def _one_worker_loop_scenario(cluster, scenario):
    """Run `scenario(loop)` on a loop whose default executor has one thread, so a second blocking call
    queues behind the first."""
    async def main():
        loop = asyncio.get_running_loop()
        loop.set_default_executor(concurrent.futures.ThreadPoolExecutor(max_workers=1))
        return await _guarded(cluster, scenario(loop))

    return run(main())


async def _guarded(cluster, coro):
    """Open the cluster's gates however the scenario ends, so a failure cannot leave a worker blocked
    (asyncio.run would then wait for it forever)."""
    try:
        return await coro
    finally:
        cluster.open_writes()
        cluster.open_metadata()


async def _until(predicate, limit_s=5.0):
    deadline = time.monotonic() + limit_s
    while not predicate():
        assert time.monotonic() < deadline, "condition not reached"
        await asyncio.sleep(0.005)


def test_no_attempt_starts_after_the_deadline():
    cluster = FakeCluster()
    backend, now, _ = _backend_with_fake_time(cluster)
    run(_open(backend))
    past = now[0] - 1
    assert run(backend.write("c", "s", "x", deadline=past)) == (CL_ERR_DEADLINE_EXCEEDED, 0, 0, 0)
    assert run(backend.replay("c", "s", 0, 10, deadline=past)) == (CL_ERR_DEADLINE_EXCEEDED, [], 0, [])
    assert run(backend.tail("c", "s", Position(5), 10, deadline=past)) == (
        CL_ERR_DEADLINE_EXCEEDED, [], Position(5), 0, [])
    assert run(backend.playback("c", "s", 3, deadline=past)) == (CL_ERR_DEADLINE_EXCEEDED, [])
    assert cluster.write_calls == 0
    assert cluster.read_calls == {"replay": 0, "tail": 0, "playback": 0}


def test_retry_whose_pause_ends_after_the_deadline_is_not_sent():
    cluster = FakeCluster()
    now = [100.0]

    async def oversleep(seconds):
        now[0] += seconds + 10  # the loop resumes late, past the deadline

    backend = FakeBackend(cluster, sleep=oversleep, monotonic=lambda: now[0])
    run(_open(backend))
    cluster.script_write(status=CL_ERR_RPC_CAPACITY)
    result = run(backend.write("c", "s", "once", deadline=now[0] + 5))
    assert result == (CL_ERR_RPC_CAPACITY, 0, 0, 0)
    assert cluster.write_calls == 1
    assert cluster.stored("c", "s") == []


def test_call_queued_before_the_deadline_and_started_after_it_is_not_sent():
    cluster = FakeCluster()
    now = [100.0]
    backend = FakeBackend(cluster, monotonic=lambda: now[0])

    async def scenario(loop):
        await _open(backend)
        cluster.gate_writes()
        held = asyncio.ensure_future(backend.write("c", "s", "held"))
        await _until(lambda: cluster.writes_waiting == 1)
        queued = asyncio.ensure_future(backend.replay("c", "s", 0, 10, deadline=now[0] + 1))
        await asyncio.sleep(0.05)
        now[0] += 2
        cluster.open_writes()
        return await held, await queued

    held, queued = _one_worker_loop_scenario(cluster, scenario)
    assert held.status == CL_SUCCESS
    assert queued.status == CL_ERR_DEADLINE_EXCEEDED
    assert cluster.read_calls["replay"] == 0


def test_call_started_before_the_deadline_keeps_its_outcome():
    cluster = FakeCluster()
    now = [100.0]
    backend = FakeBackend(cluster, monotonic=lambda: now[0])

    async def scenario():
        await _open(backend)
        cluster.gate_writes()
        write = asyncio.ensure_future(backend.write("c", "s", "slow", deadline=now[0] + 1))
        await _until(lambda: cluster.writes_waiting == 1)
        now[0] += 5
        cluster.open_writes()
        return await write

    assert run(_guarded(cluster, scenario())).status == CL_SUCCESS
    assert [e.record for e in cluster.stored("c", "s")] == [b"slow"]


# Close and teardown (review round 1)


def test_failed_disconnect_is_not_reported_as_success_and_is_sent_again():
    cluster = FakeCluster()
    backend = FakeBackend(cluster)
    run(_open(backend))
    cluster.disconnect_statuses.extend([CL_ERR_DEADLINE_EXCEEDED, CL_ERR_DEADLINE_EXCEEDED])
    assert run(backend.close()) == CL_ERR_DEADLINE_EXCEEDED
    assert backend.state == "closed"
    assert not backend.teardown_settled
    assert backend.held() == {("c", "s"): 1}
    assert cluster.holders("c", "s") == {backend.client_id}
    with pytest.raises(BackendUnbound) as info:
        run(backend.replay("c", "s", 0, 10))
    assert info.value.permanent
    assert run(backend.close()) == CL_ERR_DEADLINE_EXCEEDED
    assert run(backend.close()) == CL_SUCCESS
    assert backend.teardown_settled
    assert backend.held() == {}
    assert cluster.holders("c", "s") == set()
    assert run(backend.close()) == CL_SUCCESS
    assert cluster.disconnects == 3


def test_close_waits_for_a_started_write_before_disconnecting():
    cluster = FakeCluster()
    backend = FakeBackend(cluster)

    async def scenario():
        await _open(backend)
        cluster.gate_writes()
        write = asyncio.ensure_future(backend.write("c", "s", "durable"))
        await _until(lambda: cluster.writes_waiting == 1)
        close = asyncio.ensure_future(backend.close())
        await asyncio.sleep(0.1)
        assert not close.done()
        assert cluster.disconnects == 0
        cluster.open_writes()
        return await write, await close

    written, closed = run(_guarded(cluster, scenario()))
    assert written.status == CL_SUCCESS
    assert closed == CL_SUCCESS
    assert cluster.log == [("write", CL_SUCCESS), ("disconnect", CL_SUCCESS)]


def test_close_with_a_deadline_stops_waiting():
    cluster = FakeCluster()
    now = [100.0]
    backend = FakeBackend(cluster, monotonic=lambda: now[0])

    async def scenario():
        await _open(backend)
        cluster.gate_writes()
        write = asyncio.ensure_future(backend.write("c", "s", "durable"))
        await _until(lambda: cluster.writes_waiting == 1)
        closed = await backend.close(deadline=now[0])
        cluster.open_writes()
        return closed, await write

    closed, written = run(_guarded(cluster, scenario()))
    assert closed == CL_SUCCESS
    assert cluster.log[0] == ("disconnect", CL_SUCCESS)
    assert written.status == CL_ERR_NOT_ACQUIRED  # the Disconnect released the story first


def test_reads_are_refused_while_close_runs():
    cluster = FakeCluster()
    backend = FakeBackend(cluster)

    async def scenario():
        await _open(backend)
        cluster.gate_metadata()
        close = asyncio.ensure_future(backend.close())
        await _until(lambda: cluster.metadata_waiting == 1)
        with pytest.raises(BackendUnbound) as during:
            await backend.replay("c", "s", 0, 10)
        cluster.open_metadata()
        closed = await close
        with pytest.raises(BackendUnbound):
            await backend.tail("c", "s", Position.from_start(), 1)
        return during.value, closed

    during, closed = run(_guarded(cluster, scenario()))
    assert during.permanent
    assert closed == CL_SUCCESS
    assert cluster.read_calls == {"replay": 0, "tail": 0, "playback": 0}


def test_read_queued_before_close_and_started_after_it_is_refused():
    cluster = FakeCluster()
    now = [100.0]
    backend = FakeBackend(cluster, monotonic=lambda: now[0])

    async def scenario(loop):
        await _open(backend)
        cluster.gate_writes()
        held = asyncio.ensure_future(backend.write("c", "s", "held"))
        await _until(lambda: cluster.writes_waiting == 1)
        queued = asyncio.ensure_future(backend.replay("c", "s", 0, 10))
        await asyncio.sleep(0.05)
        closer = threading.Thread(target=backend._close_sync, args=(now[0],))
        closer.start()
        closer.join(5)
        assert not closer.is_alive()
        cluster.open_writes()
        await held
        with pytest.raises(BackendUnbound):
            await queued

    _one_worker_loop_scenario(cluster, scenario)
    assert cluster.read_calls["replay"] == 0


def test_connect_that_finishes_after_close_stays_closed_and_is_disconnected():
    """A Connect already inside its native call can finish after close() has set CLOSED.
    Closure is permanent: the connection is recorded so close disconnects it, and the state stays closed."""
    cluster = FakeCluster()
    backend = FakeBackend(cluster)

    async def scenario():
        cluster.gate_metadata()
        connecting = asyncio.ensure_future(backend.connect())
        await _until(lambda: cluster.metadata_waiting == 1)
        closing = asyncio.ensure_future(backend.close())
        await _until(lambda: backend.state == "closed")
        cluster.open_metadata()
        with pytest.raises(BackendUnbound) as refused:
            await connecting
        closed = await closing
        with pytest.raises(BackendUnbound) as later:
            await backend.ensure_story("c", "s")
        return refused.value, closed, later.value

    refused, closed, later = run(_guarded(cluster, scenario()))
    assert refused.permanent and later.permanent
    assert closed == CL_SUCCESS
    assert backend.state == "closed"
    assert backend.teardown_settled
    assert (cluster.connects, cluster.disconnects) == (1, 1)
    assert "restart the MCP server" in str(refused)


# A cancelled acquire leaves no acquisition (review round 1)


def test_cancelled_acquire_whose_worker_started_is_undone():
    cluster = FakeCluster()
    backend = FakeBackend(cluster)

    async def scenario():
        assert await backend.ensure_story("c", "s") == CL_SUCCESS
        cluster.gate_metadata()
        task = asyncio.ensure_future(backend.acquire("c", "s"))
        await _until(lambda: cluster.metadata_waiting == 1)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        cluster.open_metadata()
        await _until(lambda: cluster.releases == 1)
        assert backend.held() == {}
        assert cluster.holders("c", "s") == set()
        assert await backend.acquire("c", "s") == CL_SUCCESS
        assert await backend.release("c", "s") == CL_SUCCESS

    run(_guarded(cluster, scenario()))
    assert backend.held() == {}
    assert cluster.holders("c", "s") == set()
    assert (cluster.acquires, cluster.releases) == (2, 2)


def test_cancelled_acquire_that_finished_first_is_undone():
    """The worker has acquired and recorded its status, but the caller is cancelled before it gets it."""
    finished, resume = threading.Event(), threading.Event()

    class HeldAfterAcquire(FakeBackend):
        def _metadata_call(self, call, *args):
            result = super()._metadata_call(call, *args)
            if call == self._acquire_sync:
                finished.set()
                resume.wait(5)
            return result

    cluster = FakeCluster()
    backend = HeldAfterAcquire(cluster)

    async def scenario():
        assert await backend.ensure_story("c", "s") == CL_SUCCESS
        task = asyncio.ensure_future(backend.acquire("c", "s"))
        await _until(finished.is_set)
        assert backend.held() == {("c", "s"): 1}
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        resume.set()
        await _until(lambda: backend.held() == {})

    run(scenario())
    assert cluster.holders("c", "s") == set()
    assert (cluster.acquires, cluster.releases) == (1, 1)


def test_cancelled_acquire_waiting_for_the_metadata_lock_sends_nothing():
    cluster = FakeCluster()
    backend = FakeBackend(cluster)

    async def scenario():
        assert await backend.ensure_story("c", "s") == CL_SUCCESS
        cluster.gate_metadata()
        listing = asyncio.ensure_future(backend.list_stories("c"))
        await _until(lambda: cluster.metadata_waiting == 1)
        task = asyncio.ensure_future(backend.acquire("c", "s"))
        await asyncio.sleep(0.05)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        cluster.open_metadata()
        await listing
        await asyncio.sleep(0.1)

    run(_guarded(cluster, scenario()))
    assert cluster.acquires == 0
    assert backend.held() == {}


def test_cancelled_unconfirmed_acquire_is_released():
    """AcquireStory can return CL_ERR_OUTCOME_UNCONFIRMED after the visor has held the story
    (MetadataOperationState.h:15-18). Cancelling that acquire still settles it with ReleaseStory."""
    cluster = FakeCluster()
    backend = FakeBackend(cluster)

    async def scenario():
        assert await backend.ensure_story("c", "s") == CL_SUCCESS
        cluster.acquire_statuses.append(CL_ERR_OUTCOME_UNCONFIRMED)
        cluster.gate_metadata()
        task = asyncio.ensure_future(backend.acquire("c", "s"))
        await _until(lambda: cluster.metadata_waiting == 1)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        cluster.open_metadata()
        await _until(lambda: cluster.releases == 1)
        assert backend.held() == {}
        assert cluster.holders("c", "s") == set()

    run(_guarded(cluster, scenario()))
    assert (cluster.acquires, cluster.releases) == (1, 1)


def test_cancelled_unconfirmed_acquire_that_finished_first_is_released():
    """The worker has the unconfirmed result, and the caller is cancelled before it observes it."""
    finished, resume = threading.Event(), threading.Event()

    class HeldAfterAcquire(FakeBackend):
        def _metadata_call(self, call, *args):
            result = super()._metadata_call(call, *args)
            if call == self._acquire_sync:
                finished.set()
                resume.wait(5)
            return result

    cluster = FakeCluster()
    backend = HeldAfterAcquire(cluster)

    async def scenario():
        assert await backend.ensure_story("c", "s") == CL_SUCCESS
        cluster.acquire_statuses.append(CL_ERR_OUTCOME_UNCONFIRMED)
        task = asyncio.ensure_future(backend.acquire("c", "s"))
        await _until(finished.is_set)
        assert backend.held() == {}
        assert cluster.holders("c", "s") == {backend.client_id}
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        resume.set()
        await _until(lambda: cluster.releases == 1)
        assert cluster.holders("c", "s") == set()
        assert backend.held() == {}

    try:
        run(scenario())
    finally:
        resume.set()
    assert (cluster.acquires, cluster.releases) == (1, 1)


# State machine races and transitions (round 4)


async def _with_resume(resume, coro):
    """Ensure a paused worker thread is always unblocked before asyncio.run() joins the executor."""
    try:
        return await coro
    finally:
        resume.set()


def _paused_after_acquire(cluster, pause_on=1):
    """FakeBackend that pauses the `pause_on`-th _acquire_sync after _metadata_call finishes,
    holding its result before the awaiting coroutine resumes. Also signals `undo_done` once any
    out-of-band _undo_acquire thread finishes."""
    finished, resume, undo_done = threading.Event(), threading.Event(), threading.Event()
    seen = [0]

    class PausedAfterAcquire(FakeBackend):
        def _metadata_call(self, call, *args):
            result = super()._metadata_call(call, *args)
            if call == self._acquire_sync:
                seen[0] += 1
                if seen[0] == pause_on:
                    finished.set()
                    resume.wait(5)
            return result

        def _undo_acquire(self, *args, **kwargs):
            try:
                return super()._undo_acquire(*args, **kwargs)
            finally:
                undo_done.set()

    return PausedAfterAcquire(cluster), finished, resume, undo_done


def test_cancelled_older_unconfirmed_acquire_does_not_release_newer_holder():
    """Round 3 blocker 1: acquire A records -23 and pauses; acquire B succeeds; cancelling A must
    not release B's holder."""
    cluster = FakeCluster()
    backend, finished, resume, undo_done = _paused_after_acquire(cluster)

    async def scenario():
        assert await backend.ensure_story("c", "s") == CL_SUCCESS
        cluster.acquire_statuses.append(CL_ERR_OUTCOME_UNCONFIRMED)
        task_a = asyncio.ensure_future(backend.acquire("c", "s"))
        await _until(finished.is_set)
        assert await backend.acquire("c", "s") == CL_SUCCESS
        assert backend.held() == {("c", "s"): 1}
        task_a.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task_a
        resume.set()
        await _until(undo_done.is_set)
        assert backend.held() == {("c", "s"): 1}
        assert cluster.holders("c", "s") == {backend.client_id}
        assert (await backend.write("c", "s", "after-cancel")).status == CL_SUCCESS
        assert await backend.release("c", "s") == CL_SUCCESS

    run(_with_resume(resume, scenario()))
    assert backend.held() == {}
    assert cluster.holders("c", "s") == set()
    assert (cluster.acquires, cluster.releases) == (2, 2)


def test_cancelled_older_unconfirmed_acquire_does_not_touch_newer_unconfirmed():
    """Token isolation across two consecutive unconfirmed acquires: cancelling A after B already
    replaced A's uncertainty must not send a release for B's unconfirmed acquire."""
    cluster = FakeCluster()
    backend, finished, resume, undo_done = _paused_after_acquire(cluster)

    async def scenario():
        assert await backend.ensure_story("c", "s") == CL_SUCCESS
        cluster.acquire_statuses.extend([CL_ERR_OUTCOME_UNCONFIRMED, CL_ERR_OUTCOME_UNCONFIRMED])
        task_a = asyncio.ensure_future(backend.acquire("c", "s"))
        await _until(finished.is_set)
        assert await backend.acquire("c", "s") == CL_ERR_OUTCOME_UNCONFIRMED
        assert cluster.releases == 1
        assert cluster.holders("c", "s") == {backend.client_id}
        task_a.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task_a
        resume.set()
        await _until(undo_done.is_set)
        assert cluster.releases == 1
        assert cluster.holders("c", "s") == {backend.client_id}
        assert await backend.acquire("c", "s") == CL_SUCCESS
        assert (await backend.write("c", "s", "ok")).status == CL_SUCCESS

    run(_with_resume(resume, scenario()))
    assert (cluster.acquires, cluster.releases) == (3, 2)


def test_cancelled_acquire_after_second_acquire_keeps_second_holder():
    """A finishes CL_SUCCESS and pauses; B acquires; cancelling A drops only A's pending token."""
    cluster = FakeCluster()
    backend, finished, resume, undo_done = _paused_after_acquire(cluster)

    async def scenario():
        assert await backend.ensure_story("c", "s") == CL_SUCCESS
        task_a = asyncio.ensure_future(backend.acquire("c", "s"))
        await _until(finished.is_set)
        assert await backend.acquire("c", "s") == CL_SUCCESS
        assert backend.held() == {("c", "s"): 2}
        task_a.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task_a
        resume.set()
        await _until(undo_done.is_set)
        assert backend.held() == {("c", "s"): 1}
        assert cluster.releases == 0
        assert (await backend.write("c", "s", "b-lives")).status == CL_SUCCESS
        assert await backend.release("c", "s") == CL_SUCCESS

    run(_with_resume(resume, scenario()))
    assert backend.held() == {}
    assert cluster.holders("c", "s") == set()
    assert (cluster.acquires, cluster.releases) == (1, 1)


def test_cancelled_acquire_after_second_holder_releases_still_releases_story():
    """A finishes CL_SUCCESS and pauses; B acquires and releases; cancelling A drops the last hold
    and sends ReleaseStory so nothing leaks."""
    cluster = FakeCluster()
    backend, finished, resume, undo_done = _paused_after_acquire(cluster)

    async def scenario():
        assert await backend.ensure_story("c", "s") == CL_SUCCESS
        task_a = asyncio.ensure_future(backend.acquire("c", "s"))
        await _until(finished.is_set)
        assert await backend.acquire("c", "s") == CL_SUCCESS
        assert await backend.release("c", "s") == CL_SUCCESS
        assert cluster.releases == 0
        assert backend.held() == {("c", "s"): 1}
        task_a.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task_a
        resume.set()
        await _until(undo_done.is_set)
        assert backend.held() == {}

    run(_with_resume(resume, scenario()))
    assert cluster.holders("c", "s") == set()
    assert (cluster.acquires, cluster.releases) == (1, 1)


def test_release_cannot_steal_an_acquire_still_in_handoff():
    """While A's acquire is in handoff (not yet delivered to A), an unrelated release() returns
    CL_ERR_NOT_ACQUIRED and leaves A's pending hold intact."""
    cluster = FakeCluster()
    backend, finished, resume, _ = _paused_after_acquire(cluster)

    async def scenario():
        assert await backend.ensure_story("c", "s") == CL_SUCCESS
        task_a = asyncio.ensure_future(backend.acquire("c", "s"))
        await _until(finished.is_set)
        assert await backend.release("c", "s") == CL_ERR_NOT_ACQUIRED
        assert cluster.releases == 0
        resume.set()
        assert await task_a == CL_SUCCESS
        assert (await backend.write("c", "s", "ok")).status == CL_SUCCESS
        assert await backend.release("c", "s") == CL_SUCCESS

    run(_with_resume(resume, scenario()))
    assert (cluster.acquires, cluster.releases) == (1, 1)


def test_refused_cleanup_of_cancelled_unconfirmed_acquire_does_not_fake_a_holder(monkeypatch):
    """Round 3 blocker 2 (in-flight cancel): cleanup ReleaseStory returns CL_ERR_RPC_CAPACITY;
    story stays uncertain (no usable handle) so the next acquire settles cleanup and acquires."""
    monkeypatch.setattr(backend_module, "METADATA_RETRY_S", 0.01)
    cluster = FakeCluster()
    backend = FakeBackend(cluster)

    async def scenario():
        assert await backend.ensure_story("c", "s") == CL_SUCCESS
        cluster.acquire_statuses.append(CL_ERR_OUTCOME_UNCONFIRMED)
        cluster.release_statuses.append(CL_ERR_RPC_CAPACITY)
        cluster.gate_metadata()
        task = asyncio.ensure_future(backend.acquire("c", "s"))
        await _until(lambda: cluster.metadata_waiting == 1)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        cluster.open_metadata()
        await _until(lambda: cluster.releases == 1)
        assert backend.held() == {}
        assert (await backend.write("c", "s", "nope")).status == CL_ERR_NOT_ACQUIRED
        assert await backend.acquire("c", "s") == CL_SUCCESS
        assert (await backend.write("c", "s", "ok")).status == CL_SUCCESS

    run(_guarded(cluster, scenario()))
    assert backend.held() == {("c", "s"): 1}
    assert cluster.holders("c", "s") == {backend.client_id}
    assert (cluster.acquires, cluster.releases) == (2, 2)


def test_refused_cleanup_after_finished_unconfirmed_acquire_retries_until_settled(monkeypatch):
    """Round 3 blocker 2 (finished-first cancel + repeated refusal): a second acquire whose cleanup
    release also fails returns the error (never CL_SUCCESS) and keeps cleanup pending."""
    monkeypatch.setattr(backend_module, "METADATA_RETRY_S", 0.01)
    cluster = FakeCluster()
    backend, finished, resume, undo_done = _paused_after_acquire(cluster)

    async def scenario():
        assert await backend.ensure_story("c", "s") == CL_SUCCESS
        cluster.acquire_statuses.append(CL_ERR_OUTCOME_UNCONFIRMED)
        cluster.release_statuses.extend([CL_ERR_RPC_CAPACITY, CL_ERR_RPC_CAPACITY])
        task_a = asyncio.ensure_future(backend.acquire("c", "s"))
        await _until(finished.is_set)
        task_a.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task_a
        resume.set()
        await _until(undo_done.is_set)
        assert cluster.releases == 1
        assert backend.held() == {}
        assert await backend.acquire("c", "s") == CL_ERR_RPC_CAPACITY
        assert cluster.acquires == 1
        assert backend.held() == {}
        assert (await backend.write("c", "s", "nope")).status == CL_ERR_NOT_ACQUIRED
        assert await backend.acquire("c", "s") == CL_SUCCESS
        assert (await backend.write("c", "s", "ok")).status == CL_SUCCESS

    run(_with_resume(resume, scenario()))
    assert (cluster.acquires, cluster.releases) == (2, 3)


def test_refused_cleanup_of_cancelled_successful_acquire_leaves_cleanup_pending(monkeypatch):
    """Cancelled CL_SUCCESS acquire whose undo ReleaseStory returns CL_ERR_RPC_CAPACITY drops the
    handle into uncertain; the next acquire settles cleanup and re-acquires cleanly."""
    monkeypatch.setattr(backend_module, "METADATA_RETRY_S", 0.01)
    cluster = FakeCluster()
    backend = FakeBackend(cluster)

    async def scenario():
        assert await backend.ensure_story("c", "s") == CL_SUCCESS
        cluster.release_statuses.append(CL_ERR_RPC_CAPACITY)
        cluster.gate_metadata()
        task = asyncio.ensure_future(backend.acquire("c", "s"))
        await _until(lambda: cluster.metadata_waiting == 1)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        cluster.open_metadata()
        await _until(lambda: cluster.releases == 1)
        assert backend.held() == {}
        assert (await backend.write("c", "s", "nope")).status == CL_ERR_NOT_ACQUIRED
        assert await backend.acquire("c", "s") == CL_SUCCESS
        assert (await backend.write("c", "s", "ok")).status == CL_SUCCESS

    run(_guarded(cluster, scenario()))
    assert (cluster.acquires, cluster.releases) == (2, 2)


def test_refused_release_moves_story_to_cleanup_pending(monkeypatch):
    """A normal release() refused with CL_ERR_RPC_CAPACITY drops the handle to uncertain rather
    than keeping a zero-count holder; the next acquire settles ReleaseStory then re-acquires."""
    monkeypatch.setattr(backend_module, "METADATA_RETRY_S", 0.01)
    cluster = FakeCluster()
    backend = FakeBackend(cluster)
    run(_open(backend))
    cluster.release_statuses.append(CL_ERR_RPC_CAPACITY)
    assert run(backend.release("c", "s")) == CL_ERR_RPC_CAPACITY
    assert backend.held() == {}
    assert run(backend.write("c", "s", "nope")).status == CL_ERR_NOT_ACQUIRED
    assert run(backend.release("c", "s")) == CL_ERR_NOT_ACQUIRED
    assert run(backend.acquire("c", "s")) == CL_SUCCESS
    assert (cluster.acquires, cluster.releases) == (2, 2)
    assert run(backend.write("c", "s", "ok")).status == CL_SUCCESS


def test_non_cancelled_unconfirmed_acquire_is_cleaned_up_before_next_acquire():
    """A non-cancelled AcquireStory returning -23 puts the story in uncertain (no handle); the next
    acquire settles it with ReleaseStory before acquiring."""
    cluster = FakeCluster()
    backend = FakeBackend(cluster)
    assert run(backend.ensure_story("c", "s")) == CL_SUCCESS
    cluster.acquire_statuses.append(CL_ERR_OUTCOME_UNCONFIRMED)
    assert run(backend.acquire("c", "s")) == CL_ERR_OUTCOME_UNCONFIRMED
    assert backend.held() == {}
    assert cluster.holders("c", "s") == {backend.client_id}
    assert run(backend.write("c", "s", "nope")).status == CL_ERR_NOT_ACQUIRED
    assert run(backend.acquire("c", "s")) == CL_SUCCESS
    assert (cluster.acquires, cluster.releases) == (2, 1)
    assert run(backend.write("c", "s", "ok")).status == CL_SUCCESS


def test_cancelled_acquire_during_uncertain_cleanup_sends_no_new_acquire():
    """An acquire cancelled while settling a prior uncertain release finishes cleanup to none and
    stops before calling AcquireStory."""
    cluster = FakeCluster()
    backend = FakeBackend(cluster)

    async def scenario():
        await _open(backend)
        cluster.release_statuses.append(CL_ERR_OUTCOME_UNCONFIRMED)
        assert await backend.release("c", "s") == CL_ERR_OUTCOME_UNCONFIRMED
        cluster.gate_metadata()
        task = asyncio.ensure_future(backend.acquire("c", "s"))
        await _until(lambda: cluster.metadata_waiting == 1)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        cluster.open_metadata()
        await _until(lambda: cluster.releases >= 2)
        # Wait for the worker to finish _acquire_sync (either stopping or doing a bogus acquire)
        assert await backend.list_stories("c") == (CL_SUCCESS, ["s"])

    run(_guarded(cluster, scenario()))
    assert cluster.acquires == 1
    assert cluster.releases == 2
    assert backend.held() == {}
    assert cluster.holders("c", "s") == set()


def test_acquire_success_without_handle_stays_uncertain_and_unusable():
    """If a native acquire ever returns CL_SUCCESS with handle=None, the backend never installs a
    usable holder and treats the story as uncertain."""
    drop_once = [True]

    class NullHandleOnce(FakeBackend):
        def _native_acquire(self, chronicle, story, create):
            status, handle = super()._native_acquire(chronicle, story, create)
            if drop_once[0]:
                drop_once[0] = False
                return status, None
            return status, handle

    cluster = FakeCluster()
    backend = NullHandleOnce(cluster)
    assert run(backend.ensure_story("c", "s")) == CL_SUCCESS
    assert run(backend.acquire("c", "s")) == CL_ERR_UNKNOWN
    assert backend.held() == {}
    assert run(backend.write("c", "s", "nope")).status == CL_ERR_NOT_ACQUIRED
    assert run(backend.acquire("c", "s")) == CL_SUCCESS
    assert (cluster.acquires, cluster.releases) == (2, 1)
    assert run(backend.write("c", "s", "ok")).status == CL_SUCCESS


@pytest.mark.parametrize(
    "status, expected_disconnects",
    [
        (CL_ERR_RPC_CAPACITY, 0),
        (CL_ERR_QUERY_SERVICE_UNAVAILABLE, 0),
        (CL_ERR_OUTCOME_UNCONFIRMED, 1),
    ],
)
def test_failed_connect_racing_close_preserves_permanent_close_reason(status, expected_disconnects):
    """Round 3 should-fix 1 + round 5 finding 2: a Connect that fails after close() set closing
    must preserve the permanent close reason for both the racing caller and all later callers, and
    CL_ERR_OUTCOME_UNCONFIRMED must still trigger Disconnect on close."""
    cluster = FakeCluster()
    backend = FakeBackend(cluster)

    async def scenario():
        cluster.connect_statuses.append(status)
        cluster.gate_metadata()
        connecting = asyncio.ensure_future(backend.connect())
        await _until(lambda: cluster.metadata_waiting == 1)
        closing = asyncio.ensure_future(backend.close())
        await _until(lambda: backend.state == "closed")
        cluster.open_metadata()
        with pytest.raises(BackendUnbound) as racing:
            await connecting
        closed = await closing
        with pytest.raises(BackendUnbound) as later:
            await backend.ensure_story("c", "s")
        return racing.value, closed, later.value

    racing, closed, later = run(_guarded(cluster, scenario()))
    assert closed == CL_SUCCESS
    assert racing.permanent and later.permanent
    assert "the backend was closed" in str(racing)
    assert "restart the MCP server" in str(racing)
    assert "the backend was closed" in str(later)
    assert "restart the MCP server" in str(later)
    assert "the backend was closed" in (backend.unbound_reason or "")
    assert backend.state == "closed"
    assert backend.backend_state == "closed"
    assert backend.teardown_settled
    assert (cluster.connects, cluster.disconnects) == (1, expected_disconnects)


@pytest.mark.parametrize("mode", ["portal_down", "unbound_exc"])
def test_portal_or_import_failure_racing_close_preserves_permanent_close_reason(mode):
    """Round 3 should-fix 1: portal refusal or BackendUnbound raised inside Connect while close()
    races must not overwrite the permanent close reason."""
    entered, release = threading.Event(), threading.Event()

    class GatedConnect(FakeBackend):
        def _portal_accepts(self):
            if mode == "portal_down":
                entered.set()
                release.wait(5)
                return False
            return True

        def _native_connect(self):
            if mode == "unbound_exc":
                entered.set()
                release.wait(5)
                raise BackendUnbound("missing native module", permanent=True)
            return super()._native_connect()

    cluster = FakeCluster()
    backend = GatedConnect(cluster)

    async def scenario():
        connecting = asyncio.ensure_future(backend.connect())
        await _until(entered.is_set)
        closing = asyncio.ensure_future(backend.close())
        await _until(lambda: backend.state == "closed")
        release.set()
        with pytest.raises(BackendUnbound) as racing:
            await connecting
        closed = await closing
        with pytest.raises(BackendUnbound) as later:
            await backend.connect()
        return racing.value, closed, later.value

    racing, closed, later = run(_with_resume(release, scenario()))
    assert closed == CL_SUCCESS
    assert racing.permanent and later.permanent
    assert "the backend was closed" in str(racing)
    assert "the backend was closed" in str(later)
    assert "the backend was closed" in (backend.unbound_reason or "")
    assert backend.teardown_settled
    assert cluster.disconnects == 0


def test_connect_finishing_after_close_with_failed_disconnect_retries_disconnect():
    """Racing Connect succeeds while close() is running and the first Disconnect fails: backend
    stays unsettled until a later close() settles Disconnect."""
    cluster = FakeCluster()
    backend = FakeBackend(cluster)

    async def scenario():
        cluster.disconnect_statuses.append(CL_ERR_DEADLINE_EXCEEDED)
        cluster.gate_metadata()
        connecting = asyncio.ensure_future(backend.connect())
        await _until(lambda: cluster.metadata_waiting == 1)
        closing = asyncio.ensure_future(backend.close())
        await _until(lambda: backend.state == "closed")
        cluster.open_metadata()
        with pytest.raises(BackendUnbound) as racing:
            await connecting
        first_close = await closing
        assert first_close == CL_ERR_DEADLINE_EXCEEDED
        assert backend.state == "closed"
        assert not backend.teardown_settled
        second_close = await backend.close()
        return racing.value, second_close

    racing, second_close = run(_guarded(cluster, scenario()))
    assert racing.permanent
    assert second_close == CL_SUCCESS
    assert backend.teardown_settled
    assert (cluster.connects, cluster.disconnects) == (1, 2)


def test_close_after_permanent_connect_failure_preserves_reason():
    """Pre-connect permanent failure (-32) enters closed with its reason; a later close() keeps
    that reason and sends no Disconnect."""
    cluster = FakeCluster()
    cluster.connect_statuses.append(CL_ERR_QUERY_SERVICE_UNAVAILABLE)
    backend = FakeBackend(cluster)
    with pytest.raises(BackendUnbound) as first:
        run(backend.connect())
    assert first.value.permanent
    assert backend.backend_state == "closed"
    assert backend.teardown_settled
    assert run(backend.close()) == CL_SUCCESS
    assert cluster.disconnects == 0
    assert backend.teardown_settled
    assert "CL_ERR_QUERY_SERVICE_UNAVAILABLE" in (backend.unbound_reason or "")
    with pytest.raises(BackendUnbound) as later:
        run(backend.connect())
    assert later.value.permanent
    assert "CL_ERR_QUERY_SERVICE_UNAVAILABLE" in str(later.value)


def test_unconfirmed_connect_stays_unsettled_and_disconnects_on_close():
    """Round 5 finding 2: CL_ERR_OUTCOME_UNCONFIRMED from Connect may have established a native
    connection. The backend stays permanently unbound with teardown unsettled (closing) and tries
    Disconnect on close() until Disconnect confirms it."""
    cluster = FakeCluster()
    cluster.connect_statuses.append(CL_ERR_OUTCOME_UNCONFIRMED)
    cluster.disconnect_statuses.append(CL_ERR_DEADLINE_EXCEEDED)
    backend = FakeBackend(cluster)

    with pytest.raises(BackendUnbound) as first:
        run(backend.connect())
    assert first.value.permanent
    assert backend.state == "closed"
    assert backend.backend_state == "closing"
    assert not backend.teardown_settled
    assert "CL_ERR_OUTCOME_UNCONFIRMED" in (backend.unbound_reason or "")

    # Further calls stay permanently refused without retrying Connect.
    with pytest.raises(BackendUnbound) as retry:
        run(backend.ensure_story("c", "s"))
    assert retry.value.permanent
    assert cluster.connects == 1

    # First close() tries Disconnect and fails -> stays unsettled, reason preserved.
    assert run(backend.close()) == CL_ERR_DEADLINE_EXCEEDED
    assert backend.backend_state == "closing"
    assert not backend.teardown_settled
    assert "CL_ERR_OUTCOME_UNCONFIRMED" in (backend.unbound_reason or "")
    assert cluster.disconnects == 1

    # Second close() confirms Disconnect -> closed and settled; third close() is a no-op.
    assert run(backend.close()) == CL_SUCCESS
    assert backend.backend_state == "closed"
    assert backend.teardown_settled
    assert "CL_ERR_OUTCOME_UNCONFIRMED" in (backend.unbound_reason or "")
    assert run(backend.close()) == CL_SUCCESS
    assert cluster.disconnects == 2


def test_concurrent_and_cancelled_connect_transitions():
    """Two concurrent connect() calls send one native Connect; cancelling the first while in flight
    still leaves the backend cleanly connected for the second."""
    cluster = FakeCluster()
    backend = FakeBackend(cluster)

    async def scenario():
        cluster.gate_metadata()
        first = asyncio.ensure_future(backend.connect())
        await _until(lambda: cluster.metadata_waiting == 1)
        second = asyncio.ensure_future(backend.connect())
        await asyncio.sleep(0.02)
        first.cancel()
        with pytest.raises(asyncio.CancelledError):
            await first
        cluster.open_metadata()
        await second
        assert backend.state == "connected"
        assert await backend.close() == CL_SUCCESS

    run(_guarded(cluster, scenario()))
    assert (cluster.connects, cluster.disconnects) == (1, 1)


def test_acquire_overlapping_close_raises_unbound_and_is_disconnected():
    """An acquire inside _native_acquire when close() starts must raise BackendUnbound(permanent)
    and close()'s Disconnect must release the story."""
    cluster = FakeCluster()
    backend = FakeBackend(cluster)

    async def scenario():
        assert await backend.ensure_story("c", "s") == CL_SUCCESS
        cluster.gate_metadata()
        acquiring = asyncio.ensure_future(backend.acquire("c", "s"))
        await _until(lambda: cluster.metadata_waiting == 1)
        closing = asyncio.ensure_future(backend.close())
        await _until(lambda: backend.state == "closed")
        cluster.open_metadata()
        with pytest.raises(BackendUnbound) as refused:
            await acquiring
        closed = await closing
        return refused.value, closed

    refused, closed = run(_guarded(cluster, scenario()))
    assert refused.permanent
    assert "restart the MCP server" in str(refused)
    assert closed == CL_SUCCESS
    assert backend.held() == {}
    assert cluster.holders("c", "s") == set()
    assert cluster.disconnects == 1


def test_acquire_in_handoff_when_close_runs_raises_unbound():
    """If close() runs after _acquire_sync finished and before the caller claims its token, the
    caller must receive BackendUnbound(permanent) instead of CL_SUCCESS."""
    cluster = FakeCluster()
    backend, finished, resume, _ = _paused_after_acquire(cluster)

    async def scenario():
        assert await backend.ensure_story("c", "s") == CL_SUCCESS
        acquiring = asyncio.ensure_future(backend.acquire("c", "s"))
        await _until(finished.is_set)
        assert await backend.close() == CL_SUCCESS
        resume.set()
        with pytest.raises(BackendUnbound) as refused:
            await acquiring
        return refused.value

    refused = run(_with_resume(resume, scenario()))
    assert refused.permanent
    assert backend.held() == {}
    assert cluster.holders("c", "s") == set()


def test_concurrent_close_calls_disconnect_once_when_first_succeeds():
    cluster = FakeCluster()
    backend = FakeBackend(cluster)

    async def scenario():
        await _open(backend)
        cluster.gate_metadata()
        first = asyncio.ensure_future(backend.close())
        await _until(lambda: cluster.metadata_waiting == 1)
        second = asyncio.ensure_future(backend.close())
        await asyncio.sleep(0.02)
        cluster.open_metadata()
        return await first, await second

    r1, r2 = run(_guarded(cluster, scenario()))
    assert (r1, r2) == (CL_SUCCESS, CL_SUCCESS)
    assert cluster.disconnects == 1
    assert backend.teardown_settled


def test_write_retry_after_release_returns_not_acquired():
    """A write retrying CL_ERR_RPC_CAPACITY re-checks story ownership on the next attempt and
    returns CL_ERR_NOT_ACQUIRED without calling native write if the story was released."""
    cluster = FakeCluster()
    now = [100.0]

    async def release_during_pause(seconds):
        now[0] += seconds
        assert await backend.release("c", "s") == CL_SUCCESS

    backend = FakeBackend(cluster, sleep=release_during_pause, monotonic=lambda: now[0])
    run(_open(backend))
    cluster.script_write(status=CL_ERR_RPC_CAPACITY)
    result = run(backend.write("c", "s", "x", deadline=now[0] + 5))
    assert result == (CL_ERR_NOT_ACQUIRED, 0, 0, 0)
    assert cluster.write_calls == 1


def test_write_retry_does_not_move_to_replacement_acquisition():
    """Round 5 blocker: if the story is released and re-acquired during a write retry pause, the
    retry must fail with CL_ERR_NOT_ACQUIRED and never run on the replacement handle."""
    cluster = FakeCluster()
    now = [100.0]

    async def replace_during_pause(seconds):
        now[0] += seconds
        assert await backend.release("c", "s") == CL_SUCCESS
        assert await backend.acquire("c", "s") == CL_SUCCESS

    backend = FakeBackend(cluster, sleep=replace_during_pause, monotonic=lambda: now[0])
    run(_open(backend))
    cluster.script_write(status=CL_ERR_RPC_CAPACITY)
    result = run(backend.write("c", "s", "stale-write", deadline=now[0] + 5))
    assert result == (CL_ERR_NOT_ACQUIRED, 0, 0, 0)
    assert cluster.write_calls == 1
    assert cluster.stored("c", "s") == []
    # A new write started on the replacement acquisition succeeds normally.
    assert run(backend.write("c", "s", "fresh-write")).status == CL_SUCCESS
    assert [e.record for e in cluster.stored("c", "s")] == [b"fresh-write"]


def test_playback_retry_does_not_move_to_replacement_acquisition():
    """Round 5 blocker (playback): if the story is released and re-acquired during a playback
    retry pause, the retry must fail with CL_ERR_NOT_ACQUIRED and never run on the new handle."""
    cluster = FakeCluster()
    now = [100.0]

    async def replace_during_pause(seconds):
        now[0] += seconds
        assert await backend.release("c", "s") == CL_SUCCESS
        assert await backend.acquire("c", "s") == CL_SUCCESS

    backend = FakeBackend(cluster, sleep=replace_during_pause, monotonic=lambda: now[0])
    run(_open(backend))
    assert run(backend.write("c", "s", "event-1")).status == CL_SUCCESS
    cluster.read_statuses["playback"].append(CL_ERR_RPC_CAPACITY)
    result = run(backend.playback("c", "s", 5, deadline=now[0] + 5))
    assert result == (CL_ERR_NOT_ACQUIRED, [])
    assert cluster.read_calls["playback"] == 1
    # A new playback started on the replacement acquisition succeeds.
    fresh = run(backend.playback("c", "s", 5))
    assert fresh.status == CL_SUCCESS
    assert [e.record for e in fresh.events] == [b"event-1"]


def test_write_retry_succeeds_when_same_acquisition_gains_another_holder():
    """A second acquire on the same live acquisition keeps the same acquisition token, so an
    in-progress write retry still succeeds."""
    cluster = FakeCluster()
    now = [100.0]

    async def add_holder_during_pause(seconds):
        now[0] += seconds
        assert await backend.acquire("c", "s") == CL_SUCCESS

    backend = FakeBackend(cluster, sleep=add_holder_during_pause, monotonic=lambda: now[0])
    run(_open(backend))
    cluster.script_write(status=CL_ERR_RPC_CAPACITY)
    result = run(backend.write("c", "s", "same-acq", deadline=now[0] + 5))
    assert result.status == CL_SUCCESS
    assert [e.record for e in cluster.stored("c", "s")] == [b"same-acq"]
    assert backend.held() == {("c", "s"): 2}


def test_explicit_backend_and_story_states_are_observable_at_gates(monkeypatch):
    """Every BackendState (unbound, connecting, connected, closing, closed) and StoryState (none,
    acquiring, held, uncertain, releasing) is directly observable while gated."""
    monkeypatch.setattr(backend_module, "METADATA_RETRY_S", 0.01)
    cluster = FakeCluster()
    backend = FakeBackend(cluster)

    async def scenario():
        assert backend.backend_state == "unbound"
        assert backend.story_state("c", "s") == "none"

        # unbound -> connecting -> connected
        cluster.gate_metadata()
        conn = asyncio.ensure_future(backend.connect())
        await _until(lambda: cluster.metadata_waiting == 1)
        assert backend.backend_state == "connecting"
        cluster.open_metadata()
        await conn
        assert backend.backend_state == "connected"

        assert await backend.ensure_story("c", "s") == CL_SUCCESS

        # none -> acquiring -> held
        cluster.gate_metadata()
        acq = asyncio.ensure_future(backend.acquire("c", "s"))
        await _until(lambda: cluster.metadata_waiting == 1)
        assert backend.story_state("c", "s") == "acquiring"
        cluster.open_metadata()
        assert await acq == CL_SUCCESS
        assert backend.story_state("c", "s") == "held"

        # held -> releasing -> uncertain (on refused release)
        cluster.release_statuses.append(CL_ERR_RPC_CAPACITY)
        cluster.gate_metadata()
        rel = asyncio.ensure_future(backend.release("c", "s"))
        await _until(lambda: cluster.metadata_waiting == 1)
        assert backend.story_state("c", "s") == "releasing"
        cluster.open_metadata()
        assert await rel == CL_ERR_RPC_CAPACITY
        assert backend.story_state("c", "s") == "uncertain"

        # connected -> closing -> closed
        cluster.gate_metadata()
        closing = asyncio.ensure_future(backend.close())
        await _until(lambda: cluster.metadata_waiting == 1)
        assert backend.backend_state == "closing"
        cluster.open_metadata()
        assert await closing == CL_SUCCESS
        assert backend.backend_state == "closed"
        assert backend.story_state("c", "s") == "none"

    run(_guarded(cluster, scenario()))


def test_release_hold_retries_uncertain_release_without_reacquiring(monkeypatch):
    monkeypatch.setattr(backend_module, "METADATA_RETRY_S", 0.01)
    cluster = FakeCluster()
    backend = FakeBackend(cluster)

    async def scenario():
        assert await backend.ensure_story("c", "s") == CL_SUCCESS
        res = await backend.acquire_hold("c", "s")
        assert res.status == CL_SUCCESS and res.token > 0
        cluster.release_statuses.append(CL_ERR_RPC_CAPACITY)
        assert await backend.release_hold("c", "s", res.token) == CL_ERR_RPC_CAPACITY
        assert backend.story_state("c", "s") == "uncertain"
        assert cluster.holders("c", "s") == {backend.client_id}
        acquires_before = cluster.acquires
        assert await backend.release_hold("c", "s", res.token) == CL_SUCCESS
        assert cluster.acquires == acquires_before
        assert backend.story_state("c", "s") == "none"
        assert cluster.holders("c", "s") == set()

    run(scenario())


def test_stale_release_hold_does_not_release_newer_acquisition_or_uncertainty(monkeypatch):
    monkeypatch.setattr(backend_module, "METADATA_RETRY_S", 0.01)
    cluster = FakeCluster()
    backend = FakeBackend(cluster)

    async def scenario():
        assert await backend.ensure_story("c", "s") == CL_SUCCESS
        first = await backend.acquire_hold("c", "s")
        assert first.status == CL_SUCCESS
        cluster.release_statuses.append(CL_ERR_RPC_CAPACITY)
        assert await backend.release_hold("c", "s", first.token) == CL_ERR_RPC_CAPACITY
        assert backend.story_state("c", "s") == "uncertain"

        second = await backend.acquire_hold("c", "s")
        assert second.status == CL_SUCCESS and second.token != first.token
        assert backend.held() == {("c", "s"): 1}
        releases_before = cluster.releases
        assert await backend.release_hold("c", "s", first.token) == CL_ERR_NOT_ACQUIRED
        assert cluster.releases == releases_before
        assert backend.held() == {("c", "s"): 1}
        assert cluster.holders("c", "s") == {backend.client_id}

        cluster.release_statuses.append(CL_ERR_RPC_CAPACITY)
        assert await backend.release_hold("c", "s", second.token) == CL_ERR_RPC_CAPACITY
        assert backend.story_state("c", "s") == "uncertain"
        releases_before = cluster.releases
        assert await backend.release_hold("c", "s", first.token) == CL_ERR_NOT_ACQUIRED
        assert cluster.releases == releases_before
        assert backend.story_state("c", "s") == "uncertain"

        assert await backend.release_hold("c", "s", second.token) == CL_SUCCESS
        assert backend.story_state("c", "s") == "none"
        assert cluster.holders("c", "s") == set()

    run(scenario())


def test_release_hold_is_idempotent_among_shared_holders():
    cluster = FakeCluster()
    backend = FakeBackend(cluster)

    async def scenario():
        assert await backend.ensure_story("c", "s") == CL_SUCCESS
        first = await backend.acquire_hold("c", "s")
        second = await backend.acquire_hold("c", "s")
        assert first.status == CL_SUCCESS and second.status == CL_SUCCESS
        assert first.token != second.token
        assert backend.held() == {("c", "s"): 2}
        assert await backend.release_hold("c", "s", first.token) == CL_SUCCESS
        assert backend.held() == {("c", "s"): 1}
        assert await backend.release_hold("c", "s", first.token) == CL_ERR_NOT_ACQUIRED
        assert backend.held() == {("c", "s"): 1}
        assert cluster.releases == 0
        assert backend.release_hold_sync("c", "s", second.token) == CL_SUCCESS
        assert backend.held() == {}
        assert cluster.releases == 1

    run(scenario())


def test_release_hold_rejects_invalid_tokens():
    cluster = FakeCluster()
    backend = FakeBackend(cluster)
    for bad in (0, -1, True, "1", None):
        with pytest.raises(ValueError):
            run(backend.release_hold("c", "s", bad))
        with pytest.raises(ValueError):
            backend.release_hold_sync("c", "s", bad)


def test_data_calls_stay_tied_to_explicit_hold_token():
    cluster = FakeCluster()
    backend = FakeBackend(cluster)

    async def scenario():
        assert await backend.ensure_story("c", "s") == CL_SUCCESS
        first = await backend.acquire_hold("c", "s")
        second = await backend.acquire_hold("c", "s")
        assert first.status == CL_SUCCESS and second.status == CL_SUCCESS
        assert (await backend.write("c", "s", "ok", hold_token=first.token)).status == CL_SUCCESS
        assert (await backend.replay("c", "s", 0, 1 << 63, hold_token=first.token)).status == CL_SUCCESS
        assert (await backend.tail("c", "s", Position.from_start(), 10, hold_token=first.token)).status == CL_SUCCESS
        assert (await backend.playback("c", "s", 1, hold_token=first.token)).status == CL_SUCCESS

        # Dropping first's hold while second still holds the story refuses first's token on all 4 calls.
        assert await backend.release_hold("c", "s", first.token) == CL_SUCCESS
        assert (await backend.write("c", "s", "stale", hold_token=first.token)).status == CL_ERR_NOT_ACQUIRED
        assert (await backend.replay("c", "s", 0, 1 << 63, hold_token=first.token)).status == CL_ERR_NOT_ACQUIRED
        tail_stale = await backend.tail("c", "s", Position.from_start(), 10, hold_token=first.token)
        assert tail_stale.status == CL_ERR_NOT_ACQUIRED
        assert (await backend.playback("c", "s", 1, hold_token=first.token)).status == CL_ERR_NOT_ACQUIRED

        # Second's hold token still works cleanly.
        assert (await backend.write("c", "s", "second", hold_token=second.token)).status == CL_SUCCESS
        assert await backend.release_hold("c", "s", second.token) == CL_SUCCESS

    run(scenario())
