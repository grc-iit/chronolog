"""Cross-story search tests with a fake clock, backend and keeper cluster."""

import asyncio
import random
import threading
from types import SimpleNamespace

import pytest

from chronomcp import backend as api
from chronomcp import remember
from chronomcp import search as search_module
from chronomcp.search import SearchFailed, search
from chronomcp.search_query import parse_search
from tests.fake_backend import FakeBackend, FakeClock, FakeCluster, NS, _matches

HOUR = 3600 * NS
END = 30 * HOUR


class SearchHarness:
    def __init__(self, monkeypatch, *, real_loop_time=False):
        self.clock = FakeClock(END + 120 * NS)
        self.cluster = FakeCluster(self.clock)
        self.backend = FakeBackend(self.cluster, monotonic=self.monotonic, sleep=self.advance)
        self.replays = []
        self.lookups = []
        self.acquires = []
        monkeypatch.setattr(search_module, "monotonic", self.monotonic)
        monkeypatch.setattr(remember, "time", SimpleNamespace(monotonic=self.monotonic))
        if not real_loop_time:
            monkeypatch.setattr(asyncio.get_running_loop(), "time", self.monotonic)
        for method, calls in (("replay", self.replays), ("find_links_to", self.lookups),
                              ("acquire_hold", self.acquires)):
            original = getattr(self.backend, method)

            async def record(*args, original=original, calls=calls, **kwargs):
                calls.append((args, kwargs))
                return await original(*args, **kwargs)

            monkeypatch.setattr(self.backend, method, record)

    def monotonic(self):
        return self.clock.now_ns() / NS

    async def advance(self, seconds):
        self.clock.advance(seconds)

    async def stories(self, *names):
        assert await self.backend.ensure_story("c", "_") == api.CL_SUCCESS
        for name in names:
            hold = await self.backend.acquire_hold("c", name)
            assert hold.status == api.CL_SUCCESS
            assert await self.backend.release_hold("c", name, hold.token) == api.CL_SUCCESS
        self.acquires.clear()

    def event(self, story, time, client=9, index=1, *, kind="failure", actor="", links=(), attributes=None):
        event = api.Event(time, client, index, b"record", api.Fields(kind, actor, attributes or {}, links))
        self.cluster._store(self.cluster._chronicles["c"][story], event, "keeper-1")
        return api.EventKey("c", story, time, client, index)

    def query(self, *, chronicle="c", stories=None, since=None, until=END, kinds=("failure",),
              actors=None, attributes=None, link_to=None, event_ids=None, max_results=20):
        return parse_search(chronicle, stories, list(kinds) if kinds is not None else None, actors, attributes,
                            link_to, event_ids, None if since is None else str(since),
                            None if until is None else str(until), max_results=max_results,
                            default_chronicle=None, now_ns=self.clock.now_ns())

    async def run(self, *, query=None, **kwargs):
        return await search(self.backend, query if query is not None else self.query(**kwargs),
                            deadline=self.monotonic() + 10, now_ns=self.clock.now_ns())

    def holds(self, *stories):
        return {story: self.cluster.holders("c", story) for story in stories}


@pytest.fixture
async def h(monkeypatch):
    return SearchHarness(monkeypatch)


@pytest.fixture
async def real_loop_h(monkeypatch):
    # Keep the search clock fake while letting asyncio.wait_for expire.
    return SearchHarness(monkeypatch, real_loop_time=True)


def keys(answer):
    return [api.EventKey("c", result.story, result.event.time, result.event.client_id, result.event.index)
            for result in answer.results]


async def test_order_cut_and_exclusive_continuation(h):
    await h.stories("a", "b", "fixes")
    ten = h.event("a", END - 10)
    nine_a = h.event("a", END - 11)
    nine_b = h.event("b", END - 11)
    eight = h.event("b", END - 12)
    fix = h.event("fixes", END + NS, kind="fix", links=(api.Link("replaces", nine_a),))

    started = h.monotonic()
    first = await h.run(stories=["b", "a"], since=END - 20, max_results=2)
    assert {options["deadline"] for _, options in h.replays} == {started + 8}
    assert {options["deadline"] for _, options in h.lookups} == {started + 10}
    assert keys(first) == [ten, nine_b, nine_a]
    assert first.results[-1].replaced_by == [fix]
    assert first.searched_from == nine_a.time
    assert first.searched_through == END
    assert first.has_more and not first.answer_complete
    assert sorted((args[1], args[3], args[4], args[5]) for args, _ in h.lookups) == [
        (name, "replaces", nine_a.time - 60 * NS, h.clock.now_ns()) for name in ("a", "b", "fixes")
    ]
    assert set(h.lookups[0][0][2]) == {ten, nine_a, nine_b}
    assert first.replacements_checked_from == nine_a.time - 60 * NS
    assert first.replacements_checked_through == h.clock.now_ns() - 16 * NS
    assert h.holds("a", "b", "fixes") == {"a": set(), "b": set(), "fixes": set()}

    second = await h.run(stories=["a", "b"], since=END - 20, until=first.searched_from)
    assert keys(second) == [eight]
    assert second.answer_complete and not second.has_more


@pytest.mark.parametrize("refused_story", ["runs", "fixes"])
async def test_search_retries_capacity_refused_acquire(h, monkeypatch, refused_story):
    await h.stories("runs", "fixes")
    old = h.event("runs", END - 10)
    fix = h.event("fixes", END + NS, kind="fix", links=(api.Link("replaces", old),))
    acquire = h.backend._native_acquire
    refused = False

    def refuse_once(chronicle, story, create):
        nonlocal refused
        if not refused and story == refused_story:
            refused = True
            return api.CL_ERR_RPC_CAPACITY, None
        return acquire(chronicle, story, create)

    monkeypatch.setattr(h.backend, "_native_acquire", refuse_once)
    answer = await h.run(stories=["runs"], since=END - 20)
    assert refused
    assert answer.answer_complete and answer.not_covered == []
    assert keys(answer) == [old]
    assert answer.results[0].replaced_by == [fix]
    assert answer.replacements_checked_through is not None
    assert h.holds("runs", "fixes") == {"runs": set(), "fixes": set()}


async def test_cut_again_uses_time_order_before_replaced_order(h):
    await h.stories("a")
    oldest = h.event("a", END - 30)
    middle = h.event("a", END - 20)
    newest = h.event("a", END - 10)
    fix = h.event("a", END - 5, kind="fix", links=(api.Link("replaces", newest),))
    answer = await h.run(since=END - 40)
    assert keys(answer) == [middle, oldest, newest]
    assert answer.answer_complete

    answer.cut(2)
    assert keys(answer) == [middle, newest]
    assert answer.results[-1].replaced_by == [fix]
    assert (answer.searched_from, answer.searched_through) == (middle.time, END)
    assert answer.has_more and not answer.answer_complete

    answer.cut(1)
    assert keys(answer) == [newest]
    assert answer.searched_from == newest.time
    with pytest.raises(ValueError):
        answer.cut(0)


async def test_cut_keeps_the_newest_time_group(h):
    await h.stories("a", "b")
    h.event("a", END - 20)
    one = h.event("a", END - 10)
    two = h.event("b", END - 10)
    answer = await h.run(since=END - 30)
    answer.cut(1)
    assert keys(answer) == [one, two]


@pytest.mark.parametrize("with_stories", [False, True])
@pytest.mark.parametrize("closed", [False, True])
async def test_empty_answer(h, with_stories, closed):
    await h.stories(*(["s"] if with_stories else []))
    answer = await h.run(until=END if closed else None)
    assert answer.results == answer.not_covered == []
    assert answer.searched_from == 0
    frontier = h.clock.now_ns() - 16 * NS if with_stories and not closed else END if closed else h.clock.now_ns()
    assert answer.searched_through == frontier
    assert answer.answer_complete is closed
    assert not answer.has_more
    assert h.lookups == []
    assert answer.replacements_checked_through == h.clock.now_ns()
    assert answer.replacements_checked_from == h.clock.now_ns()
    before = (answer.searched_from, answer.searched_through, answer.answer_complete)
    answer.cut(1)
    assert (answer.searched_from, answer.searched_through, answer.answer_complete) == before


async def test_claim_is_normal_and_final_is_exclusive(h):
    await h.stories("s")
    h.cluster.freeze_keeper("keeper-1")
    frontier = h.cluster.frontier("c", "s")
    final = h.event("s", frontier - 1)
    tentative = h.event("s", frontier)
    h.clock.advance(16)
    answer = await h.run(since=frontier - 5, until=frontier + 1)
    assert keys(answer) == [tentative, final]
    assert [result.final for result in answer.results] == [False, True]
    assert answer.searched_through == frontier
    assert answer.not_covered == []
    assert not answer.answer_complete and not answer.has_more

    answer.cut(1)
    assert answer.searched_from == answer.searched_through == frontier


async def test_cut_inside_tentative_seconds_clamps_the_frontier(h):
    await h.stories("s")
    frontier = h.cluster.frontier("c", "s")
    h.event("s", frontier + 1)
    newest = h.event("s", frontier + 2)
    answer = await h.run(since=frontier - 5, until=frontier + 3)
    assert answer.searched_through == frontier
    answer.cut(1)
    assert keys(answer) == [newest]
    assert answer.searched_from == answer.searched_through == newest.time
    assert not answer.results[0].final


async def test_windows_share_boundaries_and_grow_by_four(h):
    await h.stories("a", "b")
    answer = await h.run(since=END - 8 * HOUR)
    bounds = [(END - HOUR, END), (END - 5 * HOUR, END - HOUR), (END - 8 * HOUR, END - 5 * HOUR)]
    assert sorted((args[1], args[2], args[3]) for args, _ in h.replays) == sorted(
        (story, start, end) for story in ("a", "b") for start, end in bounds
    )
    assert answer.answer_complete and answer.searched_from == END - 8 * HOUR


async def test_truncation_rereads_the_newer_half_for_both_stories(h):
    await h.stories("a", "b")
    h.cluster.replay_max_events = 1
    h.event("a", END - 10 * NS)
    newer = h.event("a", END - 2 * NS)
    same_window = h.event("b", END - 3 * NS)

    answer = await h.run(since=END - 16 * NS, max_results=2)
    assert keys(answer) == [newer, same_window]
    assert answer.not_covered == []
    assert answer.searched_from == END - 8 * NS
    assert sorted((args[1], args[2], args[3]) for args, _ in h.replays) == [
        (story, start, END) for story in ("a", "b") for start in (END - 16 * NS, END - 8 * NS)
    ]


async def test_cap_hidden_by_claim_still_rereads_newest_matches(h):
    await h.stories("s")
    h.cluster.freeze_keeper("keeper-1")
    frontier = h.cluster.frontier("c", "s")
    h.cluster.replay_max_events = 1
    h.event("s", frontier + NS)
    newest = h.event("s", frontier + 6 * NS)
    answer = await h.run(since=frontier, until=frontier + 8 * NS, max_results=1)
    assert keys(answer) == [newest]
    assert answer.not_covered == []
    assert not answer.results[0].final


async def test_split_window_keeps_newer_half_at_least_one_second(h):
    await h.stories("s")
    h.cluster.replay_max_events = 1
    oldest = h.event("s", END - NS)
    h.event("s", END - 1)

    answer = await h.run(since=END - NS - NS // 2)
    assert [(args[2], args[3]) for args, _ in h.replays] == [
        (END - NS - NS // 2, END), (END - NS, END),
    ]
    assert answer.not_covered == [("s", "truncated")]
    assert keys(answer) == [oldest]


async def test_truncation_at_one_second_keeps_tentative_rows_and_skips_failed_story(h):
    await h.stories("a", "b")
    h.cluster.replay_max_events = 1
    oldest = h.event("a", END - NS)
    h.event("a", END - NS + 1)
    complete = h.event("b", END - 3 * NS)

    answer = await h.run(since=END - 4 * NS)
    assert keys(answer) == [oldest, complete]
    assert [result.final for result in answer.results] == [False, True]
    assert answer.not_covered == [("a", "truncated")]
    assert answer.searched_through == END
    assert not answer.answer_complete
    assert (END - NS, END) in [(args[2], args[3]) for args, _ in h.replays if args[1] == "a"]
    assert all(args[3] == END for args, _ in h.replays if args[1] == "a")


@pytest.mark.parametrize("reason", ["no_answer", "restart_gate", "no_roster", "archive_unreadable", "mode_off"])
async def test_other_holding_reasons_exclude_story_and_keep_rows(h, monkeypatch, reason):
    await h.stories("bad", "good")
    bad = h.event("bad", END - 2)
    good = h.event("good", END - 3)
    replay = h.backend.replay

    async def partial(*args, **kwargs):
        reply = await replay(*args, **kwargs)
        if args[1] == "bad":
            return reply._replace(status=api.CL_ERR_PARTIAL_RESULT, holding_back=[("keeper-1", reason)])
        return reply

    monkeypatch.setattr(h.backend, "replay", partial)
    answer = await h.run(since=END - 2 * HOUR)
    assert keys(answer) == [bad, good]
    assert [result.final for result in answer.results] == [False, True]
    assert answer.not_covered == [("bad", reason)]
    assert answer.searched_through == END
    assert [args[1] for args, _ in h.replays].count("bad") == 1


async def test_refusal_in_older_round_clears_final_from_earlier_reply(h, monkeypatch):
    await h.stories("s")
    event = h.event("s", END - 2)
    replay = h.backend.replay

    async def refuse(*args, **kwargs):
        if args[3] < END:
            return api.ReplayResult(api.CL_ERR_NOT_AUTHORIZED, [], 0, [])
        return await replay(*args, **kwargs)

    monkeypatch.setattr(h.backend, "replay", refuse)
    answer = await h.run(since=END - 2 * HOUR)
    assert keys(answer) == [event]
    assert not answer.results[0].final
    assert answer.not_covered == [("s", "rejected")]
    assert answer.searched_through == answer.searched_from


async def test_refused_acquire_and_missing_story_do_not_create_or_hold_story(h):
    await h.stories("a")
    h.cluster.acquire_statuses.append(api.CL_ERR_NO_KEEPERS)
    answer = await h.run(stories=["absent", "a"], since=END - 5)
    assert sorted(answer.not_covered) == [("a", "unavailable"), ("absent", "not_found")]
    assert [args[1] for args, _ in h.acquires] == ["a"]
    assert h.holds("a") == {"a": set()}
    assert (await h.backend.list_stories("c")).stories == ["a"]


def delete_after_listing(h, monkeypatch, *names):
    """Another client destroys the stories right after the search read the catalog."""
    listing = h.backend.list_stories

    async def list_then_delete(chronicle):
        reply = await listing(chronicle)
        for name in names:
            h.cluster.destroy_story(chronicle, name)
        return reply

    monkeypatch.setattr(h.backend, "list_stories", list_then_delete)
    return listing


async def test_story_deleted_before_the_replacement_lookup_stays_deleted(h, monkeypatch):
    await h.stories("a", "b")
    match = h.event("a", END - 2)
    listing = delete_after_listing(h, monkeypatch, "b")
    answer = await h.run(stories=["a"], since=END - 10)
    assert (await listing("c")).stories == ["a"]
    assert keys(answer) == [match]
    assert answer.not_covered == []
    assert answer.replacements_checked_from is None
    assert answer.replacements_checked_through is None
    assert h.holds("a") == {"a": set()}


async def test_chosen_story_deleted_after_the_listing_is_not_found(h, monkeypatch):
    await h.stories("a", "b")
    match = h.event("a", END - 2)
    listing = delete_after_listing(h, monkeypatch, "b")
    answer = await h.run(since=END - 10)
    assert (await listing("c")).stories == ["a"]
    assert keys(answer) == [match]
    assert answer.not_covered == [("b", "not_found")]
    assert not answer.answer_complete
    assert answer.replacements_checked_from is None
    assert answer.replacements_checked_through is None
    assert [args[1] for args, _ in h.replays] == ["a"]


async def test_uncertain_acquire_is_left_for_the_backend_to_settle(h):
    await h.stories("a")
    h.cluster.acquire_statuses.append(api.CL_ERR_OUTCOME_UNCONFIRMED)
    orphans = []
    answer = await search(h.backend, h.query(since=END - 5), deadline=h.monotonic() + 10,
                          now_ns=h.clock.now_ns(), on_orphan=lambda *args: orphans.append(args))
    assert answer.not_covered == [("a", "unknown")]
    assert h.holds("a") == {"a": {h.backend.client_id}}
    assert h.backend.story_state("c", "a") is api.StoryState.UNCERTAIN
    assert orphans == []
    hold = await h.backend.acquire_hold("c", "a")
    assert hold.status == api.CL_SUCCESS
    await h.backend.release_hold("c", "a", hold.token)
    assert h.holds("a") == {"a": set()}


@pytest.mark.parametrize("callbacks", [False, True])
async def test_refused_release_leaves_only_its_own_token_for_cleanup(h, callbacks, monkeypatch):
    monkeypatch.setattr(api, "METADATA_RETRY_S", 0.01)
    await h.stories("a")
    h.cluster.release_statuses.append(api.CL_ERR_RPC_CAPACITY)
    orphans = {}
    settled = []
    options = {}
    if callbacks:
        options = {"on_orphan": lambda c, s, t: orphans.update({t: (c, s)}), "on_orphan_settled": settled.append}
    await search(h.backend, h.query(since=END - 5), deadline=h.monotonic() + 10, now_ns=h.clock.now_ns(), **options)
    assert h.backend.story_state("c", "a") is api.StoryState.UNCERTAIN
    assert len(orphans) == int(callbacks)
    assert settled == []
    assert h.holds("a") == {"a": {h.backend.client_id}}
    if callbacks:
        token, = orphans
        assert await h.backend.release_hold(*orphans[token], token) == api.CL_SUCCESS
        assert h.holds("a") == {"a": set()}
    else:
        hold = await h.backend.acquire_hold("c", "a")
        assert hold.status == api.CL_SUCCESS
        await h.backend.release_hold("c", "a", hold.token)
        assert h.holds("a") == {"a": set()}


async def test_predicate_none_and_repeated_story(h):
    await h.stories("a", "b")
    key = h.event("a", END - 2)
    answer = await h.run(stories=["a", "b", "a"], kinds=None, since=END - 10, event_ids=[
        {"story": key.story, "time": str(key.time), "client_id": str(key.client_id), "index": str(key.index)}
    ])
    assert keys(answer) == [key]
    assert [args[1] for args, _ in h.replays] == ["a"]
    assert sorted(args[1] for args, _ in h.lookups) == ["a", "b"]
    assert answer.answer_complete


@pytest.mark.parametrize("failure,status", [
    ("unbound", api.CL_ERR_NO_CONNECTION), ("missing", api.CL_ERR_NOT_EXIST), ("refused", api.CL_ERR_NOT_AUTHORIZED),
])
async def test_whole_call_failures(h, monkeypatch, failure, status):
    if failure == "unbound":
        h.cluster.portal_up = False
    elif failure == "refused":
        monkeypatch.setattr(h.backend, "_native_show_stories", lambda *args: (status, []))
    with pytest.raises(SearchFailed) as error:
        await h.run()
    assert error.value.status == status
    assert error.value.text and str(error.value) == error.value.text
    assert h.acquires == []


async def test_capacity_is_retried_by_backend(h):
    await h.stories("s")
    event = h.event("s", END - 5)
    h.cluster.read_statuses["replay"].append(api.CL_ERR_RPC_CAPACITY)
    answer = await h.run(since=END - 10)
    assert keys(answer) == [event]
    assert answer.answer_complete
    assert len(h.replays) == 1
    assert h.cluster.read_calls["replay"] == 3


@pytest.mark.parametrize("status", [api.CL_ERR_RPC_CAPACITY, api.CL_ERR_NO_PLAYERS])
@pytest.mark.parametrize("round_number", [1, 2])
async def test_retryable_refusal_preserves_last_whole_round(h, monkeypatch, status, round_number):
    await h.stories("a", "b")
    early = [h.event("a", END - delta) for delta in range(1, 4)]
    older = h.event("a", END - HOUR - 1)
    replay = h.backend._native_replay
    attempts = []

    def refuse(chronicle, story, start, end, predicate):
        if story == "b" and end == (END if round_number == 1 else END - HOUR):
            attempts.append(end)
            return api.ReplayResult(status, [], 0, [])
        return replay(chronicle, story, start, end, predicate)

    monkeypatch.setattr(h.backend, "_native_replay", refuse)
    monkeypatch.setattr(h.backend._rng, "uniform", lambda *_: 0.0625)
    answer = await h.run(since=END - 2 * HOUR)
    assert len(attempts) > 1
    assert all(row.final for row in answer.results)
    assert answer.searched_through == END
    assert not answer.answer_complete
    if round_number == 1:
        assert keys(answer) == [*early, older]
        assert answer.searched_from == END - 2 * HOUR
        assert answer.not_covered == [("b", "unavailable")]
        assert not answer.has_more
    else:
        assert keys(answer) == early
        assert answer.searched_from == END - HOUR
        assert answer.not_covered == []
        assert answer.has_more


@pytest.mark.parametrize("phase", ["acquire", "replay"])
async def test_search_connection_status_raises_search_failed(h, monkeypatch, phase):
    await h.stories("s")
    if phase == "acquire":
        h.cluster.acquire_statuses.append(api.CL_ERR_NO_CONNECTION)
    else:
        monkeypatch.setattr(h.backend, "_native_replay",
                            lambda *args: api.ReplayResult(api.CL_ERR_NO_CONNECTION, [], 0, []))
    with pytest.raises(SearchFailed) as error:
        await h.run()
    assert error.value.status == api.CL_ERR_NO_CONNECTION
    assert h.holds("s") == {"s": set()}


async def test_catalog_deadline_raises_search_failed(h, monkeypatch):
    await h.stories("s")
    listing = h.backend.list_stories
    entered, gate, finished = asyncio.Event(), asyncio.Event(), asyncio.Event()

    async def gated(*args):
        entered.set()
        await gate.wait()
        try:
            return await listing(*args)
        finally:
            finished.set()

    monkeypatch.setattr(h.backend, "list_stories", gated)
    task = asyncio.create_task(h.run())
    await entered.wait()
    try:
        await h.advance(8)
        with pytest.raises(SearchFailed) as error:
            await task
        assert error.value.status == api.CL_ERR_DEADLINE_EXCEEDED
        assert h.acquires == []
    finally:
        gate.set()
        await finished.wait()


async def test_deadline_between_catalog_and_first_round_marks_stories(h, monkeypatch):
    await h.stories("s")
    bounded = search_module._bounded

    async def advance_after_listing(*args):
        reply = await bounded(*args)
        await h.advance(8)
        return reply

    monkeypatch.setattr(search_module, "_bounded", advance_after_listing)
    answer = await h.run()
    assert answer.not_covered == [("s", "deadline")]
    assert answer.searched_from == answer.searched_through == END
    assert h.acquires == [] and h.replays == []


async def test_replacements_keep_direct_cycles_ignore_self_and_clamp_start(h):
    await h.stories("s")
    a = api.EventKey("c", "s", 10, 9, 1)
    b = api.EventKey("c", "s", 11, 9, 1)
    assert a == h.event("s", a.time, links=(api.Link("replaces", b), api.Link("replaces", a)))
    assert b == h.event("s", b.time, links=(api.Link("replaces", a), api.Link("replaces", a)))
    answer = await h.run(until=20)
    assert keys(answer) == [b, a]
    assert [r.replaced_by for r in answer.results] == [[a], [b]]
    assert h.lookups[0][0][4] == 0
    assert answer.replacements_checked_from == 0
    assert answer.answer_complete


async def test_replacement_failure_keeps_marks_and_search_coverage(h, monkeypatch):
    await h.stories("a", "b", "s")
    target = h.event("s", END - 5)
    fix = h.event("a", END + 5, kind="fix", links=(api.Link("replaces", target),))
    lookup = h.backend.find_links_to

    async def partial(*args, **kwargs):
        reply = await lookup(*args, **kwargs)
        if args[1] == "b":
            return reply._replace(status=api.CL_ERR_PARTIAL_RESULT, holding_back=[("keeper-1", "no_answer")])
        return reply

    monkeypatch.setattr(h.backend, "find_links_to", partial)
    answer = await h.run(stories=["s"], since=END - 10)
    assert answer.replacements_checked_through is None
    assert answer.replacements_checked_from is None
    assert answer.results[0].replaced_by == [fix]
    assert answer.answer_complete and not answer.not_covered


@pytest.mark.parametrize("max_results", [1, 2])
async def test_replacements_are_looked_for_from_a_minute_before_the_oldest_listed_record(h, max_results):
    await h.stories("s", "fixes")
    at = END - 100 * NS
    target = h.event("s", at)
    near = h.event("fixes", at - 59 * NS, index=1, kind="fix", links=(api.Link("replaces", target),))
    far = h.event("fixes", at - 61 * NS, index=2, kind="fix", links=(api.Link("replaces", target),))
    other = h.event("s", at - 70 * NS)

    answer = await h.run(max_results=max_results)

    one = max_results == 1
    assert keys(answer) == ([target] if one else [other, target])
    assert answer.results[-1].replaced_by == ([near] if one else sorted([near, far]))
    assert answer.replacements_checked_from == at - (60 if one else 130) * NS
    assert {args[4] for args, _ in h.lookups} == {answer.replacements_checked_from}
    if not one:
        # A later cut drops the row that widened the range; the range is what was read.
        answer.cut(1)
        assert answer.replacements_checked_from == at - 130 * NS


async def test_replacement_frontier_uses_slowest_story(h, monkeypatch):
    await h.stories("a", "s")
    h.event("s", END - 5)
    lookup = h.backend.find_links_to

    async def different_frontiers(*args, **kwargs):
        reply = await lookup(*args, **kwargs)
        return reply._replace(complete_through=END + (1 if args[1] == "a" else 2))

    monkeypatch.setattr(h.backend, "find_links_to", different_frontiers)
    answer = await h.run(stories=["s"], since=END - 10)
    assert answer.replacements_checked_through == END + 1
    assert answer.answer_complete


async def test_replacement_frontier_earlier_than_the_range_is_reported_as_it_is(h, monkeypatch):
    await h.stories("s")
    target = h.event("s", END - 5)
    lookup = h.backend.find_links_to

    async def behind(*args, **kwargs):
        reply = await lookup(*args, **kwargs)
        return reply._replace(complete_through=target.time - 90 * NS)

    monkeypatch.setattr(h.backend, "find_links_to", behind)
    answer = await h.run(stories=["s"], since=END - 10)
    assert answer.replacements_checked_from == target.time - 60 * NS
    assert answer.replacements_checked_through == target.time - 90 * NS


@pytest.mark.parametrize("failure", ["acquire_status", "acquire_exception", "lookup_exception", "lookup_status"])
async def test_replacement_lost_connection_keeps_marks_and_answer(h, monkeypatch, failure):
    await h.stories("a", "b", "s")
    target = h.event("s", END - 5)
    fix = h.event("a", END + 5, kind="fix", links=(api.Link("replaces", target),))
    session = await h.backend.acquire_hold("c", "s")
    fixer = await h.backend.acquire_hold("c", "a")
    lookup = h.backend.find_links_to
    found = asyncio.Event()

    if failure == "acquire_status":
        h.cluster.acquire_statuses.append(api.CL_ERR_NO_CONNECTION)
    elif failure == "acquire_exception":
        acquire = h.backend.acquire_hold

        async def expired(chronicle, story, **kwargs):
            if story == "b":
                raise api.BackendUnbound("connection expired")
            return await acquire(chronicle, story, **kwargs)

        monkeypatch.setattr(h.backend, "acquire_hold", expired)

    async def disconnect(*args, **kwargs):
        if args[1] == "b":
            await found.wait()
            if failure == "lookup_exception":
                raise api.BackendUnbound("connection expired")
            return api.LinksResult(api.CL_ERR_NO_CONNECTION, [], 0, [])
        reply = await lookup(*args, **kwargs)
        if args[1] == "a":
            found.set()
        return reply

    monkeypatch.setattr(h.backend, "find_links_to", disconnect)
    try:
        answer = await h.run(stories=["s"], since=END - 10)
        assert keys(answer) == [target]
        assert answer.results[0].replaced_by == [fix]
        assert answer.replacements_checked_through is None
        assert answer.replacements_checked_from is None
        assert answer.answer_complete and not answer.not_covered
        assert h.holds("s", "a", "b") == {"s": {h.backend.client_id}, "a": {h.backend.client_id}, "b": set()}
    finally:
        await h.backend.release_hold("c", "a", fixer.token)
        await h.backend.release_hold("c", "s", session.token)


async def test_release_wait_ends_at_deadline_and_cleanup_continues(h, monkeypatch):
    await h.stories("s")
    release = h.backend.release_hold
    entered, gate, finished = asyncio.Event(), asyncio.Event(), asyncio.Event()

    async def gated(*args):
        entered.set()
        await gate.wait()
        try:
            return await release(*args)
        finally:
            finished.set()

    monkeypatch.setattr(h.backend, "release_hold", gated)
    task = asyncio.create_task(h.run(since=END - 5))
    await entered.wait()
    try:
        await h.advance(10)
        # Let the expired wait complete without opening the release gate.
        for _ in range(5):
            if task.done():
                break
            await asyncio.wait({task}, timeout=0)
        assert task.done()
        assert (await task).answer_complete
        assert h.holds("s") == {"s": {h.backend.client_id}}
    finally:
        gate.set()
        await finished.wait()
        await task
    assert h.holds("s") == {"s": set()}


async def test_reply_after_cancel_is_ignored_before_deadline(h, monkeypatch):
    await h.stories("s")
    replay = h.backend.replay
    entered, gate, returned = asyncio.Event(), asyncio.Event(), asyncio.Event()
    accepted = []
    read_failures = search_module._read_failures

    async def gated(*args, **kwargs):
        reply = await replay(*args, **kwargs)
        entered.set()
        await gate.wait()
        returned.set()
        return reply

    def track(status, holding):
        accepted.append(status)
        return read_failures(status, holding)

    monkeypatch.setattr(h.backend, "replay", gated)
    monkeypatch.setattr(search_module, "_read_failures", track)
    task = asyncio.create_task(h.run(since=END - 5))
    await entered.wait()
    try:
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
    finally:
        gate.set()
        await returned.wait()
    assert accepted == []


@pytest.mark.parametrize("round_number", [1, 2])
async def test_round_deadline_commits_only_a_partial_first_round(h, monkeypatch, round_number):
    await h.stories("a", "b")
    first = h.event("a", END - 5)
    later = h.event("a", END - HOUR - 5)
    replay = h.backend.replay
    blocked = asyncio.Event()
    other_answered = asyncio.Event()
    open_read = asyncio.Event()
    finished = asyncio.Event()
    block_end = END if round_number == 1 else END - HOUR

    async def gated(*args, **kwargs):
        reply = await replay(*args, **kwargs)
        if args[3] == block_end:
            if args[1] == "b":
                blocked.set()
                await open_read.wait()
                finished.set()
            else:
                other_answered.set()
        return reply

    monkeypatch.setattr(h.backend, "replay", gated)
    task = asyncio.create_task(h.run(since=later.time - 1))
    try:
        await blocked.wait()
        await other_answered.wait()
        assert h.holds("a", "b") == {"a": {h.backend.client_id}, "b": {h.backend.client_id}}
        await h.advance(8)
        answer = await task
        assert keys(answer) == [first]
        assert answer.searched_from == END - HOUR
        assert answer.not_covered == ([("b", "deadline")] if round_number == 1 else [])
        assert answer.searched_through == END
        assert answer.has_more and not answer.answer_complete
        assert h.holds("a", "b") == {"a": set(), "b": set()}
    finally:
        open_read.set()
        await finished.wait()


async def test_replacement_deadline_keeps_marks_and_does_not_wait_for_native_read(h, monkeypatch):
    await h.stories("a", "b", "s")
    target = h.event("s", END - 5)
    fix = h.event("a", END + 5, kind="fix", links=(api.Link("replaces", target),))
    lookup = h.backend.find_links_to
    blocked = asyncio.Event()
    answered = asyncio.Event()
    open_read = asyncio.Event()
    finished = asyncio.Event()

    async def gated(*args, **kwargs):
        reply = await lookup(*args, **kwargs)
        if args[1] == "b":
            blocked.set()
            await open_read.wait()
            finished.set()
        elif args[1] == "a":
            answered.set()
        return reply

    monkeypatch.setattr(h.backend, "find_links_to", gated)
    task = asyncio.create_task(h.run(stories=["s"], since=END - 10))
    try:
        await blocked.wait()
        await answered.wait()
        await h.advance(11)
        answer = await task
        assert answer.replacements_checked_through is None
        assert answer.replacements_checked_from is None
        assert keys(answer) == [target]
        assert answer.results[0].replaced_by == [fix]
        assert answer.answer_complete
    finally:
        open_read.set()
        await finished.wait()


async def test_two_reads_including_a_read_still_running_after_search_cutoff(h, monkeypatch):
    await h.stories("a", "b", "c")
    h.event("a", END - 1)
    active = asyncio.Queue()
    gates = {story: asyncio.Event() for story in ("a", "b", "c")}
    replay = h.backend.replay
    lookup = h.backend.find_links_to
    live = peak = 0

    async def count(call, *args, **kwargs):
        nonlocal live, peak
        live += 1
        peak = max(peak, live)
        try:
            reply = await call(*args, **kwargs)
            active.put_nowait((call, args[1]))
            if call == replay:
                await gates[args[1]].wait()
            return reply
        finally:
            live -= 1

    monkeypatch.setattr(h.backend, "replay", lambda *a, **kw: count(replay, *a, **kw))
    monkeypatch.setattr(h.backend, "find_links_to", lambda *a, **kw: count(lookup, *a, **kw))
    task = asyncio.create_task(h.run(since=END - 5))
    try:
        first, second = await active.get(), await active.get()
        assert first[0] == second[0] == replay
        assert {first[1], second[1]} == {"a", "b"}
        assert active.empty()
        gates["a"].set()
        assert await active.get() == (replay, "c")
        await h.advance(8)
        gates["b"].set()
        assert await active.get() == (lookup, "a")
        gates["c"].set()
        answer = await task
        assert len(answer.results) == 1
        assert peak == 2
    finally:
        for gate in gates.values():
            gate.set()


async def test_cancel_during_list_has_no_holds(h, monkeypatch):
    await h.stories("s")
    listing = h.backend.list_stories
    entered = asyncio.Event()
    gate = asyncio.Event()
    finished = asyncio.Event()

    async def gated(*args):
        entered.set()
        await gate.wait()
        result = await listing(*args)
        finished.set()
        return result

    monkeypatch.setattr(h.backend, "list_stories", gated)
    task = asyncio.create_task(h.run())
    await entered.wait()
    assert h.holds("s") == {"s": set()}
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    gate.set()
    await finished.wait()
    assert h.holds("s") == {"s": set()}


async def test_cancel_during_native_acquire_undoes_it(h, monkeypatch):
    await h.stories("s")
    loop = asyncio.get_running_loop()
    entered = asyncio.Event()
    acquired = asyncio.Event()
    released = asyncio.Event()
    finish_acquire = threading.Event()
    acquire = h.backend._native_acquire
    release = h.backend._native_release

    def native_acquire(*args):
        loop.call_soon_threadsafe(entered.set)
        result = acquire(*args)
        loop.call_soon_threadsafe(acquired.set)
        assert finish_acquire.wait(5)
        return result

    def native_release(*args):
        result = release(*args)
        loop.call_soon_threadsafe(released.set)
        return result

    monkeypatch.setattr(h.backend, "_native_acquire", native_acquire)
    monkeypatch.setattr(h.backend, "_native_release", native_release)
    task = asyncio.create_task(h.run())
    await entered.wait()
    await acquired.wait()
    assert h.holds("s") == {"s": {h.backend.client_id}}
    try:
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert h.holds("s") == {"s": {h.backend.client_id}}
    finally:
        finish_acquire.set()
    await released.wait()
    assert h.holds("s") == {"s": set()}


async def test_cancel_during_acquire_handoff_registers_and_clears_orphan(h, monkeypatch):
    await h.stories("s")
    loop = asyncio.get_running_loop()
    acquired = asyncio.Event()
    settled = asyncio.Event()
    finish_acquire = threading.Event()
    metadata = h.backend._metadata_call
    orphans = {}
    settled_tokens = []

    def pause_acquire(call, *args):
        result = metadata(call, *args)
        if call == h.backend._acquire_sync:
            loop.call_soon_threadsafe(acquired.set)
            assert finish_acquire.wait(5)
        return result

    def on_settled(token):
        settled_tokens.append(token)
        loop.call_soon_threadsafe(settled.set)

    monkeypatch.setattr(h.backend, "_metadata_call", pause_acquire)
    task = asyncio.create_task(search(
        h.backend, h.query(), deadline=h.monotonic() + 10, now_ns=h.clock.now_ns(),
        on_orphan=lambda c, s, token: orphans.update({token: (c, s)}), on_orphan_settled=on_settled,
    ))
    await acquired.wait()
    try:
        assert h.holds("s") == {"s": {h.backend.client_id}}
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert list(orphans.values()) == [("c", "s")]
        await settled.wait()
        assert settled_tokens == list(orphans)
        assert h.holds("s") == {"s": set()}
    finally:
        finish_acquire.set()


async def test_cancel_releases_token_while_native_replay_is_still_running(h, monkeypatch):
    await h.stories("s")
    loop = asyncio.get_running_loop()
    entered = asyncio.Event()
    finished = asyncio.Event()
    finish_read = threading.Event()
    replay = h.backend._native_replay

    def pause_read(*args):
        reply = replay(*args)
        loop.call_soon_threadsafe(entered.set)
        assert finish_read.wait(5)
        loop.call_soon_threadsafe(finished.set)
        return reply

    monkeypatch.setattr(h.backend, "_native_replay", pause_read)
    task = asyncio.create_task(h.run())
    await entered.wait()
    try:
        assert h.holds("s") == {"s": {h.backend.client_id}}
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert not finished.is_set()
        assert h.holds("s") == {"s": set()}
    finally:
        finish_read.set()
    await finished.wait()


@pytest.mark.parametrize("phase", ["replay", "find_links_to", "release_hold"])
async def test_cancel_keeps_session_holder_and_releases_search_holders(real_loop_h, monkeypatch, phase):
    h = real_loop_h
    await asyncio.wait_for(h.stories("a", "b"), timeout=5)
    session = await asyncio.wait_for(h.backend.acquire_hold("c", "a"), timeout=5)
    h.event("a", END - 1)
    method = getattr(h.backend, phase)
    gate = asyncio.Event()
    called_a = asyncio.Event()
    entered_b = asyncio.Event()
    finished = asyncio.Event()
    released = asyncio.Event()
    release = h.backend.release_hold
    tokens_released = set()

    async def track_release(*args, **kwargs):
        result = await release(*args, **kwargs)
        tokens_released.add(args[1])
        if tokens_released == {"a", "b"}:
            released.set()
        return result

    async def gated(*args, **kwargs):
        if args[1] == "a":
            called_a.set()
            return await method(*args, **kwargs)
        entered_b.set()
        await asyncio.wait_for(gate.wait(), timeout=5)
        result = await method(*args, **kwargs)
        finished.set()
        return result

    monkeypatch.setattr(h.backend, "release_hold", track_release)
    if phase == "release_hold":
        method = track_release
    monkeypatch.setattr(h.backend, phase, gated)
    task = asyncio.create_task(h.run(since=END - 3))
    try:
        await asyncio.wait_for(entered_b.wait(), timeout=5)
        await asyncio.wait_for(called_a.wait(), timeout=5)
        assert h.holds("a", "b") == {
            "a": {h.backend.client_id},
            "b": {h.backend.client_id},
        }
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(asyncio.shield(task), timeout=5)
    finally:
        gate.set()
        if not task.done():
            task.cancel()
            await asyncio.wait({task}, timeout=5)
    await asyncio.wait_for(finished.wait(), timeout=5)
    await asyncio.wait_for(released.wait(), timeout=5)
    assert h.holds("a", "b") == {"a": {h.backend.client_id}, "b": set()}
    assert h.backend.held() == {("c", "a"): 1}
    await asyncio.wait_for(release("c", "a", session.token), timeout=5)
    assert h.holds("a", "b") == {"a": set(), "b": set()}


async def test_cancel_during_a_acquire_releases_b_and_keeps_session_hold(
    real_loop_h, monkeypatch
):
    h = real_loop_h
    await asyncio.wait_for(h.stories("a", "b"), timeout=5)
    session = await asyncio.wait_for(h.backend.acquire_hold("c", "a"), timeout=5)
    loop = asyncio.get_running_loop()
    acquiring_a = asyncio.Event()
    acquire_a_finished = asyncio.Event()
    resume_acquire = threading.Event()
    replayed_b = asyncio.Event()
    released_b = asyncio.Event()
    released_stories = []
    metadata = h.backend._metadata_call
    replay = h.backend.replay
    release = h.backend.release_hold

    def pause_acquire(call, *args):
        if call == h.backend._acquire_sync and args[1] == "a":
            loop.call_soon_threadsafe(acquiring_a.set)
            assert resume_acquire.wait(5)
            result = metadata(call, *args)
            loop.call_soon_threadsafe(acquire_a_finished.set)
            return result
        return metadata(call, *args)

    async def track_replay(chronicle, story, *args, **kwargs):
        result = await replay(chronicle, story, *args, **kwargs)
        if story == "b":
            replayed_b.set()
        return result

    async def track_release(chronicle, story, token):
        released_stories.append(story)
        result = await release(chronicle, story, token)
        if story == "b":
            released_b.set()
        return result

    monkeypatch.setattr(h.backend, "_metadata_call", pause_acquire)
    monkeypatch.setattr(h.backend, "replay", track_replay)
    monkeypatch.setattr(h.backend, "release_hold", track_release)
    task = asyncio.create_task(h.run(since=END - 3))
    try:
        await asyncio.wait_for(acquiring_a.wait(), timeout=5)
        await asyncio.wait_for(replayed_b.wait(), timeout=5)
        assert not acquire_a_finished.is_set()
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(asyncio.shield(task), timeout=5)
    finally:
        resume_acquire.set()
        if not task.done():
            task.cancel()
            await asyncio.wait({task}, timeout=5)
    await asyncio.wait_for(acquire_a_finished.wait(), timeout=5)
    await asyncio.wait_for(released_b.wait(), timeout=5)
    assert released_stories == ["b"]
    assert h.backend.held() == {("c", "a"): 1}
    assert h.holds("a", "b") == {"a": {h.backend.client_id}, "b": set()}
    assert (
        await asyncio.wait_for(release("c", "a", session.token), timeout=5)
        == api.CL_SUCCESS
    )
    assert h.holds("a", "b") == {"a": set(), "b": set()}


async def test_random_filters_and_pages_match_fake_including_ties_and_window_edges(h):
    await h.stories("a", "b", "c")
    rng = random.Random(12987)
    times = [END - 5 * HOUR, END - HOUR, END - HOUR - 1, END - HOUR + 1, END - 1, END]
    for story in ("c", "a", "b"):
        for index in range(1, 85):
            time = END - rng.randrange(6 * HOUR) if index % 3 else rng.choice(times)
            h.event(story, time, client=rng.randrange(2, 5), index=index, kind=rng.choice(["failure", "other"]),
                    actor=rng.choice(["one", "two"]), attributes={"job": rng.choice(["x", "y"])})

    for case in range(12):
        end = END if case % 2 else rng.choice(times)
        since = END - 6 * HOUR
        filters = {
            "kinds": rng.choice([None, ("failure",), ("failure", "other")]),
            "actors": rng.choice([None, ["one"], ["one", "two"]]),
            "attributes": rng.choice([{"job": "x"}, {"job": "y"}]),
        }
        query = h.query(stories=["c", "a", "b"], since=since, until=end, **filters)
        expected = sorted(
            (api.EventKey("c", story, e.time, e.client_id, e.index)
             for story in query.stories for e in h.cluster.stored("c", story)
             if since <= e.time < end and _matches(e, query.predicate_for(story))),
            key=lambda key: (-key.time, key.story, key.client_id, key.index),
        )
        actual = []
        for _ in range(len(expected) + 1):
            answer = await h.run(stories=list(query.stories), since=since, until=end, max_results=rng.randrange(1, 13),
                                 **filters)
            actual.extend(keys(answer))
            assert not answer.not_covered
            if not answer.has_more:
                assert answer.answer_complete
                break
            assert since <= answer.searched_from < end
            end = answer.searched_from
        assert actual == expected
