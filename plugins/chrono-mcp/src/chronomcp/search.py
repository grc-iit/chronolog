"""Search one chronicle in common time windows, newest first.

A round reads [start, end) for every remaining story, with at most two
reads in flight. The first round can keep the replies it got before the
deadline. An unfinished later round is discarded. A retryable refusal
in a later round leaves it unfinished. A truncated round is split and
its newer half is read again for all stories. At one second or less,
keep the truncated reply and mark the story as not covered.
If the deadline stops a split before a round can be kept, its discarded
replies cannot provide results or move the continuation back.

A claim can limit coverage of the newest seconds. Any other holding
reason or refusal leaves the story out of coverage and makes all its
rows tentative. In covered stories a row is final below its reply's
frontier. A story with no applicable predicate is covered without a read.
A requested story that is not in the chronicle is not covered, whether or
not it has a predicate, so that a wrong name is noticed.
Each chosen story is considered once.

A search never creates a story: it acquires only stories that exist. A
chosen story that the search has to read and that was deleted after the
catalog was read is not covered, as not_found. Any story deleted before
its replacement lookup leaves both ends of the checked range unknown.

Coverage extends from the start of the searched range to its first gap
in any covered story. A complete answer needs an explicit end, the full
range, no failed stories and no cut. There is more to search if rows were
cut or the search stopped before its lower bound. A cut keeps whole
timestamps in newest-first order, with ties ordered by story, client and
index. Replaced rows move to the end after the cut.

The last fifth of the monotonic budget is reserved for looking up direct
replacements, including in unchosen stories. Lookups cover the range
from 60 seconds before the oldest kept row (at least zero) to now. With
the default ingest window a record written after its target has a time
at most 35 s, plus the difference between the keepers' clocks, before
it; with the window off or with larger bounds a replacement can be
earlier than the range and be missed. A self-link is ignored. The search
results and found marks survive a failed lookup, connection loss during
replacement lookup, or its deadline, and both ends of the checked range
are then unknown. Otherwise the range starts where the lookups did and
ends at the lowest reply frontier, and both ends are now when there were
no rows to check. The range is empty when replacements_checked_through
is not later than replacements_checked_from: for an answer without rows,
and when a keeper cannot yet vouch for the time since
replacements_checked_from. A lost connection during the search phase
raises SearchFailed.

Started reads retain their slots even after the caller stops waiting.
Each acquired story has its own token, released independently of caller
cancellation. The backend owns unconfirmed acquires and handles cancelled
acquires, including the optional orphan callbacks. A failed catalog read
raises SearchFailed. An empty chronicle covers the whole range.
"""

from __future__ import annotations

import asyncio
import heapq
from dataclasses import dataclass, field
from time import monotonic
from typing import Any, Awaitable, Callable

from .backend import (
    CL_ERR_DEADLINE_EXCEEDED,
    CL_ERR_NO_CONNECTION,
    CL_ERR_PARTIAL_RESULT,
    CL_SUCCESS,
    READ_RETRY_STATUSES,
    RELEASE_SETTLED_STATUSES,
    Backend,
    BackendUnbound,
    Event,
    EventKey,
    LinksResult,
    ReplayResult,
    describe,
    verdict_of,
)
from .reads import _NS, _READ_OK, _TIMED_OUT, _bounded
from .search_query import SearchQuery

_HOUR = 3600 * _NS
_REPLACEMENT_LOOKBACK = 60 * _NS
_READS_AT_ONCE = 2


class SearchFailed(Exception):
    """The search could not read the chronicle."""

    def __init__(self, status: int, text: str):
        super().__init__(text)
        self.status = status
        self.text = text


@dataclass
class SearchResult:
    event: Event
    story: str
    final: bool
    replaced_by: list[EventKey] = field(default_factory=list)

    def _order(self) -> tuple[int, str, int, int]:
        return (-self.event.time, self.story, self.event.client_id, self.event.index)


@dataclass
class SearchAnswer:
    results: list[SearchResult]
    searched_from: int
    not_covered: list[tuple[str, str]]
    replacements_checked_from: int | None
    replacements_checked_through: int | None
    _lower: int = field(repr=False)
    _upper: int = field(repr=False)
    _closed: bool = field(repr=False)
    _gaps: list[tuple[int, int]] = field(repr=False)
    _has_coverage: bool = field(repr=False)
    _trimmed: bool = field(repr=False)
    searched_through: int = field(init=False)
    has_more: bool = field(init=False)
    answer_complete: bool = field(init=False)

    def cut(self, keep: int) -> None:
        """Keep the newest rows, retaining every row at the cutoff time."""
        if keep < 1:
            raise ValueError("keep must be at least 1")
        self.results.sort(key=SearchResult._order)
        if keep < len(self.results):
            cutoff = self.results[keep - 1].event.time
            while keep < len(self.results) and self.results[keep].event.time == cutoff:
                keep += 1
            if keep < len(self.results):
                del self.results[keep:]
                self._trimmed = True
        if self._trimmed:
            self.searched_from = self.results[-1].event.time
        self.searched_through = self._upper if self._has_coverage else self.searched_from
        for start, end in self._gaps:
            if end > self.searched_from:
                self.searched_through = min(self.searched_through, max(start, self.searched_from))
        self.has_more = self.searched_from > self._lower
        self.answer_complete = (self._closed and not self.has_more and not self.not_covered
                                and self.searched_through == self._upper)
        self.results.sort(key=lambda row: bool(row.replaced_by))


class _Newest:
    """Keep at most the requested number of rows plus ties as replies arrive."""

    def __init__(self, limit: int):
        self.limit = limit
        self.count = 0
        self.trimmed = False
        self.times: list[int] = []
        self.rows: dict[int, list[SearchResult]] = {}

    def add(self, story: str, events: list[Event], frontier: int) -> None:
        for event in reversed(events):
            if self.count >= self.limit and event.time < self.times[0]:
                self.trimmed = True
                continue
            if event.time not in self.rows:
                heapq.heappush(self.times, event.time)
                self.rows[event.time] = []
            self.rows[event.time].append(SearchResult(event, story, event.time < frontier))
            self.count += 1
            oldest = self.times[0]
            if self.count - len(self.rows[oldest]) >= self.limit:
                self.count -= len(self.rows.pop(oldest))
                heapq.heappop(self.times)
                self.trimmed = True


def _check_connection(status: int) -> None:
    if status == CL_ERR_NO_CONNECTION:
        raise SearchFailed(status, describe(status))


def _read_failures(status: int, holding: list[tuple[str, str]]) -> set[str]:
    reasons = {reason for _, reason in holding} - {"claim", "none"}
    if status not in _READ_OK:
        reasons.add(verdict_of(status))
    elif status == CL_ERR_PARTIAL_RESULT and not reasons:
        # A cap above the keeper's claim can leave only "claim" in holding_back.
        # The player still reports a partial read when any keeper hit its cap.
        reasons.add("truncated")
    return reasons


async def _parallel(stories: list[str], call: Callable[[str], Awaitable[None]], deadline: float) -> None:
    """Stop waiting at the deadline and cancel any unfinished metadata work."""
    queue = iter(stories)

    async def work() -> None:
        for story in queue:
            if monotonic() >= deadline:
                return
            await call(story)

    remaining = deadline - monotonic()
    if not stories or remaining <= 0:
        return
    workers = [asyncio.create_task(work()) for _ in range(min(_READS_AT_ONCE, len(stories)))]
    try:
        done, _ = await asyncio.wait(workers, timeout=remaining, return_when=asyncio.FIRST_EXCEPTION)
        for worker in done:
            worker.result()
    finally:
        for worker in workers:
            if not worker.done():
                worker.cancel()
        await asyncio.gather(*workers, return_exceptions=True)


class _Search:
    def __init__(self, backend: Backend, chronicle: str, on_orphan: Callable[[str, str, int], None] | None,
                 on_orphan_settled: Callable[[int], None] | None):
        self.backend = backend
        self.chronicle = chronicle
        self.on_orphan = on_orphan
        self.on_orphan_settled = on_orphan_settled
        self.holds: dict[str, int] = {}
        self.slots = asyncio.Semaphore(_READS_AT_ONCE)

    async def acquire(self, story: str) -> int:
        if story in self.holds:
            return CL_SUCCESS
        result = await self.backend.acquire_hold(
            self.chronicle, story, create=False, on_orphan=self.on_orphan, on_orphan_settled=self.on_orphan_settled,
        )
        if result.status == CL_SUCCESS:
            self.holds[story] = result.token
        return result.status

    async def read(self, call: Callable[..., Awaitable[Any]], accept: Callable[[Any], None], story: str,
                   *args: Any, deadline: float, **options: Any) -> None:
        started = False
        receive: Callable[[Any], None] | None = accept

        async def call_in_slot() -> None:
            nonlocal started
            async with self.slots:
                if monotonic() >= deadline:
                    return
                started = True
                reply = await call(self.chronicle, story, *args, **options,
                                   hold_token=self.holds[story], deadline=deadline)
                if receive is not None and monotonic() < deadline:
                    receive(reply)

        # The round owns the timer. A dispatched read keeps the slot until it returns.
        task = asyncio.create_task(call_in_slot())
        task.add_done_callback(lambda done: done.cancelled() or done.exception())
        try:
            await asyncio.shield(task)
        except asyncio.CancelledError:
            receive = None
            if not started:
                task.cancel()
            raise

    async def release(self, deadline: float) -> None:
        async def release_one(story: str, token: int) -> None:
            settled = False
            try:
                status = await self.backend.release_hold(self.chronicle, story, token)
                settled = status in RELEASE_SETTLED_STATUSES
            finally:
                if not settled and self.on_orphan is not None:
                    self.on_orphan(self.chronicle, story, token)

        if self.holds:
            # wait() leaves this cleanup running when the deadline or caller cuts its wait short.
            releases = asyncio.gather(*(release_one(story, token) for story, token in self.holds.items()),
                                      return_exceptions=True)
            await asyncio.wait({releases}, timeout=max(0, deadline - monotonic()))

    async def windows(self, query: SearchQuery, chosen: list[str], catalog: set[str],
                      deadline: float, upper: int) -> SearchAnswer:
        lower = query.since if query.since is not None else 0
        predicates = {story: query.predicate_for(story) for story in chosen}
        failures = {story: {"not_found"} for story in chosen if story not in catalog}
        active = [story for story, predicate in predicates.items() if predicate is not None and story not in failures]
        gaps: dict[str, list[tuple[int, int]]] = {}
        rows: list[SearchResult] = []
        remaining_windows: list[tuple[int, int]] = []
        searched_from = upper if active else lower
        first = True
        width = _HOUR
        trimmed = False

        while active and searched_from > lower:
            if monotonic() >= deadline:
                if first:
                    failures.update((story, {"deadline"}) for story in active)
                break
            if remaining_windows:
                start, end = remaining_windows.pop()
            else:
                end = searched_from
                start = max(lower, end - width)
                width *= 4

            newest = _Newest(query.max_results - len(rows))
            outcomes: dict[str, tuple[int, set[str]]] = {}

            async def replay(story: str) -> None:
                status = await self.acquire(story)
                _check_connection(status)
                if status != CL_SUCCESS:
                    outcomes[story] = (start, {verdict_of(status)})
                    return

                def accept(reply: ReplayResult) -> None:
                    _check_connection(reply.status)
                    # A retryable refusal after the backend's retries leaves this round unfinished.
                    if not first and reply.status in READ_RETRY_STATUSES:
                        return
                    reasons = _read_failures(reply.status, reply.holding_back)
                    if reply.status in _READ_OK:
                        newest.add(story, reply.events, reply.complete_through)
                    outcomes[story] = (reply.complete_through, reasons)

                await self.read(self.backend.replay, accept, story, start, end,
                                deadline=deadline, predicate=predicates[story])

            await _parallel(active, replay, deadline)
            unfinished = len(outcomes) != len(active)
            if unfinished and not first:
                break
            if not unfinished and end - start > _NS and any("truncated" in why for _, why in outcomes.values()):
                middle = end - max(_NS, (end - start) // 2)
                remaining_windows.extend(((start, middle), (middle, end)))
                continue

            searched_from = start
            first = False
            for story in active:
                frontier, reasons = outcomes.get(story, (start, {"deadline"}))
                if reasons:
                    failures[story] = reasons
                elif frontier < end:
                    gaps.setdefault(story, []).append((max(start, frontier), end))
            for group in newest.rows.values():
                rows.extend(group)
            trimmed = newest.trimmed
            if len(rows) >= query.max_results:
                break
            active = [story for story in active if story not in failures]

        for row in rows:
            if row.story in failures:
                row.final = False
        answer = SearchAnswer(
            rows, searched_from, sorted((story, why) for story, reasons in failures.items() for why in reasons),
            None, None, lower, upper, query.until is not None,
            [gap for story, spans in gaps.items() if story not in failures for gap in spans],
            not chosen or len(failures) < len(chosen), trimmed,
        )
        answer.cut(query.max_results)
        return answer

    async def replacements(self, answer: SearchAnswer, stories: list[str], deadline: float, now_ns: int) -> None:
        if not answer.results:
            answer.replacements_checked_from = answer.replacements_checked_through = now_ns
            return

        targets = {
            EventKey(self.chronicle, row.story, row.event.time, row.event.client_id, row.event.index): row
            for row in answer.results
        }
        start = max(0, min(target.time for target in targets) - _REPLACEMENT_LOOKBACK)
        marks: dict[EventKey, set[EventKey]] = {}
        frontiers = []

        async def find(story: str) -> None:
            def accept(reply: LinksResult) -> None:
                reasons = _read_failures(reply.status, reply.holding_back)
                for link in reply.links:
                    if link.source != link.target and link.target in targets:
                        marks.setdefault(link.target, set()).add(link.source)
                if not reasons:
                    frontiers.append(reply.complete_through)

            try:
                if await self.acquire(story) != CL_SUCCESS:
                    return
                await self.read(self.backend.find_links_to, accept, story, targets, "replaces", start, now_ns,
                                deadline=deadline)
            except BackendUnbound:
                return

        await _parallel(stories, find, deadline)
        if len(frontiers) == len(stories):
            answer.replacements_checked_from = start
            answer.replacements_checked_through = min(frontiers, default=now_ns)
        for target, sources in marks.items():
            targets[target].replaced_by = sorted(sources)
        answer.results.sort(key=lambda row: bool(row.replaced_by))


async def search(backend: Backend, query: SearchQuery, *, deadline: float, now_ns: int,
                 on_orphan: Callable[[str, str, int], None] | None = None,
                 on_orphan_settled: Callable[[int], None] | None = None) -> SearchAnswer:
    """Search a chronicle using an absolute monotonic deadline and a fixed wall-clock time."""
    started = monotonic()
    search_deadline = deadline - max(0.0, deadline - started) / 5
    run = _Search(backend, query.chronicle, on_orphan, on_orphan_settled)
    try:
        listing = await _bounded(backend.list_stories(query.chronicle), search_deadline)
        if listing is _TIMED_OUT:
            raise SearchFailed(CL_ERR_DEADLINE_EXCEEDED, describe(CL_ERR_DEADLINE_EXCEEDED))
        if listing.status != CL_SUCCESS:
            raise SearchFailed(listing.status, describe(listing.status))
        stories = sorted(set(listing.stories))
        chosen = stories if query.stories is None else list(dict.fromkeys(query.stories))
        upper = now_ns if query.until is None else query.until
        answer = await run.windows(query, chosen, set(stories), search_deadline, upper)
        await run.replacements(answer, stories, deadline, now_ns)
        return answer
    except BackendUnbound as error:
        raise SearchFailed(CL_ERR_NO_CONNECTION, str(error)) from error
    finally:
        await run.release(deadline)
