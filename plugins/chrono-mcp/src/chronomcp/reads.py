"""context_recall and context_latest over TailStory, ReplayStoryInfo, and playback.

A recall page is one or more TailStory calls from a cursor, cut at max_events, and one
ReplayStoryInfo for the part of the range above the frontier.

The cursor is a position up to which everything in the range was delivered and is final. It never
passes an event at or above the frontier, so the next page returns those again and cannot skip a
late one. An omitted end is the frontier of the first page. A truncated tail reports its last
event as the frontier, so that page asks for the frontier with a tail that has no events to return,
and nothing is delivered before the end is known. An exclusive end taken from a token is compared by
event identity.

``_Reader`` makes every native read: it counts each one against max_read_calls, bounds the wait by
--timeout (a call that has started keeps running), and passes the reply to the frontier observer.
CL_ERR_FRONTIER_UNAVAILABLE pages recall with ReplayStoryInfo, and latest with playback plus backward
replays. Neither result is complete. A recall cursor records that a replay is its next step, not that
the mode is off: each reply shows the mode it was read in, which can change between pages.
"""
from __future__ import annotations

import asyncio
import heapq
from typing import Any, Awaitable, Callable

from chronomcp.backend import (
    CL_ERR_DEADLINE_EXCEEDED,
    CL_ERR_FRONTIER_UNAVAILABLE,
    CL_ERR_PARTIAL_RESULT,
    CL_SUCCESS,
    Event,
    PlaybackResult,
    Position,
    ReplayResult,
    TailResult,
    describe,
    verdict_of,
)
from chronomcp.envelope import decode
from chronomcp.remember import _run_bounded_read
from chronomcp.results import (
    DEFAULT_MAX_EVENTS,
    MAX_JSON_BYTES,
    MIN_JSON_BYTES,
    bound,
    finalize_result,
    fit_result,
    format_event,
    format_holding_back,
    result,
    time_bound,
)
from chronomcp.tokens import context_id, decode_at, decode_cursor, encode_cursor

_U32_MAX = (1 << 32) - 1
_U64_MAX = (1 << 64) - 1
_NS = 1_000_000_000
_MAX_PAGE_EVENTS = 1000
_MAX_READ_CALLS = 256
# PlaybackService.cpp:367 fetchHotRanges max_events per keeper on a replay.
_REPLAY_KEEPER_CAP = 262_144
START_HINT = 'pass "beginning" or the at of an event as start, and a time as since'
_READ_OK = frozenset({CL_SUCCESS, CL_ERR_PARTIAL_RESULT})
_FRONTIER_ZERO = 'frontier is 0; pass until="now" to read past it'
_TIMED_OUT = object()
# Holds of a replay whose events can be missing anywhere in the range.
_MISSING_SOURCE = frozenset({"no_answer", "restart_gate", "no_roster", "archive_unreadable"})
# A tail from here has no events to return and reads no archive, so its frontier is never a truncation.
_PAST_EVERY_EVENT = Position.from_time(_U64_MAX - 1)

# status, frontier, holding_back. Mode off is recorded only for CL_ERR_FRONTIER_UNAVAILABLE.
Observe = Callable[[int, int, list[tuple[str, str]]], Awaitable[None]]


async def _bounded(coro: Any, tool_deadline: float) -> Any:
    """Wait until ``tool_deadline``. Work that has already started is left running."""
    try:
        return await _run_bounded_read(coro, tool_deadline)
    except asyncio.TimeoutError:
        return _TIMED_OUT


class _Reader:
    """The native reads of one tool call.

    A read takes one off ``left`` before it is sent and nothing puts it back. It returns the reply, or
    None when there is nothing usable in it: then ``mode_off`` is set, or ``hard`` holds the status
    that ends the call.
    """

    def __init__(self, backend: Any, chronicle: str, story: str, *, budget: int, deadline: float | None,
                 tool_deadline: float, hold_token: int, observe: Observe):
        self._backend = backend
        self._story = (chronicle, story)
        self._options = {"deadline": deadline, "hold_token": hold_token}
        self._tool_deadline = tool_deadline
        self._observe = observe
        self.left = budget
        self.hard: int | None = None
        self.mode_off = False
        self.partial = False
        self.holding: list[tuple[str, str]] = []

    async def tail(self, after: Position, max_events: int, *, preserve_holds: bool = False) -> TailResult | None:
        return await self._read(
            self._backend.tail(*self._story, after, max_events, **self._options),
            lambda reply: (reply.frontier, reply.holding_back),
            preserve_holds=preserve_holds,
        )

    async def replay(self, start: int, end: int) -> ReplayResult | None:
        return await self._read(self._backend.replay(*self._story, start, end, **self._options),
                                lambda reply: (reply.complete_through, reply.holding_back))

    async def playback(self, n: int) -> PlaybackResult | None:
        return await self._read(self._backend.playback(*self._story, n, **self._options), lambda reply: (0, []))

    async def _read(self, call: Any, coverage: Callable[[Any], tuple[int, list[tuple[str, str]]]], *,
                    preserve_holds: bool = False) -> Any:
        self.left -= 1
        reply = await _bounded(call, self._tool_deadline)
        if reply is _TIMED_OUT:
            self.hard = CL_ERR_DEADLINE_EXCEEDED
            return None
        frontier, holding = coverage(reply)
        # The observer may write the frontier cache to disk. A slow write costs the rest of the
        # timeout, not the reply.
        await _bounded(self._observe(reply.status, frontier, holding), self._tool_deadline)
        if reply.status in _READ_OK or reply.status == CL_ERR_FRONTIER_UNAVAILABLE:
            if preserve_holds:
                # The frontier probe reads no archive, so it clears only a prior truncation hold.
                self.holding = [item for item in self.holding if item[1] != "truncated"]
                self.holding.extend(holding)
            else:
                self.holding = list(holding)
        if "mode_off" in _reasons(holding):
            self.mode_off = True
        if reply.status == CL_ERR_FRONTIER_UNAVAILABLE:
            self.mode_off = True
            return None
        if reply.status not in _READ_OK:
            self.hard = reply.status
            return None
        if reply.status == CL_ERR_PARTIAL_RESULT:
            self.partial = True
        return reply


class _Bound:
    """An exclusive end: a time, or an event identity."""

    __slots__ = ("time", "key")

    def __init__(self, time: int, key: tuple[int, int, int, int] | None = None):
        self.time = time
        self.key = (time, 0, 0, 0) if key is None else key

    @property
    def has_id(self) -> bool:
        return self.key[1] == 1

    @property
    def read_end(self) -> int:
        """The exclusive time a read must cover. Events before an identity can share its time."""
        return min(self.time + 1, _U64_MAX) if self.has_id else self.time

    def excludes(self, event: Event) -> bool:
        return event.key() >= self.key


def _parse_view(view: Any) -> str:
    if view not in ("compact", "full"):
        raise ValueError("view must be compact or full")
    return view


def _parse_budget(max_json_bytes: Any) -> int:
    return bound(max_json_bytes, MIN_JSON_BYTES, MAX_JSON_BYTES, "max_json_bytes")


def _parse_reads(max_read_calls: Any) -> int:
    return bound(max_read_calls, 1, _MAX_READ_CALLS, "max_read_calls")


def _event_token(text: Any, story: str, name: str) -> Event:
    try:
        pos = decode_at(text, expected_story=story)
    except ValueError as exc:
        raise ValueError(f"{name} token belongs to another context or is malformed") from exc
    return Event(pos.time, pos.client_id, pos.index, b"")


def _time_arg(value: Any, name: str) -> int:
    if value == "now" and name == "until":
        raise ValueError("until=now is only valid as the string \"now\"")
    return time_bound(value, name)


def _reasons(holding: list[tuple[str, str]]) -> set[str]:
    return {reason for _, reason in holding}


def _public_holding(pairs: list[tuple[str, str]]) -> list[dict[str, str | None]]:
    unique: list[tuple[str, str]] = []
    seen: set[tuple[str, str]] = set()
    for keeper, reason in pairs:
        if reason == "claim":
            continue
        item = (keeper, reason)
        if item not in seen:
            seen.add(item)
            unique.append(item)
    return format_holding_back(unique)


def _verdict(complete: bool, holding: list[dict[str, str | None]], *, special: str | None = None,
             status: int | None = None) -> str:
    if status is not None and status not in _READ_OK:
        return verdict_of(status)
    if special:
        return special
    if complete:
        return "ok"
    if not holding:
        return "incomplete"
    parts = []
    for item in holding:
        keeper = item["keeper"]
        parts.append(f"{keeper} ({item['reason']})" if keeper else str(item["reason"]))
    return "incomplete: " + ", ".join(parts)


def _format_rows(story: str, events: list[Event], view: str, context: str) -> list[dict[str, Any]]:
    return [
        format_event(story, event.time, event.client_id, event.index, decode(event), view, token_story=context)
        for event in events
    ]


def _emit(story: str, context: str, events: list[Event], view: str, budget: int, *, complete: bool,
          has_more: bool, holding: list[tuple[str, str]], cursor_at: Callable[[int], str] | None = None,
          special: str | None = None, status: int | None = None, extra: dict[str, Any] | None = None,
          extra_when_trimmed: bool = True, keep: str = "prefix", note: str | None = None) -> str:
    """Fit events to the JSON budget. ``cursor_at(kept)`` is the cursor after the first ``kept`` events."""
    rows = _format_rows(story, events, view, context)

    def finalize(kept: list[dict[str, Any]], trimmed: bool) -> dict[str, Any]:
        done = complete and not trimmed
        more = has_more or trimmed
        shown = [] if complete else _public_holding(holding)
        payload = result(
            _verdict(done, shown, special=None if trimmed else special, status=None if trimmed else status),
            done, more, cursor_at(len(kept)) if more and cursor_at is not None else None,
            holding_back=shown, view=view,
        )
        if status is not None and status not in _READ_OK and not trimmed:
            payload["message"] = describe(status)
        elif note is not None and not done:
            payload["message"] = note
        if extra and (extra_when_trimmed or not trimmed):
            payload.update(extra)
            if trimmed and "selection_complete" in payload:
                payload["selection_complete"] = False
        return payload

    if not rows:
        payload = finalize([], False)
        payload["events"] = []
        return finalize_result(payload, budget)
    return fit_result(rows, budget, finalize, keep=keep)


def _just_before(event: Event) -> Position:
    """The last position before ``event``, so that an inclusive start needs nothing but a position."""
    if event.index > 0:
        return Position(event.time, True, event.client_id, event.index - 1)
    if event.client_id > 0:
        return Position(event.time, True, event.client_id - 1, _U32_MAX)
    return Position.from_time(event.time)


class _Page:
    """The events of one recall page and the cursor after them."""

    def __init__(self, cursor: Position, end: _Bound | None, mode: str, limit: int,
                 replay_keeper_cap: int = _REPLAY_KEEPER_CAP):
        self.cursor = cursor
        self.end = end
        self.mode = mode
        self.limit = limit
        self.replay_keeper_cap = replay_keeper_cap
        self.events: list[Event] = []
        # events[:final] are final. The cursor does not pass the others.
        self.final = 0
        # Everything below the end was delivered and is final.
        self.done = False
        # Every row there is was delivered, but nothing shows that they are all (mode off).
        self.exhausted = False
        # The step the next page starts with, when it is not a tail.
        self.next_step: str | None = None
        # True once a mode-off reply has been seen on this page, so a JSON trim stays in replay.
        self.mode_off = False
        # Timestamp where a capped mode-off replay made no progress.
        self.blocked_at: int | None = None

    @property
    def room(self) -> int:
        return self.limit - len(self.events)

    def add_tail(self, tail: TailResult) -> bool:
        """Take one tail reply. False when it cannot bring the page any further."""
        before = self.cursor
        for event in tail.events:
            if self.end is not None and self.end.excludes(event):
                self.done = True
                return False
            if self.room == 0:
                return False
            self._deliver(event)
        # The reply holds every event up to its next.
        self.cursor = tail.next
        self.done = self.end is not None and tail.next.key() >= self.end.key
        return not self.done and self.room > 0 and tail.next.key() > before.key()

    def add_replay(self, replay: ReplayResult) -> None:
        """Take a replay that has a frontier. Events below complete_through are final."""
        assert self.end is not None
        rows = self._rows(replay)
        room = self.room
        for event in rows[:room]:
            if event.time < replay.complete_through:
                self._deliver(event)
            else:
                self.events.append(event)
        self.done = len(rows) <= room and replay.complete_through >= self.end.read_end

    def add_mode_off_replay(self, replay: ReplayResult, start: int) -> None:
        """Take a replay without a frontier. The cursor passes its rows unless a source is missing
        or a keeper hit its per-keeper replay cap.

        A partial reply with every source present had a keeper's part cut at ``replay_keeper_cap``
        (262144 in PlaybackService.cpp:367). Every event that keeper omitted sorts strictly after
        its cap-th event, which is at or after the cap-th event of the merged reply. The cursor
        therefore stops at that cap-th event (never advancing past its timestamp, the smallest
        timestamp the capped keeper could have left out). When no unread event lies within that
        safe prefix, already-delivered events at one timestamp fill the cap and the cursor cannot
        advance.
        """
        assert self.end is not None
        self.mode_off = True
        missing = bool(_reasons(replay.holding_back) & _MISSING_SOURCE)
        if missing:
            rows = self._rows(replay)
            self.events.extend(rows[:self.room])
            self.exhausted = False
            return
        if replay.status == CL_ERR_PARTIAL_RESULT:
            all_events = sorted(
                {event.key(): event for event in replay.events if start <= event.time < self.end.read_end}.values(),
                key=Event.key,
            )
            if len(all_events) < self.replay_keeper_cap:
                self.blocked_at = start
                self.exhausted = False
                return
            cap_key = all_events[self.replay_keeper_cap - 1].key()
            after = self.cursor.key()
            if cap_key >= self.end.key:
                # Every event a capped keeper could have omitted is excluded by end.
                rows = [event for event in all_events if after < event.key() < self.end.key]
                room = self.room
                for event in rows[:room]:
                    self._deliver(event)
                self.exhausted = len(rows) <= room
                return
            rows = [event for event in all_events if after < event.key() <= cap_key]
            if not rows:
                self.blocked_at = cap_key[0]
                self.exhausted = False
                return
            for event in rows[:self.room]:
                self._deliver(event)
            self.exhausted = False
            return
        rows = self._rows(replay)
        room = self.room
        for event in rows[:room]:
            self._deliver(event)
        self.exhausted = len(rows) <= room

    def _rows(self, replay: ReplayResult) -> list[Event]:
        assert self.end is not None
        after = self.cursor.key()
        return sorted((event for event in replay.events if event.key() > after and not self.end.excludes(event)),
                      key=Event.key)

    def _deliver(self, event: Event) -> None:
        self.events.append(event)
        self.final = len(self.events)
        self.cursor = Position.after(event)

    def cursor_after(self, context: str, kept: int) -> str:
        """The cursor when only the first ``kept`` events were returned."""
        trimmed_final = 0 < kept < self.final
        position = Position.after(self.events[kept - 1]) if trimmed_final else self.cursor
        step = self.mode if trimmed_final and not self.mode_off else (self.next_step or self.mode)
        end = self.end
        return encode_cursor(
            context, position.time, position.has_id, position.client_id, position.index,
            None if end is None else end.time, step,
            end_client_id=end.key[2] if end is not None and end.has_id else None,
            end_index=end.key[3] if end is not None and end.has_id else None,
        )


async def recall(backend: Any, chronicle: str, story: str, *, cursor: Any = None, start: Any = None,
                 end: Any = None, since: Any = None, until: Any = None, max_events: Any = DEFAULT_MAX_EVENTS,
                 max_json_bytes: Any = None, max_read_calls: Any = 32, view: Any = "compact",
                 deadline: float | None = None, tool_deadline: float, hold_token: int,
                 now_ns: Callable[[], int], observe: Observe,
                 replay_keeper_cap: int | None = None) -> str:
    """One forward page, as JSON text."""
    view = _parse_view(view)
    budget = _parse_budget(max_json_bytes)
    calls = _parse_reads(max_read_calls)
    limit = bound(max_events, 1, _MAX_PAGE_EVENTS, "max_events")
    cap = bound(_REPLAY_KEEPER_CAP if replay_keeper_cap is None else replay_keeper_cap, 1, _U64_MAX,
                "replay_keeper_cap")
    context = context_id(chronicle, story)
    position, upper, mode = _recall_start(
        context, cursor=cursor, start=start, end=end, since=since, until=until, now_ns=now_ns)
    reader = _Reader(backend, chronicle, story, budget=calls, deadline=deadline, tool_deadline=tool_deadline,
                     hold_token=hold_token, observe=observe)
    page = _Page(position, upper, mode, limit, replay_keeper_cap=cap)

    def emit(*, has_more: bool, special: str | None = None,
             extra: dict[str, Any] | None = None, extra_when_trimmed: bool = True) -> str:
        combined = dict(extra) if extra else {}
        if page.mode == "frontier" and not reader.mode_off and page.end is not None:
            combined["pinned_end"] = str(page.end.time)
        return _emit(
            story, context, page.events, view, budget, complete=page.done and reader.hard is None,
            has_more=has_more, holding=reader.holding, cursor_at=lambda kept: page.cursor_after(context, kept),
            special=special, status=reader.hard, extra=combined or None, extra_when_trimmed=extra_when_trimmed,
            note=describe(CL_ERR_PARTIAL_RESULT) if reader.partial else None,
        )

    def start_past_frontier(pinned: int) -> str:
        return f'start is at or above pinned frontier {pinned}; pass until="now" to read past it'

    def finish() -> str:
        if reader.hard is not None:
            return emit(has_more=bool(page.events))
        if page.blocked_at is not None:
            return emit(
                has_more=False,
                special=f"cursor cannot advance: replay cap reached at timestamp {page.blocked_at}",
                extra={"cursor_cannot_advance": True, "blocked_timestamp": str(page.blocked_at)},
                extra_when_trimmed=False,
            )
        return emit(has_more=not page.done and not page.exhausted)

    if mode == "replay":
        page.mode = "bounded"
        await _replay_rest(reader, page, now_ns)
        return finish()

    async def pin_end() -> bool:
        """Ask for the frontier and end the range there. False when the frontier is 0."""
        reply = await reader.tail(_PAST_EVERY_EVENT, 1, preserve_holds=True)
        if reply is not None and reply.frontier > 0:
            page.end = _Bound(reply.frontier)
        return reply is None or reply.frontier > 0

    if page.end is None and cursor is not None:
        # The page before this one could not learn the frontier with its only read. It delivered nothing.
        if not await pin_end():
            return emit(has_more=False, special=_FRONTIER_ZERO)
        if page.end is not None and position.time >= page.end.time:
            return emit(has_more=False, special=start_past_frontier(page.end.time))

    frontier: int | None = None
    at_frontier = False
    only_read = page.end is None and calls == 1
    while reader.hard is None and not reader.mode_off and reader.left > 0 and page.room > 0:
        tail = await reader.tail(page.cursor, _MAX_PAGE_EVENTS if only_read else page.room)
        if tail is None:
            break
        frontier = tail.frontier
        truncated = "truncated" in _reasons(tail.holding_back)
        if page.end is None and not truncated:
            if frontier == 0:
                page.events.clear()
                return emit(has_more=False, special=_FRONTIER_ZERO)
            page.end = _Bound(frontier)
            if position.time >= page.end.time:
                page.events.clear()
                return emit(has_more=False, special=start_past_frontier(page.end.time))
        advanced = page.add_tail(tail)
        at_frontier = not truncated and not page.done and page.cursor == tail.next and tail.next.time >= frontier
        if not advanced or at_frontier:
            break

    if page.end is None and reader.hard is None and not reader.mode_off and reader.left > 0:
        if not await pin_end():
            page.events.clear()
            return emit(has_more=False, special=_FRONTIER_ZERO)
        if page.end is not None and position.time >= page.end.time:
            page.events.clear()
            page.done = False
            return emit(has_more=False, special=start_past_frontier(page.end.time))

    if reader.mode_off:
        await _replay_rest(reader, page, now_ns)
        return finish()
    if page.end is None:
        # The range has no end yet, so nothing may be delivered. The events are read again.
        page = _Page(position, None, mode, limit, replay_keeper_cap=cap)
        return emit(has_more=reader.hard is None)

    if reader.hard is None and not page.done and at_frontier and frontier is not None:
        await _replay_rest(reader, page, now_ns, frontier)
    return finish()


async def _replay_rest(reader: _Reader, page: _Page, now_ns: Callable[[], int], start: int = 0) -> None:
    """Read what the tail cannot give, from the cursor (or ``start``, if later) to the end.

    Used above the frontier and when the mode is off. The reply says which of the two it is. Without
    budget or room the cursor carries the step, so that a budget of one read spends it on the replay.
    """
    if page.end is None:
        page.end = _Bound(now_ns())  # only with the mode off: an omitted end means now
    if reader.mode_off:
        page.mode_off = True
    page.next_step = "replay"
    if page.room == 0 or reader.left == 0:
        return
    start = max(start, page.cursor.time)
    if start >= page.end.read_end:
        page.exhausted = True
        return
    replay = await reader.replay(start, page.end.read_end)
    if replay is None:
        return
    if "mode_off" in _reasons(replay.holding_back):
        page.add_mode_off_replay(replay, start)
    else:
        page.next_step = None
        page.add_replay(replay)


def _recall_start(context: str, *, cursor: Any, start: Any, end: Any, since: Any, until: Any,
                  now_ns: Callable[[], int]) -> tuple[Position, _Bound | None, str]:
    if cursor is not None and any(value is not None for value in (start, end, since, until)):
        raise ValueError("a cursor carries its range; pass it alone")
    if (since is not None or until is not None) and any(value is not None for value in (start, end, cursor)):
        raise ValueError("since/until are exclusive of start/end/cursor")
    if cursor is not None:
        try:
            decoded = decode_cursor(cursor, expected_story=context)
        except ValueError as exc:
            raise ValueError(f"cursor token belongs to another context or is malformed: {exc}") from exc
        position = Position(decoded.time, decoded.has_id, decoded.client_id, decoded.index)
        if decoded.end is None:
            return position, None, decoded.mode
        key = None
        if decoded.end_client_id is not None and decoded.end_index is not None:
            key = (decoded.end, 1, decoded.end_client_id, decoded.end_index)
        return position, _Bound(decoded.end, key), decoded.mode
    position = Position.from_start()
    lowest = None
    if start is not None and start != "beginning":
        try:
            token = _event_token(start, context, "start")
        except ValueError as exc:
            raise ValueError(f"{exc}; {START_HINT}") from exc
        position = _just_before(token)
        lowest = token.key()
    elif since is not None:
        position = Position.from_time(_time_arg(since, "since"))
        lowest = position.key()
    upper = None
    mode = "frontier"
    if until == "now":
        upper = _Bound(now_ns())
        mode = "now"
    elif until is not None:
        upper = _Bound(_time_arg(until, "until"))
        mode = "bounded"
    elif end is not None:
        token = _event_token(end, context, "end")
        upper = _Bound(token.time, token.key())
        mode = "bounded"
    if lowest is not None and upper is not None and lowest >= upper.key:
        raise ValueError("range start must be before its exclusive end")
    return position, upper, mode


async def latest(backend: Any, chronicle: str, story: str, *, n: Any = 10, before: Any = None,
                 until: Any = None, max_json_bytes: Any = None, max_read_calls: Any = 32, view: Any = "compact",
                 deadline: float | None = None, tool_deadline: float, hold_token: int,
                 now_ns: Callable[[], int], observe: Observe) -> str:
    """The last n events before a bound, oldest first, as JSON text. read_only uses playback too.

    A playback alone never completes the selection. ``selection_complete`` is true only after a
    clean replay whose window starts at or before the oldest chosen event (or at 0 when
    fewer than n events exist) and whose ``complete_through`` is above every chosen event.
    """
    view = _parse_view(view)
    budget = _parse_budget(max_json_bytes)
    calls = _parse_reads(max_read_calls)
    count = bound(n, 1, _MAX_PAGE_EVENTS, "n")
    if until is not None and before is not None:
        raise ValueError("until is exclusive of before")
    context = context_id(chronicle, story)
    upper = _latest_upper(context, before=before, until=until, now_ns=now_ns)
    end = upper.read_end
    reader = _Reader(backend, chronicle, story, budget=calls, deadline=deadline, tool_deadline=tool_deadline,
                     hold_token=hold_token, observe=observe)
    accepted: dict[tuple[int, int, int, int], Event] = {}
    heap: list[tuple[int, int, int, int]] = []
    complete_through: int | None = None
    last_start: int | None = None
    last_clean = False
    last_truncated = False

    def take(events: list[Event]) -> None:
        upper_key = upper.key
        upper_time = upper.time
        min_time: int | None = heap[0][0] if len(accepted) == count else None
        for event in reversed(events):
            event_time = event.time
            if (min_time is not None and event_time < min_time) or event_time > upper_time:
                continue
            key = event.key()
            if key >= upper_key or key in accepted:
                continue
            if len(accepted) < count:
                accepted[key] = event
                heapq.heappush(heap, key)
                if len(accepted) == count:
                    min_time = heap[0][0]
            elif key > heap[0]:
                del accepted[heapq.heapreplace(heap, key)]
                accepted[key] = event
                min_time = heap[0][0]

    played = await reader.playback(count)
    if played is not None:
        take(played.events)
        played = None

    span = 60 * _NS
    while reader.hard is None and reader.left > 0:
        start = heap[0][0] if last_start is not None and len(accepted) >= count else max(0, end - span)
        replay = await reader.replay(start, max(end, start + 1))
        if replay is None:
            break
        last_start = start
        reasons = _reasons(replay.holding_back)
        last_clean = replay.status == CL_SUCCESS and not (reasons - {"claim"})
        last_truncated = "truncated" in reasons
        complete_through = replay.complete_through if last_clean and replay.complete_through > 0 else None
        take(replay.events)
        replay = None
        oldest = heap[0][0] if len(accepted) >= count else None
        if oldest is not None and start <= oldest and (not last_truncated or start == oldest):
            break
        if start == 0 and (oldest is None or not last_truncated or oldest == 0):
            break
        span *= 10

    chosen = sorted(accepted.values(), key=Event.key)
    filled = len(accepted) >= count
    reached_start = last_start == 0
    window_covers = last_start is not None and (
        reached_start or (filled and bool(chosen) and last_start <= chosen[0].time)
    )
    narrowing = last_truncated and filled and bool(chosen) and last_start is not None and last_start < chosen[0].time
    selection = False
    if reader.hard is None and not reader.mode_off and last_clean and complete_through is not None and window_covers:
        selection = all(event.time < complete_through for event in chosen)
    short = reader.hard is None and (not window_covers or narrowing)
    extra = {
        "as_of": str(end if complete_through is None else complete_through),
        "selection_complete": selection,
        "complete_through": None if complete_through is None else str(complete_through),
    }
    return _emit(
        story, context, chosen, view, budget, complete=selection, has_more=short, holding=reader.holding,
        status=reader.hard, extra=extra, keep="suffix",
    )


def _latest_upper(context: str, *, before: Any, until: Any, now_ns: Callable[[], int]) -> _Bound:
    if before is not None:
        token = _event_token(before, context, "before")
        return _Bound(token.time, token.key())
    if until is None or until == "now":
        return _Bound(now_ns())
    return _Bound(_time_arg(until, "until"))
