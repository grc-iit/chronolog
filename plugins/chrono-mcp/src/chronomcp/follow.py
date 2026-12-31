"""context_follow: TailStory per subscription, one shared deadline, no StoryTail.

Subscriptions are polled in turn. An empty reply that moved ``next`` with ``next.time`` below
``frontier`` is polled again at once; any other empty reply waits 250 ms. A tail already running
when the deadline passes is left to finish for at most ``ATTEMPT_S`` of the follow clock. The
follow clock is ``time.monotonic`` unless a test replaces it. ``claim`` holds are omitted.
``CL_ERR_FRONTIER_UNAVAILABLE`` is verdict ``frontier_unavailable`` and no events.
"""
from __future__ import annotations

import asyncio
import contextlib
import time
from dataclasses import dataclass, field
from typing import Any, Awaitable, Callable

from chronomcp.backend import (
    CL_ERR_DEADLINE_EXCEEDED,
    CL_ERR_FRONTIER_UNAVAILABLE,
    CL_ERR_NOT_ACQUIRED,
    CL_ERR_PARTIAL_RESULT,
    CL_ERR_RPC_CAPACITY,
    CL_SUCCESS,
    READ_RETRY_STATUSES,
    Event,
    Position,
    TailResult,
    describe,
    verdict_of,
)
from chronomcp.envelope import decode
from chronomcp.results import fit_follow, format_event, format_holding_back, result
from chronomcp.tokens import encode_follow

ATTEMPT_S = 5.0
POLL_S = 0.25
_OBSERVE_S = 5.0
# A keeper that advances ``next`` forever must still reach the shared deadline.
_IMMEDIATE_POLLS = 128
_PAST = Position.from_time((1 << 64) - 2)
_READ_OK = frozenset({CL_SUCCESS, CL_ERR_PARTIAL_RESULT})
_FROM_NOW = ('from "now" leaves out events with a time before followed_from; to get them, pass "beginning" '
             "or an earlier next_follow_token as from")

Clock = Callable[[], float]
Sleep = Callable[[float], Awaitable[None]]
Observe = Callable[[str, str, int, int, list[tuple[str, str]]], Awaitable[None]]


@dataclass
class Sub:
    """One subscription's position and the events from the tail that produced them."""

    handle: str
    chronicle: str
    story: str
    context: str
    hold_token: int
    mode: str
    given: Position | None = None
    start: Position | None = None
    start_error: str | None = None
    position: Position = Position.from_start()
    read_from: Position = Position.from_start()
    reply_next: Position = Position.from_start()
    events: list[Event] = field(default_factory=list)
    holding: list[tuple[str, str]] = field(default_factory=list)
    anchor: Position | None = None


@dataclass
class Gathered:
    """What one follow call read. The server shapes the JSON, then checks the hold."""

    subs: list[Sub]
    mode_off: bool = False
    hard: int | None = None
    # A capacity refusal becomes ``hard`` when no page has events.
    capacity: int | None = None


def _encode(story: str, pos: Position) -> str:
    return encode_follow(story, pos.time, pos.has_id, pos.client_id, pos.index)


def _discard(task: asyncio.Task[Any]) -> None:
    """Leave a tail running and retrieve its outcome so it does not warn later."""

    def _done(completed: asyncio.Task[Any]) -> None:
        if not completed.cancelled():
            with contextlib.suppress(BaseException):
                completed.exception()

    if task.done():
        _done(task)
    else:
        task.add_done_callback(_done)


async def _await_attempt(task: asyncio.Task[Any], limit: float, clock: Clock, sleep: Sleep) -> Any:
    """The tail's result, or None when it is still running at ``limit`` on the follow clock.

    A few real yields let a fast ``to_thread`` tail finish without moving the follow clock.
    Only a tail that is still pending waits, and only then is the follow clock charged.
    """
    for _ in range(16):
        if task.done():
            return task.result()
        await asyncio.sleep(0)
    if not task.done():
        await asyncio.wait({task}, timeout=0)
    if task.done():
        return task.result()
    remaining = limit - clock()
    if remaining <= 0:
        _discard(task)
        return None
    before = clock()
    await asyncio.wait({task}, timeout=remaining)
    if task.done():
        return task.result()
    # time.monotonic already advanced during that wait. A virtual follow clock did not: charge it once.
    # Sleeping here on the real clock would wait out the attempt a second time.
    if clock() <= before:
        await sleep(remaining)
    if task.done():
        return task.result()
    _discard(task)
    return None


async def _observe(observe: Observe, chronicle: str, story: str, reply: TailResult, deadline: float,
                   clock: Clock) -> None:
    """Record the reply. Do not start a cache write at or after the shared deadline, and do not wait past it."""
    holding = list(reply.holding_back)
    if reply.status == CL_ERR_FRONTIER_UNAVAILABLE:
        # The observer records this status in memory and returns before the cache write path.
        await observe(chronicle, story, reply.status, reply.frontier, holding)
        return
    remaining = min(_OBSERVE_S, deadline - clock())
    if remaining <= 0:
        return
    task = asyncio.create_task(observe(chronicle, story, reply.status, reply.frontier, holding))
    await asyncio.wait({task}, timeout=remaining)
    if not task.done():
        _discard(task)
        return
    task.result()


async def _one_tail(backend: Any, sub: Sub, position: Position, max_events: int, clock: Clock, sleep: Sleep,
                    observe: Observe, follow_deadline: float) -> TailResult | None:
    """Cap admission and retries at the shared cutoff. Let an admitted tail finish within the attempt."""
    start = clock()
    cutoff = min(follow_deadline, start + ATTEMPT_S)
    if cutoff <= start:
        return None
    backend_clock = getattr(backend, "_monotonic", time.monotonic)
    # Tests can use a different follow clock. Translate the cutoff to the backend's clock.
    admission = cutoff if backend_clock is clock else backend_clock() + (cutoff - clock())
    task = asyncio.create_task(backend.tail(
        sub.chronicle, sub.story, position, max_events, deadline=admission, hold_token=sub.hold_token,
    ))
    reply = await _await_attempt(task, start + ATTEMPT_S, clock, sleep)
    if not isinstance(reply, TailResult):
        return None
    await _observe(observe, sub.chronicle, sub.story, reply, follow_deadline, clock)
    return reply


def _take(sub: Sub, sent: Position, reply: TailResult) -> str:
    """Apply one reply. 'events', 'again', 'wait', 'off', 'hard', 'stop', or 'drop'."""
    sub.holding = list(reply.holding_back)
    if reply.status == CL_ERR_FRONTIER_UNAVAILABLE:
        return "off"
    if reply.status == CL_ERR_NOT_ACQUIRED:
        return "drop"
    if reply.status == CL_ERR_DEADLINE_EXCEEDED:
        return "stop"
    if reply.status == CL_ERR_RPC_CAPACITY:
        return "busy"
    if reply.status not in _READ_OK:
        return "hard"
    if reply.events:
        sub.events = list(reply.events)
        sub.read_from = sent
        sub.reply_next = reply.next
        sub.position = reply.next
        return "events"
    sub.position = reply.next
    if reply.next != sent and reply.next.time < reply.frontier:
        return "again"
    return "wait"


async def follow(backend: Any, subs: list[Sub], *, timeout_s: float, max_events: int, clock: Clock,
                 sleep: Sleep, observe: Observe) -> Gathered:
    """Poll every subscription until one round returns events, the mode is off, or the deadline passes."""
    gathered = Gathered(subs)
    deadline = clock() + timeout_s
    for sub in subs:
        if sub.mode == "now":
            continue
        sub.start = sub.given if sub.given is not None else Position.from_start()
        sub.position = sub.start
        sub.read_from = sub.start
    for sub in subs:
        if sub.mode != "now":
            continue
        if clock() >= deadline:
            break
        reply = await _one_tail(backend, sub, _PAST, 1, clock, sleep, observe, deadline)
        if reply is None:
            sub.start_error = "starting position probe timed out"
            continue
        sub.holding = list(reply.holding_back)
        if reply.status not in _READ_OK:
            sub.start_error = describe(reply.status)
            if reply.status == CL_ERR_FRONTIER_UNAVAILABLE:
                gathered.mode_off = True
                break
            if reply.status in READ_RETRY_STATUSES:
                gathered.capacity = reply.status
            elif reply.status not in (CL_ERR_DEADLINE_EXCEEDED, CL_ERR_NOT_ACQUIRED):
                gathered.hard = reply.status
                break
            continue
        if reply.frontier <= 0:
            sub.start_error = "no frontier for starting position"
            continue
        sub.start = Position.from_time(reply.frontier)
        sub.position = sub.start
        sub.read_from = sub.start
    stop = False
    while (not stop and not gathered.mode_off and gathered.hard is None and clock() < deadline
           and not any(sub.events for sub in subs)):
        for sub in subs:
            if stop or gathered.mode_off or gathered.hard is not None or clock() >= deadline:
                break
            if sub.start is None or sub.mode in ("dropped", "halted"):
                continue
            # Empty replies that advanced below the frontier stay in this loop. A cap keeps a
            # reply that advances forever from spinning without reaching the deadline.
            for _ in range(_IMMEDIATE_POLLS):
                if clock() >= deadline:
                    break
                sent = sub.position
                reply = await _one_tail(backend, sub, sent, max_events, clock, sleep, observe, deadline)
                if reply is None:
                    # The attempt elapsed. The follow clock has moved; do not start another tail
                    # on this subscription until the next round, and not after the deadline.
                    stop = clock() >= deadline
                    break
                kind = _take(sub, sent, reply)
                if kind == "off":
                    gathered.mode_off = True
                    break
                if kind == "hard":
                    gathered.hard = reply.status
                    break
                if kind == "busy":
                    sub.mode = "halted"
                    gathered.capacity = reply.status
                    break
                if kind == "drop":
                    sub.mode = "dropped"
                    break
                if kind == "stop":
                    break
                if kind == "again":
                    continue
                break
        if stop or gathered.mode_off or gathered.hard is not None or any(sub.events for sub in subs):
            break
        if all(sub.start is None or sub.mode in ("dropped", "halted") for sub in subs):
            break
        remaining = deadline - clock()
        if remaining <= 0:
            break
        await sleep(min(POLL_S, remaining))
    if (gathered.hard is None and not gathered.mode_off and gathered.capacity is not None
            and not any(sub.events for sub in subs)):
        gathered.hard = gathered.capacity
    return gathered


def _rows(sub: Sub, view: str) -> list[dict[str, Any]]:
    return [
        format_event(sub.story, event.time, event.client_id, event.index, decode(event), view,
                     token_story=sub.context)
        for event in sub.events
    ]


def _holds(subs: list[Sub]) -> list[dict[str, str | None]]:
    seen: set[tuple[str, str]] = set()
    pairs: list[tuple[str, str]] = []
    for sub in subs:
        for keeper, reason in sub.holding:
            if reason == "claim":
                continue
            item = (keeper, reason)
            if item not in seen:
                seen.add(item)
                pairs.append(item)
    return format_holding_back(pairs)


def shape_follow(gathered: Gathered, dropped: set[str], budget: int, view: str) -> str:
    """Fit every page to one JSON budget. A closed session keeps the position it sent, and no events."""
    if gathered.mode_off or gathered.hard is not None:
        for sub in gathered.subs:
            sub.events = []
            if sub.start is not None:
                sub.position = sub.start
            sub.anchor = None
    for sub in gathered.subs:
        if sub.handle in dropped:
            sub.events = []
            sub.anchor = sub.read_from
    rows = [_rows(sub, view) for sub in gathered.subs]
    holds = _holds(gathered.subs)

    def finalize_page(i: int, kept: list[dict[str, Any]], trimmed: bool) -> dict[str, Any]:
        sub = gathered.subs[i]
        if sub.start is None:
            return {
                "session_handle": sub.handle,
                "next_follow_token": "now",
                "limited": "NONE",
                "start_unavailable": True,
                "start_error": sub.start_error or "starting position was not probed",
            }
        if sub.anchor is not None:
            token = _encode(sub.context, sub.anchor)
        elif not rows[i]:
            token = _encode(sub.context, sub.position)
        elif not kept:
            token = _encode(sub.context, sub.read_from)
        elif trimmed:
            last = kept[-1]["id"]
            token = encode_follow(
                sub.context, int(last["time"]), True, int(last["client_id"]), int(last["index"]),
            )
        else:
            token = _encode(sub.context, sub.reply_next)
        return {
            "session_handle": sub.handle,
            "next_follow_token": token,
            "limited": "BYTES" if trimmed else "NONE",
            "followed_from": str(sub.start.time),
        }

    def finalize(pages: list[dict[str, Any]]) -> dict[str, Any]:
        delivered = sum(len(page["events"]) for page in pages)
        if gathered.mode_off:
            verdict, message, idle = "frontier_unavailable", describe(CL_ERR_FRONTIER_UNAVAILABLE), False
        elif gathered.hard is not None:
            verdict, message, idle = verdict_of(gathered.hard), describe(gathered.hard), False
        elif delivered == 0:
            verdict, message, idle = "idle: no new events; resume with each next_follow_token", None, True
            if any(sub.mode == "now" and sub.start is not None for sub in gathered.subs):
                message = _FROM_NOW
        else:
            verdict, message, idle = f"{delivered} new events", None, False
        payload = result(verdict, False, idle=idle, holding_back=holds, view=view)
        if message is not None:
            payload["message"] = message
        return payload

    return fit_follow(rows, budget, finalize_page, finalize)
