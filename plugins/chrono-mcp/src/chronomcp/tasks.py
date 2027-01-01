"""The task claim tools: their arguments, who may change a claim, and the verdicts with their texts.

The visor decides who holds a task, and the client library's task helper looks for an earlier outcome and writes outcome
records. This module words the answers, and compares the time of a task claim once more when it does so. Every text
tells what happened and what to do next in at most four sentences, five when the task claim was too short for the
lookup, and an answer that did not come in time is ``unknown``, never ``start``.
"""
from __future__ import annotations

import asyncio
from datetime import datetime, timezone
import time
from typing import Any, Awaitable, Callable, NamedTuple, Union

from chronomcp.backend import (
    BackendUnbound,
    CL_ERR_DEADLINE_EXCEEDED,
    CL_ERR_INVALID_ARG,
    CL_ERR_NOT_EXIST,
    CL_ERR_TASK_CLAIM_LOST,
    CL_ERR_TASK_DONE,
    CL_ERR_TASK_FAILED_BEFORE,
    CL_SUCCESS,
    EventKey,
    TaskClaim,
    TaskClaimList,
    TaskReply,
    TaskStart,
    describe,
    status_name,
    verdict_of,
)
from chronomcp.envelope import event_key
from chronomcp.remember import _actor_for
from chronomcp.results import bound, event_id_json, finalize_result, json_size, result

_NS = 1_000_000_000
_U64_MAX = (1 << 64) - 1
# TaskClaim.h
_MAX_NAME_BYTES = 1024
_MAX_HOLDER_BYTES = 256
_MAX_NOTE_BYTES = 256
_MAX_LIST = 1000
_STATES = ("held", "done", "failed", "released", "replaced", "expired")
_OUTCOMES = ("done", "failed", "released")
# The note of a claim that the helper finished from an outcome record. Its holder asked and did not do the work.
_FROM_RECORD = "from an earlier record"
_NOT_IN_TIME = "no answer came within the time limit"
_OVER = "the time of the task claim was over before this answer"


class _Refused(Exception):
    """The call ends here with this JSON answer."""

    def __init__(self, answer: str):
        super().__init__(answer)
        self.answer = answer


class _LookUp(NamedTuple):
    """A last step with a time limit of its own."""

    step: Callable[[], Awaitable[Callable[[], str]]]


# What the work of a tool gives: its answer, or what words the answer at the last moment, or a last step.
_Answer = Union[str, Callable[[], str], _LookUp]


def _text(value: Any, name: str, limit: int | None = None, *, required: bool = False) -> str:
    if not isinstance(value, str):
        raise ValueError(f"{name} must be text")
    try:
        size = len(value.encode("utf-8"))
    except UnicodeEncodeError as error:
        raise ValueError(f"{name} must be valid UTF-8") from error
    if required and not size:
        raise ValueError(f"{name} must not be empty")
    if limit is not None and size > limit:
        raise ValueError(f"{name} must be at most {limit} bytes")
    return value


def _seconds(minutes: Any) -> int:
    if isinstance(minutes, bool) or not isinstance(minutes, (int, float)) or not 1 <= minutes * 60 <= _U64_MAX:
        raise ValueError("minutes must be a number, at least one second and within the visor's limit")
    return round(minutes * 60)


def _whole_seconds(ns: int) -> int:
    """Rounded up, so 0 means that the time is over."""
    return -(-max(0, ns) // _NS)


def _duration(ns: int) -> str:
    seconds = _whole_seconds(ns)
    if seconds < 120:
        return f"{seconds} s"
    hours, minutes = divmod(seconds // 60, 60)
    if not hours:
        return f"{minutes} min"
    return f"{hours} h {minutes} min" if minutes else f"{hours} h"


def _clock(ns: int) -> str:
    try:
        return datetime.fromtimestamp(ns // _NS, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    except (OverflowError, ValueError, OSError):
        return f"{ns} ns"


def _until(claim: TaskClaim, now: int) -> str:
    return f"until {_clock(claim.until)} ({_duration(claim.until - now)} from now)"


def _noted(claim: TaskClaim) -> str:
    return f", note: {claim.note}" if claim.note else ""


def _key_json(key: EventKey | None) -> dict[str, str] | None:
    if key is None:
        return None
    return {"chronicle": key.chronicle, **event_id_json(key.story, key.time, key.client_id, key.index)}


def _claim_json(claim: TaskClaim | None) -> dict[str, Any] | None:
    if claim is None:
        return None
    return {
        "number": claim.number, "holder": claim.holder, "note": claim.note, "state": claim.state,
        "claimed_at": str(claim.claimed_at), "until": str(claim.until), "result": _key_json(claim.result),
    }


def _left_s(claim: TaskClaim | None, now: int) -> int:
    return _whole_seconds(claim.until - now) if claim is not None and claim.state == "held" else 0


def _over(claim: TaskClaim | None, now: int) -> bool:
    """Whether the time of a claim that the visor gave as held has passed since. Somebody else may have the task."""
    return claim is not None and claim.state == "held" and claim.until <= now


def _reason(reply: TaskReply) -> str:
    """The helper's reason as part of a sentence, or the meaning of the status."""
    text = reply.reason.rstrip(". ")
    return text[0].lower() + text[1:] if text else describe(reply.status)


class TaskService:
    """The four task claim tools of one server process."""

    def __init__(self, app: Any):
        self._app = app

    # answers

    def _answer(self, verdict: str, message: str, complete: bool = True, **fields: Any) -> str:
        return finalize_result(result(verdict, complete, message=message, **fields), self._app.max_json_bytes)

    def _reply(self, verdict: str, message: str, chronicle: str, task: str, *, claim: TaskClaim | None = None,
               now: int = 0, complete: bool = True, **fields: Any) -> str:
        return self._answer(
            verdict, message, complete, chronicle=chronicle, task=task,
            number=None if claim is None else claim.number, left_s=_left_s(claim, now), claim=_claim_json(claim),
            **fields)

    # shared steps

    def _now(self, answer: TaskReply | TaskClaimList) -> int:
        return self._app.backend.visor_now(answer)

    def _chronicle(self, chronicle: Any) -> str:
        from chronomcp.server import _label_error

        chronicle = self._app.chronicle if chronicle is None else chronicle
        error = _label_error(chronicle, "chronicle")
        if error:
            raise ValueError(error)
        return chronicle

    def _holder(self, agent: Any) -> str:
        """The actor value of the agent's records, which is also the holder of its task claims."""
        from chronomcp.server import _label_error

        error = _label_error(agent, "agent")
        if error:
            raise ValueError(error)
        refused = self._app._write_refused()
        if refused is not None:
            raise _Refused(refused)
        return _text(_actor_for(self._app.identity, agent), "the identity and agent together", _MAX_HOLDER_BYTES)

    async def _run(self, parse: Callable[[], Callable[[float], Awaitable[_Answer]]], late: Callable[[], str]) -> str:
        """Check the arguments, then do the work within the tool's time limit. ``late()`` words the answer when a limit
        passes first. Then, and when the caller cancels, a call that was already sent goes on, and no other is sent but
        one that gives back a task claim of which nobody was told.

        Other work of the event loop can come between the visor's answer and the end of this method, also after each
        ``wait_for``. An answer with the time left of a claim is therefore a function, which is called last."""
        app = self._app
        deadline, tool_deadline = app._data_deadline(), app._tool_deadline()
        try:
            work = parse()
        except _Refused as refused:
            return refused.answer
        except ValueError as error:
            return app._fail("invalid_argument", str(error))

        async def connected() -> _Answer:
            if not await app.backend.tasks_supported():
                return app._fail("unavailable", "The installed ChronoLog client library has no task claims, so this "
                                                "tool needs a newer install of ChronoLog")
            await app._connect()
            return await work(deadline)

        try:
            answer = await asyncio.wait_for(connected(), tool_deadline - time.monotonic())
            if isinstance(answer, _LookUp):
                answer = await asyncio.wait_for(answer.step(), app.backend.task_lookup_s + app.backend.task_answer_s)
            return answer if isinstance(answer, str) else answer()
        except asyncio.TimeoutError:
            return late()
        except _Refused as refused:
            return refused.answer
        except BackendUnbound as error:
            return app._fail("unbound", str(error))

    async def _own_claim(self, chronicle: str, task: str, holder: str, number: int, deadline: float,
                         unknown: Callable[..., str]) -> tuple[TaskClaim, TaskClaimList]:
        """The holder's claim with this number, if it is the task's current one and has not ended. A claim that
        has only run out counts: nobody has claimed the task since. Otherwise the call ends and nothing is sent."""
        listed = await self._app.backend.list_tasks(chronicle, task, exact=True, limit=_MAX_LIST, deadline=deadline)
        if listed.status not in (CL_SUCCESS, CL_ERR_NOT_EXIST):
            raise _Refused(unknown(describe(listed.status)))
        current = listed.claims[0] if listed.claims else None
        mine = next((claim for claim in listed.claims if claim.number == number), None)

        def refuse(message: str) -> None:
            raise _Refused(self._reply("refused", message, chronicle, task, claim=mine, now=self._now(listed)))

        if mine is None:
            refuse(f"Task {task} has no task claim {number}, so nothing was changed. Pass the number that "
                   "context_task_claim gave you.")
        if mine.holder != holder:
            refuse(f"Task claim {number} on task {task} belongs to {mine.holder}, so nothing was changed. "
                   "Only its holder can extend or end it here. A person can end it early with chronolog-claim free.")
        if current is not mine:
            raise _Refused(self._lost(chronicle, task, number, current, self._now(listed)))
        if mine.state not in ("held", "expired"):
            refuse(self._ended_text(task, mine))
        return mine, listed

    @staticmethod
    def _ended_text(task: str, claim: TaskClaim) -> str:
        again = f" with after={claim.number}" if claim.state in ("done", "failed") else ""
        return (f"Task claim {claim.number} on task {task} has already ended as {claim.state}, so nothing was changed. "
                f"To do the task again, call context_task_claim{again}.")

    def _lost(self, chronicle: str, task: str, number: int, current: TaskClaim | None, now: int) -> str:
        if current is not None and current.number != number:
            by = f"{current.holder} has claimed the task since, with number {current.number}"
        else:
            by = "it is not the current one any more"
        return self._reply(
            "lost", f"Task claim {number} on task {task} is lost: {by}. Stop its work if it is still running. Keep any "
            "result with context_remember.", chronicle, task, claim=current, now=now)

    # tools

    async def claim(self, task: Any, type: Any, parameters: Any, steps: Any, minutes: Any, note: Any, after: Any,
                    agent: Any, chronicle: Any) -> str:
        named = {"task": task or "", "rounded": []}
        where = {"chronicle": ""}
        start: TaskStart | None = None

        def label() -> str:
            """The task, with both values of every rounded parameter."""
            counts = ", ".join(f"{key} {asked} counts as {used}" for key, asked, used in named["rounded"])
            return f"{named['task'] or type}{f' ({counts})' if counts else ''}"

        def reply(verdict: str, message: str, answer: TaskReply = TaskReply(CL_SUCCESS), **fields: Any) -> str:
            return self._reply(
                verdict, message, where["chronicle"], named["task"], claim=answer.claim, now=self._now(answer),
                previous=_claim_json(answer.previous), outcome_record=_key_json(answer.outcome_record),
                rounded=[{"parameter": key, "asked": asked, "used": used} for key, asked, used in named["rounded"]],
                **fields)

        def unknown(why: str, answer: TaskReply = TaskReply(CL_ERR_DEADLINE_EXCEEDED)) -> str:
            message = f"It is not known whether you may start task {label()}: {why}. Do not start the work. "
            over = _over(answer.claim, self._now(answer))
            if over:
                answer = answer._replace(claim=None)  # there is nothing to give back
            if answer.claim is not None and answer.claim.state == "held":
                # Going on with this number would skip the look for an earlier outcome.
                message += (f"Task claim {answer.claim.number} may still be yours: end it with context_task_end, "
                            'outcome="released", and claim again.')
            elif over or answer.status == CL_ERR_TASK_CLAIM_LOST and answer.claim is None:
                message += "Ask again with the same arguments."
            elif answer.claim is not None and answer.claim.state == "released":
                message += "The task claim was given back. Ask again with the same arguments in a while."
            else:
                message += ("Ask again with the same arguments; if the task claim was made after all, the answer is "
                            "already_yours with its number.")
            return reply("unknown", message, answer, complete=False, status=status_name(answer.status))

        def parse() -> Callable[[float], Awaitable[_Answer]]:
            holder = self._holder(agent)
            where["chronicle"] = self._chronicle(chronicle)
            if (task is None) == (type is None):
                raise ValueError("pass either task or type, not both")
            if task is not None:
                for value, name in ((parameters, "parameters"), (steps, "steps")):
                    if value is not None:
                        raise ValueError(f"{name} goes with type, not with task")
                _text(task, "task", _MAX_NAME_BYTES, required=True)
            else:
                _text(type, "type", _MAX_NAME_BYTES, required=True)
            seconds = _seconds(minutes)
            _text(note, "note", _MAX_NOTE_BYTES)
            if after is not None:
                bound(after, 1, _U64_MAX, "after")

            async def work(deadline: float) -> _Answer:
                nonlocal start
                backend = self._app.backend
                if task is None:
                    try:
                        named["task"], named["rounded"] = await backend.task_name(type, parameters, steps)
                        _text(named["task"], "the task name", _MAX_NAME_BYTES)
                    except (TypeError, ValueError) as error:
                        return self._app._fail("invalid_argument", str(error))
                start = TaskStart(backend, where["chronicle"], named["task"], holder, seconds, note)
                answer = await start.claim(after=after or 0, deadline=deadline)
                if answer.answer != "claimed":
                    return lambda: self._claimed(answer, label(), reply, unknown)

                async def look_up() -> Callable[[], str]:
                    found = await start.look_up()
                    return lambda: self._claimed(found, label(), reply, unknown)

                return _LookUp(look_up)

            return work

        def late() -> str:
            if start is None:
                return unknown(_NOT_IN_TIME)
            start.give_up()
            claim = None if start.claimed is None else start.claimed.claim
            # start.now() is the time of this moment, so nothing is to be added to it.
            return unknown(_NOT_IN_TIME, TaskReply(CL_ERR_DEADLINE_EXCEEDED, claim=claim, now=start.now()))

        try:
            told = await self._run(parse, late)
        except BaseException:
            if start is not None:
                start.give_up()
            raise
        if start is not None:
            start.told()
        return told

    def _claimed(self, answer: TaskReply, task: str, reply: Callable[..., str], unknown: Callable[..., str]) -> str:
        """Word the helper's answer. Any answer not named here is unknown, and so is a claim of the agent whose time
        is over by now."""
        answer = answer._replace(now=self._now(answer), asked=None)
        claim, now, earlier = answer.claim, answer.now, answer.previous
        if answer.answer == "refused":
            why = describe(answer.status)
            if answer.status == CL_ERR_INVALID_ARG:
                why = "minutes is longer than the visor allows (7 days by default)"
            return reply(verdict_of(answer.status), f"The task claim on task {task} was refused: {why}. Do not start "
                         "the work.", answer, complete=False)
        if claim is None:
            return unknown(_reason(answer), answer)
        if answer.answer in ("start", "already_yours") and _over(claim, now):
            return unknown(_OVER, answer._replace(status=CL_ERR_TASK_CLAIM_LOST))
        if answer.answer == "start":
            message = f"Task {task} is yours {_until(claim, now)} under task claim {claim.number}. "
            if earlier is not None and earlier.state == "expired":
                message += (f"The one before it, of {earlier.holder}{_noted(earlier)}, ran out, so check that its "
                            "work is not still running. ")
            return reply("start", message + "Start the work now. If it takes longer use context_task_extend, and "
                         "when it is over call context_task_end.", answer)
        if answer.answer == "already_yours":
            return reply("already_yours", f"You already hold task {task} {_until(claim, now)} under task claim "
                         f"{claim.number}{_noted(claim)}. If its work is running, or you are doing it in another "
                         "conversation, go on with this number in context_task_extend and context_task_end. If not, "
                         'do not start it: end it with context_task_end, outcome="released", and claim again.', answer)
        if answer.answer == "held":
            return reply("held", f"Task {task} is held by {claim.holder} {_until(claim, now)}{_noted(claim)}. "
                         "Do not start it. Choose other work or ask again after that time. If the holder is gone, a "
                         "person can end the task claim with chronolog-claim free.", answer)
        if answer.answer in ("done", "failed_before"):
            done = answer.answer == "done"
            what = "is done" if done else "failed before"
            if claim.state == "held":
                # The outcome is known from its record, but the visor did not save it on the new claim.
                shown = f"Task {task} {what}, as its outcome_record shows. Do not start it."
                if _over(claim, now):
                    return reply(answer.answer, shown, answer._replace(claim=None))
                return reply(answer.answer, f"{shown} Task claim {claim.number} is still open in your name: call "
                             f"context_task_end with outcome=\"{'done' if done else 'failed'}\" and that event_id.",
                             answer)
            if claim.note != _FROM_RECORD:
                what = f"was done by {claim.holder}" if done else f"failed before, when {claim.holder} did it"
            where = "No record of it was kept"
            if claim.result is not None:
                where = f"Read {'the result' if done else 'about the failure'} with context_search, "
                where += f'chronicle="{claim.result.chronicle}", event_ids=[claim.result]'
                if claim.note == _FROM_RECORD:
                    # The catalog had not known the task, so it may not have the result's story, which a search needs.
                    where += ('; if that finds nothing, open the story of the result with context_open, '
                              'create=true and access="read_only", and search again')
            again = "repeat it on purpose" if done else "try again"
            return reply(answer.answer, f"Task {task} {what}. Do not start it. {where}. To {again}, call "
                         f"context_task_claim with after={claim.number}.", answer)
        return unknown(_reason(answer), answer)

    async def extend(self, task: Any, number: Any, minutes: Any, note: Any, agent: Any, chronicle: Any) -> str:
        where = {"chronicle": ""}

        def unknown(why: str = _NOT_IN_TIME, claim: TaskClaim | None = None, now: int = 0) -> str:
            return self._reply(
                "unknown", f"It is not known whether task claim {number} on task {task} was extended: {why}. "
                "Ask again with the same arguments before the time you know of is over.", where["chronicle"], task,
                claim=claim, now=now, complete=False)

        def extended(answer: TaskReply) -> str:
            now = self._now(answer)
            if not _over(answer.claim, now):
                return self._reply("extended", f"Task claim {number} on task {task} now runs "
                                   f"{_until(answer.claim, now)}.", where["chronicle"], task, claim=answer.claim,
                                   now=now)
            return self._reply(
                "unknown", f"Task claim {number} on task {task} was extended, but its new time was over before this "
                "answer, so it is not known whether the task is still yours. Ask again with the same arguments.",
                where["chronicle"], task, claim=answer.claim, now=now, complete=False)

        def parse() -> Callable[[float], Awaitable[_Answer]]:
            holder = self._holder(agent)
            where["chronicle"] = place = self._chronicle(chronicle)
            _text(task, "task", _MAX_NAME_BYTES, required=True)
            bound(number, 1, _U64_MAX, "number")
            seconds = _seconds(minutes)
            if note is not None:
                _text(note, "note", _MAX_NOTE_BYTES)

            async def work(deadline: float) -> _Answer:
                mine, listed = await self._own_claim(place, task, holder, number, deadline, unknown)
                answer = await self._app.backend.extend_task(place, task, number, seconds, note=note,
                                                             deadline=deadline)
                if answer.status == CL_SUCCESS and answer.claim is not None:
                    return lambda: extended(answer)
                return self._not_changed(answer, place, task, number) or unknown(
                    _reason(answer), mine, self._now(listed))

            return work

        return await self._run(parse, unknown)

    def _not_changed(self, answer: TaskReply, chronicle: str, task: str, number: int) -> str | None:
        """The answer to a change the visor refused after the check had passed, or None when it is not known."""
        if answer.status in (CL_ERR_TASK_CLAIM_LOST, CL_ERR_NOT_EXIST) and not (
                answer.claim is not None and answer.claim.number == number):
            return self._lost(chronicle, task, number, answer.claim, self._now(answer))
        if answer.claim is not None and answer.status in (
                CL_ERR_TASK_CLAIM_LOST, CL_ERR_TASK_DONE, CL_ERR_TASK_FAILED_BEFORE):
            return self._reply("refused", self._ended_text(task, answer.claim), chronicle, task, claim=answer.claim,
                               now=answer.now)
        if answer.status == CL_ERR_INVALID_ARG:
            return self._app._fail("invalid_argument", f"Task claim {number} was not changed: an argument is larger "
                                   "than ChronoLog allows (by default 7 days for minutes, and 64 KiB for error_type)")
        return None

    async def end(self, task: Any, number: Any, outcome: Any, event_id: Any, error_type: Any, text: Any, agent: Any,
                  chronicle: Any) -> str:
        where = {"chronicle": ""}

        def unknown(why: str = _NOT_IN_TIME, claim: TaskClaim | None = None, now: int = 0) -> str:
            return self._reply(
                "unknown", f"It is not known whether task claim {number} on task {task} was ended: {why}. "
                "Call again with the same arguments; if it has ended, the answer says so.", where["chronicle"], task,
                claim=claim, now=now, complete=False)

        def parse() -> Callable[[float], Awaitable[str]]:
            holder = self._holder(agent)
            where["chronicle"] = place = self._chronicle(chronicle)
            _text(task, "task", _MAX_NAME_BYTES, required=True)
            bound(number, 1, _U64_MAX, "number")
            if outcome not in _OUTCOMES:
                raise ValueError(f"outcome must be one of {', '.join(_OUTCOMES)}")
            if outcome == "done" and event_id is None:
                raise ValueError('outcome "done" needs event_id, the receipt of the record with the result')
            if outcome == "released":
                for value, name in ((event_id, "event_id"), (text, "text")):
                    if value is not None:
                        raise ValueError(f'outcome "released" keeps no {name}; use "done" or "failed" to keep it')
            if outcome != "failed" and error_type is not None:
                raise ValueError('error_type goes only with outcome "failed"')
            target = None if event_id is None else event_key(event_id, place)
            if text is not None:
                _text(text, "text")
            if error_type is not None:
                _text(error_type, "error_type", 65536)

            async def work(deadline: float) -> str:
                mine, listed = await self._own_claim(place, task, holder, number, deadline, unknown)
                backend = self._app.backend
                if outcome == "released":
                    answer = await backend.release_task(place, task, number, deadline=deadline)
                else:
                    answer = await backend.finish_task(
                        place, task, number, outcome, result=target, text=text or "",
                        error_type=error_type or "", deadline=deadline)
                if answer.status != CL_SUCCESS:
                    return self._not_changed(answer, place, task, number) or unknown(
                        _reason(answer), mine, self._now(listed))
                if outcome == "released":
                    message = f"Task claim {number} is released, and task {task} is free again."
                else:
                    message = (f"Task {task} is recorded as {outcome} under task claim {number}. "
                               "Whoever asks for it now is told so.")
                    if answer.record_missing:
                        message += " The outcome record may be missing, so a new ChronoLog catalog would not know this."
                return self._reply("ended", message, place, task, claim=answer.claim, now=answer.now,
                                   outcome_record=_key_json(answer.outcome_record),
                                   record_missing=answer.record_missing)

            return work

        return await self._run(parse, unknown)

    async def list(self, prefix: Any, states: Any, max_results: Any, after: Any, chronicle: Any) -> str:
        app = self._app

        def parse() -> Callable[[float], Awaitable[_Answer]]:
            place = self._chronicle(chronicle)
            _text(prefix, "prefix", _MAX_NAME_BYTES)
            if after is not None:
                _text(after, "after", _MAX_NAME_BYTES)
            bound(max_results, 1, _MAX_LIST, "max_results")
            wanted = [] if states is None else states
            if not isinstance(wanted, (list, tuple)) or any(state not in _STATES for state in wanted):
                raise ValueError(f"states must be a list of {', '.join(_STATES)}")

            async def work(deadline: float) -> _Answer:
                listed = await app.backend.list_tasks(place, prefix, states=wanted, after=after or "",
                                                      limit=max_results, deadline=deadline)
                if listed.status != CL_SUCCESS:
                    return app._from_status(listed.status, f"chronicle {place!r}")

                def page() -> str:
                    now = self._now(listed)
                    rows = [{"task": claim.task, "left_s": _left_s(claim, now), **_claim_json(claim)}
                            for claim in listed.claims]
                    return self._page(place, rows, listed.more)

                return page

            return work

        return await self._run(
            parse, lambda: app._from_status(CL_ERR_DEADLINE_EXCEEDED, "the task claims were not read"))

    def _page(self, chronicle: str, rows: list[dict[str, Any]], more: bool) -> str:
        """As many rows as fit the byte limit, at least one, with the last name kept to continue after."""
        budget = self._app.max_json_bytes

        def page(keep: int, tasks: list[dict[str, Any]]) -> dict[str, Any]:
            cut = more or keep < len(rows)
            return result("ok", not cut, cut, rows[keep - 1]["task"] if cut and keep else None, chronicle=chronicle,
                          tasks=tasks)

        keep = len(rows)
        # Each row is measured once: a list can have megabytes, and no other tool runs meanwhile. A row after the
        # first adds a comma. json_bytes, which finalize_result adds, takes less than 32 bytes.
        sizes = [json_size(row) + 1 for row in rows]
        size = sum(sizes) - 1
        while keep > 1 and json_size(page(keep, [])) + size + 32 > budget:
            keep -= 1
            size -= sizes[keep]
        return finalize_result(page(keep, rows[:keep]), budget)
