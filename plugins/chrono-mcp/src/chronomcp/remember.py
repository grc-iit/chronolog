"""Remember and reconcile logic for ChronoLog MCP."""
from __future__ import annotations

import asyncio
import base64
import concurrent.futures
from dataclasses import dataclass, field
import enum
import threading
import time
from typing import Any, Callable, Iterable

from chronomcp.backend import (
    BackendUnbound,
    CL_ERR_DEADLINE_EXCEEDED,
    CL_ERR_DURABILITY_UNKNOWN,
    CL_ERR_FRONTIER_UNAVAILABLE,
    CL_ERR_OUTCOME_UNCONFIRMED,
    CL_ERR_PARTIAL_RESULT,
    CL_SUCCESS,
    DEFAULT_WRITE_ATTEMPTS,
    DEFAULT_WRITE_TIMEOUT_MS,
    DURABILITIES,
    Event,
    Fields,
    Position,
    TailResult,
    describe,
    verdict_of,
)
from chronomcp.envelope import (AttributeMismatch, Decoded, EnvelopeError, Memory, decode, digest, digest_v1,
                                 encode, stored_memory)
from chronomcp.results import bound, event_id_json, finalize_result, format_holding_back, result
from chronomcp.state import FOREIGN_OPERATION, StateError
from chronomcp.tokens import compact, context_id, encode_at, encode_follow

NS = 1_000_000_000
_U64_MAX = (1 << 64) - 1
FRONTIER_REFRESH_NS = 60 * NS
DEFAULT_RECONCILE_MARGIN_S = 46.0
DEFAULT_RECONCILE_PAGE_SIZE = 500
DEFAULT_MAX_READ_CALLS = 32
MAX_READ_CALLS = 256

_NO_FRONTIER_REASONS = frozenset({"mode_off", "no_roster"})
_UNRESOLVED = frozenset({"unknown", "permanently_unknown"})


def _set_future_result(waiter: asyncio.Future[Any], value: Any) -> None:
    if not waiter.done():
        waiter.set_result(value)


def _set_future_exception(waiter: asyncio.Future[Any], exc: BaseException) -> None:
    if not waiter.done():
        waiter.set_exception(exc)


async def _await_cfuture(fut: concurrent.futures.Future[Any]) -> Any:
    """Await a loop-agnostic Future on the caller's running loop without cancelling its producer."""
    loop = asyncio.get_running_loop()
    waiter: asyncio.Future[Any] = loop.create_future()

    def _done(completed: concurrent.futures.Future[Any]) -> None:
        if waiter.done():
            return
        try:
            value = completed.result()
        except BaseException as exc:
            try:
                loop.call_soon_threadsafe(_set_future_exception, waiter, exc)
            except RuntimeError:
                pass
        else:
            try:
                loop.call_soon_threadsafe(_set_future_result, waiter, value)
            except RuntimeError:
                pass

    fut.add_done_callback(_done)
    return await waiter


async def _run_bounded_read(coro: Any, tool_deadline: float) -> Any:
    """Await a backend read coroutine up to ``tool_deadline`` without cancelling the backend call.

    Once a native read may be dispatched, the backend keeps ownership of its worker
    thread (and ``_inflight`` accounting) even if ``--timeout`` expires or the caller is cancelled.
    Raises ``asyncio.TimeoutError`` if ``tool_deadline`` elapses first.
    """
    remaining = tool_deadline - time.monotonic()
    if remaining <= 0:
        coro.close()
        raise asyncio.TimeoutError
    done: concurrent.futures.Future[Any] = concurrent.futures.Future()
    task: asyncio.Task[Any] = asyncio.create_task(coro)

    def _on_done(completed: asyncio.Task[Any]) -> None:
        if done.done():
            if not completed.cancelled():
                completed.exception()
            return
        if completed.cancelled():
            done.set_exception(asyncio.CancelledError())
            return
        exc = completed.exception()
        if exc is not None:
            done.set_exception(exc)
        else:
            done.set_result(completed.result())

    task.add_done_callback(_on_done)
    return await asyncio.wait_for(_await_cfuture(done), timeout=remaining)


def _actor_for(identity: str, agent: str) -> str:
    return "agent-context/v1:" + compact([identity, agent])


def _parse_content(content: Any, content_type: Any) -> tuple[bytes | str, str]:
    if content_type is not None and not isinstance(content_type, str):
        raise ValueError("content_type must be a string")
    if isinstance(content, str):
        return content, content_type if content_type is not None else "text/plain; charset=utf-8"
    if isinstance(content, dict):
        if set(content) - {"encoding", "data"} or not isinstance(content.get("data"), str):
            raise ValueError("content must be text or {encoding: utf8|base64, data: string}")
        encoding = content.get("encoding", "utf8")
        if encoding == "utf8":
            return content["data"], content_type if content_type is not None else "text/plain; charset=utf-8"
        if encoding == "base64":
            try:
                raw = base64.b64decode(content["data"], validate=True)
            except ValueError as exc:
                raise ValueError(f"invalid base64 content: {exc}") from exc
            return raw, content_type if content_type is not None else "application/octet-stream"
        raise ValueError("content.encoding must be utf8 or base64")
    raise ValueError("content must be text or {encoding: utf8|base64, data: string}")


def _event_id(story: str, recorded: dict[str, Any]) -> dict[str, str] | None:
    """The full event id of an operation, or None when part of it is not known."""
    if recorded["time"] is None or recorded["client_id"] is None or recorded["index"] is None:
        return None
    return event_id_json(story, recorded["time"], recorded["client_id"], recorded["index"])


def _receipt(story: str, recorded: dict[str, Any]) -> dict[str, Any] | None:
    """The ``context_remember`` receipt of an acknowledged write.

    It is the event id. For an operation of 3.10.0 only the time was recorded, and ``client_id`` and
    ``index`` are None.
    """
    if recorded["time"] is None:
        return None
    return _event_id(story, recorded) or {
        "story": story, "time": str(recorded["time"]), "client_id": None, "index": None,
    }


def _event_digests(decoded: Decoded, chronicle: str) -> set[str]:
    """The digests an operation can be recorded with when it wrote this event.

    A version 1 event was written by an operation of 3.10.0. Its record has that server's digest, or this
    server's when it was sent again after it was reported absent.
    """
    memory = stored_memory(decoded, chronicle)
    digests = set()
    if decoded.version == 1:
        old = digest_v1(memory)
        if old is not None:
            digests.add(old)
    try:
        digests.add(digest(memory))
    except EnvelopeError:
        # Values of version 1 that are refused today were never sent again.
        pass
    return digests


def _visible_holding_back(items: Iterable[tuple[str, str]]) -> list[dict[str, str | None]]:
    """Format holding_back, omitting normal 'claim' entries."""
    return [entry for entry in format_holding_back(items) if entry["reason"] != "claim"]


def _non_claim_pairs(items: Iterable[tuple[str, str]]) -> list[tuple[str, str]]:
    return [(keeper, reason) for keeper, reason in items if reason != "claim"]


def _merge_holding_back(
    target: list[dict[str, str | None]],
    seen: set[tuple[str | None, str | None]],
    items: Iterable[tuple[str, str]],
) -> None:
    for entry in _visible_holding_back(items):
        key = (entry["keeper"], entry["reason"])
        if key not in seen:
            seen.add(key)
            target.append(entry)


def _op_report(
    operation_id: str,
    outcome: str,
    *,
    absence_provable: bool,
    permanently_unknown: bool = False,
    chronicle: str | None = None,
    story: str | None = None,
    event: Event | None = None,
    reason: str | None = None,
) -> dict[str, Any]:
    if event is not None and chronicle is not None and story is not None:
        context = context_id(chronicle, story)
        eid: dict[str, str] | None = event_id_json(story, event.time, event.client_id, event.index)
        at_tok: str | None = encode_at(context, event.time, event.client_id, event.index)
        landed_tok: str | None = encode_follow(context, event.time, has_id=True,
                                               client_id=event.client_id, index=event.index)
    else:
        eid = None
        at_tok = None
        landed_tok = None
    return {
        "operation_id": operation_id,
        "outcome": outcome,
        "absence_provable": absence_provable,
        "permanently_unknown": permanently_unknown,
        "event_id": eid,
        "at": at_tok,
        "landed": landed_tok,
        "reason": reason,
    }


def _recorded_report(operation_id: str, outcome: str) -> dict[str, Any] | None:
    """The report for an op whose final outcome is in the state file, or None when it has none."""
    if outcome in ("durable", "ram_only_may_vanish", "landed"):
        return _op_report(operation_id, "LANDED", absence_provable=True)
    if outcome in ("absent", "rejected"):
        return _op_report(operation_id, "ABSENT", absence_provable=True)
    return None


def _add_recorded_ids(
    reports: Iterable[dict[str, Any]], operations: Iterable[dict[str, Any]], chronicle: str, story: str,
) -> None:
    """Give each report the event id the state file has for its operation.

    A report made from the event itself has one already. An ABSENT operation has no event. An operation
    recorded absent and reported UNKNOWN is being sent again, and the recorded id is the earlier event's.
    """
    by_op = {item["op"]: item for item in operations}
    context = context_id(chronicle, story)
    for report in reports:
        recorded = by_op.get(report["operation_id"])
        if recorded is None or recorded["outcome"] == "absent" or report["event_id"] is not None:
            continue
        report["event_id"] = _event_id(story, recorded)
        if report["event_id"] is not None and report["outcome"] == "LANDED":
            time_ns, client_id, index = recorded["time"], recorded["client_id"], recorded["index"]
            report["at"] = encode_at(context, time_ns, client_id, index)
            report["landed"] = encode_follow(context, time_ns, has_id=True, client_id=client_id, index=index)


def split_unresolved(operations: Iterable[dict[str, Any]]) -> tuple[list[str], list[str]]:
    """``(unknown, permanently unknown)`` ids of one ``State.operations`` view."""
    items = list(operations)
    return ([item["op"] for item in items if item["outcome"] == "unknown"],
            [item["op"] for item in items if item["outcome"] == "permanently_unknown"])


class _ContextSlot:
    """In-flight serialization token for one (agent, chronicle, story)."""

    __slots__ = ("op", "digest", "is_write", "done")

    def __init__(self, op: str, op_digest: str | None, *, is_write: bool = True):
        self.op = op
        self.digest = op_digest
        self.is_write = is_write
        self.done: concurrent.futures.Future[None] = concurrent.futures.Future()


class _Page(enum.Enum):
    """What one successful tail page did to an untimed scan."""

    # The cursor moved and the frontier is further on. Read the next page.
    MORE = "more"
    # Something holds the read back at the cursor. Nothing was delivered, and the pass goes on from here.
    STALLED = "stalled"
    # A clean pass is at the frontier but below its target. The pass goes on once the frontier moves.
    WAITING = "waiting"
    # A pass with a held-back page reached the frontier. It proves nothing; the next one starts at the floor.
    RESTARTED = "restarted"
    # A clean pass from the floor reached its target.
    PROVED = "proved"


@dataclass
class _NoTimeScan:
    """In-memory reconcile scan for an unknown op with no timestamp.

    One pass walks from ``floor``. ``apply`` is the only place that moves the cursor, judges the pass
    or ends it, and it does not await. A read that failed, timed out or was cancelled never gets
    there, so it leaves the scan as it was.
    """

    floor: int
    digest: str
    pos: Position = field(init=False)
    # Every page that moved the cursor in this pass had only 'claim' entries.
    clean: bool = field(init=False)
    # F + margin, F being the first frontier a clean pass saw. None when the pass is not clean.
    target: int | None = field(init=False)
    pending_replay_fallback: bool = False

    def __post_init__(self) -> None:
        self._start_pass()

    def _start_pass(self) -> None:
        self.pos = Position.from_time(self.floor)
        self.clean = True
        self.target = None

    def apply(self, page: TailResult, margin_ns: int) -> _Page:
        """Account for one ``CL_SUCCESS`` page that does not hold the event."""
        advanced = page.next.key() > self.pos.key()
        all_claim = not _non_claim_pairs(page.holding_back)
        if not advanced and (not all_claim or page.frontier == 0 or self.pos.time < page.frontier):
            return _Page.STALLED
        if advanced:
            self.pos = page.next
        if not all_claim:
            self.clean = False
            self.target = None
            return _Page.MORE
        # An all-claim page delivers everything below the frontier, up to max_events.
        at_frontier = self.pos.time >= page.frontier
        if not self.clean:
            if not at_frontier:
                return _Page.MORE
            self._start_pass()
            return _Page.RESTARTED
        if self.target is None and page.frontier > 0:
            self.target = min(_U64_MAX, page.frontier + margin_ns)
        if self.target is not None and page.frontier >= self.target and self.pos.time >= self.target:
            return _Page.PROVED
        return _Page.WAITING if at_frontier else _Page.MORE


class RememberService:
    """Owns context_remember, context_reconcile, frontier cache/mode tracking, and in-flight writes."""

    def __init__(
        self,
        app: Any,
        *,
        wall_ns: Callable[[], int] | None = None,
        reconcile_margin_s: float = DEFAULT_RECONCILE_MARGIN_S,
        write_timeout_ms: int = DEFAULT_WRITE_TIMEOUT_MS,
        write_attempts: int = DEFAULT_WRITE_ATTEMPTS,
        reconcile_page_size: int = DEFAULT_RECONCILE_PAGE_SIZE,
    ):
        if reconcile_margin_s < 0:
            raise ValueError("reconcile_margin_s must be >= 0")
        if write_timeout_ms < 0 or write_attempts < 0:
            raise ValueError("write_timeout_ms and write_attempts must be >= 0")
        if reconcile_page_size < 1:
            raise ValueError("reconcile_page_size must be >= 1")
        self._app = app
        self._wall_ns = wall_ns or time.time_ns
        self.reconcile_margin_s = float(reconcile_margin_s)
        self.write_timeout_ms = int(write_timeout_ms)
        self.write_attempts = int(write_attempts)
        self.reconcile_page_size = int(reconcile_page_size)
        self._started_at: float = app._monotonic()
        self._slots_lock = threading.Lock()
        self._slots: dict[tuple[str, str, str], _ContextSlot] = {}
        self._scans_lock = threading.Lock()
        self._scans: dict[tuple[str, str, str, str], _NoTimeScan] = {}
        self._modes_lock = threading.Lock()
        self._frontier_modes: dict[tuple[str, str], str] = {}
        self._inflight_lock = threading.Lock()
        self._inflight_writes: set[concurrent.futures.Future[None]] = set()

    @property
    def _grace_s(self) -> float:
        return (self.write_attempts * self.write_timeout_ms) / 1000.0

    @property
    def _margin_ns(self) -> int:
        return int(round(self.reconcile_margin_s * NS))

    def _backend_clock(self) -> Callable[[], float]:
        return getattr(self._app.backend, "_monotonic", time.monotonic)

    def _recovery_story(self, chronicle: str, story: str) -> str:
        return context_id(chronicle, story)

    # Frontier cache and mode observation

    def frontier_mode(self, chronicle: str, story: str) -> str:
        """Observed ingest-window mode for one story: 'off', 'available', or 'not yet known'."""
        with self._modes_lock:
            mode = self._frontier_modes.get((chronicle, story))
        if mode == "mode_off":
            return "off"
        if mode == "available":
            return "available"
        return "not yet known"

    def overall_frontier_mode(self, stories: Iterable[tuple[str, str]] | None = None) -> str:
        """Observed ingest-window mode across selected stories (or all observed stories)."""
        with self._modes_lock:
            if stories is None:
                values = list(self._frontier_modes.values())
            else:
                values = [self._frontier_modes[k] for k in stories if k in self._frontier_modes]
        if any(v == "mode_off" for v in values):
            return "off"
        if any(v == "available" for v in values):
            return "available"
        return "not yet known"

    async def observe_frontier(
        self,
        chronicle: str,
        story: str,
        frontier: int,
        *,
        status: int = CL_SUCCESS,
        holding_back: Iterable[tuple[str, str]] = (),
        seen_at_ns: int | None = None,
    ) -> None:
        """Record an observed read reply's frontier and mode-off status without probing.

        A story's ingest-window mode becomes ``off`` only after a read returns
        ``CL_ERR_FRONTIER_UNAVAILABLE``. A replay returning another status with ``mode_off`` in
        ``holding_back`` may still classify that read, but does not flip story status to ``off``.
        """
        if status == CL_ERR_FRONTIER_UNAVAILABLE:
            with self._modes_lock:
                self._frontier_modes[(chronicle, story)] = "mode_off"
            return
        pairs = list(holding_back)
        if any(reason == "mode_off" for _, reason in pairs):
            return
        if status in (CL_SUCCESS, CL_ERR_PARTIAL_RESULT) and frontier > 0:
            with self._modes_lock:
                self._frontier_modes[(chronicle, story)] = "available"
            state = self._app.state
            if state is not None and state.writable:
                seen = max(0, self._wall_ns() if seen_at_ns is None else seen_at_ns)
                try:
                    await asyncio.to_thread(state.set_frontier, self._recovery_story(chronicle, story), frontier, seen)
                except (StateError, OSError) as exc:
                    if isinstance(exc, StateError):
                        detail = exc.verdict
                    else:
                        detail = getattr(exc, "strerror", None) or str(exc)
                    self._app._write_stderr(f"chronolog-mcp: frontier cache update failed: {detail}\n")

    async def refresh_frontier(
        self,
        chronicle: str,
        story: str,
        *,
        deadline: float | None = None,
        tool_deadline: float | None = None,
        tool_timeout_s: float | None = None,
        force: bool = False,
        hold_token: int | None = None,
    ) -> int:
        """Return the story's cached floor, refreshing via TailStory(FromTime(now), 1) if needed.

        The wait is bounded by ``tool_deadline`` (or ``tool_timeout_s`` / ``app.timeout_s``) while
        the backend keeps ownership of any started native tail call. On timeout, returns the
        cached floor (or 0) so open/remember never hang behind a slow frontier probe. The state reads
        and the cache write are bounded the same way. A write that takes longer goes on in its thread,
        and the frontier the tail reported is returned.
        """
        if tool_deadline is None:
            timeout_s = self._app.timeout_s if tool_timeout_s is None else tool_timeout_s
            tool_deadline = time.monotonic() + max(0.0, timeout_s)
        state = self._app.state
        story_key = self._recovery_story(chronicle, story)
        now_ns = max(0, self._wall_ns())
        cached: dict[str, int] | None = None
        if state is not None:
            try:
                cached = await _run_bounded_read(asyncio.to_thread(state.frontier, story_key), tool_deadline)
            except (StateError, asyncio.TimeoutError):
                cached = None
        should_refresh = force or cached is None or now_ns < cached["seen_at"] or (
            now_ns - cached["seen_at"] >= FRONTIER_REFRESH_NS
        )
        if not should_refresh:
            assert cached is not None
            return cached["value"]
        if deadline is None:
            remaining = max(0.0, tool_deadline - time.monotonic())
            deadline = self._backend_clock()() + remaining
        try:
            tail = await _run_bounded_read(
                self._app.backend.tail(
                    chronicle, story, Position.from_time(now_ns), 1, deadline=deadline, hold_token=hold_token,
                ),
                tool_deadline,
            )
        except asyncio.TimeoutError:
            return 0 if cached is None else cached["value"]
        except BackendUnbound as exc:
            if exc.permanent:
                raise
            return 0 if cached is None else cached["value"]
        try:
            await _run_bounded_read(
                self.observe_frontier(
                    chronicle, story, tail.frontier,
                    status=tail.status, holding_back=tail.holding_back, seen_at_ns=now_ns,
                ),
                tool_deadline,
            )
            if state is not None:
                updated = await _run_bounded_read(asyncio.to_thread(state.frontier, story_key), tool_deadline)
                if updated is not None:
                    return updated["value"]
        except (StateError, asyncio.TimeoutError):
            pass
        if tail.status == CL_SUCCESS and tail.frontier > 0:
            return max(tail.frontier, 0 if cached is None else cached["value"])
        return 0 if cached is None else cached["value"]

    # Per-(agent, chronicle, story) slot and in-flight write tracking

    async def _acquire_slot(
        self,
        slot_key: tuple[str, str, str],
        op: str,
        op_digest: str | None,
        deadline: float,
        *,
        is_write: bool = True,
    ) -> tuple[_ContextSlot | None, str | None, bool]:
        """Acquire the per-(agent, chronicle, story) slot up to ``deadline``.

        Returns ``(slot, None, False)`` on success, ``(None, blocker_op, True)`` on an immediate
        digest conflict with the in-flight op of the same id, or ``(None, blocker_op, False)`` on
        timeout.
        """
        while True:
            with self._slots_lock:
                current = self._slots.get(slot_key)
                if current is None:
                    slot = _ContextSlot(op, op_digest, is_write=is_write)
                    self._slots[slot_key] = slot
                    return slot, None, False
                blocker_op = current.op
                blocker_digest = current.digest
                fut = current.done
            if (op == blocker_op and op_digest is not None
                    and blocker_digest is not None and op_digest != blocker_digest):
                return None, blocker_op, True
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return None, blocker_op, False
            try:
                await asyncio.wait_for(_await_cfuture(fut), timeout=remaining)
            except asyncio.TimeoutError:
                return None, blocker_op, False

    def _drop_slot(self, slot_key: tuple[str, str, str], slot: _ContextSlot) -> None:
        """Remove ``slot`` from the active slot map without waking waiters yet.

        Lock order: ``State._mutex`` -> ``_slots_lock`` (leaf lock, no I/O). Called as
        ``after_commit`` inside Step 3's ``record_outcome`` so committing an outcome and
        relinquishing slot ownership are observed atomically by ``operations_with``.
        """
        with self._slots_lock:
            if self._slots.get(slot_key) is slot:
                del self._slots[slot_key]

    def _release_slot(self, slot_key: tuple[str, str, str], slot: _ContextSlot) -> None:
        self._drop_slot(slot_key, slot)
        if not slot.done.done():
            slot.done.set_result(None)

    def _finish_inflight_write(
        self,
        slot_key: tuple[str, str, str],
        slot: _ContextSlot,
        done_cfut: concurrent.futures.Future[None],
    ) -> None:
        self._release_slot(slot_key, slot)
        with self._inflight_lock:
            self._inflight_writes.discard(done_cfut)
        if not done_cfut.done():
            done_cfut.set_result(None)

    def _clear_scan(self, agent: str, chronicle: str, story: str, op: str) -> None:
        with self._scans_lock:
            self._scans.pop((agent, chronicle, story, op), None)

    async def drain(self, deadline: float) -> None:
        """Wait up to ``deadline`` (time.monotonic) for shielded write Step-3 completions."""
        while True:
            with self._inflight_lock:
                pending = list(self._inflight_writes)
            if not pending:
                return
            for fut in pending:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    return
                try:
                    await asyncio.wait_for(_await_cfuture(fut), timeout=remaining)
                except (asyncio.TimeoutError, Exception):
                    return

    # Result builders

    def _remember_json(
        self,
        verdict: str,
        answer_complete: bool,
        operation_id: str,
        stored: str,
        outcome: str,
        receipt: dict[str, Any] | None,
        *,
        message: str = "",
        blocking_operation_id: str | None = None,
        permanently_unknown: bool = False,
    ) -> str:
        payload = result(
            verdict,
            answer_complete,
            operation_id=operation_id,
            stored=stored,
            outcome=outcome,
            receipt=receipt,
            # A receipt can also name an event that no keeper has acknowledged.
            original_ack_received=outcome in ("DURABLE", "RAM_ONLY_MAY_VANISH"),
            blocking_operation_id=blocking_operation_id,
            permanently_unknown=permanently_unknown,
        )
        if message:
            payload["message"] = message
        return finalize_result(payload, self._app.max_json_bytes)

    def _recorded_json(self, operation_id: str, story: str, recorded: dict[str, Any]) -> str:
        """The answer to a retry: what the state file has for the operation. Nothing is sent."""
        outcome = recorded["outcome"]
        if outcome == "durable":
            return self._remember_json(
                "durable", True, operation_id, "durable", "DURABLE", _receipt(story, recorded),
            )
        if outcome == "ram_only_may_vanish":
            return self._remember_json(
                "ram_only_may_vanish", True, operation_id, "ram_only_may_vanish", "RAM_ONLY_MAY_VANISH",
                _receipt(story, recorded),
            )
        if outcome == "landed":
            # A read proves only that at least one keeper held the event, never durable
            # replication; a retry must never promote LANDED to stored="durable".
            return self._remember_json(
                "landed", True, operation_id, "ram_only_may_vanish", "LANDED", _event_id(story, recorded),
            )
        if outcome == "rejected":
            return self._remember_json("rejected", True, operation_id, "rejected", "REJECTED", None)
        if outcome == "absent":
            return self._remember_json(
                "absent; pass resend_after_absent=true to send again",
                True, operation_id, "rejected", "ABSENT", None,
                message="operation was proved absent; pass resend_after_absent=true to send again",
            )
        return self._remember_json(
            "unknown; call context_reconcile", False, operation_id, "unknown", "UNKNOWN", _event_id(story, recorded),
            permanently_unknown=(outcome == "permanently_unknown"),
        )

    async def _refused_json(
        self, state: Any, agent: str, chronicle: str, story: str, memory: Memory, resend_after_absent: bool,
        refusal: EnvelopeError,
    ) -> str:
        """The answer for a memory that breaks a limit. Nothing is sent and nothing is recorded.

        3.10.0 accepted some of these values. If it recorded this operation, "rejected" would be wrong for
        a record that is stored, so a retry gets the recorded outcome. Only a new write is refused.
        """
        try:
            recorded = await asyncio.to_thread(
                state.operation, agent, self._recovery_story(chronicle, story), memory.op)
        except StateError as exc:
            return self._remember_json(
                exc.verdict, True, memory.op, "rejected", "REJECTED", None, message=exc.verdict,
            )
        if recorded is not None and recorded["digest"] == digest_v1(memory):
            if recorded["outcome"] != "absent" or not resend_after_absent:
                return self._recorded_json(memory.op, story, recorded)
        verdict = "invalid_argument" if isinstance(refusal, AttributeMismatch) else "rejected"
        return self._remember_json(verdict, True, memory.op, "rejected", "REJECTED", None, message=str(refusal))

    def _reconcile_json(
        self,
        verdict: str,
        answer_complete: bool,
        has_more: bool,
        operations: list[dict[str, Any]],
        holding_back: list[dict[str, str | None]],
        unresolved: list[str],
        permanently_unknown: list[str],
        reads_used: int,
        *,
        message: str = "",
        blocking_operation_id: str | None = None,
    ) -> str:
        payload = result(
            verdict,
            answer_complete,
            has_more,
            None,
            operations=operations,
            holding_back=holding_back,
            unresolved_operation_ids=unresolved,
            permanently_unknown_operation_ids=permanently_unknown,
            reads_used=reads_used,
            blocking_operation_id=blocking_operation_id,
        )
        if message:
            payload["message"] = message
        return finalize_result(payload, self._app.max_json_bytes)

    def _lookup_writable_session(self, session_handle: str) -> tuple[Any | None, str | None, str | None]:
        """Return ``(session, None, None)`` or ``(None, verdict, message)``."""
        with self._app._lock:
            session = self._app._sessions.get(session_handle)
            if session is None or session.closed or session.release_attempted:
                return None, "invalid_argument", f"unknown session_handle {session_handle!r}"
            if session.access != "read_write":
                text = "session is read_only; open it with access=read_write to write"
                return None, text, text
            session.last_used = self._app._monotonic()
            return session, None, None

    # context_remember

    async def context_remember(
        self,
        session_handle: str,
        operation_id: str,
        content: str | dict[str, Any],
        content_type: str | None = None,
        attributes: dict[str, Any] | None = None,
        kind: str | None = None,
        links: list[dict[str, Any]] | None = None,
        durability: str = "durable",
        trace_id: str | None = None,
        span_id: str | None = None,
        resend_after_absent: bool = False,
    ) -> str:
        """Store one memory with two-point state fsync and per-(agent, story) serialization.

        Every limit on the memory is checked before the state file records the operation. The receipt is
        the event id, and an unknown outcome has it too when the backend returned the event's identity.
        """
        op_str = operation_id if isinstance(operation_id, str) else ""
        try:
            await self._app._connect()
        except BackendUnbound as exc:
            return self._remember_json("unbound", True, op_str, "rejected", "REJECTED", None, message=str(exc))

        session, err_verdict, err_msg = self._lookup_writable_session(session_handle)
        if session is None:
            assert err_verdict is not None and err_msg is not None
            return self._remember_json(err_verdict, True, op_str, "rejected", "REJECTED", None, message=err_msg)

        state = self._app.state
        if state is None or not state.writable or not self._app.identity:
            text = (
                state.verdict if state is not None and state.verdict
                else self._app.state_error or "state is read-only"
            )
            return self._remember_json(text, True, op_str, "rejected", "REJECTED", None, message=text)

        if not isinstance(operation_id, str) or not operation_id:
            return self._remember_json(
                "invalid_argument", True, op_str, "rejected", "REJECTED", None,
                message="operation_id must be a non-empty string",
            )
        if not isinstance(durability, str) or durability not in DURABILITIES:
            return self._remember_json(
                "invalid_argument", True, operation_id, "rejected", "REJECTED", None,
                message="durability must be durable or accepted",
            )
        if not isinstance(resend_after_absent, bool):
            return self._remember_json(
                "invalid_argument", True, operation_id, "rejected", "REJECTED", None,
                message="resend_after_absent must be a bool",
            )
        if trace_id is not None and not isinstance(trace_id, str):
            return self._remember_json(
                "invalid_argument", True, operation_id, "rejected", "REJECTED", None,
                message="trace_id must be a string",
            )
        if span_id is not None and not isinstance(span_id, str):
            return self._remember_json(
                "invalid_argument", True, operation_id, "rejected", "REJECTED", None,
                message="span_id must be a string",
            )
        try:
            raw_content, media_type = _parse_content(content, content_type)
            memory = Memory(
                op=operation_id,
                kind=kind,
                actor=_actor_for(self._app.identity, session.agent),
                content_type=media_type,
                content=raw_content,
                attributes={} if attributes is None else attributes,
                links=[] if links is None else links,
                trace_id="" if trace_id is None else trace_id,
                span_id="" if span_id is None else span_id,
                chronicle=session.chronicle,
            )
        except ValueError as exc:
            return self._remember_json(
                "rejected", True, operation_id, "rejected", "REJECTED", None, message=str(exc),
            )
        try:
            encoded_record, fields = encode(memory)
            op_digest = digest(memory)
        except EnvelopeError as exc:
            return await self._refused_json(
                state, session.agent, session.chronicle, session.story, memory, resend_after_absent, exc,
            )

        timeout_s = self._app.timeout_s
        tool_deadline = time.monotonic() + timeout_s
        backend_clock = self._backend_clock()
        backend_deadline = backend_clock() + timeout_s
        agent, chronicle, story = session.agent, session.chronicle, session.story
        story_key = self._recovery_story(chronicle, story)
        slot_key = (agent, chronicle, story)

        slot, blocker_op, conflict = await self._acquire_slot(slot_key, operation_id, op_digest, tool_deadline)
        if conflict:
            return self._remember_json(
                "rejected", True, operation_id, "rejected", "REJECTED", None,
                message="operation_id reused with other content",
                blocking_operation_id=blocker_op,
            )
        if slot is None:
            if blocker_op == operation_id:
                return self._remember_json(
                    f"unknown; blocked behind {blocker_op}; call context_reconcile",
                    False, operation_id, "unknown", "UNKNOWN", None,
                    message=f"operation {blocker_op} is already in flight",
                    blocking_operation_id=blocker_op,
                )
            return self._remember_json(
                f"rejected; blocked behind {blocker_op}",
                True, operation_id, "rejected", "REJECTED", None,
                message=f"another operation is in flight: blocked behind {blocker_op}",
                blocking_operation_id=blocker_op,
            )

        slot_transferred = False
        try:
            # Re-verify session and state after acquiring the per-context slot.
            live_session, err_v, err_m = self._lookup_writable_session(session_handle)
            if live_session is None:
                assert err_v is not None and err_m is not None
                return self._remember_json(err_v, True, operation_id, "rejected", "REJECTED", None, message=err_m)
            state = self._app.state
            if state is None or not state.writable:
                text = (
                    state.verdict if state is not None and state.verdict
                    else "state is closed"
                )
                return self._remember_json(text, True, operation_id, "rejected", "REJECTED", None, message=text)

            # Step 1: check existing recorded operation.
            try:
                existing, foreign = await asyncio.to_thread(
                    lambda: (state.operation(agent, story_key, operation_id),
                             state.foreign_operation(agent, story_key, operation_id)))
            except StateError as exc:
                return self._remember_json(
                    exc.verdict, True, operation_id, "rejected", "REJECTED", None, message=exc.verdict,
                )
            if existing is None and foreign:
                # Its outcome says nothing about this deployment, and a write under the same id
                # would make the id name two events. Nothing is written.
                return self._remember_json(
                    "conflict", True, operation_id, "rejected", "REJECTED", None, message=FOREIGN_OPERATION,
                )

            is_resend = False
            old_digest = None
            if existing is not None:
                if existing["digest"] != op_digest:
                    old_digest = digest_v1(memory)
                    if existing["digest"] != old_digest:
                        return self._remember_json(
                            "rejected", True, operation_id, "rejected", "REJECTED", None,
                            message="operation_id reused with other content",
                        )
                if existing["outcome"] != "absent" or not resend_after_absent:
                    return self._recorded_json(operation_id, story, existing)
                is_resend = True
                self._clear_scan(agent, chronicle, story, operation_id)

            # Refresh frontier cache if stale (> 60 s) before Step 2.
            rem = tool_deadline - time.monotonic()
            if rem <= 0:
                return self._remember_json(
                    "timeout", True, operation_id, "rejected", "REJECTED", None,
                    message=describe(CL_ERR_DEADLINE_EXCEEDED),
                )
            refresh_budget = min(0.5, rem * 0.25)
            refresh_tool_deadline = min(tool_deadline, time.monotonic() + refresh_budget)
            refresh_deadline = min(backend_deadline, backend_clock() + refresh_budget)
            try:
                floor = await self.refresh_frontier(
                    chronicle, story,
                    deadline=refresh_deadline,
                    tool_deadline=refresh_tool_deadline,
                    force=False,
                    hold_token=live_session.hold_token,
                )
            except BackendUnbound as exc:
                return self._remember_json(
                    "unbound", True, operation_id, "rejected", "REJECTED", None, message=str(exc),
                )

            rem = tool_deadline - time.monotonic()
            if rem <= 0:
                return self._remember_json(
                    "timeout", True, operation_id, "rejected", "REJECTED", None,
                    message=describe(CL_ERR_DEADLINE_EXCEEDED),
                )

            live_session, err_v, err_m = self._lookup_writable_session(session_handle)
            if live_session is None:
                assert err_v is not None and err_m is not None
                return self._remember_json(err_v, True, operation_id, "rejected", "REJECTED", None, message=err_m)

            # Step 2: write op as unknown with no time and with floor, fsync.
            try:
                await asyncio.to_thread(
                    state.record_unknown, agent, story_key, operation_id, op_digest, floor, is_resend, old_digest,
                )
            except StateError as exc:
                return self._remember_json(
                    exc.verdict, True, operation_id, "rejected", "REJECTED", None, message=exc.verdict,
                )
            except OSError as exc:
                # Check whether os.replace already committed before a directory fsync failure.
                committed = False
                try:
                    after = await asyncio.to_thread(state.operation, agent, story_key, operation_id)
                    committed = after is not None and after["outcome"] == "unknown"
                except StateError:
                    committed = False
                detail = exc.strerror or str(exc)
                if committed:
                    return self._remember_json(
                        "error", False, operation_id, "unknown", "UNKNOWN", None,
                        message=f"state directory fsync failed after recording unknown: {detail}",
                    )
                return self._remember_json(
                    "error", True, operation_id, "rejected", "REJECTED", None,
                    message=f"state file write failed before send: {detail}",
                )

            # Re-verify session did not begin closing while Step 2 fsynced.
            live_session, err_v, err_m = self._lookup_writable_session(session_handle)
            if live_session is None:
                assert err_v is not None and err_m is not None
                await self._record_step3_best_effort(
                    state, agent, story_key, operation_id, "rejected",
                    after_commit=lambda: self._drop_slot(slot_key, slot),
                )
                return self._remember_json(err_v, True, operation_id, "rejected", "REJECTED", None, message=err_m)

            # Transfer slot ownership to the shielded write + Step 3 task so neither tool timeout
            # nor caller cancellation can strand the slot or skip Step 3 after backend.write returns.
            # backend_done resolves as soon as backend.write returns; step3_done resolves after
            # Step 3 fsyncs. Only the network data call is bounded by wait_for so a completed write
            # never turns into a spurious timeout during Step 3's local fsync.
            backend_done: concurrent.futures.Future[None] = concurrent.futures.Future()
            step3_done: concurrent.futures.Future[str] = concurrent.futures.Future()
            done_cfut: concurrent.futures.Future[None] = concurrent.futures.Future()
            with self._inflight_lock:
                self._inflight_writes.add(done_cfut)
            try:
                write_task = asyncio.create_task(
                    self._drive_write_and_step3(
                        state=state,
                        agent=agent,
                        chronicle=chronicle,
                        story=story,
                        story_key=story_key,
                        operation_id=operation_id,
                        encoded_record=encoded_record,
                        fields=fields,
                        durability=durability,
                        backend_deadline=backend_deadline,
                        hold_token=live_session.hold_token,
                        slot_key=slot_key,
                        slot=slot,
                        backend_done=backend_done,
                        step3_done=step3_done,
                        done_cfut=done_cfut,
                    )
                )
            except BaseException:
                self._finish_inflight_write(slot_key, slot, done_cfut)
                raise

            slot_transferred = True

            def _cleanup_done(task: asyncio.Task[str]) -> None:
                exc = None if task.cancelled() else task.exception()
                if not backend_done.done():
                    backend_done.set_result(None)
                if not step3_done.done():
                    if exc is not None:
                        step3_done.set_exception(exc)
                    else:
                        step3_done.set_result(self._remember_json(
                            "unknown; call context_reconcile", False, operation_id, "unknown", "UNKNOWN", None,
                            message="write task ended before reporting Step 3 outcome",
                        ))
                if not done_cfut.done():
                    self._finish_inflight_write(slot_key, slot, done_cfut)

            write_task.add_done_callback(_cleanup_done)
            rem = max(0.0, tool_deadline - time.monotonic())
            try:
                await asyncio.wait_for(_await_cfuture(backend_done), timeout=rem)
            except asyncio.TimeoutError:
                # A write already dispatched when time runs out is reported unknown, never
                # as an error that hides it. write_task owns finishing Step 3 and releasing slot.
                return self._remember_json(
                    "unknown; call context_reconcile",
                    False,
                    operation_id,
                    "unknown",
                    "UNKNOWN",
                    None,
                    message="write still in flight when tool timeout expired; call context_reconcile",
                )
            return await _await_cfuture(step3_done)
        finally:
            if not slot_transferred:
                self._release_slot(slot_key, slot)

    async def _record_step3_best_effort(
        self,
        state: Any,
        agent: str,
        story_key: str,
        operation_id: str,
        outcome: str,
        *,
        after_commit: Callable[[], None] | None = None,
    ) -> None:
        try:
            await asyncio.to_thread(
                state.record_outcome, agent, story_key, operation_id, outcome, after_commit=after_commit,
            )
        except (StateError, OSError):
            pass

    async def _drive_write_and_step3(
        self,
        *,
        state: Any,
        agent: str,
        chronicle: str,
        story: str,
        story_key: str,
        operation_id: str,
        encoded_record: str,
        fields: Fields,
        durability: str,
        backend_deadline: float,
        hold_token: int,
        slot_key: tuple[str, str, str],
        slot: _ContextSlot,
        backend_done: concurrent.futures.Future[None],
        step3_done: concurrent.futures.Future[str],
        done_cfut: concurrent.futures.Future[None],
    ) -> str:
        response: str | None = None
        try:
            try:
                wres = await self._app.backend.write(
                    chronicle,
                    story,
                    encoded_record,
                    durability=durability,
                    timeout_ms=self.write_timeout_ms,
                    attempts=self.write_attempts,
                    deadline=backend_deadline,
                    hold_token=hold_token,
                    fields=fields,
                )
            except BackendUnbound as exc:
                if not backend_done.done():
                    backend_done.set_result(None)
                # Backend._dispatch_handle raises BackendUnbound before calling _native_write.
                await self._record_step3_best_effort(
                    state, agent, story_key, operation_id, "rejected",
                    after_commit=lambda: self._drop_slot(slot_key, slot),
                )
                response = self._remember_json(
                    "unbound", True, operation_id, "rejected", "REJECTED", None, message=str(exc),
                )
                return response
            except Exception as exc:
                if not backend_done.done():
                    backend_done.set_result(None)
                response = self._remember_json(
                    "unknown; call context_reconcile", False, operation_id, "unknown", "UNKNOWN", None,
                    message=str(exc),
                )
                return response

            if not backend_done.done():
                backend_done.set_result(None)

            status = wres.status
            # The event's identity as the state file keeps it. A client id of 0 means the backend has none.
            written: dict[str, int | None] = {"time": None, "client_id": None, "index": None}
            if status == CL_SUCCESS or (status == CL_ERR_DURABILITY_UNKNOWN and wres.event_time > 0):
                written["time"] = wres.event_time
                if wres.client_id > 0:
                    written["client_id"], written["index"] = wres.client_id, wres.index
            if status == CL_SUCCESS:
                target_outcome = "durable" if durability == "durable" else "ram_only_may_vanish"
            elif status in (CL_ERR_DURABILITY_UNKNOWN, CL_ERR_OUTCOME_UNCONFIRMED):
                target_outcome = "unknown"
            else:
                target_outcome = "rejected"

            # Step 3: update state file and fsync BEFORE returning durable/accepted/unknown/rejected.
            try:
                await asyncio.to_thread(
                    state.record_outcome, agent, story_key, operation_id, target_outcome, **written,
                    after_commit=lambda: self._drop_slot(slot_key, slot),
                )
            except (StateError, OSError) as exc:
                detail = exc.verdict if isinstance(exc, StateError) else (exc.strerror or str(exc))
                response = self._remember_json(
                    "unknown; call context_reconcile", False, operation_id, "unknown", "UNKNOWN",
                    _event_id(story, written),
                    message=f"state file update failed after write ({describe(status)}): {detail}",
                )
                return response

            if status == CL_SUCCESS:
                receipt = _receipt(story, written)
                if durability == "durable":
                    response = self._remember_json("durable", True, operation_id, "durable", "DURABLE", receipt)
                else:
                    response = self._remember_json(
                        "ram_only_may_vanish", True, operation_id,
                        "ram_only_may_vanish", "RAM_ONLY_MAY_VANISH", receipt,
                    )
            elif status in (CL_ERR_DURABILITY_UNKNOWN, CL_ERR_OUTCOME_UNCONFIRMED):
                response = self._remember_json(
                    "unknown; call context_reconcile", False, operation_id, "unknown", "UNKNOWN",
                    _event_id(story, written),
                    message=describe(status),
                )
            else:
                response = self._remember_json(
                    verdict_of(status), True, operation_id, "rejected", "REJECTED", None,
                    message=describe(status),
                )
            return response
        finally:
            if not backend_done.done():
                backend_done.set_result(None)
            if response is not None and not step3_done.done():
                step3_done.set_result(response)
            self._finish_inflight_write(slot_key, slot, done_cfut)

    # context_reconcile

    async def context_reconcile(
        self,
        session_handle: str,
        operation_ids: list[str] | None = None,
        max_read_calls: int = DEFAULT_MAX_READ_CALLS,
    ) -> str:
        """Resolve unknown writes to LANDED, ABSENT, or UNKNOWN."""
        try:
            max_reads = bound(max_read_calls, 1, MAX_READ_CALLS, "max_read_calls")
        except ValueError as exc:
            return self._reconcile_json("invalid_argument", True, False, [], [], [], [], 0, message=str(exc))

        explicit_ids: list[str] | None = None
        if operation_ids is not None:
            if not isinstance(operation_ids, list):
                return self._reconcile_json(
                    "invalid_argument", True, False, [], [], [], [], 0,
                    message="operation_ids must be a list of strings",
                )
            deduped: list[str] = []
            seen_ids: set[str] = set()
            for item in operation_ids:
                if not isinstance(item, str) or not item:
                    return self._reconcile_json(
                        "invalid_argument", True, False, [], [], [], [], 0,
                        message="each operation_id must be a non-empty string",
                    )
                if item not in seen_ids:
                    seen_ids.add(item)
                    deduped.append(item)
            explicit_ids = deduped if deduped else None

        try:
            await self._app._connect()
        except BackendUnbound as exc:
            return self._reconcile_json("unbound", True, False, [], [], [], [], 0, message=str(exc))

        session, err_verdict, err_msg = self._lookup_writable_session(session_handle)
        if session is None:
            assert err_verdict is not None and err_msg is not None
            return self._reconcile_json(err_verdict, True, False, [], [], [], [], 0, message=err_msg)

        state = self._app.state
        if state is None or not state.writable:
            text = (
                state.verdict if state is not None and state.verdict
                else self._app.state_error or "state is read-only"
            )
            return self._reconcile_json(text, True, False, [], [], [], [], 0, message=text)

        timeout_s = self._app.timeout_s
        tool_deadline = time.monotonic() + timeout_s
        backend_clock = self._backend_clock()
        backend_deadline = backend_clock() + timeout_s
        agent, chronicle, story = session.agent, session.chronicle, session.story
        story_key = self._recovery_story(chronicle, story)
        slot_key = (agent, chronicle, story)

        slot, blocker_op, _ = await self._acquire_slot(
            slot_key, "<reconcile>", None, tool_deadline, is_write=False,
        )
        if slot is None:
            assert blocker_op is not None

            def _read_holder() -> tuple[str, bool] | None:
                with self._slots_lock:
                    current = self._slots.get(slot_key)
                    if current is None:
                        return None
                    return current.op, current.is_write

            # The same deployment-aware view as the reconcile below: an id recorded only under
            # another deployment key is reported as such, not as blocked.
            state_ok = True
            try:
                all_ops, foreign_ids, active = await asyncio.to_thread(
                    state.operations_view, agent, story_key, explicit_ids or (), _read_holder)
            except StateError:
                state_ok = False
                all_ops = []
                foreign_ids = set()
                active = _read_holder()

            unresolved_ids, perm_ids = split_unresolved(all_ops)
            target_ids = explicit_ids if explicit_ids is not None else unresolved_ids + perm_ids

            if active is not None:
                holder_op, holder_is_write = active
                recorded = {
                    item["op"]: item["outcome"]
                    for item in all_ops
                    if not (holder_is_write and item["op"] == holder_op)
                }
                reports = [
                    _recorded_report(oid, recorded.get(oid, "unknown"))
                    or _op_report(
                        oid, "UNKNOWN", absence_provable=False,
                        reason=FOREIGN_OPERATION if oid in foreign_ids else f"blocked behind {holder_op}",
                        permanently_unknown=oid in perm_ids,
                    )
                    for oid in target_ids
                ]
                _add_recorded_ids(reports, all_ops, chronicle, story)
                return self._reconcile_json(
                    f"unknown; blocked behind {holder_op}",
                    False,
                    False,
                    reports,
                    [],
                    unresolved_ids,
                    perm_ids,
                    0,
                    message=(
                        f"write operation {holder_op} is still in flight"
                        if holder_is_write
                        else "another reconcile is still in flight"
                    ),
                    blocking_operation_id=holder_op,
                )

            recorded = {item["op"]: item["outcome"] for item in all_ops}
            unknown_reason = f"timed out waiting behind {blocker_op}; call context_reconcile again"
            reports = [
                _recorded_report(oid, recorded.get(oid, "unknown"))
                or _op_report(
                    oid, "UNKNOWN", absence_provable=False,
                    reason=FOREIGN_OPERATION if oid in foreign_ids else unknown_reason,
                    permanently_unknown=oid in perm_ids,
                )
                for oid in target_ids
            ]
            _add_recorded_ids(reports, all_ops, chronicle, story)
            has_unknown = any(item["outcome"] == "UNKNOWN" for item in reports)
            if state_ok and not has_unknown:
                return self._reconcile_json(
                    "reconciled",
                    True,
                    False,
                    reports,
                    [],
                    unresolved_ids,
                    perm_ids,
                    0,
                )
            return self._reconcile_json(
                "incomplete; unresolved operations remain",
                False,
                False,
                reports,
                [],
                unresolved_ids,
                perm_ids,
                0,
                message=unknown_reason,
            )

        try:
            live_session, err_v, err_m = self._lookup_writable_session(session_handle)
            if live_session is None:
                assert err_v is not None and err_m is not None
                return self._reconcile_json(err_v, True, False, [], [], [], [], 0, message=err_m)
            state = self._app.state
            if state is None or not state.writable:
                text = state.verdict if state is not None and state.verdict else "state is closed"
                return self._reconcile_json(text, True, False, [], [], [], [], 0, message=text)

            try:
                all_ops, foreign_ids, _ = await asyncio.to_thread(
                    state.operations_view, agent, story_key, explicit_ids or ())
            except StateError as exc:
                return self._reconcile_json(exc.verdict, True, False, [], [], [], [], 0, message=exc.verdict)

            # The reply describes this one view plus what this call records. The slot keeps other calls
            # for this context from changing it. Reading the state again for the id lists could show a
            # sync that recovered after a report was made.
            by_op = {item["op"]: item for item in all_ops}
            if explicit_ids is not None:
                target_ids = explicit_ids
            else:
                with self._scans_lock:
                    pending_replay = {
                        op_id
                        for (a, c, s, op_id), sc in self._scans.items()
                        if a == agent and c == chronicle and s == story and sc.pending_replay_fallback
                    }
                unresolved_items = [item for item in all_ops if item["outcome"] in _UNRESOLVED]
                unresolved_items.sort(
                    key=lambda item: (
                        0 if item["op"] in pending_replay else (1 if item["outcome"] == "unknown" else 2)
                    )
                )
                target_ids = [item["op"] for item in unresolved_items]

            pending_digests = {
                oid: by_op[oid]["digest"]
                for oid in target_ids
                if oid in by_op and by_op[oid]["outcome"] in _UNRESOLVED and not by_op[oid].get("unconfirmed")
            }
            found_events: dict[str, Event] = {}
            op_reports: list[dict[str, Any]] = []
            holding_back: list[dict[str, str | None]] = []
            holding_seen: set[tuple[str | None, str | None]] = set()
            reads_used = 0
            hit_read_limit = False

            try:
                for op_id in target_ids:
                    rec = by_op.get(op_id)
                    if rec is None:
                        op_reports.append(_op_report(
                            op_id, "UNKNOWN", absence_provable=False,
                            reason=(FOREIGN_OPERATION if op_id in foreign_ids
                                    else "operation_id never recorded in state file"),
                        ))
                        continue
                    if rec.get("unconfirmed"):
                        # The op has a final outcome that is not synced yet. Only a sync can publish
                        # it; a read here could only try to overwrite it.
                        op_reports.append(_op_report(
                            op_id, "UNKNOWN", absence_provable=False,
                            reason="recorded outcome is not synced to the state file yet; "
                                   "call context_reconcile again",
                        ))
                        continue
                    recorded_report = _recorded_report(op_id, rec["outcome"])
                    if recorded_report is not None:
                        op_reports.append(recorded_report)
                        continue

                    # Already observed while scanning an earlier op in this same reconcile call.
                    if op_id in found_events:
                        ev = found_events[op_id]
                        report = await self._persist_landed(state, agent, chronicle, story, story_key, rec, ev)
                        op_reports.append(report)
                        continue

                    if rec["time"] is not None:
                        report, reads_used, capped = await self._reconcile_timed(
                            state=state,
                            agent=agent,
                            chronicle=chronicle,
                            story=story,
                            story_key=story_key,
                            hold_token=live_session.hold_token,
                            rec=rec,
                            reads_used=reads_used,
                            max_reads=max_reads,
                            tool_deadline=tool_deadline,
                            backend_clock=backend_clock,
                            backend_deadline=backend_deadline,
                            holding_back=holding_back,
                            holding_seen=holding_seen,
                            pending_digests=pending_digests,
                            found_events=found_events,
                        )
                    else:
                        report, reads_used, capped = await self._reconcile_untimed(
                            state=state,
                            agent=agent,
                            chronicle=chronicle,
                            story=story,
                            story_key=story_key,
                            hold_token=live_session.hold_token,
                            rec=rec,
                            reads_used=reads_used,
                            max_reads=max_reads,
                            tool_deadline=tool_deadline,
                            backend_clock=backend_clock,
                            backend_deadline=backend_deadline,
                            holding_back=holding_back,
                            holding_seen=holding_seen,
                            pending_digests=pending_digests,
                            found_events=found_events,
                        )
                    if capped:
                        hit_read_limit = True
                    op_reports.append(report)
            except BackendUnbound as exc:
                unresolved_ids, perm_ids = split_unresolved(all_ops)
                _add_recorded_ids(op_reports, all_ops, chronicle, story)
                return self._reconcile_json(
                    "unbound", False, False, op_reports, holding_back,
                    unresolved_ids, perm_ids, reads_used, message=str(exc),
                )

            unresolved_ids, perm_ids = split_unresolved(all_ops)
            _add_recorded_ids(op_reports, all_ops, chronicle, story)
            answer_complete = all(item["outcome"] in ("LANDED", "ABSENT") for item in op_reports)
            has_more = hit_read_limit and any(item["outcome"] == "UNKNOWN" for item in op_reports)
            if answer_complete:
                verdict = "reconciled"
            elif has_more:
                verdict = "partial; max_read_calls reached, call context_reconcile again"
            else:
                verdict = "incomplete; unresolved operations remain"
            return self._reconcile_json(
                verdict,
                answer_complete,
                has_more,
                op_reports,
                holding_back,
                unresolved_ids,
                perm_ids,
                reads_used,
            )
        finally:
            self._release_slot(slot_key, slot)

    def _scan_events(
        self,
        events: Iterable[Event],
        target_op: str,
        target_digest: str,
        pending_digests: dict[str, str],
        found_events: dict[str, Event],
        chronicle: str,
    ) -> Event | None:
        matched: Event | None = None
        for ev in events:
            dec = decode(ev)
            if dec.opaque or dec.op is None:
                continue
            want = pending_digests.get(dec.op)
            if want is None or want not in _event_digests(dec, chronicle):
                continue
            found_events.setdefault(dec.op, ev)
            if dec.op == target_op and want == target_digest and matched is None:
                matched = ev
        return matched

    async def _persist_landed(
        self,
        state: Any,
        agent: str,
        chronicle: str,
        story: str,
        story_key: str,
        rec: dict[str, Any],
        ev: Event,
    ) -> dict[str, Any]:
        op_id = rec["op"]
        try:
            await asyncio.to_thread(
                state.record_outcome, agent, story_key, op_id, "landed", ev.time, ev.client_id, ev.index,
            )
        except (StateError, OSError) as exc:
            detail = exc.verdict if isinstance(exc, StateError) else (exc.strerror or str(exc))
            return _op_report(
                op_id, "UNKNOWN", absence_provable=False,
                reason=f"failed to persist landed outcome: {detail}",
            )
        rec["outcome"] = "landed"
        self._clear_scan(agent, chronicle, story, op_id)
        return _op_report(op_id, "LANDED", absence_provable=True, chronicle=chronicle, story=story,
                          event=ev)

    async def _persist_absent(
        self,
        state: Any,
        agent: str,
        chronicle: str,
        story: str,
        story_key: str,
        rec: dict[str, Any],
    ) -> dict[str, Any]:
        op_id = rec["op"]
        try:
            await asyncio.to_thread(
                state.record_outcome, agent, story_key, op_id, "absent",
                rec["time"], rec["client_id"], rec["index"],
            )
        except (StateError, OSError) as exc:
            detail = exc.verdict if isinstance(exc, StateError) else (exc.strerror or str(exc))
            return _op_report(
                op_id, "UNKNOWN", absence_provable=True,
                reason=f"failed to persist absent outcome: {detail}",
            )
        rec["outcome"] = "absent"
        self._clear_scan(agent, chronicle, story, op_id)
        return _op_report(op_id, "ABSENT", absence_provable=True)

    async def _persist_unknown_class(
        self,
        state: Any,
        agent: str,
        story_key: str,
        rec: dict[str, Any],
        target_outcome: str,
    ) -> tuple[bool, str | None]:
        """Persist 'permanently_unknown' or 'unknown' when the class changes. Returns (is_perm, err)."""
        if rec["outcome"] == target_outcome:
            return target_outcome == "permanently_unknown", None
        try:
            await asyncio.to_thread(
                state.record_outcome, agent, story_key, rec["op"], target_outcome,
                rec["time"], rec["client_id"], rec["index"],
            )
        except (StateError, OSError) as exc:
            detail = exc.verdict if isinstance(exc, StateError) else (exc.strerror or str(exc))
            return rec["outcome"] == "permanently_unknown", detail
        rec["outcome"] = target_outcome
        return target_outcome == "permanently_unknown", None

    async def _reconcile_timed(
        self,
        *,
        state: Any,
        agent: str,
        chronicle: str,
        story: str,
        story_key: str,
        hold_token: int,
        rec: dict[str, Any],
        reads_used: int,
        max_reads: int,
        tool_deadline: float,
        backend_clock: Callable[[], float],
        backend_deadline: float,
        holding_back: list[dict[str, str | None]],
        holding_seen: set[tuple[str | None, str | None]],
        pending_digests: dict[str, str],
        found_events: dict[str, Event],
    ) -> tuple[dict[str, Any], int, bool]:
        op_id = rec["op"]
        event_time = rec["time"]
        assert event_time is not None
        if event_time >= _U64_MAX:
            return _op_report(
                op_id, "UNKNOWN", absence_provable=False,
                permanently_unknown=(rec["outcome"] == "permanently_unknown"),
                reason="event timestamp is at uint64 maximum",
            ), reads_used, False
        if reads_used >= max_reads:
            return _op_report(
                op_id, "UNKNOWN", absence_provable=True,
                permanently_unknown=(rec["outcome"] == "permanently_unknown"),
                reason="max_read_calls reached",
            ), reads_used, True
        if time.monotonic() >= tool_deadline or backend_clock() >= backend_deadline:
            return _op_report(
                op_id, "UNKNOWN", absence_provable=True,
                permanently_unknown=(rec["outcome"] == "permanently_unknown"),
                reason=describe(CL_ERR_DEADLINE_EXCEEDED),
            ), reads_used, False

        try:
            rep = await _run_bounded_read(
                self._app.backend.replay(
                    chronicle, story, event_time, event_time + 1, deadline=backend_deadline, hold_token=hold_token,
                ),
                tool_deadline,
            )
        except asyncio.TimeoutError:
            reads_used += 1
            return _op_report(
                op_id, "UNKNOWN", absence_provable=True,
                permanently_unknown=(rec["outcome"] == "permanently_unknown"),
                reason=describe(CL_ERR_DEADLINE_EXCEEDED),
            ), reads_used, False
        reads_used += 1
        await self.observe_frontier(
            chronicle, story, rep.complete_through, status=rep.status, holding_back=rep.holding_back,
        )
        _merge_holding_back(holding_back, holding_seen, rep.holding_back)

        if rep.status in (CL_SUCCESS, CL_ERR_PARTIAL_RESULT):
            matched = self._scan_events(
                rep.events, op_id, rec["digest"], pending_digests, found_events, chronicle)
            if matched is not None:
                report = await self._persist_landed(state, agent, chronicle, story, story_key, rec, matched)
                return report, reads_used, False

        non_claim = _non_claim_pairs(rep.holding_back)
        if rep.status == CL_SUCCESS and rep.complete_through > event_time and not non_claim:
            report = await self._persist_absent(state, agent, chronicle, story, story_key, rec)
            return report, reads_used, False

        no_frontier = (
            rep.status == CL_ERR_FRONTIER_UNAVAILABLE
            or (rep.complete_through == 0 and any(r in _NO_FRONTIER_REASONS for _, r in rep.holding_back))
        )
        if no_frontier:
            is_perm, err = await self._persist_unknown_class(state, agent, story_key, rec, "permanently_unknown")
            reason = f"no frontier obtainable ({err})" if err else "no frontier obtainable"
            return _op_report(
                op_id, "UNKNOWN", absence_provable=False, permanently_unknown=is_perm, reason=reason,
            ), reads_used, False

        positive_frontier = (
            rep.complete_through > 0
            and not any(r in _NO_FRONTIER_REASONS for _, r in rep.holding_back)
        )
        if positive_frontier:
            # Same rule as the untimed mode-off fallback: a partial replay is not a pass that
            # can decide the op. Drop permanently_unknown and leave it unknown.
            if rec["outcome"] == "permanently_unknown":
                is_perm, err = await self._persist_unknown_class(
                    state, agent, story_key, rec, "unknown",
                )
                if err:
                    return _op_report(
                        op_id, "UNKNOWN", absence_provable=False, permanently_unknown=is_perm,
                        reason=f"failed to record unknown outcome: {err}",
                    ), reads_used, False
            if rep.status == CL_SUCCESS:
                return _op_report(
                    op_id, "UNKNOWN", absence_provable=True, permanently_unknown=False, reason=None,
                ), reads_used, False
            return _op_report(
                op_id, "UNKNOWN", absence_provable=False, permanently_unknown=False,
                reason=describe(rep.status),
            ), reads_used, False

        reason = None if rep.status == CL_SUCCESS else describe(rep.status)
        return _op_report(
            op_id, "UNKNOWN", absence_provable=True,
            permanently_unknown=(rec["outcome"] == "permanently_unknown"),
            reason=reason,
        ), reads_used, False

    async def _run_mode_off_replay_fallback(
        self,
        *,
        state: Any,
        agent: str,
        chronicle: str,
        story: str,
        story_key: str,
        hold_token: int,
        rec: dict[str, Any],
        scan: _NoTimeScan,
        reads_used: int,
        tool_deadline: float,
        backend_clock: Callable[[], float],
        backend_deadline: float,
        holding_back: list[dict[str, str | None]],
        holding_seen: set[tuple[str | None, str | None]],
        pending_digests: dict[str, str],
        found_events: dict[str, Event],
    ) -> tuple[dict[str, Any], int, bool]:
        """Run one ReplayStoryInfo(floor, u64_max) fallback when TailStory has no frontier."""
        op_id = rec["op"]
        if time.monotonic() >= tool_deadline or backend_clock() >= backend_deadline:
            return _op_report(
                op_id, "UNKNOWN", absence_provable=False,
                permanently_unknown=(rec["outcome"] == "permanently_unknown"),
                reason=describe(CL_ERR_DEADLINE_EXCEEDED),
            ), reads_used, False
        try:
            rep = await _run_bounded_read(
                self._app.backend.replay(
                    chronicle, story, scan.floor, _U64_MAX, deadline=backend_deadline, hold_token=hold_token,
                ),
                tool_deadline,
            )
        except asyncio.TimeoutError:
            reads_used += 1
            return _op_report(
                op_id, "UNKNOWN", absence_provable=False,
                permanently_unknown=(rec["outcome"] == "permanently_unknown"),
                reason=describe(CL_ERR_DEADLINE_EXCEEDED),
            ), reads_used, False
        reads_used += 1
        scan.pending_replay_fallback = False
        await self.observe_frontier(
            chronicle, story, rep.complete_through, status=rep.status, holding_back=rep.holding_back,
        )
        _merge_holding_back(holding_back, holding_seen, rep.holding_back)
        if rep.status in (CL_SUCCESS, CL_ERR_PARTIAL_RESULT):
            matched = self._scan_events(
                rep.events, op_id, scan.digest, pending_digests, found_events, chronicle)
            if matched is not None:
                report = await self._persist_landed(
                    state, agent, chronicle, story, story_key, rec, matched,
                )
                return report, reads_used, False
        positive_frontier = (
            rep.complete_through > 0
            and not any(r in _NO_FRONTIER_REASONS for _, r in rep.holding_back)
        )
        if positive_frontier:
            # A partial or otherwise unclean replay is not a pass that can decide the op.
            # Drop permanently_unknown and leave it unresolved until a clean pass does.
            if rec["outcome"] == "permanently_unknown":
                is_perm, err = await self._persist_unknown_class(
                    state, agent, story_key, rec, "unknown",
                )
                if err:
                    return _op_report(
                        op_id, "UNKNOWN", absence_provable=False, permanently_unknown=is_perm,
                        reason=f"failed to record unknown outcome: {err}",
                    ), reads_used, False
            if rep.status == CL_SUCCESS:
                return _op_report(
                    op_id, "UNKNOWN", absence_provable=True, permanently_unknown=False, reason=None,
                ), reads_used, False
            return _op_report(
                op_id, "UNKNOWN", absence_provable=False, permanently_unknown=False,
                reason=describe(rep.status),
            ), reads_used, False
        is_perm, err = await self._persist_unknown_class(state, agent, story_key, rec, "permanently_unknown")
        reason = f"no frontier obtainable ({err})" if err else "no frontier obtainable"
        return _op_report(
            op_id, "UNKNOWN", absence_provable=False, permanently_unknown=is_perm, reason=reason,
        ), reads_used, False

    async def _reconcile_untimed(
        self,
        *,
        state: Any,
        agent: str,
        chronicle: str,
        story: str,
        story_key: str,
        hold_token: int,
        rec: dict[str, Any],
        reads_used: int,
        max_reads: int,
        tool_deadline: float,
        backend_clock: Callable[[], float],
        backend_deadline: float,
        holding_back: list[dict[str, str | None]],
        holding_seen: set[tuple[str | None, str | None]],
        pending_digests: dict[str, str],
        found_events: dict[str, Event],
    ) -> tuple[dict[str, Any], int, bool]:
        op_id = rec["op"]
        floor = rec["floor"]
        op_digest = rec["digest"]
        scan_key = (agent, chronicle, story, op_id)

        with self._scans_lock:
            scan = self._scans.get(scan_key)
            if scan is None or scan.floor != floor or scan.digest != op_digest:
                scan = _NoTimeScan(floor=floor, digest=op_digest)
                self._scans[scan_key] = scan

        if reads_used >= max_reads:
            return _op_report(
                op_id, "UNKNOWN", absence_provable=scan.clean,
                permanently_unknown=(rec["outcome"] == "permanently_unknown"),
                reason="max_read_calls reached",
            ), reads_used, True

        if scan.pending_replay_fallback:
            return await self._run_mode_off_replay_fallback(
                state=state,
                agent=agent,
                chronicle=chronicle,
                story=story,
                story_key=story_key,
                hold_token=hold_token,
                rec=rec,
                scan=scan,
                reads_used=reads_used,
                tool_deadline=tool_deadline,
                backend_clock=backend_clock,
                backend_deadline=backend_deadline,
                holding_back=holding_back,
                holding_seen=holding_seen,
                pending_digests=pending_digests,
                found_events=found_events,
            )

        # Every stop below leaves the scan ready for the next call, which goes on from scan.pos.
        stopped = False
        provable = scan.clean
        last_reason: str | None = None
        while reads_used < max_reads:
            if time.monotonic() >= tool_deadline or backend_clock() >= backend_deadline:
                last_reason = describe(CL_ERR_DEADLINE_EXCEEDED)
                stopped = True
                break

            try:
                tail = await _run_bounded_read(
                    self._app.backend.tail(
                        chronicle, story, scan.pos, self.reconcile_page_size,
                        deadline=backend_deadline, hold_token=hold_token,
                    ),
                    tool_deadline,
                )
            except asyncio.TimeoutError:
                reads_used += 1
                last_reason = describe(CL_ERR_DEADLINE_EXCEEDED)
                stopped = True
                break
            reads_used += 1
            await self.observe_frontier(
                chronicle, story, tail.frontier, status=tail.status, holding_back=tail.holding_back,
            )
            _merge_holding_back(holding_back, holding_seen, tail.holding_back)

            no_frontier = (
                tail.status == CL_ERR_FRONTIER_UNAVAILABLE
                or (tail.frontier == 0 and any(r in _NO_FRONTIER_REASONS for _, r in tail.holding_back))
            )
            if no_frontier:
                # No frontier obtainable (mode off or no roster). Check replay once
                # so an event that already landed (or is archived) can still be reported LANDED.
                # If max_read_calls blocks the replay now, mark pending_replay_fallback so the next
                # call at the same budget (even max_read_calls=1) runs the replay directly.
                if reads_used >= max_reads:
                    scan.pending_replay_fallback = True
                    is_perm, _ = await self._persist_unknown_class(
                        state, agent, story_key, rec, "permanently_unknown",
                    )
                    return _op_report(
                        op_id, "UNKNOWN", absence_provable=False, permanently_unknown=is_perm,
                        reason="max_read_calls reached before replay fallback",
                    ), reads_used, True
                scan.pending_replay_fallback = True
                return await self._run_mode_off_replay_fallback(
                    state=state,
                    agent=agent,
                    chronicle=chronicle,
                    story=story,
                    story_key=story_key,
                    hold_token=hold_token,
                    rec=rec,
                    scan=scan,
                    reads_used=reads_used,
                    tool_deadline=tool_deadline,
                    backend_clock=backend_clock,
                    backend_deadline=backend_deadline,
                    holding_back=holding_back,
                    holding_seen=holding_seen,
                    pending_digests=pending_digests,
                    found_events=found_events,
                )

            if tail.status != CL_SUCCESS:
                last_reason = describe(tail.status)
                stopped = True
                break

            matched = self._scan_events(
                tail.events, op_id, op_digest, pending_digests, found_events, chronicle)
            if matched is not None:
                report = await self._persist_landed(state, agent, chronicle, story, story_key, rec, matched)
                return report, reads_used, False

            if tail.frontier > 0 and rec["outcome"] == "permanently_unknown":
                await self._persist_unknown_class(state, agent, story_key, rec, "unknown")

            page = scan.apply(tail, self._margin_ns)
            provable = scan.clean and page is not _Page.RESTARTED
            if page is _Page.MORE:
                continue
            if page is _Page.PROVED:
                if (self._app._monotonic() - self._started_at) >= self._grace_s:
                    report = await self._persist_absent(state, agent, chronicle, story, story_key, rec)
                    return report, reads_used, False
                last_reason = "within startup grace window (attempts * timeout_ms)"
            elif page is _Page.STALLED:
                last_reason = "the read is held back before the frontier; call context_reconcile again"
            stopped = True
            break

        capped = not stopped
        if capped:
            last_reason = "max_read_calls reached"
        elif not provable and last_reason is None:
            last_reason = "scan included non-claim pages; absence not provable"
        return _op_report(
            op_id,
            "UNKNOWN",
            absence_provable=provable,
            permanently_unknown=(rec["outcome"] == "permanently_unknown"),
            reason=last_reason,
        ), reads_used, capped
