"""ChronoLog MCP server: open, close, list, status, recall, latest, remember, and reconcile.

``FastMCP("chronolog")`` serves stdio and streamable HTTP. The process starts without a ChronoLog
stack; a tool whose backend is not connected returns verdict ``unbound``. Writable opens need
``--identity``. SIGTERM, SIGINT, and stdin EOF release every session and drop the state-file lock.

``_StdinLines`` and ``serve_stdio`` are ported from the sprint server at
``4653fce7087c2a8445d567f8df5bc41b24f3c35a`` (``plugins/mcp/src/chronomcp/server.py``), which still
has the form introduced by ``eecad6f2``. FastMCP 1.x ``run_stdio_async`` reads stdin with anyio's
blocking file reader, so a signal cannot interrupt it while the client keeps stdin open.
"""
from __future__ import annotations

import argparse
import asyncio
import concurrent.futures
import contextlib
import fcntl
import functools
import ipaddress
import math
import os
import pathlib
import re
import secrets
import signal
import sys
import threading
import time
from typing import Any, Callable, Iterable, TextIO

from chronomcp.backend import (
    Backend,
    BackendUnbound,
    CL_ERR_DEADLINE_EXCEEDED,
    CL_ERR_DESTROY_PENDING,
    CL_ERR_NO_KEEPERS,
    CL_ERR_NO_PLAYERS,
    CL_ERR_NOT_ACQUIRED,
    CL_ERR_OUTCOME_UNCONFIRMED,
    CL_ERR_QUERY_TIMED_OUT,
    CL_ERR_RPC_CAPACITY,
    CL_ERR_SHUTDOWN_INCOMPLETE,
    CL_SUCCESS,
    DEFAULT_WRITE_ATTEMPTS,
    DEFAULT_WRITE_TIMEOUT_MS,
    RELEASE_SETTLED_STATUSES,
    describe,
    verdict_of,
)
from chronomcp.reads import latest as read_latest, recall as read_recall
from chronomcp.remember import (
    DEFAULT_MAX_READ_CALLS,
    DEFAULT_RECONCILE_MARGIN_S,
    DEFAULT_RECONCILE_PAGE_SIZE,
    RememberService,
    split_unresolved,
)
from chronomcp.results import (
    DEFAULT_MAX_EVENTS,
    DEFAULT_MAX_JSON_BYTES,
    MAX_JSON_BYTES,
    MIN_JSON_BYTES,
    bound,
    finalize_result,
    result,
)
from chronomcp.state import State, StateError
from chronomcp.tokens import context_id, decode_ref, encode_ref

LABEL = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,63}")
DEFAULT_IDLE_S = 1800.0
DEFAULT_TIMEOUT_S = 10.0
DEFAULT_SHUTDOWN_BUDGET_S = 5.0
DEFAULT_SHUTDOWN_RETRY_PAUSE_S = 0.05
HTTP_TRANSPORT = "streamable-http"
_INSTALL_TREE = pathlib.Path.home() / "chronolog-install" / "chronolog"
_RECOVERABLE_TEARDOWN_STATUSES = frozenset({
    CL_ERR_RPC_CAPACITY,
    CL_ERR_DEADLINE_EXCEEDED,
    CL_ERR_OUTCOME_UNCONFIRMED,
    CL_ERR_NO_KEEPERS,
    CL_ERR_NO_PLAYERS,
    CL_ERR_QUERY_TIMED_OUT,
    CL_ERR_DESTROY_PENDING,
    CL_ERR_SHUTDOWN_INCOMPLETE,
})


def select_transport(name: str) -> str:
    """Map the CLI transport to the FastMCP transport name."""
    if name == "stdio":
        return "stdio"
    if name == "http":
        return HTTP_TRANSPORT
    raise ValueError(f"unknown transport {name!r}")


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    """Parse chronolog-mcp arguments. Flags override the environment variables named below."""
    parser = argparse.ArgumentParser(description="ChronoLog MCP server")
    parser.add_argument("--client-conf", default=os.getenv("CHRONOLOG_CLIENT_CONF"))
    parser.add_argument("--chronicle", default=os.getenv("CHRONOLOG_CHRONICLE", "chronolog"))
    parser.add_argument("--identity", default=os.getenv("CHRONOLOG_MCP_IDENTITY"))
    parser.add_argument("--max-json-bytes", type=int, default=DEFAULT_MAX_JSON_BYTES)
    parser.add_argument("--timeout", type=float, default=DEFAULT_TIMEOUT_S)
    parser.add_argument("--reconcile-margin-s", type=float, default=DEFAULT_RECONCILE_MARGIN_S,
                        help="upper-bound safety margin in seconds for reconciling untimed ops")
    parser.add_argument("--idle-close-s", type=float, default=DEFAULT_IDLE_S,
                        help="close idle sessions after this many seconds; 0 disables")
    parser.add_argument("--transport", choices=["stdio", "http"], default=os.getenv("MCP_TRANSPORT", "stdio"))
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8000)
    parser.add_argument("--allowed-host", action="append", default=[],
                        help="trusted Host/Origin entry for HTTP transport (repeatable; host or host:port)")
    parser.add_argument("--work-dir", default=os.getenv("CHRONOLOG_WORK_DIR") or str(_INSTALL_TREE))
    args = parser.parse_args(argv)
    bound(args.max_json_bytes, MIN_JSON_BYTES, MAX_JSON_BYTES, "max_json_bytes")
    if isinstance(args.timeout, bool) or not math.isfinite(args.timeout) or args.timeout <= 0:
        raise ValueError("timeout must be a positive finite number of seconds")
    if (isinstance(args.reconcile_margin_s, bool) or not math.isfinite(args.reconcile_margin_s)
            or args.reconcile_margin_s < 0):
        raise ValueError("reconcile-margin-s must be a non-negative finite number of seconds")
    if isinstance(args.idle_close_s, bool) or not math.isfinite(args.idle_close_s) or args.idle_close_s < 0:
        raise ValueError("idle-close-s must be a finite number of seconds, or 0 to disable")
    if LABEL.fullmatch(args.chronicle) is None:
        raise ValueError(f"chronicle must match {LABEL.pattern}")
    for entry in args.allowed_host:
        _normalize_allowed_host(entry)
    if args.identity == "":
        args.identity = None
    return args


class _CloseOutcome:
    """Result of one close attempt carried across threads and event loops."""

    __slots__ = ("response", "settled", "status", "error", "unbound", "deadline_exceeded")

    def __init__(self, response: str, *, settled: bool, status: int | None = None,
                 error: str | None = None, unbound: bool = False, deadline_exceeded: bool = False):
        self.response = response
        self.settled = settled
        self.status = status
        self.error = error
        self.unbound = unbound
        self.deadline_exceeded = deadline_exceeded


def _set_future_result(waiter: asyncio.Future[Any], value: Any) -> None:
    if not waiter.done():
        waiter.set_result(value)


def _set_future_exception(waiter: asyncio.Future[Any], exc: BaseException) -> None:
    if not waiter.done():
        waiter.set_exception(exc)


async def _await_cfuture(fut: concurrent.futures.Future[Any]) -> Any:
    """Await a loop-agnostic Future on the caller's running loop without cancelling the worker."""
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


class _OrphanHold:
    """An acquired hold token not owned by any session (e.g. a redundant concurrent open)."""

    __slots__ = ("chronicle", "story", "hold_token", "released", "close_future")

    def __init__(self, chronicle: str, story: str, hold_token: int):
        self.chronicle = chronicle
        self.story = story
        self.hold_token = hold_token
        self.released = False
        self.close_future: concurrent.futures.Future[_CloseOutcome] | None = None


class _Session:
    def __init__(self, handle: str, agent: str, chronicle: str, story: str, access: str,
                 processed: Any, last_used: float, hold_token: int):
        self.handle = handle
        self.agent = agent
        self.chronicle = chronicle
        self.story = story
        self.access = access
        self.processed = processed
        self.last_used = last_used
        self.hold_token = hold_token
        self.closed = False
        self.released = False
        self.release_settled = False
        self.release_attempted = False
        self.close_future: concurrent.futures.Future[_CloseOutcome] | None = None


class ChronologApp:
    """One server process: a backend, an optional identity state file, and open sessions.

    The backend is not connected here. The first tool that needs ChronoLog connects, and a refusal
    becomes verdict ``unbound``. Each session owns the acquisition hold token returned by
    ``Backend.acquire_hold``; manual close, idle close, and shutdown act only on that token via a
    loop-agnostic worker handoff. ``idle_close_s`` of 0 disables idle close. ``monotonic`` is the
    clock idle expiry reads; the background thread is started by ``start_background``.
    """

    def __init__(self, backend: Backend, *, identity: str | None = None, chronicle: str = "chronolog",
                 home: str | os.PathLike[str] | None = None, idle_close_s: float = DEFAULT_IDLE_S,
                 monotonic: Callable[[], float] | None = None, work_dir: str | None = None,
                 max_json_bytes: int = DEFAULT_MAX_JSON_BYTES, timeout_s: float = DEFAULT_TIMEOUT_S,
                 shutdown_budget_s: float = DEFAULT_SHUTDOWN_BUDGET_S,
                 shutdown_retry_pause_s: float = DEFAULT_SHUTDOWN_RETRY_PAUSE_S,
                 stderr: TextIO | None = None,
                 wall_ns: Callable[[], int] | None = None,
                 reconcile_margin_s: float = DEFAULT_RECONCILE_MARGIN_S,
                 write_timeout_ms: int = DEFAULT_WRITE_TIMEOUT_MS,
                 write_attempts: int = DEFAULT_WRITE_ATTEMPTS,
                 reconcile_page_size: int = DEFAULT_RECONCILE_PAGE_SIZE):
        if LABEL.fullmatch(chronicle) is None:
            raise ValueError(f"chronicle must match {LABEL.pattern}")
        if idle_close_s < 0:
            raise ValueError("idle_close_s must be >= 0")
        if shutdown_budget_s < 0:
            raise ValueError("shutdown_budget_s must be >= 0")
        if shutdown_retry_pause_s < 0:
            raise ValueError("shutdown_retry_pause_s must be >= 0")
        self.backend = backend
        self.identity = identity
        self.chronicle = chronicle
        self.home = home
        self.idle_close_s = idle_close_s
        self.work_dir = work_dir
        self.max_json_bytes = max_json_bytes
        self.timeout_s = timeout_s
        self.shutdown_budget_s = shutdown_budget_s
        self.shutdown_retry_pause_s = shutdown_retry_pause_s
        self._stderr = stderr
        self._monotonic = monotonic or time.monotonic
        self._lock = threading.Lock()
        self._sessions: dict[str, _Session] = {}
        self._orphan_holds: dict[int, _OrphanHold] = {}
        self._stop = threading.Event()
        self._shut = False
        self.idle_thread: threading.Thread | None = None
        self.state: State | None = None
        self.state_error: str | None = None
        if identity:
            try:
                self.state = State.open(identity, home=home)
            except StateError as error:
                self.state_error = error.verdict
        self._remember = RememberService(
            self,
            wall_ns=wall_ns,
            reconcile_margin_s=reconcile_margin_s,
            write_timeout_ms=write_timeout_ms,
            write_attempts=write_attempts,
            reconcile_page_size=reconcile_page_size,
        )

    def start_background(self) -> None:
        """Start the idle-close thread. Idle expiry itself is ``close_idle``, which tests call directly."""
        if self.idle_close_s <= 0 or self.idle_thread is not None:
            return
        self.idle_thread = threading.Thread(target=self._idle_loop, name="chronolog-mcp-idle", daemon=True)
        self.idle_thread.start()

    def _idle_loop(self) -> None:
        step = min(30.0, max(0.5, self.idle_close_s / 4))
        while not self._stop.wait(step):
            if self._shut:
                return
            try:
                asyncio.run(self.close_idle())
            except Exception as exc:
                self._write_stderr(f"chronolog-mcp: idle close scan failed: {exc}\n")

    async def shutdown(self, *, budget_s: float | None = None) -> None:
        """Release every open session, disconnect, and drop the identity lock.

        Recoverable release and Disconnect failures are retried within a bounded budget. If
        teardown is still unsettled when the budget expires, unresolved stories and errors are
        reported on stderr, the identity lock stays held, and a later shutdown() can still retry.
        """
        if self._shut:
            return
        self._stop.set()
        thread = self.idle_thread
        if thread is not None and thread is not threading.current_thread() and thread.is_alive():
            await asyncio.to_thread(thread.join, 5)

        budget = max(0.0, float(self.shutdown_budget_s if budget_s is None else budget_s))
        pause = max(0.0, float(self.shutdown_retry_pause_s))
        start = time.monotonic()
        deadline = start + budget
        release_deadline = start + budget * 0.5
        await self._remember.drain(start + budget * 0.25)

        release_errors: dict[str, str] = {}
        state_error: str | None = None
        pass_num = 0
        while True:
            if pass_num > 0 and time.monotonic() >= release_deadline:
                break
            with self._lock:
                pending_sessions = [session for session in self._sessions.values() if not session.closed]
                pending_orphans = [orphan for orphan in self._orphan_holds.values() if not orphan.released]
            if not pending_sessions and not pending_orphans:
                break
            retryable_left = False
            unbound = False
            deadline_hit = False
            retry_cutoff = release_deadline if pass_num > 0 else None
            for session in pending_sessions:
                story_key = f"{session.chronicle}/{session.story}"
                try:
                    outcome = await self._close_session(
                        session, require_idle=False, join_inflight=True, start_deadline=retry_cutoff,
                    )
                except Exception as exc:
                    release_errors[story_key] = str(exc)
                    continue
                if outcome is None or outcome.settled:
                    release_errors.pop(story_key, None)
                    continue
                if outcome.deadline_exceeded:
                    deadline_hit = True
                    break
                if outcome.unbound:
                    unbound = True
                    break
                if outcome.error:
                    release_errors[story_key] = outcome.error
                if outcome.status in _RECOVERABLE_TEARDOWN_STATUSES:
                    retryable_left = True
            if not unbound and not deadline_hit:
                for orphan in pending_orphans:
                    story_key = f"{orphan.chronicle}/{orphan.story}"
                    try:
                        outcome = await self._release_orphan(
                            orphan, join_inflight=True, start_deadline=retry_cutoff,
                        )
                    except Exception as exc:
                        release_errors[story_key] = str(exc)
                        continue
                    if outcome is None or outcome.settled:
                        release_errors.pop(story_key, None)
                        continue
                    if outcome.deadline_exceeded:
                        deadline_hit = True
                        break
                    if outcome.unbound:
                        unbound = True
                        break
                    if outcome.error:
                        release_errors[story_key] = outcome.error
                    if outcome.status in _RECOVERABLE_TEARDOWN_STATUSES:
                        retryable_left = True
            if unbound or deadline_hit or not retryable_left:
                break
            remaining = release_deadline - time.monotonic()
            if remaining <= 0:
                break
            await asyncio.sleep(min(pause, remaining))
            pass_num += 1

        with self._lock:
            inflight = [s.close_future for s in self._sessions.values() if s.close_future is not None]
            inflight.extend(o.close_future for o in self._orphan_holds.values() if o.close_future is not None)
        for fut in inflight:
            try:
                await _await_cfuture(fut)
            except Exception:
                pass

        disconnect_status = CL_SUCCESS
        backend_clock = getattr(self.backend, "_monotonic", time.monotonic)
        disconnect_attempt = 0
        while True:
            if disconnect_attempt > 0 and time.monotonic() >= deadline:
                break
            remaining = max(0.0, deadline - time.monotonic())
            drain_deadline = backend_clock() + remaining
            disconnect_status = await self.backend.close(deadline=drain_deadline)
            if self.backend.teardown_settled:
                break
            if disconnect_status not in _RECOVERABLE_TEARDOWN_STATUSES:
                break
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            await asyncio.sleep(min(pause, remaining))
            disconnect_attempt += 1

        await self._remember.drain(deadline)

        if self.state is not None and self.state.writable:
            try:
                await asyncio.to_thread(self.state.fsync)
            except (StateError, OSError) as exc:
                state_error = exc.verdict if isinstance(exc, StateError) else (exc.strerror or str(exc))

        if not self.backend.teardown_settled:
            self._report_unresolved_teardown(release_errors, disconnect_status, state_error)
            return

        self._shut = True
        with self._lock:
            for session in self._sessions.values():
                session.closed = True
                session.released = True
            for orphan in self._orphan_holds.values():
                orphan.released = True
            self._orphan_holds.clear()
        if self.state is not None:
            self.state.close()
            self.state = None
        if state_error is not None:
            self._write_stderr(f"chronolog-mcp: recovery state fsync failed during shutdown: {state_error}\n")

    def _write_stderr(self, text: str) -> None:
        stream = sys.stderr if self._stderr is None else self._stderr
        try:
            stream.write(text)
            stream.flush()
        except OSError:
            pass

    def _report_unresolved_teardown(self, release_errors: dict[str, str], disconnect_status: int,
                                    state_error: str | None) -> None:
        stories = {f"{chronicle}/{story}" for chronicle, story in self.backend.held()}
        with self._lock:
            for session in self._sessions.values():
                if not session.closed:
                    stories.add(f"{session.chronicle}/{session.story}")
            for orphan in self._orphan_holds.values():
                if not orphan.released:
                    stories.add(f"{orphan.chronicle}/{orphan.story}")
        stories.update(release_errors)
        parts: list[str] = []
        if stories:
            parts.append(f"stories={','.join(sorted(stories))}")
        if disconnect_status != CL_SUCCESS:
            parts.append(f"disconnect={describe(disconnect_status)}")
        for story_key in sorted(release_errors):
            parts.append(f"release {story_key}={release_errors[story_key]}")
        if state_error is not None:
            parts.append(f"state={state_error}")
        detail = "; ".join(parts) if parts else "backend teardown unsettled"
        self._write_stderr(f"chronolog-mcp: unresolved teardown before exit: {detail}\n")

    async def close_idle(self) -> None:
        """Release sessions that have not been used for ``idle_close_s``. Both access modes expire.

        Each candidate's idle deadline is rechecked atomically when committing its close, so a
        session refreshed while an earlier release was blocked stays open. Orphan hold tokens are
        also swept here; per-session failures are logged to stderr so the idle thread keeps running.
        """
        if self._shut:
            return
        now = self._monotonic()
        with self._lock:
            if self.idle_close_s > 0:
                candidates = [session for session in self._sessions.values()
                              if not session.closed and now - session.last_used > self.idle_close_s]
            else:
                candidates = []
            orphans = [orphan for orphan in self._orphan_holds.values() if not orphan.released]
        for session in candidates:
            if self.idle_close_s <= 0 or self._shut:
                return
            try:
                await self._close_session(session, require_idle=True, join_inflight=False)
            except Exception as exc:
                self._write_stderr(
                    f"chronolog-mcp: idle close of {session.chronicle}/{session.story} failed: {exc}\n"
                )
                continue
        for orphan in orphans:
            if self._shut:
                return
            try:
                await self._release_orphan(orphan, join_inflight=False)
            except Exception as exc:
                self._write_stderr(
                    f"chronolog-mcp: orphan cleanup of {orphan.chronicle}/{orphan.story} failed: {exc}\n"
                )
                continue

    async def context_open(self, name: str | None = None, ref_token: str | None = None, agent: str = "self",
                           create: bool = False, access: str = "read_write", resume: bool = False,
                           checkpoint_id: str | None = None) -> str:
        """Acquire a story and return a session_handle. ``read_only`` acquires too and refuses writes."""
        error = _label_error(agent, "agent")
        if error:
            return self._fail("invalid_argument", error)
        if access not in ("read_write", "read_only"):
            return self._fail("invalid_argument", "access must be read_write or read_only")
        try:
            chronicle, story = self._resolve(name, ref_token)
        except ValueError as exc:
            return self._fail("invalid_argument", str(exc))
        for value, what in ((chronicle, "chronicle"), (story, "story")):
            error = _label_error(value, what)
            if error:
                return self._fail("invalid_argument", error)
        if access == "read_write" and not self.identity:
            text = "writable tools need a stable --identity (CHRONOLOG_MCP_IDENTITY)"
            return self._fail(text, text)
        if (resume or checkpoint_id is not None) and not self.identity:
            text = "resume needs a stable --identity (CHRONOLOG_MCP_IDENTITY)"
            return self._fail(text, text)
        if access == "read_write" and self.state_error:
            return self._fail(self.state_error, self.state_error)
        if access == "read_write" and self.state is not None and not self.state.writable:
            text = self.state.verdict or (
                f"identity lock held by pid {self.state.holder_pid or os.getpid()}; state is read-only")
            return self._fail(text, text)
        try:
            # In a thread: the state lock can be held across an fsync.
            processed = await asyncio.to_thread(self._lookup_processed, agent, chronicle, story, resume, checkpoint_id)
        except LookupError as exc:
            return self._fail("not_found", str(exc))
        except StateError as exc:
            return self._fail(exc.verdict, exc.verdict)
        while True:
            response = await self._open_once(agent, chronicle, story, access, create, processed)
            if response is not None:
                return response

    async def _open_once(self, agent: str, chronicle: str, story: str, access: str, create: bool,
                         processed: Any) -> str | None:
        """Reuse the open session or acquire and publish a new one. None: the session to reuse was
        closed meanwhile, start over.

        Once acquired, the hold token has one owner at every await: this call, until it is handed to
        an orphan record or to a session. A session is published only by the step that returns its
        handle, so a call that is cancelled or fails cannot leave one behind.
        """
        with self._lock:
            reusable = self._touch_existing(agent, chronicle, story, access) is not None
        if reusable:
            recovery = await self._recovery_ids(agent, chronicle, story)
            response = self._reuse(agent, chronicle, story, access, recovery)
            if response is not None:
                return response
        try:
            failure, hold_token = await self._ensure_acquired(chronicle, story, create)
        except BackendUnbound as exc:
            return self._fail("unbound", str(exc))
        if failure is not None:
            return failure
        refused: str | None = None
        seeded = access == "read_only"
        try:
            while True:
                with self._lock:
                    publishing = self._refusal() is None and self._find(agent, chronicle, story, access) is None
                if publishing and not seeded:
                    # Connect and acquire keep the backend's deadlines. The frontier seed is a
                    # data call, so its --timeout starts only after the story is acquired.
                    await self._remember.refresh_frontier(
                        chronicle, story, tool_deadline=time.monotonic() + self.timeout_s, force=True,
                        hold_token=hold_token,
                    )
                    seeded = True
                recovery = await self._recovery_ids(agent, chronicle, story)
                # No await from here to the return that carries the handle.
                with self._lock:
                    refused = self._refusal()
                    if refused is not None or self._find(agent, chronicle, story, access) is not None:
                        break
                    if not seeded:
                        # The session that made the seed unnecessary has closed since.
                        continue
                    session = _Session(self._new_handle(), agent, chronicle, story, access, processed,
                                       self._monotonic(), hold_token)
                    response = self._opened(session, recovery, already_open=False)
                    self._sessions[session.handle] = session
                    return response
            orphan = self._track_orphan(chronicle, story, hold_token)
        except BackendUnbound as exc:
            refused = str(exc)
            orphan = self._track_orphan(chronicle, story, hold_token)
        except BaseException:
            self._orphan_and_start_release(chronicle, story, hold_token)
            raise
        outcome = await self._release_orphan(orphan, join_inflight=True)
        if outcome is not None and outcome.unbound:
            return outcome.response
        if refused is not None:
            return self._fail("unbound", refused)
        return self._reuse(agent, chronicle, story, access, recovery)

    def _refusal(self) -> str | None:
        """Why no handle may be returned now: the backend holds nothing any more, or this server is
        stopping. None when neither is so. Caller holds ``_lock``."""
        reason = self.backend.unbound_reason
        if reason is None and (self._shut or self._stop.is_set()):
            return "the server is shutting down"
        return reason

    def _touch_existing(self, agent: str, chronicle: str, story: str, access: str) -> _Session | None:
        """The open session for this context, marked as used now. Caller holds ``_lock``."""
        existing = self._find(agent, chronicle, story, access)
        if existing is not None:
            existing.last_used = self._monotonic()
        return existing

    def _reuse(self, agent: str, chronicle: str, story: str, access: str,
               recovery: tuple[list[str], list[str]]) -> str | None:
        """Answer with the session that is open now, or None when there is none."""
        with self._lock:
            refused = self._refusal()
            if refused is not None:
                return self._fail("unbound", refused)
            existing = self._touch_existing(agent, chronicle, story, access)
            return None if existing is None else self._opened(existing, recovery, already_open=True)

    async def context_close(self, session_handle: str) -> str:
        """Release one session's hold token and (if writable) fsync recovery state before closing.

        A refused ReleaseStory is reported with the backend verdict and leaves the session open for
        retry without touching any newer session's hold. Cancelling this call does not cancel the
        worker thread, and a manual close joins an in-flight idle close on any event loop cleanly.
        """
        refused = await self._require_connected()
        if refused is not None:
            return refused
        with self._lock:
            session = self._sessions.get(session_handle)
            if session is None:
                return self._fail("invalid_argument", f"unknown session_handle {session_handle!r}")
            if session.closed:
                return self._fail("invalid_argument", "session closed; open it again")
        outcome = await self._close_session(session, require_idle=False, join_inflight=True)
        if outcome is None:
            return self._fail("invalid_argument", "session closed; open it again")
        return outcome.response

    def _register_orphan(self, chronicle: str, story: str, hold_token: int) -> None:
        with self._lock:
            if hold_token not in self._orphan_holds:
                self._orphan_holds[hold_token] = _OrphanHold(chronicle, story, hold_token)

    def _track_orphan(self, chronicle: str, story: str, hold_token: int) -> _OrphanHold:
        with self._lock:
            orphan = self._orphan_holds.get(hold_token)
            if orphan is None:
                orphan = _OrphanHold(chronicle, story, hold_token)
                self._orphan_holds[hold_token] = orphan
            return orphan

    def _orphan_and_start_release(self, chronicle: str, story: str, hold_token: int) -> None:
        """Register ``hold_token`` as an orphan and start detached cleanup without awaiting."""
        start_worker = False
        with self._lock:
            orphan = self._orphan_holds.get(hold_token)
            if orphan is None:
                orphan = _OrphanHold(chronicle, story, hold_token)
                self._orphan_holds[hold_token] = orphan
            if orphan.released or orphan.close_future is not None:
                return
            fut: concurrent.futures.Future[_CloseOutcome] = concurrent.futures.Future()
            orphan.close_future = fut
            start_worker = True
        if start_worker:
            try:
                threading.Thread(
                    target=self._run_orphan_worker,
                    args=(orphan, fut),
                    name=f"chronolog-mcp-orphan-{orphan.hold_token}",
                    daemon=True,
                ).start()
            except BaseException:
                with self._lock:
                    if orphan.close_future is fut:
                        orphan.close_future = None

    def _clear_orphan(self, hold_token: int) -> None:
        with self._lock:
            orphan = self._orphan_holds.pop(hold_token, None)
            if orphan is not None:
                orphan.released = True

    async def _release_orphan(self, orphan: _OrphanHold, *, join_inflight: bool,
                              start_deadline: float | None = None) -> _CloseOutcome | None:
        start_worker = False
        with self._lock:
            if orphan.released:
                return None
            fut = orphan.close_future
            if fut is not None:
                if not join_inflight:
                    return None
            else:
                if start_deadline is not None and time.monotonic() >= start_deadline:
                    return _CloseOutcome("", settled=False, deadline_exceeded=True)
                fut = concurrent.futures.Future()
                orphan.close_future = fut
                start_worker = True
        if start_worker:
            try:
                threading.Thread(
                    target=self._run_orphan_worker,
                    args=(orphan, fut),
                    name=f"chronolog-mcp-orphan-{orphan.hold_token}",
                    daemon=True,
                ).start()
            except BaseException as exc:
                with self._lock:
                    if orphan.close_future is fut:
                        orphan.close_future = None
                if not fut.done():
                    fut.set_exception(exc)
                raise
        return await _await_cfuture(fut)

    def _run_orphan_worker(self, orphan: _OrphanHold, fut: concurrent.futures.Future[_CloseOutcome]) -> None:
        try:
            outcome = self._finish_orphan_sync(orphan)
        except BaseException as exc:
            with self._lock:
                if orphan.close_future is fut:
                    orphan.close_future = None
            if not fut.done():
                fut.set_exception(exc)
            return
        if not fut.done():
            fut.set_result(outcome)

    def _finish_orphan_sync(self, orphan: _OrphanHold) -> _CloseOutcome:
        try:
            status = self.backend.release_hold_sync(orphan.chronicle, orphan.story, orphan.hold_token)
        except BackendUnbound as exc:
            with self._lock:
                orphan.close_future = None
            return _CloseOutcome(
                self._fail("unbound", str(exc)),
                settled=False,
                error=str(exc),
                unbound=True,
            )
        if status not in RELEASE_SETTLED_STATUSES:
            with self._lock:
                orphan.close_future = None
            return _CloseOutcome(
                self._from_status(status, f"release {orphan.chronicle}/{orphan.story} refused"),
                settled=False,
                status=status,
                error=describe(status),
            )
        with self._lock:
            orphan.released = True
            orphan.close_future = None
            self._orphan_holds.pop(orphan.hold_token, None)
        return _CloseOutcome("", settled=True, status=CL_SUCCESS)

    async def _close_session(self, session: _Session, *, require_idle: bool, join_inflight: bool,
                             start_deadline: float | None = None) -> _CloseOutcome | None:
        start_worker = False
        prev_attempted = False
        with self._lock:
            if session.closed:
                return None
            fut = session.close_future
            if fut is not None:
                if not join_inflight:
                    return None
            else:
                if start_deadline is not None and time.monotonic() >= start_deadline:
                    return _CloseOutcome("", settled=False, deadline_exceeded=True)
                if require_idle:
                    if self.idle_close_s <= 0 or self._shut:
                        return None
                    if self._monotonic() - session.last_used <= self.idle_close_s:
                        return None
                fut = concurrent.futures.Future()
                prev_attempted = session.release_attempted
                session.close_future = fut
                session.release_attempted = True
                start_worker = True
        if start_worker:
            try:
                threading.Thread(
                    target=self._run_close_worker,
                    args=(session, fut),
                    name=f"chronolog-mcp-close-{session.handle}",
                    daemon=True,
                ).start()
            except BaseException as exc:
                with self._lock:
                    if session.close_future is fut:
                        session.close_future = None
                        session.release_attempted = prev_attempted
                if not fut.done():
                    fut.set_exception(exc)
                raise
        return await _await_cfuture(fut)

    def _run_close_worker(self, session: _Session, fut: concurrent.futures.Future[_CloseOutcome]) -> None:
        try:
            outcome = self._finish_close_sync(session)
        except BaseException as exc:
            with self._lock:
                if session.close_future is fut:
                    session.close_future = None
            if not fut.done():
                fut.set_exception(exc)
            return
        if not fut.done():
            fut.set_result(outcome)

    def _finish_close_sync(self, session: _Session) -> _CloseOutcome:
        with self._lock:
            already_released = session.release_settled
        if not already_released:
            try:
                status = self.backend.release_hold_sync(session.chronicle, session.story, session.hold_token)
            except BackendUnbound as exc:
                with self._lock:
                    session.close_future = None
                return _CloseOutcome(
                    self._fail("unbound", str(exc)),
                    settled=False,
                    error=str(exc),
                    unbound=True,
                )
            if status not in RELEASE_SETTLED_STATUSES:
                with self._lock:
                    session.close_future = None
                return _CloseOutcome(
                    self._from_status(status, f"release {session.chronicle}/{session.story} refused"),
                    settled=False,
                    status=status,
                    error=describe(status),
                )
            with self._lock:
                session.release_settled = True
                session.released = True
        if session.access == "read_write":
            state = self.state
            if state is None:
                with self._lock:
                    session.close_future = None
                detail = "state is closed"
                return _CloseOutcome(self._fail("error", detail), settled=False, error=detail)
            try:
                state.fsync()
            except (StateError, OSError) as exc:
                with self._lock:
                    session.close_future = None
                detail = exc.verdict if isinstance(exc, StateError) else (exc.strerror or str(exc))
                return _CloseOutcome(self._fail("error", detail), settled=False, error=detail)
        with self._lock:
            session.closed = True
            session.released = True
            session.close_future = None
        return _CloseOutcome(self._ok("closed", session_handle=session.handle), settled=True, status=CL_SUCCESS)

    async def context_list(self, chronicle: str | None = None) -> str:
        """ShowStories for one chronicle. Metadata only: a name and a ref_token, no acquisition."""
        chronicle = self.chronicle if chronicle is None else chronicle
        error = _label_error(chronicle, "chronicle")
        if error:
            return self._fail("invalid_argument", error)
        try:
            listed = await self.backend.list_stories(chronicle)
        except BackendUnbound as exc:
            return self._fail("unbound", str(exc))
        if listed.status != CL_SUCCESS:
            return self._from_status(listed.status, f"chronicle {chronicle!r}")
        stories = [{"name": story, "ref_token": encode_ref(chronicle, story)} for story in listed.stories]
        return self._ok("ok", chronicle=chronicle, stories=stories)

    async def context_status(self, session_handle: str | None = None, agent: str | None = None) -> str:
        """Sessions, unresolved ids, endpoints, and the state file path."""
        if agent is not None:
            error = _label_error(agent, "agent")
            if error:
                return self._fail("invalid_argument", error)
        refused = await self._require_connected()
        if refused is not None:
            return refused
        with self._lock:
            if session_handle is not None:
                session = self._sessions.get(session_handle)
                if session is None:
                    return self._fail("invalid_argument", f"unknown session_handle {session_handle!r}")
                if not session.closed:
                    session.last_used = self._monotonic()
                chosen = [session]
            else:
                chosen = [session for session in self._sessions.values()
                          if not session.closed and (agent is None or session.agent == agent)]
                now = self._monotonic()
                for session in chosen:
                    session.last_used = now
            snapshot = list(chosen)
        sessions = []
        for session in snapshot:
            sessions.append(await self._session_json(session))
        unresolved: list[str] = []
        permanently_unknown: list[str] = []
        for item in sessions:
            for op in item["unresolved_operation_ids"]:
                if op not in unresolved:
                    unresolved.append(op)
            for op in item["permanently_unknown_operation_ids"]:
                if op not in permanently_unknown:
                    permanently_unknown.append(op)
        stories = [(s.chronicle, s.story) for s in snapshot] if snapshot else None
        return self._ok(
            "ok",
            sessions=sessions,
            unresolved_operation_ids=unresolved,
            permanently_unknown_operation_ids=permanently_unknown,
            ingest_window_mode=self._remember.overall_frontier_mode(stories),
            endpoints=self.backend.describe_endpoints(),
            state_path=None if self.state is None else str(self.state.path),
            work_dir=self.work_dir,
            identity=self.identity,
        )

    async def context_recall(self, session_handle: str, cursor: str | None = None, start: str | None = None,
                             end: str | None = None, since: int | str | None = None,
                             until: int | str | None = None, max_events: int = DEFAULT_MAX_EVENTS,
                             max_json_bytes: int | None = None, max_read_calls: int = 32,
                             view: str = "compact") -> str:
        """One forward page of a story. An omitted end stays at the first page's frontier."""
        borrowed = self._borrow_story(session_handle)
        if isinstance(borrowed, str):
            return borrowed
        chronicle, story, hold_token = borrowed
        budget = self.max_json_bytes if max_json_bytes is None else max_json_bytes
        try:
            text = await read_recall(
                self.backend, chronicle, story, cursor=cursor, start=start, end=end, since=since, until=until,
                max_events=max_events, max_json_bytes=budget, max_read_calls=max_read_calls, view=view,
                deadline=self._data_deadline(), tool_deadline=self._tool_deadline(), hold_token=hold_token,
                now_ns=time.time_ns, observe=self._observe_read(chronicle, story),
            )
        except ValueError as exc:
            return self._fail("invalid_argument", str(exc))
        except BackendUnbound as exc:
            return self._fail("unbound", str(exc))
        return self._deliver(session_handle, hold_token, text)

    async def context_latest(self, session_handle: str, n: int = 10, before: str | None = None,
                             until: int | str | None = None, max_json_bytes: int | None = None,
                             max_read_calls: int = 32, view: str = "compact") -> str:
        """The last n events before a bound. read_only uses playback the same way read_write does."""
        borrowed = self._borrow_story(session_handle)
        if isinstance(borrowed, str):
            return borrowed
        chronicle, story, hold_token = borrowed
        budget = self.max_json_bytes if max_json_bytes is None else max_json_bytes
        try:
            text = await read_latest(
                self.backend, chronicle, story, n=n, before=before, until=until, max_json_bytes=budget,
                max_read_calls=max_read_calls, view=view, deadline=self._data_deadline(),
                tool_deadline=self._tool_deadline(), hold_token=hold_token, now_ns=time.time_ns,
                observe=self._observe_read(chronicle, story),
                frontier_known=lambda: self._remember.frontier_known(chronicle, story),
            )
        except ValueError as exc:
            return self._fail("invalid_argument", str(exc))
        except BackendUnbound as exc:
            return self._fail("unbound", str(exc))
        return self._deliver(session_handle, hold_token, text)

    def _deliver(self, session_handle: str, hold_token: int, text: str) -> str:
        """``text`` if the session that asked still holds its story, else a reply without events.

        The caller returns this without another await, so a close that started before it wins.
        """
        with self._lock:
            refused = self._refusal()
            session = self._sessions.get(session_handle)
            held = (session is not None and not session.closed and not session.release_attempted
                    and session.hold_token == hold_token)
        if refused is not None:
            return self._fail("unbound", refused)
        if held:
            return text
        return finalize_result(
            result(verdict_of(CL_ERR_NOT_ACQUIRED), False, message="session closed; open it again",
                   session_handle=None, holding_back=[], events=[]),
            self.max_json_bytes,
        )

    def _borrow_story(self, session_handle: str) -> tuple[str, str, int] | str:
        """Copy the session's story and hold token, or a JSON error. The lock is not held after return."""
        with self._lock:
            session = self._sessions.get(session_handle)
            if session is None or session.closed or session.release_attempted:
                return self._fail("invalid_argument", f"unknown session_handle {session_handle!r}")
            session.last_used = self._monotonic()
            return session.chronicle, session.story, session.hold_token

    def _data_deadline(self) -> float:
        """Backend clock for starting a data call. Acquire and connect keep their own deadlines."""
        clock = getattr(self.backend, "_monotonic", time.monotonic)
        return clock() + self.timeout_s

    def _tool_deadline(self) -> float:
        """Wall clock for how long recall and latest wait. A started call is not cancelled."""
        return time.monotonic() + self.timeout_s

    def _observe_read(self, chronicle: str, story: str):
        """Feed one reply to the shared frontier observer. A mode_off hold does not mark the story off."""

        async def observe(status: int, frontier: int, holding: list[tuple[str, str]]) -> None:
            await self.observe_frontier(chronicle, story, frontier, status=status, holding_back=holding)

        return observe

    # Remember and reconcile

    def frontier_mode(self, chronicle: str, story: str) -> str:
        """Per-story observed ingest-window mode ('off', 'available', or 'not yet known')."""
        return self._remember.frontier_mode(chronicle, story)

    async def observe_frontier(self, chronicle: str, story: str, frontier: int, *, status: int = CL_SUCCESS,
                               holding_back: Iterable[tuple[str, str]] = (),
                               seen_at_ns: int | None = None) -> None:
        """Update the story's cached frontier and observed mode-off status from a read reply."""
        await self._remember.observe_frontier(
            chronicle, story, frontier, status=status, holding_back=holding_back, seen_at_ns=seen_at_ns,
        )

    async def context_remember(self, session_handle: str, operation_id: str, content: str | dict[str, Any],
                               content_type: str | None = None, attributes: dict[str, Any] | None = None,
                               kind: str | None = None, links: list[dict[str, Any]] | None = None,
                               durability: str = "durable", trace_id: str | None = None,
                               span_id: str | None = None, resend_after_absent: bool = False) -> str:
        """Store one memory with two-point state fsync and per-(agent, story) serialization.

        Live write receipts carry ``story`` and ``time`` with nullable ``client_id`` and ``index``
        (``None`` on live writes).
        """
        return await self._remember.context_remember(
            session_handle, operation_id, content, content_type, attributes, kind, links,
            durability, trace_id, span_id, resend_after_absent,
        )

    async def context_reconcile(self, session_handle: str, operation_ids: list[str] | None = None,
                                max_read_calls: int = DEFAULT_MAX_READ_CALLS) -> str:
        """Resolve unknown operations to LANDED, ABSENT, or UNKNOWN."""
        return await self._remember.context_reconcile(session_handle, operation_ids, max_read_calls)

    async def require_writable(self, session_handle: str) -> str | None:
        """None when ``session_handle`` may write. Otherwise a JSON verdict a write tool can return."""
        with self._lock:
            session = self._sessions.get(session_handle)
            if session is None or session.closed or session.release_attempted:
                return self._fail("invalid_argument", f"unknown session_handle {session_handle!r}")
            if session.access != "read_write":
                text = "session is read_only; open it with access=read_write to write"
                return self._fail(text, text)
            session.last_used = self._monotonic()
        return None

    async def _require_connected(self) -> str | None:
        try:
            await self.backend.connect()
        except BackendUnbound as exc:
            return self._fail("unbound", str(exc))
        return None

    async def _ensure_acquired(self, chronicle: str, story: str, create: bool) -> tuple[str | None, int]:
        if create:
            status = await self.backend.ensure_story(chronicle, story)
            if status != CL_SUCCESS:
                return self._from_status(status, f"no story {story!r} in chronicle {chronicle!r}"), 0
        else:
            listed = await self.backend.list_stories(chronicle)
            if listed.status != CL_SUCCESS or story not in listed.stories:
                if listed.status != CL_SUCCESS and verdict_of(listed.status) != "not_found":
                    return self._from_status(listed.status, f"no story {story!r} in chronicle {chronicle!r}"), 0
                return self._fail("not_found", f"no story {story!r} in chronicle {chronicle!r}"), 0
        acquired = await self.backend.acquire_hold(
            chronicle, story, on_orphan=self._register_orphan, on_orphan_settled=self._clear_orphan,
        )
        if acquired.status != CL_SUCCESS:
            return self._from_status(acquired.status, f"acquire {chronicle}/{story} refused"), 0
        return None, acquired.token

    def _resolve(self, name: str | None, ref_token: str | None) -> tuple[str, str]:
        if ref_token is not None:
            if not isinstance(ref_token, str):
                raise ValueError("ref_token is not a token")
            try:
                ref = decode_ref(ref_token)
            except ValueError as exc:
                raise ValueError(f"ref_token is not a token: {exc}") from exc
            if name is not None and name != ref.story:
                raise ValueError("name does not match the ref_token")
            return ref.chronicle, ref.story
        if not isinstance(name, str) or not name:
            raise ValueError("pass a context name or a ref_token")
        return self.chronicle, name

    def _lookup_processed(self, agent: str, chronicle: str, story: str, resume: bool,
                          checkpoint_id: str | None) -> Any:
        if not resume and checkpoint_id is None:
            return None
        state = self.state
        if state is None:
            raise LookupError("resume needs a stable --identity (CHRONOLOG_MCP_IDENTITY)")
        key = _recovery_story(chronicle, story)
        if checkpoint_id is not None:
            found = state.checkpoint(checkpoint_id)
            if found is None:
                raise LookupError(f"no checkpoint {checkpoint_id!r}")
            for item in found["contexts"]:
                if item["agent"] == agent and item["story"] == key:
                    return item["position"]
            raise LookupError(f"checkpoint {checkpoint_id!r} has no position for this context")
        return state.processed(agent, key)

    def _find(self, agent: str, chronicle: str, story: str, access: str) -> _Session | None:
        for session in self._sessions.values():
            if (not session.closed and not session.release_attempted and session.agent == agent
                    and session.chronicle == chronicle and session.story == story and session.access == access):
                return session
        return None

    def _new_handle(self) -> str:
        while True:
            handle = "h-" + secrets.token_hex(8)
            if handle not in self._sessions:
                return handle

    async def _recovery_ids(self, agent: str, chronicle: str, story: str) -> tuple[list[str], list[str]]:
        """``(unresolved, permanently unknown)`` ids from one view of the state, read off the event loop.

        The read may first have to sync a loaded state file, which would stall every other task.
        """
        state = self.state
        if state is None:
            return [], []
        story_key = _recovery_story(chronicle, story)

        def read() -> tuple[list[str], list[str]]:
            try:
                operations = state.operations(agent, story_key)
            except StateError:
                return [], []
            return split_unresolved(operations)

        return await asyncio.to_thread(read)

    async def _session_json(self, session: _Session) -> dict[str, Any]:
        unresolved, perm_unknown = await self._recovery_ids(session.agent, session.chronicle, session.story)
        return {
            "session_handle": session.handle,
            "agent": session.agent,
            "chronicle": session.chronicle,
            "story": session.story,
            "access": session.access,
            "ref_token": encode_ref(session.chronicle, session.story),
            "state": "closed" if session.closed else "open",
            "unresolved_operation_ids": unresolved,
            "permanently_unknown_operation_ids": perm_unknown,
            "ingest_window_mode": self._remember.frontier_mode(session.chronicle, session.story),
        }

    def _opened(self, session: _Session, recovery: tuple[list[str], list[str]], *, already_open: bool) -> str:
        unresolved, perm_unknown = recovery
        return self._ok(
            "open",
            session_handle=session.handle,
            ref_token=encode_ref(session.chronicle, session.story),
            agent=session.agent,
            chronicle=session.chronicle,
            story=session.story,
            access=session.access,
            unresolved_operation_ids=unresolved,
            permanently_unknown_operation_ids=perm_unknown,
            processed=session.processed,
            already_open=already_open,
        )

    def _ok(self, verdict: str, **rest: Any) -> str:
        return finalize_result(result(verdict, True, **rest), self.max_json_bytes)

    def _fail(self, verdict: str, message: str) -> str:
        return self._ok(verdict, message=message, session_handle=None)

    def _from_status(self, status: int, message: str) -> str:
        verdict = verdict_of(status)
        if verdict == "not_found":
            return self._fail("not_found", message)
        return self._fail(verdict, f"{describe(status)}; {message}")


def _recovery_story(chronicle: str, story: str) -> str:
    """State contexts are keyed by agent and story. The story slot carries the chronicle too."""
    return context_id(chronicle, story)


def _label_error(value: object, what: str) -> str | None:
    if not isinstance(value, str) or LABEL.fullmatch(value) is None:
        return f"{what} must match {LABEL.pattern}"
    return None


def build_mcp(app: ChronologApp):
    """A ``FastMCP("chronolog")`` whose tools call ``app``. Importing ``mcp`` stays inside this function."""
    from mcp.server.fastmcp import FastMCP

    mcp = FastMCP(
        "chronolog",
        instructions="ChronoLog context tools. The server starts without a running stack; "
                     "tools return verdict unbound until it is connected.",
    )

    @mcp.tool()
    async def context_open(name: str | None = None, ref_token: str | None = None, agent: str = "self",
                           create: bool = False, access: str = "read_write", resume: bool = False,
                           checkpoint_id: str | None = None) -> str:
        """Open a story for an agent label. create makes the chronicle; both access modes acquire."""
        return await app.context_open(name, ref_token, agent, create, access, resume, checkpoint_id)

    @mcp.tool()
    async def context_close(session_handle: str) -> str:
        """Release the story held by session_handle."""
        return await app.context_close(session_handle)

    @mcp.tool()
    async def context_list(chronicle: str | None = None) -> str:
        """List stories in a chronicle. Metadata only."""
        return await app.context_list(chronicle)

    @mcp.tool()
    async def context_status(session_handle: str | None = None, agent: str | None = None) -> str:
        """Sessions, unresolved ids, endpoints, and the state file path."""
        return await app.context_status(session_handle, agent)

    @mcp.tool()
    async def context_recall(session_handle: str, cursor: str | None = None, start: str | None = None,
                             end: str | None = None, since: int | str | None = None,
                             until: int | str | None = None, max_events: int = DEFAULT_MAX_EVENTS,
                             max_json_bytes: int | None = None, max_read_calls: int = 32,
                             view: str = "compact") -> str:
        """Read events forward. An omitted end stops at the frontier seen on the first page."""
        return await app.context_recall(
            session_handle, cursor=cursor, start=start, end=end, since=since, until=until,
            max_events=max_events, max_json_bytes=max_json_bytes, max_read_calls=max_read_calls, view=view,
        )

    @mcp.tool()
    async def context_latest(session_handle: str, n: int = 10, before: str | None = None,
                             until: int | str | None = None, max_json_bytes: int | None = None,
                             max_read_calls: int = 32, view: str = "compact") -> str:
        """The last n events before a bound, oldest first. read_only uses playback too."""
        return await app.context_latest(
            session_handle, n=n, before=before, until=until, max_json_bytes=max_json_bytes,
            max_read_calls=max_read_calls, view=view,
        )

    # Remember and reconcile tools

    @mcp.tool()
    async def context_remember(session_handle: str, operation_id: str, content: str | dict[str, Any],
                               content_type: str | None = None, attributes: dict[str, Any] | None = None,
                               kind: str | None = None, links: list[dict[str, Any]] | None = None,
                               durability: str = "durable", trace_id: str | None = None,
                               span_id: str | None = None, resend_after_absent: bool = False) -> str:
        """Store one memory. Reuse operation_id when retrying after an error or timeout.

        Live receipts include story and time; client_id and index are nullable (null on live
        writes) and are populated when read back or reported LANDED by context_reconcile.
        """
        return await app.context_remember(
            session_handle, operation_id, content, content_type, attributes, kind, links,
            durability, trace_id, span_id, resend_after_absent,
        )

    @mcp.tool()
    async def context_reconcile(session_handle: str, operation_ids: list[str] | None = None,
                                max_read_calls: int = DEFAULT_MAX_READ_CALLS) -> str:
        """Resolve uncertain writes to LANDED, ABSENT, or UNKNOWN."""
        return await app.context_reconcile(session_handle, operation_ids, max_read_calls)

    return mcp


class _StdinLines:
    """stdin lines over a non-blocking descriptor.

    anyio's file reader holds a worker thread in readline that a signal cannot interrupt, so a
    signalled server could never exit while its client keeps stdin open. Ported from sprint
    ``4653fce7``.
    """

    def __init__(self, fd: int = 0):
        self.fd = fcntl.fcntl(fd, fcntl.F_DUPFD_CLOEXEC, 3)
        if fd == 0:
            null = os.open(os.devnull, os.O_RDONLY)
            try:
                os.dup2(null, 0)
            finally:
                os.close(null)
        os.set_blocking(self.fd, False)

    async def __aiter__(self):
        import anyio

        pending = b""
        while True:
            await anyio.wait_readable(self.fd)
            try:
                chunk = os.read(self.fd, 1 << 16)
            except BlockingIOError:
                continue
            if not chunk:
                if pending:
                    yield pending.decode("utf-8", errors="replace")
                return
            *lines, pending = (pending + chunk).split(b"\n")
            for line in lines:
                yield line.decode("utf-8", errors="replace")


def _is_cancel(error: BaseException) -> bool:
    import anyio

    if isinstance(error, anyio.get_cancelled_exc_class()):
        return True
    nested = getattr(error, "exceptions", None)
    if nested:
        return all(_is_cancel(item) for item in nested)
    return False


async def serve_stdio(mcp, app: ChronologApp, *, ready: Callable[[], None] | None = None) -> None:
    """Serve until stdin ends or SIGTERM or SIGINT arrives, then close every session."""
    import anyio
    from mcp.server.stdio import stdio_server

    lines = _StdinLines()
    app.start_background()
    try:
        try:
            async with anyio.create_task_group() as group:
                async def stop_on_signal():
                    with anyio.open_signal_receiver(signal.SIGTERM, signal.SIGINT) as signals:
                        if ready is not None:
                            ready()
                        async for _ in signals:
                            group.cancel_scope.cancel()
                            return

                group.start_soon(stop_on_signal)
                lowlevel = mcp._mcp_server
                async with stdio_server(stdin=lines) as (read_stream, write_stream):
                    await lowlevel.run(read_stream, write_stream, lowlevel.create_initialization_options())
                group.cancel_scope.cancel()
        except BaseException as error:
            if not _is_cancel(error):
                raise
    finally:
        await app.shutdown()


_LOOPBACK_HOSTS = ("127.0.0.1", "localhost", "[::1]")
_FORBIDDEN_HOST_CHARS = frozenset(" \t\r\n/\\?#@")


def _is_wildcard_host(host: str) -> bool:
    raw = host.strip()
    if raw == "*":
        return True
    if raw.startswith("[") and raw.endswith("]"):
        raw = raw[1:-1]
    try:
        return ipaddress.ip_address(raw).is_unspecified
    except ValueError:
        return False


def _validate_port(port_text: str, original: str) -> str:
    if port_text == "*":
        return "*"
    if not (port_text.isascii() and port_text.isdigit()):
        raise ValueError(f"invalid port in allowed host {original!r}")
    port = int(port_text)
    if not 1 <= port <= 65535:
        raise ValueError(f"port out of range in allowed host {original!r}")
    return str(port)


def _normalize_allowed_host(entry: str) -> tuple[str, str | None]:
    """Validate and normalize one HTTP Host/Origin allowlist entry into ``(host, port_or_none)``."""
    if not isinstance(entry, str) or not entry or any(ch in _FORBIDDEN_HOST_CHARS for ch in entry):
        raise ValueError(f"invalid allowed host {entry!r}")
    port: str | None = None
    if entry.startswith("["):
        close = entry.find("]")
        if close < 0:
            raise ValueError(f"unclosed '[' in allowed host {entry!r}")
        raw_host = entry[1:close]
        rest = entry[close + 1:]
        try:
            addr = ipaddress.IPv6Address(raw_host)
        except ValueError as exc:
            raise ValueError(f"invalid IPv6 address in allowed host {entry!r}") from exc
        if addr.is_unspecified:
            raise ValueError(f"wildcard address {entry!r} cannot be an allowed host")
        if rest:
            if not rest.startswith(":"):
                raise ValueError(f"invalid suffix after ']' in allowed host {entry!r}")
            port = _validate_port(rest[1:], entry)
        return f"[{raw_host.lower()}]", port
    if ":" in entry:
        try:
            addr = ipaddress.IPv6Address(entry)
        except ValueError:
            raw_host, port_text = entry.rsplit(":", 1)
            if ":" in raw_host:
                raise ValueError(f"invalid allowed host {entry!r}")
            port = _validate_port(port_text, entry)
        else:
            if addr.is_unspecified:
                raise ValueError(f"wildcard address {entry!r} cannot be an allowed host")
            return f"[{entry.lower()}]", None
    else:
        raw_host = entry
    if not raw_host or "*" in raw_host or "[" in raw_host or "]" in raw_host:
        raise ValueError(f"invalid allowed host {entry!r}")
    if _is_wildcard_host(raw_host):
        raise ValueError(f"wildcard address {entry!r} cannot be an allowed host")
    return raw_host.lower(), port


def _append_unique(items: list[str], value: str) -> None:
    if value not in items:
        items.append(value)


def _allowed_http(host: str, allowed_hosts: Iterable[str] | None = None) -> tuple[list[str], list[str]]:
    """Build explicit Host and Origin allowlists for the SDK's DNS rebinding middleware.

    Defaults to loopback names plus the bind host when it is not a wildcard (0.0.0.0, ::), plus any
    explicit ``--allowed-host`` entries.
    """
    entries: list[str] = list(_LOOPBACK_HOSTS)
    if host and not _is_wildcard_host(host):
        entries.append(host)
    if allowed_hosts is not None:
        entries.extend(allowed_hosts)
    hosts: list[str] = []
    origins: list[str] = []
    for entry in entries:
        host_part, port_part = _normalize_allowed_host(entry)
        if port_part is None:
            _append_unique(hosts, f"{host_part}:*")
            _append_unique(hosts, host_part)
            for scheme in ("http", "https"):
                _append_unique(origins, f"{scheme}://{host_part}:*")
                _append_unique(origins, f"{scheme}://{host_part}")
        else:
            _append_unique(hosts, f"{host_part}:{port_part}")
            for scheme in ("http", "https"):
                _append_unique(origins, f"{scheme}://{host_part}:{port_part}")
    return hosts, origins


def configure_http(mcp, host: str, port: int, allowed_hosts: Iterable[str] | None = None) -> None:
    """Set the bind address and explicit Host/Origin allowlists together.

    FastMCP builds the loopback allowlist from the host passed to its constructor. ``--host`` and
    ``--allowed-host`` are applied later, so the allowlists are replaced with explicit lists before
    ``streamable_http_app()`` reads them.
    """
    from mcp.server.transport_security import TransportSecuritySettings

    hosts, origins = _allowed_http(host, allowed_hosts)
    mcp.settings.host = host
    mcp.settings.port = port
    mcp.settings.transport_security = TransportSecuritySettings(
        enable_dns_rebinding_protection=True,
        allowed_hosts=hosts,
        allowed_origins=origins,
    )


async def serve_http(mcp, app: ChronologApp, host: str, port: int, *,
                     allowed_hosts: Iterable[str] | None = None,
                     ready: Callable[[], None] | None = None) -> None:
    """Streamable HTTP. Session cleanup runs before a captured SIGTERM or SIGINT is raised again.

    uvicorn's ``serve()`` restores the previous signal handlers and re-raises the signal before
    returning, which kills the process inside ``serve()``. ``ready`` runs only after those handlers
    are installed.
    """
    import uvicorn
    import uvicorn.server

    class _Server(uvicorn.Server):
        @contextlib.contextmanager
        def capture_signals(self):
            if threading.current_thread() is not threading.main_thread():
                yield
                return
            original = {sig: signal.signal(sig, self.handle_exit) for sig in uvicorn.server.HANDLED_SIGNALS}
            try:
                yield
            finally:
                for sig, handler in original.items():
                    signal.signal(sig, handler)

        async def serve(self, sockets=None):
            with self.capture_signals():
                if ready is not None:
                    ready()
                await self._serve(sockets)

    configure_http(mcp, host, port, allowed_hosts=allowed_hosts)
    app.start_background()
    server = _Server(uvicorn.Config(
        mcp.streamable_http_app(),
        host=host,
        port=port,
        log_level=str(mcp.settings.log_level).lower(),
    ))
    try:
        await server.serve()
    finally:
        try:
            await app.shutdown()
        finally:
            for captured in reversed(server._captured_signals):
                signal.raise_signal(captured)


def main(argv: list[str] | None = None) -> None:
    """Start the server. Nothing connects to ChronoLog until a tool asks for it."""
    import anyio

    from chronomcp.backend import ChronologBackend, load_endpoints

    args = parse_args(argv)
    app = ChronologApp(
        ChronologBackend(load_endpoints(args.client_conf)),
        identity=args.identity,
        chronicle=args.chronicle,
        idle_close_s=args.idle_close_s,
        work_dir=args.work_dir,
        max_json_bytes=args.max_json_bytes,
        timeout_s=args.timeout,
        reconcile_margin_s=args.reconcile_margin_s,
    )
    mcp = build_mcp(app)
    if args.transport == "http":
        anyio.run(functools.partial(serve_http, mcp, app, args.host, args.port, allowed_hosts=args.allowed_host))
    else:
        anyio.run(serve_stdio, mcp, app)


if __name__ == "__main__":
    main()
