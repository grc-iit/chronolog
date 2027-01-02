"""ChronoLog MCP server: open, close, list, status, recall, latest, follow, search, checkpoint, remember, reconcile,
and task claims.

``MCPServer("chronolog")`` serves stdio and streamable HTTP. The process starts without a ChronoLog
stack; a tool whose backend is not connected returns verdict ``unbound``. Writable opens need
``--identity``. SIGTERM, SIGINT, and stdin EOF release every session and drop the state-file lock.

``_StdinLines`` gives ``serve_stdio`` a cancellable stdin reader while the client keeps stdin open.
"""
from __future__ import annotations

import argparse
import asyncio
import concurrent.futures
import contextlib
import copy
import fcntl
import functools
import ipaddress
import itertools
import logging
import math
import os
import pathlib
import re
import secrets
import signal
import sys
import threading
import time
from typing import Annotated, Any, Awaitable, Callable, Iterable, TextIO

from pydantic import BeforeValidator, WithJsonSchema

from chronomcp import __version__
from chronomcp.backend import (
    Backend,
    BackendUnbound,
    CL_ERR_DEADLINE_EXCEEDED,
    CL_ERR_DESTROY_PENDING,
    CL_ERR_NO_KEEPERS,
    CL_ERR_NO_PLAYERS,
    CL_ERR_NOT_ACQUIRED,
    CL_ERR_NOT_EXIST,
    CL_ERR_OUTCOME_UNCONFIRMED,
    CL_ERR_QUERY_TIMED_OUT,
    CL_ERR_RPC_CAPACITY,
    CL_ERR_SHUTDOWN_INCOMPLETE,
    CL_SUCCESS,
    DEFAULT_WRITE_ATTEMPTS,
    Position,
    DEFAULT_WRITE_TIMEOUT_MS,
    RELEASE_SETTLED_STATUSES,
    describe,
    verdict_of,
)
from chronomcp.envelope import decode
from chronomcp.follow import Gathered, Sub, follow as follow_stories, shape_follow
from chronomcp.instance import Instance, InstanceError, LeaseError, START_TIMEOUT_S, resolved_portal
from chronomcp.reads import START_HINT, _TIMED_OUT, _bounded, latest as read_latest, recall as read_recall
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
    event_id_json,
    finalize_result,
    fit_groups,
    format_event,
    json_size,
    result,
)
from chronomcp.search import SearchAnswer, SearchFailed, SearchResult, search
from chronomcp.search_query import SearchQuery, parse_search, short_repr
from chronomcp.state import State, StateError, processed_key
from chronomcp.tasks import TaskService
from chronomcp.tokens import context_id, decode_follow, decode_ref, encode_checkpoint, encode_ref

# Stories a search verdict names; not_covered lists them all.
_NAMED_STORIES = 5
LABEL = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,63}")


def _keep_time_arg(value: Any) -> Any:
    """Keep a JSON integer as an int. Coercing it to a string would hide double rounding."""
    if value is None or isinstance(value, str):
        return value
    if isinstance(value, int) and not isinstance(value, bool):
        return value
    raise ValueError("pass the time as a decimal string")


# Published schema is string only. Runtime still accepts an integer so time_bound can refuse one
# above 2^53. Pydantic 2.14 does not coerce an int to str here; a plain str annotation would reject it.
_TIME_BOUND_DESCRIPTION = "pass as a string: a decimal string of int64 nanoseconds, or RFC 3339"
_TimeArg = Annotated[
    str | int | None,
    BeforeValidator(_keep_time_arg),
    WithJsonSchema({"anyOf": [{"type": "string"}, {"type": "null"}], "description": _TIME_BOUND_DESCRIPTION}),
]
# "now" is accepted only as until, in recall (_recall_start) and latest (_latest_upper).
_UntilArg = Annotated[
    str | int | None,
    BeforeValidator(_keep_time_arg),
    WithJsonSchema({
        "anyOf": [{"type": "string"}, {"type": "null"}],
        "description": _TIME_BOUND_DESCRIPTION + ', or "now"',
    }),
]
DEFAULT_IDLE_S = 1800.0
DEFAULT_IDLE_JOIN_S = 5.0
DEFAULT_TIMEOUT_S = 10.0
DEFAULT_SHUTDOWN_BUDGET_S = 5.0
DEFAULT_SHUTDOWN_RETRY_PAUSE_S = 0.05
STOPPED_LOOP_GRACE_S = 0.5
HTTP_TRANSPORT = "streamable-http"
INSTANCE_ACTIONS = ("up", "down", "restart_keeper", "attach", "detach")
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
    """Map the CLI transport to the MCP SDK transport name."""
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


async def _in_daemon_thread(name: str, call: Callable[[], Any]) -> Any:
    """Run ``call`` in a daemon thread, which a stopping server does not wait for, unlike to_thread."""
    fut: concurrent.futures.Future[Any] = concurrent.futures.Future()

    def run() -> None:
        try:
            value = call()
        except BaseException as exc:
            fut.set_exception(exc)
        else:
            fut.set_result(value)

    threading.Thread(target=run, name=name, daemon=True).start()
    return await _await_cfuture(fut)


def _context_tool(method: Callable[..., Any]) -> Callable[..., Any]:
    """Count a context tool while it runs: ``instance_control`` refuses ``down`` and ``detach`` then.
    Every public ``context_*`` coroutine of ``ChronologApp`` needs it."""

    @functools.wraps(method)
    async def counted(self: "ChronologApp", *args: Any, **kwargs: Any) -> Any:
        with self._lock:
            self._active_tools += 1
        try:
            return await method(self, *args, **kwargs)
        finally:
            with self._lock:
                self._active_tools -= 1

    counted.counts_as_context_tool = True
    return counted


class _OtherDeployment(BackendUnbound):
    """The client configuration does not name the deployment of the work directory."""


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
        self._wall_ns = wall_ns or time.time_ns
        self._lock = threading.Lock()
        self._sessions: dict[str, _Session] = {}
        self._orphan_holds: dict[int, _OrphanHold] = {}
        self._stop = threading.Event()
        self._shut = False
        self._instance = Instance(work_dir, identity)
        self._active_tools = 0
        # The instance_control call that owns the flag, or None. Only that id's completion clears it.
        self._control_op: int | None = None
        self._control_seq = 0
        self._connecting = threading.Lock()
        self._teardown_task: asyncio.Task[None] | None = None
        # Guarded by _lock. Disconnect can outlive the asyncio task waiting for it.
        self._disconnect_future: concurrent.futures.Future[int] | None = None
        self._interrupted_teardown: asyncio.Task[None] | None = None
        # Runs chronolog-instance down. Not an asyncio task: closing the loop does not cancel it.
        # _stop_thread, _stop_op, and _stop_issued are all guarded by self._lock.
        self._stop_thread: threading.Thread | None = None
        self._stop_op: int | None = None
        self._stop_issued: threading.Event | None = None
        self.idle_thread: threading.Thread | None = None
        self.state: State | None = None
        self.state_error: str | None = None
        # The key of the deployment the backend is connected to (see _deployment_key). None before
        # the first connection.
        self.deployment: str | None = None
        if identity:
            try:
                self.state = State.open(identity, home=home)
            except StateError as error:
                self.state_error = error.verdict
        backend.uses_task_helper = self._write_refused() is None  # as claiming and finishing a task
        self._remember = RememberService(
            self,
            wall_ns=wall_ns,
            reconcile_margin_s=reconcile_margin_s,
            write_timeout_ms=write_timeout_ms,
            write_attempts=write_attempts,
            reconcile_page_size=reconcile_page_size,
        )
        self._tasks = TaskService(self)
        # Follow's own clock. Idle close keeps ``_monotonic``. Tests replace these two.
        self._follow_clock = time.monotonic
        self._follow_sleep = asyncio.sleep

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

    def _ensure_teardown_task(self, *, budget_s: float | None = None) -> asyncio.Task[None]:
        """Start or return the single in-flight teardown task on the running event loop."""
        loop = asyncio.get_running_loop()
        task = self._teardown_task
        if task is None or task.done() or task.get_loop() is not loop:
            task = loop.create_task(self._shutdown_once(budget_s=budget_s))
            self._teardown_task = task
        return task

    async def _wait_stop_issued(self) -> None:
        """Wait for an admitted down to launch chronolog-instance down or fail to start."""
        with self._lock:
            issued = self._stop_issued
        if issued is not None and not issued.is_set():
            await _in_daemon_thread("chronolog-mcp-wait-stop", issued.wait)

    async def shutdown(self, *, budget_s: float | None = None) -> None:
        """Release every open session, flush state, disconnect, and drop the identity lock.

        Recoverable release and Disconnect failures are retried within a bounded budget. If
        teardown is still unsettled when the budget expires, unresolved stories and errors are
        reported on stderr, the identity lock stays held, and a later shutdown() can still retry.
        Concurrent callers on the same event loop join the active teardown instead of racing it,
        and shutdown waits for any admitted down to launch its stop subprocess.
        """
        try:
            with self._lock:
                stopping = self._stop_issued is not None
            if not self._shut and not stopping:
                task = self._ensure_teardown_task(budget_s=budget_s)
                await asyncio.shield(task)
        finally:
            await self._wait_stop_issued()

    async def _shutdown_once(self, *, budget_s: float | None = None) -> None:
        if self._shut:
            return
        self._stop.set()
        thread = self.idle_thread
        if thread is not None and thread is not threading.current_thread() and thread.is_alive():
            await asyncio.to_thread(thread.join, DEFAULT_IDLE_JOIN_S)

        budget = max(0.0, float(self.shutdown_budget_s if budget_s is None else budget_s))
        pause = max(0.0, float(self.shutdown_retry_pause_s))
        start = time.monotonic()
        deadline = start + budget
        release_deadline = start + budget * 0.5
        wait_cutoff = deadline if budget > 0 else start + max(0.0, float(self.timeout_s))
        await self._remember.drain(start + budget * 0.25)

        release_errors: dict[str, str] = {}
        state_error: str | None = None
        while True:
            if time.monotonic() >= release_deadline:
                break
            with self._lock:
                pending_sessions = [session for session in self._sessions.values() if not session.closed]
                pending_orphans = [orphan for orphan in self._orphan_holds.values() if not orphan.released]
            if not pending_sessions and not pending_orphans:
                break
            retryable_left = False
            unbound = False
            deadline_hit = False
            for session in pending_sessions:
                story_key = f"{session.chronicle}/{session.story}"
                try:
                    outcome = await self._close_session(
                        session, require_idle=False, join_inflight=True,
                        start_deadline=release_deadline, wait_deadline=wait_cutoff,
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
                            orphan, join_inflight=True,
                            start_deadline=release_deadline, wait_deadline=wait_cutoff,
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

        with self._lock:
            inflight = [s.close_future for s in self._sessions.values() if s.close_future is not None]
            inflight.extend(o.close_future for o in self._orphan_holds.values() if o.close_future is not None)
        for fut in inflight:
            remaining = wait_cutoff - time.monotonic()
            if remaining <= 0:
                break
            try:
                await asyncio.wait_for(_await_cfuture(fut), timeout=remaining)
            except Exception:
                pass

        # Flush recovery state before Disconnect.
        if self.state is not None and self.state.writable:
            try:
                await asyncio.to_thread(self.state.fsync)
            except (StateError, OSError) as exc:
                state_error = exc.verdict if isinstance(exc, StateError) else (exc.strerror or str(exc))

        disconnect_status = CL_SUCCESS
        backend_clock = getattr(self.backend, "_monotonic", time.monotonic)
        disconnect_attempt = 0
        while True:
            if disconnect_attempt > 0 and time.monotonic() >= deadline:
                break
            remaining = max(0.0, deadline - time.monotonic())
            drain_deadline = backend_clock() + remaining
            disconnect = self._start_disconnect(drain_deadline)
            if disconnect is None:
                return  # The stop thread took over from this teardown task.
            disconnect_status = await _await_cfuture(disconnect)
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

        if not self.backend.teardown_settled:
            self._report_unresolved_teardown(release_errors, disconnect_status, state_error)
            return

        # Last: while the lease is held, a `down` elsewhere still counts this connection.
        await _in_daemon_thread("chronolog-mcp-detach", self._instance.detach)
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

    def _start_disconnect(self, deadline: float) -> concurrent.futures.Future[int] | None:
        """Submit Disconnect and keep its result accessible if the teardown loop stops."""
        done: concurrent.futures.Future[int] = concurrent.futures.Future()

        def disconnect() -> None:
            try:
                done.set_result(self.backend._close_sync(deadline))
            except BaseException as exc:
                done.set_exception(exc)

        with self._lock:
            if self._interrupted_teardown is asyncio.current_task():
                return None
            asyncio.get_running_loop().run_in_executor(None, disconnect)
            self._disconnect_future = done
        return done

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

    @_context_tool
    async def context_open(self, name: str | None = None, ref_token: str | None = None, agent: str = "self",
                           create: bool = False, access: str = "read_write", resume: bool = False,
                           checkpoint_id: str | None = None) -> str:
        """Acquire a story and return a session_handle. ``read_only`` acquires too and refuses writes."""
        with self._lock:
            if self._shut or self._stop.is_set():
                # Admission is already closed. Answer before any state lookup: a missing checkpoint
                # would otherwise be not_found while detach or down is tearing the server down.
                return self._fail("unbound", self._closed_reason() or "the server is shutting down")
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
        refused = self._write_refused() if access == "read_write" else None
        if refused is not None:
            return refused
        if (resume or checkpoint_id is not None) and not self.identity:
            text = "resume needs a stable --identity (CHRONOLOG_MCP_IDENTITY)"
            return self._fail(text, text)
        if checkpoint_id is not None:
            # Before the lookup: an open context refuses any checkpoint, a missing one included.
            with self._lock:
                if self._find(agent, chronicle, story, access) is not None:
                    return self._open_at_checkpoint_refused(agent, chronicle, story, access)
        if resume or checkpoint_id is not None:
            # A saved position counts only for the deployment it was saved against, which is known
            # once the backend is connected.
            refused = await self._require_connected()
            if refused is not None:
                return refused
        try:
            # In a thread: the state lock can be held across an fsync.
            processed = await asyncio.to_thread(self._lookup_processed, agent, chronicle, story, resume, checkpoint_id)
        except _ForeignCheckpoint as exc:
            return self._fail("invalid_argument", str(exc))
        except LookupError as exc:
            return self._fail("not_found", str(exc))
        except StateError as exc:
            return self._fail(exc.verdict, exc.verdict)
        while True:
            response = await self._open_once(
                agent, chronicle, story, access, create, processed, resume=resume and checkpoint_id is None,
                at_checkpoint=checkpoint_id is not None,
            )
            if response is not None:
                return response

    async def _open_once(self, agent: str, chronicle: str, story: str, access: str, create: bool,
                         processed: Any, *, resume: bool, at_checkpoint: bool = False) -> str | None:
        """Reuse the open session or acquire and publish a new one. None: the session to reuse was
        closed meanwhile, start over. ``at_checkpoint`` refuses to reuse an open session: it would
        keep its own position, not the checkpoint's.

        Once acquired, the hold token has one owner at every await: this call, until it is handed to
        an orphan record or to a session. A session is published only by the step that returns its
        handle, so a call that is cancelled or fails cannot leave one behind.
        """
        resumed = processed if resume else None
        with self._lock:
            reusable = self._touch_existing(agent, chronicle, story, access) is not None
        if reusable:
            recovery = await self._recovery_ids(agent, chronicle, story)
            response = self._reuse(agent, chronicle, story, access, recovery, resumed,
                                   at_checkpoint=at_checkpoint)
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
        return self._reuse(agent, chronicle, story, access, recovery, resumed, at_checkpoint=at_checkpoint)

    def _closed_reason(self) -> str | None:
        """Why this server can no longer connect or admit operations. None while admission is open."""
        if self.backend.state == "closed":
            return self.backend.unbound_reason or "the backend was closed; restart the MCP server to connect again"
        if self._shut or self._stop.is_set():
            return "the server is shutting down; restart the MCP server to connect again"
        return None

    def _refusal(self) -> str | None:
        """Why no handle may be returned now: the backend holds nothing any more, or this server is
        stopping. None when neither is so. Caller holds ``_lock``."""
        reason = self.backend.unbound_reason
        if reason is None and (self._shut or self._stop.is_set()):
            return "the server is shutting down"
        return reason

    def _open_at_checkpoint_refused(self, agent: str, chronicle: str, story: str, access: str) -> str:
        return self._fail(
            "invalid_argument",
            f"{chronicle}/{story} is already open for agent {agent!r} ({access}); "
            "close it before opening it at a checkpoint",
        )

    def _touch_existing(self, agent: str, chronicle: str, story: str, access: str) -> _Session | None:
        """The open session for this context, marked as used now. Caller holds ``_lock``."""
        existing = self._find(agent, chronicle, story, access)
        if existing is not None:
            existing.last_used = self._monotonic()
        return existing

    def _reuse(self, agent: str, chronicle: str, story: str, access: str,
               recovery: tuple[list[str], list[str]], resumed: Any, *, at_checkpoint: bool = False) -> str | None:
        """Answer with the session that is open now, or None when there is none. With
        ``at_checkpoint``, an open session is refused instead."""
        with self._lock:
            refused = self._refusal()
            if refused is not None:
                return self._fail("unbound", refused)
            existing = self._touch_existing(agent, chronicle, story, access)
            if existing is None:
                return None
            if at_checkpoint:
                return self._open_at_checkpoint_refused(agent, chronicle, story, access)
            _advance_processed(existing, resumed)
            return self._opened(existing, recovery, already_open=True)

    @_context_tool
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
                              start_deadline: float | None = None,
                              wait_deadline: float | None = None) -> _CloseOutcome | None:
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
                    args=(orphan, fut, start_deadline),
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
        if wait_deadline is None:
            return await _await_cfuture(fut)
        remaining = wait_deadline - time.monotonic()
        if remaining <= 0:
            return _CloseOutcome("", settled=False, deadline_exceeded=True)
        try:
            return await asyncio.wait_for(_await_cfuture(fut), timeout=remaining)
        except asyncio.TimeoutError:
            return _CloseOutcome("", settled=False, deadline_exceeded=True)

    def _run_orphan_worker(self, orphan: _OrphanHold, fut: concurrent.futures.Future[_CloseOutcome],
                           start_deadline: float | None = None) -> None:
        try:
            outcome = self._finish_orphan_sync(orphan, start_deadline)
        except BaseException as exc:
            with self._lock:
                if orphan.close_future is fut:
                    orphan.close_future = None
            if not fut.done():
                fut.set_exception(exc)
            return
        if not fut.done():
            fut.set_result(outcome)

    def _finish_orphan_sync(self, orphan: _OrphanHold, start_deadline: float | None) -> _CloseOutcome:
        try:
            status = self.backend.release_hold_sync(
                orphan.chronicle, orphan.story, orphan.hold_token, start_deadline=start_deadline)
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
            if status is None:
                return _CloseOutcome("", settled=False, deadline_exceeded=True)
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
                             start_deadline: float | None = None,
                             wait_deadline: float | None = None) -> _CloseOutcome | None:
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
                    args=(session, fut, start_deadline, prev_attempted),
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
        if wait_deadline is None:
            return await _await_cfuture(fut)
        remaining = wait_deadline - time.monotonic()
        if remaining <= 0:
            return _CloseOutcome("", settled=False, deadline_exceeded=True)
        try:
            return await asyncio.wait_for(_await_cfuture(fut), timeout=remaining)
        except asyncio.TimeoutError:
            return _CloseOutcome("", settled=False, deadline_exceeded=True)

    def _run_close_worker(self, session: _Session, fut: concurrent.futures.Future[_CloseOutcome],
                          start_deadline: float | None, prev_attempted: bool) -> None:
        try:
            outcome = self._finish_close_sync(session, start_deadline)
        except BaseException as exc:
            with self._lock:
                if session.close_future is fut:
                    session.close_future = None
            if not fut.done():
                fut.set_exception(exc)
            return
        if outcome.deadline_exceeded:
            with self._lock:
                if session.close_future is fut:
                    session.close_future = None
                    session.release_attempted = prev_attempted
        if not fut.done():
            fut.set_result(outcome)

    def _finish_close_sync(self, session: _Session, start_deadline: float | None) -> _CloseOutcome:
        with self._lock:
            already_released = session.release_settled
        if not already_released:
            try:
                status = self.backend.release_hold_sync(
                    session.chronicle, session.story, session.hold_token, start_deadline=start_deadline)
            except BackendUnbound as exc:
                with self._lock:
                    session.close_future = None
                return _CloseOutcome(
                    self._fail("unbound", str(exc)),
                    settled=False,
                    error=str(exc),
                    unbound=True,
                )
            if status is None:
                return _CloseOutcome("", settled=False, deadline_exceeded=True)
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

    @_context_tool
    async def context_list(self, chronicle: str | None = None) -> str:
        """ShowStories for one chronicle. Metadata only: a name and a ref_token, no acquisition."""
        chronicle = self.chronicle if chronicle is None else chronicle
        error = _label_error(chronicle, "chronicle")
        if error:
            return self._fail("invalid_argument", error)
        try:
            await self._connect()
            listed = await self.backend.list_stories(chronicle)
        except BackendUnbound as exc:
            return self._fail("unbound", str(exc))
        if listed.status != CL_SUCCESS:
            return self._from_status(listed.status, f"chronicle {chronicle!r}")
        stories = [{"name": story, "ref_token": encode_ref(chronicle, story)} for story in listed.stories]
        return self._ok("ok", chronicle=chronicle, stories=stories)

    @_context_tool
    async def context_search(self, chronicle: str | None = None, stories: list | None = None,
                             kinds: list | None = None, actors: list | None = None,
                             attributes: dict | None = None, link_to: list | None = None,
                             event_ids: list | None = None, since: _TimeArg = None, until: _UntilArg = None,
                             max_results: int = 20, max_json_bytes: int | None = None,
                             view: str = "compact") -> str:
        """Search every story of a chronicle. Needs no session, identity or writable state.

        A call that did not search answers answer_complete false, unlike the other tools: agents check
        that field before they conclude that nothing exists.
        """
        deadline = self._tool_deadline()
        now_ns = self._wall_ns()
        try:
            query = parse_search(
                chronicle, stories, kinds, actors, attributes, link_to, event_ids, since, until, max_results,
                max_json_bytes, view, default_chronicle=self.chronicle, now_ns=now_ns,
            )
        except ValueError as exc:
            return self._search_fail("invalid_argument", str(exc), max_json_bytes)
        try:
            # A connect that outlives the deadline is left running; a later tool finds its connection.
            if await _bounded(self._connect(), deadline) is _TIMED_OUT:
                return self._search_refused(CL_ERR_DEADLINE_EXCEEDED, query.chronicle, max_json_bytes)
            answer = await search(self.backend, query, deadline=deadline, now_ns=now_ns,
                                  on_orphan=self._register_orphan, on_orphan_settled=self._clear_orphan)
        except BackendUnbound as exc:
            return self._search_fail("unbound", str(exc), max_json_bytes)
        except SearchFailed as exc:
            if exc.text == describe(exc.status):
                return self._search_refused(exc.status, query.chronicle, max_json_bytes)
            return self._search_fail(verdict_of(exc.status), exc.text, max_json_bytes)
        budget = self.max_json_bytes if query.max_json_bytes is None else query.max_json_bytes
        return _finish_search(query, answer, now_ns, budget)

    @_context_tool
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
            deployment=self.deployment,
        )

    @_context_tool
    async def context_recall(self, session_handle: str, cursor: str | None = None, start: str | None = None,
                             end: str | None = None, since: _TimeArg = None,
                             until: _UntilArg = None, max_events: int = DEFAULT_MAX_EVENTS,
                             max_json_bytes: int | None = None, max_read_calls: int = 32,
                             view: str = "compact") -> str:
        """One forward page of a story. An omitted end stays at the first page's frontier.

        since: pass as a string: a decimal string of int64 nanoseconds, or RFC 3339.
        until: pass as a string: a decimal string of int64 nanoseconds, or RFC 3339, or "now".
        """
        borrowed = self._borrow_story(session_handle)
        if isinstance(borrowed, str):
            return borrowed
        refused = await self._require_connected()
        if refused is not None:
            return refused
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

    @_context_tool
    async def context_latest(self, session_handle: str, n: int = 10, before: str | None = None,
                             until: _UntilArg = None, max_json_bytes: int | None = None,
                             max_read_calls: int = 32, view: str = "compact") -> str:
        """The last n events before a bound. read_only uses playback the same way read_write does.

        until: pass as a string: a decimal string of int64 nanoseconds, or RFC 3339, or "now".
        """
        borrowed = self._borrow_story(session_handle)
        if isinstance(borrowed, str):
            return borrowed
        refused = await self._require_connected()
        if refused is not None:
            return refused
        chronicle, story, hold_token = borrowed
        budget = self.max_json_bytes if max_json_bytes is None else max_json_bytes
        try:
            text = await read_latest(
                self.backend, chronicle, story, n=n, before=before, until=until, max_json_bytes=budget,
                max_read_calls=max_read_calls, view=view, deadline=self._data_deadline(),
                tool_deadline=self._tool_deadline(), hold_token=hold_token, now_ns=time.time_ns,
                observe=self._observe_read(chronicle, story),
            )
        except ValueError as exc:
            return self._fail("invalid_argument", str(exc))
        except BackendUnbound as exc:
            return self._fail("unbound", str(exc))
        return self._deliver(session_handle, hold_token, text)

    @_context_tool
    async def context_follow(self, subscriptions: list, timeout_s: float = 10,
                             max_events: int = DEFAULT_MAX_EVENTS, max_json_bytes: int | None = None,
                             view: str = "compact") -> str:
        """Tail each subscription in turn until any has events or the shared deadline passes."""
        try:
            timeout, budget, limit, view = self._follow_args(timeout_s, max_events, max_json_bytes, view)
            subs = self._follow_subs(subscriptions)
        except _ServerClosed as exc:
            return self._fail("unbound", str(exc))
        except ValueError as exc:
            return self._fail("invalid_argument", str(exc))
        refused = await self._require_connected()
        if refused is not None:
            return refused
        try:
            gathered = await follow_stories(
                self.backend, subs, timeout_s=timeout, max_events=limit, clock=self._follow_clock,
                sleep=self._follow_sleep, observe=self._observe_follow(),
            )
        except BackendUnbound as exc:
            return self._fail("unbound", str(exc))
        return self._finish_follow(gathered, budget, view)

    def _follow_args(self, timeout_s: Any, max_events: Any, max_json_bytes: Any,
                     view: Any) -> tuple[float, int, int, str]:
        if isinstance(timeout_s, bool) or not isinstance(timeout_s, (int, float)):
            raise ValueError("timeout_s must be a number of seconds greater than 0 and at most 60")
        if not math.isfinite(timeout_s) or not 0 < float(timeout_s) <= 60:
            raise ValueError("timeout_s must be a number of seconds greater than 0 and at most 60")
        if view not in ("compact", "full"):
            raise ValueError("view must be compact or full")
        limit = bound(max_events, 1, 262144, "max_events")
        if max_json_bytes is None:
            budget = self.max_json_bytes
        else:
            budget = bound(max_json_bytes, MIN_JSON_BYTES, MAX_JSON_BYTES, "max_json_bytes")
        return float(timeout_s), budget, limit, view

    def _follow_subs(self, subscriptions: Any) -> list[Sub]:
        """Resolve sessions and tokens. No connect and no tail: a bad argument must not read."""
        if not isinstance(subscriptions, list) or not subscriptions:
            raise ValueError("subscriptions must be a non-empty list")
        seen: set[str] = set()
        subs: list[Sub] = []
        with self._lock:
            closed = self._closed_reason()
            if closed is not None:
                raise _ServerClosed(closed)
            for item in subscriptions:
                if not isinstance(item, dict):
                    raise ValueError("each subscription must be an object with session_handle")
                # A token under another name would be dropped, and the wait would start at now.
                unknown = next((name for name in item if name not in ("session_handle", "from")), None)
                if unknown is not None:
                    raise ValueError(f"unknown field {unknown!r}: a subscription is {{session_handle, from}}; "
                                     "pass a next_follow_token as from")
                handle = item.get("session_handle")
                if not isinstance(handle, str) or not handle:
                    raise ValueError("session_handle must be a string")
                if handle in seen:
                    raise ValueError(f"duplicate session_handle {handle!r}")
                seen.add(handle)
                session = self._sessions.get(handle)
                if session is None or session.closed or session.release_attempted:
                    raise ValueError(f"unknown session_handle {handle!r}")
                context = context_id(session.chronicle, session.story)
                mode, given = _follow_from(item.get("from", "now"), context)
                session.last_used = self._monotonic()
                subs.append(Sub(handle, session.chronicle, session.story, context, session.hold_token, mode, given))
        return subs

    def _observe_follow(self):
        async def observe(chronicle: str, story: str, status: int, frontier: int,
                          holding: list[tuple[str, str]]) -> None:
            await self.observe_frontier(chronicle, story, frontier, status=status, holding_back=holding)

        return observe

    def _finish_follow(self, gathered: Gathered, budget: int, view: str) -> str:
        """Shape, then accept the JSON only if the sessions still hold. No await after the check."""
        dropped: set[str] = set()
        while True:
            text = shape_follow(gathered, dropped, budget, view)
            with self._lock:
                refused = self._refusal()
                if refused is not None:
                    return self._fail("unbound", refused)
                current: set[str] = set()
                held = 0
                for sub in gathered.subs:
                    session = self._sessions.get(sub.handle)
                    still = (session is not None and not session.closed and not session.release_attempted
                             and session.hold_token == sub.hold_token)
                    if still:
                        held += 1
                    else:
                        current.add(sub.handle)
                if held == 0:
                    return finalize_result(
                        result(verdict_of(CL_ERR_NOT_ACQUIRED), False, message="session closed; open it again",
                               session_handle=None, holding_back=[], events=[]),
                        self.max_json_bytes,
                    )
                if current == dropped:
                    return text
                dropped = current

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
            closed = self._closed_reason()
            if closed is not None:
                return self._fail("unbound", closed)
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

    def _write_refused(self) -> str | None:
        """The answer to a tool that writes, unless this server holds a stable identity it may write for."""
        text = None
        if not self.identity:
            text = "writable tools need a stable --identity (CHRONOLOG_MCP_IDENTITY)"
        elif self.state_error:
            text = self.state_error
        elif self.state is not None and not self.state.writable:
            text = self.state.verdict or (
                f"identity lock held by pid {self.state.holder_pid or os.getpid()}; state is read-only")
        return None if text is None else self._fail(text, text)

    # Task claims

    @_context_tool
    async def context_task_claim(self, task: str | None = None, type: str | None = None,
                                 parameters: dict | None = None, steps: dict | None = None, minutes: float = 10,
                                 note: str = "", after: int | None = None, agent: str = "self",
                                 chronicle: str | None = None) -> str:
        """Claim a task and look for an earlier outcome of it. Only verdict ``start`` allows the work."""
        return await self._tasks.claim(task, type, parameters, steps, minutes, note, after, agent, chronicle)

    @_context_tool
    async def context_task_extend(self, task: str, number: int, minutes: float, note: str | None = None,
                                  agent: str = "self", chronicle: str | None = None) -> str:
        """Extend the agent's own task claim. ``note`` None keeps the saved note."""
        return await self._tasks.extend(task, number, minutes, note, agent, chronicle)

    @_context_tool
    async def context_task_end(self, task: str, number: int, outcome: str, event_id: dict | None = None,
                               error_type: str | None = None, text: str | None = None, agent: str = "self",
                               chronicle: str | None = None) -> str:
        """End the agent's own task claim as done, failed or released."""
        return await self._tasks.end(task, number, outcome, event_id, error_type, text, agent, chronicle)

    @_context_tool
    async def context_tasks(self, prefix: str = "", states: list | None = None, max_results: int = 100,
                            after: str | None = None, chronicle: str | None = None) -> str:
        """List the current claim of each task. Needs no identity."""
        return await self._tasks.list(prefix, states, max_results, after, chronicle)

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

    @_context_tool
    async def context_remember(self, session_handle: str, operation_id: str, content: str | dict[str, Any],
                               content_type: str | None = None, attributes: dict[str, Any] | None = None,
                               kind: str | None = None, links: list[dict[str, Any]] | None = None,
                               durability: str = "durable", trace_id: str | None = None,
                               span_id: str | None = None, resend_after_absent: bool = False) -> str:
        """Store one memory with two-point state fsync and per-(agent, story) serialization."""
        return await self._remember.context_remember(
            session_handle, operation_id, content, content_type, attributes, kind, links,
            durability, trace_id, span_id, resend_after_absent,
        )

    @_context_tool
    async def context_reconcile(self, session_handle: str, operation_ids: list[str] | None = None,
                                max_read_calls: int = DEFAULT_MAX_READ_CALLS) -> str:
        """Resolve unknown operations to LANDED, ABSENT, or UNKNOWN."""
        return await self._remember.context_reconcile(session_handle, operation_ids, max_read_calls)

    @_context_tool
    async def context_checkpoint(self, session_handle: str | None = None, processed: list | None = None) -> str:
        """Save processed follow tokens in the state file. A read_only session stores nothing."""
        with self._lock:
            closed = self._closed_reason()
            state = self.state
        if closed is not None:
            return self._fail("unbound", closed)
        if not self.identity or state is None:
            if self.state_error:
                return self._fail(self.state_error, self.state_error)
            text = "resume needs a stable --identity (CHRONOLOG_MCP_IDENTITY)"
            return self._fail(text, text)
        if not state.writable:
            text = state.verdict or (
                f"identity lock held by pid {state.holder_pid or os.getpid()}; state is read-only")
            return self._fail(text, text)
        if processed is None:
            processed = []
        if not isinstance(processed, list) or any(not isinstance(item, str) for item in processed):
            return self._fail("invalid_argument", "processed must be a list of follow tokens")
        try:
            plan = self._checkpoint_plan(session_handle, processed)
        except ValueError as exc:
            return self._fail("invalid_argument", str(exc))
        if plan is None:
            return self._ok("nothing persisted: read_only sessions are not checkpointed", stored="none",
                            checkpoint_id=None, sessions=[])
        checkpoint_id, contexts = plan

        def save() -> str:
            rows = [{"agent": item["agent"], "story": item["story"], "position": item["position"]}
                    for item in contexts]
            return state.save_checkpoint(rows, checkpoint_id)

        try:
            saved = await asyncio.to_thread(save)
        except StateError as exc:
            return self._fail(exc.verdict, exc.verdict)
        except OSError as exc:
            detail = exc.strerror or str(exc)
            return self._fail("error", f"checkpoint write failed: {detail}")
        with self._lock:
            for item in contexts:
                session = self._sessions.get(item["handle"])
                if (session is not None and not session.closed and not session.release_attempted
                        and session.hold_token == item["hold"]):
                    _advance_processed(session, item["position"])
        return self._ok("checkpoint durable", stored="durable", checkpoint_id=saved,
                        acknowledged=[item["position"]["token"] for item in contexts],
                        sessions=[item["handle"] for item in contexts])

    def _checkpoint_plan(self, session_handle: str | None, processed: list) -> tuple[str, list[dict[str, Any]]] | None:
        """The checkpoint id and rows to fsync, or None when every selected session is read_only.

        A read_only selection returns before any token is checked. Nothing is written on refusal.
        """
        with self._lock:
            if session_handle is None:
                chosen = [session for session in self._sessions.values()
                          if not session.closed and not session.release_attempted]
                if not chosen:
                    raise ValueError("no open session")
            else:
                if not isinstance(session_handle, str) or not session_handle:
                    raise ValueError("session_handle must be a string")
                session = self._sessions.get(session_handle)
                if session is None or session.closed or session.release_attempted:
                    raise ValueError(f"unknown session_handle {session_handle!r}")
                chosen = [session]
            writable = [session for session in chosen if session.access == "read_write"]
            if not writable:
                return None
            snapshot = [(session.handle, session.agent, session.chronicle, session.story, session.hold_token)
                        for session in writable]
        grouped: dict[str, list[tuple[str, str, int]]] = {}
        for handle, agent, chronicle, story, hold in snapshot:
            grouped.setdefault(context_id(chronicle, story), []).append((handle, agent, hold))
        if session_handle is None:
            parts = []
            for story, matches in grouped.items():
                if len(matches) < 2:
                    continue
                handles = ", ".join(item[0] for item in matches)
                parts.append(f"{story} ({handles})")
            if parts:
                raise ValueError("checkpoint is ambiguous without session_handle: " + "; ".join(parts))
        by_context = {story: matches[0] for story, matches in grouped.items()}
        if not processed:
            raise ValueError("processed must list a follow token for a read_write session")
        assigned: dict[str, tuple[tuple[str, str, int], Any, str]] = {}
        order: list[str] = []
        for text in processed:
            try:
                pos = decode_follow(text)
            except ValueError as exc:
                raise ValueError(str(exc)) from exc
            match = by_context.get(pos.story)
            if match is None:
                raise ValueError("a processed token belongs to no selected session")
            if pos.story not in assigned:
                order.append(pos.story)
            assigned[pos.story] = (match, pos, text)
        contexts = []
        for story_key in order:
            (handle, agent, hold), pos, text = assigned[story_key]
            contexts.append({
                "handle": handle,
                "agent": agent,
                "story": story_key,
                "hold": hold,
                "position": {
                    "token": text,
                    "time": str(pos.time),
                    "has_id": pos.has_id,
                    "client_id": str(pos.client_id),
                    "index": str(pos.index),
                },
            })
        return encode_checkpoint(contexts[0]["story"], secrets.token_hex(16)), contexts

    # Instance tools

    async def instance_list(self, probe: bool = False) -> str:
        """The deployment of this server's work directory, as one record."""
        try:
            status = await self._run_instance("status", *(["--probe"] if probe else []))
        except InstanceError as exc:
            return self._instance_reply("error", str(exc), instances=[])
        if not status["ok"]:
            return self._instance_reply(status["verdict"], status["message"], instances=[])
        return self._instance_reply("ok", None, instances=[self._instance_record(status)])

    async def instance_control(self, action: str, name: str = "default", create: bool = False,
                               keepers: int = 1, groups: int = 1, wal: bool = True, live_tail: bool = True,
                               keeper: int | None = None, force: bool = False,
                               on_last_detach: str | None = None, idle_grace_s: float | None = None) -> str:
        """Start, stop or repair the deployment, or connect to or leave it. ``create`` changes nothing."""
        if action not in INSTANCE_ACTIONS:
            return self._instance_reply("invalid_argument", f"action must be one of {', '.join(INSTANCE_ACTIONS)}")
        if on_last_detach is not None or idle_grace_s is not None:
            return self._instance_reply("unsupported", "on_last_detach and idle_grace_s are not supported: "
                                        "a deployment runs until instance_control action=down")
        if name != "default":
            return self._instance_reply("unsupported", "there are no named instances; a server controls only the "
                                        "deployment of its work directory, name=default")
        for value, what in ((keepers, "keepers"), (groups, "groups"), (keeper, "keeper")):
            if value is None and what == "keeper" and action != "restart_keeper":
                continue
            if isinstance(value, bool) or not isinstance(value, int) or value < 1:
                return self._instance_reply("invalid_argument", f"{what} must be an integer of at least 1")
        with self._lock:
            if self._control_op is not None:
                return self._instance_reply("busy", "another instance_control call is running")
            if action in ("down", "detach") and self._active_tools:
                return self._instance_reply("busy", "context tools are running; retry after they finish")
            if action == "detach":
                # Set with the check, so a tool that starts now is refused by _connect().
                self._stop.set()
            self._control_seq += 1
            op = self._control_seq
            self._control_op = op
        try:
            if action == "up":
                arguments = ["up", "--keepers", str(keepers), "--record-groups", str(groups)]
                arguments += ["--wal"] if wal else []
                arguments += ["--live-tail"] if live_tail else []
                return await self._instance_up(arguments)
            if action == "attach":
                return await self._instance_attach()
            if action == "restart_keeper":
                reply = await self._run_instance("restart-keeper", str(keeper), timeout=START_TIMEOUT_S)
                return self._instance_answer(reply)
            if action == "detach":
                return await self._instance_detach()
            return await self._instance_down(force, op)
        except InstanceError as exc:
            return self._instance_reply("error", str(exc))
        finally:
            with self._lock:
                # A newer operation may already own the flag. Once a down has started its stop
                # operation, that operation clears _control_op after both teardown and down finish.
                if self._control_op == op and self._stop_op != op:
                    self._control_op = None

    async def _instance_up(self, arguments: list[str]) -> str:
        closed = self._closed_reason()
        if closed is not None:
            return self._instance_reply("unbound", f"{closed}; nothing was started", changed=False)
        if self._elsewhere():
            return self._instance_reply("refused", f"{self._instance.lease_error}; nothing was started",
                                        changed=False)
        # Portal comparison runs inside chronolog-instance up under instance.lock so it uses the
        # exact locked state that decides whether to start (generated config if not stopped, else template).
        portal = self.backend.describe_endpoints()
        if portal:
            arguments = [*arguments, "--expect-portal", portal]
        reply = await self._run_instance(*arguments, timeout=START_TIMEOUT_S)
        if not reply["ok"]:
            if "difference" in reply:
                reply["message"] += ", or connect to it as it is with action=attach"
            return self._instance_answer(reply)
        return await self._instance_connect(reply, changed=reply["changed"])

    async def _instance_attach(self) -> str:
        closed = self._closed_reason()
        if closed is not None:
            return self._instance_reply("unbound", closed, changed=False)
        status = await self._run_instance("status")
        closed = self._closed_reason()
        if closed is not None:
            return self._instance_reply("unbound", closed, changed=False)
        if not status["ok"] or self.backend.state == "connected":
            if status["ok"] and self._elsewhere():
                return self._instance_reply("refused", self._instance.lease_error, changed=False,
                                            instance=self._instance_record(status))
            return self._instance_answer(status, changed=False)
        if status["state"] != "ready":
            return self._instance_reply("refused", f"the deployment is {status['state']}; only a ready one can be "
                                        "attached, see action=up", changed=False,
                                        instance=self._instance_record(status))
        return await self._instance_connect(status, changed=True)

    async def _instance_connect(self, reply: dict[str, Any], *, changed: bool) -> str:
        """Connect to the deployment ``reply`` found ready, and answer with its state after that."""
        changed = changed or self.backend.state != "connected"
        try:
            await self._connect(own=True)
        except _OtherDeployment as exc:
            return self._instance_reply("refused", str(exc), changed=reply.get("changed", False),
                                        instance=self._instance_record(reply))
        except BackendUnbound as exc:
            return self._instance_reply("unbound", str(exc), changed=reply.get("changed", False),
                                        instance=self._instance_record(reply))
        status = await self._run_instance("status")
        return self._instance_answer(status if status["ok"] else reply, changed=changed)

    async def _instance_detach(self) -> str:
        connected = self.backend.state == "connected"
        await self._teardown()
        if not self._shut:
            return self._instance_reply("error", "a story or the connection could not be released; "
                                        "call detach again", changed=False)
        return self._instance_reply("detached", self.backend.unbound_reason, changed=connected)

    async def _instance_down(self, force: bool, op: int) -> str:
        # Everything that can refuse is checked first: this server cannot connect again afterwards.
        status = await self._run_instance("status")
        if not status["ok"] or status["state"] == "stopped":
            return self._instance_answer(status, changed=False)
        record = self._instance_record(status)
        if status["operation"] is not None:
            command = status["operation"].get("command") or "another command"
            return self._instance_reply("busy", f"{command} is running", changed=False, instance=record)
        foreign = [holder for holder in status["attached"] if holder["lease"] != self._instance.lease]
        if foreign and not force:
            return self._instance_reply("refused", "other MCP servers are attached; detach them or use force=true",
                                        changed=False, attached=foreign, instance=record)
        with self._lock:
            if self._active_tools:
                return self._instance_reply("busy", "context tools are running; retry after they finish",
                                            changed=False)
            # Set with the check, so a tool that starts now is refused by _connect().
            self._stop.set()
        return await self._stop_deployment(force, op)

    async def _stop_deployment(self, force: bool, op: int) -> str:
        """Close sessions, flush state, disconnect, drop the lease, and only then run down.

        The stop thread is not an asyncio task and is started before teardown is awaited, so
        cancelling this caller or closing the event loop cannot skip ``down``. The thread waits
        for teardown while its loop runs. If teardown is interrupted it waits for any submitted
        Disconnect itself, or makes the call if teardown never reached it. ``_stop_issued`` lets
        shutdown wait for ``Popen``. ``_control_op`` stays owned until teardown and down have ended."""
        box: dict[str, Any] = {}
        teardown_done = threading.Event()
        stop_issued = threading.Event()
        pending = {"teardown": True, "stop": True}
        loop = asyncio.get_running_loop()
        task: asyncio.Task[None] | None = None if self._shut else self._ensure_teardown_task()
        teardown_ok = task is None
        thread: threading.Thread

        def finish(part: str) -> None:
            with self._lock:
                pending[part] = False
                if part == "stop":
                    if self._stop_thread is thread:
                        self._stop_thread = None
                    if self._stop_issued is stop_issued:
                        self._stop_issued = None
                if not pending["teardown"] and not pending["stop"]:
                    if self._control_op == op:
                        self._control_op = None
                    if self._stop_op == op:
                        self._stop_op = None

        def wait_for_teardown() -> None:
            stopped_at = None
            while not teardown_done.wait(0.05):
                if loop.is_closed():
                    break
                if loop.is_running():
                    stopped_at = None
                elif stopped_at is None:
                    stopped_at = time.monotonic()
                elif time.monotonic() - stopped_at >= STOPPED_LOOP_GRACE_S:
                    break

        def finish_interrupted_teardown(interrupted: asyncio.Task[None]) -> None:
            with self._lock:
                self._interrupted_teardown = interrupted
                disconnect = self._disconnect_future
            if not teardown_done.is_set():
                # If the loop resumes it must not start another teardown Disconnect.
                with contextlib.suppress(RuntimeError):
                    loop.call_soon_threadsafe(interrupted.cancel)
            try:
                if disconnect is None:
                    # The data-call drain has no time left. The native call still takes
                    # the metadata lock and uses its own RPC deadline.
                    self.backend._close_sync(self.backend._monotonic())
                else:
                    disconnect.result()
            except Exception as exc:
                self._write_stderr(f"chronolog-mcp: Disconnect failed during interrupted teardown: {exc}\n")
            finally:
                finish("teardown")

        def issue() -> None:
            try:
                wait_for_teardown()
                if task is not None and not teardown_ok:
                    finish_interrupted_teardown(task)
                # Idempotent when teardown has already dropped the lease after Disconnect.
                self._instance.detach()
                args = ("down", *(["--force"] if force else []))
                box["reply"] = self._instance.run(*args, on_start=stop_issued.set)
            except Exception as exc:
                box["error"] = exc
            finally:
                stop_issued.set()
                finish("stop")

        thread = threading.Thread(target=issue, name="chronolog-mcp-stop")
        with self._lock:
            self._stop_thread = thread
            self._stop_op = op
            self._stop_issued = stop_issued

        def on_teardown_done(done_task: asyncio.Task[None]) -> None:
            nonlocal teardown_ok
            teardown_ok = not done_task.cancelled() and done_task.exception() is None
            teardown_done.set()
            finish("teardown")

        if task is None:
            teardown_done.set()
            finish("teardown")
        else:
            task.add_done_callback(on_teardown_done)

        try:
            thread.start()
        except BaseException:
            stop_issued.set()
            finish("stop")
            raise
        if task is not None:
            await asyncio.shield(task)
        await asyncio.to_thread(thread.join)
        error = box.get("error")
        reply = box.get("reply")
        if error is not None and reply is None:
            raise error
        if not isinstance(reply, dict):
            raise InstanceError("the deployment stop did not answer")
        # Also when a release was not confirmed: the stop ends what it refers to.
        if not reply["ok"]:
            reply["message"] += "; this server has disconnected, restart it to connect again"
        elif reply["state"] == "stopping":
            reply["reason"] = "instance_list reports stopped, or why the stop failed"
        if not self._shut:
            reply["unreleased"] = sorted("/".join(key) for key in self.backend.held())
        return self._instance_answer(reply)

    async def _teardown(self) -> None:
        """shutdown() for ``detach`` and ``down``. A cancelled caller does not stop it half way."""
        await self.shutdown()

    def _elsewhere(self) -> bool:
        """Connected, but not to the deployment of the work directory."""
        return self.backend.state == "connected" and self._instance.lease is None

    async def _run_instance(self, *arguments: str, **options: Any) -> dict[str, Any]:
        return await _in_daemon_thread("chronolog-mcp-instance", lambda: self._instance.run(*arguments, **options))

    def _instance_record(self, status: dict[str, Any]) -> dict[str, Any]:
        """One deployment as the instance tools show it. It is this server's own, so always ``bound``;
        ``connected`` says whether the server has a connection to it and its lease."""
        record = {key: value for key, value in status.items()
                  if key not in ("ok", "command", "changed", "verdict", "message")}
        own = self._instance.lease
        for holder in record.get("attached", []):
            holder["self"] = holder["lease"] == own
        connected = self.backend.state == "connected" and own is not None
        if not connected:
            record["lease_error"] = (
                self._instance.lease_error
                or self._closed_reason()
                or self.backend.unbound_reason
                or "no attach lease"
            )
        elif self._instance.lease_error is not None:
            record["lease_error"] = self._instance.lease_error
        return {"id": str(self._instance.work_dir), "name": "default", "bound": True,
                "connected": connected, **record}

    def _instance_answer(self, reply: dict[str, Any], *, changed: bool | None = None) -> str:
        """The tool result for a chronolog-instance reply; a success has the state as its verdict."""
        if not reply["ok"]:
            fields = {"changed": False}
            if "state" in reply:
                fields["instance"] = self._instance_record(reply)
            return self._instance_reply(reply["verdict"], reply["message"], **fields)
        return self._instance_reply(reply["state"], reply.get("reason"),
                                    changed=reply.get("changed", False) if changed is None else changed,
                                    instance=self._instance_record(reply))

    def _instance_reply(self, verdict: str, message: str | None, **fields: Any) -> str:
        work_dir = self._instance.work_dir
        payload = result(verdict, True, message=message,
                         bound_instance_id=None if work_dir is None else str(work_dir), **fields)
        instance = payload.get("instance") or {}
        logs = [(instance.get("launch_logs") or {}, name) for name in instance.get("launch_logs") or {}]
        logs += [(holder, key) for holder, key in ((instance, "deploy_output"),
                                                   (instance.get("last_stop") or {}, "output")) if holder.get(key)]
        # Keep the end of every log: that is where a failed start says why. 64 bytes are for json_bytes.
        while json_size(payload) + 64 > self.max_json_bytes and any(holder[key] for holder, key in logs):
            payload["logs_trimmed"] = True
            for holder, key in logs:
                holder[key] = holder[key][(len(holder[key]) + 1) // 2:]
        return finalize_result(payload, self.max_json_bytes)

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

    async def _connect(self, *, own: bool = False) -> None:
        """Take the attach lease, then connect. Every connection of this server is made here.

        Raises BackendUnbound when there is no connection, and once ``detach``, ``down`` or a shutdown has
        begun. With ``own`` the connection must be to the work directory's deployment.
        """
        closed = self._closed_reason()
        if closed is not None:
            raise BackendUnbound(closed, permanent=True)
        # A connection is usable once its deployment key is bound: before that, recovery reads would
        # match no key, and a tool admitted in that window could miss a saved outcome.
        if self.backend.state == "connected" and self.deployment is not None and not (own and self._elsewhere()):
            return
        # One step in one thread: a cancelled caller cannot leave a connection without its lease.
        await _in_daemon_thread("chronolog-mcp-connect", lambda: self._connect_leased(own))

    def _connect_leased(self, own: bool) -> None:
        with self._connecting:
            closed = self._closed_reason()
            if closed is not None:
                raise BackendUnbound(closed, permanent=True)
            if self.backend.state != "connected":
                try:
                    leased = self._instance.claim(self.backend.describe_endpoints())
                except (InstanceError, LeaseError, OSError) as exc:
                    raise BackendUnbound(f"no attach lease: {exc}") from exc
                closed = self._closed_reason()
                if closed is not None:
                    if leased:
                        self._instance.release()
                    raise BackendUnbound(closed, permanent=True)
                if own and not leased:
                    raise _OtherDeployment(self._instance.lease_error)
                try:
                    asyncio.run(self.backend.connect())
                finally:
                    # An unconfirmed Connect keeps the lease until its Disconnect is settled.
                    if self.backend.teardown_settled:
                        self._instance.release()
                if self.backend.state == "connected":
                    self._bind_deployment(leased)
            else:
                if own and self._elsewhere():
                    raise _OtherDeployment(self._instance.lease_error)
                if self.deployment is None:
                    # Connected without passing through here (a test, or a bind that raised).
                    self._bind_deployment(self._instance.lease is not None)

    def _deployment_key(self, leased: bool) -> str:
        """The key that recovery records carry for the deployment just connected.

        With the work directory's lease it is the id ``deploy_local.sh`` keeps in
        ``visor/deployment-id``, which a restart keeps and ``--clean`` replaces. A missing or unreadable
        id gives a key no other connection shares, so no saved outcome is reused. Without the lease the
        backend is another deployment, known only by its portal.
        """
        if leased:
            deployment = self._instance.deployment_id()
            if deployment is not None:
                return f"deployment:{deployment}"
            return f"unknown:{secrets.token_hex(8)}"
        return f"portal:{resolved_portal(self.backend.describe_endpoints())}"

    def _bind_deployment(self, leased: bool) -> None:
        key = self._deployment_key(leased)
        if self.state is not None:
            self.state.bind(key)
        # Set last: a non-None key admits tools through the fast path in ``_connect``.
        self.deployment = key

    async def _require_connected(self) -> str | None:
        try:
            await self._connect()
        except BackendUnbound as exc:
            return self._fail("unbound", str(exc))
        return None

    async def _ensure_acquired(self, chronicle: str, story: str, create: bool) -> tuple[str | None, int]:
        await self._connect()
        if create:
            status = await self.backend.ensure_story(chronicle, story)
            if status != CL_SUCCESS:
                return self._from_status(status, f"no story {story!r} in chronicle {chronicle!r}"), 0
        else:
            # The acquire asks the visor only for a story not held here. The listing also notices a
            # story that is gone although an old hold of it is still counted.
            listed = await self.backend.list_stories(chronicle)
            if listed.status != CL_SUCCESS or story not in listed.stories:
                if listed.status != CL_SUCCESS and verdict_of(listed.status) != "not_found":
                    return self._from_status(listed.status, f"no story {story!r} in chronicle {chronicle!r}"), 0
                return self._fail("not_found", f"no story {story!r} in chronicle {chronicle!r}"), 0
        acquired = await self.backend.acquire_hold(
            chronicle, story, create=create, on_orphan=self._register_orphan, on_orphan_settled=self._clear_orphan,
        )
        if not create and acquired.status == CL_ERR_NOT_EXIST:
            return self._from_status(acquired.status, f"no story {story!r} in chronicle {chronicle!r}"), 0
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
            if found is None and state.foreign_checkpoint(checkpoint_id):
                raise _ForeignCheckpoint(
                    f"checkpoint {checkpoint_id!r} was saved against another deployment; "
                    "open without it or with a checkpoint from this deployment")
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

    def _search_fail(self, verdict: str, message: str | Callable[[Callable[[str], str]], str],
                     max_json_bytes: Any = None) -> str:
        """``_fail`` for context_search, whose failed call is not a complete answer.

        The call's byte limit holds when it is valid. A message with names is a function of how to
        show a name: they are whole unless the answer would not fit, and then cut.
        """
        try:
            budget = bound(max_json_bytes, MIN_JSON_BYTES, MAX_JSON_BYTES, "max_json_bytes")
        except ValueError:
            budget = self.max_json_bytes

        def answer(show: Callable[[str], str]) -> str:
            text = message if isinstance(message, str) else message(show)
            return finalize_result(result(verdict, False, message=text, session_handle=None), budget)

        whole = answer(repr)
        return whole if len(whole.encode("utf-8")) <= budget else answer(short_repr)

    def _search_refused(self, status: int, chronicle: str, max_json_bytes: Any) -> str:
        """``_from_status`` for context_search."""
        verdict = verdict_of(status)
        prefix = "" if verdict == "not_found" else f"{describe(status)}; "
        return self._search_fail(verdict, lambda show: f"{prefix}chronicle {show(chronicle)}", max_json_bytes)


def _search_row(chronicle: str, row: SearchResult, view: str) -> dict[str, Any]:
    decoded = decode(row.event)
    out = format_event(row.story, row.event.time, row.event.client_id, row.event.index, decoded, view,
                       token_story=context_id(chronicle, row.story))
    # In every view: a failure's fix is an attribute.
    out["attributes"] = decoded.attributes
    out["story"] = row.story
    out["final"] = row.final
    out["replaced_by"] = [
        {"chronicle": key.chronicle, **event_id_json(key.story, key.time, key.client_id, key.index)}
        for key in row.replaced_by
    ]
    return out


def _search_verdict(answer: SearchAnswer, query: SearchQuery, byte_cut: bool) -> str:
    """Name what is missing, so that the verdict alone never reads as "there is nothing"."""
    if answer.answer_complete:
        return "complete"
    parts = []
    if answer.not_covered:
        named = [f"{story} ({reason})" for story, reason in answer.not_covered[:_NAMED_STORIES]]
        more = len(answer.not_covered) - len(named)
        if more:
            named.append(f"and {more} more stories")
        parts.append(", ".join(named))
    if answer.has_more:
        cut = byte_cut or len(answer.results) >= query.max_results
        parts.append(f"{'results cut at' if cut else 'not searched before'} {answer.searched_from}")
    if not parts:
        return f"complete through {answer.searched_through}"
    return "incomplete: " + "; ".join(parts)


def _search_rows(chronicle: str, results: list[SearchResult], view: str, budget: int) -> dict[int, dict[str, Any]]:
    """Format rows by ``id``, newest time group first, until they exceed ``budget``.

    The newest group is always formatted whole.

    No answer holds an older group, and decoding its records, which may be very large, would block
    the event loop past the deadline.
    """
    rows: dict[int, dict[str, Any]] = {}
    size = 0
    newest = sorted(results, key=lambda row: row.event.time, reverse=True)
    for position, (_, group) in enumerate(itertools.groupby(newest, key=lambda row: row.event.time)):
        for row in group:
            rows[id(row)] = _search_row(chronicle, row, view)
            size += json_size(rows[id(row)])
            # An older group over the budget is never delivered, not even in part: fit_groups cuts between groups.
            if position and size > budget:
                break
        if size > budget:
            break
    return rows


def _finish_search(query: SearchQuery, answer: SearchAnswer, now_ns: int, budget: int) -> str:
    """Shape the answer, cutting whole time groups until it fits ``budget``."""
    rows = _search_rows(query.chronicle, answer.results, query.view, budget)

    def finalize(keep: int) -> dict[str, Any]:
        kept = answer
        if keep and keep < len(answer.results):
            # cut() drops rows, so each trial cuts a copy.
            kept = copy.copy(answer)
            kept.results = list(answer.results)
            kept.cut(keep)
        since, checked = kept.replacements_checked_from, kept.replacements_checked_through
        return result(
            _search_verdict(kept, query, len(kept.results) < len(answer.results)),
            kept.answer_complete, kept.has_more,
            searched_from=str(kept.searched_from), searched_through=str(kept.searched_through),
            replacements_checked_from=None if since is None else str(since),
            replacements_checked_through=None if checked is None else str(checked),
            not_covered=[{"story": story, "reason": reason} for story, reason in kept.not_covered],
            events=[rows[id(row)] for row in kept.results],
        )

    return fit_groups([rows[id(row)] for row in answer.results if id(row) in rows], budget, finalize)


def _recovery_story(chronicle: str, story: str) -> str:
    """State contexts are keyed by agent and story. The story slot carries the chronicle too."""
    return context_id(chronicle, story)


def _advance_processed(session: _Session, position: Any) -> None:
    """Merge a durable position into the session while holding the app lock."""
    if position is None:
        return
    old = processed_key(session.processed)
    new = processed_key(position)
    if old is None or (new is not None and new >= old):
        session.processed = position


class _ForeignCheckpoint(Exception):
    """The checkpoint exists, under another deployment key. The open answers invalid_argument."""


class _ServerClosed(Exception):
    """Admission is closed. The follow tool answers unbound, not invalid_argument."""


def _follow_from(origin: Any, context: str) -> tuple[str, Position | None]:
    """``now``, ``beginning``, or the TailPosition an f1 token names for this context."""
    if origin is None or origin == "now":
        return "now", None
    if origin == "beginning":
        return "beginning", None
    if not isinstance(origin, str):
        raise ValueError("from must be now, beginning, or an f1 token")
    try:
        pos = decode_follow(origin, expected_story=context)
    except ValueError as exc:
        raise ValueError(str(exc)) from exc
    return "token", Position(pos.time, pos.has_id, pos.client_id, pos.index)


def _label_error(value: object, what: str) -> str | None:
    if not isinstance(value, str) or LABEL.fullmatch(value) is None:
        return f"{what} must match {LABEL.pattern}"
    return None


def _argument_error(exc: BaseException) -> str:
    """Name each rejected field. Pydantic's message is the type or the missing-field reason."""
    errors = getattr(exc, "errors", None)
    parts: list[str] = []
    if callable(errors):
        for err in errors():
            loc = err.get("loc") or ()
            field = ".".join(str(part) for part in loc) if loc else "arguments"
            msg = err.get("msg") or "invalid"
            # Pydantic prefixes a validator ValueError with "Value error, ".
            if msg.startswith("Value error, "):
                msg = msg[len("Value error, "):]
            parts.append(f"{field}: {msg}")
    return "; ".join(parts) if parts else "invalid arguments"


def _runtime_parameters(schema: dict) -> dict:
    """Published since/until are strings; runtime still lets an integer through to time_bound."""
    runtime = {
        **schema,
        "properties": dict(schema.get("properties") or {}),
    }
    for name in ("since", "until"):
        prop = runtime["properties"].get(name)
        if not isinstance(prop, dict):
            continue
        branches = prop.get("anyOf")
        if not isinstance(branches, list):
            continue
        if any(isinstance(item, dict) and item.get("type") == "integer" for item in branches):
            continue
        widened = list(branches)
        insert_at = next(
            (index for index, item in enumerate(widened) if isinstance(item, dict) and item.get("type") == "null"),
            len(widened),
        )
        widened.insert(insert_at, {"type": "integer"})
        runtime["properties"][name] = {**prop, "anyOf": widened}
    return runtime


# Gemini CLI adds this boolean to the schema of every tool it offers its model and sends it on to the MCP server:
# it asks the client to finish the earlier calls of the turn first. It means nothing to the server.
_CLIENT_ORDERING_ARGUMENT = "wait_for_previous"


def _checked_tool_call(app: ChronologApp, tool: Any) -> Callable[[dict[str, Any]], Awaitable[str]]:
    """Validate raw arguments against the published schema before binding the call."""
    from jsonschema import Draft202012Validator
    from pydantic import ValidationError

    metadata = tool.fn_metadata
    search_tool = tool.name == "context_search"
    remember_tool = tool.name == "context_remember"
    reject_unknown = search_tool or remember_tool or tool.name.startswith("context_task")
    if reject_unknown:
        # Dropping an argument can broaden a search, lose a fact from a write or claim another task.
        tool.parameters["additionalProperties"] = False
    known = list(tool.parameters.get("properties") or {})
    validator = Draft202012Validator(_runtime_parameters(tool.parameters))

    async def call(arguments_to_validate: dict[str, Any]) -> str:
        # Only a boolean is the client's argument; any other value is refused like any unknown argument.
        if reject_unknown and isinstance(arguments_to_validate.get(_CLIENT_ORDERING_ARGUMENT), bool):
            arguments_to_validate = {
                name: value for name, value in arguments_to_validate.items() if name != _CLIENT_ORDERING_ARGUMENT
            }

        def fail(message):
            if search_tool:
                limit = arguments_to_validate.get("max_json_bytes")
                if isinstance(limit, float) and limit.is_integer():
                    # The integer schema accepts 1024.0, and binding makes it 1024.
                    limit = int(limit)
                return app._search_fail("invalid_argument", message, limit)
            return app._fail("invalid_argument", message(short_repr) if callable(message) else message)

        errors = []
        unknown = []
        for error in validator.iter_errors(arguments_to_validate):
            if reject_unknown and error.validator == "additionalProperties" and not error.absolute_path:
                unknown = [name for name in arguments_to_validate if name not in known]
            elif error.validator == "required":
                errors.append(error.message)
            else:
                field = ".".join(str(part) for part in error.absolute_path) or "arguments"
                hint = f"; {START_HINT}" if (tool.name, field) == ("context_recall", "start") else ""
                errors.append(f"{field}: does not match the tool schema{hint}")
        if unknown:
            def message(show):
                named = f"unknown arguments: {', '.join(map(show, unknown))}; {tool.name} has {', '.join(known)}"
                details = "; ".join([named, *errors])
                if remember_tool:
                    return f"{details}. Put extra facts in attributes."
                return details

            return fail(message)
        if errors:
            return fail("; ".join(errors))

        # Bind defaults without the SDK's preprocessing, which can parse schema-valid strings as JSON.
        try:
            parsed = metadata.arg_model.model_validate(arguments_to_validate)
        except ValidationError as exc:
            return fail(_argument_error(exc))
        return await tool.fn(**parsed.model_dump_one_level())

    return call


def build_mcp(app: ChronologApp):
    """Build the MCP server whose tools call ``app``."""
    from mcp.server.mcpserver import MCPServer
    from mcp.server.mcpserver.exceptions import UnexpectedToolError

    checked_calls = {}

    class Server(MCPServer):
        async def call_tool(self, name, arguments, context=None):
            if name not in checked_calls:
                return await super().call_tool(name, arguments, context)

            call, convert_result = checked_calls[name]
            try:
                return convert_result(await call(arguments))
            except Exception as error:
                raise UnexpectedToolError(f"Error executing tool {name}: {error}") from error

    mcp = Server(
        "chronolog",
        version=__version__,
        instructions="ChronoLog context tools. The server starts without a running stack; "
                     "tools return verdict unbound until it is connected. instance_control action=up "
                     "starts the local deployment.",
    )

    @mcp.tool()
    async def context_open(name: str | None = None, ref_token: str | None = None, agent: str = "self",
                           create: bool = False, access: str = "read_write", resume: bool = False,
                           checkpoint_id: str | None = None) -> str:
        """Open a story for an agent label. create makes the chronicle; both access modes acquire.

        On a context already open here, resume=true moves the open session forward to the saved
        position (never back), and checkpoint_id is refused: close the context first.
        """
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
    async def context_search(chronicle: str | None = None, stories: list[str] | None = None,
                             kinds: list[str] | None = None, actors: list[str] | None = None,
                             attributes: dict[str, Any] | None = None, link_to: list[dict[str, Any]] | None = None,
                             event_ids: list[dict[str, Any]] | None = None, since: _TimeArg = None,
                             until: _UntilArg = None, max_results: int = 20, max_json_bytes: int | None = None,
                             view: str = "compact") -> str:
        """Search all agents' records, newest first, before trying a job or a fix. Give at least one filter.

        Exact matches. Attributes are text (137 finds "137").
        actors takes the whole actor value from a result.
        link_to is [{type, event_id}], either part optional.
        Verdict "complete": no matching record in the requested range is missing.
        "complete through <time>": only records at or after <time> may be missing.
        An empty incomplete result proves nothing. Check not_covered.
        A nonempty replaced_by marks old advice (listed last); read the replacement.
        replacements_checked_through null: checking for replacements failed.
        If has_more, continue with until=searched_from.
        3.10.0 records match only event_ids.

        since and until: pass as a string: a decimal string of int64 nanoseconds, or RFC 3339, or "now" (until only).
        """
        return await app.context_search(
            chronicle, stories, kinds, actors, attributes, link_to, event_ids, since, until, max_results,
            max_json_bytes, view,
        )

    @mcp.tool()
    async def context_status(session_handle: str | None = None, agent: str | None = None) -> str:
        """Sessions, unresolved ids, endpoints, the state file path, and the deployment key."""
        return await app.context_status(session_handle, agent)

    @mcp.tool()
    async def context_recall(session_handle: str, cursor: str | None = None, start: str | None = None,
                             end: str | None = None, since: _TimeArg = None,
                             until: _UntilArg = None, max_events: int = DEFAULT_MAX_EVENTS,
                             max_json_bytes: int | None = None, max_read_calls: int = 32,
                             view: str = "compact") -> str:
        """Read events forward. An omitted end stops at the frontier seen on the first page.

        start, end: the event token returned as at; start also takes "beginning", the default.
        since: pass as a string: a decimal string of int64 nanoseconds, or RFC 3339.
        until: pass as a string: a decimal string of int64 nanoseconds, or RFC 3339, or "now".
        """
        return await app.context_recall(
            session_handle, cursor=cursor, start=start, end=end, since=since, until=until,
            max_events=max_events, max_json_bytes=max_json_bytes, max_read_calls=max_read_calls, view=view,
        )

    @mcp.tool()
    async def context_latest(session_handle: str, n: int = 10, before: str | None = None,
                             until: _UntilArg = None, max_json_bytes: int | None = None,
                             max_read_calls: int = 32, view: str = "compact") -> str:
        """The last n events before a bound, oldest first. read_only uses playback too.

        until: pass as a string: a decimal string of int64 nanoseconds, or RFC 3339, or "now".
        """
        return await app.context_latest(
            session_handle, n=n, before=before, until=until, max_json_bytes=max_json_bytes,
            max_read_calls=max_read_calls, view=view,
        )

    @mcp.tool()
    async def context_follow(subscriptions: list, timeout_s: float = 10, max_events: int = DEFAULT_MAX_EVENTS,
                             max_json_bytes: int | None = None, view: str = "compact") -> str:
        """Wait for new events on one or more open contexts. Never complete; resume with next_follow_token.

        A subscription is {session_handle, from}. from is "now" (the default), "beginning", or the
        next_follow_token of an earlier follow of that context. "now" begins at the frontier, some
        seconds behind the clock. It leaves out events with an earlier time, also those that came after
        your last read; an event written just before this call can still arrive. To miss nothing, pass
        "beginning" the first time and then each next_follow_token. followed_from says where the wait
        began, in nanoseconds; 0 is the beginning.

        max_events applies to each subscription; max_json_bytes is one budget for the whole result.
        """
        return await app.context_follow(subscriptions, timeout_s, max_events, max_json_bytes, view)

    @mcp.tool()
    async def context_checkpoint(session_handle: str | None = None, processed: list | None = None) -> str:
        """Remember follow positions for the selected read_write sessions and return a checkpoint_id."""
        return await app.context_checkpoint(session_handle, processed)

    # Remember and reconcile tools

    @mcp.tool()
    async def context_remember(session_handle: str, operation_id: str, content: str | dict[str, Any],
                               content_type: str | None = None, attributes: dict[str, Any] | None = None,
                               kind: str | None = None, links: list[dict[str, Any]] | None = None,
                               durability: str = "durable", trace_id: str | None = None,
                               span_id: str | None = None, resend_after_absent: bool = False) -> str:
        """Store one memory. Reuse operation_id when retrying after an error or timeout.

        Ids are retained for up to 10,000 operations per agent and story. Unresolved records are
        always kept; an id no longer retained is treated as new.

        kind (at most 64 bytes), attributes (at most 64, keys of 1 to 256 bytes) and links (at most
        16, types of 1 to 64 bytes) are stored as event fields, 64 KiB together. An attribute value
        that is not text is stored as its JSON text. A link is {type, event_id}; its event_id is
        {story, time, client_id, index} and may name a chronicle, by default the session's. trace_id and
        span_id are stored as the searchable attributes of these names.
        Use kind "failure" for failures and a link of type "replaces" to mark an outdated record.

        receipt is the event id. An unknown outcome has one when the event's identity is known,
        which does not mean that the event is stored. client_id and index are null only for an
        operation recorded by 3.10.0.
        """
        return await app.context_remember(
            session_handle, operation_id, content, content_type, attributes, kind, links,
            durability, trace_id, span_id, resend_after_absent,
        )

    @mcp.tool()
    async def context_reconcile(session_handle: str, operation_ids: list[str] | None = None,
                                max_read_calls: int = DEFAULT_MAX_READ_CALLS) -> str:
        """Resolve uncertain writes to LANDED, ABSENT, or UNKNOWN.

        event_id is the write's event id when it is known, also for UNKNOWN. at and landed are set
        only with the full id of a LANDED write.
        """
        return await app.context_reconcile(session_handle, operation_ids, max_read_calls)

    # Task claim tools

    @mcp.tool()
    async def context_task_claim(task: str | None = None, type: str | None = None,
                                 parameters: dict[str, Any] | None = None, steps: dict[str, Any] | None = None,
                                 minutes: float = 10, note: str = "", after: int | None = None, agent: str = "self",
                                 chronicle: str | None = None) -> str:
        """Claim a task before expensive work that another agent might also do, unless the tool that starts the
        work claims the task itself.

        Name it with task, or type and parameters; steps gives a parameter's rounding step, so near values are
        one task. Only verdict "start" lets you begin. already_yours: you hold it; go on if its work is
        running, otherwise release it and claim again. held, done, failed_before: do not start, read the
        message. unknown: do not start, ask again. Agents working at once need different agent values.
        after=<claim number> repeats a done or failed task. note: what runs, like a job id.
        Normally fast, but up to 45 s if an earlier task claim just ended.
        """
        return await app.context_task_claim(task, type, parameters, steps, minutes, note, after, agent, chronicle)

    @mcp.tool()
    async def context_task_extend(task: str, number: int, minutes: float, note: str | None = None,
                                  agent: str = "self", chronicle: str | None = None) -> str:
        """Extend your own task claim to minutes from now, for example to a submitted job's time limit. It never gets
        shorter. Without note the saved one stays."""
        return await app.context_task_extend(task, number, minutes, note, agent, chronicle)

    @mcp.tool()
    async def context_task_end(task: str, number: int, outcome: str, event_id: dict[str, Any] | None = None,
                               error_type: str | None = None, text: str | None = None, agent: str = "self",
                               chronicle: str | None = None) -> str:
        """End your own task claim as soon as the work is over.

        outcome "done" needs event_id, the receipt of the record with the result. "failed" may have one, and
        an error_type. Both are kept, so others do not repeat the task by accident. "released" gives the task up
        without an outcome. text may name an output file.
        """
        return await app.context_task_end(task, number, outcome, event_id, error_type, text, agent, chronicle)

    @mcp.tool()
    async def context_tasks(prefix: str = "", states: list[str] | None = None, max_results: int = 100,
                            after: str | None = None, chronicle: str | None = None) -> str:
        """List the newest task claim of each task by name. Needs no identity and changes nothing.

        states: held, done, failed, released, replaced, expired. Continue with after=next_cursor. To begin a task,
        claim it: a free one in this list may be taken by then.
        """
        return await app.context_tasks(prefix, states, max_results, after, chronicle)

    # Instance tools

    @mcp.tool()
    async def instance_list(probe: bool = False) -> str:
        """This server's ChronoLog deployment: state (ready, starting, partial, stopping, stopped, unknown),
        daemons, endpoints, WAL and live tail, and attached MCP servers. probe also tries the visor's port."""
        return await app.instance_list(probe)

    @mcp.tool()
    async def instance_control(action: str, name: str = "default", create: bool = False, keepers: int = 1,
                               groups: int = 1, wal: bool = True, live_tail: bool = True,
                               keeper: int | None = None, force: bool = False,
                               on_last_detach: str | None = None, idle_grace_s: float | None = None) -> str:
        """up starts the deployment and connects; it changes nothing when it already runs as asked.
        attach connects to a ready one. Both are refused when the client config names another deployment.
        restart_keeper relaunches dead keeper number keeper.
        detach closes this server's sessions and disconnects. down does that and starts an ordered stop, then
        returns stopping: poll instance_list. Other attached servers block down unless force=true, which kills
        nothing. When the managed stop is refused, as after a daemon died, still_running lists the daemons left
        (pid, config); if a killed keeper can be relaunched with restart_keeper, do that and retry, otherwise
        they need a manual stop.
        After detach or down, restart the MCP server to connect again. Only name=default exists; create is
        ignored; on_last_detach and idle_grace_s are unsupported."""
        return await app.instance_control(action, name, create, keepers, groups, wal, live_tail, keeper, force,
                                          on_last_detach, idle_grace_s)

    for tool in mcp._tool_manager.list_tools():
        checked_calls[tool.name] = (_checked_tool_call(app, tool), tool.fn_metadata.convert_result)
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
                lowlevel = mcp._lowlevel_server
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


def build_http_app(mcp, host: str, allowed_hosts: Iterable[str] | None = None):
    """Apply the Host and Origin allowlists to the streamable HTTP app."""
    from mcp.server.transport_security import TransportSecurityMiddleware, TransportSecuritySettings
    from starlette.requests import Request

    hosts, origins = _allowed_http(host, allowed_hosts)
    security = TransportSecurityMiddleware(TransportSecuritySettings(
        enable_dns_rebinding_protection=True,
        allowed_hosts=hosts,
        allowed_origins=origins,
    ))

    class _CheckHTTPHeaders:
        def __init__(self, app):
            self.app = app

        async def __call__(self, scope, receive, send):
            if scope["type"] == "http":
                refusal = await security.validate_request(Request(scope))
                if refusal is not None:
                    await refusal(scope, receive, send)
                    return
            await self.app(scope, receive, send)

    http_app = mcp.streamable_http_app(
        host=host,
        # The outer check runs before the SDK buffers the body. The SDK still checks Content-Type.
        transport_security=TransportSecuritySettings(enable_dns_rebinding_protection=False),
        # The SDK checks the byte count against a positive number and has no None option.
        max_request_body_size=sys.maxsize,
        session_idle_timeout=None,
        max_sessions=None,
    )
    http_app.add_middleware(_CheckHTTPHeaders)
    return http_app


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
                try:
                    if ready is not None:
                        ready()
                    await self._serve(sockets)
                finally:
                    await app.shutdown()

    http_app = build_http_app(mcp, host, allowed_hosts=allowed_hosts)
    app.start_background()
    server = _Server(uvicorn.Config(
        http_app,
        host=host,
        port=port,
        log_level=str(mcp.settings.log_level).lower(),
        timeout_graceful_shutdown=1,
    ))

    def log_unexpected(record):
        # Uvicorn logs cancellation of a request at the shutdown deadline as an ASGI error.
        return not (server.should_exit and record.exc_info and isinstance(record.exc_info[1], asyncio.CancelledError))

    logger = logging.getLogger("uvicorn.error")
    logger.addFilter(log_unexpected)
    try:
        await server.serve()
    finally:
        logger.removeFilter(log_unexpected)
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
        try:
            asyncio.run(serve_http(mcp, app, args.host, args.port, allowed_hosts=args.allowed_host))
        except KeyboardInterrupt:
            # Keep the signal exit status without an interpreter traceback.
            signal.signal(signal.SIGINT, signal.SIG_DFL)
            signal.raise_signal(signal.SIGINT)
    else:
        anyio.run(serve_stdio, mcp, app)


if __name__ == "__main__":
    main()
