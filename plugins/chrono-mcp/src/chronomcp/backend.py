"""ChronoLog access for the MCP server: one py_chronolog_client.Client per process.

`Backend` holds what the real and the fake backend share: connecting on first use, the unbound and closed
states, counted acquisitions, retries, and running every blocking call in a worker thread
so the MCP event loop stays free. `ChronologBackend` fills in the native calls over `py_chronolog_client`,
which is imported only when the backend first connects. The fake in `tests/fake_backend.py` fills them in
with an in-memory model.

Concurrency: calls that change or list metadata (Connect, CreateChronicle, AcquireStory, ReleaseStory,
ShowStories, Disconnect) run one at a time under one lock. The native client refuses a metadata change
while another one naming an overlapping chronicle or story is in flight (`MetadataOperationState.h`), so
running them together would give spurious `CL_ERR_OUTCOME_UNCONFIRMED`. Reads and writes run concurrently:
the binding releases the GIL in every blocking call and keeps handles valid across a concurrent release.
Reads retry capacity and no-player refusals. Writes, CreateChronicle, ShowStories, AcquireStory, and
ReleaseStory retry capacity refusals. Metadata retries have a 250 ms budget.

Task calls run beside the metadata calls, so that a task claim does not wait behind a slow acquire. The native task
helper acquires `task.outcomes` itself, outside the table of holds, and leaves it acquired until Disconnect. Two rules
follow. A server that can use the helper never sends ReleaseStory for that story (`_run_release_under_metadata`). A
metadata call that the client refuses as unconfirmed while a helper call runs is repeated within the same budget,
because the helper's acquire may be in its way (`_retry_metadata`).
"""
from __future__ import annotations

import asyncio
import contextlib
from dataclasses import dataclass, field as dataclass_field
import enum
from functools import cache
import json
import os
import pathlib
import random
import re
import socket
import threading
import time
from typing import Any, Awaitable, Callable, Iterable, NamedTuple

# Return codes, client/cpp/include/client_errcode.h. -32 comes with the reader port (PR A).
CL_SUCCESS = 0
CL_ERR_UNKNOWN = -1
CL_ERR_INVALID_ARG = -2
CL_ERR_NOT_EXIST = -3
CL_ERR_ACQUIRED = -4
CL_ERR_NOT_ACQUIRED = -5
CL_ERR_CHRONICLE_EXISTS = -6
CL_ERR_NO_KEEPERS = -7
CL_ERR_NO_CONNECTION = -8
CL_ERR_NOT_AUTHORIZED = -9
CL_ERR_NO_PLAYERS = -10
CL_ERR_NOT_READER_MODE = -11
CL_ERR_QUERY_TIMED_OUT = -12
CL_ERR_PROTOCOL_VERSION_MISMATCH = -13
CL_ERR_EVENT_TOO_LATE = -14
CL_ERR_EVENT_TOO_EARLY = -15
CL_ERR_PARTIAL_RESULT = -18
CL_ERR_DURABILITY_UNAVAILABLE = -19
CL_ERR_DURABILITY_FULL = -20
CL_ERR_DURABILITY_UNKNOWN = -21
CL_ERR_DEADLINE_EXCEEDED = -22
CL_ERR_OUTCOME_UNCONFIRMED = -23
CL_ERR_RPC_CAPACITY = -24
CL_ERR_CLOCK_UNAVAILABLE = -25
CL_ERR_TIMESTAMP_EXHAUSTED = -26
CL_ERR_SHUTDOWN_INCOMPLETE = -27
CL_ERR_NATIVE_RUNTIME_UNSUPPORTED = -28
CL_ERR_DESTROY_PENDING = -30
CL_ERR_FRONTIER_UNAVAILABLE = -31
CL_ERR_QUERY_SERVICE_UNAVAILABLE = -32
CL_ERR_TASK_CLAIM_HELD = -33
CL_ERR_TASK_DONE = -34
CL_ERR_TASK_FAILED_BEFORE = -35
CL_ERR_TASK_CLAIM_LOST = -36

STATUS_NAMES: dict[int, str] = {
    value: name for name, value in globals().items() if name.startswith("CL_") and isinstance(value, int)
}

# Verdict and message for each return code.
_MEANINGS: dict[int, tuple[str, str]] = {
    CL_SUCCESS: ("ok", ""),
    CL_ERR_UNKNOWN: ("error", "the operation failed"),
    CL_ERR_INVALID_ARG: ("invalid_argument", "an argument was refused"),
    CL_ERR_NOT_EXIST: ("not_found", "the chronicle or story does not exist"),
    CL_ERR_ACQUIRED: ("conflict", "the story is acquired"),
    CL_ERR_NOT_ACQUIRED: ("not_acquired", "this server does not hold the story; open the context again"),
    CL_ERR_CHRONICLE_EXISTS: ("ok", "the chronicle exists"),
    CL_ERR_NO_KEEPERS: ("unavailable", "no keeper is available for the story"),
    CL_ERR_NO_CONNECTION: ("unbound", "the client is not connected to ChronoVisor"),
    CL_ERR_NOT_AUTHORIZED: ("rejected", "not authorized"),
    CL_ERR_NO_PLAYERS: ("unavailable", "no ChronoPlayer is available, or it is closing"),
    CL_ERR_NOT_READER_MODE: ("error", "the client is not in reader mode"),
    CL_ERR_QUERY_TIMED_OUT: ("timeout", "the query timed out"),
    CL_ERR_PROTOCOL_VERSION_MISMATCH: ("unavailable", "the client and the server speak different protocol versions; "
                                                      "use one install for both"),
    CL_ERR_EVENT_TOO_LATE: ("rejected", "this host's clock differs from the keeper's by more than the ingest window"),
    CL_ERR_EVENT_TOO_EARLY: ("rejected", "this host's clock differs from the keeper's by more than the ingest window"),
    CL_ERR_PARTIAL_RESULT: ("partial", "the reply holds fewer events than the range has"),
    CL_ERR_DURABILITY_UNAVAILABLE: ("rejected", "the keeper WAL is off: deploy with --wal or use durability=accepted"),
    CL_ERR_DURABILITY_FULL: ("rejected", "the keeper WAL is full; nothing was stored, retry later"),
    CL_ERR_DURABILITY_UNKNOWN: ("unknown", "the event may be stored; call context_reconcile"),
    CL_ERR_DEADLINE_EXCEEDED: ("timeout", "the local operation budget expired"),
    CL_ERR_OUTCOME_UNCONFIRMED: ("unknown", "the operation was sent and its outcome is not confirmed"),
    CL_ERR_RPC_CAPACITY: ("unavailable", "the client or the player has no free query slot; retry later"),
    CL_ERR_CLOCK_UNAVAILABLE: ("error", "the event time could not be read"),
    CL_ERR_TIMESTAMP_EXHAUSTED: ("error", "no larger local timestamp can be assigned"),
    CL_ERR_SHUTDOWN_INCOMPLETE: ("error", "shutdown expired while work remains"),
    CL_ERR_NATIVE_RUNTIME_UNSUPPORTED: ("unbound", "a native runtime already exists in this process"),
    CL_ERR_DESTROY_PENDING: ("unavailable", "a destroy of this name is pending; try again later"),
    CL_ERR_FRONTIER_UNAVAILABLE: ("frontier_unavailable", "a keeper of the story runs ingest_window_mode off and "
                                                          "reports no frontier"),
    CL_ERR_QUERY_SERVICE_UNAVAILABLE: ("unbound", "the client's query service could not bind its port"),
    CL_ERR_TASK_CLAIM_HELD: ("held", "another task claim on this task is still running"),
    CL_ERR_TASK_DONE: ("done", "the task is done"),
    CL_ERR_TASK_FAILED_BEFORE: ("failed_before", "the task failed before"),
    CL_ERR_TASK_CLAIM_LOST: ("lost", "the task claim is not the current one any more"),
}

READ_RETRY_STATUSES = frozenset({CL_ERR_RPC_CAPACITY, CL_ERR_NO_PLAYERS})
# A write refused for capacity was not sent (chronolog_client.h, log_event), so sending it again is safe.
WRITE_RETRY_STATUSES = frozenset({CL_ERR_RPC_CAPACITY})
RETRY_PAUSE_S = (0.020, 0.100)
# Keep the window short because releases of separate stories run in sequence.
METADATA_RETRY_S = 0.25
# How long the release of a task claim that nobody was told of is repeated. It is sent from a daemon thread.
GIVE_BACK_S = 30.0

# After these Connect outcomes the process's client context refuses every later Connect: an unconfirmed
# Connect leaves a metadata record that blocks every later change (MetadataOperationState.h), and a failed
# query service bind or a foreign native runtime is kept for the process (ClientRpcContext.cpp initialize).
PERMANENT_CONNECT_STATUSES = frozenset({
    CL_ERR_OUTCOME_UNCONFIRMED,
    CL_ERR_NATIVE_RUNTIME_UNSUPPORTED,
    CL_ERR_QUERY_SERVICE_UNAVAILABLE,
})

DURABILITIES = frozenset({"durable", "accepted"})
DEFAULT_WRITE_TIMEOUT_MS = 10000
DEFAULT_WRITE_ATTEMPTS = 3

# The story in which the native task helper keeps outcome records (client/cpp/src/TaskClaims.cpp).
TASK_OUTCOME_STORY = "task.outcomes"


class BackendState(str, enum.Enum):
    """Explicit backend lifecycle states (guarded by Backend._state_lock)."""

    UNBOUND = "unbound"
    CONNECTING = "connecting"
    CONNECTED = "connected"
    CLOSING = "closing"
    CLOSED = "closed"


class StoryState(str, enum.Enum):
    """Explicit per-story ownership states (guarded by Backend._state_lock)."""

    NONE = "none"
    ACQUIRING = "acquiring"
    HELD = "held"
    UNCERTAIN = "uncertain"
    RELEASING = "releasing"


UNBOUND = BackendState.UNBOUND.value
CONNECTED = BackendState.CONNECTED.value
CLOSED = BackendState.CLOSED.value

# ReleaseStory statuses that prove the visor no longer holds the story for this client.
RELEASE_SETTLED_STATUSES = frozenset({CL_SUCCESS, CL_ERR_NOT_ACQUIRED, CL_ERR_NOT_EXIST})
_RELEASE_SETTLED_STATUSES = RELEASE_SETTLED_STATUSES
# Connect outcomes that may leave a live native connection requiring Disconnect on close().
_CONNECT_MAY_HAVE_CONNECTED = frozenset({CL_SUCCESS, CL_ERR_OUTCOME_UNCONFIRMED})

_U32_MAX = (1 << 32) - 1
_U64_MAX = (1 << 64) - 1
_START_HINT = ("start the deployment with instance_control action=up, or run "
               "tools/deploy/deploy_local.sh -d in the install tree")
_RESTART_HINT = "restart the MCP server to connect again"


def status_name(code: int) -> str:
    """The client_errcode.h name of a return code, or "status <n>" for a code this server does not know."""
    return STATUS_NAMES.get(code, f"status {code}")


def verdict_of(code: int) -> str:
    """The verdict a tool reports for a return code; "error" for an unknown code."""
    return _MEANINGS.get(code, ("error", ""))[0]


def describe(code: int) -> str:
    """Name, number and meaning of a return code, e.g. "CL_ERR_RPC_CAPACITY (-24): ..."."""
    meaning = _MEANINGS.get(code, ("error", "a return code this server does not know"))[1]
    text = f"{status_name(code)} ({code})" if code in STATUS_NAMES else f"status {code}"
    return f"{text}: {meaning}" if meaning else text


class BackendUnbound(Exception):
    """The backend has no connection. `permanent` means this process cannot get one."""

    def __init__(self, message: str, *, permanent: bool = False):
        super().__init__(message)
        self.permanent = permanent


class ConfigError(ValueError):
    """The client config file or an endpoint value cannot be used."""


def _require_uint(value: Any, high: int, name: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or not 0 <= value <= high:
        raise ValueError(f"{name} must be an integer between 0 and {high}")
    return value


class EventKey(NamedTuple):
    chronicle: str
    story: str
    time: int
    client_id: int
    index: int


class Link(NamedTuple):
    type: str
    target: EventKey | None


@dataclass(frozen=True)
class Fields:
    kind: str = ""
    actor: str = ""
    attributes: dict[str, str] = dataclass_field(default_factory=dict)
    links: tuple[Link, ...] = ()


class _Event(NamedTuple):
    time: int
    client_id: int
    index: int
    record: bytes
    fields: Fields


class Event(_Event):
    """One event as both backends return it. `record` is the raw logRecord."""

    __slots__ = ()

    def __new__(cls, time: int, client_id: int, index: int, record: bytes, fields: Fields | None = None):
        return super().__new__(cls, time, client_id, index, record, Fields() if fields is None else fields)

    def key(self) -> tuple[int, int, int, int]:
        return (self.time, 1, self.client_id, self.index)


class Position(NamedTuple):
    """A TailPosition: a time with no identity (before every event at that time) or an event's identity."""

    time: int
    has_id: bool = False
    client_id: int = 0
    index: int = 0

    @classmethod
    def from_start(cls) -> "Position":
        return cls(0)

    @classmethod
    def from_time(cls, event_time: int) -> "Position":
        return cls(_require_uint(event_time, _U64_MAX, "time"))

    @classmethod
    def after(cls, event: Event) -> "Position":
        return cls(event.time, True, event.client_id, event.index)

    def key(self) -> tuple[int, int, int, int]:
        """Event order (EventOrder.h compareEventOrder): a time with no identity sorts before its events."""
        return (self.time, 1, self.client_id, self.index) if self.has_id else (self.time, 0, 0, 0)

    def checked(self) -> "Position":
        _require_uint(self.time, _U64_MAX, "time")
        if not isinstance(self.has_id, bool):
            raise ValueError("has_id must be a bool")
        _require_uint(self.client_id, _U64_MAX, "client_id")
        _require_uint(self.index, _U32_MAX, "index")
        return self


class AcquireResult(NamedTuple):
    """Status and unique hold token (> 0 on CL_SUCCESS, 0 otherwise) from ``acquire_hold``."""

    status: int
    token: int


class WriteResult(NamedTuple):
    status: int
    event_time: int
    client_id: int = 0
    index: int = 0


class ListResult(NamedTuple):
    status: int
    stories: list[str]


class ReplayResult(NamedTuple):
    status: int
    events: list[Event]
    complete_through: int
    holding_back: list[tuple[str, str]]


class FoundLink(NamedTuple):
    source: EventKey
    type: str
    target: EventKey


class LinksResult(NamedTuple):
    status: int
    links: list[FoundLink]
    complete_through: int
    holding_back: list[tuple[str, str]]


class TailResult(NamedTuple):
    status: int
    events: list[Event]
    next: Position
    frontier: int
    holding_back: list[tuple[str, str]]


class PlaybackResult(NamedTuple):
    status: int
    events: list[Event]


class TaskClaim(NamedTuple):
    """One task claim. Times are nanoseconds on the visor's clock."""

    task: str
    number: int
    holder: str
    note: str
    state: str
    claimed_at: int
    until: int
    result: EventKey | None = None


class TaskReply(NamedTuple):
    """The answer to a change of a task claim. `answer` is the task helper's TaskAnswer in snake case; a call
    that does not use the helper, or was not sent, leaves it "unknown". "claimed" is a task claim whose lookup of an
    earlier outcome is still to come."""

    status: int
    answer: str = "unknown"
    claim: TaskClaim | None = None
    previous: TaskClaim | None = None
    now: int = 0
    reason: str = ""
    outcome_record: EventKey | None = None
    record_missing: bool = False
    request_id: str = ""
    asked: float | None = None  # as in TaskClaimList


class TaskClaimList(NamedTuple):
    """`now` is the visor's clock when it answered, and `asked` this host's steady clock before the question was sent.
    Backend.visor_now counts from both, so that the time which the answer took never makes a task claim look longer."""

    status: int
    claims: list[TaskClaim]
    more: bool = False
    now: int = 0
    asked: float | None = None


_REASON_NAMES = ("none", "no_answer", "mode_off", "restart_gate", "no_roster", "archive_unreadable", "claim",
                 "truncated")


def reason_name(reason: Any) -> str:
    """HoldingBackReason (pybind enum, int or name) as the HoldingBack.h name, e.g. "no_answer"."""
    if isinstance(reason, str):
        return reason.lower()
    name = getattr(reason, "name", None)
    if isinstance(name, str):
        return name.lower()
    value = getattr(reason, "value", reason)
    if isinstance(value, int) and not isinstance(value, bool) and 0 <= value < len(_REASON_NAMES):
        return _REASON_NAMES[value]
    return "unknown"


def holding_back_pairs(items: Iterable[tuple[Any, Any]]) -> list[tuple[str, str]]:
    """(keeper, reason) pairs with the keeper as a string ("" for no keeper) and the reason by name."""
    return [(str(keeper or ""), reason_name(reason)) for keeper, reason in items]


# Endpoints


@dataclass(frozen=True)
class ServiceEndpoint:
    protocol: str
    host: str
    port: int
    provider_id: int

    def address(self) -> str:
        return f"{self.protocol}://{self.host}:{self.port}"

    def text(self) -> str:
        return f"{self.address()}/{self.provider_id}"


@dataclass(frozen=True)
class Endpoints:
    portal: ServiceEndpoint
    query: ServiceEndpoint
    source: str


DEFAULT_PORTAL = ServiceEndpoint("ofi+tcp", "127.0.0.1", 5555, 55)
# Port 0: any free port (reader port, PR A), so several MCP servers can run on one host.
DEFAULT_QUERY = ServiceEndpoint("ofi+tcp", "127.0.0.1", 0, 57)


def parse_endpoint(text: str, default: ServiceEndpoint, name: str) -> ServiceEndpoint:
    """Parse `[protocol://]host[:port][/provider_id]`; omitted parts keep `default`'s value."""
    rest = text.strip()
    if not rest:
        raise ConfigError(f"{name} is empty")
    protocol = default.protocol
    if "://" in rest:
        protocol, rest = rest.split("://", 1)
    provider = default.provider_id
    if "/" in rest:
        rest, provider_text = rest.rsplit("/", 1)
        provider = _parse_number(provider_text, 0xFFFF, name, "provider id")
    host, port = rest, default.port
    if rest.startswith("["):
        close = rest.find("]")
        if close < 0:
            raise ConfigError(f"{name}: unclosed '[' in {text!r}")
        host, tail = rest[1:close], rest[close + 1:]
        if tail:
            if not tail.startswith(":"):
                raise ConfigError(f"{name}: expected ':' after ']' in {text!r}")
            port = _parse_number(tail[1:], 0xFFFF, name, "port")
    elif ":" in rest:
        host, port_text = rest.rsplit(":", 1)
        port = _parse_number(port_text, 0xFFFF, name, "port")
    if not protocol or not host:
        raise ConfigError(f"{name}: expected [protocol://]host[:port][/provider_id], got {text!r}")
    return ServiceEndpoint(protocol, host, port, provider)


def _parse_number(text: str, high: int, name: str, part: str) -> int:
    if not (text.isascii() and text.isdigit()) or int(text) > high:
        raise ConfigError(f"{name}: {part} must be an integer between 0 and {high}, got {text!r}")
    return int(text)


def _endpoint_from_conf(section: Any, default: ServiceEndpoint, name: str) -> ServiceEndpoint:
    if section is None:
        return default
    rpc = section.get("rpc") if isinstance(section, dict) else None
    if not isinstance(rpc, dict):
        raise ConfigError(f"{name}: expected an object with an 'rpc' object")
    fields = {"protocol_conf": str, "service_ip": str, "service_base_port": int, "service_provider_id": int}
    for field, kind in fields.items():
        if field in rpc and (not isinstance(rpc[field], kind) or isinstance(rpc[field], bool)):
            raise ConfigError(f"{name}.rpc.{field} must be a {kind.__name__}")
    port = rpc.get("service_base_port", default.port)
    provider = rpc.get("service_provider_id", default.provider_id)
    if not 0 <= port <= 0xFFFF or not 0 <= provider <= 0xFFFF:
        raise ConfigError(f"{name}.rpc: port and provider id must be between 0 and 65535")
    return ServiceEndpoint(rpc.get("protocol_conf", default.protocol), rpc.get("service_ip", default.host), port,
                           provider)


def load_endpoints(client_conf: str | os.PathLike[str] | None = None,
                   environ: dict[str, str] | None = None) -> Endpoints:
    """Endpoints from a client config file (`--client-conf`, else `CHRONOLOG_CLIENT_CONF`), with
    `CHRONOLOG_PORTAL` and `CHRONOLOG_QUERY` (`[protocol://]host[:port][/provider_id]`) taking precedence.
    Without a file the portal defaults to the template's visor and the query service to port 0."""
    env = os.environ if environ is None else environ
    path = client_conf if client_conf is not None else (env.get("CHRONOLOG_CLIENT_CONF") or None)
    portal, query = DEFAULT_PORTAL, DEFAULT_QUERY
    sources = []
    if path is not None:
        path = pathlib.Path(path)
        try:
            document = json.loads(path.read_text(encoding="utf-8"))
        except OSError as error:
            raise ConfigError(f"cannot read client config {path}: {error.strerror or error}") from error
        except (UnicodeDecodeError, json.JSONDecodeError) as error:
            raise ConfigError(f"client config {path} is not JSON: {error}") from error
        client = document.get("chrono_client") if isinstance(document, dict) else None
        if not isinstance(client, dict):
            raise ConfigError(f"client config {path} has no 'chrono_client' object")
        portal = _endpoint_from_conf(client.get("VisorClientPortalService"), portal, "VisorClientPortalService")
        query = _endpoint_from_conf(client.get("ClientQueryService"), query, "ClientQueryService")
        sources.append(str(path))
    if env.get("CHRONOLOG_PORTAL"):
        portal = parse_endpoint(env["CHRONOLOG_PORTAL"], portal, "CHRONOLOG_PORTAL")
        sources.append("CHRONOLOG_PORTAL")
    if env.get("CHRONOLOG_QUERY"):
        query = parse_endpoint(env["CHRONOLOG_QUERY"], query, "CHRONOLOG_QUERY")
        sources.append("CHRONOLOG_QUERY")
    source = " + ".join(sources) or "defaults"
    return Endpoints(portal, query, source)


# The shared backend


_NOT_STARTED = object()
_TASK_NOT_SENT = TaskReply(CL_ERR_DEADLINE_EXCEEDED, reason="No answer came within the time limit.")


class _AcquireAttempt:
    """Per-acquire ownership token and worker/caller hand-off state (guarded by Backend._state_lock)."""

    __slots__ = ("token", "cancelled", "finished", "needs_cleanup")

    def __init__(self, token: int):
        self.token = token
        self.cancelled = False
        self.finished = False
        self.needs_cleanup = False


class _StoryEntry:
    """Explicit per-story state in Backend._stories (guarded by Backend._state_lock).

    Invariants:
    - HELD always carries a non-None native handle, a positive acquisition token identifying the
      AcquireStory that produced it, and len(confirmed_tokens) + len(pending_tokens) >= 1 with
      disjoint confirmed and pending hold token sets.
    - ACQUIRING, UNCERTAIN and RELEASING never carry a usable handle and always carry a positive
      ownership token.
    - NONE is represented by absence of the key from Backend._stories.
    """

    __slots__ = ("state", "handle", "token", "confirmed_tokens", "pending_tokens")

    def __init__(self, state: StoryState, *, handle: Any = None, token: int = 0,
                 confirmed_tokens: Iterable[int] = (), pending_tokens: Iterable[int] = ()):
        if state is StoryState.NONE:
            raise AssertionError("NONE is represented by removing the story entry")
        if token <= 0:
            raise AssertionError(f"{state.value} requires a positive ownership token")
        if state is StoryState.HELD:
            if handle is None:
                raise AssertionError("HELD requires a non-None native handle")
            confirmed = set(confirmed_tokens)
            pending = set(pending_tokens)
            if len(confirmed) + len(pending) < 1 or not confirmed.isdisjoint(pending):
                raise AssertionError("HELD requires at least one unique holder")
            self.token = token
            self.handle = handle
            self.confirmed_tokens = confirmed
            self.pending_tokens = pending
        else:
            if handle is not None:
                raise AssertionError(f"{state.value} cannot hold a native handle")
            self.token = token
            self.handle = None
            self.confirmed_tokens = set()
            self.pending_tokens = set()
        self.state = state

    @property
    def confirmed_count(self) -> int:
        return len(self.confirmed_tokens) if self.state is StoryState.HELD else 0

    @property
    def total_holds(self) -> int:
        return (len(self.confirmed_tokens) + len(self.pending_tokens)) if self.state is StoryState.HELD else 0


class Backend:
    """What both backends share. Subclasses implement the `_native_*` calls and `_portal_accepts`; they run in
    worker threads and return plain statuses and results (no exceptions for ChronoLog failures).

    Lock order is strictly `_metadata` then `_state_lock`. `_state_lock` is never held across any blocking
    native RPC or TCP probe, and data calls never acquire `_metadata`.
    """

    # Seconds for the lookup of an earlier outcome, and for what ends a start after it. Reads can be complete only
    # some seconds after the time they reach to. Both and --timeout must stay below the 60 s of several MCP clients.
    task_lookup_s = 30.0
    task_answer_s = 5.0
    # False for a server that cannot claim or finish a task, so its task helper never holds the outcome story.
    uses_task_helper = True

    def __init__(self, *, sleep: Callable[[float], Awaitable[Any]] | None = None,
                 monotonic: Callable[[], float] | None = None, rng: random.Random | None = None):
        self._metadata = threading.Lock()
        self._state_lock = threading.Condition()
        self._backend_state = BackendState.UNBOUND
        self._reason = "not connected yet"
        self._disconnect_needed = False
        self._inflight = 0
        self._stories: dict[tuple[str, str], _StoryEntry] = {}
        self._next_token = 0
        self._helper_calls = 0  # task helper calls now running
        self._sleep = sleep or asyncio.sleep
        self._monotonic = monotonic or time.monotonic
        self._rng = rng or random.Random()

    # state

    @property
    def state(self) -> str:
        """"unbound", "connected" or "closed"."""
        with self._state_lock:
            if self._backend_state is BackendState.CONNECTED:
                return CONNECTED
            if self._backend_state in (BackendState.CLOSING, BackendState.CLOSED):
                return CLOSED
            return UNBOUND

    @property
    def backend_state(self) -> BackendState:
        """Exact lifecycle state: unbound, connecting, connected, closing or closed."""
        with self._state_lock:
            return self._backend_state

    def story_state(self, chronicle: str, story: str) -> StoryState:
        """Exact per-story ownership state: none, acquiring, held, uncertain or releasing."""
        with self._state_lock:
            entry = self._stories.get((chronicle, story))
            return StoryState.NONE if entry is None else entry.state

    @property
    def unbound_reason(self) -> str | None:
        with self._state_lock:
            return None if self._backend_state is BackendState.CONNECTED else self._reason

    @property
    def teardown_settled(self) -> bool:
        """True when this process holds nothing at the visor: unbound, permanent connect failure,
        or Disconnect confirmed."""
        with self._state_lock:
            return self._backend_state in (BackendState.UNBOUND, BackendState.CLOSED)

    def held(self) -> dict[tuple[str, str], int]:
        """Acquisition counts per (chronicle, story) for stories currently in HELD."""
        with self._state_lock:
            return {key: entry.total_holds for key, entry in self._stories.items()
                    if entry.state is StoryState.HELD}

    def describe_endpoints(self) -> str:
        return ""

    def _next_token_locked(self) -> int:
        self._next_token += 1
        return self._next_token

    def _check_usable_locked(self) -> None:
        if self._backend_state in (BackendState.CLOSING, BackendState.CLOSED):
            raise BackendUnbound(self._reason, permanent=True)

    def _require_connected_locked(self) -> None:
        if self._backend_state is not BackendState.CONNECTED:
            permanent = self._backend_state in (BackendState.CLOSING, BackendState.CLOSED)
            raise BackendUnbound(self._reason, permanent=permanent)

    # connection

    async def connect(self) -> None:
        """Connect if not yet connected. Raises BackendUnbound while the deployment does not answer."""
        with self._state_lock:
            if self._backend_state is BackendState.CONNECTED:
                return
            # a closing or closed backend answers at once, without waiting for the metadata lock
            self._check_usable_locked()
        await asyncio.to_thread(self._connect_sync)

    def _connect_sync(self) -> None:
        with self._metadata:
            with self._state_lock:
                if self._backend_state is BackendState.CONNECTED:
                    return
                self._check_usable_locked()
                assert self._backend_state is BackendState.UNBOUND
                self._backend_state = BackendState.CONNECTING
            try:
                portal_ok = self._portal_accepts()
            except BaseException:
                with self._state_lock:
                    if self._backend_state is BackendState.CONNECTING:
                        self._backend_state = BackendState.UNBOUND
                raise
            if not portal_ok:
                reason = f"ChronoVisor at {self.describe_endpoints()} does not accept connections; {_START_HINT}"
                with self._state_lock:
                    self._check_usable_locked()
                    self._backend_state = BackendState.UNBOUND
                    self._reason = reason
                    raise BackendUnbound(self._reason, permanent=False)
            try:
                status = self._native_connect()
            except BackendUnbound as error:
                with self._state_lock:
                    self._check_usable_locked()
                    self._reason = str(error)
                    self._backend_state = BackendState.CLOSED if error.permanent else BackendState.UNBOUND
                    raise BackendUnbound(self._reason, permanent=error.permanent) from error
            except BaseException:
                with self._state_lock:
                    if self._backend_state is BackendState.CONNECTING:
                        self._backend_state = BackendState.UNBOUND
                raise
            with self._state_lock:
                if status in _CONNECT_MAY_HAVE_CONNECTED:
                    self._disconnect_needed = True
                if status == CL_SUCCESS:
                    # close() may have moved CONNECTING -> CLOSING while _native_connect ran. The
                    # connection exists either way so Disconnect must run; closure and its reason
                    # stay permanent.
                    self._check_usable_locked()
                    self._backend_state = BackendState.CONNECTED
                    self._reason = ""
                    return
                # Any failure while close() raced must preserve CLOSING/CLOSED and its reason.
                self._check_usable_locked()
                if status == CL_ERR_OUTCOME_UNCONFIRMED:
                    # Connect was dispatched without a confirmed answer: the native worker may still
                    # publish Connect and renew the lease. Keep permanently closed with teardown
                    # unsettled (CLOSING) until close()'s Disconnect confirms it.
                    self._backend_state = BackendState.CLOSING
                    self._reason = (f"Connect returned {describe(status)}; this process cannot connect, "
                                    f"{_RESTART_HINT}")
                    raise BackendUnbound(self._reason, permanent=True)
                if status in PERMANENT_CONNECT_STATUSES:
                    self._backend_state = BackendState.CLOSED
                    self._reason = (f"Connect returned {describe(status)}; this process cannot connect, "
                                    f"{_RESTART_HINT}")
                    raise BackendUnbound(self._reason, permanent=True)
                self._backend_state = BackendState.UNBOUND
                self._reason = f"Connect returned {describe(status)}; {_START_HINT}"
                raise BackendUnbound(self._reason, permanent=False)

    def _confirmed_acquisition_token(self, chronicle: str, story: str, *,
                                     hold_token: int | None = None) -> int | None:
        with self._state_lock:
            self._require_connected_locked()
            entry = self._stories.get((chronicle, story))
            if (entry is None or entry.state is not StoryState.HELD or entry.confirmed_count == 0
                    or (hold_token is not None and hold_token not in entry.confirmed_tokens)):
                return None
            return entry.token

    def _dispatch(self, call: Callable[[], Any], deadline: float | None, *,
                  hold_key: tuple[str, str] | None = None, hold_token: int | None = None,
                  not_acquired: Any = None, drained: bool = True) -> Any:
        """Worker-thread entry of a data call: start it only while connected, before `deadline`,
        and (when `hold_token` is supplied) while that hold token is still confirmed in `HELD`.
        Returns _NOT_STARTED when the deadline has passed; a started call keeps its outcome.
        Disconnect does not wait for a call with `drained` False."""
        with self._state_lock:
            self._require_connected_locked()
            if deadline is not None and self._monotonic() >= deadline:
                return _NOT_STARTED
            if hold_token is not None:
                assert hold_key is not None
                entry = self._stories.get(hold_key)
                if entry is None or entry.state is not StoryState.HELD or hold_token not in entry.confirmed_tokens:
                    return not_acquired
            self._inflight += drained
        try:
            return call()
        finally:
            with self._state_lock:
                self._inflight -= drained
                self._state_lock.notify_all()

    def _dispatch_handle(self, chronicle: str, story: str, acquisition_token: int, call: Callable[[Any], Any],
                         deadline: float | None, not_acquired: Any, *, hold_token: int | None = None) -> Any:
        """Worker-thread entry of a handle-based data call (write, playback): checks connection,
        deadline, confirmed HELD ownership, `acquisition_token`, and (when supplied) `hold_token`
        atomically under `_state_lock`."""
        key = (chronicle, story)
        with self._state_lock:
            self._require_connected_locked()
            if deadline is not None and self._monotonic() >= deadline:
                return _NOT_STARTED
            entry = self._stories.get(key)
            if (entry is None or entry.state is not StoryState.HELD
                    or entry.confirmed_count == 0 or entry.token != acquisition_token
                    or (hold_token is not None and hold_token not in entry.confirmed_tokens)):
                return not_acquired
            handle = entry.handle
            self._inflight += 1
        try:
            return call(handle)
        finally:
            with self._state_lock:
                self._inflight -= 1
                self._state_lock.notify_all()

    async def close(self, *, deadline: float | None = None) -> int:
        """Stay unbound for good, wait for data calls already started (until `deadline`,
        time.monotonic seconds; None: until they end, each is bounded by its native budget), then
        Disconnect, which releases every story this client holds. Returns Disconnect's status, CL_SUCCESS
        when there is nothing to disconnect. A failed Disconnect keeps the backend in `closing` with
        `teardown_settled` False and the acquisitions in `held()`; calling close again sends Disconnect
        again."""
        return await asyncio.to_thread(self._close_sync, deadline)

    def _close_sync(self, deadline: float | None) -> int:
        with self._state_lock:
            # Closed is permanent and keeps its first close reason on every path.
            if self._backend_state not in (BackendState.CLOSING, BackendState.CLOSED):
                self._backend_state = BackendState.CLOSING
                self._reason = f"the backend was closed; {_RESTART_HINT}"
                self._state_lock.notify_all()
            if self._backend_state is BackendState.CLOSED:
                return CL_SUCCESS
        with self._metadata:
            with self._state_lock:
                if self._backend_state is BackendState.CLOSED:
                    return CL_SUCCESS
                if not self._disconnect_needed:
                    self._backend_state = BackendState.CLOSED
                    self._stories.clear()
                    return CL_SUCCESS
                while self._inflight:
                    wait = None if deadline is None else deadline - self._monotonic()
                    if wait is not None and wait <= 0:
                        break
                    self._state_lock.wait(0.05 if wait is None else min(wait, 0.05))
            status = self._native_disconnect()
            with self._state_lock:
                if status == CL_SUCCESS:
                    self._disconnect_needed = False
                    self._stories.clear()
                    self._backend_state = BackendState.CLOSED
            return status

    def _metadata_call(self, call: Callable[..., Any], *args: Any) -> Any:
        with self._metadata:
            with self._state_lock:
                self._require_connected_locked()
            return call(*args)

    def _retry_metadata(self, call: Callable[..., Any], *args: Any,
                        acquire: _AcquireAttempt | None = None) -> Any:
        """Caller holds `_metadata`. Wait in the worker so story state stays serialized."""
        # In ChronologClientImpl, -24 means no request was sent: mutation replies with -24 become
        # -23. ShowStories passes replies through, but the visor drops requests at capacity and
        # its story listing never replies with -24. A -23 beside a helper call can be a local refusal
        # by the helper's acquire. Repeating these calls is safe in either case: the client itself
        # refuses the repeat of a create it could not confirm, and lets one of an acquire or release settle it.
        deadline = time.monotonic() + METADATA_RETRY_S

        def interrupted() -> bool:
            return self._backend_state is not BackendState.CONNECTED or (acquire is not None and acquire.cancelled)

        def helper_runs() -> bool:
            with self._state_lock:
                return self._helper_calls > 0

        while True:
            beside_helper = helper_runs()
            result = call(*args)
            status = result[0] if isinstance(result, tuple) else result
            beside_helper = beside_helper or helper_runs()
            if status != CL_ERR_RPC_CAPACITY and not (status == CL_ERR_OUTCOME_UNCONFIRMED and beside_helper):
                return result
            pause = self._rng.uniform(*RETRY_PAUSE_S)
            with self._state_lock:
                if time.monotonic() + pause >= deadline:
                    return result
                if self._state_lock.wait_for(interrupted, pause) or time.monotonic() >= deadline:
                    return result

    # stories

    async def ensure_story(self, chronicle: str, story: str, *, wanted: Callable[[], bool] = lambda: True) -> int:
        """Create the chronicle, treating "exists" as success. The visor creates the story on its first
        AcquireStory (ChronicleMetaDirectory::prepare_acquisition); 3.x has no CreateStory.

        `wanted` is asked in the worker thread before each try, because that thread can wait long for the metadata
        lock. Once it is False nothing is sent, and the status is CL_ERR_DEADLINE_EXCEEDED."""
        _require_names(chronicle, story)
        await self.connect()

        def create() -> int:
            return self._native_create_chronicle(chronicle) if wanted() else CL_ERR_DEADLINE_EXCEEDED

        status = await asyncio.to_thread(self._metadata_call, self._retry_metadata, create)
        return CL_SUCCESS if status == CL_ERR_CHRONICLE_EXISTS else status

    async def list_stories(self, chronicle: str) -> ListResult:
        _require_names(chronicle)
        await self.connect()
        status, stories = await asyncio.to_thread(self._metadata_call, self._retry_metadata,
                                                  self._native_show_stories, chronicle)
        return ListResult(status, sorted(stories) if status == CL_SUCCESS else [])

    def _run_release_under_metadata(self, chronicle: str, story: str, token: int, *,
                                    retry_capacity: bool = True) -> int:
        """Caller holds `_metadata` and has already placed `(chronicle, story)` in `RELEASING(token)`.
        Runs `_native_release` and transitions `RELEASING` to `NONE` (settled) or `UNCERTAIN(token)`.

        With `uses_task_helper` the outcome story stays acquired until Disconnect: the helper may be using it. The
        client lets an acquire that it could not confirm be repeated, so that one needs no release either."""
        key = (chronicle, story)
        try:
            if story == TASK_OUTCOME_STORY and self.uses_task_helper:
                status = CL_SUCCESS
            elif retry_capacity:
                status = self._retry_metadata(self._native_release, chronicle, story)
            else:
                status = self._native_release(chronicle, story)
        except BaseException:
            with self._state_lock:
                entry = self._stories.get(key)
                if entry is not None and entry.state is StoryState.RELEASING and entry.token == token:
                    self._stories[key] = _StoryEntry(StoryState.UNCERTAIN, token=token)
            raise
        with self._state_lock:
            entry = self._stories.get(key)
            if entry is not None and entry.state is StoryState.RELEASING and entry.token == token:
                if status in _RELEASE_SETTLED_STATUSES:
                    del self._stories[key]
                else:
                    # Handle was dropped on entering RELEASING (and the binding ends it on
                    # OUTCOME_UNCONFIRMED or a native DEADLINE_EXCEEDED; a lock timeout leaves
                    # the story held at the visor). Either way cleanup stays pending until a later
                    # ReleaseStory or close()'s Disconnect settles it.
                    self._stories[key] = _StoryEntry(StoryState.UNCERTAIN, token=token)
        return status

    async def acquire_hold(self, chronicle: str, story: str, *, create: bool = True,
                           on_orphan: Callable[[str, str, int], None] | None = None,
                           on_orphan_settled: Callable[[int], None] | None = None) -> AcquireResult:
        """Acquire the story, or count one more holder of it, returning ``(status, hold_token)``.

        With ``create=False`` a missing story or chronicle is ``CL_ERR_NOT_EXIST`` and nothing is
        created; otherwise a missing story is created.

        Every context acquires, including read_only. Each acquire gets a unique ownership token that
        ``release_hold`` uses so releasing or retrying one hold can never affect another holder, a
        newer acquisition, or another token's unsettled release. If the caller is cancelled, the
        acquisition is not kept: a worker that has not started skips it, one inside a native call
        undoes it under the metadata lock, and a finished worker is undone by a cleanup thread that
        checks its token so it can never touch a newer holder or a newer unconfirmed acquire.
        When ``on_orphan`` is supplied, a finished-worker cancel registers the token before
        starting the undo thread so the caller retains an orphan record even if ``Thread.start()``
        fails; ``on_orphan_settled`` is called once the undo settles the token."""
        _require_names(chronicle, story)
        await self.connect()
        with self._state_lock:
            self._require_connected_locked()
            attempt = _AcquireAttempt(self._next_token_locked())
        work = asyncio.get_running_loop().run_in_executor(
            None, self._metadata_call, self._acquire_sync, chronicle, story, attempt, create)
        try:
            status = await asyncio.shield(work)
        except asyncio.CancelledError:
            work.add_done_callback(lambda fut: fut.cancelled() or fut.exception())
            with self._state_lock:
                attempt.cancelled = True
                self._state_lock.notify_all()
                spawn_undo = attempt.finished and attempt.needs_cleanup
            if spawn_undo:
                if on_orphan is not None:
                    on_orphan(chronicle, story, attempt.token)
                try:
                    threading.Thread(
                        target=self._undo_acquire,
                        args=(chronicle, story, attempt.token, on_orphan_settled),
                        daemon=False,
                    ).start()
                except BaseException:
                    if on_orphan is None:
                        raise
            raise
        return self._claim_acquire(chronicle, story, attempt, status)

    async def acquire(self, chronicle: str, story: str) -> int:
        """Acquire the story, or count one more holder of it. Every context acquires."""
        return (await self.acquire_hold(chronicle, story)).status

    def _claim_acquire(self, chronicle: str, story: str, attempt: _AcquireAttempt, status: int) -> AcquireResult:
        if status != CL_SUCCESS:
            return AcquireResult(status, 0)
        key = (chronicle, story)
        with self._state_lock:
            self._require_connected_locked()
            entry = self._stories.get(key)
            if entry is None or entry.state is not StoryState.HELD or attempt.token not in entry.pending_tokens:
                raise AssertionError(f"expected HELD with pending token {attempt.token} for {key}")
            entry.pending_tokens.remove(attempt.token)
            entry.confirmed_tokens.add(attempt.token)
        return AcquireResult(CL_SUCCESS, attempt.token)

    def _undo_acquire(self, chronicle: str, story: str, token: int,
                      on_settled: Callable[[int], None] | None = None) -> None:
        try:
            settled = self._metadata_call(self._undo_acquire_sync, chronicle, story, token)
        except BackendUnbound:
            return
        if settled and on_settled is not None:
            on_settled(token)

    def _undo_acquire_sync(self, chronicle: str, story: str, token: int) -> bool:
        """Undo a cancelled acquire identified by `token` (caller holds `_metadata`). Never touches a
        story whose current state does not carry `token`. Returns True when `token` is settled."""
        key = (chronicle, story)
        with self._state_lock:
            entry = self._stories.get(key)
            if entry is None:
                return True
            if entry.state is StoryState.HELD:
                if token not in entry.pending_tokens:
                    return True
                entry.pending_tokens.remove(token)
                if entry.total_holds > 0:
                    return True
                self._stories[key] = _StoryEntry(StoryState.RELEASING, token=token)
            elif entry.state is StoryState.UNCERTAIN:
                if entry.token != token:
                    return True
                self._stories[key] = _StoryEntry(StoryState.RELEASING, token=token)
            else:
                return True
        status = self._run_release_under_metadata(chronicle, story, token)
        return status in _RELEASE_SETTLED_STATUSES

    def _acquire_sync(self, chronicle: str, story: str, attempt: _AcquireAttempt | None = None,
                      create: bool = True) -> int:
        key = (chronicle, story)
        with self._state_lock:
            self._require_connected_locked()
            if attempt is None:
                attempt = _AcquireAttempt(self._next_token_locked())
            if attempt.cancelled:
                attempt.finished = True
                attempt.needs_cleanup = False
                return CL_ERR_DEADLINE_EXCEEDED
            entry = self._stories.get(key)
            if entry is not None and entry.state is StoryState.HELD:
                entry.pending_tokens.add(attempt.token)
                attempt.finished = True
                attempt.needs_cleanup = True
                return CL_SUCCESS
            cleanup_token = 0
            if entry is not None and entry.state is StoryState.UNCERTAIN:
                cleanup_token = entry.token
                self._stories[key] = _StoryEntry(StoryState.RELEASING, token=cleanup_token)
            elif entry is None:
                self._stories[key] = _StoryEntry(StoryState.ACQUIRING, token=attempt.token)
            else:
                raise AssertionError(f"unexpected story state {entry.state} under metadata lock for {key}")

        if cleanup_token:
            rel_status = self._run_release_under_metadata(chronicle, story, cleanup_token)
            with self._state_lock:
                if rel_status not in _RELEASE_SETTLED_STATUSES:
                    attempt.finished = True
                    attempt.needs_cleanup = False
                    self._require_connected_locked()
                    return rel_status
                if self._backend_state is not BackendState.CONNECTED:
                    attempt.finished = True
                    attempt.needs_cleanup = False
                    self._require_connected_locked()
                if attempt.cancelled:
                    attempt.finished = True
                    attempt.needs_cleanup = False
                    return CL_ERR_DEADLINE_EXCEEDED
                assert key not in self._stories
                self._stories[key] = _StoryEntry(StoryState.ACQUIRING, token=attempt.token)

        try:
            status, handle = self._retry_metadata(self._native_acquire, chronicle, story, create, acquire=attempt)
        except BaseException:
            with self._state_lock:
                entry = self._stories.get(key)
                if entry is not None and entry.state is StoryState.ACQUIRING and entry.token == attempt.token:
                    self._stories[key] = _StoryEntry(StoryState.UNCERTAIN, token=attempt.token)
                attempt.finished = True
                attempt.needs_cleanup = False
            raise

        undo_inline = False
        with self._state_lock:
            if status == CL_SUCCESS and handle is None:
                status = CL_ERR_UNKNOWN
                self._stories[key] = _StoryEntry(StoryState.UNCERTAIN, token=attempt.token)
                uncertain_outcome = True
            elif status == CL_SUCCESS:
                self._stories[key] = _StoryEntry(StoryState.HELD, handle=handle, token=attempt.token,
                                                 pending_tokens={attempt.token})
                uncertain_outcome = False
            elif status == CL_ERR_OUTCOME_UNCONFIRMED:
                self._stories[key] = _StoryEntry(StoryState.UNCERTAIN, token=attempt.token)
                uncertain_outcome = True
            else:
                self._stories.pop(key, None)
                uncertain_outcome = False

            if self._backend_state is not BackendState.CONNECTED:
                attempt.finished = True
                attempt.needs_cleanup = False
                self._require_connected_locked()

            if status == CL_SUCCESS or uncertain_outcome:
                if attempt.cancelled:
                    self._stories[key] = _StoryEntry(StoryState.RELEASING, token=attempt.token)
                    attempt.finished = True
                    attempt.needs_cleanup = False
                    undo_inline = True
                else:
                    attempt.finished = True
                    attempt.needs_cleanup = True
            else:
                attempt.finished = True
                attempt.needs_cleanup = False

        if undo_inline:
            self._run_release_under_metadata(chronicle, story, attempt.token)
        return status

    async def release(self, chronicle: str, story: str) -> int:
        """Drop one holder; the last one releases the story."""
        _require_names(chronicle, story)
        await self.connect()
        return await asyncio.to_thread(self._metadata_call, self._release_sync, chronicle, story, None)

    async def release_hold(self, chronicle: str, story: str, token: int) -> int:
        """Drop or settle only the hold identified by ``token``.

        Acts on ``token`` in ``HELD.confirmed_tokens`` (sending ReleaseStory only when it is the
        last hold) or retries ``ReleaseStory`` on ``UNCERTAIN(token)``. When ``token`` is no longer
        present (already released or cleaned up before a newer acquisition), returns
        ``CL_ERR_NOT_ACQUIRED`` with no native call and leaves any newer holder untouched.
        """
        _require_names(chronicle, story)
        _require_positive_token(token)
        await self.connect()
        return await asyncio.to_thread(self._metadata_call, self._release_sync, chronicle, story, token)

    def release_hold_sync(self, chronicle: str, story: str, token: int, *,
                          start_deadline: float | None = None) -> int | None:
        """Synchronous release. Return None if the start deadline passes before taking metadata."""
        _require_names(chronicle, story)
        _require_positive_token(token)
        return self._metadata_call(self._release_sync, chronicle, story, token, start_deadline)

    def _release_sync(self, chronicle: str, story: str, token: int | None = None,
                      start_deadline: float | None = None) -> int | None:
        key = (chronicle, story)
        with self._state_lock:
            self._require_connected_locked()
            if start_deadline is not None and time.monotonic() >= start_deadline:
                return None
            entry = self._stories.get(key)
            if token is None:
                if entry is None or entry.state is not StoryState.HELD or not entry.confirmed_tokens:
                    return CL_ERR_NOT_ACQUIRED
                entry.confirmed_tokens.pop()
                if entry.total_holds > 0:
                    return CL_SUCCESS
                rel_token = self._next_token_locked()
                self._stories[key] = _StoryEntry(StoryState.RELEASING, token=rel_token)
            else:
                if entry is None:
                    return CL_ERR_NOT_ACQUIRED
                if entry.state is StoryState.HELD:
                    if token in entry.confirmed_tokens:
                        entry.confirmed_tokens.remove(token)
                    elif token in entry.pending_tokens:
                        entry.pending_tokens.remove(token)
                    else:
                        return CL_ERR_NOT_ACQUIRED
                    if entry.total_holds > 0:
                        return CL_SUCCESS
                    rel_token = token
                    self._stories[key] = _StoryEntry(StoryState.RELEASING, token=rel_token)
                elif entry.state is StoryState.UNCERTAIN:
                    if entry.token != token:
                        return CL_ERR_NOT_ACQUIRED
                    rel_token = token
                    self._stories[key] = _StoryEntry(StoryState.RELEASING, token=rel_token)
                else:
                    raise AssertionError(f"unexpected story state {entry.state} under metadata lock for {key}")
        # Shutdown supplies a start deadline and retries releases in its own loop.
        return self._run_release_under_metadata(chronicle, story, rel_token, retry_capacity=start_deadline is None)

    # data

    async def _attempts(self, call: Callable[..., Any], retry: frozenset[int], deadline: float | None,
                        refused: Any, *, handle_key: tuple[str, str] | None = None,
                        acquisition_token: int | None = None, hold_key: tuple[str, str] | None = None,
                        hold_token: int | None = None, not_acquired: Any = None) -> Any:
        """Run `call` in a worker thread; while it returns a status in `retry`, pause 20-100 ms and run it
        again. `deadline` is time.monotonic seconds (None: one attempt). No attempt starts at or after the
        deadline, checked when the worker starts: then the last attempt's outcome is returned, or `refused`
        (CL_ERR_DEADLINE_EXCEEDED, nothing sent) when none started."""
        last = refused
        while True:
            if handle_key is None:
                outcome = await asyncio.to_thread(
                    self._dispatch, call, deadline,
                    hold_key=hold_key, hold_token=hold_token, not_acquired=not_acquired)
            else:
                assert acquisition_token is not None
                outcome = await asyncio.to_thread(
                    self._dispatch_handle, handle_key[0], handle_key[1], acquisition_token, call, deadline,
                    not_acquired, hold_token=hold_token)
            if outcome is _NOT_STARTED:
                return last
            if outcome[0] not in retry or deadline is None:
                return outcome
            last = outcome
            pause = self._rng.uniform(*RETRY_PAUSE_S)
            if self._monotonic() + pause >= deadline:
                return outcome
            await self._sleep(pause)
            if self._monotonic() >= deadline:
                return outcome

    async def write(self, chronicle: str, story: str, record: str | bytes, *, durability: str = "durable",
                    timeout_ms: int = DEFAULT_WRITE_TIMEOUT_MS, attempts: int = DEFAULT_WRITE_ATTEMPTS,
                    deadline: float | None = None, hold_token: int | None = None,
                    fields: Fields | None = None) -> WriteResult:
        """Append a record. The identity is set on success and when durability is unknown."""
        if durability not in DURABILITIES:
            raise ValueError(f"durability must be one of {sorted(DURABILITIES)}")
        _require_uint(timeout_ms, _U32_MAX, "timeout_ms")
        _require_uint(attempts, _U32_MAX, "attempts")
        if hold_token is not None:
            _require_positive_token(hold_token)
        await self.connect()
        acquisition_token = self._confirmed_acquisition_token(chronicle, story, hold_token=hold_token)
        if acquisition_token is None:
            return WriteResult(CL_ERR_NOT_ACQUIRED, 0)
        return await self._attempts(
            lambda handle: self._native_write(handle, record, durability, timeout_ms, attempts, fields),
            WRITE_RETRY_STATUSES, deadline, WriteResult(CL_ERR_DEADLINE_EXCEEDED, 0),
            handle_key=(chronicle, story), acquisition_token=acquisition_token,
            hold_token=hold_token, not_acquired=WriteResult(CL_ERR_NOT_ACQUIRED, 0))

    async def replay(self, chronicle: str, story: str, start: int, end: int, *,
                     deadline: float | None = None, hold_token: int | None = None,
                     predicate: dict | None = None) -> ReplayResult:
        """`ReplayStoryInfo` over [start, end): (status, events, complete_through, holding_back)."""
        _require_uint(start, _U64_MAX, "start")
        _require_uint(end, _U64_MAX, "end")
        if hold_token is not None:
            _require_positive_token(hold_token)
        await self.connect()
        get_predicate = _predicate_for_attempts(predicate, deadline)
        return await self._attempts(lambda: self._native_replay(chronicle, story, start, end, get_predicate()),
                                    READ_RETRY_STATUSES,
                                    deadline, ReplayResult(CL_ERR_DEADLINE_EXCEEDED, [], 0, []),
                                    hold_key=(chronicle, story), hold_token=hold_token,
                                    not_acquired=ReplayResult(CL_ERR_NOT_ACQUIRED, [], 0, []))

    async def tail(self, chronicle: str, story: str, position: Position, max_events: int, *,
                   deadline: float | None = None, hold_token: int | None = None,
                   predicate: dict | None = None) -> TailResult:
        """`TailStory` after `position`: (status, events, next, frontier, holding_back)."""
        position = Position(*position).checked()
        _require_uint(max_events, _U64_MAX, "max_events")
        if hold_token is not None:
            _require_positive_token(hold_token)
        await self.connect()
        get_predicate = _predicate_for_attempts(predicate, deadline)
        return await self._attempts(lambda: self._native_tail(chronicle, story, position, max_events, get_predicate()),
                                    READ_RETRY_STATUSES, deadline,
                                    TailResult(CL_ERR_DEADLINE_EXCEEDED, [], position, 0, []),
                                    hold_key=(chronicle, story), hold_token=hold_token,
                                    not_acquired=TailResult(CL_ERR_NOT_ACQUIRED, [], position, 0, []))

    async def find_links_to(self, chronicle: str, story: str, targets: Iterable[EventKey], type: str,
                            start: int, end: int, *, deadline: float | None = None,
                            hold_token: int | None = None) -> LinksResult:
        """Find links carried by events in [start, end)."""
        _require_uint(start, _U64_MAX, "start")
        _require_uint(end, _U64_MAX, "end")
        if hold_token is not None:
            _require_positive_token(hold_token)
        await self.connect()
        targets = tuple(targets)
        return await self._attempts(
            lambda: self._native_find_links_to(chronicle, story, targets, type, start, end),
            READ_RETRY_STATUSES, deadline, LinksResult(CL_ERR_DEADLINE_EXCEEDED, [], 0, []),
            hold_key=(chronicle, story), hold_token=hold_token,
            not_acquired=LinksResult(CL_ERR_NOT_ACQUIRED, [], 0, []))

    async def playback(self, chronicle: str, story: str, n: int, *, deadline: float | None = None,
                       hold_token: int | None = None) -> PlaybackResult:
        """`StoryHandle.playback(n)`: the newest n events from the keepers' memory, oldest first."""
        _require_uint(n, _U64_MAX, "n")
        if hold_token is not None:
            _require_positive_token(hold_token)
        await self.connect()
        acquisition_token = self._confirmed_acquisition_token(chronicle, story, hold_token=hold_token)
        if acquisition_token is None:
            return PlaybackResult(CL_ERR_NOT_ACQUIRED, [])
        return await self._attempts(
            lambda handle: self._native_playback(handle, n), READ_RETRY_STATUSES, deadline,
            PlaybackResult(CL_ERR_DEADLINE_EXCEEDED, []),
            handle_key=(chronicle, story), acquisition_token=acquisition_token,
            hold_token=hold_token, not_acquired=PlaybackResult(CL_ERR_NOT_ACQUIRED, []))

    # task claims

    async def tasks_supported(self) -> bool:
        """Whether the client library has task claims. Needs no connection."""
        return await asyncio.to_thread(self._native_task_support)

    async def task_name(self, type: str, parameters: dict | None,
                        steps: dict | None) -> tuple[str, list[tuple[str, str, str]]]:
        """The client's task name and the rounded parameters as (key, asked, used). TypeError or ValueError
        names a wrong parameter. Needs no connection."""
        return await asyncio.to_thread(self._native_task_name, type, parameters, steps)

    async def extend_task(self, chronicle: str, task: str, number: int, seconds: int, *, note: str | None = None,
                          deadline: float) -> TaskReply:
        """Extend a task claim. `note` None keeps the saved note."""
        await self.connect()
        return await self._attempts(
            lambda: self._timed(self._native_extend_task, chronicle, task, number, seconds, note),
            WRITE_RETRY_STATUSES, deadline, _TASK_NOT_SENT)

    async def finish_task(self, chronicle: str, task: str, number: int, outcome: str, *,
                          result: EventKey | None = None, text: str = "", error_type: str = "",
                          deadline: float) -> TaskReply:
        """Write the outcome record and finish the task claim as "done" or "failed", through the native helper."""
        await self.connect()
        return await self._attempts(
            lambda: self._with_helper(self._timed, self._native_finish_task, chronicle, task, number, outcome, result,
                                      text, error_type),
            frozenset(), deadline, _TASK_NOT_SENT)

    async def release_task(self, chronicle: str, task: str, number: int, *, deadline: float) -> TaskReply:
        """Give a task up without an outcome."""
        await self.connect()
        return await self._attempts(lambda: self._timed(self._native_release_task, chronicle, task, number),
                                    WRITE_RETRY_STATUSES, deadline, _TASK_NOT_SENT)

    async def list_tasks(self, chronicle: str, prefix: str = "", *, exact: bool = False, states: Iterable[str] = (),
                         after: str = "", limit: int = 100, deadline: float) -> TaskClaimList:
        """The current claim of each task in name order, or with `exact` every claim of one task, newest first."""
        await self.connect()
        states = tuple(states)
        return await self._attempts(
            lambda: self._timed(self._native_list_tasks, chronicle, prefix, exact, states, after, limit),
            WRITE_RETRY_STATUSES, deadline, TaskClaimList(CL_ERR_DEADLINE_EXCEEDED, []))

    def _timed(self, call: Callable[..., Any], *args: Any) -> Any:
        """Send a question about task claims and note when."""
        asked = self._monotonic()
        return call(*args)._replace(asked=asked)

    def visor_now(self, answer: TaskReply | TaskClaimList) -> int:
        """The visor's clock now, or a little later, or 0 if the answer has no time of the visor."""
        if not answer.now or answer.asked is None:
            return answer.now
        return answer.now + int((self._monotonic() - answer.asked) * 1_000_000_000)

    def _with_helper(self, call: Callable[..., TaskReply], *args: Any) -> TaskReply:
        """Run a native helper call, which may acquire the outcome story."""
        with self._state_lock:
            self._helper_calls += 1
        try:
            return call(*args)
        finally:
            with self._state_lock:
                self._helper_calls -= 1

    # native calls, run in worker threads

    def _portal_accepts(self) -> bool:
        raise NotImplementedError

    def _native_connect(self) -> int:
        raise NotImplementedError

    def _native_disconnect(self) -> int:
        raise NotImplementedError

    def _native_create_chronicle(self, chronicle: str) -> int:
        raise NotImplementedError

    def _native_show_stories(self, chronicle: str) -> tuple[int, list[str]]:
        raise NotImplementedError

    def _native_acquire(self, chronicle: str, story: str, create: bool) -> tuple[int, Any]:
        raise NotImplementedError

    def _native_release(self, chronicle: str, story: str) -> int:
        raise NotImplementedError

    def _native_write(self, handle: Any, record: str | bytes, durability: str, timeout_ms: int,
                      attempts: int, fields: Fields | None) -> WriteResult:
        raise NotImplementedError

    def _native_replay(self, chronicle: str, story: str, start: int, end: int, predicate: dict | None) -> ReplayResult:
        raise NotImplementedError

    def _native_tail(self, chronicle: str, story: str, position: Position, max_events: int,
                     predicate: dict | None) -> TailResult:
        raise NotImplementedError

    def _native_find_links_to(self, chronicle: str, story: str, targets: tuple[EventKey, ...], type: str,
                              start: int, end: int) -> LinksResult:
        raise NotImplementedError

    def _native_playback(self, handle: Any, n: int) -> PlaybackResult:
        raise NotImplementedError

    def _native_task_support(self) -> bool:
        raise NotImplementedError

    def _native_task_name(self, type: str, parameters: dict | None,
                          steps: dict | None) -> tuple[str, list[tuple[str, str, str]]]:
        raise NotImplementedError

    def _native_start_task(self, chronicle: str, task: str, holder: str, seconds: int, note: str, after: int,
                           request_id: str, look_up: bool, ask_for_ms: int, look_up_for_ms: int) -> TaskReply:
        raise NotImplementedError

    def _native_extend_task(self, chronicle: str, task: str, number: int, seconds: int, note: str | None) -> TaskReply:
        raise NotImplementedError

    def _native_finish_task(self, chronicle: str, task: str, number: int, outcome: str, result: EventKey | None,
                            text: str, error_type: str) -> TaskReply:
        raise NotImplementedError

    def _native_release_task(self, chronicle: str, task: str, number: int) -> TaskReply:
        raise NotImplementedError

    def _native_list_tasks(self, chronicle: str, prefix: str, exact: bool, states: tuple[str, ...], after: str,
                           limit: int) -> TaskClaimList:
        raise NotImplementedError


class TaskStart:
    """One start of a task: claim() and, after its answer "claimed", look_up(). It uses the native helper.

    The object owns the task claim until the agent is told of it. Whoever ends the start without an answer, at whatever
    moment, calls give_up(): then no step is sent any more, and a task claim that was made is given back. told() ends
    that, so a claim the agent knows is never given back here.

    A start uses no story handle, so Disconnect does not wait for it. Its steps run in daemon threads of their own, for
    which a stopping server does not wait either, and which take no place in the pool of the other calls."""

    def __init__(self, backend: Backend, chronicle: str, task: str, holder: str, seconds: int, note: str = ""):
        self._backend = backend
        self._chronicle, self._task = chronicle, task
        self._claim_as = (holder, seconds, note)
        self.claimed: TaskReply | None = None  # the answer "claimed"
        self._answered = _TASK_NOT_SENT  # the last answer of claim() with a time of the visor
        self._lock = threading.Lock()  # for the three below
        self._untold: TaskClaim | None = None  # the claim that the agent does not know of
        self._running = False  # a step; it looks at _over when it ends
        self._over = False

    async def claim(self, *, after: int = 0, deadline: float) -> TaskReply:
        """Claim the task with a new request id. Any answer but "claimed" is final. With `after` there is no lookup,
        and it is "start".

        The helper may repeat an unanswered claim for 40% of the time left until `deadline`, and the last call can
        run on. The chronicle is created only when the visor does not know it: CreateChronicle would wait behind an
        acquire."""
        backend = self._backend

        def ask() -> TaskReply:
            left = max(0.01, deadline - backend._monotonic())
            reply = backend._timed(backend._native_start_task, self._chronicle, self._task, *self._claim_as, after, "",
                                   False, int(left * 400), 0)
            if reply.now:  # 0 when the visor did not answer
                self._answered = reply
            return reply

        def wanted() -> bool:
            with self._lock:
                return not self._over and backend._monotonic() < deadline

        await backend.connect()
        reply = await self._step(ask, deadline)
        if reply.status == CL_ERR_NOT_EXIST and reply.answer == "refused" and backend._monotonic() < deadline:
            status = await backend.ensure_story(self._chronicle, TASK_OUTCOME_STORY, wanted=wanted)
            if status != CL_SUCCESS:
                return TaskReply(status, reason="The chronicle could not be created.")
            reply = await self._step(ask, deadline)
        if reply.answer == "start" and not after:
            reply = self.claimed = reply._replace(answer="claimed")
        return reply

    def now(self) -> int:
        """The visor's clock now, from the last answer of claim(), or 0 before an answer."""
        return self._backend.visor_now(self._answered)

    async def look_up(self) -> TaskReply:
        """Look for an earlier outcome for up to `task_lookup_s` and never longer than the task claim. Only the answer
        "start" allows the work, and only while the claim has time left when the agent is told. The helper gets the
        claim again by its request id, and asks the visor after the lookup whether it is still held."""
        backend, claimed = self._backend, self.claimed
        reply = await self._step(
            lambda: backend._timed(backend._native_start_task, self._chronicle, self._task, *self._claim_as, 0,
                                   claimed.request_id, True, int(backend.task_answer_s * 400),
                                   int(backend.task_lookup_s * 1000)), None)
        if not reply.now:
            reply = reply._replace(now=claimed.now, asked=claimed.asked)
        if reply.answer == "unknown" and reply.claim is None and reply.status != CL_ERR_TASK_CLAIM_LOST:
            return reply._replace(claim=claimed.claim)
        # A claim of this call that is released was given back by the helper. One that is held may still be there.
        if reply.status == CL_ERR_TASK_CLAIM_LOST and (
                reply.claim is None or reply.claim.number != claimed.claim.number
                or reply.claim.state not in ("held", "released")):
            return reply._replace(claim=None, reason="The task claim was ended while the lookup ran.")
        return reply

    def told(self) -> None:
        """The agent gets the answer now. Without effect after give_up()."""
        with self._lock:
            if not self._over:
                self._untold = None

    def give_up(self) -> None:
        """The agent gets no answer about the claim. Returns at once: a running step gives the claim back when it ends,
        otherwise a daemon thread does."""
        with self._lock:
            self._over = True
            claim = None if self._running else self._untold
            if not self._running:
                self._untold = None
        if claim is not None:
            threading.Thread(target=self._give_back, args=(claim,), name="chronolog-mcp-task-start",
                             daemon=True).start()

    def _give_back(self, claim: TaskClaim) -> None:
        """Release the claim. A release that was refused and not sent is repeated, but not after the claim's end or
        once the backend is closed."""
        backend = self._backend
        until = backend._monotonic() + min(GIVE_BACK_S, (claim.until - self.now()) / 1_000_000_000)
        with contextlib.suppress(BackendUnbound):
            while True:
                reply = backend._dispatch(
                    lambda: backend._native_release_task(self._chronicle, self._task, claim.number), until,
                    drained=False)
                if reply is _NOT_STARTED:
                    return
                pause = backend._rng.uniform(*RETRY_PAUSE_S)
                if reply.status not in WRITE_RETRY_STATUSES or backend._monotonic() + pause >= until:
                    return
                time.sleep(pause)

    async def _step(self, call: Callable[[], TaskReply], deadline: float | None) -> TaskReply:
        from chronomcp.server import _in_daemon_thread
        backend = self._backend

        def send() -> TaskReply:
            with self._lock:
                if self._over:
                    return _TASK_NOT_SENT
                self._running = True
            reply = None
            try:
                reply = backend._with_helper(call)
                return reply
            finally:
                self._step_ended(reply)

        reply = await _in_daemon_thread("chronolog-mcp-task-start",
                                        lambda: backend._dispatch(send, deadline, drained=False))
        return _TASK_NOT_SENT if reply is _NOT_STARTED else reply

    def _step_ended(self, reply: TaskReply | None) -> None:
        with self._lock:
            self._running = False
            if reply is not None:
                if reply.answer == "start":
                    # Another number than before if the chronicle was destroyed and made again during the start.
                    self._untold = reply.claim
                elif self._untold is not None and reply.claim is not None and (
                        reply.claim.number, reply.claim.state) != (self._untold.number, "held"):
                    self._untold = None  # the lookup has ended the claim, or somebody else did
            claim = self._untold if self._over else None
            if self._over:
                self._untold = None
        if claim is not None:
            self._give_back(claim)


def _require_names(*names: str) -> None:
    for name in names:
        if not isinstance(name, str) or not name:
            raise ValueError("chronicle and story names must be non-empty strings")


def _require_positive_token(token: Any) -> int:
    if isinstance(token, bool) or not isinstance(token, int) or token <= 0:
        raise ValueError("hold token must be a positive integer")
    return token


def _link_terms(predicate: dict | None) -> Iterable[Any] | None:
    if not isinstance(predicate, dict):
        return None
    terms = predicate.get("link_to")
    if terms is None or isinstance(terms, (str, bytes)):
        return None
    try:
        return iter(terms)
    except TypeError:
        return None


def _predicate_for_attempts(predicate: dict | None, deadline: float | None) -> Callable[[], dict | None]:
    if deadline is None or not isinstance(predicate, dict) or "link_to" not in predicate:
        return lambda: predicate

    # A retry must see the same link terms even if the caller supplied a generator.
    @cache
    def get_predicate() -> dict | None:
        terms = _link_terms(predicate)
        return {**predicate, "link_to": tuple(terms)} if terms is not None else predicate

    return get_predicate


# The real backend


class ChronologBackend(Backend):
    """The backend over `py_chronolog_client`, one reader-mode Client per process."""

    def __init__(self, endpoints: Endpoints, *, module: Any = None, probe_timeout_s: float = 1.0, **kwargs: Any):
        super().__init__(**kwargs)
        self.endpoints = endpoints
        self._module = module
        self._client = None
        self._probe_timeout_s = probe_timeout_s

    def describe_endpoints(self) -> str:
        return self.endpoints.portal.text()

    def _load(self) -> Any:
        if self._module is None:
            try:
                import py_chronolog_client
            except ImportError as error:
                raise BackendUnbound(
                    f"cannot import py_chronolog_client ({error}); run the server with the install tree's "
                    f"lib directory on PYTHONPATH and LD_LIBRARY_PATH (bin/chronolog-mcp sets both)",
                    permanent=True) from error
            self._module = py_chronolog_client
        return self._module

    def _portal_accepts(self) -> bool:
        portal = self.endpoints.portal
        try:
            with socket.create_connection((portal.host, portal.port), timeout=self._probe_timeout_s):
                return True
        except OSError:
            return False

    def _native_connect(self) -> int:
        module = self._load()
        if self._client is None:
            portal, query = self.endpoints.portal, self.endpoints.query
            self._client = module.Client(
                module.ClientPortalServiceConf(portal.protocol, portal.host, portal.port, portal.provider_id),
                module.ClientQueryServiceConf(query.protocol, query.host, query.port, query.provider_id))
        return int(self._client.Connect())

    def _native_disconnect(self) -> int:
        # The Client object is kept: dropping the last one starts the context's cleanup (chronolog_client.h).
        return int(self._client.Disconnect())

    def _native_create_chronicle(self, chronicle: str) -> int:
        return int(self._client.CreateChronicle(chronicle))

    def _native_show_stories(self, chronicle: str) -> tuple[int, list[str]]:
        status, names = self._client.ShowStories(chronicle)
        return int(status), [str(name) for name in names]

    def _native_acquire(self, chronicle: str, story: str, create: bool) -> tuple[int, Any]:
        acquire = self._client.AcquireStory if create else self._client.AcquireExistingStory
        status, handle = acquire(chronicle, story)
        return int(status), handle

    def _native_release(self, chronicle: str, story: str) -> int:
        return int(self._client.ReleaseStory(chronicle, story))

    def _native_write(self, handle: Any, record: str | bytes, durability: str, timeout_ms: int,
                      attempts: int, fields: Fields | None) -> WriteResult:
        module = self._module
        options = module.LogEventOptions()
        options.durability = module.Durability.Durable if durability == "durable" else module.Durability.Accepted
        options.timeout_ms = timeout_ms
        options.attempts = attempts
        fields = Fields() if fields is None else fields
        links = [module.EventLink(link.type, module.EventId(*link.target)) for link in fields.links]
        # Disconnect clears the client's ID, so read it before appending.
        client_id = int(self._client.client_id())
        try:
            result = handle.append_event(record, kind=fields.kind, actor=fields.actor,
                                         attributes=fields.attributes, links=links, options=options)
        except module.StoryReleasedError:
            return WriteResult(CL_ERR_NOT_ACQUIRED, 0)
        status = int(result.status)
        if status in (CL_SUCCESS, CL_ERR_DURABILITY_UNKNOWN):
            return WriteResult(status, int(result.timestamp), client_id, int(result.event_index))
        return WriteResult(status, 0)

    def _native_predicate(self, predicate: dict | None) -> dict | None:
        links = _link_terms(predicate)
        if links is None:
            return predicate
        terms = []
        for link in links:
            if not isinstance(link, Link):
                terms.append(link)
            elif link.target is None:
                terms.append(link.type)
            else:
                target = self._module.EventId(*link.target)
                terms.append(self._module.EventLink(link.type, target) if link.type != "" else target)
        return {**predicate, "link_to": terms}

    def _native_replay(self, chronicle: str, story: str, start: int, end: int, predicate: dict | None) -> ReplayResult:
        status, events, complete_through, holding_back = self._client.ReplayStoryInfo(
            chronicle, story, start, end, predicate=self._native_predicate(predicate))
        return ReplayResult(int(status), _events(events), int(complete_through), holding_back_pairs(holding_back))

    def _native_tail(self, chronicle: str, story: str, position: Position, max_events: int,
                     predicate: dict | None) -> TailResult:
        after = self._module.TailPosition()
        after.time, after.has_id, after.client_id, after.index = position
        status, events, info = self._client.TailStory(
            chronicle, story, after, max_events, predicate=self._native_predicate(predicate))
        following = info.next
        return TailResult(int(status), _events(events),
                          Position(int(following.time), bool(following.has_id), int(following.client_id),
                                   int(following.index)),
                          int(info.frontier), holding_back_pairs(info.holding_back))

    def _native_find_links_to(self, chronicle: str, story: str, targets: tuple[EventKey, ...], type: str,
                              start: int, end: int) -> LinksResult:
        status, links, complete_through, holding_back = self._client.FindLinksTo(
            chronicle, story, [self._module.EventId(*target) for target in targets], type, start, end)
        return LinksResult(int(status),
                           [FoundLink(_event_key(link.source), link.type, _event_key(link.target)) for link in links],
                           int(complete_through), holding_back_pairs(holding_back))

    def _native_playback(self, handle: Any, n: int) -> PlaybackResult:
        module = self._module
        events = module.EventList()
        try:
            status = int(handle.playback(n, events))
        except module.StoryReleasedError:
            return PlaybackResult(CL_ERR_NOT_ACQUIRED, [])
        return PlaybackResult(status, _events(events) if status in (CL_SUCCESS, CL_ERR_PARTIAL_RESULT) else [])

    def _native_task_support(self) -> bool:
        module = self._load()
        return hasattr(module, "TaskClaims") and hasattr(module.Client, "ListTaskClaims")

    def _native_task_name(self, type: str, parameters: dict | None,
                          steps: dict | None) -> tuple[str, list[tuple[str, str, str]]]:
        named = self._load().task_name(type, parameters, steps)
        return named.name, list(named.rounded)

    def _native_start_task(self, chronicle: str, task: str, holder: str, seconds: int, note: str, after: int,
                           request_id: str, look_up: bool, ask_for_ms: int, look_up_for_ms: int) -> TaskReply:
        helper = self._module.TaskClaims(self._client, chronicle, ask_for_ms=ask_for_ms, look_up_for_ms=look_up_for_ms)
        return _helper_reply(helper.start(task, holder, seconds=seconds, note=note, request_id=request_id, after=after,
                                          look_up=look_up))

    def _native_finish_task(self, chronicle: str, task: str, number: int, outcome: str, result: EventKey | None,
                            text: str, error_type: str) -> TaskReply:
        module = self._module
        states = module.TaskClaimState
        return _helper_reply(module.TaskClaims(self._client, chronicle).finish(
            task, number, states.Done if outcome == "done" else states.Failed,
            result=None if result is None else module.EventId(*result), text=text, error_type=error_type))

    def _native_extend_task(self, chronicle: str, task: str, number: int, seconds: int, note: str | None) -> TaskReply:
        return _claim_reply(self._client.ExtendTaskClaim(chronicle, task, number, seconds, note))

    def _native_release_task(self, chronicle: str, task: str, number: int) -> TaskReply:
        return _claim_reply(self._client.ReleaseTaskClaim(chronicle, task, number))

    def _native_list_tasks(self, chronicle: str, prefix: str, exact: bool, states: tuple[str, ...], after: str,
                           limit: int) -> TaskClaimList:
        named = [getattr(self._module.TaskClaimState, state.capitalize()) for state in states]
        listed = self._client.ListTaskClaims(chronicle, prefix, exact, named, after, limit)
        return TaskClaimList(int(listed.status), [_task_claim(claim) for claim in listed.claims], bool(listed.more),
                             int(listed.now))


def _task_claim(native: Any) -> TaskClaim | None:
    if native is None:
        return None
    return TaskClaim(native.task, int(native.number), native.holder, native.note, native.state.name.lower(),
                     int(native.claimed_at), int(native.until),
                     None if native.result is None else _event_key(native.result))


def _claim_reply(native: Any) -> TaskReply:
    return TaskReply(int(native.status), claim=_task_claim(native.claim), previous=_task_claim(native.previous),
                     now=int(native.now))


def _helper_reply(native: Any) -> TaskReply:
    record = native.outcome_record
    return _claim_reply(native)._replace(
        # AlreadyYours becomes already_yours.
        answer=re.sub(r"(?<!^)(?=[A-Z])", "_", native.answer.name).lower(), reason=native.reason,
        outcome_record=None if record is None else _event_key(record), record_missing=bool(native.record_missing),
        request_id=native.request_id)


def _event_key(native: Any) -> EventKey:
    return EventKey(native.chronicle, native.story, int(native.time), int(native.client_id), int(native.index))


def _events(native: Iterable[Any]) -> list[Event]:
    return [
        Event(int(e.time()), int(e.client_id()), int(e.index()), bytes(e.log_record_bytes()),
              Fields(e.kind(), e.actor(), e.attributes(),
                     tuple(Link(link.type, _event_key(link.target)) for link in e.links())))
        for e in native
    ]
