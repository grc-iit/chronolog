"""In-memory double of a 3.x deployment and of the MCP backend over it.

`FakeCluster` is the deployment: chronicles, stories, keepers, a clock the test moves, and scripted answers.
`FakeBackend` is one MCP server process's client over it: a `Backend` subclass, so connecting, retries,
deadlines, close and acquisition counting are the real code, and only the native calls are modelled here.
A server restart is a new `FakeBackend` on the same cluster (new client id, no memory of earlier stamps).

What it models, and where the rule comes from (paths in the ChronoLog tree):

- Stamping: an event's time is the host clock (`FakeBackend.host_offset_ns` from the keeper clock), strictly
  increasing per process, also across refused writes (client/cpp/src/ChronologTimer.cpp:42). A keeper
  refuses a time below the story frontier (CL_ERR_EVENT_TOO_LATE) or more than `early_bound_s` ahead of its
  clock (CL_ERR_EVENT_TOO_EARLY), and the write stores nothing. Each event goes to one keeper, in turn.
- Write outcomes: `script_write` makes the next write return a given status. CL_ERR_DURABILITY_UNKNOWN
  (with the stamp) and CL_ERR_OUTCOME_UNCONFIRMED (event_time 0, as an unanswered accepted append,
  StorytellerClient.cpp:249) land the event `lands_after_s` later on the keeper clock, or never with None.
  Any other scripted status stores nothing. An event that will land holds the frontier below its time
  until it lands: no keeper admits an event below its frontier, and a keeper replaying its WAL reports no
  claim until it is done (design 6.2).
- Writes and filtered reads check the client limits before consuming scripted replies. A refused write
  gets no stamp. Replay and tail apply predicates before counting events against read limits or cuts.
- The frontier: per story `clock - lag_s`, never decreasing; a keeper frozen by `freeze_keeper` keeps the
  value it had. Keeper bounds and the story bound follow ReplayCoverage.h: a keeper that does not claim
  (no_answer, restart_gate, mode_off) has bound 0 (keeperBound, :76-90), a truncated reply is bounded at its
  last served event, or start when it served none (:97-117), the story bound is the lowest keeper bound,
  and every keeper whose bound is 0 or equals the story bound is in holding_back (storyCoverage, :121-147).
  No roster gives bound 0 and ("", "no_roster") (:124-128).
- The archive: `archive(chronicle, story, below)` confirms the events below `below` into archive files of
  `archive_file_s` (aligned) and moves the boundary B there; keepers then hold only events at or above B.
- Replay: archived events of [start, end) plus the in-memory events of the keepers that answer, those
  above a keeper's own frontier only with `live_tail_read` (design 6.1). complete_through is the story
  bound clamped to end (:146). The reply is incomplete, CL_ERR_PARTIAL_RESULT, when a keeper did not
  answer or was truncated (HotRangeSplit.h:111 planReplay). The archive is read when B is above the
  read start, or a keeper did not answer (planReplay, :111-128); the read start is 1 when the request
  started at 0 (HotRangeSplit.h:65). `archive_unreadable` fails that read: the reply is partial,
  complete_through is capped at the read start, holding_back gains archive_unreadable, and no archived
  event is returned (QueryResponseTransferAgent.cpp:64-68, ArchiveReadingAgent.cpp:96-104).
  `truncate_next_replay(keep)` truncates the first keeper's reply at `keep` events.
- Tail (PlaybackService.cpp:598-649, tail design 5.4): each keeper serves at most max_events of its sealed
  in-memory events after `after` (:605 fetchHotRanges), and a keeper with more is truncated; mode off
  gives CL_ERR_FRONTIER_UNAVAILABLE only when a rostered keeper answers MODE_OFF
  (PlaybackService.cpp:610, TailCut.h:138-142). With no roster the reply is CL_SUCCESS, frontier 0,
  the unchanged cursor and holding_back no_roster (ReplayCoverage.h:124-128, TailCut.h:143-160).
  The archive read covers [max(after.time, 1), min(B, story bound end))
  file by file, each whole, and stops once max_events events after `after` are read, its stop point X
  being the start of the first file not read, or the read's end when all were read (TailCut.h:51-75
  planTailArchiveRead; HDF5ArchiveReadingAgent.cpp readArchivedStoryBounded).
  A filtered tail also stops between file start times at `archive_scan_limit` scanned events. An empty
  page can advance the cursor to the next file start.
  `archive_unreadable` fails that read (X = after.time). The cut ports cutTail (TailCut.h:128-193).
- playback(n): the newest n events in the memory of the keepers that answer (open chunks above a keeper's
  frontier only with `live_tail_read`, KeeperChunkRetentionStore.h:621-628), within `playback_window_s`
  of the clock when set. No keeper answering gives CL_ERR_QUERY_TIMED_OUT and no events; some not
  answering gives CL_ERR_PARTIAL_RESULT (client/cpp/src/KeeperTailReader.cpp:256-259).
- Task claims: the visor's rules (TaskClaimRules.h) on the cluster's clock, and the task helper's order of steps
  (client/cpp/src/TaskClaims.cpp): claim, acquire task.outcomes, look for the outcome record with the highest claim
  number, then start, finish the claim from that record, or release it when the lookup is not complete. A
  finish writes the outcome record first. The lookup needs reads complete to 60 s before the claim, and to the end
  of an expired or released claim before it, at most to the new claim. While it waits for that, each of its pauses
  of 10 ms is 1 s on the cluster's clock, and its time limit counts there too. A repeated request id gets its
  claim again while that is the newest one, and never makes a second. `task_calls` lists the visor calls that were
  sent, `task_statuses` scripts answers that change nothing, and the two gates hold a call before the visor or in
  the lookup.
- replay, tail and playback need the calling process's own acquisition (CL_ERR_NOT_ACQUIRED).
"""
from __future__ import annotations

from collections import deque
from dataclasses import dataclass, field
from decimal import ROUND_FLOOR, Decimal
import itertools
from operator import index
import threading
import time
from typing import Any, Iterable

from chronomcp.backend import (
    CL_ERR_CHRONICLE_EXISTS,
    CL_ERR_DEADLINE_EXCEEDED,
    CL_ERR_DURABILITY_UNAVAILABLE,
    CL_ERR_DURABILITY_UNKNOWN,
    CL_ERR_EVENT_TOO_EARLY,
    CL_ERR_EVENT_TOO_LATE,
    CL_ERR_FRONTIER_UNAVAILABLE,
    CL_ERR_INVALID_ARG,
    CL_ERR_NO_CONNECTION,
    CL_ERR_NO_KEEPERS,
    CL_ERR_NO_PLAYERS,
    CL_ERR_NOT_ACQUIRED,
    CL_ERR_NOT_EXIST,
    CL_ERR_OUTCOME_UNCONFIRMED,
    CL_ERR_PARTIAL_RESULT,
    CL_ERR_QUERY_TIMED_OUT,
    CL_ERR_RPC_CAPACITY,
    CL_ERR_SHUTDOWN_INCOMPLETE,
    CL_ERR_TASK_CLAIM_HELD,
    CL_ERR_TASK_CLAIM_LOST,
    CL_ERR_TASK_DONE,
    CL_ERR_TASK_FAILED_BEFORE,
    CL_SUCCESS,
    TASK_OUTCOME_STORY,
    Backend,
    BackendState,
    Event,
    EventKey,
    Fields,
    FoundLink,
    Link,
    LinksResult,
    PlaybackResult,
    Position,
    ReplayResult,
    TailResult,
    TaskClaim,
    TaskClaimList,
    TaskReply,
    WriteResult,
)

NS = 1_000_000_000
# TailCut.h:29 kTailMaxEvents and PlaybackService.cpp:367 replay fetchHotRanges cap per keeper
TAIL_MAX_EVENTS = 262144
REPLAY_MAX_EVENTS = 262144
KEEPER_STATES = frozenset({"claim", "no_answer", "restart_gate", "mode_off"})
# write statuses after which the event may still be stored (chronolog_client.h, log_event)
# The task helper repeats a lookup after these (retryLookup in client/cpp/src/TaskClaims.cpp).
RETRIED_LOOKUPS = frozenset({
    CL_ERR_NOT_ACQUIRED, CL_ERR_NO_KEEPERS, CL_ERR_NO_CONNECTION, CL_ERR_NO_PLAYERS, CL_ERR_QUERY_TIMED_OUT,
    CL_ERR_PARTIAL_RESULT, CL_ERR_DEADLINE_EXCEEDED, CL_ERR_OUTCOME_UNCONFIRMED, CL_ERR_RPC_CAPACITY,
    CL_ERR_SHUTDOWN_INCOMPLETE})
UNCERTAIN_WRITES = frozenset({CL_ERR_DURABILITY_UNKNOWN, CL_ERR_OUTCOME_UNCONFIRMED})

Key = tuple[int, int, int, int]


def _text(value: Any, name: str) -> str:
    if not isinstance(value, str):
        raise TypeError(f"{name} requires str values")
    return value


def _attributes(value: Any) -> dict[str, str]:
    if not isinstance(value, dict):
        raise TypeError("attributes must be a dict")
    return {_text(key, "attributes"): _text(text, "attributes") for key, text in value.items()}


def _identity(parts: tuple, name: str) -> tuple[int, int, int]:
    if not isinstance(parts, tuple) or len(parts) != 3:
        raise TypeError(f"{name} requires (time, client_id, index) tuples")
    time, client_id, event_index = map(index, parts)
    if not (0 <= time < 1 << 64 and 0 <= client_id < 1 << 64 and 0 <= event_index < 1 << 32):
        raise TypeError(f"{name} has an integer out of range")
    return time, client_id, event_index


def _event_key(value: Any) -> EventKey:
    chronicle, story, time, client_id, event_index = EventKey(*value)
    return EventKey(_text(chronicle, "chronicle"), _text(story, "story"),
                    *_identity((time, client_id, event_index), "EventId"))


class _InvalidField(ValueError):
    pass


def _text_size(text: str, maximum: int, *, required: bool = False, reserved: bool = False) -> int:
    size = len(text.encode("utf-8"))
    if size > maximum or (required and size == 0) or (reserved and text.startswith("chronolog.")):
        raise _InvalidField
    return size


def _target_size(target: EventKey) -> int:
    if target.time == 0:
        raise _InvalidField
    return _text_size(target.chronicle, 65535, required=True) + _text_size(target.story, 65535, required=True)


def _checked_fields(fields: Fields | None) -> Fields | None:
    """Return normalized fields, or None if the client rejects their values."""
    if fields is None:
        return Fields()
    kind = _text(fields.kind, "kind")
    actor = _text(fields.actor, "actor")
    attributes = {} if fields.attributes is None else _attributes(fields.attributes)
    links = []
    for link in fields.links:
        if not isinstance(link, Link):
            raise TypeError("fields.links requires Link items")
        links.append(Link(_text(link.type, "link type"), _event_key(link.target)))
    if len(attributes) > 64 or len(links) > 16:
        return None
    try:
        # Header, attribute lengths, and link lengths and identity in EventFields.h.
        size = 7 + _text_size(kind, 64, reserved=True) + _text_size(actor, 256)
        size += sum(6 + _text_size(key, 256, required=True) + _text_size(value, 65536)
                    for key, value in attributes.items())
        size += sum(25 + _text_size(link.type, 64, required=True, reserved=True) + _target_size(link.target)
                    for link in links)
    except (_InvalidField, UnicodeEncodeError):
        return None
    return Fields(kind, actor, attributes, tuple(links)) if size <= 65536 else None


def _predicate_items(value: Any, name: str) -> Iterable[Any]:
    if isinstance(value, (str, bytes)):
        raise TypeError(f"{name} requires an iterable of items")
    return iter(value)


def _predicate_link(value: Link | str) -> Link:
    if isinstance(value, str):
        return Link(value, None)
    if not isinstance(value, Link):
        raise TypeError("link_to requires Link or str items")
    return Link(_text(value.type, "link type"), None if value.target is None else _event_key(value.target))


def _checked_predicate(predicate: dict | None) -> dict | None:
    """Fix the read's terms before scanning. None signals CL_ERR_INVALID_ARG."""
    if predicate is None:
        return {}
    if not isinstance(predicate, dict):
        raise TypeError("predicate must be a dict or None")
    terms = {}
    for key, value in tuple(predicate.items()):
        if key in ("kinds", "actors"):
            items = (value,) if key == "actors" and isinstance(value, str) else _predicate_items(value, key)
            terms[key] = tuple(_text(item, key) for item in items)
        elif key == "attributes":
            terms[key] = _attributes(value)
        elif key == "link_to":
            terms[key] = tuple(_predicate_link(item) for item in _predicate_items(value, key))
        elif key == "event_ids":
            terms[key] = tuple(_identity(item, key) for item in _predicate_items(value, key))
        else:
            raise ValueError(f"unknown predicate key {key!r}")
    if sum(map(len, terms.values())) > 256 or any(time == 0 for time, _, _ in terms.get("event_ids", ())):
        return None
    try:
        for kind in terms.get("kinds", ()):
            _text_size(kind, 64, required=True, reserved=True)
        for actor in terms.get("actors", ()):
            _text_size(actor, 256, required=True)
        size = sum(_text_size(key, 256, required=True) + _text_size(value, 65536)
                   for key, value in terms.get("attributes", {}).items())
        for link in terms.get("link_to", ()):
            size += _text_size(link.type, 64, required=link.target is None, reserved=True)
            if link.target is not None:
                size += _target_size(link.target)
    except (_InvalidField, UnicodeEncodeError):
        return None
    return terms if size <= 65536 else None


def _matches(event: Event, predicate: dict | None) -> bool:
    if not predicate:
        return True
    fields = event.fields
    kinds = predicate.get("kinds")
    actors = predicate.get("actors")
    ids = predicate.get("event_ids")
    return (
        (not kinds or bool(fields.kind) and fields.kind in kinds)
        and (not actors or bool(fields.actor) and fields.actor in actors)
        and all(key in fields.attributes and fields.attributes[key] == value
                for key, value in predicate.get("attributes", {}).items())
        and all(any((term.type == "" or term.type == link.type)
                    and (term.target is None or term.target == link.target) for link in fields.links)
                for term in predicate.get("link_to", ()))
        and (not ids or (event.time, event.client_id, event.index) in ids)
    )


class FakeClock:
    """The keeper clock, in nanoseconds; only the test moves it, and a task lookup that waits for reads."""

    def __init__(self, start_ns: int = 1_700_000_000 * NS):
        self._now = start_ns
        self._lock = threading.Lock()

    def now_ns(self) -> int:
        with self._lock:
            return self._now

    def advance(self, seconds: float = 0, ns: int = 0) -> int:
        with self._lock:
            self._now += int(seconds * NS) + ns
            return self._now

    def set_ns(self, value: int) -> None:
        with self._lock:
            self._now = value


@dataclass
class _Scripted:
    status: int
    lands_after_s: float | None = 0


@dataclass
class _Pending:
    event: Event
    keeper: str
    land_at: int


@dataclass
class _Story:
    events: dict[Key, Event] = field(default_factory=dict)
    owner: dict[Key, str] = field(default_factory=dict)
    archived: set[Key] = field(default_factory=set)
    # archive files (start, end), in start order; every archived event lies in one
    files: list[tuple[int, int]] = field(default_factory=list)
    boundary: int = 0
    pending: list[_Pending] = field(default_factory=list)
    natural: int = 0
    holders: set[int] = field(default_factory=set)
    no_roster: bool = False

    def in_memory(self, keeper: str | None = None) -> list[Event]:
        return sorted((e for k, e in self.events.items()
                       if k not in self.archived and (keeper is None or self.owner[k] == keeper)), key=Event.key)


def _bound_end(bound: Key) -> int:
    """TailCut.h:37-40 boundEndTime: an identity at time t reaches into t."""
    return bound[0] + 1 if bound[1] and bound[0] < (1 << 64) - 1 else bound[0]


FAKE_PORTAL = "ofi+tcp://fake:5555/55"
# The deployment key a server connected to a FakeCluster with the default portal and no lease binds.
FAKE_DEPLOYMENT = f"portal:{FAKE_PORTAL}"


def bind_fake(app) -> None:
    """Bind the app's state as its first connection to the default FakeCluster will, so records a
    test seeds before connecting belong to that deployment."""
    if app.state is not None:
        app.state.bind(FAKE_DEPLOYMENT)


def open_state(identity: str, home):
    """``State.open`` bound to the default FakeCluster's deployment key, as a connected server's is."""
    from chronomcp.state import State

    state = State.open(identity, home=home)
    state.bind(FAKE_DEPLOYMENT)
    return state


class FakeCluster:
    """A 3.x deployment in memory. Public attributes may be changed by the test at any time."""

    def __init__(self, clock: FakeClock | None = None, *, lag_s: float = 16, early_bound_s: float = 30,
                 keepers: list[str] | None = None, live_tail_read: bool = True, wal: bool = True,
                 portal_up: bool = True, archive_file_s: float = 10,
                 replay_max_events: int = REPLAY_MAX_EVENTS, portal: str = FAKE_PORTAL):
        self.clock = clock or FakeClock()
        # The portal the backend names. Another value is another deployment to the server.
        self.portal = portal
        self.lag_s = lag_s
        self.early_bound_s = early_bound_s
        self.keepers = list(keepers or ["keeper-1"])
        self.live_tail_read = live_tail_read
        self.wal = wal
        self.portal_up = portal_up
        self.archive_file_s = archive_file_s
        self.replay_max_events = replay_max_events
        self.archive_scan_limit = TAIL_MAX_EVENTS
        self.archive_unreadable = False
        self.playback_window_s: float | None = None
        self.metadata_delay_s = 0.0
        self.connect_statuses: deque[int] = deque()
        self.acquire_statuses: deque[int] = deque()
        self.release_statuses: deque[int] = deque()
        self.disconnect_statuses: deque[int] = deque()
        self.read_statuses: dict[str, deque[int]] = {"replay": deque(), "tail": deque(), "playback": deque()}
        self.read_calls = {"replay": 0, "tail": 0, "playback": 0}
        self.create_chronicle_statuses: list[int] = []
        self.connects = self.disconnects = self.acquires = self.releases = self.write_calls = 0
        self.max_concurrent_metadata = 0
        self.writes_waiting = 0
        self.metadata_waiting = 0
        # ("write", status) and ("disconnect", status) in the order the calls ended
        self.log: list[tuple[str, int]] = []
        self._lock = threading.RLock()
        self._chronicles: dict[str, dict[str, _Story]] = {}
        self._keeper_state = {keeper: "claim" for keeper in self.keepers}
        # keeper -> the frontier it reports for each story while frozen, by id(story)
        self._keeper_frozen: dict[str, dict[int, int]] = {}
        self._keeper_turn = itertools.count()
        self._writes: deque[_Scripted] = deque()
        self._replay_keep: deque[int] = deque()
        self._client_ids = itertools.count(1001)
        self._metadata_now = 0
        self._write_gate = threading.Event()
        self._write_gate.set()
        self._metadata_gate = threading.Event()
        self._metadata_gate.set()
        self.task_support = True
        self.task_calls: list[tuple] = []
        self.task_statuses: dict[str, deque[int]] = {
            "claim": deque(), "extend": deque(), "finish": deque(), "release": deque(), "list": deque()}
        self.task_gate = threading.Event()
        self.task_gate.set()
        self.lookup_gate = threading.Event()
        self.lookup_gate.set()
        self.lookups = 0  # begun
        self._claims: dict[tuple[str, str], list[TaskClaim]] = {}
        # numbers of the claims whose outcome lookup was complete
        self.looked_up: set[int] = set()
        self._claim_numbers = itertools.count(1_700_000_001)
        # chronicle, task and request id of a claim: its number and the claim before it
        self._task_requests: dict[tuple[str, str, str], tuple[int, TaskClaim | None]] = {}

    # test controls

    def script_write(self, status: int, lands_after_s: float | None = 0) -> None:
        """The next write returns `status`. With CL_ERR_DURABILITY_UNKNOWN (returning the stamp) or
        CL_ERR_OUTCOME_UNCONFIRMED (returning 0) the event lands `lands_after_s` seconds later on the
        keeper clock (0: at once), or never with None. Any other status stores nothing."""
        with self._lock:
            self._writes.append(_Scripted(status, lands_after_s))

    def land_pending(self) -> None:
        """Land every event that will land, now."""
        with self._lock:
            for story in self._all_stories():
                for pending in story.pending:
                    self._store(story, pending.event, pending.keeper)
                story.pending.clear()

    @property
    def mode_off(self) -> bool:
        return all(state == "mode_off" for state in self._keeper_state.values())

    @mode_off.setter
    def mode_off(self, value: bool) -> None:
        for keeper in self.keepers:
            self.set_keeper(keeper, "mode_off" if value else "claim")

    def set_keeper(self, keeper: str, state: str) -> None:
        """`claim` (answers with its frontier; ends a freeze), `no_answer`, `restart_gate` or `mode_off`."""
        if state not in KEEPER_STATES:
            raise ValueError(f"keeper state must be one of {sorted(KEEPER_STATES)}")
        with self._lock:
            self._keeper_state[keeper] = state
            self._keeper_frozen.pop(keeper, None)

    def freeze_keeper(self, keeper: str) -> None:
        """The keeper keeps answering, with the frontier it has now (a stall)."""
        with self._lock:
            self._settle()
            self._keeper_frozen[keeper] = {id(story): story.natural for story in self._all_stories()}

    def unfreeze_keeper(self, keeper: str) -> None:
        with self._lock:
            self._keeper_frozen.pop(keeper, None)

    def drop_rosters(self) -> None:
        """A player restart: every story has no roster until someone acquires it."""
        with self._lock:
            for story in self._all_stories():
                story.no_roster = True

    def truncate_next_replay(self, keep: int) -> None:
        with self._lock:
            self._replay_keep.append(keep)

    def archive(self, chronicle: str, story: str, below: int) -> None:
        """Confirm the events below `below` into archive files; B becomes `below`. Only sealed events are
        archived, so `below` may not pass the story's frontier."""
        with self._lock:
            self._settle()
            found = self._chronicles[chronicle][story]
            if below > found.natural:
                raise ValueError("only events below the frontier can be archived")
            size = int(self.archive_file_s * NS)
            files = set(found.files)
            for key, event in found.events.items():
                if key not in found.archived and event.time < below:
                    found.archived.add(key)
                    start = event.time - event.time % size
                    files.add((max(start, found.boundary), min(start + size, below)))
            found.files = sorted(files)
            found.boundary = max(found.boundary, below)

    def gate_writes(self) -> None:
        """Writes block inside the native call until open_writes()."""
        self._write_gate.clear()

    def open_writes(self) -> None:
        self._write_gate.set()

    def gate_metadata(self) -> None:
        """Connect, CreateChronicle, AcquireStory, ReleaseStory, ShowStories and Disconnect block inside the
        native call until open_metadata()."""
        self._metadata_gate.clear()

    def open_metadata(self) -> None:
        self._metadata_gate.set()

    # inspection

    def stored(self, chronicle: str, story: str) -> list[Event]:
        with self._lock:
            self._settle()
            return sorted(self._chronicles[chronicle][story].events.values(), key=Event.key)

    def holders(self, chronicle: str, story: str) -> set[int]:
        with self._lock:
            return set(self._chronicles[chronicle][story].holders)

    def frontier(self, chronicle: str, story: str) -> int:
        """The story bound's time, as a replay would report it now."""
        with self._lock:
            self._settle()
            return self._coverage(self._chronicles[chronicle][story])[0][0]

    # model

    def _all_stories(self):
        for stories in self._chronicles.values():
            yield from stories.values()

    def _store(self, story: _Story, event: Event, keeper: str) -> None:
        story.events[event.key()] = event
        story.owner[event.key()] = keeper

    def _settle(self) -> None:
        now = self.clock.now_ns()
        for story in self._all_stories():
            for pending in [p for p in story.pending if p.land_at <= now]:
                self._store(story, pending.event, pending.keeper)
            story.pending = [p for p in story.pending if p.land_at > now]
            target = now - int(self.lag_s * NS)
            for pending in story.pending:
                target = min(target, pending.event.time)
            story.natural = max(story.natural, target)

    def _sealed_below(self, story: _Story, keeper: str) -> int:
        """The time below which ``keeper``'s chunks are sealed, independent of ingest-window mode.

        Native keepers still seal decayed chunks in mode off (KeeperDataStore.cpp:296), and the
        restart gate zeroes only the frontier claim (KeeperDataStore.cpp:59), so playback and
        replay read sealed chunks in both states.
        """
        frozen = self._keeper_frozen.get(keeper)
        return story.natural if frozen is None else frozen.setdefault(id(story), story.natural)

    def _claim(self, story: _Story, keeper: str) -> int | None:
        """The keeper's frontier (final_below), or None when it makes no claim."""
        if self._keeper_state.get(keeper, "claim") != "claim":
            return None
        frozen = self._keeper_frozen.get(keeper)
        return story.natural if frozen is None else frozen.setdefault(id(story), story.natural)

    def _coverage(self, story: _Story, truncations: dict[str, Key] | None = None):
        """(story bound key, holding_back) per ReplayCoverage.h keeperBound and storyCoverage."""
        if story.no_roster or not self.keepers:
            return (0, 0, 0, 0), [("", "no_roster")]
        bounds = []
        for keeper in self.keepers:
            claim = self._claim(story, keeper)
            if claim is None:
                bounds.append((keeper, (0, 0, 0, 0), self._keeper_state[keeper]))
                continue
            bound, reason = (claim, 0, 0, 0), "claim"
            truncation = (truncations or {}).get(keeper)
            if truncation is not None and truncation < bound:
                bound, reason = truncation, "truncated"
            bounds.append((keeper, bound, reason))
        lowest = min(bound for _, bound, _ in bounds)
        holding = [(keeper, reason) for keeper, bound, reason in bounds if bound[0] == 0 or bound == lowest]
        return lowest, holding

    def _answering(self) -> list[str]:
        return [k for k in self.keepers if self._keeper_state.get(k, "claim") != "no_answer"]

    def _modeoff_anywhere(self) -> bool:
        return any(state == "mode_off" for state in self._keeper_state.values())

    def _story(self, chronicle: str, story: str) -> _Story | None:
        return self._chronicles.get(chronicle, {}).get(story)

    def _held_by(self, chronicle: str, story: str, client_id: int) -> _Story | int:
        found = self._story(chronicle, story)
        if found is None:
            return CL_ERR_NOT_EXIST
        if client_id not in found.holders:
            return CL_ERR_NOT_ACQUIRED
        return found

    def _metadata(self):
        cluster = self

        class _Section:
            def __enter__(self):
                with cluster._lock:
                    cluster._metadata_now += 1
                    cluster.max_concurrent_metadata = max(cluster.max_concurrent_metadata, cluster._metadata_now)
                    cluster.metadata_waiting += 1
                cluster._metadata_gate.wait()
                with cluster._lock:
                    cluster.metadata_waiting -= 1
                if cluster.metadata_delay_s:
                    time.sleep(cluster.metadata_delay_s)

            def __exit__(self, *exc):
                with cluster._lock:
                    cluster._metadata_now -= 1
                return False

        return _Section()

    # the deployment's side of each native call

    def connect(self) -> tuple[int, int]:
        with self._metadata(), self._lock:
            self.connects += 1
            status = self.connect_statuses.popleft() if self.connect_statuses else CL_SUCCESS
            return status, next(self._client_ids) if status == CL_SUCCESS else 0

    def disconnect(self, client_id: int) -> int:
        """A scripted failure (disconnect_statuses) releases nothing."""
        with self._metadata(), self._lock:
            self.disconnects += 1
            status = self.disconnect_statuses.popleft() if self.disconnect_statuses else CL_SUCCESS
            if status == CL_SUCCESS:
                for story in self._all_stories():
                    story.holders.discard(client_id)
            self.log.append(("disconnect", status))
            return status

    def create_chronicle(self, chronicle: str) -> int:
        with self._metadata(), self._lock:
            status = CL_ERR_CHRONICLE_EXISTS if chronicle in self._chronicles else CL_SUCCESS
            self._chronicles.setdefault(chronicle, {})
            self.create_chronicle_statuses.append(status)
            return status

    def show_stories(self, chronicle: str) -> tuple[int, list[str]]:
        with self._metadata(), self._lock:
            if chronicle not in self._chronicles:
                return CL_ERR_NOT_EXIST, []
            return CL_SUCCESS, list(self._chronicles[chronicle])

    def acquire(self, chronicle: str, story: str, client_id: int, create: bool = True) -> int:
        """AcquireStory, or AcquireExistingStory with ``create=False``: only the first adds a missing story."""
        with self._metadata(), self._lock:
            self.acquires += 1
            # Apply a pre-dispatch scripted refusal before touching catalog, roster or holders.
            # CL_ERR_OUTCOME_UNCONFIRMED models a dispatched acquire that may still hold the story
            # (MetadataOperationState.h:15-18).
            scripted = self.acquire_statuses.popleft() if self.acquire_statuses else None
            if scripted is not None and scripted not in (CL_SUCCESS, CL_ERR_OUTCOME_UNCONFIRMED):
                return scripted
            if chronicle not in self._chronicles or not (create or story in self._chronicles[chronicle]):
                return CL_ERR_NOT_EXIST
            found = self._chronicles[chronicle].setdefault(story, _Story())
            self._settle()
            found.holders.add(client_id)
            found.no_roster = False
            return CL_SUCCESS if scripted is None else scripted

    def expire_holds(self, chronicle: str, story: str) -> None:
        """The visor expires every hold of the story; the clients are not told."""
        with self._lock:
            self._chronicles[chronicle][story].holders.clear()

    def destroy_story(self, chronicle: str, story: str) -> None:
        """Another client's DestroyStory of a story nobody holds."""
        with self._lock:
            assert not self._chronicles[chronicle][story].holders
            del self._chronicles[chronicle][story]

    def release(self, chronicle: str, story: str, client_id: int) -> int:
        with self._metadata(), self._lock:
            self.releases += 1
            scripted = self.release_statuses.popleft() if self.release_statuses else None
            # Pre-dispatch and unsettled refusals (e.g. CL_ERR_RPC_CAPACITY, CL_ERR_DEADLINE_EXCEEDED)
            # leave the fake visor holder in place. Settled replies (CL_SUCCESS, CL_ERR_NOT_ACQUIRED,
            # CL_ERR_NOT_EXIST) and dispatched CL_ERR_OUTCOME_UNCONFIRMED leave the holder absent.
            if scripted is not None and scripted not in (
                    CL_SUCCESS, CL_ERR_NOT_ACQUIRED, CL_ERR_NOT_EXIST, CL_ERR_OUTCOME_UNCONFIRMED):
                return scripted
            found = self._story(chronicle, story)
            held = found is not None and client_id in found.holders
            if found is not None:
                found.holders.discard(client_id)
            if scripted is not None:
                return scripted
            return CL_SUCCESS if held else CL_ERR_NOT_ACQUIRED

    def write(self, process: "FakeBackend", chronicle: str, story: str, record: bytes, durability: str,
              fields: Fields | None = None) -> WriteResult:
        fields = _checked_fields(fields)
        if fields is None or not record:
            return WriteResult(CL_ERR_INVALID_ARG, 0)
        with self._lock:
            self.writes_waiting += 1
        self._write_gate.wait()
        with self._lock:
            self.writes_waiting -= 1
            self.write_calls += 1
            result = self._write(process, chronicle, story, record, durability, fields)
            self.log.append(("write", result.status))
            return result

    def _write(self, process: "FakeBackend", chronicle: str, story: str, record: bytes,
               durability: str, fields: Fields) -> WriteResult:
        self._settle()
        found = self._held_by(chronicle, story, process.client_id)
        if isinstance(found, int):
            return WriteResult(CL_ERR_NOT_ACQUIRED, 0)
        scripted = self._writes.popleft() if self._writes else None
        if durability == "durable" and not self.wal:
            return WriteResult(CL_ERR_DURABILITY_UNAVAILABLE, 0)
        if scripted is not None and scripted.status != CL_SUCCESS and scripted.status not in UNCERTAIN_WRITES:
            return WriteResult(scripted.status, 0)
        event = Event(process.stamp(), process.client_id, process.next_index(), record, fields)
        now = self.clock.now_ns()
        if not self._modeoff_anywhere() and event.time < found.natural:
            return WriteResult(CL_ERR_EVENT_TOO_LATE, 0)
        if event.time > now + int(self.early_bound_s * NS):
            return WriteResult(CL_ERR_EVENT_TOO_EARLY, 0)
        keeper = self.keepers[next(self._keeper_turn) % len(self.keepers)]
        if scripted is not None and scripted.status in UNCERTAIN_WRITES:
            if scripted.lands_after_s is not None:
                found.pending.append(_Pending(event, keeper, now + int(scripted.lands_after_s * NS)))
                self._settle()
            if scripted.status == CL_ERR_OUTCOME_UNCONFIRMED:
                return WriteResult(scripted.status, 0)
            return WriteResult(scripted.status, event.time, event.client_id, event.index)
        self._store(found, event, keeper)
        return WriteResult(CL_SUCCESS, event.time, event.client_id, event.index)

    def _scripted_read(self, kind: str) -> int | None:
        self.read_calls[kind] += 1
        queue = self.read_statuses[kind]
        return queue.popleft() if queue else None

    def replay(self, client_id: int, chronicle: str, story: str, start: int, end: int,
               predicate: dict | None = None) -> ReplayResult:
        predicate = _checked_predicate(predicate)
        if predicate is None:
            return ReplayResult(CL_ERR_INVALID_ARG, [], 0, [])
        with self._lock:
            scripted = self._scripted_read("replay")
            if scripted is not None:
                return ReplayResult(scripted, [], 0, [])
            found = self._held_by(chronicle, story, client_id)
            if isinstance(found, int):
                return ReplayResult(found, [], 0, [])
            self._settle()
            # HotRangeSplit.h:65 replayStartTime, and planReplay :111-128: the archive is read when B
            # is above that start, or a keeper of the roster did not answer.
            read_start = 1 if start == 0 else start
            answering = [] if found.no_roster else self._answering()
            keeper_missed = not found.no_roster and len(answering) < len(self.keepers)
            archive_needed = read_start < end and (found.boundary > read_start or keeper_missed)
            archive_failed = archive_needed and self.archive_unreadable
            complete = found.no_roster or len(answering) == len(self.keepers)
            truncations = {}
            events = [] if archive_failed else [
                found.events[k] for k in found.archived if start <= k[0] < end and _matches(found.events[k], predicate)
            ]
            for keeper in answering:
                sealed_below = self._sealed_below(found, keeper)
                mine = [
                    event for event in found.in_memory(keeper)
                    if start <= event.time < end and (self.live_tail_read or event.time < sealed_below)
                    and _matches(event, predicate)
                ]
                if len(mine) > self.replay_max_events:
                    mine = mine[:self.replay_max_events]
                    complete = False
                    truncations[keeper] = mine[-1].key() if mine else (start, 0, 0, 0)
                events.extend(mine)
            events = sorted(events, key=Event.key)
            if self._replay_keep:
                keep = self._replay_keep.popleft()
                events = events[:keep]
                complete = False
                truncations[self.keepers[0]] = events[-1].key() if events else (start, 0, 0, 0)
            bound, holding = self._coverage(found, truncations)
            status = CL_SUCCESS if complete else CL_ERR_PARTIAL_RESULT
            complete_through = min(bound[0], end)
            if archive_failed:
                # QueryResponseTransferAgent.cpp:64-68. A failed read returns no archived events
                # (ArchiveReadingAgent.cpp:96-104).
                status = CL_ERR_PARTIAL_RESULT
                complete_through = min(complete_through, read_start)
                holding = [*holding, ("", "archive_unreadable")]
            return ReplayResult(status, events, complete_through, holding)

    def find_links_to(self, client_id: int, chronicle: str, story: str, targets: tuple[EventKey, ...],
                      link_type: str, start: int, end: int) -> LinksResult:
        if _checked_predicate({"link_to": [Link(link_type, None)]}) is None:
            return LinksResult(CL_ERR_INVALID_ARG, [], 0, [])
        wanted = {_event_key(target) for target in targets}
        if not wanted:
            return LinksResult(CL_SUCCESS, [], 0, [])
        if any(_checked_fields(Fields(links=(Link(link_type, target),))) is None for target in wanted):
            return LinksResult(CL_ERR_INVALID_ARG, [], 0, [])
        term = Link(link_type, next(iter(wanted)) if len(wanted) == 1 else None)
        result = self.replay(client_id, chronicle, story, start, end, {"link_to": [term]})
        links = [
            FoundLink(EventKey(chronicle, story, event.time, event.client_id, event.index), link.type, link.target)
            for event in result.events for link in event.fields.links
            if link.type == link_type and link.target in wanted
        ]
        return LinksResult(result.status, links, result.complete_through, result.holding_back)

    def tail(self, client_id: int, chronicle: str, story: str, after: Position, max_events: int,
             predicate: dict | None = None) -> TailResult:
        predicate = _checked_predicate(predicate)
        if predicate is None:
            return TailResult(CL_ERR_INVALID_ARG, [], after, 0, [])
        with self._lock:
            scripted = self._scripted_read("tail")
            if scripted is not None:
                return TailResult(scripted, [], after, 0, [])
            if max_events == 0:
                # chronolog_client.h TailStory: refused before sending
                return TailResult(CL_ERR_INVALID_ARG, [], after, 0, [])
            found = self._held_by(chronicle, story, client_id)
            if isinstance(found, int):
                return TailResult(found, [], after, 0, [])
            self._settle()
            limit = min(max(max_events, 1), TAIL_MAX_EVENTS)  # TailCut.h:32 tailMaxEvents
            start = max(after.time, 1)  # PlaybackService.cpp:603 replayStartTime
            # PlaybackService.cpp:605: each keeper serves at most `limit` sealed events after `after`
            hot, truncations = [], {}
            for keeper in ([] if found.no_roster else self._answering()):
                claim = self._claim(found, keeper)
                if claim is None:
                    continue
                mine = [e for e in found.in_memory(keeper)
                        if e.key() > after.key() and e.time < claim and _matches(e, predicate)]
                hot.extend(mine[:limit])
                if len(mine) > limit:
                    truncations[keeper] = mine[limit - 1].key()
            story_bound, holding = self._coverage(found, truncations)
            # PlaybackService.cpp:609-610: mode off only when a rostered keeper answered MODE_OFF.
            # An empty roster is not that case (ReplayCoverage.h:124-128). TailCut.h:138-142 then
            # returns no events, next = after and frontier 0; otherwise cutTail keeps CL_SUCCESS.
            if not found.no_roster and self._modeoff_anywhere():
                return TailResult(CL_ERR_FRONTIER_UNAVAILABLE, [], after, 0, holding)
            archive_stop, archived = None, []
            # TailCut.h:60-75 planTailArchiveRead
            if story_bound > after.key():
                read_start, read_end = start, min(found.boundary, _bound_end(story_bound))
                if read_start < read_end:
                    if self.archive_unreadable:
                        archive_stop = after.time
                        holding.append(("", "archive_unreadable"))
                    else:
                        archive_stop, archived = self._read_archive(found, after, read_start, read_end, limit,
                                                                    predicate)
            return _cut_tail(after, limit, story_bound, archive_stop, hot, archived, holding)

    def _read_archive(self, story: _Story, after: Position, start: int, end: int, limit: int, predicate: dict | None):
        """Read files with the same start together so the next page can resume at the next start."""
        events, count, scanned = [], 0, 0
        scan_limited = predicate is not None and any(predicate.values())
        previous_start = None
        for file_start, file_end in story.files:
            if file_end <= start or file_start >= end:
                continue
            if (file_start > start and file_start != previous_start
                    and (count >= limit or scan_limited and scanned >= self.archive_scan_limit)):
                return file_start, events
            previous_start = file_start
            in_file = [story.events[k] for k in story.archived if file_start <= k[0] < file_end]
            scanned += len(in_file)
            matches = [e for e in in_file if start <= e.time < end and _matches(e, predicate)]
            events.extend(matches)
            count += sum(1 for e in matches if e.key() > after.key())
        return end, events

    def playback(self, client_id: int, chronicle: str, story: str, n: int) -> PlaybackResult:
        with self._lock:
            scripted = self._scripted_read("playback")
            if scripted is not None:
                return PlaybackResult(scripted, [])
            found = self._held_by(chronicle, story, client_id)
            if isinstance(found, int):
                return PlaybackResult(found, [])
            self._settle()
            answering = self._answering()
            if not answering:
                return PlaybackResult(CL_ERR_QUERY_TIMED_OUT, [])
            events = []
            for keeper in answering:
                sealed_below = self._sealed_below(found, keeper)
                for event in found.in_memory(keeper):
                    if self.live_tail_read or event.time < sealed_below:
                        events.append(event)
            events.sort(key=Event.key)
            if self.playback_window_s is not None:
                oldest = self.clock.now_ns() - int(self.playback_window_s * NS)
                events = [e for e in events if e.time >= oldest]
            status = CL_SUCCESS if len(answering) == len(self.keepers) else CL_ERR_PARTIAL_RESULT
            return PlaybackResult(status, events[-n:] if n else [])

    # task claims

    def _scripted_task(self, call: str, *arguments: Any) -> int | None:
        self.task_gate.wait()
        with self._lock:
            self.task_calls.append((call, *arguments))
            queue = self.task_statuses[call]
            return queue.popleft() if queue else None

    def _visible(self, claim: TaskClaim) -> TaskClaim:
        over = claim.state == "held" and self.clock.now_ns() >= claim.until
        return claim._replace(state="expired") if over else claim

    def claim_task(self, chronicle: str, task: str, holder: str, seconds: int, note: str, after: int,
                   request_id: str = "") -> TaskReply:
        scripted = self._scripted_task("claim", chronicle, task, holder, seconds, note, after)
        with self._lock:
            now = self.clock.now_ns()
            if scripted is not None:
                return TaskReply(scripted, now=now)
            if chronicle not in self._chronicles:
                return TaskReply(CL_ERR_NOT_EXIST, now=now)
            if seconds > 604800:
                return TaskReply(CL_ERR_INVALID_ARG, now=now)
            rows = self._claims.setdefault((chronicle, task), [])
            previous = self._visible(rows[-1]) if rows else None
            number, before = self._task_requests.get((chronicle, task, request_id), (0, None))
            if previous is not None and previous.number == number and previous.state in ("held", "released", "expired"):
                return TaskReply(CL_SUCCESS if previous.state == "held" else CL_ERR_TASK_CLAIM_LOST, claim=previous,
                                 previous=before, now=now, request_id=request_id)
            refused = {"held": CL_ERR_TASK_CLAIM_HELD, "done": CL_ERR_TASK_DONE, "failed": CL_ERR_TASK_FAILED_BEFORE}
            if previous is not None and previous.state in refused and (
                    previous.state == "held" or after != previous.number):
                return TaskReply(refused[previous.state], claim=previous, now=now)
            if number:  # a request id makes one claim
                return TaskReply(CL_ERR_TASK_CLAIM_LOST, claim=previous, now=now, request_id=request_id)
            if previous is not None:
                rows[-1] = previous
            claim = TaskClaim(task, next(self._claim_numbers), holder, note, "held", now, now + seconds * NS)
            rows.append(claim)
            request_id = request_id or f"request-{claim.number}"
            self._task_requests[chronicle, task, request_id] = claim.number, previous
            return TaskReply(CL_SUCCESS, claim=claim, previous=previous, now=now, request_id=request_id)

    def change_task(self, call: str, chronicle: str, task: str, number: int, **change: Any) -> TaskReply:
        scripted = self._scripted_task(call, chronicle, task, number, *change.values())
        with self._lock:
            now = self.clock.now_ns()
            if scripted is not None:
                return TaskReply(scripted, now=now)
            rows = self._claims.get((chronicle, task), [])
            current = self._visible(rows[-1]) if rows else None
            if current is None or number != current.number:
                known = any(row.number == number for row in rows)
                return TaskReply(CL_ERR_TASK_CLAIM_LOST if known else CL_ERR_NOT_EXIST, claim=current, now=now)
            if current.state == "released":
                return TaskReply(CL_SUCCESS if call == "release" else CL_ERR_TASK_CLAIM_LOST, claim=current, now=now)
            if call != "finish" and current.state in ("done", "failed"):
                status = CL_ERR_TASK_DONE if current.state == "done" else CL_ERR_TASK_FAILED_BEFORE
                return TaskReply(status, claim=current, now=now)
            if call == "extend":
                changed = current._replace(state="held", until=max(current.until, now + change["seconds"] * NS))
            elif call == "finish":
                changed = current._replace(state=change["outcome"], result=change["result"])
            else:
                changed = current._replace(state="released")
            if change.get("note") is not None:
                changed = changed._replace(note=change["note"])
            rows[-1] = changed
            return TaskReply(CL_SUCCESS, claim=changed, now=now)

    def list_tasks(self, chronicle: str, prefix: str, exact: bool, states: tuple[str, ...], after: str,
                   limit: int) -> TaskClaimList:
        scripted = self._scripted_task("list", chronicle, prefix, exact)
        with self._lock:
            now = self.clock.now_ns()
            if scripted is not None:
                return TaskClaimList(scripted, [], now=now)
            if chronicle not in self._chronicles:
                return TaskClaimList(CL_ERR_NOT_EXIST, [], now=now)
            if exact:
                rows = reversed(self._claims.get((chronicle, prefix), []))
            else:
                names = sorted((name for held_in, name in self._claims if held_in == chronicle),
                               key=lambda name: name.encode())
                rows = [self._claims[chronicle, name][-1] for name in names
                        if name.startswith(prefix) and name.encode() > after.encode()]
            found = [claim for claim in map(self._visible, rows) if not states or claim.state in states]
            return TaskClaimList(CL_SUCCESS, found[:limit], len(found) > limit, now)

    def take_over(self, chronicle: str, task: str, holder: str, seconds: int = 600) -> TaskClaim:
        """A person's `chronolog-claim take-over`."""
        with self._lock:
            rows = self._claims[chronicle, task]
            rows[-1] = rows[-1]._replace(state="replaced")
            now = self.clock.now_ns()
            rows.append(TaskClaim(task, next(self._claim_numbers), holder, "", "held", now, now + seconds * NS))
            return rows[-1]


def _position_of(key: Key) -> Position:
    return Position(key[0], True, key[2], key[3]) if key[1] else Position(key[0])


def _cut_tail(after: Position, max_events: int, story_bound: Key, archive_stop: int | None, hot: list[Event],
              archived: list[Event], holding: list[tuple[str, str]]) -> TailResult:
    """cutTail, src/chrono-player/include/TailCut.h:128-193 (tail design 5.4 steps 5-8)."""
    # :143 frontier is the story bound's time (an identity at time t counts as t)
    frontier = story_bound[0]
    start = after.key()
    # :146-156 the delivery bound U is the lower of the story bound and the archive bound X (after's time
    # when the read failed; applyTailCut :201-202 names the archive in holding_back)
    delivery = story_bound
    if archive_stop is not None:
        delivery = min(delivery, (archive_stop, 0, 0, 0))
    # :157-160 nothing after `after` can be delivered: no events, next = after
    if delivery <= start:
        return TailResult(CL_SUCCESS, [], after, frontier, holding)
    # :162-177 events of both lists after `after` and at or below U, in event order, each once
    merged = sorted({e.key(): e for e in hot + archived if start < e.key() <= delivery}.values(), key=Event.key)
    if len(merged) > max_events:
        # :179-183 cut at max_events: next is the last delivered event's identity
        merged = merged[:max_events]
        following = Position.after(merged[-1])
    else:
        # :184-190 otherwise next is U, with its identity when it has one
        following = _position_of(delivery)
    return TailResult(CL_SUCCESS, merged, following, frontier, holding)


class FakeBackend(Backend):
    """One MCP server process's backend over a FakeCluster."""

    def __init__(self, cluster: FakeCluster, **kwargs: Any):
        super().__init__(**kwargs)
        self.cluster = cluster
        self.client_id = 0
        self.host_offset_ns = 0
        self._last_stamp = 0
        self._next_index = 0

    def describe_endpoints(self) -> str:
        return self.cluster.portal

    def stamp(self) -> int:
        stamp = max(self.cluster.clock.now_ns() + self.host_offset_ns, self._last_stamp + 1)
        self._last_stamp = stamp
        return stamp

    def next_index(self) -> int:
        index = self._next_index
        self._next_index += 1
        return index

    def _portal_accepts(self) -> bool:
        return self.cluster.portal_up

    def _native_connect(self) -> int:
        status, client_id = self.cluster.connect()
        if status == CL_SUCCESS:
            self.client_id = client_id
        return status

    def _native_disconnect(self) -> int:
        return self.cluster.disconnect(self.client_id)

    def _native_create_chronicle(self, chronicle: str) -> int:
        return self.cluster.create_chronicle(chronicle)

    def _native_show_stories(self, chronicle: str) -> tuple[int, list[str]]:
        return self.cluster.show_stories(chronicle)

    def _native_acquire(self, chronicle: str, story: str, create: bool) -> tuple[int, Any]:
        status = self.cluster.acquire(chronicle, story, self.client_id, create)
        return status, ((chronicle, story) if status == CL_SUCCESS else None)

    def _native_release(self, chronicle: str, story: str) -> int:
        return self.cluster.release(chronicle, story, self.client_id)

    def _native_write(self, handle: Any, record: str | bytes, durability: str, timeout_ms: int,
                      attempts: int, fields: Fields | None) -> WriteResult:
        data = record.encode("utf-8") if isinstance(record, str) else bytes(record)
        return self.cluster.write(self, handle[0], handle[1], data, durability, fields)

    def _native_replay(self, chronicle: str, story: str, start: int, end: int, predicate: dict | None) -> ReplayResult:
        return self.cluster.replay(self.client_id, chronicle, story, start, end, predicate)

    def _native_tail(self, chronicle: str, story: str, position: Position, max_events: int,
                     predicate: dict | None) -> TailResult:
        return self.cluster.tail(self.client_id, chronicle, story, position, max_events, predicate)

    def _native_find_links_to(self, chronicle: str, story: str, targets: tuple[EventKey, ...], type: str,
                              start: int, end: int) -> LinksResult:
        return self.cluster.find_links_to(self.client_id, chronicle, story, targets, type, start, end)

    def _native_playback(self, handle: Any, n: int) -> PlaybackResult:
        return self.cluster.playback(self.client_id, handle[0], handle[1], n)

    # task claims

    def _native_task_support(self) -> bool:
        return self.cluster.task_support

    def _native_task_name(self, type: str, parameters: dict | None,
                          steps: dict | None) -> tuple[str, list[tuple[str, str, str]]]:
        """Enough of TaskName.cpp for the tests: numbers and plain text. Real names come from the client."""
        parts, rounded = [], []
        for key, value in sorted((parameters or {}).items()):
            if value is None or isinstance(value, list):
                raise TypeError(f"'{key}' must be a number or string")
            text = str(value).lower() if isinstance(value, bool) else str(value)
            if not isinstance(value, (bool, str)):
                text = f"{Decimal(text).normalize():f}"
            if key in (steps or {}):
                step = Decimal(str(steps[key]))
                multiple = (Decimal(text) / step + Decimal("0.5")).to_integral_value(ROUND_FLOOR)
                used = f"{(multiple * step).normalize():f}"
                if used != text:
                    rounded.append((key, text, used))
                text = used
            parts.append(f"{key}={text}")
        return type + ("/" + ",".join(parts) if parts else ""), rounded

    def _outcome_records(self, chronicle: str, task: str, needed: int,
                         look_up_for_ms: int) -> tuple[int, list[Event]]:
        """The last status and, with CL_SUCCESS, the outcome records of the task from a read complete to `needed`."""
        clock = self.cluster.clock
        until, clock_until = time.monotonic() + look_up_for_ms / 1000, clock.now_ns() + look_up_for_ms * 1_000_000
        self.cluster.lookups += 1
        predicate = {"kinds": ("task.done", "task.failed"), "attributes": {"task.name": task}}
        while True:
            self.cluster.lookup_gate.wait()
            if self.backend_state is BackendState.CLOSED:
                return CL_ERR_NO_CONNECTION, []
            status = self.cluster.acquire(chronicle, TASK_OUTCOME_STORY, self.client_id)
            if status == CL_SUCCESS:
                read = self.cluster.replay(self.client_id, chronicle, TASK_OUTCOME_STORY, 0, (1 << 64) - 1, predicate)
                status = read.status
                if status == CL_SUCCESS:
                    if read.complete_through >= needed:
                        return status, read.events
                    status = CL_ERR_PARTIAL_RESULT
                    if clock.now_ns() + NS >= clock_until:
                        return status, []
                    clock.advance(1)
            if status not in RETRIED_LOOKUPS or time.monotonic() + 0.01 >= until:
                return status, []
            time.sleep(0.01)

    def _native_start_task(self, chronicle: str, task: str, holder: str, seconds: int, note: str, after: int,
                           request_id: str, look_up: bool, ask_for_ms: int, look_up_for_ms: int) -> TaskReply:
        self.cluster.task_calls.append(("start", look_up, ask_for_ms, look_up_for_ms))
        reply = self.cluster.claim_task(chronicle, task, holder, seconds, note, after, request_id)
        if reply.status != CL_SUCCESS:
            own = reply.claim is not None and reply.claim.holder == holder
            answers = {CL_ERR_TASK_CLAIM_HELD: "already_yours" if own else "held", CL_ERR_TASK_DONE: "done",
                       CL_ERR_TASK_FAILED_BEFORE: "failed_before", CL_ERR_NOT_EXIST: "refused",
                       CL_ERR_INVALID_ARG: "refused"}
            return reply._replace(answer=answers.get(reply.status, "unknown"),
                                  reason="The visor did not confirm the task claim.")
        if after or not look_up:
            return reply._replace(answer="start")
        # The task claim limits the lookup too. Its time is on the cluster's clock.
        claimed_for_ms = (reply.claim.until - reply.now) // 1_000_000
        short = claimed_for_ms + 1000 <= look_up_for_ms  # by a pause between two reads at least
        look_up_for_ms = min(look_up_for_ms, claimed_for_ms)
        needed = reply.claim.claimed_at - 60 * NS
        if reply.previous is not None and reply.previous.state in ("expired", "released"):
            needed = max(needed, min(reply.previous.until, reply.claim.claimed_at))
        status, records = self._outcome_records(chronicle, task, needed, look_up_for_ms)
        number = reply.claim.number
        if status != CL_SUCCESS:
            released = TaskReply(CL_ERR_NO_CONNECTION)
            if self.backend_state is not BackendState.CLOSED:
                released = self.cluster.change_task("release", chronicle, task, number)
            reason = "The outcome lookup could not confirm a complete read"
            if released.status == CL_SUCCESS:
                reply = reply._replace(claim=released.claim)
            else:
                reason += " and the task claim may still be held until it expires"
            hint = " A longer task claim gives the lookup more time." if short and status in RETRIED_LOOKUPS else ""
            return reply._replace(status=status, answer="unknown", reason=f"{reason}.{hint}")
        self.cluster.looked_up.add(number)
        if not records:
            # One question: the claim may have ended during the lookup. Without an answer it counts as held.
            listed = self.cluster.list_tasks(chronicle, task, True, (), "", 1)
            held = any(claim.number == number and claim.state == "held" for claim in listed.claims)
            if listed.status == CL_ERR_NOT_EXIST or listed.status == CL_SUCCESS and not held:
                return reply._replace(status=CL_ERR_TASK_CLAIM_LOST, answer="unknown", claim=None,
                                      reason="The task claim ended during the outcome lookup.")
            return reply._replace(answer="start")
        latest = max(records, key=lambda event: (int(event.fields.attributes["task.claim_number"]), event.key()))
        record = EventKey(chronicle, TASK_OUTCOME_STORY, latest.time, latest.client_id, latest.index)
        result = next((link.target for link in latest.fields.links if link.type == "result"), record)
        done = latest.fields.kind == "task.done"
        finished = self.cluster.change_task("finish", chronicle, task, number, outcome="done" if done else "failed",
                                            result=result, note="from an earlier record")
        return reply._replace(status=CL_ERR_TASK_DONE if done else CL_ERR_TASK_FAILED_BEFORE,
                              answer="done" if done else "failed_before", outcome_record=record,
                              claim=finished.claim if finished.status == CL_SUCCESS else reply.claim)

    def _native_extend_task(self, chronicle: str, task: str, number: int, seconds: int, note: str | None) -> TaskReply:
        return self.cluster.change_task("extend", chronicle, task, number, seconds=seconds, note=note)

    def _native_finish_task(self, chronicle: str, task: str, number: int, outcome: str, result: EventKey | None,
                            text: str, error_type: str) -> TaskReply:
        holder = next(claim.holder for claim in self.cluster._claims[chronicle, task] if claim.number == number)
        attributes = {"task.name": task, "task.claim_number": str(number)}
        if outcome == "failed":
            attributes["error.type"] = error_type
        fields = Fields(f"task.{outcome}", holder, attributes, (Link("result", result),) if result else ())
        record = None
        if self.cluster.acquire(chronicle, TASK_OUTCOME_STORY, self.client_id) == CL_SUCCESS:
            written = self.cluster.write(self, chronicle, TASK_OUTCOME_STORY, (text or outcome).encode(),
                                         "durable" if self.cluster.wal else "accepted", fields)
            if written.status == CL_SUCCESS:
                record = EventKey(chronicle, TASK_OUTCOME_STORY, written.event_time, written.client_id, written.index)
        reply = self.cluster.change_task("finish", chronicle, task, number, outcome=outcome, result=result or record)
        lost = reply.status in (CL_ERR_TASK_CLAIM_LOST, CL_ERR_NOT_EXIST)
        answer = ("done" if outcome == "done" else "failed_before") if reply.status == CL_SUCCESS else (
            "lost" if lost else "unknown")
        return reply._replace(answer=answer, outcome_record=record, record_missing=record is None,
                              reason="" if reply.status == CL_SUCCESS else
                              "The visor did not confirm finishing the task claim.")

    def _native_release_task(self, chronicle: str, task: str, number: int) -> TaskReply:
        return self.cluster.change_task("release", chronicle, task, number)

    def _native_list_tasks(self, chronicle: str, prefix: str, exact: bool, states: tuple[str, ...], after: str,
                           limit: int) -> TaskClaimList:
        return self.cluster.list_tasks(chronicle, prefix, exact, states, after, limit)
