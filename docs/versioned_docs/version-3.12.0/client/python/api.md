---
sidebar_position: 2
title: "API Reference"
---

# Python Client API

All classes described here are part of the `py_chronolog_client` module.

```python
import py_chronolog_client
```

---

## `ClientPortalServiceConf` Class

Holds the connection parameters for the ChronoVisor portal service (used for the client session and chronicle and story management).

### Constructor

```python
ClientPortalServiceConf(proto, ip, port, provider_id)
```

| Parameter | Type | Description |
|-----------|------|-------------|
| `proto` | `str` | Transport protocol (e.g. `"ofi+tcp"`) |
| `ip` | `str` | IP address of the ChronoVisor portal service |
| `port` | `int` | Port number of the portal service |
| `provider_id` | `int` | Margo/Thallium provider ID |

**Values matching the C++ defaults** (pass all four arguments in Python):

| Field | Default |
|-------|---------|
| `proto` | `"ofi+tcp"` |
| `ip` | `"127.0.0.1"` |
| `port` | `5555` |
| `provider_id` | `55` |

---

## `ClientQueryServiceConf` Class

Holds the local bind parameters for the service that receives ChronoPlayer's replay and tail replies. Only needed when constructing a client in WRITER + READER mode.

### Constructor

```python
ClientQueryServiceConf(proto, ip, port, provider_id)
```

| Parameter | Type | Description |
|-----------|------|-------------|
| `proto` | `str` | Transport protocol (e.g. `"ofi+tcp"`) |
| `ip` | `str` | IP address the client listens on |
| `port` | `int` | Port number of the query service |
| `provider_id` | `int` | Margo/Thallium provider ID |

**Values matching the C++ defaults** (pass all four arguments in Python):

| Field | Default |
|-------|---------|
| `proto` | `"ofi+tcp"` |
| `ip` | `"127.0.0.1"` |
| `port` | `0` (ephemeral) |
| `provider_id` | `57` |

---

## `Client` Class

The `Client` class manages the connection to ChronoVisor and provides all chronicle, story, and event operations.

### Constructors

```python
# WRITER mode — metadata, event logging, and in-memory playback
Client(portal_conf: ClientPortalServiceConf)

# WRITER + READER mode — also supports replay and the story tail
Client(portal_conf: ClientPortalServiceConf, query_conf: ClientQueryServiceConf)
```

- The first constructor configures the ChronoVisor portal endpoint for `Connect()`. The client can manage metadata, log events and play back recent events.
- The second constructor also configures the local query service that receives ChronoPlayer replies, enabling `ReplayStory` and `TailStory`. Those calls return `-11` (`CL_ERR_NOT_READER_MODE`) in writer mode.

### Connection

```python
Client.Connect() -> int
```

- Establish a session with ChronoVisor. The client advertises its wire-protocol version as part of the handshake.
- Returns `0` (`CL_SUCCESS`) on success, `-13` (`CL_ERR_PROTOCOL_VERSION_MISMATCH`) if the server rejects the client's protocol version, or another error code on failure.
- In reader mode, returns `-32` (`CL_ERR_QUERY_SERVICE_UNAVAILABLE`) if the query service cannot bind or start. The log names the requested address and the failing Margo call. Writer mode is unaffected.

:::warning
A client (C++ or Python) built against ChronoLog 3.4.0 or older cannot reach 3.5.0 or newer servers at all, and the reverse holds too. 3.5.0 moved from Mercury 2.2.0 and Margo 0.13.1 to Mercury 2.4.1 and Margo 0.24.4, which receive RPC requests in a different form, so an older client's `Connect()` waits without an answer instead of returning `CL_ERR_PROTOCOL_VERSION_MISMATCH`. Rebuild clients against 3.12.0, and run the visor, keepers, graphers and players at the same version.

3.7.0 raises the client protocol to 4, so a 3.7.0 visor answers the `Connect()` of a 3.6.0 client (protocol 3) with `CL_ERR_PROTOCOL_VERSION_MISMATCH`.

3.8.0 raises the client protocol to 7. `ReplayStory` and `TailStory` share a reply format that carries `complete_through`, `holding_back`, `next`, `frontier` and `status`. A replay reply carries the last three at their defaults. Requests and replies also carry a reader session ID. A 3.8.0 visor answers the `Connect()` of a 3.7.0 client (protocol 4) or a client from a development snapshot using protocols 5 or 6 with `CL_ERR_PROTOCOL_VERSION_MISMATCH`. Mixed versions are not supported. Install the Python client built with the servers, and upgrade the visor, keepers, graphers and players with it. In 3.10.0 the internal keeper range fetch carries an extra field for live replay. Upgrade ChronoPlayers and ChronoKeepers together.

3.11.0 uses client protocol 9 for [event fields](#event-fields) and for [event predicates](#event-predicate) in replay and tail requests. A 3.11.0 visor rejects older clients at `Connect()` with `CL_ERR_PROTOCOL_VERSION_MISMATCH`. All clients and all servers of a deployment run the same version.

3.12.0 uses client protocol 10 for the [task claim calls](#task-claims). A 3.12.0 visor rejects older clients at `Connect()` with `CL_ERR_PROTOCOL_VERSION_MISMATCH`. Upgrade the visor, keepers, graphers, players and clients together.
:::

```python
Client.Disconnect() -> int
```

- Close the active session. Any stories still acquired by this client are auto-released by the Visor as part of disconnect.
- Returns `0` (`CL_SUCCESS`) on success, error code otherwise.

```python
Client.client_id() -> int
```

- This client's packed ID, the value stored on the events it writes. Returns `0` before the first successful `Connect()` and after `Disconnect()` succeeds. Each successful `Connect()` sets the ID for that connection.

### Chronicle Management

```python
Client.CreateChronicle(chronicle_name: str) -> int
```

- Create a new chronicle named `chronicle_name`.
- Returns `0` (`CL_SUCCESS`) on success, `-6` (`CL_ERR_CHRONICLE_EXISTS`) if a chronicle with that name already exists, or another error code on failure.
- Returns `CL_ERR_DESTROY_PENDING` (-30) while a [pending destroy](../../user-guide/architecture/chronovisor.md#pending-destroys) blocks the chronicle name.

```python
Client.DestroyChronicle(chronicle_name: str) -> int
```

- Request deletion of the chronicle and all its stories, including archive data. The call can return `CL_SUCCESS` while deletion is [pending for a recording group](../../user-guide/architecture/chronovisor.md#pending-destroys) whose grapher is absent. Its files are removed when the grapher returns and finishes the work.
- Returns `0` (`CL_SUCCESS`) on success, `-4` (`CL_ERR_ACQUIRED`) if any story within the chronicle is acquired by another client, or another error code on failure. The visor releases the caller's own acquisitions as part of the destroy.

```python
Client.ShowChronicles() -> tuple[int, list[str]]
```

- Returns a tuple `(return_code, names)`. On success, `return_code` is `0` and `names` is the list of all chronicles visible to this client. On failure, `names` is empty.

### Story Management

```python
Client.AcquireStory(chronicle_name: str,
                    story_name: str) -> tuple[int, StoryHandle | None]
```

- Open the story `story_name` inside `chronicle_name` for data access. If the story does not exist it is created.
- Returns a tuple `(return_code, handle)`. On success, `return_code` is `0` and `handle` is a valid `StoryHandle`; on failure, `handle` is `None`.
- Returns `-3` (`CL_ERR_NOT_EXIST`) if the chronicle does not exist.
- Returns `CL_ERR_DESTROY_PENDING` (-30) while a [pending destroy](../../user-guide/architecture/chronovisor.md#pending-destroys) blocks the chronicle or story name.
- If the connection lease expired and the visor returns `CL_ERR_NO_CONNECTION`, call `Disconnect()`, then `Connect()` and acquire the stories again. See [Leases and visor restart](../../user-guide/architecture/chronovisor.md#leases-and-visor-restart).

```python
Client.AcquireExistingStory(chronicle_name: str,
                            story_name: str) -> tuple[int, StoryHandle | None]
```

- Open a story that must already exist. Returns `(-3, None)` (`CL_ERR_NOT_EXIST`) if the chronicle or the story does not exist, and creates nothing.
- Otherwise it behaves as `AcquireStory`. After either of the two returned `-23` (`CL_ERR_OUTCOME_UNCONFIRMED`), calling either again settles the outcome.

```python
Client.ReleaseStory(chronicle_name: str,
                    story_name: str) -> int
```

- Release the acquisition and invalidate the story handle. Read visibility still depends on the keeper and archive.
- Returns `0` (`CL_SUCCESS`) on success, `-5` (`CL_ERR_NOT_ACQUIRED`) if the story was not acquired by this client.

```python
Client.DestroyStory(chronicle_name: str,
                    story_name: str) -> int
```

- Request deletion of the story, including archive data. The call can return `CL_SUCCESS` while deletion is [pending for a recording group](../../user-guide/architecture/chronovisor.md#pending-destroys) whose grapher is absent. Its files are removed when the grapher returns and finishes the work.
- Returns `0` (`CL_SUCCESS`) on success, `-4` (`CL_ERR_ACQUIRED`) if another client holds the story, or another error code on failure. The visor releases the caller's own acquisition as part of the destroy.

```python
Client.ShowStories(chronicle_name: str) -> tuple[int, list[str]]
```

- Returns a tuple `(return_code, names)`. On success, `return_code` is `0` and `names` is the list of all stories in `chronicle_name`. On failure (e.g. `-3` `CL_ERR_NOT_EXIST` if the chronicle does not exist), `names` is empty.

### Event Replay

```python
Client.ReplayStory(chronicle: str,
                   story: str,
                   start: int,
                   end: int,
                   event_series: EventList,
                   predicate=None) -> int
```

- Retrieve events available for replay whose timestamps fall within the half-open range `[start, end)`.
- The story must be acquired by this client with `AcquireStory`; otherwise the call returns `-5` (`CL_ERR_NOT_ACQUIRED`) and sends no request.
- On success or a partial result, the returned events replace the contents of `event_series` (an `EventList` the caller supplies) in event order.
- Returns `0` (`CL_SUCCESS`) on success, `-11` (`CL_ERR_NOT_READER_MODE`) if the client was constructed without a `ClientQueryServiceConf`, `-12` (`CL_ERR_QUERY_TIMED_OUT`) if the query did not complete in time, or another error code on failure.
- Returns `-18` (`CL_ERR_PARTIAL_RESULT`) when ChronoPlayer answered but knows the series is short: a keeper of the story was not fetched, or did not answer, within the player's fetch deadline (its `attempt_ms`, 5 s, for all the story's keepers, fetched two at a time), a keeper's answer hit its per-query event cap, or an archive file in the range could not be read. `event_series` holds the events it did gather; retry the range to pick up the rest.
- Returns `-32` (`CL_ERR_QUERY_SERVICE_UNAVAILABLE`) if the reader query service failed to bind or start during `Connect()`.
- Returns `-24` (`CL_ERR_RPC_CAPACITY`) at once when ChronoPlayer is at capacity: it runs at most two queries at a time, for all its clients. The query was not run; retry after a short delay.
- When every keeper answered and one of them reports no persisted watermark, this call also returns archived events a restarted keeper had already freed. The status stays `0` unless a reply was truncated or the archive read failed. See [Range reads](../../user-guide/architecture/chronoplayer.md#range-reads).

```python
Client.ReplayStoryInfo(chronicle: str,
                       story: str,
                       start: int,
                       end: int,
                       predicate=None) -> tuple[int, EventList, int, list[tuple[str, HoldingBackReason]]]
```

Range read with coverage. Returns `(status, events, complete_through, holding_back)`.
Both replay calls accept an [event predicate](#event-predicate). The range and event order stay
the same. With a filter, `complete_through` means every matching event below that time in the
requested range is in the reply, subject to the [range read limits](../../user-guide/architecture/chronoplayer.md#limits-of-a-range-read).
An empty result means no match in the requested range only when the status is
`0` (`CL_SUCCESS`) and `complete_through` has reached `end`.
`holding_back` says what kept `complete_through` below `end`. The list can also contain keepers
when the range is covered. `ReplayStory` returns the status only. Use `ReplayStoryInfo` to check
whether an empty result covers the requested range.
Filtered replay uses the same replay budget, 180 s by default. If it times out, split the range
into smaller ranges or use a tail.

The story must be acquired by this client with `AcquireStory`; otherwise the call returns
`CL_ERR_NOT_ACQUIRED` and sends no request. With keeper `live_tail_read` enabled, replay
can also return events from open, unsealed keeper chunks. Replay can miss an
acknowledged event for up to about 1 s until the keeper's next collection pass
puts it in the open chunk, where replay can read it before the chunk seals.
Open events do not raise `complete_through`. `TailStory` remains sealed-only.
See [ReplayInfo](../cpp/api.md#replayinfo) and [Story Tail](#story-tail).

- `status` is the status `ReplayStory` returns for the same reply, including `CL_ERR_QUERY_SERVICE_UNAVAILABLE` (`-32`) if the reader query service failed to start during `Connect()`.
- `events` is a new `EventList`. The caller does not pass one in.
- `complete_through` is the time below which every matching event of `[start, complete_through)` that will ever be readable is in `events`. It is clamped to `end`, and 0 when the player can claim no bound or the call got no reply. The guarantee and its limits are the C++ [`ReplayInfo`](../cpp/api.md#replayinfo) fields. With the template it trails the keepers' clocks by about 5 to 16 seconds. A write with a new event identity below that time gets `CL_ERR_EVENT_TOO_LATE`. A durable retry gets `CL_SUCCESS` without storing a second event while the keeper's WAL still holds the event (synced and not yet released). See [WAL release](../../user-guide/architecture/keeper-wal.md#release).
- `holding_back` is a list of `(keeper, reason)`. `keeper` is `ServiceId{protocol:ip:port:provider}`, or `""` for the archive and for no roster. A call that gets no reply returns an empty list, and `status` says why (not reader mode, not connected, not acquired, no capacity, a failed submission, or a timeout).
- The call can block for the replay budget. The binding releases the GIL around it.

### `HoldingBackReason`

A `pybind11` enum. Compare with `==` and print by name (`HoldingBackReason.NO_ANSWER`).

| Name | Value | Meaning |
|---|---:|---|
| `NONE` | 0 | No reason. |
| `NO_ANSWER` | 1 | The keeper did not answer, was never fetched, or answered with no frontier state. |
| `MODE_OFF` | 2 | The keeper's ingest window mode is `off`. It makes no claim. |
| `RESTART_GATE` | 3 | The keeper has not passed its restart gate. |
| `NO_ROSTER` | 4 | The player knows no keeper for the story. `keeper` is `""`. |
| `ARCHIVE_UNREADABLE` | 5 | The archive read failed. `keeper` is `""`, and `complete_through` is capped at the replay's start (1 when the caller passed 0). |
| `CLAIM` | 6 | The keeper's sealed frontier is the lowest bound, a claim of 0 included. |
| `TRUNCATED` | 7 | The keeper's reply was cut at its event limit. Its bound is the last event it served, or the fetch's start when it served none. |

The keeper-side claim is [Sealed Frontier](../../user-guide/architecture/chronokeeper.md#sealed-frontier). How the player combines the replies, and the limits, are [Range reads](../../user-guide/architecture/chronoplayer.md#range-reads).

### Story Tail

A tail returns the events of one story after a resume position and within the delivery bound, each
once, in event order, and the position to resume from. The delivery bound is the lower, in event
order, of the story bound and, when the call read the archive, the time where the archive read
stopped. It is a time, and the tail returns the events below it, or the last event a keeper served
in a reply cut at `max_events` when that keeper sets the story bound, and the tail returns the
events up to and including it. A time orders before every event at that time, so with a story bound
at the event (40, client 2, index 0) an archive stop at 40 returns no event at time 40, and a stop
at 41 leaves the bound at that event. The C++ [Story Tail](../cpp/api.md#story-tail)
section states the full behaviour; the binding keeps it. The terms are on
[Ingest Window Terms](../../user-guide/architecture/ingest-window-terms.md#tail), and the limits are
[Limits of a tail](../../user-guide/architecture/chronoplayer.md#limits-of-a-tail).

#### `TailPosition`

```python
TailPosition()                      # time 0, no identity, as FromStart()
TailPosition.FromStart() -> TailPosition
TailPosition.FromTime(event_time: int) -> TailPosition
TailPosition.After(event: Event) -> TailPosition
```

- Fields `time`, `has_id`, `client_id` and `index` can be read and set. Save those four to keep a
  position and set them to restore it.
- `FromStart()` starts at the story's first event. `FromTime(t)` starts at the first event at or
  after `t`. `After(event)` starts at the event after `event` in event order (timestamp, client id,
  index).
- `==` and `!=` compare in event order; a position with no identity ignores `client_id` and `index`.

#### `Client.TailStory`

```python
Client.TailStory(chronicle: str,
                 story: str,
                 position: TailPosition,
                 max_events: int,
                 predicate=None) -> tuple[int, EventList, TailInfo]
```

- Returns `(status, events, info)`. `events` is a new `EventList` with the events after `position`
  and within the delivery bound, in event order, at most `max_events`. It can be empty, for example
  for a story with no events yet, or a stall.
- The story must be acquired by this client (`AcquireStory`), otherwise `-5`
  (`CL_ERR_NOT_ACQUIRED`). `AcquireStory` creates a missing story, so a misspelled story name gives
  an empty tail, not an error.
- `max_events` 0 returns `-2` (`CL_ERR_INVALID_ARG`). The player clamps the limit to [1, 262144].
- Returns `-32` (`CL_ERR_QUERY_SERVICE_UNAVAILABLE`) if the reader query service failed to bind or start during `Connect()`.
- `status` is `0`, or `-31` (`CL_ERR_FRONTIER_UNAVAILABLE`) when a keeper of the story answers that
  it runs `ingest_window_mode` `off`: no events, `info.next` equal to `position`, `info.frontier` 0. A stall
  is a reply whose delivery bound is at or before `position`: `0` with no events, `info.next` equal
  to `position` and a non-empty `info.holding_back`. An empty reply can still advance `info.next`:
  from `FromTime(10)` with a delivery bound of `FromTime(100)` and no events between, `info.next`
  is `FromTime(100)`. A
  status that comes without a reply (not reader mode, not connected, not acquired, no capacity, a
  failed submission, a player at capacity, a timeout) leaves `info.next` at `position`, `info.frontier` 0 and
  `info.holding_back` empty.
- The call can block for the replay budget. The binding releases the GIL around it.

With an [event predicate](#event-predicate), `max_events` counts matches. The keepers' sealed
frontiers stay the same. An empty page can have `info.next` ahead of `position` when the part just read had no
matches. Continue from `info.next` even when no events came back. If the position stays the same,
check `info.holding_back` and wait before polling again.

#### `TailInfo`

| Field | Meaning |
|---|---|
| `status` | The returned status. |
| `next` | The `TailPosition` the next call resumes from. Never before `position`. It is `position` on a stall (the delivery bound is at or before `position`), the last returned event when the cut at `max_events` left out an eligible event, and otherwise the delivery bound, including when exactly `max_events` events were eligible. A filtered scan can stop at its scan limit and set that bound to the next archive file start. |
| `frontier` | The time of the story bound. `StoryTail` retries a reply with no events at once only when `info.next` moved past `position` and `info.next.time < info.frontier`, and otherwise waits a poll interval. This is a polling rule for empty replies, not a test of whether another call can return events: with `max_events` 1 and two events at time 60 from one keeper, a reply can have `next.time == frontier == 60` and the next call returns the second event. `next.time < frontier` alone is not the rule either: a failed archive read leaves `next` at `position` with `frontier` at the keepers' bound. |
| `holding_back` | A list of `(keeper, HoldingBackReason)`, as `ReplayStoryInfo` returns. `keeper` is `""` for the archive and for no roster. |

#### `StoryTail`

```python
StoryTail(client: Client,
          chronicle: str,
          story: str,
          position: TailPosition = TailPosition.FromStart(),
          max_events: int = 4096,
          poll_interval_ms: int = 1000,
          predicate=None)

StoryTail.next(max_wait_ms: int) -> tuple[int, EventList]
StoryTail.position() -> TailPosition
```

An empty `next()` with a filter does not mean the tail has caught up.
Continue calling `next()` to follow the story.

- `next` polls `TailStory` from `position()` with the predicate supplied to the constructor. It returns
  `(0, events)` as soon as a call returns events and moves `position()` to that reply's `next`.
  With no events it calls again at once only
  when the reply moved past the position it was called with and `next.time` is below `frontier`;
  otherwise it waits one poll interval. `-24` (`CL_ERR_RPC_CAPACITY`) waits one poll interval and
  tries again.
- When `max_wait_ms` runs out while `next` is polling with no batch, it returns an empty `EventList`
  with the last call's status:
  `(0, events)` after a reply with no events, `(-24, events)` when the last call found no free slot.
  `-24` is transient: call `next` again. A `-24` return does not mean `position()` did not move:
  an earlier reply with no events in the same `next` can have advanced it. The first call always
  runs, and a call in flight can still return events after the wait has run out: `next(0)` makes
  one call and returns its events if it has any. Any other error returns at once with an empty `EventList`,
  and the failed call does not move `position()`.
- `max_wait_ms` bounds the waits between calls, not the length of `next`. A call is not cancelled,
  so one that starts just before `max_wait_ms` runs out can take up to its `replay_ms` budget
  (180 s by default) more.
- The `StoryTail` keeps its `Client` alive. The GIL is released while `next` runs. Calls on one
  `StoryTail` are serialized: a `position()` call from another thread during `next()` waits until
  `next()` returns.

The example [Gap-free Tail Reader](./examples.md#gap-free-tail-reader-storytail) saves the position
to a file and resumes from it.

---

### Task claims

A task claim is the right of one holder to do a named task until a set time. The rules, the limits, the
states and the codes are the same as in the [C++ API](../cpp/api.md#task-claims). The calls need a
connected client, and release the GIL while they wait.

```python
Client.ClaimTask(chronicle, task, holder, seconds, note="", request_id="", after=0) -> TaskClaimReply
Client.ExtendTaskClaim(chronicle, task, number, seconds, note=None) -> TaskClaimReply
Client.FinishTaskClaim(chronicle, task, number, outcome, result=None, note=None) -> TaskClaimReply
Client.ReleaseTaskClaim(chronicle, task, number) -> TaskClaimReply
Client.TakeOverTaskClaim(chronicle, task, holder, seconds, after, note="", request_id="") -> TaskClaimReply
Client.ListTaskClaims(chronicle, prefix="", exact=False, states=None, after="", limit=100) -> TaskClaimList
```

`outcome` is `TaskClaimState.Done` or `TaskClaimState.Failed`, `result` an `EventId`, and `states` a list
of `TaskClaimState` values. A `note` of `None` keeps the saved note and `""` clears it. When a list has
`more` set, continue with `after` set to its last task name. With `exact=True` there is no next page:
`after` is refused with -2, and `more` means that the oldest claims of the task are missing.

Start the work only on status 0. If a claim gets no answer, send it again with the request id of the
reply, for a limited time, and do not start without an answer. When a claim is refused, `claim` says why.

```python
import time

task = "simulate/temperature_k=1350"
reply = client.ClaimTask("MyChronicle", task, "agent-a", 600)
give_up = time.monotonic() + 60
while reply.status == -23 and time.monotonic() < give_up:  # CL_ERR_OUTCOME_UNCONFIRMED
    time.sleep(1)
    # The same request id, so at most one claim.
    reply = client.ClaimTask("MyChronicle", task, "agent-a", 600, request_id=reply.request_id)

if reply.status == 0:  # CL_SUCCESS
    # Do the work, then report how it ended.
    client.FinishTaskClaim("MyChronicle", task, reply.claim.number, py_chronolog_client.TaskClaimState.Done)
elif reply.claim:
    print("not started:", reply.claim.holder, reply.claim.state, "claim", reply.claim.number)
else:
    print("not started:", reply.status)
```

| Type | Members |
|------|---------|
| `TaskClaimState` | `Held`, `Done`, `Failed`, `Released`, `Replaced`, `Expired` |
| `TaskClaim` | `chronicle`, `task`, `holder`, `note`, `request_id`, `number`, `claimed_at`, `until`, `state`, `result` |
| `TaskClaimReply` | `status`, `own`, `now`, `request_id`, `claim`, `previous`, `left()` |
| `TaskClaimList` | `status`, `now`, `claims`, `more` |

`claim` and `previous` are `None` when there is none, and `result` is `None` without one. Every new claim
needs a new request id; with `request_id=""` the client makes one. Times are nanoseconds on the visor's
clock. `left()` is the time a held claim had left when the visor read its clock, so count it from a time
you took before the call. A claim, takeover or extension whose answer arrives after that time returns -23
as well. Repeat a claim or takeover with the same request id, and do not start without status 0. Claim again
with a new request id only when the repeat returns -36 (`CL_ERR_TASK_CLAIM_LOST`) and `claim.state` is
`Expired` or `Released`. With other codes `claim` can be `None`; the [C++ API](../cpp/api.md#claim) lists
every answer. Repeat an extension with the same number, and with more `seconds` if
the answers are slow. A claim does not stop the work of a holder that lost it, and a new visor catalog has no claims.

### Task helper

`TaskClaims` and `task_name` are the [C++ task helper](../cpp/api.md#task-helper) with the same rules and
answers. [Dividing work between agents](../../user-guide/dividing-work.md) explains when to use them.

```python
task_name(type, parameters=None, steps=None) -> TaskName
TaskClaims(client, chronicle, ask_for_ms=60000, look_up_for_ms=30000)
TaskClaims.start(task, holder, seconds=600, note="", request_id="", after=0, look_up=True) -> TaskResult
TaskClaims.confirm(task, number, seconds, valid_until) -> TaskResult
TaskClaims.finish(task, number, outcome, result=None, text="", error_type="") -> TaskResult
```

```python title="claim_example.py"
import json
import sys

import py_chronolog_client as chronolog

with open(sys.argv[1]) as conf:
    rpc = json.load(conf)["chrono_client"]["VisorClientPortalService"]["rpc"]
portal = chronolog.ClientPortalServiceConf(rpc["protocol_conf"], rpc["service_ip"],
                                           rpc["service_base_port"], rpc["service_provider_id"])
# start reads earlier outcomes, so the client needs a query service too.
query = chronolog.ClientQueryServiceConf(rpc["protocol_conf"], "127.0.0.1", 0, 57)
client = chronolog.Client(portal, query)
if client.Connect() != 0:
    sys.exit("no connection")

named = chronolog.task_name("melt", {"temperature_k": 1348}, {"temperature_k": 5})
print(named.name)     # melt/temperature_k=1350
print(named.rounded)  # [('temperature_k', '1348', '1350')]

claims = chronolog.TaskClaims(client, "MeltingPoint")  # the chronicle must exist
started = claims.start(named.name, "agent-a", seconds=600)
if started.answer == chronolog.TaskAnswer.Start:
    # Do the work here, then say how it ended.
    finished = claims.finish(named.name, started.claim.number, chronolog.TaskClaimState.Done,
                             text="melted after 40 ps")
    print("finished:", finished.answer, "record missing:", finished.record_missing)
else:
    print("not started:", started.answer, started.reason)
client.Disconnect()
```

`TaskName` has `name` and `rounded`, a list of `(key, asked, used)`. A parameter or step can be an `int`, a
`float` or a `str`, and a parameter also a `bool`, written as `true` or `false`. `nan` and infinity raise
`ValueError`, other types `TypeError`; the message names the key.

`TaskResult` has `answer`, `status`, `task`, `request_id`, `reason`, `now`, `claim`, `previous`,
`outcome_record` and `record_missing`. `TaskAnswer` has `Start`, `StartUnconfirmed`, `AlreadyYours`, `Held`,
`Done`, `FailedBefore`, `Lost`, `Unknown` and `Refused`. The calls release the GIL while they wait, and the
helper keeps its client alive.

Another thread can keep the GIL after the visor has answered. `start` and `confirm` therefore compare the time
once more when they have the GIL back. If the claim is over by then, they answer `Unknown` with
`CL_ERR_TASK_CLAIM_LOST` (-36). If `confirm` got no answer and 30 s or less are left, it answers `Unknown` too.

A process whose first `Connect` got no answer cannot connect again. A Python job script that meets this
must start a new process to ask again, or run its work under
[`chronolog-claim run`](../cli/chronolog-claim.md#run), which does so itself.

## `StoryHandle` Class

`StoryHandle` is obtained from `Client.AcquireStory` and provides write access as well as low-latency on-demand reading of the last events in keeper memory (`playback`) for a story.

The binding releases the Python GIL around blocking client calls, including connect, disconnect, metadata operations, replay, playback and tail reads. Other Python threads can run while those calls wait. After a successful release or disconnect, using the handle raises `StoryReleasedError` (a `RuntimeError`). The handle keeps its `Client` alive, and `DestroyStory` does not end handles. A release or disconnect that returns `CL_ERR_OUTCOME_UNCONFIRMED` or `CL_ERR_DEADLINE_EXCEEDED` may also end them. If a handle call cannot get the lock within its time budget, `log_event(record)` returns 0, `log_event(record, options)` returns `(CL_ERR_DEADLINE_EXCEEDED, 0)`, `append_event` returns an `AppendResult` with status `CL_ERR_DEADLINE_EXCEEDED`, or `CL_ERR_INVALID_ARG` for arguments it could never send, and outcome `NotSubmitted`, and `playback` returns `CL_ERR_DEADLINE_EXCEEDED` without changing its output. `AcquireStory`, `ReleaseStory`, `DestroyStory` and `Disconnect` can also return `CL_ERR_DEADLINE_EXCEEDED` when their lock wait uses the time budget.

```python
StoryHandle.log_event(event_string: str) -> int
```

- Append a new event with the log record `event_string`, within the client's `append_ms` (5 s by
  default).
- Returns the `uint64_t` timestamp (as a Python `int`) assigned to the event by the client library
  once the keeper acknowledged it, and `0` otherwise. Up to 3.5.0 it returned the timestamp whatever
  the keeper answered. A keeper also refuses an event outside its
  [ingest window](./error-codes.md#ingest-window-codes). A `0` can also mean the append was sent and not answered in time, so the
  event may be stored; the overload below returns the code.
- A keeper crash can lose an event that has only been acknowledged in memory. Use the overload below with
  `Durability.Durable` when the call must not return until the event is on the keeper's disk.

```python
StoryHandle.log_event(log_string: str, options: LogEventOptions) -> tuple[int, int]
```

- Append a new event and wait until it has reached `options.durability`. Returns a tuple
  `(status, event_time)`. `status` is `0` (`CL_SUCCESS`) once the event got there; `event_time` is
  the event's timestamp on success and with `-21`, and `0` with every other status.
- With `Durability.Accepted` (the default) it takes the same path as `log_event(event_string)` and
  returns the code: the keeper's status when it answered (a keeper that is shutting down returns
  `-1` and stores nothing; `-14` or `-15` means the timestamp is outside the keeper's
  [ingest window](./error-codes.md#ingest-window-codes)), otherwise `-22`, `-24` or, for an append sent but not answered, `-23`.
  See [Error Codes](./error-codes.md#deadline-and-capacity-codes).
- With `Durability.Durable` it returns `0` only after the keeper wrote the event to its write-ahead
  log (WAL) and `fdatasync` returned. A keeper that cannot make the event durable answers with an
  error and stores nothing, except that `-21` means it may be stored; the write is never downgraded
  to Accepted. The WAL is off by default on the keepers, and with it off every durable write
  returns `-19` (`CL_ERR_DURABILITY_UNAVAILABLE`). See
  [Keeper WAL](../../user-guide/architecture/keeper-wal.md).
- The binding can wait up to `options.attempts × options.timeout_ms` (30 s with the defaults) for
  the handle lock. Once it gets the lock, the native durable write has its own budget of the same length.
  The binding releases the GIL while it waits, so other Python threads keep running. Do not change
  the `options` object from another thread during the call.
- Retries, read deduplication and the return codes are the same as in C++: see
  [the C++ API](../cpp/api.md#storyhandle-class) and [Error Codes](./error-codes.md#durability-error-codes).
  In short, every retry carries the same `(time, client id, index)`, copies collapse on read, so a
  reader sees the event once; `-2` means a bad argument (an empty record, or `attempts` or
  `timeout_ms` of 0 on a durable write), `-7` no keepers, `-14` and `-15` a timestamp outside the
  keeper's [ingest window](./error-codes.md#ingest-window-codes) (not retried; `event_time` is 0), and `-19`, `-20`, `-21` are the durability
  codes.

```python
options = py_chronolog_client.LogEventOptions()
options.durability = py_chronolog_client.Durability.Durable

status, event_time = story.log_event("sensor reading 42", options)
if status == 0:
    pass                      # on the keeper's disk
elif status == -20:
    pass                      # nothing stored; back off and write again
elif status == -21:
    pass                      # may be stored; a new log_event creates a second event.
                              # event_time is the event's timestamp: replay the story
                              # around it to see whether the event is there
else:
    print(f"durable write failed: {status}")   # nothing stored (for -14 or -15 after a retry, see Error Codes)
```

A Python subclass of `StoryHandle` that overrides `log_event` serves both forms with one method. To
handle options itself, the override accepts an optional `options` argument and, when given one,
returns the `(status, event_time)` pair. An override that takes only `event_string`, as written for
earlier releases, keeps working when the C++ side calls `log_event(record, options)`
(`StoryHandle.log_event(handle, record, options)` does too): the default body sends Accepted writes
through it and answers Durable ones with `-19`. Calling `handle.log_event(record, options)` on such a
subclass from Python still reaches its one-argument method directly and raises `TypeError`.
`append_event` on such a subclass sends a plain Accepted write through the override, which takes a
`str`, so a `bytes` record that is not valid UTF-8 raises `UnicodeDecodeError`.

To write an event with a kind, actor, attributes or links, use
[`append_event`](#event-fields).

```python
StoryHandle.playback(n: int, events: EventList) -> int
```

- **On-Demand Playback**: Retrieve the most recent `n` events of this story directly from ChronoKeeper in-memory buffers (`KeeperChunkRetentionStore`), bypassing the ChronoPlayer/HDF5 archive path.
- **Not a tail**: `playback` returns the last `n` events in keeper memory, with no resume position and no completeness claim. To read every event of a story once, in order, use [`Client.TailStory` or `StoryTail`](#story-tail).
- `events` is an `EventList` instance populated in place with the returned `Event` objects in ascending order.
- Returns `0` (`CL_SUCCESS`) on success, `-7` (`CL_ERR_NO_KEEPERS`), `-12` (`CL_ERR_QUERY_TIMED_OUT`), `-18` (`CL_ERR_PARTIAL_RESULT`), `-22` (`CL_ERR_DEADLINE_EXCEEDED`), `-24` (`CL_ERR_RPC_CAPACITY`), or `-1` (`CL_ERR_UNKNOWN`).
- Supported in writer-only client mode (`ClientPortalServiceConf` only).
- Playback uses this client's acquired story. After a successful `ReleaseStory` or `Disconnect`, the old handle raises `StoryReleasedError`. Use the handle a new `AcquireStory` returns before reading it.


---

## `Durability` Enum

How far an event must get before `StoryHandle.log_event(log_string, options)` returns `0`.

| Value | Meaning |
|-------|---------|
| `Durability.Accepted` | In keeper memory; what `log_event(event_string)` gives. The default. |
| `Durability.Durable` | Written to the keeper's WAL and `fdatasync`'d. |

---

## `LogEventOptions` Class

```python
options = py_chronolog_client.LogEventOptions()
```

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `durability` | `Durability` | `Durability.Accepted` | Level the call waits for |
| `timeout_ms` | `int` | `10000` | Durable writes only: deadline of each attempt, in milliseconds |
| `attempts` | `int` | `3` | Durable writes only: attempts to send before giving up; an attempt that gets no answer is retried |

---

## Event Fields

An event can carry a kind, an actor, attributes and links to other events. The meaning of each
field and the limits are those of the [C++ API](../cpp/api.md#event-fields). `actor` is what the
writer says it is; ChronoLog does not check it.

```python
StoryHandle.append_event(record, kind="", actor="", attributes=None, links=None,
                         options=None) -> AppendResult
```

| Argument | Type | Description |
|----------|------|-------------|
| `record` | `str` or `bytes` | The record; must not be empty |
| `kind`, `actor` | `str` | |
| `attributes` | `dict` of `str` to `str`, or `None` | Other value types are not converted |
| `links` | iterable of `EventLink`, or `None` | |
| `options` | `LogEventOptions` or `None` | `None` means an Accepted write |

`AppendResult` has the read-only members `status` (an int), `outcome`, `timestamp` and
`event_index`. `outcome` is `AppendOutcome.Acknowledged`, `NotSubmitted`, `Rejected` or
`Unconfirmed`, as described for [C++](../cpp/api.md#appending-with-fields).

```python
EventId(chronicle: str, story: str, time: int, client_id: int, index: int)
EventLink(type: str, target: EventId)
```

Their members have the names of the arguments and are read-only. Two values compare with `==`.
They are not hashable.

### Errors

A write that the keeper or the client refuses returns an `AppendResult`. A field that breaks a
limit, field text that is not valid UTF-8 and an empty record give status `-2`
(`CL_ERR_INVALID_ARG`) with `NotSubmitted`, and nothing is sent. An iterable of `links` is read up to
the first link over the limit of 16. The calls raise:

- `UnicodeEncodeError` for a `str` `record` that is not valid UTF-8, for example a lone surrogate.
  The same text in a field gives status `-2`.
- `TypeError` for an argument of the wrong type: a `record` that is not `str` or `bytes`, a `kind`
  or `actor` that is not `str`, `attributes` that is not a `dict`, an attribute key or value that is
  not `str` (the message names the key), `links` that is not iterable or holds something other than
  `EventLink`, or `options` that is not `LogEventOptions` or `None`.
- `ValueError` when two attribute keys have the same text. Only a `str` subclass with its own `__eq__`
  or `__hash__` can cause that.
- `TypeError` from `EventId` for an integer out of the range of its member.
- `StoryReleasedError` when the handle's story was released or the client disconnected.

### Linking to an event just written

```python
import py_chronolog_client as chronolog


def record_failure_and_retry(client, story):
    """client is connected; story is its handle for chronicle "jobs", story "slurm"."""
    first = story.append_event(
        "job 17 was killed",
        kind="failure",
        actor="agent-a",
        attributes={"error": "out_of_memory", "fix": "--mem=64G"},
    )
    if first.outcome != chronolog.AppendOutcome.Acknowledged:
        print("write failed:", first.status)
        return None

    failed = chronolog.EventId("jobs", "slurm", first.timestamp, client.client_id(), first.event_index)

    options = chronolog.LogEventOptions()
    options.durability = chronolog.Durability.Durable
    return story.append_event(
        "job 18 submitted",
        kind="submission",
        links=[chronolog.EventLink("caused_by", failed)],
        options=options,
    )
```

---

## Event predicate

`ReplayStory`, `ReplayStoryInfo`, `TailStory` and `StoryTail` accept a dict as `predicate`.
Every supplied condition must hold. Empty iterables and an empty attribute dict add no condition.
`None` and `{}` match every event.

| Key | Value | Match rule |
|---|---|---|
| `kinds` | Iterable of `str` | Any listed kind matches. |
| `actors` | One `str` or an iterable of `str` | Any listed actor matches. |
| `attributes` | Dict of `str` to `str` | Every key and value must match a stored attribute. |
| `link_to` | Iterable of `str`, `EventId` or `EventLink` | Every item must match a stored link. A string gives its type, an `EventId` gives its target, and an `EventLink` gives both on the same link. An `EventLink` with an empty type returns `CL_ERR_INVALID_ARG`. |
| `event_ids` | Iterable of `(time, client_id, index)` tuples | Any listed identity matches an event in the story being read. |

An event with a missing field cannot match a condition on that field. An event without fields can
still match an `event_ids` condition. See [Filtered read limits](../../user-guide/architecture/on-demand-tail-read.md#filtered-read-limits).
The [C++ predicate limits](../cpp/api.md#eventpredicate) also apply in Python. For example, at most
256 entries across all keys and at most 65,536 UTF-8 bytes across attribute keys and values,
link types and link target names are allowed.

A single `str` for `kinds` raises `TypeError`. Pass an iterable such as `["failure"]`.
An unknown key raises `ValueError`. A wrong argument type or shape raises `TypeError`, including
an integer in `event_ids` outside the unsigned range for its field. A dict that can be converted
but breaks a predicate rule returns `-2` (`CL_ERR_INVALID_ARG`) without sending a request.
`StoryTail` converts the dict at construction and returns this status from `next()`.

### `FindLinksTo`

```python
Client.FindLinksTo(chronicle: str,
                   story: str,
                   targets: Iterable[EventId],
                   type: str,
                   start: int,
                   end: int) -> tuple[int, list[FoundLink], int, list[tuple[str, HoldingBackReason]]]
```

Pass `type="replaces"` to find records that directly replace any of the supplied `targets`.
Both the original and replacement events remain readable. Each `FoundLink` has read-only
`source` (the event carrying the link), `type` and `target`.
The call reads the acquired source story once, in the range `[start, end)`, and returns links
in event and link order. Target times can fall outside the range. To look in more than one
story, acquire and read each source story.

The result is `(status, links, complete_through, holding_back)`. The checked-through time is
`complete_through`. A positive value covers source events from `start` up to that time,
exclusive, under the same conditions as [`ReplayStoryInfo`](#event-replay).
An empty result means no match in the requested range only when the status is
`0` (`CL_SUCCESS`) and `complete_through` has reached `end`.
A value of 0 means nothing is claimed. `-18` (`CL_ERR_PARTIAL_RESULT`) can still carry links and a
coverage bound. Other error statuses return an empty list.

A wrong argument type raises `TypeError`. An empty or invalid link type or a target that breaks
the [event field rules](#event-fields) returns `-2` (`CL_ERR_INVALID_ARG`). A valid type with an
empty target list returns status 0, no links and a checked-through time of 0 without reading.

## `Event` Class

`Event` is the smallest data unit in ChronoLog. Events are returned by `Client.ReplayStory` inside an `EventList`.

### Constructor

```python
Event(event_time: int, client_id: int, index: int, log_record: str)
```

### Getters

```python
Event.time()       -> int   # event timestamp (uint64_t)
Event.client_id()  -> int   # originating client ID
Event.index()      -> int   # per-client sequence index (uint32_t)
Event.log_record() -> str   # the log record string
Event.log_record_bytes() -> bytes  # record bytes, without UTF-8 decoding
Event.kind()       -> str   # "" if not set
Event.actor()      -> str   # "" if not set
Event.attributes() -> dict  # str to str
Event.links()      -> list  # of EventLink
```

`log_record()` decodes the record as UTF-8 and can raise `UnicodeDecodeError`.
Use `log_record_bytes()` for arbitrary binary records, including records with
NUL bytes.

---

## `EventList` Class

`EventList` holds the events that `Client.ReplayStory` writes to the caller's output argument. Create an instance and pass it as the last argument.

```python
event_series = py_chronolog_client.EventList()
ret = client.ReplayStory("MyChronicle", "MyStory", start, end, event_series)

print(len(event_series))   # number of events replayed

for event in event_series:
    print(event.time(), event.client_id(), event.index(), event.log_record())
```

---

See [Error Codes](./error-codes.md) for the full list of integer return codes produced by the methods above.
