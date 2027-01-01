---
sidebar_position: 2
title: "API Reference"
---

# C++ Client API

The public types are in the `chronolog` namespace. Include `chronolog_client.h` for the client and `StoryTail.h` for the polling helper.

```cpp
#include <chronolog_client.h>
```

## Wire-protocol version

```cpp
static constexpr uint32_t chronolog::CLIENT_PROTOCOL_VERSION;
```

The wire-protocol version exchanged on `Connect()`. The Visor returns `CL_ERR_PROTOCOL_VERSION_MISMATCH` if a connecting client's version doesn't match the server's expected version. The constant is bumped whenever the wire format between the client and any ChronoLog server component changes in an incompatible way.

:::warning
A client built against ChronoLog 3.4.0 or older cannot reach 3.5.0 or newer servers at all, and the reverse holds too. 3.5.0 moved from Mercury 2.2.0 and Margo 0.13.1 to Mercury 2.4.1 and Margo 0.24.4, which receive RPC requests in a different form, so an older client's `Connect()` waits without an answer instead of returning `CL_ERR_PROTOCOL_VERSION_MISMATCH`. Rebuild clients against 3.12.0, and run the visor, keepers, graphers and players at the same version.

3.7.0 raises `CLIENT_PROTOCOL_VERSION` to 4: the Connect and Acquire replies carry the client's lease. A 3.7.0 visor answers the `Connect()` of a 3.6.0 client (protocol 3) with `CL_ERR_PROTOCOL_VERSION_MISMATCH`.

3.8.0 raises `CLIENT_PROTOCOL_VERSION` to 7. `ReplayStory` and [`TailStory`](#tailstory) share a reply format that carries `complete_through`, `holding_back`, `next`, `frontier` and `status`. A replay reply carries the last three at their defaults (`FromStart`, 0 and 0). Requests and replies also carry a reader session ID. A 3.8.0 visor answers the `Connect()` of a 3.7.0 client (protocol 4) or a client from a development snapshot using protocols 5 or 6 with `CL_ERR_PROTOCOL_VERSION_MISMATCH`. Mixed versions are not supported. Upgrade the visor, keepers, graphers, players and clients together.

3.11.0 uses client protocol 9. Events carry their [fields](#event-fields) after the record, and replay and tail requests carry an [event predicate](#eventpredicate). A 3.11.0 visor rejects older clients at `Connect()` with `CL_ERR_PROTOCOL_VERSION_MISMATCH`. All clients and all servers of a deployment run the same version.

3.12.0 uses client protocol 10 for the [task claim calls](#task-claims). A 3.12.0 visor rejects older clients at `Connect()` with `CL_ERR_PROTOCOL_VERSION_MISMATCH`. Upgrade the visor, keepers, graphers, players and clients together.
:::

---

## `Client` Class

The `Client` class manages the connection to ChronoVisor and provides all chronicle, story, and event operations.

### Constructors

```cpp
// WRITER mode — metadata, event logging, and in-memory playback
Client::Client(ClientPortalServiceConf const& portalConf);

// WRITER + READER mode — also supports replay and the story tail
Client::Client(ClientPortalServiceConf const& portalConf,
               ClientQueryServiceConf const& queryConf);
```

- The first constructor configures the ChronoVisor portal endpoint for `Connect()`. The client can manage metadata, log events and play back recent events.
- The second constructor also configures the local query service that receives ChronoPlayer replies, enabling `ReplayStory` and `TailStory`. Those calls return `CL_ERR_NOT_READER_MODE` in writer mode.

### Connection

```cpp
int Client::Connect();
```

- Establish a session with ChronoVisor. The client advertises `CLIENT_PROTOCOL_VERSION` as part of the handshake.
- Returns `CL_SUCCESS` on success, `CL_ERR_PROTOCOL_VERSION_MISMATCH` if the server rejects the client's protocol version, or another error code on failure.
- In reader mode, returns `CL_ERR_QUERY_SERVICE_UNAVAILABLE` (`-32`) if the query service cannot bind or start. The log names the requested address and the failing Margo call. Writer mode is unaffected.
- The first `Connect` of the process starts ChronoLog's Argobots and Margo runtime. It returns `CL_ERR_NATIVE_RUNTIME_UNSUPPORTED` (`-28`) without sending anything if Argobots or Margo is already running in the process, for example when MPI was built with MPICH `+argobots`; that refusal is permanent for the process. Do not initialize or finalize Argobots or Margo yourself, and keep the client library loaded until the process exits.

```cpp
int Client::Disconnect();
```

- Close the active session. Any stories still acquired by this client are auto-released by the Visor as part of disconnect, so callers don't need to walk their own acquisitions to clean up.
- Returns `CL_SUCCESS` on success, error code otherwise.
- Every `Client` in a process shares one context: one engine, one RPC runtime with two slots, and one RPC policy. Deleting a `Client` does not wait for remote work. When the last `Client` of a connected context is deleted, the context sends one `Disconnect` on its own, with a fresh `control_ms` budget, once its outstanding work has settled. If that `Disconnect` is not confirmed, the context stays and the process cannot create a new one. A `Client` constructed while that cleanup runs (up to one `control_ms`) gets the closing context, and its calls return `CL_ERR_RPC_CAPACITY` for its whole life.

```cpp
int Client::SetRpcTimeoutPolicy(RpcTimeoutPolicy const& policy);
```

- Set the context's budgets (see [RPC Deadlines](../../user-guide/configuration/network-and-rpc.md#rpc-deadlines)); they default to the policy in the portal configuration, which `ClientConfiguration::load_from_file` can read from a JSON `RpcPolicy` block.
- Call it before the first `Connect`: entering `Connect` freezes the policy for the context's life, even if `Connect` fails. Returns `CL_ERR_INVALID_ARG` for a value of 0 or out of range, and `CL_ERR_RPC_CAPACITY` when work is already admitted.

Metadata calls use one `control_ms` budget. A mutation can return `CL_ERR_DEADLINE_EXCEEDED` if its budget ran out before dispatch, or `CL_ERR_OUTCOME_UNCONFIRMED` if it may have taken effect. `ShowChronicles` and `ShowStories` can also return `CL_ERR_DEADLINE_EXCEEDED` after dispatch if there is no reply. Call an acquire or release again to settle it; any other change to that name is refused until then (see [Unconfirmed metadata changes](./error-codes.md#unconfirmed-metadata-changes)).

```cpp
ClientId Client::client_id() const;
```

- Returns this client's packed `ClientId` — the same value that appears in `Event::client_id()` and `EventSequence::clientId` for every event produced by this client and surfaced at retrieval.
- Returns `0` before the first successful `Connect()` and after `Disconnect()` succeeds. Each successful `Connect()` sets the ID for that connection. An [`EventId`](#event-fields) for an event this client wrote uses this value.

### Chronicle Management

```cpp
int Client::CreateChronicle(std::string const& chronicle_name);
```

- Create a new chronicle named `chronicle_name`.
- Returns `CL_SUCCESS` on success, `CL_ERR_CHRONICLE_EXISTS` if a chronicle with that name already exists, or another error code on failure. `CL_ERR_CHRONICLE_EXISTS` also comes back while an earlier destroy of the chronicle that a grapher did not confirm cannot be finished yet (see [Pending destroys](../../user-guide/architecture/chronovisor.md#pending-destroys)); a later create tries again.
- Returns `CL_ERR_DESTROY_PENDING` (-30) while a [pending destroy](../../user-guide/architecture/chronovisor.md#pending-destroys) blocks the chronicle name.

```cpp
int Client::DestroyChronicle(std::string const& chronicle_name);
```

- Request deletion of the chronicle and all its stories, including archive data. The call can return `CL_SUCCESS` while deletion is [pending for a recording group](../../user-guide/architecture/chronovisor.md#pending-destroys) whose grapher is absent. Its files are removed when the grapher returns and finishes the work.
- Returns `CL_SUCCESS` on success, `CL_ERR_ACQUIRED` if any story within the chronicle is acquired by another client, or another error code on failure. The visor releases the caller's own acquisitions as part of the destroy.

```cpp
std::pair<int, std::vector<std::string>> Client::ShowChronicles();
```

- Returns a pair `{return_code, names}`. On success, `return_code` is `CL_SUCCESS` and `names` contains the names of all chronicles visible to this client. On failure, `return_code` is an error code and `names` is empty.

### Story Management

```cpp
std::pair<int, StoryHandle*> Client::AcquireStory(
    std::string const& chronicle_name,
    std::string const& story_name);
```

- Open the story `story_name` inside `chronicle_name` for data access. If the story does not exist it is created.
- Returns a pair `{return_code, handle}`. On success, `return_code` is `CL_SUCCESS` and `handle` is a valid pointer; on failure, `handle` is `nullptr`.
- The `StoryHandle` is owned by the `Client` and must not be deleted by the caller.
- Returns `CL_ERR_NOT_EXIST` if the chronicle does not exist.
- Returns `CL_ERR_DESTROY_PENDING` (-30) while a [pending destroy](../../user-guide/architecture/chronovisor.md#pending-destroys) blocks the chronicle or story name.
- If the connection lease expired and the visor returns `CL_ERR_NO_CONNECTION`, call `Disconnect()`, then `Connect()` and acquire the stories again. See [Leases and visor restart](../../user-guide/architecture/chronovisor.md#leases-and-visor-restart).

```cpp
std::pair<int, StoryHandle*> Client::AcquireExistingStory(
    std::string const& chronicle_name,
    std::string const& story_name);
```

- Open a story that must already exist. Returns `{CL_ERR_NOT_EXIST, nullptr}` if the chronicle or the story does not exist, and creates nothing.
- Otherwise it behaves as `AcquireStory`. After either of the two returned `CL_ERR_OUTCOME_UNCONFIRMED` (-23), calling either again [settles the outcome](error-codes.md#unconfirmed-metadata-changes).

```cpp
int Client::ReleaseStory(std::string const& chronicle_name,
                         std::string const& story_name);
```

- Release the acquisition and invalidate the story handle. Read visibility still depends on the keeper and archive.
- Returns `CL_SUCCESS` on success, `CL_ERR_NOT_ACQUIRED` if the story was not acquired by this client.

```cpp
int Client::DestroyStory(std::string const& chronicle_name,
                         std::string const& story_name);
```

- Request deletion of the story, including archive data. The call can return `CL_SUCCESS` while deletion is [pending for a recording group](../../user-guide/architecture/chronovisor.md#pending-destroys) whose grapher is absent. Its files are removed when the grapher returns and finishes the work.
- Returns `CL_SUCCESS` on success, `CL_ERR_ACQUIRED` if another client holds the story, or another error code on failure. The visor releases the caller's own acquisition as part of the destroy.

```cpp
std::pair<int, std::vector<std::string>> Client::ShowStories(
    std::string const& chronicle_name);
```

- Returns a pair `{return_code, names}`. On success, `return_code` is `CL_SUCCESS` and `names` contains the names of all stories in `chronicle_name`. On failure (e.g. `CL_ERR_NOT_EXIST` if the chronicle does not exist), `names` is empty.

### Event Replay

```cpp
int Client::ReplayStory(std::string const& chronicle_name,
                        std::string const& story_name,
                        uint64_t start,
                        uint64_t end,
                        std::vector<Event>& event_series);
```

- Retrieve events available for replay whose timestamps fall within the half-open range `[start, end)`.
- The story must be acquired by this client with `AcquireStory`; otherwise the call returns `CL_ERR_NOT_ACQUIRED` and sends no request.
- On success or a partial result, the returned events replace `event_series` in event order.
- Returns `CL_SUCCESS` on success, `CL_ERR_NOT_READER_MODE` if the client was constructed without a `ClientQueryServiceConf`, `CL_ERR_QUERY_TIMED_OUT` if the query did not complete in time, or another error code on failure.
- Returns `CL_ERR_QUERY_SERVICE_UNAVAILABLE` (`-32`) if the reader query service failed to bind or start during `Connect()`.
- One `replay_ms` budget (180 s by default) covers the whole call: admission, lookup, the request and the player's answer. Each RPC within it is capped at `attempt_ms`. When the budget runs out the call returns `CL_ERR_QUERY_TIMED_OUT`, and nothing is written to `event_series` after that; if it ran out before the query was admitted it can return `CL_ERR_DEADLINE_EXCEEDED`. At most two replays run at a time per process; a third returns `CL_ERR_RPC_CAPACITY`.
- Returns `CL_ERR_RPC_CAPACITY` (`-24`) at once when ChronoPlayer is at capacity: it runs at most two queries at a time, for all its clients. The query was not run and nothing is written to `event_series`; retry after a short delay. In 3.8.0, the player did not answer such a query, and the call returned `CL_ERR_QUERY_TIMED_OUT` after `replay_ms`.
- Returns `CL_ERR_PARTIAL_RESULT` (`-18`) when ChronoPlayer answered but knows the series is short: a keeper of the story was not fetched, or did not answer, within the player's fetch deadline (its `attempt_ms`, 5 s, for all the story's keepers, fetched two at a time), a keeper's answer hit its per-query event cap, or an archive file in the range could not be read. `event_series` holds the events it did gather; retry the range to pick up the rest.
- When every keeper answered and one of them reports no persisted watermark (`known_W` 0), the player reads the archive over the whole nonempty range. This overload still returns `CL_SUCCESS` unless a reply was truncated or the archive read failed. The events then include archived events a restarted keeper had already freed, which an earlier player could miss while still returning `CL_SUCCESS`. An empty range is not read. See [Range reads](../../user-guide/architecture/chronoplayer.md#range-reads).

```cpp
int Client::ReplayStory(std::string const& chronicle_name,
                        std::string const& story_name,
                        uint64_t start,
                        uint64_t end,
                        std::vector<Event>& event_series,
                        ReplayInfo& info);
```

Same call as the vector overload above, and fills `info` from the reply. The returned status is the status the vector overload returns for the same reply, and `info.status` equals it. No error code was added for this overload. The codes listed on the vector overload are the codes this one returns.

If the reader query service failed to bind or start during `Connect()`, this overload returns `CL_ERR_QUERY_SERVICE_UNAVAILABLE` (`-32`) and sets `info.status` to the same code.

`info.complete_through` is a time. Without a predicate, every event of `[start, complete_through)` that will ever be readable is in `event_series`: every event a keeper admitted and still holds, or that the archive has, and no keeper will admit another below it. A write with a new event identity below that time gets `CL_ERR_EVENT_TOO_LATE`. A durable retry gets `CL_SUCCESS` without storing a second event while the keeper's WAL still holds the event (synced and not yet released). See [WAL release](../../user-guide/architecture/keeper-wal.md#release). The value is clamped to `end`. It is 0 when the player can claim no bound. With the template it trails the keepers' clocks by about 5 to 16 seconds. The guarantee has the limits in [Limits of a range read](../../user-guide/architecture/chronoplayer.md#limits-of-a-range-read). A keeper's own claim, including a truncated reply and `frontier_state`, is [Sealed Frontier](../../user-guide/architecture/chronokeeper.md#sealed-frontier).

With keeper `live_tail_read` enabled, replay can also return events from open, unsealed keeper chunks.
Replay can miss an acknowledged event for up to about 1 s until the keeper's
next collection pass puts it in the open chunk, where replay can read it before
the chunk seals. Open events do not raise `complete_through`. `TailStory` remains
sealed-only. See [ReplayInfo](#replayinfo) and [Story Tail](#story-tail).

When the archive read fails, the player caps `complete_through` at the replay's start, so nothing in the range is claimed, and appends a `holding_back` entry for the archive. A start of 0 is run as 1, because no event has timestamp 0, and the cap is then 1.

`info.holding_back` lists each keeper whose bound holds `complete_through` where it is, with the reason. The keeper string is `ServiceId{protocol:ip:port:provider}`. It is empty for the archive and for no roster.

A status that comes back with no player reply leaves `complete_through` at 0 and `holding_back` empty, and `info.status` says why. That covers not reader mode (`CL_ERR_NOT_READER_MODE`), not connected and a failed submission (`CL_ERR_NO_PLAYERS`), reader admission (`CL_ERR_DEADLINE_EXCEEDED` or `CL_ERR_RPC_CAPACITY`), the story not acquired (`CL_ERR_NOT_ACQUIRED`), and a timeout (`CL_ERR_QUERY_TIMED_OUT`).

#### Replay with a predicate

```cpp
int Client::ReplayStory(std::string const& chronicle,
                        std::string const& story,
                        uint64_t start,
                        uint64_t end,
                        EventPredicate const& predicate,
                        std::vector<Event>& event_series);

int Client::ReplayStory(std::string const& chronicle,
                        std::string const& story,
                        uint64_t start,
                        uint64_t end,
                        EventPredicate const& predicate,
                        std::vector<Event>& event_series,
                        ReplayInfo& info);

int Client::ReplayStory(std::string const& chronicle,
                        std::string const& story,
                        uint64_t start,
                        uint64_t end,
                        EventPredicate const& predicate,
                        EventCallback callback);
```

Use an [`EventPredicate`](#eventpredicate) to return only matching events. The range and event
order stay the same. With a filter, `complete_through` means every matching event below that time
in the requested range is in the reply, subject to the [range read limits](../../user-guide/architecture/chronoplayer.md#limits-of-a-range-read).
An empty result means no match in the requested range only when the status is
`CL_SUCCESS` and `complete_through` has reached `end`. Use the overload that fills `ReplayInfo`.
`holding_back` says what kept `complete_through` below `end`. The list can also contain keepers
when the range is covered.

A filtered replay uses the same replay budget, 180 s by default. Split a long range into smaller
ranges or use a tail if it times out.

### `ReplayInfo`

```cpp
struct ReplayInfo
{
    int status = CL_ERR_UNKNOWN;
    uint64_t complete_through = 0;
    std::vector<HoldingBack> holding_back;
};
```

Defined in `chronolog_client.h`. It is filled by the `ReplayStory` overloads that take a `ReplayInfo&`
and by [`FindLinksTo`](#findlinksto).

### `HoldingBack`

```cpp
struct HoldingBack
{
    std::string keeper;
    HoldingBackReason reason = HoldingBackReason::NONE;
};
```

Defined in `HoldingBack.h`, which `chronolog_client.h` includes. `reason` is one byte on the wire. 0 is not a reason, so a default-constructed entry names none.

| `HoldingBackReason` | Value | Meaning |
|---|---:|---|
| `NONE` | 0 | No reason. Not sent for a keeper that is holding the bound. |
| `NO_ANSWER` | 1 | The keeper did not answer, the player never fetched it, or it answered with no frontier state. Its bound is 0. |
| `MODE_OFF` | 2 | The keeper's `ingest_window_mode` is `off`. It makes no claim. Its bound is 0. |
| `RESTART_GATE` | 3 | The keeper has not passed its restart gate. It makes no claim yet. Its bound is 0. |
| `NO_ROSTER` | 4 | The player knows no keeper for the story. `keeper` is empty. The bound is 0. |
| `ARCHIVE_UNREADABLE` | 5 | The archive read failed. `keeper` is empty. `complete_through` is capped at the replay's start. |
| `CLAIM` | 6 | The keeper's sealed frontier (`final_below`) is the lowest bound, a claim of 0 included. |
| `TRUNCATED` | 7 | The reply was cut at the fetch's event limit, so the bound is the last event served, or the fetch's start when it served none. |

`holdingBackReasonName` returns those names in logs (`no_answer`, `mode_off`, `restart_gate`, `no_roster`, `archive_unreadable`, `claim`, `truncated`), and `unknown` for a value outside the enum.

```cpp
using EventCallback = std::function<void(Event const&)>;

int Client::ReplayStory(std::string const& chronicle_name,
                        std::string const& story_name,
                        uint64_t start,
                        uint64_t end,
                        EventCallback callback);
```

Streaming overload: invoke `callback` once per event in `[start, end)`, with no client-side `std::vector<Event>` materialization.

- The callback runs on the query service receive thread; the caller is responsible for any locking it needs. No new callback starts once the budget has run out; one already running must finish before the call returns.
- The callback must not throw. If it does, the exception is caught and logged, that event is skipped, and the remaining events in the response are still delivered.
- Scope note: this overload removes the client-side vector materialization, but the wire-level response is unchanged — the Player still ships one `PlaybackQueryResponse` per query and events are fully deserialized into a server-supplied buffer before the callback loop runs. Player-side chunked delivery is tracked as a follow-up.
- Returns the same error codes as the vector overload. This overload does not fill a `ReplayInfo`. The reply on the wire still carries `complete_through` and `holding_back`; this call discards them.

### Story Tail

A tail is a read of one story that can be repeated from where it stopped. Each call returns the
events after a resume position and within the delivery bound, each once, in event order, and the
position to resume from. The delivery bound is the lower, in event order, of the story bound and,
when the call read the archive, the time where the archive read stopped. It is either a time, and
the call returns the events below it, or, when a keeper's reply was cut at `max_events` and that
keeper sets the story bound, the last event that keeper served, and the call returns the events up
to and including it. A time with no identity orders before every event at that time, so an archive
stop at the bound event's time lowers the bound below every event at that time. For example, with a
story bound at the event (40, client 2, index 0), an archive stop at 40 returns no event at time 40,
and a stop at 41 leaves the bound at that event. Repeating the call from that position never misses or repeats an event,
within the limits in [Limits of a tail](../../user-guide/architecture/chronoplayer.md#limits-of-a-tail).
The terms are on [Ingest Window Terms](../../user-guide/architecture/ingest-window-terms.md#tail).
How the player answers is [Tail reads](../../user-guide/architecture/chronoplayer.md#tail-reads).
`StoryHandle::playback` is not a tail; see [`StoryHandle` Class](#storyhandle-class).

#### `TailPosition`

```cpp
struct TailPosition
{
    chrono_time time = 0;
    bool has_id = false;
    ClientId client_id = 0;   // only meaningful when has_id is set
    chrono_index index = 0;   // only meaningful when has_id is set

    static TailPosition FromStart();
    static TailPosition FromTime(chrono_time event_time);
    static TailPosition After(Event const& event);
};
```

Defined in `TailPosition.h`, which `chronolog_client.h` includes. Event order is timestamp, then
client id, then event index, the order a replay returns.

- `FromStart()` is time 0 with no identity: the tail starts at the story's first event.
- `FromTime(t)` is time `t` with no identity. A time with no identity orders before every event at
  that time, so the tail starts with the first event at or after `t`.
- `After(event)` is that event's identity. The tail starts with the next event in event order, also
  when several events share the event's timestamp.

`==` and `!=` compare positions in event order. A position with no identity ignores `client_id` and
`index`. To save a position, store its four fields; to restore it, set them.

#### `TailStory`

```cpp
int Client::TailStory(std::string const& chronicle,
                      std::string const& story,
                      TailPosition const& after,
                      std::size_t max_events,
                      std::vector<Event>& event_series,
                      TailInfo& info);
```

Returns the events of the story after `after` and within the delivery bound, in event order, at
most `max_events`, and fills `info`. When the call consumes a reply, `event_series` is replaced by
its events (none for a status other than `CL_SUCCESS`), not appended to. A return without consuming
a reply leaves `event_series` as it was, so clear it before the call if you reuse it. A reply that
arrives after the call's deadline is not consumed: the call returns `CL_ERR_QUERY_TIMED_OUT` and the
vector keeps its earlier contents. `StoryTail::next` clears its
vector on entry.

- Reader mode, with the same admission, budget and capacity as `ReplayStory`: one `replay_ms` budget
  (180 s by default), and at most two replay or tail queries at a time per process.
- The story must be acquired by this client with `AcquireStory`. Otherwise the call returns
  `CL_ERR_NOT_ACQUIRED` and sends no request. `AcquireStory` creates a story that does not exist and
  returns `CL_ERR_NOT_EXIST` only when the chronicle does not exist, so a misspelled story name gives
  an empty tail, not an error. The player never answers `CL_ERR_NOT_EXIST` to a tail.
- `max_events` 0 returns `CL_ERR_INVALID_ARG` and sends no request. A value above 2^32-1 is sent as
  2^32-1. The player clamps the limit to [1, 262144]. A reply can still hold no events, for example
for a story with no events yet, or a stall.
- On a reply, the call returns the reply's status: `CL_SUCCESS`, or `CL_ERR_FRONTIER_UNAVAILABLE`
  (-31) when a keeper of the story answers the player's fetch with `ingest_window_mode` `off` and so
  reports no frontier. A keeper in `off` mode that does not answer in time is `NO_ANSWER`, and the
  call can then be a successful stall. With
  -31 there are no events, `info.next` is `after`, `info.frontier` is 0 and `holding_back` lists the
  keeper with `MODE_OFF`. A tail reply is never `CL_ERR_PARTIAL_RESULT`: a keeper that did not answer,
  a keeper reply cut at `max_events` or an archive read that failed shows in `next` and
  `holding_back` instead.
- A stall is a reply whose delivery bound is at or before `after`. It returns `CL_SUCCESS`, no
  events, `info.next` equal to `after`, and a non-empty `holding_back` naming what holds the bound.
  A reply with no events is not always a stall: from `FromTime(10)` with a delivery bound of
  `FromTime(100)` and no events between, the reply is empty and `info.next` is `FromTime(100)`.
- When the call returns without consuming a reply, `info.status` is the returned status, `info.next` stays `after`,
  `info.frontier` is 0 and `info.holding_back` is empty. The statuses are those of `ReplayStory`
  with `ReplayInfo`: `CL_ERR_NOT_READER_MODE`, `CL_ERR_NO_PLAYERS` (not connected, or a failed
  submission), `CL_ERR_DEADLINE_EXCEEDED` or `CL_ERR_RPC_CAPACITY` (reader admission, or a player at capacity
  that did not run the query),
  `CL_ERR_NOT_ACQUIRED`, `CL_ERR_QUERY_TIMED_OUT` and `CL_ERR_QUERY_SERVICE_UNAVAILABLE`.

The overload with an [`EventPredicate`](#eventpredicate) takes the filter before the output
arguments.

```cpp
int Client::TailStory(std::string const& chronicle,
                      std::string const& story,
                      TailPosition const& after,
                      std::size_t max_events,
                      EventPredicate const& predicate,
                      std::vector<Event>& event_series,
                      TailInfo& info);
```

`max_events` counts matches. The filter does not change how far the keepers have sealed the story.
If a keeper has more than `max_events` matches, the reply can end at the last match it sent.
An empty page can have `info.next` ahead of `after` when the part just read had no matches. Continue
from `info.next` even when no events came back. If the position stays the same, check
`info.holding_back` and wait before polling again.

#### `TailInfo`

```cpp
struct TailInfo
{
    int status = CL_ERR_UNKNOWN;
    TailPosition next{};
    uint64_t frontier = 0;
    std::vector<HoldingBack> holding_back;
};
```

Defined in `chronolog_client.h`.

- `status` equals the returned status.
- `next` is where the next call resumes. It is never before `after`.
  - When the delivery bound is at or before `after` (a stall, for example `after` at
    `FromTime(100)` with a delivery bound of 80), the reply has no events and `next` is `after`.
  - When the cut at `max_events` left out an eligible event, `next` is the identity of the last
    event returned.
  - Otherwise, including when exactly `max_events` events were eligible, `next` is the delivery
    bound: a time with no identity, or a keeper's last served event when a truncated keeper reply
    set the bound. When a filtered scan reaches its scan limit, the time is the start of the next
    archive file.
- `frontier` is the time of the story bound: how far the story is complete now. An event at that
  time can be in the reply when a truncated keeper's last served event sets the bound.
- `StoryTail` retries a reply with no events at once only when `next` moved past `after` and
  `next.time < frontier`; otherwise it waits a poll interval. This is a polling rule for empty
  replies, not a test of whether another call can return events: with `max_events` 1 and two events
  at time 60 from one keeper, a reply can have `next.time == frontier == 60` and the next call still
  returns the second event. `next.time < frontier` alone is not the retry rule either: an archive
  read that failed leaves `next` at `after` with `frontier` at the keepers' bound, and calling again
  at once can hit the same failure.
- `holding_back` lists each keeper, or the archive, that holds the story bound where it is, with the
  reason, as for [`HoldingBack`](#holdingback). An archive read that failed adds an empty-keeper
  entry with `ARCHIVE_UNREADABLE`; the reply then has no events and `next` stays at `after`.

#### `StoryTail`

```cpp
#include <StoryTail.h>

StoryTail(Client& client,
          std::string chronicle,
          std::string story,
          TailPosition position = TailPosition::FromStart(),
          std::size_t max_events = 4096,
          std::chrono::milliseconds poll_interval = std::chrono::seconds(1),
          EventPredicate predicate = {});

int StoryTail::next(std::vector<Event>& events, std::chrono::milliseconds max_wait);
TailPosition StoryTail::position() const;
```

Polls `TailStory` for one story with the supplied predicate and keeps the resume position.
`StoryTail.h` is not included by
`chronolog_client.h`. A `StoryTail` keeps a pointer to the `Client`, which must outlive it. It is
neither copyable nor movable, and one `StoryTail` must not be used from two threads. A poll interval
below 1 ms is raised to 1 ms.

An empty `next()` with a filter does not mean the tail has caught up.
Continue calling `next()` to follow the story.

`next()` calls `TailStory` from `position()`:

- It returns `CL_SUCCESS` as soon as a call returns events, and `position()` moves to that reply's
  `next`. `events` then holds exactly this call's events; earlier contents are replaced. On any
  other return `events` is empty.
- With no events, it calls again at once only when the reply moved `next` past the position the call
  was made with and `next.time` is still below `frontier`. A stall (delivery bound at or before the
  position, so `next` is unchanged, including after an archive read that failed) and a reply that has caught up with the frontier wait one poll
  interval, then call again.
- `CL_ERR_RPC_CAPACITY` waits one poll interval and tries again.
- When `max_wait` runs out while `next()` is polling with no batch, it returns with no events, and
  the status depends on the last call: `CL_SUCCESS` after a reply with no events, with `position()` at that reply's `next`, and
  `CL_ERR_RPC_CAPACITY` when the last call found no free slot. `CL_ERR_RPC_CAPACITY` is transient:
  call `next()` again. The first call always runs, and a call already in flight can still return
  events after `max_wait` has run out: `next(events, std::chrono::milliseconds(0))` makes one call
  and returns its events if it has any. A zero or negative `max_wait` does not wait between calls.
- `max_wait` bounds the waits between calls, not the length of `next()`. `max_wait` is checked
  only between calls, and a call is not cancelled, so a call that starts just before `max_wait`
  runs out can take up to its own `replay_ms` budget (180 s by default) more.
- Any other error returns at once. The failed call does not move `position()`; it keeps what earlier
  replies with no events in the same `next()` advanced.

`position()` returns the position to save. Save it only after the events of a batch are handled and
their output is confirmed: a crash between handling and saving repeats that batch on the next run
and never skips one. If the output fails, do not save, so the next run repeats the batch.

```cpp
#include <chrono>
#include <cstdio>
#include <fstream>
#include <iostream>
#include <vector>

#include <chronolog_client.h>
#include <StoryTail.h>

// Follows my_chronicle/my_story from the position saved in tail.pos.
// client is connected in reader mode and has acquired the story.
int follow(chronolog::Client& client)
{
    chronolog::TailPosition position = chronolog::TailPosition::FromStart();
    if(std::ifstream in{"tail.pos"})
        in >> position.time >> position.has_id >> position.client_id >> position.index;

    chronolog::StoryTail tail(client, "my_chronicle", "my_story", position);
    std::vector<chronolog::Event> events;
    for(;;)
    {
        int ret = tail.next(events, std::chrono::seconds(5));
        if(ret == chronolog::CL_ERR_RPC_CAPACITY)
            continue;
        if(ret != chronolog::CL_SUCCESS)
        {
            std::cerr << chronolog::to_string_client(ret) << "\n";
            return 1;
        }
        for(auto const& event: events) std::cout << event.time() << " " << event.log_record() << "\n";
        if(!std::cout.flush())
            return 1; // the batch was not written: keep the saved position

        chronolog::TailPosition const p = tail.position();
        {
            std::ofstream out{"tail.pos.tmp"};
            out << p.time << " " << p.has_id << " " << p.client_id << " " << p.index << "\n";
            if(!out.flush())
                return 1;
        }
        if(std::rename("tail.pos.tmp", "tail.pos") != 0)
            return 1;
    }
}
```

---

### Task claims

A task claim is the right of one holder to do a named task until a set time. A program claims a task
before it starts expensive work: at most one request is told to start, and a later one is told who holds
the task or how it ended. The visor keeps the claims, so these calls need a connected client and no open
story, keeper, grapher or player. A writer-only client can use them. The types are in `TaskClaim.h`,
which `chronolog_client.h` includes.

```cpp
TaskClaimReply ClaimTask(TaskClaimRequest const& request);
TaskClaimReply ExtendTaskClaim(std::string const& chronicle, std::string const& task, uint64_t number,
                               uint64_t seconds, std::optional<std::string> const& note = std::nullopt);
TaskClaimReply FinishTaskClaim(std::string const& chronicle, std::string const& task, uint64_t number,
                               TaskClaimState outcome, std::optional<EventId> const& result = std::nullopt,
                               std::optional<std::string> const& note = std::nullopt);
TaskClaimReply ReleaseTaskClaim(std::string const& chronicle, std::string const& task, uint64_t number);
TaskClaimReply TakeOverTaskClaim(TaskClaimRequest const& request);
TaskClaimList ListTaskClaims(TaskClaimQuery const& query);
```

Start the work only on `CL_SUCCESS`. If a claim gets no answer, send it again with the request id of the
reply, for a limited time, and do not start without an answer. When a claim is refused, `claim` says why.

```cpp
chronolog::TaskClaimRequest request;
request.chronicle = "MyChronicle"; // must exist
request.task = "simulate/temperature_k=1350";
request.holder = "agent-a";
request.seconds = 600;

chronolog::TaskClaimReply reply = client.ClaimTask(request);
auto const give_up = std::chrono::steady_clock::now() + std::chrono::seconds(60);
while (reply.status == chronolog::CL_ERR_OUTCOME_UNCONFIRMED && std::chrono::steady_clock::now() < give_up) {
    std::this_thread::sleep_for(std::chrono::seconds(1));
    request.request_id = reply.request_id; // the same request, so at most one claim
    reply = client.ClaimTask(request);
}

if (reply.status == chronolog::CL_SUCCESS) {
    // Do the work, then report how it ended.
    client.FinishTaskClaim(request.chronicle, request.task, reply.claim->number,
                           chronolog::TaskClaimState::Done);
} else if (reply.claim) {
    std::cout << "not started: " << reply.claim->holder << ", " << chronolog::to_string(reply.claim->state)
              << ", claim " << reply.claim->number << "\n";
} else {
    std::cout << "not started: " << chronolog::to_string_client(reply.status) << "\n";
}
```

#### What a task claim is

| Field of `TaskClaim` | Meaning |
|-------|---------|
| `chronicle`, `task` | The task. A name is 1 to 1,024 bytes of UTF-8, compared byte for byte; `/` and `.` are allowed |
| `holder` | 1 to 256 bytes of text given by the client. It is not checked |
| `note` | 0 to 256 bytes, such as a scheduler's job id |
| `request_id` | 1 to 64 bytes: the id of the request that created the claim |
| `number` | From one counter for the whole catalog, never reused. A later claim has a higher number |
| `claimed_at`, `until` | Nanoseconds since the epoch on the visor's clock |
| `state` | `TaskClaimState::Held`, `Done`, `Failed`, `Released`, `Replaced` or `Expired` |
| `result` | Optional `EventId` of the record that shows the result or the failure |

A held claim whose `until` has passed is reported as `Expired`. All texts must be valid UTF-8. A value
outside its limits is refused with `CL_ERR_INVALID_ARG` and is never shortened.

A `TaskClaimReply` has `status`, `now` (the visor's clock), `request_id`, `claim` (the current claim of
the task, if there is one), `previous` (the claim before a new one, also filled when a repeated request gets its held claim again) and `own`, which is set when a claim
was refused because the same holder already has the task. `left()` is the number of nanoseconds a held
claim had left when the visor read its clock (`now`), or 0. The answer takes time to arrive, so count
`left()` from a time you took before the call.

#### Claim

A `TaskClaimRequest` has `chronicle`, `task`, `holder`, `seconds`, `note`, `request_id` and `after`.
`seconds` runs from 1 to the visor's
[`task_claim_max_secs`](../../user-guide/configuration/server-configuration.md). `CL_SUCCESS` means only
one thing: you hold the task, start now.

| Current claim of the task | Answer |
|---------------------------|--------|
| any, when a new claim would be made and an earlier claim of the task used this request id | `CL_ERR_TASK_CLAIM_LOST` |
| none, `Released` or `Expired` | `CL_SUCCESS`, new claim |
| `Held`, same request id | `CL_SUCCESS`, the same claim |
| `Held`, any other request | `CL_ERR_TASK_CLAIM_HELD` |
| `Done`, `after` is its number | `CL_SUCCESS`, new claim |
| `Done`, otherwise | `CL_ERR_TASK_DONE` |
| `Failed`, `after` is its number | `CL_SUCCESS`, new claim |
| `Failed`, otherwise | `CL_ERR_TASK_FAILED_BEFORE` |

If `request_id` is empty, the client makes a random one and returns it in the reply, also when the call
failed. When the outcome is unconfirmed, repeat the call with that id. **Every new claim needs a new
request id**, so that a late copy of a request cannot create a claim that nobody holds.

An answer can also arrive too late: the claim was made, but its time is over when the answer comes. A
claim, a takeover or an extension then returns `CL_ERR_OUTCOME_UNCONFIRMED` too, because someone else may
have the task by now.

Repeat an unconfirmed claim or takeover with the same request id, and look at `status` first:

- `CL_SUCCESS`: you hold the task.
- `CL_ERR_TASK_CLAIM_HELD`, `CL_ERR_TASK_DONE`, `CL_ERR_TASK_FAILED_BEFORE` or `CL_ERR_TASK_CLAIM_LOST`:
  `claim` is set, and the table below says what to do.
- `CL_ERR_OUTCOME_UNCONFIRMED`, `CL_ERR_DEADLINE_EXCEEDED`, `CL_ERR_RPC_CAPACITY`, `CL_ERR_NO_CONNECTION` or
  `CL_ERR_SHUTDOWN_INCOMPLETE`: your claim may exist, so do not start. Repeat with the same request id, up to
  a time limit of your own. Without a connection, call `Connect` first.
- `CL_ERR_NOT_EXIST`: there is no such chronicle or, for a takeover, no claim of the task to take over.
- `CL_ERR_DESTROY_PENDING`: the chronicle is being destroyed. Do not claim again, whatever `claim` says.
- Any other status: do not start.

| `claim->state` | What it means | Status of a claim | Status of a takeover |
|------|------|------|------|
| `Held` | another request holds the task, possibly one of your own | `CL_ERR_TASK_CLAIM_HELD` | `CL_ERR_TASK_CLAIM_LOST` |
| `Done` | the task is finished | `CL_ERR_TASK_DONE` | `CL_ERR_TASK_CLAIM_LOST` |
| `Failed` | the task has failed | `CL_ERR_TASK_FAILED_BEFORE` | `CL_ERR_TASK_CLAIM_LOST` |
| `Expired`, `Released` | nobody holds the task, and your claim, if it was made, is over | `CL_ERR_TASK_CLAIM_LOST` | `CL_ERR_TASK_CLAIM_LOST` |

Only in the last case claim again, with a new request id, and with more `seconds` if the answers are slow.

An extension has no request id. Repeat it with the same number, and with more `seconds` if the answers are
slow. If the claim is no longer the current one, or has been released or finished, the repeat returns the
code given in the next section.

#### Extend, finish and release

These act on the current claim, named by its number. A number that was replaced returns
`CL_ERR_TASK_CLAIM_LOST`, an unknown one `CL_ERR_NOT_EXIST`. All three still work after the time is
over, as long as nobody has claimed the task since.

- `ExtendTaskClaim` sets `until` to the visor's time plus `seconds`, but never earlier than it was.
  A missing `note` keeps the old note, an empty one clears it.
- `FinishTaskClaim` records `Done` or `Failed` with an optional result and note. A missing `note` keeps the
  old note, an empty one clears it. It can be repeated, and then replaces outcome and result.
- `ReleaseTaskClaim` gives the task up without an outcome.

| Call on the current claim | `Held` or `Expired` | `Done` | `Failed` | `Released` |
|------|------|------|------|------|
| extend | `CL_SUCCESS` | `CL_ERR_TASK_DONE` | `CL_ERR_TASK_FAILED_BEFORE` | `CL_ERR_TASK_CLAIM_LOST` |
| finish | `CL_SUCCESS` | `CL_SUCCESS` | `CL_SUCCESS` | `CL_ERR_TASK_CLAIM_LOST` |
| release | `CL_SUCCESS` | `CL_ERR_TASK_DONE` | `CL_ERR_TASK_FAILED_BEFORE` | `CL_SUCCESS` |

#### Take over

`TakeOverTaskClaim` gives a new claim whatever the state of the current one, if `after` is its number;
otherwise it returns `CL_ERR_TASK_CLAIM_LOST`, or `CL_ERR_NOT_EXIST` for a task that was never claimed. To
repeat an unanswered takeover, send the same request: the request id of the current held claim is checked
before `after`, so the repeat gets that claim again. Of two takeovers at once, one wins. The old holder finds
out at its next call. **A claim does not stop the work of a holder that lost it**: the program that holds
a claim must stop itself.

#### List

`ListTaskClaims` returns the current claim of each task of a chronicle, in byte order of the task names.
A `TaskClaimQuery` has `chronicle`, `prefix` (matched as plain bytes), `states` (empty for all), `after`
(the task name to continue after), `limit` (default 100, at most 1,000) and `exact`. With `exact`,
`prefix` is a whole task name and the list holds the claims of that task, newest first: every one if
`states` is empty, otherwise those in one of the states. The reply has
`status`, `now`, `claims` and `more`, which is true when there are more claims than `limit`. Without
`exact`, continue with `after` set to the last task name of the page. A list with `exact` has no next page:
`after` is refused with `CL_ERR_INVALID_ARG`, and `more` means that the oldest claims of the task are
missing from the list.

A filter for a state that few tasks are in reads all tasks of the chronicle and holds the catalog
meanwhile, about 0.15 s at 100,000 tasks, so other catalog calls wait that long.

#### What the visor keeps

The claims are in the visor's catalog and survive a visor restart. Times are the visor's clock. A claim
is not tied to a client connection: `Disconnect` does not release it, and any client that knows its
number can act on it. A visor that starts with a new catalog has forgotten every claim, including
finished and failed ones. There is no access control on task claims.

### Task helper

`TaskClaims` in `TaskClaims.h` puts the rules for starting, confirming and finishing a task on top of the
[task claim calls](#task-claims). It repeats a request that got no answer, writes an outcome record when a
task ends, and looks for such a record before it says "start". `makeTaskName` in `TaskName.h` builds task
names. [Dividing work between agents](../../user-guide/dividing-work.md) explains when to use them and what
their limits are.

```cpp
class TaskClaims {
public:
    TaskClaims(Client&, std::string chronicle, TaskClaimsTiming = {});
    TaskResult start(StartTask const&);
    TaskResult confirm(std::string const& task, uint64_t number, uint64_t seconds, uint64_t valid_until);
    TaskResult finish(FinishTask const&);
};

int makeTaskName(TaskNameInput const& input, std::string& name,
                 std::vector<RoundedParameter>* rounded = nullptr, std::string* why = nullptr);
std::string taskNumber(double value); // shortest text that reads back as the same double
```

```cpp title="claim_example.cpp"
#include <chronolog_client.h>
#include <ClientConfiguration.h>
#include <TaskClaims.h>
#include <TaskName.h>

#include <iostream>

int main(int argc, char** argv)
{
    chronolog::ClientConfiguration config;
    if(argc < 2 || !config.load_from_file(argv[1]))
        return 1;
    // start reads earlier outcomes, so the client needs the query service too.
    chronolog::Client client(config.PORTAL_CONF, config.QUERY_CONF);
    if(client.Connect() != chronolog::CL_SUCCESS)
        return 1;

    std::string task, why;
    if(chronolog::makeTaskName({"melt", {{"temperature_k", "1348"}}, {{"temperature_k", "5"}}}, task, nullptr, &why) !=
       chronolog::CL_SUCCESS)
    {
        std::cerr << why << "\n";
        return 1;
    }
    // task is "melt/temperature_k=1350"

    chronolog::TaskClaims claims(client, "MeltingPoint"); // the chronicle must exist
    chronolog::StartTask request;
    request.task = task;
    request.holder = "agent-a";
    request.seconds = 600;
    auto const started = claims.start(request);
    if(started.answer == chronolog::TaskAnswer::Start)
    {
        // Do the work here, then say how it ended.
        chronolog::FinishTask outcome;
        outcome.task = task;
        outcome.number = started.claim->number;
        outcome.text = "melted after 40 ps";
        auto const finished = claims.finish(outcome);
        std::cout << "finished: " << (finished.answer == chronolog::TaskAnswer::Done) << "\n";
    }
    else
    {
        std::cout << "not started: " << started.reason << "\n";
    }
    client.Disconnect();
}
```

#### Answers

`TaskResult` has `answer`, `status` (the code that fits the answer), `task`, `request_id`, `reason` (a sentence),
`now`, `claim`, `previous`, `outcome_record` (the `EventId` of the record that `finish` wrote or `start`
found) and `record_missing`. `status` is not always the code of the last call: a `start` that finds an earlier
outcome gives `CL_ERR_TASK_DONE` or `CL_ERR_TASK_FAILED_BEFORE`, also when it has just saved that outcome.

| `TaskAnswer` | From | Meaning |
|---|---|---|
| `Start` | `start`, `confirm` | You hold the task. Start the work |
| `StartUnconfirmed` | `confirm` | The visor did not answer, but more than 30 s are left until `valid_until`. Start the work |
| `AlreadyYours` | `start` | A claim of the same holder is running. Check whether the work is running |
| `Held` | `start` | Another holder has the task |
| `Done`, `FailedBefore` | `start` | The task has ended before. `claim->result` names the result. If `start` found the outcome in a record, `outcome_record` names that record; if the visor did not confirm saving it on the new claim, `reason` says so, and `claim` is the new claim as it was before, held and without a `result`. Someone else may have the task by now |
| `Done`, `FailedBefore` | `finish` | The claim is finished with this outcome |
| `Lost` | `confirm`, `finish` | The number is not the current claim, or `confirm` found that the task has ended |
| `Unknown` | all | Nobody could tell. Do not start |
| `Refused` | all | Wrong input, a missing chronicle, or another error that asking again does not change |

#### Start

`StartTask` has `task`, `holder`, `seconds` (default 600), `note`, `request_id`, `after` and `look_up`
(default true).

- Without an answer, `start` repeats the request with the same request id for `ask_for` (60 s).
- After a new claim it reads the story `task.outcomes` for an earlier outcome of the task. If there is one,
  it finishes the new claim with that outcome and answers `Done` or `FailedBefore`. Of several records the
  one with the highest claim number counts, and of those with the same number the newest.
- The read must be complete to 60 s before the claim. If the previous claim ran out of time, the read must
  also be complete to the end of that claim. If the previous claim was released, the read must be complete to
  the `until` of that claim or to the start of the new one, whichever is earlier. So a `start` that follows such
  a claim within a few seconds typically takes 9 to 12 s with the shipped settings.
- `start` waits for a complete read for `look_up_for` (30 s), but not longer than the claim lasts, so do not claim
  for less than 30 s. If the read cannot be completed, it releases the claim and answers `Unknown`. A claim of a
  few seconds that is asked for again directly after that gets `Unknown` each time. A writer-only client always
  gets `Unknown`.
  The first read gets at most `read_for` (10 s). If it gets no answer, for example because the player is just
  starting, the next read gets the time that is left.
- With `look_up` false, or with `after` set, nothing is read.

If the lookup finds no outcome, `start` asks once more whether the claim is still held. If someone released the
claim or took the task over meanwhile, it answers `Unknown` with `CL_ERR_TASK_CLAIM_LOST`. Without an answer to
this question it answers `Start`, because ChronoVisor confirmed the claim and its time is not over. The claim can
still be lost between the answer and the start of the work; the holder finds out at its next call.

#### Confirm

`confirm` extends the claim. Call it at the start of a job that got its claim from another process, with
`valid_until` set to the `until` of the claim. If the visor does not answer, it asks for up to 30 s
(`confirm_first`) and then answers `StartUnconfirmed`, as long as more than 30 s are left until
`valid_until`. With less time left it asks for up to 5 minutes (`confirm_longest`) and then answers
`Unknown`.

A process whose first `Connect` got no answer cannot connect again, so it cannot confirm later either. Start
a new process, or use [`chronolog-claim`](../cli/chronolog-claim.md), which asks from short-lived processes.

#### Finish

`FinishTask` has `task`, `number`, `outcome` (`TaskClaimState::Done` or `Failed`), `result` (the `EventId`
of a record that shows the result, optional), `text` and `error_type`.

`finish` first writes the outcome record to `task.outcomes`, durable if the keeper has a WAL and accepted
otherwise, and then finishes the claim. The record has the kind `task.done` or `task.failed`, the holder as
its actor, the attributes `task.name`, `task.claim_number` and, for a failure, `error.type`, and a link of
type `result` if you gave one. Its content is `text`, or `done` or `failed` without one. The result of the
claim is the record you named, or else the outcome record.

While no keeper is registered, as directly after a restart of ChronoVisor, `finish` tries again for up to 15 s.
After a quick restart a keeper can need about 10 s to register again.
The durable write that follows has a budget of its own, the default of `LogEventOptions` (30 s), and can use
it up if the keeper does not answer. `record_missing` is set if no keeper confirmed the record. `finish` asks to
finish the claim all the same, so `record_missing` can come with any answer, also `Unknown` and `Lost`. If a keeper
got the record but its answer did not arrive, the record exists although `record_missing` is set. Without a record
the outcome is forgotten with the catalog. If the claim was lost, the record is still written and the answer is `Lost`.

A record that is written after the claim has ended, because the time ran out or the claim was released or taken
over, can be missed by a `start` that comes soon after. The task is then started again. Extend the claim in
time, or run the work under [`chronolog-claim run`](../cli/chronolog-claim.md#run), which stops it when somebody
else has the task.

#### Threads

Calls on one `TaskClaims` can run at the same time. The `Client` must live longer than the helper. The helper
acquires `task.outcomes` when it needs it and leaves it acquired. Do not release that story or disconnect
while `finish` runs. While `start` acquires it, `Disconnect` or `ReleaseStory` of that story can return
`CL_ERR_OUTCOME_UNCONFIRMED`: the client is then still connected, and the call should be repeated.

#### Task names

| Input of `makeTaskName` | Name |
|---|---|
| type `melt`, `temperature_k` = `1350.0` | `melt/temperature_k=1350` |
| type `melt`, `temperature_k` = `1348` with step `5` | `melt/temperature_k=1350` |
| type `melt`, `temperature_k` = `1350`, `seed` = `1` | `melt/seed=1,temperature_k=1350` |
| type `melt`, `file` = `a/b=c` | `melt/file=a%2Fb%3Dc` |

A value is a number if all of it has the form of a JSON number, so `007` stays text. `rounded` lists each
parameter whose value the step changed: its key, the value asked for and the value used. `1350` with step `5` is
not in it. For a bad input the call returns `CL_ERR_INVALID_ARG`, and `why` names the parameter.

## `StoryHandle` Class

`StoryHandle` is obtained from `Client::AcquireStory` and provides write access as well as low-latency on-demand reading of the last events in keeper memory (`playback`) for a story. It is owned by the `Client` and must not be deleted by the caller.

```cpp
uint64_t StoryHandle::log_event(std::string const& event_record);
```

- Append a new event with the log record `event_record`, within one `append_ms` budget (5 s by
  default).
- Returns the `uint64_t` timestamp assigned to the event by the client library once the keeper
  acknowledged it, and `0` otherwise: the keeper refused it (for example because its timestamp is
  outside the keeper's [ingest window](./error-codes.md#ingest-window-codes)), the budget ran out, no RPC slot was
  free, or the keeper did not answer in time. Up to 3.5.0 it returned the timestamp whatever the
  keeper answered.
- A `0` does not always mean the event is lost: an append that was sent and not answered may have
  been stored. Use `append_event` below to tell the cases apart.
- A keeper crash can lose an event that has only been acknowledged in memory. Use
  the overload below with `Durability::Durable` when the call must not return until the event is
  on the keeper's disk.
- The client reads Unix time in nanoseconds from `std::chrono::system_clock` and assigns strictly
  increasing timestamps within the client context, including after a backward clock step.

```cpp
enum class AppendOutcome { Acknowledged, NotSubmitted, Rejected, Unconfirmed };

struct AppendResult
{
    int status;           // CL_SUCCESS, or why the event was not acknowledged
    AppendOutcome outcome;
    uint64_t timestamp;   // the event's timestamp; kept with Unconfirmed
    uint32_t event_index; // the event's index within this client
};

AppendResult StoryHandle::append_event(std::string const& event_record);
```

- The same write as `log_event(event_record)`, returning why it was or was not acknowledged:
  - `Acknowledged`, `CL_SUCCESS`: the keeper holds the event in memory.
  - `Rejected`: the keeper answered with an error (`status`), and did not store the event. This
    includes `CL_ERR_EVENT_TOO_LATE` and `CL_ERR_EVENT_TOO_EARLY`
    (see [Ingest window codes](./error-codes.md#ingest-window-codes)), which are not retried.
  - `NotSubmitted`: nothing was sent. `status` is `CL_ERR_DEADLINE_EXCEEDED`,
    `CL_ERR_RPC_CAPACITY`, `CL_ERR_NOT_ACQUIRED`, `CL_ERR_CLOCK_UNAVAILABLE` or
    `CL_ERR_TIMESTAMP_EXHAUSTED`. It can also be `CL_ERR_NO_KEEPERS` if the story has no available keeper.
  - `Unconfirmed`, `CL_ERR_OUTCOME_UNCONFIRMED`: the append was sent and not answered in time; the
    keeper may have stored it. `timestamp` and `event_index` identify the event, so the caller can
    look for it later. Never send it again as if the keeper had refused it: a new call creates a
    second event.
- "Acknowledged" means accepted into the keeper's memory, not written to the archive or a disk.
- To write an event with a kind, actor, attributes or links, or to get an `AppendResult` for a
  durable write, use the [overload that takes `EventFields`](#event-fields).

```cpp
enum class Durability : uint8_t
{
    Accepted = 1, // in keeper memory; what log_event(record) gives
    Durable = 2   // fsync'd in the keeper's WAL
};

struct LogEventOptions
{
    Durability durability = Durability::Accepted;
    // durable writes only: deadline per RPC attempt, and how many attempts
    // to send before giving up; an attempt that gets no answer is retried
    uint32_t timeout_ms = 10000;
    uint32_t attempts = 3;
};

int StoryHandle::log_event(std::string const& event_record,
                           LogEventOptions const& options,
                           uint64_t& event_time);
```

Append a new event and return `CL_SUCCESS` once it has reached `options.durability`. On success
`event_time` receives the event's timestamp. It also receives it with `CL_ERR_DURABILITY_UNKNOWN`,
so the caller can check later whether the event was stored; on any other return the client
library's handle sets it to `0`. The default `StoryHandle` implementation, for subclasses, returns
`CL_ERR_DURABILITY_UNAVAILABLE` to Durable without touching `event_time`.

- **`Durability::Accepted`** (the default) takes the same path as `append_event(event_record)`,
  under the same `append_ms` budget, and returns its `status`. `CL_SUCCESS` means the keeper holds
  the event in memory; a keeper that is shutting down returns `CL_ERR_UNKNOWN` and stores nothing.
  There is no retry. Only `CL_SUCCESS` sets `event_time`; with `CL_ERR_OUTCOME_UNCONFIRMED` use
  `append_event` to keep the timestamp.
- **`Durability::Durable`** returns `CL_SUCCESS` only after the keeper wrote the event to its
  write-ahead log (WAL) and `fdatasync` returned. What that survives depends on where the WAL is:
  on a local disk, a keeper crash and a node reboot; on tmpfs, a keeper crash only; it never
  survives losing the disk. See [Keeper WAL](../../user-guide/architecture/keeper-wal.md). A keeper
  that cannot make the event durable answers with an error and does not store it, except in one
  case, when the keeper cannot erase a group whose write or `fdatasync` failed and answers
  `CL_ERR_DURABILITY_UNKNOWN`; see
  [Durability error codes](./error-codes.md#durability-error-codes). It never downgrades the write
  to Accepted.
- The default stays Accepted, so existing callers keep their cost: a durable write pays one RPC per event
  and waits for a sync. Concurrent durable writes to one keeper share a sync, but a single writer
  waits for one per event.
- The WAL is off by default on the keepers. A deployment must turn it on (`--wal` in the deploy
  scripts) before a durable write can succeed; with it off every durable write gets
  `CL_ERR_DURABILITY_UNAVAILABLE`.

**Budget and slot.** One budget of `attempts × timeout_ms` starts at the call and covers admission,
lookup, every attempt and the pauses between them. The whole write holds one of the client's two RPC
slots; with no slot free it returns `CL_ERR_RPC_CAPACITY` and sends nothing.

**Retries.** A durable write builds the event once and sends it to the keeper chosen by its
timestamp, with a deadline of `timeout_ms`. All attempts in that call use the selected keeper's endpoint. When an attempt gets no answer (a timeout or a transport
error), the client sends the identical event again, up to `attempts` times, with no backoff besides
the wait below. A timed-out attempt has already used its `timeout_ms`; one that failed sooner, such
as a forward to a dead keeper, waits until `timeout_ms` has passed, so a keeper restarted at the
same address can answer a later attempt. The retry budget is therefore `attempts × timeout_ms`, 30 s
with the defaults, and the call can block that long. Every attempt carries the same identity,
`(time, client id, index)`. The keeper answers a retry of an event it already holds with
`CL_SUCCESS` without storing it again, also after a crash and restart. This
deduplication lasts only while the keeper tracks the identity: until the event's chunk is confirmed
(written by the grapher, or extracted by a keeper that has no grapher), which with a grapher is
normally at least about a minute after the event's timestamp, so the default retry budget normally
finds it. After that the keeper checks a retry as a new write. With `ingest_window_mode` `reject` it
can get `CL_ERR_EVENT_TOO_LATE` although the event was stored, or, if its timestamp is still inside the
window (for example a future-stamped event that a keeper without a grapher confirmed when a stopped
story's pipeline retired), be stored again as a second copy. With `off` it is stored again. Copies
collapse on read as below.
A retry of an event the keeper never received also gets
`CL_ERR_EVENT_TOO_LATE` if the event's timestamp is below the keeper's admission floor.

**Storage is at-least-once; reads see each event once.** A retry that the keeper checks as a new
write can store a second copy, as described above. Copies with the same identity collapse in the
keeper's chunk, in `playback` and in `ReplayStory`, so a reader sees the event once. A crash can also
leave a second copy of some events in the HDF5 archive; reads drop it the same way.

**Return values for `Durability::Durable`:**

- `CL_SUCCESS` (`0`): the event is in the keeper's WAL and synced.
- `CL_ERR_INVALID_ARG` (`-2`): nothing was sent or nothing was stored. The client refuses an empty
  record, `attempts` or `timeout_ms` of 0, and a `durability` value other than the two above. Only
  the last check applies to Accepted writes, which ignore `attempts` and `timeout_ms`. The keeper refuses an
  event larger than its WAL record limit (256 MiB minus 36 bytes).
- `CL_ERR_NO_KEEPERS` (`-7`): the story has no keepers. Nothing was sent.
- `CL_ERR_RPC_CAPACITY` (`-24`): no RPC slot was free. Nothing was sent.
- `CL_ERR_EVENT_TOO_LATE` (`-14`), `CL_ERR_EVENT_TOO_EARLY` (`-15`): the keeper refused the event's
  timestamp. The client does not retry, and `log_event` does not turn either code into
  `CL_ERR_DURABILITY_UNKNOWN` (the [`append_event` overload](#appending-with-fields) does after an
  unanswered attempt). Accepted writes return them too. See [Ingest window codes](./error-codes.md#ingest-window-codes),
  including why either code on a retry does not prove that an earlier attempt stored nothing.
- `CL_ERR_DURABILITY_UNAVAILABLE` (`-19`), `CL_ERR_DURABILITY_FULL` (`-20`),
  `CL_ERR_DURABILITY_UNKNOWN` (`-21`): see [Durability error codes](./error-codes.md#durability-error-codes).

**Subclasses and ABI.** `log_event(record, options, event_time)` is a new virtual of `StoryHandle`.
Its default implementation sends Accepted through `log_event(record)` and answers
`CL_ERR_DURABILITY_UNAVAILABLE` to Durable, sending nothing. A subclass that overrides only one of
the two `log_event` overloads adds `using StoryHandle::log_event;` so it does not hide the other.
The new virtual changes the client library's ABI: code built against an earlier `libchronolog_client`
that calls `log_event`, including the plugins, needs a rebuild but no source change.
The durable write did not change `CLIENT_PROTOCOL_VERSION`. Release 3.8.0 uses protocol 7 for replay and tail. Release 3.11.0 uses protocol 9 for event fields and filtered reads, and Release 3.12.0 uses protocol 10 for task claims. See [Wire-protocol version](#wire-protocol-version). A durable write uses a new keeper RPC, which an older
keeper does not register. The client returns `CL_ERR_DURABILITY_UNAVAILABLE` for the resulting
`HG_NO_MATCH` only while that keeper has never answered a durable call from this client and still
answers a playback of no story; otherwise it counts as an unanswered attempt (see [Durability error codes](./error-codes.md#durability-error-codes)).

```cpp
chronolog::LogEventOptions options;
options.durability = chronolog::Durability::Durable;

uint64_t event_time = 0;
int ret = story->log_event("sensor reading 42", options, event_time);
if(ret == chronolog::CL_SUCCESS)
{
    // on the keeper's disk; event_time is its timestamp
}
else if(ret == chronolog::CL_ERR_DURABILITY_FULL)
{
    // nothing stored; back off and call log_event again
}
else if(ret == chronolog::CL_ERR_DURABILITY_UNKNOWN)
{
    // may be stored; calling log_event again creates a second event.
    // event_time is the event's timestamp: replay the story around it to
    // see whether the event is there
}
else
{
    // -19, -2, -7: nothing stored, retrying will not help.
    // -14, -15: refused by the keeper's ingest window; see Error Codes
    std::cerr << chronolog::to_string_client(ret) << "\n";
}
```

```cpp
int StoryHandle::playback(size_t n, std::vector<Event>& events);
```

- **On-Demand Playback**: Retrieve the most recent `n` events of this story directly from ChronoKeeper in-memory buffers (`KeeperChunkRetentionStore`), bypassing the ChronoPlayer/HDF5 archive path.
- **Not a tail**: `playback` returns the last `n` events in keeper memory, with no resume position and no completeness claim. Two calls can overlap or leave a gap between them. To read every event of a story once, in order, use [`TailStory` or `StoryTail`](#story-tail).
- **Two-Phase Scatter/Gather**: Scatters sequence queries across all assigned keepers, selects the global last-$n$, and fetches only winning payloads over the wire. The keepers are asked in waves of as many as the client has free RPC slots (two), so a story with more than two keepers is read two at a time. Both phases share one `tail_ms` budget (5 s by default).
- **Ordering**: Events in `events` are populated in ascending `EventSequence` order (`(chrono_time, clientId, index)`).
- **Writer-Mode Supported**: Works with clients instantiated with `ClientPortalServiceConf` only (no `ClientQueryServiceConf` needed).
- The story handle must still be acquired by this client. After `ReleaseStory` or `Disconnect`, use the handle a new `AcquireStory` returns before playback.
- **Return Values**:
  - `CL_SUCCESS` (`0`): Playback succeeded. If the keepers have fewer than `n` events visible to playback, returns all of those events.
  - `CL_ERR_NO_KEEPERS` (`-7`): No keepers are assigned to this story.
  - `CL_ERR_QUERY_TIMED_OUT` (`-12`): No keeper answered in the first phase before a timeout, or the overall deadline expired with no events to return.
  - `CL_ERR_RPC_CAPACITY` (`-24`): no RPC slot was free; nothing was sent.
  - `CL_ERR_PARTIAL_RESULT` (`-18`): The query could not read every keeper or fetch every selected event. `events` contains the events it retrieved.
  - `CL_ERR_NOT_ACQUIRED` (`-5`): This client's story is not acquired.
  - `CL_ERR_DEADLINE_EXCEEDED` (`-22`): The budget expired before the first wave ran.
  - `CL_ERR_UNKNOWN` (`-1`): An unexpected keeper or RPC error prevented playback.


---

## Event Fields

An event can carry four optional fields next to its record. They are stored with the event and
returned by `ReplayStory`, `TailStory` and `playback`. The types are declared in `EventFields.h`,
which `chronolog_client.h` includes.

```cpp
struct EventId
{
    std::string chronicle, story;
    uint64_t time = 0;
    ClientId client_id = 0;
    uint32_t index = 0;
};

struct EventLink
{
    std::string type;
    EventId target;
};

struct EventFields
{
    std::string kind, actor;
    std::map<std::string, std::string> attributes;
    std::vector<EventLink> links;
};
```

| Field | Meaning | Limit |
|-------|---------|-------|
| `kind` | What sort of event this is | 64 bytes; must not start with `chronolog.`, which is reserved |
| `actor` | Who the writer says it is. ChronoLog does not check it. | 256 bytes |
| `attributes` | Named text values | 64 entries; a key has 1 to 256 bytes |
| `links` | Typed references to other events | 16 links; a type has 1 to 64 bytes and must not start with `chronolog.` |

All fields are optional. All text must be valid UTF-8. A link target needs a chronicle name and a
story name (1 to 65535 bytes each) and a `time` other than 0. Nobody checks that the target exists.
The fields are stored as one encoded block of at most 65536 bytes (`kMaxFieldsBlockBytes`), which
holds the four fields and a few bytes of lengths for each of them.

### Appending with fields

```cpp
AppendResult StoryHandle::append_event(std::string const& record,
                                       EventFields const& fields,
                                       LogEventOptions const& options = {});
```

This serves Accepted and Durable writes, with the same deadlines and retry rules as
[`log_event`](#storyhandle-class). The result is the [`AppendResult`](#storyhandle-class) above.

| `outcome` | `status` | Meaning |
|-----------|----------|---------|
| `Acknowledged` | `CL_SUCCESS` | The event reached `options.durability`. |
| `Rejected` | the keeper's code | The keeper refused the event and did not store it. |
| `NotSubmitted` | why nothing was sent | Nothing was sent. |
| `Unconfirmed` | `CL_ERR_OUTCOME_UNCONFIRMED` (Accepted), `CL_ERR_DURABILITY_UNKNOWN` (Durable) | The event may be stored. |

`timestamp` and `event_index` identify the event once the client has given it a timestamp, also
when the write failed. A value in them does not mean the event is stored.

A durable write reports `Unconfirmed` when a keeper refuses it after an earlier attempt went
unanswered, because that attempt may have stored the event. This includes `CL_ERR_EVENT_TOO_LATE`
and `CL_ERR_EVENT_TOO_EARLY`.

The call returns `CL_ERR_INVALID_ARG` with `NotSubmitted`, and sends nothing, for an empty record
(with or without fields), a field that breaks a limit, a `durability` other than the two, or
`attempts` or `timeout_ms` of 0 on a durable write. The result does not say which rule was broken.
`checkEventFields` does:

```cpp
std::string why;
int status = chronolog::checkEventFields(fields, &why); // CL_SUCCESS or CL_ERR_INVALID_ARG
```

The keeper checks the fields again. It answers `CL_ERR_INVALID_ARG` to a block that breaks these
rules, and to an event that has fields but an empty record, and stores nothing. No value is ever
truncated.

### Linking to an event just written

The `EventId` of an event you wrote is the chronicle and story names, the result's `timestamp`,
this client's [`client_id()`](#connection) and the result's `event_index`:

```cpp
#include <chronolog_client.h>

#include <iostream>

// `client` is connected and `story` is its handle for chronicle "jobs", story "slurm".
void recordFailureAndRetry(chronolog::Client& client, chronolog::StoryHandle& story)
{
    chronolog::EventFields failure;
    failure.kind = "failure";
    failure.actor = "agent-a";
    failure.attributes = {{"error", "out_of_memory"}, {"fix", "--mem=64G"}};

    chronolog::AppendResult first = story.append_event("job 17 was killed", failure);
    if(first.outcome != chronolog::AppendOutcome::Acknowledged)
    {
        std::cerr << chronolog::to_string_client(first.status) << "\n";
        return;
    }

    chronolog::EventId failed{"jobs", "slurm", first.timestamp, client.client_id(), first.event_index};

    chronolog::EventFields retry;
    retry.kind = "submission";
    retry.links = {{"caused_by", failed}};

    chronolog::LogEventOptions options;
    options.durability = chronolog::Durability::Durable;
    chronolog::AppendResult second = story.append_event("job 18 submitted", retry, options);
    std::cerr << chronolog::to_string_client(second.status) << "\n";
}
```

To link to an event you read, take `time()`, `client_id()` and `index()` from the `Event`.

### Subclasses and ABI

The overload is a new virtual of `StoryHandle`, and `Event` has a new member, so code built against
an earlier `libchronolog_client` has to be rebuilt. The default implementation, for subclasses,
writes plain Accepted events through `append_event(record)` and answers `CL_ERR_INVALID_ARG` with
`NotSubmitted` to fields, to a Durable write and to an empty record. A subclass that overrides only
one `append_event` overload adds `using StoryHandle::append_event;` so it does not hide the other.

`&StoryHandle::append_event` now names two functions. Code that takes the address gives the type:

```cpp
chronolog::AppendResult (chronolog::StoryHandle::*append)(std::string const&) =
        &chronolog::StoryHandle::append_event;
```

---

## `EventPredicate`

Pass a predicate to [replay](#replay-with-a-predicate) or [tail](#tailstory). Every supplied condition
must hold. Empty vectors add no condition, so an empty predicate matches every event.

| Member | Type | Match rule |
|---|---|---|
| `kinds` | `std::vector<std::string>` | The event's kind matches any listed kind. |
| `actors` | `std::vector<std::string>` | The event's actor matches any listed actor. |
| `attributes` | `std::vector<EventPredicate::Attribute>` | Every `{key, value}` pair must match a stored attribute. |
| `links` | `std::vector<EventPredicate::LinkTerm>` | Every `{type, target}` term must match a stored link. An empty `type` or a `std::nullopt` target leaves that part open. Supply at least one part. When both are supplied, they must match the same link. |
| `event_ids` | `std::vector<EventSequence>` | Any listed `(time, client_id, index)` matches the event in the story being read. |

An event with a missing field cannot match a condition on that field. An event without fields can
still match an `event_ids` condition. See [Filtered read limits](../../user-guide/architecture/on-demand-tail-read.md#filtered-read-limits).

All predicate text must be valid UTF-8. Limits are in bytes.

- Kinds and link types, when supplied, take 1 to 64 bytes. The prefix `chronolog.` is reserved.
  Actors take 1 to 256 bytes.
- Attribute keys take 1 to 256 bytes. Attribute values may be empty.
- A link target is a full `EventId`. Its chronicle and story names take 1 to 65,535 bytes each.
  Its time must be nonzero, as must the time in each `event_ids` tuple.
- There may be at most 256 entries across the five vectors combined. Attribute keys and values,
  link types and link target names together may use at most 65,536 bytes.

The client returns `CL_ERR_INVALID_ARG` before sending a request for a predicate that breaks
these rules. The event vector stays unchanged and a replay callback is never called. ChronoPlayer also
rejects an invalid predicate with `CL_ERR_INVALID_ARG`. `predicate.validate(&why)` returns the
code and describes the broken rule in the string `why`.

### `FindLinksTo`

```cpp
int Client::FindLinksTo(std::string const& chronicle,
                        std::string const& story,
                        std::vector<EventId> const& targets,
                        std::string const& type,
                        uint64_t start,
                        uint64_t end,
                        std::vector<FoundLink>& found,
                        ReplayInfo& info);
```

Pass `"replaces"` to find records that directly replace any of the supplied `targets`. Both the original and replacement events remain readable.
Each `FoundLink` has `source` (the event carrying the link), `type` and `target`. The call reads the
acquired source story once, in the range `[start, end)`, and returns links in event and link order.
Target times can fall outside the range. With one distinct target the server filter checks both
type and target. With several, the server checks the type and the client selects the target links.
To look in more than one story, acquire and read each source story.

The call replaces `found` and fills `info` on every return. The checked-through time is
`info.complete_through`. A positive value covers source events from `start` up to that time,
exclusive, under the same conditions as [`ReplayInfo`](#replayinfo).
An empty result means no match in the requested range only when the status is
`CL_SUCCESS` and `complete_through` has reached `end`.
A value of 0 means nothing is claimed. `CL_ERR_PARTIAL_RESULT` can still carry links and a
coverage bound. Other errors leave `found` empty.

An empty or invalid link type or a target that breaks the [event field rules](#event-fields)
returns `CL_ERR_INVALID_ARG`. A valid type with an empty target list returns `CL_SUCCESS`,
no links and a checked-through time of 0 without reading.

## `Event` Class

`Event` is the smallest data unit in ChronoLog. Events are returned by `Client::ReplayStory`.

### Constructor

```cpp
Event::Event(chrono_time event_time = 0,
             ClientId    client_id  = 0,
             chrono_index index     = 0,
             std::string const& record = std::string(),
             std::string fields_block = {});
```

### Getters

```cpp
uint64_t           Event::time()       const; // event timestamp
ClientId const&    Event::client_id()  const; // originating client ID
uint32_t           Event::index()      const; // per-client sequence index
std::string const& Event::log_record() const; // the log record string
EventSequence      Event::sequence()   const; // {time, client_id, index}
EventFields        Event::fields()     const; // the event's fields
std::string const& Event::fields_block() const; // the fields as their encoded block
```

`fields()` decodes the block on each call, so keep the result if you read it more than once. A
plain event has an empty block and returns empty fields.

### Operators

```cpp
bool Event::operator==(Event const& other) const; // equal if time, client_id, and index match
bool Event::operator!=(Event const& other) const;
bool Event::operator< (Event const& other) const; // ordered by time, then client_id, then index
```

### Utilities

```cpp
std::string Event::to_string() const;
```

- Returns a string in the format: `{Event: <eventTime>:<clientId>:<eventIndex>:<logRecord>}`

---

## `ClientIdentity`

Helper for packing and unpacking the 64-bit `ClientId` surfaced on every `Event`.

```cpp
struct ClientIdentity
{
    uint32_t ip = 0;       // IPv4 address in host byte order (0 if undetermined)
    uint16_t port = 0;     // query service port for reader-mode clients; 0 for writer-only
    uint16_t instance = 0; // instance discriminator (pid & 0xFFFF)

    ClientId pack() const;
    static ClientIdentity unpack(ClientId id);
};
```

`ClientId` layout: bits `[63:32]` ip, bits `[31:16]` port, bits `[15:0]` instance. The high 48 bits identify the client's network endpoint so a downstream consumer reading back events can identify the producer; the low 16 bits disambiguate multiple writer-only processes running on the same host. For a reader-mode client the ip is the address its query service listens on, unless that is a loopback address. Otherwise, and for a writer-only client, it is this host's address on the route to the visor when the visor is on another host, and the address the host name resolves to when it is not.

---

## Error Codes

See [Error Codes](./error-codes.md) for the full list of `ClientErrorCode` values returned by the methods above.
