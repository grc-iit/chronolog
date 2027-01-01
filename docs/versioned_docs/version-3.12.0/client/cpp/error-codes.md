---
sidebar_position: 3
title: "Error Codes"
---

# Error Codes

Client API methods that report a status use an `int`, either directly or in their result. `chronolog::CL_SUCCESS` (0) means success. A negative status indicates an error, and a partial read can still return records. All codes are defined in the `chronolog` namespace.

```cpp
#include <client_errcode.h>
```

## Client Error Codes

| Code | Value | Description |
|------|------:|-------------|
| `CL_SUCCESS` | 0 | Operation completed successfully |
| `CL_ERR_UNKNOWN` | -1 | Generic/unexpected error |
| `CL_ERR_INVALID_ARG` | -2 | Invalid argument or parameter |
| `CL_ERR_NOT_EXIST` | -3 | Chronicle or Story does not exist |
| `CL_ERR_ACQUIRED` | -4 | A resource is acquired. For destroy, another client holds it |
| `CL_ERR_NOT_ACQUIRED` | -5 | Resource is not acquired and cannot be released |
| `CL_ERR_CHRONICLE_EXISTS` | -6 | Chronicle with that name already exists |
| `CL_ERR_NO_KEEPERS` | -7 | No ChronoKeeper nodes available |
| `CL_ERR_NO_CONNECTION` | -8 | No connection to ChronoVisor |
| `CL_ERR_NOT_AUTHORIZED` | -9 | Operation not authorized. The `authentication` configuration is parsed but does not enforce access control |
| `CL_ERR_NO_PLAYERS` | -10 | No ChronoPlayer nodes available |
| `CL_ERR_NOT_READER_MODE` | -11 | Historical replay and story tail require reader mode. In-memory playback works in writer mode |
| `CL_ERR_QUERY_TIMED_OUT` | -12 | Replay, tail or playback RPC timed out |
| `CL_ERR_PROTOCOL_VERSION_MISMATCH` | -13 | Client and server disagree on the wire-protocol version |
| `CL_ERR_EVENT_TOO_LATE` | -14 | The keeper refused the event: its timestamp is older than the keeper's admission floor (see [Ingest window codes](#ingest-window-codes)) |
| `CL_ERR_EVENT_TOO_EARLY` | -15 | The keeper refused the event: its timestamp is more than `ingest_early_bound_secs` ahead of the keeper's clock |
| `CL_ERR_PARTIAL_RESULT` | -18 | Query returned fewer records than it should: for playback, a keeper could not be read or selected events were no longer in memory; for a replay, a keeper missed its fetch deadline or hit its event cap, or an archive file could not be read. The records that came back are valid |
| `CL_ERR_DURABILITY_UNAVAILABLE` | -19 | Durable write: the keeper has no WAL, its WAL failed, it is shutting down, or it lacks the durable RPC. Nothing was stored |
| `CL_ERR_DURABILITY_FULL` | -20 | Durable write: the keeper's WAL file system is below its reserve, or the keeper holds more unconfirmed data than `durable_cap_mb`. Nothing was stored |
| `CL_ERR_DURABILITY_UNKNOWN` | -21 | Durable write: the event may be stored. `event_time` holds its timestamp (see [Durability error codes](#durability-error-codes)) |
| `CL_ERR_DEADLINE_EXCEEDED` | -22 | The local budget expired. A mutation or append returning this code was not sent. See [Deadline and capacity codes](#deadline-and-capacity-codes) |
| `CL_ERR_OUTCOME_UNCONFIRMED` | -23 | A dispatched operation has no confirmed outcome, or an earlier unconfirmed change blocks this request |
| `CL_ERR_RPC_CAPACITY` | -24 | Every RPC slot of the client is taken, or the client is closing; nothing was sent. For a replay or a tail, also that ChronoPlayer is at capacity and did not run the query |
| `CL_ERR_CLOCK_UNAVAILABLE` | -25 | The event time could not be read. Nothing was sent |
| `CL_ERR_TIMESTAMP_EXHAUSTED` | -26 | No timestamp larger than the client's last one can be assigned. Nothing was sent |
| `CL_ERR_SHUTDOWN_INCOMPLETE` | -27 | A stop ran out of its budget while work it owns was still running |
| `CL_ERR_NATIVE_RUNTIME_UNSUPPORTED` | -28 | `Connect`: Argobots or Margo was already initialized in this process, for example by an MPICH built with `+argobots`. Permanent for the process; nothing was sent |
| `CL_ERR_DESTROY_PENDING` | -30 | The name is blocked while a recording group still owes a destroy. Retry later. |
| `CL_ERR_FRONTIER_UNAVAILABLE` | -31 | A tail call: a keeper of the story answered that it runs `ingest_window_mode` `off` and reports no frontier, so the tail cannot say which events are complete. No events are returned and the position does not move. Retrying does not help until every keeper of the story runs `reject` (see [TailStory](./api.md#tailstory)) |
| `CL_ERR_QUERY_SERVICE_UNAVAILABLE` | -32 | `Connect`, `ReplayStory` or `TailStory`: the reader's query service could not bind or start. The log names the requested address and failing Margo call. The failure remains in this client context; correct the configuration and create a new client or process before retrying. Writer mode is unaffected. |
| `CL_ERR_TASK_CLAIM_HELD` | -33 | Claim: a [task claim](./api.md#task-claims) on the task is still running. It can be the same holder's; the reply then has `own` set |
| `CL_ERR_TASK_DONE` | -34 | The task is done. To do it again, claim it with `after` set to that claim's number |
| `CL_ERR_TASK_FAILED_BEFORE` | -35 | The task failed before. To try again, claim it with `after` set to that claim's number |
| `CL_ERR_TASK_CLAIM_LOST` | -36 | The claim number is not, or is no longer, the current task claim, or the request ID was used by an earlier claim of the task |

:::note Reserved range
Codes `-16`, `-17`, and `-29` are reserved.
:::

## Ingest window codes

In `reject` mode, a keeper admits only events inside its
[ingest window](../../user-guide/architecture/chronokeeper.md#ingest-window), and answers accepted and
durable writes alike (see also the [ingest window terms](../../user-guide/architecture/ingest-window-terms.md)):

| Code | Meaning | What to do |
|------|---------|------------|
| `CL_ERR_EVENT_TOO_LATE` (-14) | The event's timestamp is older than the keeper's admission floor, which never decreases and which each check raises to at least the keeper's clock minus `ingest_late_bound_secs` (5 s). The event was delayed on its way, the client's clock is behind the keeper's, or the floor is ahead of the keeper's clock after a backward clock step or a restored floor reservation. | This attempt stored nothing (see [durable retries](#durable-retries-and-the-window)). Writing the record again with a new call gives it a fresh timestamp. If every write gets -14, check the clocks. |
| `CL_ERR_EVENT_TOO_EARLY` (-15) | The event's timestamp is more than `ingest_early_bound_secs` (30 s) ahead of the keeper's clock. The client's clock is ahead of the keeper's. | This attempt stored nothing (see [durable retries](#durable-retries-and-the-window)). A new call is refused too while the client's clock is more than the early bound ahead: fix the clock. |

The client stops on either reply: it does not send the event again and does not give it a new
timestamp. The two bounds differ in what a later try could get:

- **Late.** The admission floor never decreases while the keeper runs, so a later try with the same timestamp
  at that keeper would be too late as well.
- **Early.** The same timestamp can become admissible as the keeper's clock advances: a timestamp of
  131 s is too early when the keeper's clock reads 100 s and admissible at 101 s. The client does not
  wait for that. The caller's next `log_event` call takes a fresh timestamp from the client's clock,
  which is refused again if that clock is still more than the early bound ahead. A clock that far
  ahead of the keeper's has to be fixed.

An accepted write is never retried, so for it either code means
nothing was stored. `append_event` returns the code with `AppendOutcome::Rejected` and the
refused event's timestamp and index. `log_event(record, options, event_time)` returns the code with
`event_time` 0. `log_event(record)` returns 0, as for any failure.

The [`append_event` overload with fields](./api.md#appending-with-fields) reports either code as
`Unconfirmed` with `CL_ERR_DURABILITY_UNKNOWN` when an earlier attempt of the same durable write
went unanswered.

### Durable retries and the window

For a durable write that was retried, either code means that the answered attempt stored nothing; an
earlier unanswered attempt may still be stored.

A durable write keeps its timestamp across its attempts. An attempt that the keeper checks against the
window gets -14 when that timestamp is below the keeper's admission floor, and the client then returns
-14, not `CL_ERR_DURABILITY_UNKNOWN`. The floor never decreases while the keeper runs. A restarted
keeper starts it at its clock minus the late bound (0 if the clock reads less) or, with the WAL on in
`reject` mode and a valid [floor reservation](../../user-guide/architecture/keeper-wal.md#floor-reservation),
at the higher of that and the reservation. The keeper answers a retry of an event its WAL holds, or one
whose first attempt is still in progress, with that attempt's result before it checks the window.

A -14 on a retry means nothing was stored **only while the keeper still holds an earlier attempt**.
The keeper forgets an event once its chunk is confirmed (archived by ChronoGrapher, or extracted by a
keeper that has no grapher). After that it checks a retry as a new write: the retry can get -14 although an earlier, unanswered
attempt stored the event, or, if the timestamp is still inside the window, be stored again as a second
copy, which reads drop. A future-stamped event is an example: a keeper without a grapher can confirm
it when a stopped story's pipeline retires, while its timestamp is still admissible. So the keeper
deduplicates retries only while it tracks the identity. A short budget of `attempts × timeout_ms` makes this unlikely. `event_time` is 0
with -14, so to find out, put an identifier of your own in the record and look for it in a replay.

A -15 on a retry does not rule out an earlier attempt either. One that has not reached the keeper yet
can arrive later, when the keeper's clock has come within the early bound of the timestamp, and then
be admitted and stored. `event_time` is 0 with -15 too.

## Durability error codes

Only `StoryHandle::log_event(record, options, event_time)` with `Durability::Durable` returns these
three codes, and so does a durable [`append_event` with fields](./api.md#appending-with-fields) (see
[the API reference](./api.md#storyhandle-class)). Each says whether the event can be stored, which
decides what the caller does next. `append_event` returns -21 as `Unconfirmed`, with the event's
`timestamp`, and also turns any other keeper refusal that follows an unanswered attempt into -21.

| Code | Was the event stored? | Cause | What to do |
|------|-----------------------|-------|------------|
| `CL_ERR_DURABILITY_UNAVAILABLE` (-19) | No | The keeper runs with the WAL off; its WAL hit a write or `fdatasync` error and stays failed until the keeper restarts; the keeper is shutting down; or the keeper is older than 3.4.0 and lacks the durable RPC. | Retrying will not help until an operator acts: turn the WAL on, restart the keeper whose WAL failed (its log has a critical line), wait until a keeper that is shutting down has been restarted, or upgrade the keepers. The client returns it at once, with no retry. If losing the event on a keeper crash is acceptable, write it with `Durability::Accepted`; the client never does that by itself. |
| `CL_ERR_DURABILITY_FULL` (-20) | No | The free space on the keeper's WAL file system is below the reserve (the larger of `reserve_min_bytes` and `reserve_percent` of the file system), or the keeper holds more than `durable_cap_mb` of chunks the grapher has not confirmed. Usually ChronoGrapher is behind or down, so the keeper can release nothing. | Retry later, with a backoff. The keeper samples its free space every 100 ms and admits durable writes again once the space is back above the reserve and the unconfirmed chunks are down to three quarters of `durable_cap_mb`. A chunk stops counting when the grapher confirms it, even while the tail index still holds it. |
| `CL_ERR_DURABILITY_UNKNOWN` (-21) | Maybe | No attempt got an answer within `timeout_ms`, after `attempts` attempts. Also returned when an earlier attempt went unanswered and a later one got -19, -20 or found no durable RPC, or an attempt could not be sent: the unanswered attempt may have reached a keeper that stored the event. And when the keeper answers -21 itself: its WAL failed while writing the event and could not erase the bytes it wrote, so they may be on disk. | The caller decides. A new `log_event` call creates a second event, with a new timestamp and index, so if both are stored a reader sees two events. To make that safe, put an identifier of your own in the record and drop repeats when reading. To find out whether the event was stored, use `event_time`; see below. |

A durable write that gets -19 or -20 was not ingested either: the event does not appear in
`playback` or in a replay. With -21 it may appear, once.

When a group's write or `fdatasync` fails, the keeper overwrites the group's bytes with zeros and
syncs them before it answers, so a keeper restarted on the same boot does not read the group back.
Every writer in the group then gets -19. When the keeper cannot erase the group, it answers -21,
because the records may be on disk. It cannot tell a write that failed before writing anything from
one that wrote part of the group, so a failed write whose erase also fails gets -21 as well. If the
keeper crashes after the failed write or sync, before the zeros are synced, the writers got no
answer at all and see -21. If a retry reaches the restarted keeper within the client's retry window
(3 attempts of 10 s by default), the keeper may have read the group back from the page cache, the
retry finds the event, and the writer sees `CL_SUCCESS`, although the group may not be on the disk.

### Checking whether a -21 event was stored

With -21, `event_time` is the event's timestamp, and with every other failure it is 0. The
timestamp is the first part of the event's identity. To check whether the event was stored, wait
until a restarted keeper has replayed its WAL, then replay the story over a short
range around `event_time` with `ReplayStory` and look for a record that matches yours. Put an
identifier of your own in the record to make the match certain. If a matching record is there,
the event was stored; do not write it again. If none is there after the keepers have recovered,
write it again with a new `log_event` call.

### Retries and shutdown

A keeper that is shutting down (SIGTERM) takes no new write once its shutdown starts, after it has
unregistered from the visor: it answers a durable write -19 and an accepted write `CL_ERR_UNKNOWN`
(-1), and stores nothing. Durable writes it had already queued are synced and answered as usual. If
an earlier attempt of the same write went unanswered, the writer sees -21 instead of -19, as with
any -19.

This lasts until the keeper stops answering RPCs, at the end of its shutdown, just before the
process exits. From then on a write is an unanswered attempt, as against a dead keeper: a durable
write waits, retries and returns -21, and an accepted write returns `CL_ERR_OUTCOME_UNCONFIRMED`
(-23) when its `append_ms` budget runs out. With one keeper and its WAL on, a keeper sent SIGTERM
answered -1 and -19 for the 81 s it took to stop, while it waited for the grapher to confirm
its durable events written.

The client reads "RPC not registered" from a keeper as "this keeper lacks the durable RPC" only
while that keeper has never answered a durable call from this client, and only if the keeper still
answers a playback of no story, an RPC every keeper since 3.1 defines. Over `ofi+sockets` a call to
a keeper that is down fails with the same error, but then the playback gets no answer either, so
the call is an unanswered attempt and is retried, as is every call after the keeper's first durable
answer. A call that fails at once is not retried at once: the client waits until the attempt's
`timeout_ms` has passed, so the attempts are `timeout_ms` apart and a keeper restarted at the same
address can answer. If it does not come back in time, the writer gets -21 with the event's
timestamp. A restarted keeper answers a retry of an event it recovered from its WAL; a retry of an
event it never stored gets [-14](#ingest-window-codes) if its timestamp is below the restarted
keeper's admission floor.

## Deadline and capacity codes

Since 3.6.0 every bounded RPC call has a budget from the client's [`RpcPolicy`](../../user-guide/configuration/network-and-rpc.md#rpc-deadlines) (`append_ms`, `control_ms`, `tail_ms`, `replay_ms`). What a caller does next depends on whether the request left the process:

| Code | Was the request sent? | What to do |
|------|-----------------------|------------|
| `CL_ERR_DEADLINE_EXCEEDED` (-22) | No for a mutation or append. A list request may have been sent. | Retrying is safe. The local budget ran out. |
| `CL_ERR_OUTCOME_UNCONFIRMED` (-23) | This request or an earlier one may have been sent. | The operation may have taken effect. An accepted write may be stored: use `append_event`, which returns the event's timestamp with this code, and check for the event as for a [-21](#checking-whether-a--21-event-was-stored). A metadata change may have taken effect; see [Unconfirmed metadata changes](#unconfirmed-metadata-changes). |
| `CL_ERR_RPC_CAPACITY` (-24) | No | Retry after a short backoff. The client has two RPC slots. A slot whose call got no answer stays taken until Mercury is done with it, so a server that stopped answering can hold both, and every later call returns -24 at once. A `Client` constructed while the previous last `Client` of the process is still closing gets -24 for its whole life. |
| `CL_ERR_RPC_CAPACITY` (-24) from `ReplayStory` or `TailStory`, player at capacity | Yes | The player refused the query without running it. Retry after a short delay. |
| `CL_ERR_CLOCK_UNAVAILABLE` (-25), `CL_ERR_TIMESTAMP_EXHAUSTED` (-26) | No | The client could not give the event a timestamp. Timestamps are strictly increasing per client, also across a clock step back; -26 means the last assigned timestamp is already the largest value. |
| `CL_ERR_NATIVE_RUNTIME_UNSUPPORTED` (-28) | No | ChronoLog must initialize the process's Argobots and Margo itself. Build MPI applications against an MPICH without Argobots (`~argobots`, as the shipped Spack environment does), and do not initialize Argobots or Margo before `Connect`. |

### Unconfirmed metadata changes

After a metadata change returns -23, the client refuses, also with -23, every later change that names the same story, or its chronicle, until the outcome is settled. Repeating the change could otherwise apply it twice. While the first call's work is still in flight, which can outlast its budget, the refusal comes back at once: retry after a short backoff.

- **`AcquireStory` or `ReleaseStory` returned -23.** Call it again. The client sends a repeated acquire, or a release, of the story to ChronoVisor, whose answer settles the outcome. ChronoVisor answers a repeated acquire by the client that already holds the story with the story's current keepers, so the call returns a handle. A release returns `CL_SUCCESS` once this client no longer holds the story, whether the earlier call took effect or not. After a release that returned -23, an acquire of that story stays refused until a release succeeds, because the client still holds the earlier handle. A call again that ends before it is sent, for example because its budget ran out while it waited, returns -22, -23 or -24 and leaves the outcome as it was.
- **`Disconnect`.** It is sent while the only unsettled changes are acquires and releases. ChronoVisor releases every story the client holds, and a confirmed `Disconnect` settles them all; destroying the last `Client` sends one the same way.
- **A create or destroy returned -23.** The name stays refused for the life of the process, and so do `Disconnect` and a replacement `Client`. Check with `ShowChronicles` or `ShowStories` whether the change took effect, then restart the process.

ChronoVisor itself settles a story whose start or stop it could not confirm on the next acquire or release of that story, by any client.

`log_event(record)` returns the event's timestamp, or 0 for any failure, so it cannot tell these cases apart. `append_event(record)` returns an `AppendResult` with the code (`status`), the `outcome` (`Acknowledged`, `NotSubmitted`, `Rejected` or `Unconfirmed`), and the `timestamp` and `event_index` it gave the event. With `Unconfirmed` the timestamp is kept, so the event can be looked up; never send an `Unconfirmed` event again as if the keeper had refused it. A keeper's own refusal comes back with `Rejected` and the keeper's code.

### Service registration

`CL_ERR_NOT_REGISTERED` (-113) is a reply to a daemon's stats request. The visor has no registration for that process, so the daemon registers again.

## Filtered reads

- `CL_ERR_INVALID_ARG` (-2) means the [predicate](./api.md#eventpredicate) breaks a value or size rule, or
  [`FindLinksTo`](./api.md#findlinksto) received an invalid link type or target.
- `CL_ERR_PARTIAL_RESULT` (-18) on replay or `FindLinksTo` can mean a keeper's reply hit its match cap
  or the keeper scan missed the fetch deadline.
- For replay and link lookup, an empty result means no match in the requested range only
  when the status is `CL_SUCCESS` and `complete_through` has reached `end`.
- [`TailStory`](./api.md#tailstory) reports a keeper fetch that missed its deadline as
  `NO_ANSWER` in `holding_back`. If no keeper reports `mode_off`, the stalled tail still returns
  `CL_SUCCESS`. It leaves the position where it was. Wait before retrying.

## Task claim codes

The [task claim calls](./api.md#task-claims) also return `CL_ERR_INVALID_ARG` (-2) for a value outside its
limits, `CL_ERR_NOT_EXIST` (-3) for a missing chronicle or an unknown claim number,
`CL_ERR_DESTROY_PENDING` (-30) for a claim or takeover in a chronicle that is being destroyed, and
`CL_ERR_SHUTDOWN_INCOMPLETE` (-27) from a visor that is shutting down.

A call that changes a claim and gets no answer returns `CL_ERR_OUTCOME_UNCONFIRMED` (-23). It may have
taken effect. A claim, takeover or extension returns it also when the answer arrives after the time of the
claim is over. For a claim or a takeover, repeat the same request with the `request_id` of the reply, and do
not start without `CL_SUCCESS`. Claim again with a new request id only when the repeat returns
`CL_ERR_TASK_CLAIM_LOST` (-36) and the state of `claim` is `Expired` or `Released`; the
[C++ API](./api.md#claim) lists every answer. Repeat an extension with the same number, and with more
`seconds` if the answers are slow. An unconfirmed call does not block later calls on the chronicle, unlike
an unconfirmed create or destroy.
`ListTaskClaims` returns `CL_ERR_DEADLINE_EXCEEDED` (-22) instead. A client has two slots for task claim
calls; with both taken, a call returns `CL_ERR_RPC_CAPACITY` (-24) and sends nothing.

## Error Handling

Use `to_string_client(int)` to get the error name as a string for logging:

```cpp
int ret = client.Connect();
if (ret != chronolog::CL_SUCCESS) {
    std::cerr << "Connect failed: " << chronolog::to_string_client(ret) << "\n";
    return 1;
}
```
