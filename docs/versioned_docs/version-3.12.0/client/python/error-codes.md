---
sidebar_position: 3
title: "Error Codes"
---

# Python Client Error Codes

`Client` methods return an integer status directly or as the first element of a tuple. Status `0` means success. A negative status indicates an error, and a partial read can still return records. The Python binding returns the same integer values as the underlying C++ `ClientErrorCode` enum.

## Error Code Table

| Code name | Value | Description |
|-----------|------:|-------------|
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
| `CL_ERR_EVENT_TOO_LATE` | -14 | The keeper refused the event: its timestamp is older than the keeper's admission floor |
| `CL_ERR_EVENT_TOO_EARLY` | -15 | The keeper refused the event: its timestamp is more than `ingest_early_bound_secs` ahead of the keeper's clock |
| `CL_ERR_PARTIAL_RESULT` | -18 | Query returned fewer records than it should: for playback, a keeper could not be read or selected events were no longer in memory; for a replay, a keeper missed its fetch deadline or hit its event cap, or an archive file could not be read. The records that came back are valid |
| `CL_ERR_DURABILITY_UNAVAILABLE` | -19 | Durable write: the keeper has no WAL, its WAL failed, it is shutting down, or it lacks the durable RPC. Nothing was stored |
| `CL_ERR_DURABILITY_FULL` | -20 | Durable write: the keeper's WAL file system is below its reserve, or the keeper holds more unconfirmed data than `durable_cap_mb`. Nothing was stored |
| `CL_ERR_DURABILITY_UNKNOWN` | -21 | Durable write: the event may be stored. `event_time` holds its timestamp |
| `CL_ERR_DEADLINE_EXCEEDED` | -22 | The local budget expired. A mutation or append returning this code was not sent |
| `CL_ERR_OUTCOME_UNCONFIRMED` | -23 | A dispatched operation has no confirmed outcome, or an earlier unconfirmed change blocks this request |
| `CL_ERR_RPC_CAPACITY` | -24 | Every RPC slot of the client is taken, or the client is closing; nothing was sent. For a replay or a tail, also that ChronoPlayer is at capacity and did not run the query |
| `CL_ERR_CLOCK_UNAVAILABLE` | -25 | The event time could not be read. Nothing was sent |
| `CL_ERR_TIMESTAMP_EXHAUSTED` | -26 | No timestamp larger than the client's last one can be assigned. Nothing was sent |
| `CL_ERR_SHUTDOWN_INCOMPLETE` | -27 | A stop ran out of its budget while work it owns was still running |
| `CL_ERR_NATIVE_RUNTIME_UNSUPPORTED` | -28 | `Connect`: Argobots or Margo was already initialized in this process. Permanent for the process; nothing was sent |
| `CL_ERR_DESTROY_PENDING` | -30 | The name is blocked while a recording group still owes a destroy. Retry later. |
| `CL_ERR_FRONTIER_UNAVAILABLE` | -31 | A tail call: a keeper of the story answered that it runs `ingest_window_mode` `off` and reports no frontier, so the tail cannot say which events are complete. No events are returned and the position does not move. Retrying does not help until every keeper of the story runs `reject` (see [TailStory](./api.md#clienttailstory)) |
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
[ingest window](../../user-guide/architecture/chronokeeper.md#ingest-window). Both accepted and durable
writes can get these codes. See also the
[ingest window terms](../../user-guide/architecture/ingest-window-terms.md).

| Value | Was the event stored? | What to do |
|------:|-----------------------|------------|
| -14 | Not by this attempt (see below for durable retries) | The timestamp is older than the keeper's admission floor: the event was delayed, the client's clock is behind, or the keeper's floor is ahead of its clock after a backward clock step or a restored floor reservation. A new `log_event` call gets a fresh timestamp. |
| -15 | Not by this attempt (see below for durable retries) | The timestamp is more than `ingest_early_bound_secs` ahead of the keeper's clock. The client does not retry. A new call takes a fresh timestamp, which is refused too while the client's clock is more than the early bound ahead: fix the clock. |

The client does not retry these codes and does not take a new timestamp.
`log_event(record, options)` returns `(status, 0)` with the code; the one-argument `log_event(record)`
returns 0.
`append_event` returns an `AppendResult` with the code, outcome `Rejected`, and the refused event's
`timestamp` and `event_index`. A durable `append_event` reports either code as `Unconfirmed` with
-21 when an earlier attempt of the same write went unanswered.

An accepted write is never retried, so for it either code means nothing was stored. For a durable write
that was retried, either code means that the answered attempt stored nothing; an earlier unanswered
attempt may still be stored. A durable retry gets `CL_SUCCESS` without storing a second event
while the keeper's WAL still holds the event (synced and not yet released).
See [WAL release](../../user-guide/architecture/keeper-wal.md#release). After the WAL releases the identity,
the keeper checks a retry as a new write. It can get -14 even if the earlier attempt stored the
event, or store a second copy if the timestamp is still inside the window.
With -15, an earlier attempt that reaches the keeper later can still be admitted and stored.
The [C++ page](../cpp/error-codes.md#ingest-window-codes) gives
the details.

## Durability error codes

Only `StoryHandle.log_event(log_string, options)` and [`StoryHandle.append_event`](./api.md#event-fields)
with `Durability.Durable` return these codes. `append_event` reports -21 as `Unconfirmed`, and also
turns any other keeper refusal that follows an unanswered attempt into -21.

| Value | Was the event stored? | What to do |
|------:|-----------------------|------------|
| -19 | No | Retrying will not help until an operator acts: the keeper runs with the WAL off, its WAL failed and needs a restart, the keeper is shutting down (wait until it has been restarted), or the keeper predates 3.4.0. Returned at once, with no retry. |
| -20 | No | Retry later, with a backoff: the WAL's file system is below its reserve or the keeper holds more than `durable_cap_mb` of chunks the grapher has not confirmed, usually because ChronoGrapher is behind or down. |
| -21 | Maybe | The caller decides. Every attempt went unanswered, or an unanswered attempt was followed by -19, -20 or a keeper without the RPC, or a later attempt could not be sent, or the keeper's WAL failed while writing the event and could not erase it. `event_time` is the event's timestamp: replay the story over a range that includes it, once the keepers have recovered, and look for your record. A new `log_event` call creates a second event with a new identity; put your own identifier in the record if repeats must be dropped. |

The [C++ error codes page](../cpp/error-codes.md#durability-error-codes) gives the causes in full.

## Deadline and capacity codes

Since 3.6.0 every bounded RPC call has a budget from the client's `RpcPolicy`. A mutation or append returning -22, local -24, -25 or -26 was not sent. A list request can return -22 after dispatch. ChronoPlayer can return -24 without running a replay or tail query. Retry after a short delay on -24. With -23, this request or an earlier one may have taken effect. After an `AcquireStory` or `ReleaseStory` with -23, call it again: ChronoVisor's answer settles it. Any other change to that story or chronicle returns -23 until then (see [Unconfirmed metadata changes](../cpp/error-codes.md#unconfirmed-metadata-changes)). An accepted `log_event` with -23 may have stored the event. The one-argument `log_event(record)` returns 0 for every failure; `log_event(record, options)` with `Durability.Accepted` returns `(status, event_time)` with the code. With -23 its `event_time` is 0. `append_event` returns an `AppendResult` that keeps the timestamp of an unconfirmed event, as in C++. The [C++ page](../cpp/error-codes.md#deadline-and-capacity-codes) explains each one.

### Service registration

`CL_ERR_NOT_REGISTERED` (-113) is a reply to a daemon's stats request. The visor has no registration for that process, so the daemon registers again.

## Filtered reads

- `-2` (`CL_ERR_INVALID_ARG`) means the [predicate](./api.md#event-predicate) breaks a value or size rule, or
  [`FindLinksTo`](./api.md#findlinksto) received an invalid link type or target.
- `-18` (`CL_ERR_PARTIAL_RESULT`) on replay or `FindLinksTo` can mean a keeper's reply hit its match cap
  or the keeper scan missed the fetch deadline.
- For replay and link lookup, an empty result means no match in the requested range only
  when the status is `0` (`CL_SUCCESS`) and `complete_through` has reached `end`.
  In Python, use `ReplayStoryInfo` for a replay. `FindLinksTo` returns `complete_through` itself.
- [`TailStory`](./api.md#clienttailstory) reports a keeper fetch that missed its deadline as
  `NO_ANSWER` in `holding_back`. If no keeper reports `mode_off`, the stalled tail still returns
  `CL_SUCCESS`. It leaves the position where it was. Wait before retrying.
- A wrong predicate or link lookup argument type raises `TypeError` before the request.
  An unknown predicate key raises `ValueError`.

## Task claim codes

The [task claim calls](./api.md#task-claims) return these codes in the `status` of their reply. See the
[C++ page](../cpp/error-codes.md#task-claim-codes) for what each code means for them. A wrong argument
type, such as a negative number, a float or `True` for `seconds`, raises `TypeError`.

## Error Handling

Since the Python binding returns raw integers, check return codes with simple comparisons or a lookup table:

```python
import py_chronolog_client

ERROR_NAMES = {
    0:   "CL_SUCCESS",
    -1:  "CL_ERR_UNKNOWN",
    -2:  "CL_ERR_INVALID_ARG",
    -3:  "CL_ERR_NOT_EXIST",
    -4:  "CL_ERR_ACQUIRED",
    -5:  "CL_ERR_NOT_ACQUIRED",
    -6:  "CL_ERR_CHRONICLE_EXISTS",
    -7:  "CL_ERR_NO_KEEPERS",
    -8:  "CL_ERR_NO_CONNECTION",
    -9:  "CL_ERR_NOT_AUTHORIZED",
    -10: "CL_ERR_NO_PLAYERS",
    -11: "CL_ERR_NOT_READER_MODE",
    -12: "CL_ERR_QUERY_TIMED_OUT",
    -13: "CL_ERR_PROTOCOL_VERSION_MISMATCH",
    -14: "CL_ERR_EVENT_TOO_LATE",
    -15: "CL_ERR_EVENT_TOO_EARLY",
    -18: "CL_ERR_PARTIAL_RESULT",
    -19: "CL_ERR_DURABILITY_UNAVAILABLE",
    -20: "CL_ERR_DURABILITY_FULL",
    -21: "CL_ERR_DURABILITY_UNKNOWN",
    -22: "CL_ERR_DEADLINE_EXCEEDED",
    -23: "CL_ERR_OUTCOME_UNCONFIRMED",
    -24: "CL_ERR_RPC_CAPACITY",
    -25: "CL_ERR_CLOCK_UNAVAILABLE",
    -26: "CL_ERR_TIMESTAMP_EXHAUSTED",
    -27: "CL_ERR_SHUTDOWN_INCOMPLETE",
    -28: "CL_ERR_NATIVE_RUNTIME_UNSUPPORTED",
    -30: "CL_ERR_DESTROY_PENDING",
    -31: "CL_ERR_FRONTIER_UNAVAILABLE",
    -32: "CL_ERR_QUERY_SERVICE_UNAVAILABLE",
    -33: "CL_ERR_TASK_CLAIM_HELD",
    -34: "CL_ERR_TASK_DONE",
    -35: "CL_ERR_TASK_FAILED_BEFORE",
    -36: "CL_ERR_TASK_CLAIM_LOST",
}


portal_conf = py_chronolog_client.ClientPortalServiceConf("ofi+tcp", "127.0.0.1", 5555, 55)
client = py_chronolog_client.Client(portal_conf)

ret = client.Connect()
if ret != 0:
    print(f"Connect failed: {ERROR_NAMES.get(ret, ret)}")
else:
    print("Connected successfully")

ret = client.CreateChronicle("MyChronicle")
if ret == 0 or ret == -6:   # success or already exists — both are acceptable
    print("Chronicle ready")
else:
    print(f"CreateChronicle failed: {ERROR_NAMES.get(ret, ret)}")
```
