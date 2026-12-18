---
title: "Release notes"
---

# ChronoLog 3.9.0

## A busy player refuses a replay or a tail at once

A ChronoPlayer runs at most two queries at a time, for all its clients. It now answers a query it
cannot take, and `ReplayStory` and `TailStory` return `CL_ERR_RPC_CAPACITY` (-24) at once. The query
was not run: nothing is written to the output, a tail's position does not move, and you can retry
after a short delay. A player that is closing also answers, and the call returns
`CL_ERR_NO_PLAYERS`. In 3.8.0, the player did not answer such a query, and the call returned
`CL_ERR_QUERY_TIMED_OUT` after `replay_ms` (180 s by default). The Python `ReplayStory`,
`ReplayStoryInfo` and `TailStory` return the same codes.

`CLIENT_PROTOCOL_VERSION` stays 7. A 3.8.0 client takes any answer other than its query id as a
failed submission, so with a 3.9.0 player its `ReplayStory` and `TailStory` return
`CL_ERR_NO_PLAYERS` when it sees the refusal, in both cases. A 3.8.0 client whose wait for the
submission ends before it sees the answer ignores the refusal, and the call returns
`CL_ERR_QUERY_TIMED_OUT` after `replay_ms`; a 3.9.0 client keeps watching for the answer after that
wait ends. A 3.9.0 client with a 3.8.0 player still waits out `replay_ms`.

See [Event Replay](client/cpp/api.md#event-replay) and
[Deadline and capacity codes](client/cpp/error-codes.md#deadline-and-capacity-codes).

## Replay reads open keeper chunks

With `live_tail_read` enabled on a keeper, `ReplayStory` and `ReplayStoryInfo` can return events
from its open, unsealed chunks. Replay can miss an acknowledged event for up to
about 1 s until the keeper's next collection pass puts it in the open chunk,
where replay can read it before the chunk seals.
Open events do not raise `complete_through`. `TailStory` continues
to return sealed events only. Upgrade players and keepers together: the `story_range_fetch` request
changed, and an older keeper silently serves only sealed events. The client protocol remains 7.

See [ReplayInfo](client/cpp/api.md#replayinfo) and
[Story Tail](client/cpp/api.md#story-tail).

## Python client calls release the GIL

Blocking calls in the Python binding release the GIL. `Event.log_record_bytes()` returns the record
bytes without decoding them as UTF-8. Calls through a `StoryHandle` after release or disconnect
raise `StoryReleasedError`. A handle keeps its `Client` alive, so the client cannot be destroyed
while a handle holds it. `DestroyStory` does not end handles; a successful `ReleaseStory` or
`Disconnect` does. Either call can also end them when it returns
`CL_ERR_OUTCOME_UNCONFIRMED` or `CL_ERR_DEADLINE_EXCEEDED`.

A handle call that cannot get the lock within its time budget returns `CL_ERR_DEADLINE_EXCEEDED`,
except `log_event(record)`, which returns 0, and `append_event`, which returns `AppendResult` with
outcome `NotSubmitted`. `AcquireStory`, `ReleaseStory`, `DestroyStory` and `Disconnect` can also
return `CL_ERR_DEADLINE_EXCEEDED` when their lock wait uses the time budget.
