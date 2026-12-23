---
title: "Release notes"
---

# ChronoLog 3.10.0

## Replay reads open keeper chunks

With `live_tail_read` enabled on a keeper, C++ `ReplayStory` and Python
`ReplayStory` and `ReplayStoryInfo` can return events from its open chunks.
An acknowledged event can take up to about 1 s to reach an open chunk at the
keeper's next collection pass. Replay can then read the event before the chunk seals.
Open events leave `complete_through` unchanged. `TailStory` continues to read
sealed chunks. See [ReplayInfo](client/cpp/api.md#replayinfo) and
[Story Tail](client/cpp/api.md#story-tail).

## Python client calls release the GIL

Other Python threads can run while blocking client calls wait.
`Event.log_record_bytes()` returns the raw payload, including embedded NULs
and invalid UTF-8. An acquired `StoryHandle` keeps its `Client` alive. Calls
through a handle ended by `ReleaseStory` or `Disconnect` raise
`StoryReleasedError`. A native release or disconnect with an uncertain outcome
can also end handles. `DestroyStory` leaves their lifetime to `ReleaseStory`
and `Disconnect`.

A handle lock timeout returns `CL_ERR_DEADLINE_EXCEEDED`. The one-argument
`log_event` returns 0 and `append_event` returns an `AppendResult` with outcome
`NotSubmitted` and status `CL_ERR_DEADLINE_EXCEEDED`. `AcquireStory`,
`ReleaseStory`, `DestroyStory` and `Disconnect` can also return
`CL_ERR_DEADLINE_EXCEEDED` while waiting for the lock. See
[Python StoryHandle](client/python/api.md#storyhandle-class).

## Upgrade

Upgrade ChronoPlayers and ChronoKeepers together. The internal
`story_range_fetch` request now carries `include_open`. The client protocol
remains 7.

To enable live replay, set `live_tail_read` on the keepers, or start a local
deployment with `deploy_local.sh --live-tail` (`LIVE_TAIL=1` also works).
The template defaults to off. In Python, acquire the story again before using
it through a handle ended by `ReleaseStory` or `Disconnect`.
