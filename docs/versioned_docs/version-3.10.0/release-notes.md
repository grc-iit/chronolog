---
title: "Release notes"
---

# ChronoLog 3.10.0

## Replay reads open keeper chunks

With `live_tail_read` enabled on a keeper, C++ `ReplayStory` and Python
`ReplayStory` and `ReplayStoryInfo` can return events from its open chunks.
Open events leave `complete_through` unchanged. `TailStory` continues to read
sealed chunks. See [ReplayInfo](client/cpp/api.md#replayinfo) and
[Story Tail](client/cpp/api.md#story-tail).

## Python client calls release the GIL

Other Python threads can run while blocking client calls wait.
`Event.log_record_bytes()` returns the raw payload, including embedded NULs
and invalid UTF-8. An acquired `StoryHandle` keeps its `Client` alive. Calls
through a handle ended by `ReleaseStory` or `Disconnect` raise
`StoryReleasedError`. A native release or disconnect with an uncertain outcome
can also end handles. See [Python StoryHandle](client/python/api.md#storyhandle-class)
for lock deadlines and return values.

## Upgrade

Upgrade ChronoPlayers and ChronoKeepers together. The internal
`story_range_fetch` request now carries `include_open`. The client protocol
remains 7.

To enable live replay, set `live_tail_read` on the keepers, or start a local
deployment with `deploy_local.sh --live-tail` (`LIVE_TAIL=1` also works).
The template defaults to off. In Python, acquire the story again before using
it through a handle ended by `ReleaseStory` or `Disconnect`.
