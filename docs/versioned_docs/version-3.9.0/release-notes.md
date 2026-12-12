---
title: "Release notes"
---

# ChronoLog 3.9.0

## A range read reports how far it is complete

A replay reply now carries `complete_through` and `holding_back` after `complete`.
`complete_through` is the time below which every event of `[start, complete_through)` that will ever
be readable is in the reply: every event a keeper admitted and still holds, or that the archive has,
and no keeper will admit another below it. A write with a new event identity below that time
gets `CL_ERR_EVENT_TOO_LATE`. A durable retry gets `CL_SUCCESS` without storing a second event
while the keeper's WAL still holds the event (synced and not yet released).
See [WAL release](user-guide/architecture/keeper-wal.md#release).

`complete_through` is clamped to the call's end. `holding_back` names each keeper that holds that time where it is, with a reason (`no_answer`,
`mode_off`, `restart_gate`, `no_roster`, `archive_unreadable`, `claim`, `truncated`). A failed archive
read caps the value at the replay's start.

`Client::ReplayStory` gains an overload that fills a `ReplayInfo` with the status, `complete_through`
and `holding_back`. The two older overloads keep their signatures and their status codes. When every
keeper answered and one reports no persisted watermark, those overloads also return archived events
a restarted keeper had freed, which a 3.8.0 player could miss while still returning `CL_SUCCESS`.

Python `Client.ReplayStoryInfo` returns `(status, EventList, complete_through, holding_back)`, and
`holding_back` is a list of `(keeper, HoldingBackReason)`. The example is
[Replay with coverage](client/python/examples.md#replay-with-coverage-replaystoryinfo).

The player keeps the union of every keeper roster a story has been given, and does not drop a keeper
while the player process runs. A replay asks every keeper in that union.

`StoryHandle::playback` is unchanged. It returns the last n events in keeper memory, with no resume
position and no completeness claim, and is not a tail.

Limits, including a keeper that joins with a lagging clock or a larger late bound, a departed keeper
that stays in the union, the whole-range archive read after a keeper restart, and a keeper
restarting with its grapher, are in
[Limits of a range read](user-guide/architecture/chronoplayer.md#limits-of-a-range-read).

See [ReplayInfo](client/cpp/api.md#replayinfo) and
[Range reads](user-guide/architecture/chronoplayer.md#range-reads).

## A tail reads a story as it grows

`Client::TailStory(chronicle, story, after, max_events, events, info)` returns the events after a
resume position (`TailPosition`) and within the delivery bound, each once, in event order, with the
position to resume from (`TailInfo::next`), the story bound's time (`frontier`) and `holding_back`.
The delivery bound is the lower, in event order, of the story bound and the time where the archive
read stopped, when the call read the archive. It is a time (events below it), or the last event a
keeper served when its reply was cut and that keeper sets the story bound (events up to and
including it); an archive stop at that event's time still excludes every event at that time.
Calling it again from `next` never misses or repeats an event, within the limits in
[Limits of a tail](user-guide/architecture/chronoplayer.md#limits-of-a-tail). `StoryTail` polls it
and keeps the position. Python has `TailPosition`, `Client.TailStory` and `StoryTail`, and the
example `tail_gapfree_reader.py` saves the position to a file and resumes from it. See
[Story Tail](client/cpp/api.md#story-tail) and
[Tail reads](user-guide/architecture/chronoplayer.md#tail-reads).

New error code: `CL_ERR_FRONTIER_UNAVAILABLE` (-31). A tail returns it when a keeper of the story
answers that it runs `ingest_window_mode` `off` and reports no frontier.

## Upgrade

`CLIENT_PROTOCOL_VERSION` is 7. Version 3.8.0 used protocol 4. Replay and tail replies now include
`complete_through`, `holding_back`, `next`, `frontier` and `status`. A replay reply leaves the last
three at their defaults. Replay and tail requests and replies also carry a reader session ID so a
reader that restarts on the same address can reject delayed replies from its previous session.
A 3.9.0 visor rejects an older client at
`Connect` with `CL_ERR_PROTOCOL_VERSION_MISMATCH`. Mixed versions are not supported. Upgrade the
visor, keepers, graphers, players and clients together, and install the Python client built with
them.
