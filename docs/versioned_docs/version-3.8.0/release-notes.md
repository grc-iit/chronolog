---
title: "Release notes"
---

# ChronoLog 3.8.0

## Events outside the ingest window are refused

A ChronoKeeper now refuses an event whose timestamp is more than `ingest_late_bound_secs` (5 s) behind
its clock, with `CL_ERR_EVENT_TOO_LATE` (-14), or more than `ingest_early_bound_secs` (30 s) ahead of
it, with `CL_ERR_EVENT_TOO_EARLY` (-15). The refused attempt stores nothing and the client does not retry. This covers
accepted and durable writes; for a retried durable write, see the error codes page. Up to 3.7.0 a late event got `CL_SUCCESS` and could be dropped or put in
a recovery chunk.

In `reject` mode a keeper's periodic sealing pass also seals a chunk once no older event can still
arrive: about 15 s after the chunk starts with the template, instead of 25 s. A released story stays on its keepers for about 35 s.

Before upgrading:

- Synchronize the clocks of all service and client hosts. A keeper refuses an event more than 5 s behind its clock with the template settings. `deploy_cluster.sh --start` warns about unsynchronized hosts.
- Handle -14 and -15 where your application checks write results.
- Review settings that depend on `acceptance_window_secs` on the keeper: with `reject` the keeper's
  sealing pass no longer uses it, and it is only a minimum wait before a story's pipeline retires,
  such as after the story stops.

The default applies to configurations without the new keys. Set `ingest_window_mode` to `off` in
`chrono_keeper.DataStoreInternals` to keep the 3.7.0 behaviour.

See [Ingest Window](user-guide/architecture/chronokeeper.md#ingest-window) and
[the error codes](client/cpp/error-codes.md#ingest-window-codes).

## Keepers report a sealed frontier

Each reply to a replay range fetch now carries `final_below`: every event of the story in the fetched
range below it, that the keeper holds or will hold, is in the reply or already visible in the archive.
It never decreases while the keeper runs, keeps rising after the story is released, and is 0 when the
keeper makes no claim. A reply cut short by the fetch's event limit keeps the value, and its claim
covers only events up to the last one it served, in event order. The reply also carries
`frontier_state`: `claim`, or why there is none (`mode_off` for `ingest_window_mode` `off`,
`restart_gate` for the restart gate after a keeper starts, `none` otherwise). It is not a durability
promise: a keeper crash still loses accepted events of chunks ChronoGrapher has not confirmed.
ChronoPlayer uses them for `complete_through` and the tail (below).

With the WAL on and `ingest_window_mode` `reject`, a keeper also keeps a floor reservation in
`<wal dir>/admission_floor`. About once a second it checks, and when its clock-derived floor (its clock
minus `ingest_late_bound_secs`, or 0 if the clock reads less) plus 2 s is higher than the reservation
in force, it tries to save that value; a failed save leaves the previous reservation in force (see
[the rule](user-guide/architecture/keeper-wal.md#floor-reservation)). A keeper restarted with a valid
file admits nothing below the saved reservation, even with its clock stepped back.


See [Sealed Frontier](user-guide/architecture/chronokeeper.md#sealed-frontier) and
[Floor reservation](user-guide/architecture/keeper-wal.md#floor-reservation).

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
a restarted keeper had freed, which an earlier player could miss while still returning `CL_SUCCESS`.

Python `Client.ReplayStoryInfo` returns `(status, EventList, complete_through, holding_back)`, and
`holding_back` is a list of `(keeper, HoldingBackReason)`. The example is
[Replay with coverage](client/python/examples.md#replay-with-coverage-replaystoryinfo).

The player keeps the union of every keeper roster a story has been given, and does not drop a keeper
while the story incarnation and player process are unchanged. A replay tries to fetch from every keeper in that union within its fetch deadline.

`StoryHandle::playback` is unchanged. It returns up to the last n events in keeper memory, with no resume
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

`CLIENT_PROTOCOL_VERSION` is 7. Version 3.7.0 used protocol 4. Replay and tail replies now include
`complete_through`, `holding_back`, `next`, `frontier` and `status`. A replay reply leaves the last
three at their defaults. Replay and tail requests and replies also carry a reader session ID so a
reader that restarts on the same address can reject delayed replies from its previous session.
A 3.8.0 visor rejects a `Connect` request that reaches it with an older client protocol, returning
`CL_ERR_PROTOCOL_VERSION_MISMATCH`. Mixed versions are not supported. Upgrade the
visor, keepers, graphers, players and clients together, and install the Python client built with
them. The sealed frontier also changes the `story_range_fetch` reply between keepers and players.
