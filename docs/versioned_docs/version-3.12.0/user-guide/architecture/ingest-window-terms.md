---
sidebar_position: 10
title: "Ingest Window Terms"
---

# Ingest Window Terms

This page lists the terms that 3.8.0 adds for the keeper's ingest window and sealed frontier, and for
range completeness and the tail ([Tail and range completeness](#tail-and-range-completeness)).
Each entry says what the term is and links to the section that explains it. The chunk terms are the usual ones: a
**keeper partial chunk** holds one story's events for a time range on one keeper; a **story chunk
across all keepers** is the union of those keeper partial chunks for one range over the keepers of the
recording group.

## Ingest window

The range of event timestamps a ChronoKeeper admits in `reject` mode, judged by the keeper's own clock:
from the admission floor up to the keeper's clock plus the early bound, both included. One window
applies to every story the keeper records. See
[ChronoKeeper → Ingest Window](./chronokeeper.md#ingest-window).

## `ingest_window_mode`

The keeper setting that turns the window on or off. With `reject`, the default, the keeper refuses
events outside the window, and its periodic sealing follows the seal bound. With `off` it admits every
event, and its periodic sealing uses the decay grace, as 3.7.0 did. See
[Server Configuration → Ingest window](../configuration/server-configuration.md#ingest-window) and
[`off` mode](./chronokeeper.md#off-mode).

## Late bound and early bound

`ingest_late_bound_secs` (5 s) sets the clock-derived floor: the keeper's clock minus the late bound,
or 0 when the clock reads less than the late bound. Whenever the keeper updates the admission floor
from a clock sample, it raises the floor to at least this value. `ingest_early_bound_secs` (30 s) is
how far ahead of the keeper's clock an event's timestamp may be. With `reject`, a larger late bound
admits events that took longer to arrive and shifts the nominal periodic seal of each chunk later by
the same amount; admissions in progress, pending events or an admission floor above the clock-derived
floor can change that effect. The early bound sets the stop cutoff a stopped story's pipeline waits
for, but does not directly set when the periodic pass seals a chunk. With `off` neither bound affects
sealing. See
[Server Configuration → Ingest window](../configuration/server-configuration.md#ingest-window).

## Admission floor

The time below which a keeper in `reject` mode admits no new event. It never decreases while the keeper
runs. Whenever the keeper updates it from a clock sample, it raises it to at least the clock-derived
floor. Every admission check does this before it compares the event's timestamp, and so do the
keeper's periodic sealing pass and, with the WAL on, the floor reservation writer. Between updates the
floor can lag the clock-derived floor: with a 5 s late bound, a check at clock 100 s raises a lower
floor to 95 s, and at clock 101 s the floor is still 95 s until the next check or raise. The floor
keeps its value when the keeper's clock steps back: with a 5 s late bound and a floor of 95 s, a clock
that steps back to 90 s (clock-derived floor 85 s) leaves the floor at 95 s. A keeper starts the floor
at the clock-derived floor, and a valid floor reservation restored at startup is a lower limit on it.
See [ChronoKeeper → Ingest Window](./chronokeeper.md#ingest-window).

## Floor reservation

A time the keeper saves in the `admission_floor` file in its WAL directory, only with the WAL on and
`ingest_window_mode` `reject`; with `off` the keeper neither reads nor writes the file. When the keeper
restarts, a valid saved reservation is a lower limit on its admission floor: the floor starts at the
higher of the reservation and the clock-derived floor, so restoring 97 s when the clock-derived floor
is already 105 s leaves the floor at 105 s. The keeper never reports a sealed frontier above the
reservation in force: the one it restored, or the last one it saved and synced since.
[Keeper WAL → Floor reservation](./keeper-wal.md#floor-reservation) says when and how the keeper saves
a new one and what a failed save leaves in force.

## Refused event

An event the keeper did not admit because its timestamp is outside the window. The client gets
`CL_ERR_EVENT_TOO_LATE` (-14) for an event below the admission floor and `CL_ERR_EVENT_TOO_EARLY` (-15)
for one beyond the early bound. The refused attempt stored nothing; for a durable write, an earlier
attempt may still be stored. See
[Error Codes → Ingest window codes](../../client/cpp/error-codes.md#ingest-window-codes).

## `slot_waits`

The last field of the keeper's `Ingest counts` INFO line: the number of admission checks whose scan of
the 64 admission slots found none it could claim and that then waited, yielding and scanning again. A
check counts once. The scan tries the slots one at a time, so a wait does not mean that all 64 slots
were held at once. See [ChronoKeeper → Ingest Window](./chronokeeper.md#ingest-window).

## Pending event

An event of a story that the keeper admitted and queued but has not yet merged into a keeper partial
chunk. This includes an event held for a story that has no pipeline on the keeper. An orphan event of
a retired story that the keeper rescues into a recovery chunk stays pending until the retention store
has taken that chunk. The story's oldest pending event holds back its seal bound. An admitted event
that is not yet queued is not pending: until it is queued, its admission is in progress (see
[Seal bound](#seal-bound)). See
[Sealing follows the admission floor](./chronokeeper.md#sealing-follows-the-admission-floor).

## Seal bound

For one story on one keeper, with `reject`: a time below which no event of the story can still arrive
in a chunk. The keeper keeps a keeper-wide high-water mark of the lower of the admission floor and the
lowest floor published by an in-progress admission, so an admission that registers late does not pull
it back, and caps it at the story's oldest pending event. An admission publishes the floor it read
before its check raises the floor to at least the clock-derived floor, so the published value can be a
conservative sample, lower than the floor the admission checks against. The keeper's periodic sealing
pass seals a keeper partial chunk once the seal bound reaches the chunk's end, and a pipeline that
retires seals its remaining chunks even if the bound has not reached their ends. See
[Sealing follows the admission floor](./chronokeeper.md#sealing-follows-the-admission-floor) and
[What bounds it](./chronokeeper.md#what-bounds-it).

## Sealed frontier (`final_below`)

For one story on one keeper: a time below which the keeper's answer is final. The keeper returns it as
`final_below` with each reply to a replay range fetch (`story_range_fetch`). The promise holds only
when `frontier_state` is `claim`, covers only the fetched range, and has limits. Among them: a
reply cut short by the match cap narrows it by its last served key, a destroyed story's chunks can
be freed without being written, and a value for the whole story needs every keeper of the recording
group to answer with a claim. See [What it promises](./chronokeeper.md#what-it-promises) and
[What it does not promise](./chronokeeper.md#what-it-does-not-promise) for the exact statement.

## `frontier_state`

The byte sent after `final_below` that says whether the value is a claim. `claim` can carry 0, a claim
that covers nothing. `mode_off` (keeper in `off` mode), `restart_gate` (only in `reject` mode) and
`none` always come with 0. `none` means the keeper has no frontier source, the predicate was invalid,
the filtered scan ran out of time, or ChronoPlayer filled in a reply for a keeper that did not answer.
The keeper sets `truncated` for an invalid predicate or an expired scan. A `final_below` of 0 is not
a time. See [When it is 0](./chronokeeper.md#when-it-is-0).

## Restart gate

In `reject` mode, a keeper that starts without a valid floor reservation reports `final_below` 0 with
`restart_gate` for at least `ingest_late_bound_secs` after it starts, measured on the steady clock, and
with the WAL on also until it has saved and synced its first reservation. A keeper that restores a
valid reservation has no gate. In `off` mode the keeper reports `mode_off` instead. See
[When it is 0](./chronokeeper.md#when-it-is-0).

## Decay grace

`acceptance_window_secs` on the keeper is the initial decay grace: with `ingest_window_mode` `off`, how
long after its end a chunk waits before the periodic pass seals it. In `off` mode a late event that
makes the keeper add chunks before a story's timeline changes that story's grace. With `reject` the
periodic sealing pass does not use the setting; it is only a minimum wait before a pipeline retires,
for example at least that long by the keeper's clock after its story stops. It is not the ingest
window. See [`off` mode](./chronokeeper.md#off-mode) and
[Server Configuration → `DataStoreInternals`](../configuration/server-configuration.md#datastoreinternals--story-chunk-tuning).

## Tail and range completeness

The terms below come with 3.8.0 as well. Event order is timestamp, then client id, then event index, the
order a replay returns. A time with no identity orders before every event at that time.

## Tail

A resumable read of one story (`Client::TailStory`, `StoryTail`) that returns every event after a
resume position and within the delivery bound, each once, in event order, and the position to
continue from. The delivery bound is the lower, in event order, of the story bound and, when the
call read the archive, the time where the archive read stopped. It is a time, and the tail returns
the events below it, or the last event a keeper served in a reply cut at its event limit when that
keeper sets the story bound, and the tail returns the events up to and including it. A time orders
before every event at that time, so with a story bound at the event (40, client 2, index 0) an
archive stop at 40 returns no event at time 40, and a stop at 41 leaves the bound at that event.
Repeating it from the position it returns never misses or repeats an event, within the limits
in [Limits of a tail](./chronoplayer.md#limits-of-a-tail). See
[Tail reads](./chronoplayer.md#tail-reads) and the C++ [Story Tail](../../client/cpp/api.md#story-tail)
API.

## Resume position

Where a tail continues (`TailPosition`). Either an event identity (time, client id, index), meaning
every event ordered after that event, or a time with no identity, meaning every event at or after
that time. `FromStart()` is time 0 with no identity. A tail reply returns the next one as `next`.

## Delivery frontier

How far a tail has read. For a reader that started at a resume position and keeps the `next` of
each reply, the tail has returned every event after the starting position and before its current
position, and the current position never decreases. A reader started at `FromTime(100)` that has
reached 120 has returned every event from 100 to below 120, and none at 90. The delivery frontier
is the time of the current position; the position's identity, when it has one, says where the next
read resumes among the events at that time. It is not the `frontier` field of a tail reply, which is the story bound's time: how far the story is complete now, whether or not the
reader has fetched that far.

## Complete through

For a range read, the time below which the reply holds every event of the range that will ever be
readable (`complete_through`); at most the range's end. See [Range reads](./chronoplayer.md#range-reads).

## Keeper bound

For one keeper's reply to the player's fetch: the point in event order up to which every event of
the requested portion of the story that the keeper holds or will hold is accounted for. The reply
holds it, or the keeper left it for the archive: a keeper omits archive-visible events below its
`known_W`, even ones it still retains. The archive supplies the omitted events within the part it
reads. A tail's archive read can stop before an omitted event; the delivery bound is then at most
the archive's stop point (the lower of it and the story bound), and a later call reads on from the
new position. It is `final_below` as a time with no
identity, or, for a reply cut at its event limit, its last served event (inclusive) when that is
lower. A keeper that did not answer or reports `none`, `mode_off` or `restart_gate` has bound 0. The
lowest keeper bound is the story bound. See [Range reads](./chronoplayer.md#range-reads).

## Holding back

A keeper, or the archive, whose bound keeps the story bound or the tail where it is, with the reason:
no answer, mode `off`, restart gate, no roster, archive unreadable, claim (its sealed frontier is the
lowest, a claim of 0 included), or truncated (its reply was cut at its event limit). Range reads and
tails return it as `holding_back`. See [`HoldingBack`](../../client/cpp/api.md#holdingback).

## Playback

What `StoryHandle::playback(n)` does: the last `n` events in keeper memory, with no resume position
and no completeness claim. It is not a tail. See [On-Demand Playback](./on-demand-tail-read.md).
