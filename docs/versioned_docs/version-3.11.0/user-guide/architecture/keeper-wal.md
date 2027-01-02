---
sidebar_position: 9
title: "Keeper WAL and Durable Writes"
---

# Keeper WAL and Durable Writes

A durable write returns `CL_SUCCESS` only after the ChronoKeeper has written the event to its
write-ahead log (WAL) and `fdatasync` returned. If the keeper then crashes, it reads the WAL when it
starts again and sends the events ChronoGrapher has not confirmed through the usual path.

Without the WAL, an event reaches the HDF5 archive 60 to 90 seconds after its timestamp, and until
then it exists only in keeper memory (see [Durable Chunk Retention](./durable-retention.md)). A
keeper crash in that interval loses it, and the writer is never told.

The WAL is off by default. With it off, a keeper behaves as in 3.3.0. With it on and no durable
writes, a keeper still prepares two 64 MiB segments, writes a `D` record for every story destroyed,
writes an `exit-summary` as it exits and logs a stats line every 10 seconds. With `ingest_window_mode`
`reject`, it also updates its [floor reservation](#floor-reservation), checking about once a second. The grapher syncs every
window it writes in both cases (see [Grapher fsync](#grapher-fsync)).
Only durable writes go into the WAL: an accepted write, `log_event(record)` or
`Durability::Accepted`, takes the same path and costs the same as before. The client API is in
[C++ API](../../client/cpp/api.md#storyhandle-class) and [Python API](../../client/python/api.md#storyhandle-class).

---

## Write path

The client sends a durable write to the keeper chosen by the event's timestamp, through a separate
RPC, `record_event_durable`, that also carries the chronicle and story names. The keeper:

1. answers `CL_ERR_DURABILITY_UNAVAILABLE` if the keeper is shutting down (see
   [Shutdown](#shutdown));
2. answers `CL_ERR_INVALID_ARG` if the event's
   [fields](../../client/cpp/api.md#event-fields) break their rules;
3. answers `CL_ERR_DURABILITY_UNAVAILABLE` if its WAL is off;
4. answers `CL_ERR_INVALID_ARG` if the event's story id does not match the names;
5. looks up the event's identity, `(time, client id, index)`, in the WAL. If the event is already
   synced and not yet released, it answers `CL_SUCCESS` and stores nothing; if an earlier attempt is
   still waiting for its sync, it waits for that attempt's result. This is how a client's retry gets
   the first attempt's answer before any later check can refuse it; only the shutdown, fields,
   WAL-off and story-id checks come first. Deduplication lasts only while the keeper tracks the
   identity. A released event is no longer found, and a retry of it (normally only with a retry budget over about
   a minute when there is a grapher) is checked as a new write: with `ingest_window_mode` `reject` it
   can get `CL_ERR_EVENT_TOO_LATE`, or, if still inside the window (for example a future-stamped event
   that a keeper without a grapher confirmed when a stopped pipeline retired), be stored again; with
   `off` it is stored again. Reads drop a second copy;
6. answers `CL_ERR_INVALID_ARG` to an empty record, and `CL_ERR_DURABILITY_UNAVAILABLE` if its
   WAL has failed. Then it checks the [ingest window](./chronokeeper.md#ingest-window) and answers
   `CL_ERR_EVENT_TOO_LATE` or `CL_ERR_EVENT_TOO_EARLY`, writing nothing to the WAL. Then it answers
   `CL_ERR_DURABILITY_FULL` if the WAL's file system is below its reserve or the keeper
   holds more than `durable_cap_mb` of chunks the grapher has not confirmed (once over the cap, it
   refuses until those chunks are down to three quarters of it);
7. starts a pipeline for the story if it has none, as `start_story_recording` would. It retires, no
   sooner than one `acceptance_window_secs` later, unless the visor starts the story;
8. queues the event and waits. A committer on its own thread takes everything queued, up to
   `group_commit_max_bytes`, writes it with one `writev` and syncs it with one `fdatasync`, so
   concurrent durable writes share a sync;
9. after the sync, puts the event into the ingestion queue like any accepted event, and answers
   `CL_SUCCESS`. From here on the event is sealed, shipped, archived, played back and replayed exactly
   as an accepted event is, except after a keeper restart (see [Recovery](#recovery)). Only the call that queued the event's record ingests it: a retry that
   found the first attempt still on its way to the WAL, and joined it, does not ingest the event a
   second time.

If the write or the sync fails, none of the group is ingested and the WAL stays failed until the
keeper restarts. Accepted writes continue. After a failed `fdatasync`, Linux may mark the dirty
pages clean and keep them, and a later sync then returns 0 without writing them. So before it
answers any record of the group, the keeper overwrites the bytes the group was written to with
zeros and syncs them. Zeros end a segment's data, so a keeper restarted on the same boot reads the
group back as no records and ships none of its events.

- When the zeros are written and synced, every writer in the group gets
  `CL_ERR_DURABILITY_UNAVAILABLE`. The events are not on disk.
- When the zeros cannot be written or synced, the records may be on disk, and every writer in the
  group gets `CL_ERR_DURABILITY_UNKNOWN`. This includes a failed write that may have written
  nothing: the keeper cannot tell, so it also erases after a write error and answers -21 if the
  erase fails.
- A segment switch that fails before any of the group is written has nothing to erase, and the group
  gets `CL_ERR_DURABILITY_UNAVAILABLE`.

One case remains: the keeper crashes after the failed write or sync, before the zeros are synced.
The writers got no answer at all, so they see -21. If a retry reaches the restarted keeper within
the client's retry window, the keeper may have read the group back from the page cache, the retry
finds the event, and the writer sees `CL_SUCCESS`, although the group may not be on the disk. A
restart on the same boot can read the group back and ship it.

A handler waiting for its group yields its Argobots thread, so the keeper's RPC threads keep serving
other requests, and a group can hold more writes than the keeper has RPC threads.

---

## WAL files

Each keeper owns one directory:

- `lock`, held with `flock` for the life of the process, so two keepers cannot share a directory;
- numbered segments, `00000000000000000001.wal` and on, each `segment_bytes` long (64 MiB);
- `<n>.wal.partial`, a segment being prepared, removed at startup;
- `admission_floor`, the [floor reservation](#floor-reservation), and `admission_floor.corrupt`, the
  file moved aside after it failed its check at a startup;
- `exit-summary`, written as the keeper exits, with the number of durable events the grapher had not
  yet confirmed;
- `dropped-unlogged`, present only after a story was destroyed while the WAL was failed, or after
  a segment holding a `D` record was deleted before an older segment (see [Release](#release)): one
  `<story id> <segment>` line for each such destroy;
- `<n>.wal.tail-<offset>`, a copy of a torn tail that recovery zeroed in segment `<n>` from that
  offset (see [Recovery](#recovery)). The keeper does not read or remove it; delete it once you no
  longer need it.

A segment is written full of zeros, given its header and synced before it is used, so a write
overwrites zeros and a sync does not also commit a change of file size. That cut the sync time 1.7
times on the Ares boot SSD and 2 to 4.5 times on the other drives measured. The keeper keeps one such spare ready and switches to it when
the active segment is full. The thread that prepares the spare sleeps while it has nothing to do, so a keeper with the WAL on and no writes uses about 1 % of a core.

Each record is a frame with its length and a CRC32C. The records are a segment header (`H`, with a
format version), a story's names (`N`, once per story per segment), an event (`E`), a story
dropped (`D`), and a group (`G`), which starts every group the committer writes and holds the
group's size. An event record holds at most 256 MiB.

An event's [fields](../../client/cpp/api.md#event-fields) are written in its `E` record as an
extension with tag 1, and count toward that limit. A plain event's record has no extension. The
WAL's format version is unchanged, and a WAL written before 3.11.0 replays with empty fields. A
keeper older than 3.11.0 skips the extension, so it would replay the events without their fields;
going back to an older version is not supported. An `E` record whose fields block does not decode,
or that holds more than one fields block, stops startup, and the log names the segment and offset.

---

## Floor reservation

With the WAL on and `ingest_window_mode` `reject`, the keeper keeps its
[admission floor](./chronokeeper.md#ingest-window) from going back across a restart, also when the
host clock has stepped back. The WAL directory holds `admission_floor`: a reservation, a time in
nanoseconds (8 bytes, little-endian) followed by its CRC32C (4 bytes).

- **Writing.** A thread of its own, not an RPC thread, checks about once a second. When the floor its
  clock gives (the clock minus `ingest_late_bound_secs`, or 0 if the clock reads less) plus 2 s is
  higher than the reservation in force, it tries to save that value: at clock 1 s with a 5 s late
  bound it proposes 2 s. It writes `admission_floor.partial`, syncs it, renames it into place and
  syncs the directory. The keeper uses the new value only after all of that succeeded. A failure is
  logged as an ERROR, at most every 30 s, and the previous reservation stays in force.
- **Limit on the frontier.** The keeper never reports a
  [sealed frontier](./chronokeeper.md#sealed-frontier) above the saved reservation.
- **Restart.** With a valid file, the keeper makes the reservation a lower limit on its floor before
  it takes requests: the floor starts at the higher of the reservation and the floor its clock gives.
  So it admits nothing below any value it reported before. It logs `Restored admission floor
  reservation`, and warns when the reservation is more than 2 s ahead of the floor its clock gives.
  Until the clock catches up, events below the reservation are refused as too late, and the saved
  reservation stays as it is: it moves again once the floor its clock gives plus 2 s passes it. So
  restarts less than 2 s apart, or after a backward clock step, do not push the floor further ahead of
  the clock.
- **Missing file.** The keeper starts, takes its floor from its clock and reports no frontier
  (`restart_gate`) for at least the first `ingest_late_bound_secs` after it starts, measured on the
  steady clock, and until it has saved and synced its first reservation.
- **Corrupt file** (wrong length or CRC). The keeper logs an ERROR, renames it to
  `admission_floor.corrupt` and starts as with a missing file.
- **Startup stops** when the file cannot be read, when a corrupt file cannot be moved aside, or when
  the directory cannot be synced.

The reservation can fall behind the floor when writes stall or fail. A crash followed by a backward
clock step could then admit an event between the reservation and the old floor. That event is above
every frontier the keeper reported, because none exceeded the reservation.

A keeper that restarts without a valid reservation has no such protection: the WAL off, or the WAL on
with the file missing (for example deleted) or corrupt. It only holds back its frontier with the
restart gate (for at least the first `ingest_late_bound_secs`, and with the WAL on until its first
save), so a clock that stepped back across the restart can let it admit events below
a value it reported before. With `ingest_window_mode` `off` the keeper neither reads nor writes the
file.

---

## Release

A WAL record goes the first time the retention store finds the event's chunk confirmed written:
the grapher acknowledged the chunk, its receipt is settled, and the persisted watermark covers it
(see [Durable Chunk Retention](./durable-retention.md#how-chunks-are-kept-and-freed)). Release does
not wait until the chunk is freed, which can take much longer while the tail index still holds it.

Events are also released when the pipeline discards them, and when the grapher reports their story
destroyed: the keeper then writes a `D` record, and once it is synced the story's earlier records no
longer count. A `D` record is lost in two cases: its group's write or sync fails, which erases the
group, or the WAL has already failed and writes nothing more. In both, the keeper instead adds the
story and the segment then active to `dropped-unlogged`, writes the file whole and syncs it, and
drops the story's copies from its pending table. At startup, recovery discards the
story's events whose copies all lie in segments up to the one named; a story created again after the
restart has its events in newer segments only, so those stay. Entries whose segments are gone are
removed from the file. If the keeper cannot write the file, it logs an error, and a keeper started
on the directory replays the story's durable events.

A segment is deleted once none of its events is pending, whether or not older segments remain. A
`D` record drops the story's records in older segments too, so before the keeper deletes a segment
holding one while an older segment stays, it adds the story and that segment to `dropped-unlogged`.
Recovery then discards the story's events in the older segment as the `D` record would have. If
the file cannot be written, the segment stays, and the keeper logs a warning and tries again on the
next pass. A healthy keeper holds about
two minutes of durable writes, from the write to the grapher's confirmation, and the WAL directory
usually holds the active segment and a spare.

The WAL never drops an event the grapher has not confirmed. Above `max_bytes` (1 GiB) it logs a
warning, since that means the grapher is behind or down. Durable writes are refused with
`CL_ERR_DURABILITY_FULL` while the free space on the WAL's file system is below the reserve, the
larger of `reserve_min_bytes` and `reserve_percent` of the file system, or while the keeper holds
more than `durable_cap_mb` of chunks the grapher has not confirmed. A confirmed chunk that the tail
index still keeps for playback does not count. Once over the cap, durable writes are refused
until the unconfirmed chunks are down to three quarters of it.

---

## Recovery

A keeper with the WAL on reads it at startup, before it starts its recording service and before it
registers with the visor:

1. It takes the lock. If another process holds it, the keeper exits and names the directory.
2. It removes `*.partial` and checks every segment's header. A segment from a build with another WAL
   format stops startup with the segment and both versions; nothing is truncated.
3. It reads every record and checks its length and CRC. In the newest segment that holds data, the
   first bad record is a write the crash cut short when it lies in the last group: it ends the data,
   and the rest of the segment is zeroed. Each group is synced before the next is written, so a bad
   record inside a group with data after the end of that group is damage to records that may have
   been acknowledged, and it stops startup with the segment and offset, as a bad record in any older
   segment does. Move that segment aside to start without it. A bad record in the last group is
   zeroed even if that group's sync had returned, for example when the drive damaged it later.
   Before it zeros a tail, recovery copies it, up to its last nonzero byte, to
   `<n>.wal.tail-<offset>`, and logs a warning. When whole records follow the bad one, it logs an
   error with their count: after a crash they belong to a write that was never acknowledged, but if
   the drive damaged a synced write they may be acknowledged events, and the copy holds them. A
   copy that cannot be written is logged as an error, and the tail is zeroed anyway.
4. It syncs every segment and the directory.
5. It applies `dropped-unlogged`, if the file exists (see [Release](#release)). A line that does not
   parse, or a read error such as EIO or EACCES, stops startup, after step 4: a torn tail has been
   zeroed by then, and the next start repeats the recovery. Correct the line, which is two numbers
   separated by a space, or the file's permissions. Deleting the file instead brings back the events
   of the stories it names.
6. It starts writing in a fresh segment and rebuilds the table of pending events, so a client retry
   of an event synced before the crash gets `CL_SUCCESS` without a second copy while the event is
   still pending (step 5 of the write path).
7. It splits the recovered events into sealed chunks aligned to `story_chunk_duration_secs`, and the
   normal extraction path sends them to the grapher. The grapher usually has no pipeline for those
   stories and adopts the chunks by their chronicle and story names. Its confirmations come back to
   this keeper and release the records. A replay returns the recovered events from this keeper
   until they are archived, and from the archive after that. Playback does not return
   them: the keeper holds them for shipping, not in a story's playback index, so playback after a restart
   shows only the events written since.

A story whose chronicle and story names the WAL does not hold cannot be replayed. The keeper logs an
error naming the story and its segments, and its events do not keep their segments, so they cannot
fill the WAL.

The keeper logs what it replayed: the segments, each story with its event count and time range, the
bytes and the time taken. Recovery reads the whole WAL, so startup takes longer the more it holds.

Some recovered events were already written before the crash; their segment survived because
another event in it was still pending. Recovery replays every event in the segments that survive:
those holding an unconfirmed event, and the active one. The confirmed ones are written to the
archive a second time, and replay returns each event once. A story whose chunk stays unconfirmed
keeps only the segments that hold its events, not the newer ones.

A restarted keeper registers with the visor again, retrying after 100 ms and doubling the wait up
to 5 seconds while the visor still holds its old entry. The visor then starts a pipeline on it for every story its recording group's
clients still hold, so accepted writes after the restart are kept too.

---

## Shutdown

A keeper stopped with SIGTERM first unregisters from the visor, then stops taking writes: a new
durable write gets `CL_ERR_DURABILITY_UNAVAILABLE` and a new accepted write `CL_ERR_UNKNOWN`, and
neither is stored. An accepted write that arrived just before is taken in before data collection
stops, so one answered `CL_SUCCESS` is collected. A durable write already waiting for its sync is
still synced and answered.

The keeper then waits for ChronoGrapher to confirm its chunks, up to `shutdown_confirm_timeout_secs`
counted from when it began to wait. A grapher that has not confirmed them by then is taken as gone:
the stop goes on, and the events it did not confirm are listed in the WAL's `exit-summary` (with the
WAL off, they are lost). The keeper then stops the WAL, which syncs and answers everything queued and
writes `exit-summary`, and closes its RPC services once every handler has answered.

The keeper works on the stop in rounds of `shutdown_ms` each (30 s by default) until it is complete,
without a second SIGTERM. A step still running when a round runs out, usually the wait for the
grapher, keeps running. The next round begins after 100 ms, or after a longer pause, up to 5 s, if
rounds fail early. If the first round uses all of its time, the keeper logs
`stop attempt N not complete after round R, S s after the signal, with K step(s) still running; the stop goes on by itself`,
and then at most one such line per minute. `N` counts the signals, `R` the rounds since the last one.
If the first round fails early, the keeper logs `stop attempt N incomplete; retaining data and native owners`
instead, and the line with the round follows at most once per minute while the stop is still not complete.

In a stop by the deploy scripts' `--stop`, the keeper exits only with the scripts' permit. If the
permit comes late, or the keeper cannot read the deployment record that tells it who stops it, it
goes on asking and does not exit without an answer. A SIGTERM from elsewhere needs no permit.

Once its services are closed, the keeper answers nothing. A durable write then fails as it does
against a dead keeper: the client's probe gets no answer, so it waits, retries and returns
`CL_ERR_DURABILITY_UNKNOWN` (-21). An accepted write returns `CL_ERR_OUTCOME_UNCONFIRMED` (-23).

---

## Grapher fsync

A keeper drops its WAL records when the grapher reports a window written, so the grapher makes the
window durable first. Before it advances the watermark or settles a receipt, it syncs the window
file, its directory after the rename, and the manifest record that names the file; the first time it
writes into a story directory it also syncs the chronicle directory and the archive root. This
applies to every window, with durable events or not, so accepted events also survive a power loss
on the grapher node once written.

- A failed sync of a window file counts as a failed write: the file is removed and the keepers send
  the chunks again.
- A failed sync of the manifest stops all watermark advances and receipt settlements until the
  grapher restarts, so keepers and their WALs keep holding the events.

Measured on a workstation NVMe with 1,000 stories, writing a window took 1.85 ms on average in a
burst of writes, against 0.27 ms in 3.3.0 without the syncs.

`chrono-bench --durable` writes every event durable (`--timeout-ms` and `--attempts` set its
`LogEventOptions`), so the same run with and without it shows a deployment's durable cost.

---

## Failure behavior

| Situation | What happens |
|---|---|
| Keeper crashes after the sync, before answering | The client gets no answer and sends the same event again. Once the keeper is back, recovery has put the event in its pending table, and the retry gets `CL_SUCCESS` with no second copy. If the retries run out first, the client returns `CL_ERR_DURABILITY_UNKNOWN`; the event is stored and is shipped once the keeper restarts. |
| Keeper killed or node rebooted, WAL on a local disk | Every durable event that got `CL_SUCCESS` and was not yet confirmed written is replayed when a keeper starts again on the same directory. Until then, events only that keeper held are not readable. |
| WAL on tmpfs | Survives a keeper crash, not a reboot. |
| WAL write or sync fails | The keeper zeros the group's bytes and syncs them, then answers the group `CL_ERR_DURABILITY_UNAVAILABLE`. If it cannot erase the group, it answers `CL_ERR_DURABILITY_UNKNOWN`. The WAL stays failed until a restart; accepted writes continue. |
| Grapher down for a long time | The WAL and keeper memory grow; a warning above `max_bytes`; durable writes refused at `durable_cap_mb` or the reserve. Nothing is dropped. |
| Torn record at the end of the newest segment | Copied to `<n>.wal.tail-<offset>` and zeroed at startup, when it lies in the last group. |
| Bad record inside an earlier group of the newest segment | The keeper refuses to start and names the segment and offset. |
| Bad record in an older segment | The keeper refuses to start and names the segment and offset. |
| WAL from a build with another format | The keeper refuses to start and names the segment and both versions. |
| WAL directory locked | The keeper exits and names the directory. |
| Keeper receives SIGTERM | New durable writes get `CL_ERR_DURABILITY_UNAVAILABLE` and new accepted writes `CL_ERR_UNKNOWN`, with nothing stored. Durable writes already queued are synced and answered. The keeper finishes the stop by itself, also when a round of it runs out. See [Shutdown](#shutdown). |
| Keeper exits with unconfirmed durable events | It logs how many and writes them to `exit-summary`. `deploy_cluster.sh --stop` reads that file; a missing one means the keeper crashed. |
| Story destroyed | The keeper writes a `D` record and releases the story's events. A power loss before the `D` record synced can bring the story's events back from a WAL replay; a grapher that still holds the story's tombstone refuses them. When the `D` record's group fails, or the WAL has already failed, the keeper records the destroy in `dropped-unlogged` instead, and recovery discards the story's events from the segments up to the active one. A `D` record whose segment is deleted before an older segment is added to `dropped-unlogged` first. |
| Durable event the pipeline cannot place | The keeper answers `CL_SUCCESS` once the event is synced, before the story's pipeline merges it into a chunk. The pipeline drops an event only when it cannot add a chunk for its time, which takes a timestamp so far off that chunk start times wrap around; long before that, the pipeline's chunk-by-chunk extension toward such a timestamp stalls the story. The dropped event is released from the WAL, so a restart does not bring it back: a durable `CL_SUCCESS` for such a timestamp is not kept. With `ingest_window_mode` `reject`, such a timestamp is refused as too early before anything is written. |

---

## Configuration

The WAL is the `WAL` block of the `chrono_keeper` section; see
[Server Configuration](../configuration/server-configuration.md#wal--keeper-write-ahead-log). The
deploy scripts turn it on with `--wal` and choose the directory on each keeper host; see
[Multi-Node Deployment](../deployment/multi-node.md#keeper-wal).

| Key | Default | Meaning |
|---|---|---|
| `enabled` | `false` | Turns the WAL on. |
| `dir` | `""` | The WAL directory, absolute. Required when enabled. |
| `segment_bytes` | `67108864` | Size of a segment, at least 1 MiB. |
| `max_bytes` | `1073741824` | WAL size above which the keeper warns. Nothing is dropped. |
| `group_commit_max_bytes` | `4194304` | Most bytes written and synced in one group. |
| `group_commit_window_us` | `0` | How long the committer waits to grow a group; `0` syncs as soon as the previous sync returns. At most `10000`. |
| `reserve_min_bytes`, `reserve_percent` | `268435456`, `10` | Free space kept on the WAL's file system: the larger of the two. Below it, durable writes get `CL_ERR_DURABILITY_FULL`. |
| `durable_cap_mb` | `4096` | Memory of chunks the grapher has not confirmed, above which durable writes get `CL_ERR_DURABILITY_FULL` until it is down to three quarters of the cap. |

Every 10 seconds a keeper with the WAL on logs a `[KeeperWal] stats` line at INFO level: groups,
events and bytes written, the largest group, pending events and bytes, and segments.
