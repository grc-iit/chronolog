---
sidebar_position: 7
title: "Durable Chunk Retention"
---

# Durable Chunk Retention

A ChronoKeeper keeps every sealed story chunk in memory until ChronoGrapher confirms that the chunk's
events are written to HDF5. ChronoPlayer uses the same confirmation to decide which part of a replay
comes from the HDF5 archive and which part from keeper memory.

Before this, a keeper deleted a chunk as soon as it had tried to send it, even when the send failed,
and the grapher acknowledged a chunk when it arrived rather than when it was written. A grapher
outage therefore lost every chunk sent during it, with nothing recording the loss.

---

## How chunks are kept and freed

1. **Seal and send.** When a chunk seals, the keeper sends it to the grapher and keeps it in memory.
   The grapher answers with a *receipt*, a number it gives the chunk. The chunk keeps serving
   [playback](./on-demand-tail-read.md) while it is held. The keeper serializes the chunk once,
   with a CRC-32C, and the grapher (and a player that receives chunks) pulls it in pieces of at most
   `transfer_piece_bytes` (1 MiB) within its `transfer_ms`, checks the CRC, and answers within
   `attempt_ms`. A receiver with no free receive slot answers *busy*, and the keeper sends the chunk
   again after 1 s, doubling the wait up to 30 s.
2. **Persisted watermark and receipts.** For each story the grapher tracks how far the story is
   written to HDF5 with no gaps: the *persisted watermark*. The watermark alone cannot confirm every
   chunk: a chunk that arrives after the watermark has passed its range goes into a reopened past
   window or a separate file. So the grapher also tracks which receipts still have events that are
   not written. Every `watermark_report_interval_secs` it sends, to each keeper that contributed to
   a story, the story's watermark and its unwritten receipts, for every story where either changed.
   A window counts as written only once its file, its story directory and the manifest record that
   names it are synced, so a chunk the grapher confirms survives a power loss on the grapher node
   (see [Grapher fsync](./keeper-wal.md#grapher-fsync)).
3. **Free.** A keeper frees a chunk only when all of these hold:
   - the grapher acknowledged receiving the chunk;
   - the reported watermark has reached the end of the chunk;
   - the grapher reports the chunk's receipt as written. A restarted grapher starts numbering
     receipts again, so its reports never confirm a receipt the previous grapher process gave out;
   - `archive_visibility_delay_secs` have passed since the keeper learned the chunk is written, so
     players have had time to find the new archive file;
   - none of the chunk's events is still in the tail index that `playback` reads from;
   - the chunk is not waiting to be sent again.

   One case bypasses all of it: when a story is destroyed, the grapher reports it once with a
   watermark that means *dropped*, and its keepers free everything they hold for that story. The
   story's archive files are deleted and any chunk sent afterwards is refused, so those chunks can
   never be written and would otherwise be held for the life of the keeper process.
4. **Re-send.** A chunk whose send failed, or that is still unconfirmed after
   `watermark_resend_timeout_secs`, is sent again. That wait matters: each delivery gets its own
   receipt, and the grapher can only confirm one once it has written the window holding it, so a
   chunk sent again sooner loses the receipt it was waiting on and starts over. A send that got no
   answer in time (`CL_ERR_OUTCOME_UNCONFIRMED`) is tried again after the same 1 s to 30 s backoff
   as a busy answer; that retry does not transfer the chunk again, it collects the receipt the
   grapher gave the first delivery. A grapher that receives a chunk it has already written answers
   with the first receipt instead of writing the events twice, for `duplicate_receipt_hold_secs`
   (600 s) after it wrote them.

With the [keeper WAL](./keeper-wal.md) on, the same confirmation also releases the chunk's durable
events from the WAL, and a WAL segment is deleted once none of its events are pending.

Events leave a story's tail index when the story holds more than `tail_capacity` events there, or
when the story retires on the keeper: no client has it acquired and the keeper's
[wait for late events](./chronokeeper.md#sealing-follows-the-admission-floor) has passed (about 35 s
with the template). After that, `playback` no longer returns them from this keeper, and their chunks are freed
once the grapher confirms them and `archive_visibility_delay_secs` has passed.

A keeper decides chunk by chunk. If one keeper's chunk failed to reach the grapher, that keeper keeps
it and sends it again, however far other keepers' data has moved the watermark.

---

## Replay

For a replay of `[start, end)`, the player asks each keeper of the story for the events it still
holds in the range, the watermark it last received, and the oldest event time it holds. The boundary
`B` is the highest of those watermarks: the archive serves `[start, B)`, the keepers serve
`[B, end)`. While the grapher that sent the watermarks keeps running, everything below `B` is on
disk, and a keeper never frees a keeper partial chunk its own watermark does not cover, so every
event at or above `B` is still in some keeper's memory. If no answered keeper reports a watermark,
`B` is the oldest event time any keeper holds. A keeper that has freed its last keeper partial chunk of the story
still reports the watermark it last heard. A fetch that failed reports neither a watermark nor a
floor, and moves `B` neither way.

A keeper keeps its watermark in memory only. After a restart it reports 0 until the grapher's next
report, and it may already have freed archived events above `B`. When every keeper answered and one
reports that 0, the player reads the archive over the whole nonempty range instead of stopping at
`B`, and the reply stays complete unless a keeper reply was truncated or the archive read failed.
An empty range is not read. See [Range reads](./chronoplayer.md#range-reads).

A tail, which follows a story as it grows, uses the same split from its resume position and reads
the archive part in bounded steps; see [Tail reads](./chronoplayer.md#tail-reads).

- Events in a chunk the grapher has not yet confirmed written come from the keeper even below `B`,
  since the archive may not have them. So do events in a chunk confirmed less than
  `archive_visibility_delay_secs` ago, which covers a replay already under way when the confirmation
  arrives.
- The player finds the archive files through the [archive manifest](./hdf5-archive.md#archive-manifest),
  which the grapher appends to before it confirms a chunk written, and reads what the manifest gained
  just before each replay. A file is therefore findable by the time its keepers are told they may
  free the chunk.
- A replay sees an event once its chunk has sealed on the keeper (about `story_chunk_duration_secs`
  plus `ingest_late_bound_secs` after the chunk starts, or plus `acceptance_window_secs` with
  `ingest_window_mode` `off`), without waiting for the grapher to write it.
- A keeper that does not answer within 5 seconds is left out. Its watermark is then unknown, so the
  archive is read over the whole range rather than up to `B`, and the replay returns
  `CL_ERR_PARTIAL_RESULT`: events only that keeper held, and the grapher had not written, are
  missing and appear once they are persisted. A keeper's answer that hits the per-query cap of
  262,144 events, and an archive file that cannot be read, return the same status.
- The archive side reads every file written for a window. When keeper chunks for a window arrive after
  the grapher has written it, the grapher writes the window again to another file of the same window
  (see [HDF5 Archive](./hdf5-archive.md#layout)). Once the keepers free those chunks, that file is the
  only copy of their events.
- The player merges the archive's events with the keepers' and returns each event once, identified by
  time, client id and index. An event can reach it twice: from a keeper and from the archive when the
  grapher has written the keeper's chunk but the keeper has not received the report yet, or twice
  from the archive when a re-sent chunk was written to a second file. The second copy stays on disk.

---

## Failure behavior

| Situation | What happens |
|---|---|
| Grapher paused or unreachable for a while | Keepers keep the chunks they cannot deliver, warn once memory passes `retention_cap_mb`, and send them again when the grapher is back. No events are lost; a chunk that reached the grapher before the outage can be written twice, and a replay returns its events once. |
| Grapher restarts | The watermark and the receipts live in grapher memory and start over. Keepers send again the chunks they still hold, since the new process's reports confirm none of the old receipts; events both processes wrote are on disk twice and a replay returns them once. |
| An HDF5 write fails | The story's watermark stops advancing, and the receipts of the chunks in that write stay unconfirmed. Keepers keep the affected chunks and send them again until a write succeeds. |
| Keeper stopped with SIGTERM | The keeper unregisters from ChronoVisor and stops accepting events (a durable write then gets `CL_ERR_DURABILITY_UNAVAILABLE` and nothing is stored), seals what it holds, sends again every chunk the grapher has not acknowledged, and waits until the grapher confirms every chunk written or `shutdown_confirm_timeout_secs` passes. A chunk the grapher did acknowledge waits for its receipt on the same `watermark_resend_timeout_secs` timer as a running keeper. It logs any chunk still unconfirmed, writes the events still pending in its WAL to `<wal dir>/exit-summary` when the WAL is on, and exits. Stop the graphers only after the keepers have exited, and give a keeper more time to stop than `shutdown_confirm_timeout_secs`. |
| Keeper crashes | Accepted events in chunks that keeper held and the grapher had not yet written are lost. Events written durable to a keeper with the WAL on are not: restarted on the same WAL directory (`--restart-keeper`), the keeper reads them back and sends them to the grapher (see [Keeper WAL](./keeper-wal.md)). Chunks are not replicated across keepers. |
| Story destroyed before its last chunks are written | Those chunks are refused by the grapher and never written; its next report tells the keepers the story is gone and they free them. Their events are lost, which is what destroying a story means. A story destroyed on a grapher that has restarted, or through `destroy_chronicle` after the grapher retired the story's pipeline, is not reported: its keepers hold those chunks until they restart. |
| Story recreated under the same name right after a destroy | Story ids are a hash of chronicle and story name, so both incarnations share one id. If the new acquisition reaches the grapher before the drop report goes out, the drop is dropped and the old chunks stay retained; if the drop report reaches a keeper after it has sealed chunks for the new story, those are freed too. |

---

## Memory

Keeper memory grows while the grapher falls behind, since nothing is freed until it is written.
`retention_cap_mb` does not limit that: it logs a warning each time retained memory crosses it, and
drops nothing. Size keeper memory for the longest grapher outage you want to ride out. Durable writes
are the exception: above `durable_cap_mb` of chunks the grapher has not confirmed, a durable write
gets `CL_ERR_DURABILITY_FULL` and nothing is stored, until the keeper is back under three quarters of
the cap. Accepted writes are not refused.

Even with nothing wrong, a keeper holds roughly **116 seconds of ingest**: about 15 s until it seals
and ships a chunk (`story_chunk_duration_secs` + `ingest_late_bound_secs`), up to 90 s until the grapher
writes the window holding it (its own two windows), up to 1 s for the next watermark report, and `archive_visibility_delay_secs`.
The warning should mean the grapher is behind, not that the system is working, so set the cap above
that: about `3 × 116 s × peak per-keeper MB/s`. The template's `4096` suits a keeper taking around
10 MB/s.

A chunk also stays in memory for `archive_visibility_delay_secs` after it is confirmed written, so
a keeper holds about that many more seconds of its incoming data than it would otherwise.

While a story is recorded, up to `tail_capacity` of its events stay in memory for playback even
after they are written, together with the chunks holding them. They are released when the story
retires.

---

## Configuration

| Key | Component | Default | Meaning |
|---|---|---|---|
| `watermark_report_interval_secs` | grapher | `1` | How often the grapher sends changed watermarks and receipts to the keepers. |
| `watermark_resend_timeout_secs` | keeper | `300` | How long a keeper waits for a chunk to be confirmed written before sending it again. Keep it well above the grapher's `story_chunk_duration_secs` plus `acceptance_window_secs` (90 s in the template), or healthy chunks are sent twice. |
| `archive_visibility_delay_secs` | keeper | `10` | How long a keeper keeps a chunk, and serves its events to replays, after the grapher confirms it written. The grapher records the file in the archive manifest before it confirms, and a replay reads the manifest before it reads the archive, so this only covers a replay already under way when the confirmation arrives. `0` frees the chunk on confirmation. |
| `retention_cap_mb` | keeper | `4096` | Retained-memory level that triggers a warning; set it above the ~116 s of ingest a healthy keeper holds. `0` turns the warning off. |
| `shutdown_confirm_timeout_secs` | keeper | `150` | How long a keeper stopped with SIGTERM waits for the grapher to confirm its chunks written. Cover the grapher's `story_chunk_duration_secs` plus `acceptance_window_secs` (90 s in the template): a chunk that has just arrived is written only after both. `0` exits without waiting. |

All five live in the component's `DataStoreInternals` block; see
[Server Configuration](../configuration/server-configuration.md#datastoreinternals--story-chunk-tuning).
`tail_retention_secs` is gone: chunks are freed by the watermark, not by age.

Keepers send chunks only to the grapher by default (`single_endpoint_rdma_extractor`). The
`dual_endpoint_rdma_extractor`, which also sends each chunk to the player, still works but replay no
longer needs it.
