---
sidebar_position: 6
title: "On-Demand Playback"
---

# On-Demand Playback Architecture & Design

ChronoLog 3.1 introduces **On-Demand Keeper Playback** (`playback`), allowing client applications to query the most recent $N$ events of a story directly from ChronoKeeper in-memory buffers with millisecond-scale latency (~0.4 ms median, 1–5 ms at p90–p99), bypassing the persistent HDF5 tier and ChronoPlayer query service.

:::note Playback is not a tail
`playback(n)` returns the last $n$ events in keeper memory, with no resume position and no completeness claim. Two calls can overlap or leave a gap between them. To follow a story as it grows and read every event once, in event order, use `Client::TailStory` or `StoryTail` (3.8.0); see [Story Tail](../../client/cpp/api.md#story-tail) and [Tail reads](./chronoplayer.md#tail-reads).
:::

<svg viewBox="0 0 720 380" width="100%" xmlns="http://www.w3.org/2000/svg" fontFamily="system-ui, sans-serif">
  <rect x="0" y="0" width="720" height="380" rx="10" fill="#1e2330"/>

  {/* Title */}
  <text x="360" y="20" textAnchor="middle" fill="#c3e04d" fontSize="10" fontWeight="600">ON-DEMAND PLAYBACK IN-MEMORY ARCHITECTURE</text>

  {/* ChronoKeeper Memory container (left / center) */}
  <rect x="20" y="34" width="460" height="330" rx="8" fill="none" stroke="#4a90a4" strokeWidth="0.75" strokeDasharray="6,3" strokeOpacity="0.4"/>
  <text x="32" y="48" fill="#4a90a4" fontSize="8" fontWeight="600" fillOpacity="0.7">CHRONOKEEPER IN-MEMORY PIPELINE</text>

  {/* Ingestion Queue */}
  <rect x="36" y="58" width="428" height="48" rx="6" fill="#252b3b" stroke="#c3e04d" strokeWidth="1" strokeOpacity="0.5"/>
  <circle cx="52" cy="76" r="3" fill="#c3e04d" fillOpacity="0.8"/>
  <text x="60" y="80" fill="#c3e04d" fontSize="9" fontWeight="600">IngestionQueue / Memory Group</text>
  <text x="60" y="94" fill="#9ca3b0" fontSize="7">{"Receives log events via record_event RPC and buffers into memory chunks"}</text>

  {/* Arrow: Ingestion -> Active Timeline */}
  <line x1="250" y1="106" x2="250" y2="124" stroke="#c3e04d" strokeWidth="0.75" strokeOpacity="0.5"/>
  <polygon points="250,126 246,120 254,120" fill="#c3e04d" fillOpacity="0.6"/>
  <text x="256" y="118" fill="#9ca3b0" fontSize="6.5" fontStyle="italic">insert into StoryChunk</text>

  {/* storyTimelineMap (Active Timeline) */}
  <rect x="36" y="128" width="428" height="52" rx="6" fill="#252b3b" stroke="#c3e04d" strokeWidth="1" strokeOpacity="0.5"/>
  <circle cx="52" cy="148" r="3" fill="#c3e04d" fillOpacity="0.8"/>
  <text x="60" y="152" fill="#c3e04d" fontSize="9" fontWeight="600">storyTimelineMap (Active Timeline)</text>
  <text x="60" y="164" fill="#9ca3b0" fontSize="7">{"Open, active StoryChunks not yet sealed"}</text>
  <text x="60" y="174" fill="#4a90a4" fontSize="6.5">ActiveTailSource provides live provisional reads under sequencingMutex</text>

  {/* Arrow: Timeline -> KeeperChunkRetentionStore */}
  <line x1="250" y1="180" x2="250" y2="198" stroke="#c3e04d" strokeWidth="0.75" strokeOpacity="0.5"/>
  <polygon points="250,200 246,194 254,194" fill="#c3e04d" fillOpacity="0.6"/>
  <text x="256" y="192" fill="#9ca3b0" fontSize="6.5" fontStyle="italic">periodic seal (reject mode): seal bound reaches chunk end</text>

  {/* KeeperChunkRetentionStore (Per-Story Tail Index) */}
  <rect x="36" y="202" width="428" height="56" rx="6" fill="#252b3b" stroke="#c3e04d" strokeWidth="1" strokeOpacity="0.5"/>
  <circle cx="52" cy="222" r="3" fill="#c3e04d" fillOpacity="0.8"/>
  <text x="60" y="226" fill="#c3e04d" fontSize="9" fontWeight="600">KeeperChunkRetentionStore (Per-Story Tail Index)</text>
  <text x="60" y="238" fill="#9ca3b0" fontSize="7">{"In-memory index: EventSequence \u2192 StoryChunk* (zero-copy single payload)"}</text>
  <text x="60" y="248" fill="#9ca3b0" fontSize="6.5">{"Owns each sealed chunk until it is persisted; tail_capacity bounds the index"}</text>

  {/* Arrow: KeeperChunkRetentionStore -> Extraction Queue */}
  <line x1="250" y1="258" x2="250" y2="276" stroke="#c3e04d" strokeWidth="0.75" strokeOpacity="0.5"/>
  <polygon points="250,278 246,272 254,272" fill="#c3e04d" fillOpacity="0.6"/>
  <text x="256" y="270" fill="#9ca3b0" fontSize="6.5" fontStyle="italic">sent at seal</text>

  {/* StoryChunk Extraction Queue */}
  <rect x="36" y="280" width="428" height="48" rx="6" fill="#252b3b" stroke="#3a4050" strokeWidth="0.75"/>
  <circle cx="52" cy="298" r="3" fill="#c3e04d" fillOpacity="0.8"/>
  <text x="60" y="302" fill="#e4e7ed" fontSize="9" fontWeight="600">StoryChunk Extraction Queue</text>
  <text x="60" y="316" fill="#9ca3b0" fontSize="7">Sealed chunks sent via RDMA bulk transfer to ChronoGrapher</text>

  {/* === CLIENT PLAYBACK CONSUMER (Right Side) === */}
  <rect x="500" y="110" width="200" height="170" rx="8" fill="#252b3b" stroke="#c3e04d" strokeWidth="1" strokeOpacity="0.5"/>
  <circle cx="516" cy="130" r="3" fill="#c3e04d" fillOpacity="0.8"/>
  <text x="526" y="134" fill="#c3e04d" fontSize="9.5" fontWeight="600">Client Playback</text>
  <text x="516" y="148" fill="#e4e7ed" fontSize="8">{"StoryHandle::playback(N)"}</text>
  <text x="516" y="160" fill="#9ca3b0" fontSize="7">Two-Phase Scatter/Gather</text>

  <rect x="512" y="172" width="176" height="42" rx="4" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <text x="600" y="186" textAnchor="middle" fill="#c3e04d" fontSize="7" fontWeight="600">KeeperTailReader</text>
  <text x="600" y="198" textAnchor="middle" fill="#9ca3b0" fontSize="6">Phase 1: Scatter Sequence Keys</text>
  <text x="600" y="206" textAnchor="middle" fill="#9ca3b0" fontSize="6">Phase 2: Gather Winning Payloads</text>

  <rect x="512" y="222" width="176" height="46" rx="4" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <text x="600" y="236" textAnchor="middle" fill="#e4e7ed" fontSize="7">Direct RAM Access</text>
  <text x="600" y="246" textAnchor="middle" fill="#c3e04d" fontSize="6.5">~0.4 ms median · 1–5 ms p90–p99</text>
  <text x="600" y="256" textAnchor="middle" fill="#9ca3b0" fontSize="6">Bypasses Player and HDF5 disks</text>

  {/* Connecting Arrows to Client */}
  {/* KeeperChunkRetentionStore -> Client (Sealed Playback) */}
  <line x1="464" y1="230" x2="498" y2="230" stroke="#c3e04d" strokeWidth="0.85" strokeOpacity="0.7"/>
  <polygon points="500,230 494,226 494,234" fill="#c3e04d" fillOpacity="0.8"/>
  <text x="482" y="222" textAnchor="middle" fill="#c3e04d" fontSize="6" fontWeight="600">Sealed Playback</text>

  {/* Active Timeline -> Client (Live Playback) */}
  <path d="M 464,154 L 485,154 L 485,185 L 498,185" fill="none" stroke="#4a90a4" strokeWidth="0.8" strokeDasharray="4,3" strokeOpacity="0.8"/>
  <polygon points="500,185 494,181 494,189" fill="#4a90a4" fillOpacity="0.8"/>
  <text x="482" y="176" textAnchor="middle" fill="#4a90a4" fontSize="6" fontStyle="italic">live_tail_read</text>

</svg>

The figure shows the default `reject` mode, where the keeper's periodic sealing pass seals a keeper
partial chunk once the seal bound reaches its end. With `off` the pass seals by the decay grace instead
(see [`off` mode](./chronokeeper.md#off-mode)), and a pipeline that retires seals its remaining chunks
even when the bound has not reached their ends (see
[Sealing follows the admission floor](./chronokeeper.md#sealing-follows-the-admission-floor)).

---

## 1. Motivation & Architecture Overview

`Client::ReplayStory` asks the **ChronoPlayer** for a time range. The player reads archived events from
HDF5 and fetches the events that are not archived yet from the keepers. In a Release build on one
host with an idle player, an archive replay took about 5 to 50 ms for up to 10,000 events.

Many real-time use cases — such as live dashboards, monitoring alerts, stream processing, and rapid failover recovery — only need the **last $N$ events** produced by a story. 

On-Demand Playback provides:
- **Direct Client $\leftrightarrow$ Keeper Communication**: Clients communicate directly with the story's assigned ChronoKeepers via lightweight Thallium RPCs. No ChronoPlayer or ChronoVisor is in the read path.
- **Zero-Copy In-Memory Indexing**: Events are indexed directly by their memory pointers in the sealed chunks the keeper retains until they are persisted.
- **Two-Phase Scatter/Gather Protocol**: Minimal network transfer — at most $N$ payloads cross the wire across the entire keeper group.
- **Writer-Mode Compatibility**: Clients instantiated in writer-only mode (`ClientPortalServiceConf` only) can call playback without configuring query endpoints.

:::tip Trying it without writing code
The interactive CLI exposes this path as `-p <num_events>`, which plays back the Story you currently hold:

```text
-a -s my_chronicle my_story
-p 10
```

See the [CLI API Reference](../../client/cli/api.md). Remember that an Event is only visible once its chunk seals, which with the template is normally 5–16 s after the Event's timestamp (or enable `live_tail_read`). That is not a limit from write to visibility: an Event stamped 25 s ahead of the keeper's clock can take about 40 s.
:::

---

## 2. In-Memory Retention & Single Payload Model

In ChronoKeeper, when a `StoryChunk` [seals](./chronokeeper.md#sealing-follows-the-admission-floor), `KeeperChunkRetentionStore` takes ownership of it: it indexes the chunk's events for playback and sends the chunk to ChronoGrapher at once.

<svg viewBox="0 0 720 260" width="100%" xmlns="http://www.w3.org/2000/svg" fontFamily="system-ui, sans-serif">
  <rect x="0" y="0" width="720" height="260" rx="10" fill="#1e2330"/>

  {/* Title */}
  <text x="360" y="20" textAnchor="middle" fill="#c3e04d" fontSize="10" fontWeight="600">RETENTION STORE SINGLE-PAYLOAD INDEXING MODEL</text>

  {/* Top: KeeperChunkRetentionStore (Index Map) */}
  <rect x="30" y="36" width="660" height="106" rx="6" fill="#252b3b" stroke="#c3e04d" strokeWidth="1" strokeOpacity="0.5"/>
  <circle cx="46" cy="52" r="3" fill="#c3e04d" fillOpacity="0.8"/>
  <text x="54" y="56" fill="#c3e04d" fontSize="9" fontWeight="600">KeeperChunkRetentionStore (Per Story Index)</text>
  <text x="280" y="56" fill="#9ca3b0" fontSize="7">{"Sorted Index: std::map<EventSequence, StoryChunk*> (Key lookup in O(log K))"}</text>

  {/* Table Headers */}
  <rect x="46" y="66" width="310" height="20" rx="3" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <text x="201" y="79" textAnchor="middle" fill="#c3e04d" fontSize="7" fontWeight="600">{"EventSequence Key (time, client_id, index)"}</text>

  <rect x="364" y="66" width="310" height="20" rx="3" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <text x="519" y="79" textAnchor="middle" fill="#4a90a4" fontSize="7" fontWeight="600">{"Retained Chunk Pointer (StoryChunk*)"}</text>

  {/* Table Row 1 */}
  <rect x="46" y="90" width="310" height="20" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <text x="201" y="103" textAnchor="middle" fill="#e4e7ed" fontSize="6.5">{"(1700000000100, 101, 1)"}</text>

  <rect x="364" y="90" width="310" height="20" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <text x="519" y="103" textAnchor="middle" fill="#4a90a4" fontSize="6.5">{"Chunk A (0x7f8a1000)"}</text>

  {/* Table Row 2 */}
  <rect x="46" y="114" width="310" height="20" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <text x="201" y="127" textAnchor="middle" fill="#e4e7ed" fontSize="6.5">{"(1700000000300, 102, 1)"}</text>

  <rect x="364" y="114" width="310" height="20" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <text x="519" y="127" textAnchor="middle" fill="#4a90a4" fontSize="6.5">{"Chunk B (0x7f8a2000)"}</text>

  {/* Pointers Down to Chunks */}
  <line x1="450" y1="134" x2="220" y2="168" stroke="#4a90a4" strokeWidth="0.75" strokeDasharray="3,2" strokeOpacity="0.7"/>
  <polygon points="218,170 226,166 222,160" fill="#4a90a4" fillOpacity="0.7"/>

  <line x1="580" y1="134" x2="520" y2="168" stroke="#4a90a4" strokeWidth="0.75" strokeDasharray="3,2" strokeOpacity="0.7"/>
  <polygon points="518,170 526,166 522,160" fill="#4a90a4" fillOpacity="0.7"/>

  {/* Bottom: Retained StoryChunks with Event Payloads */}
  {/* Chunk A */}
  <rect x="30" y="172" width="320" height="74" rx="6" fill="#252b3b" stroke="#4a90a4" strokeWidth="1" strokeOpacity="0.5"/>
  <circle cx="46" cy="188" r="3" fill="#4a90a4" fillOpacity="0.8"/>
  <text x="54" y="192" fill="#4a90a4" fontSize="8" fontWeight="600">{"Retained StoryChunk A (0x7f8a1000)"}</text>
  <text x="210" y="192" fill="#9ca3b0" fontSize="6.5">retained until persisted</text>

  <rect x="42" y="202" width="140" height="32" rx="3" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <text x="112" y="216" textAnchor="middle" fill="#e4e7ed" fontSize="6.5">LogEvent 1</text>
  <text x="112" y="226" textAnchor="middle" fill="#9ca3b0" fontSize="5.5">"payload byte sequence"</text>

  <rect x="194" y="202" width="140" height="32" rx="3" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <text x="264" y="216" textAnchor="middle" fill="#e4e7ed" fontSize="6.5">LogEvent 2</text>
  <text x="264" y="226" textAnchor="middle" fill="#9ca3b0" fontSize="5.5">"payload byte sequence"</text>

  {/* Chunk B */}
  <rect x="370" y="172" width="320" height="74" rx="6" fill="#252b3b" stroke="#4a90a4" strokeWidth="1" strokeOpacity="0.5"/>
  <circle cx="386" cy="188" r="3" fill="#4a90a4" fillOpacity="0.8"/>
  <text x="394" y="192" fill="#4a90a4" fontSize="8" fontWeight="600">{"Retained StoryChunk B (0x7f8a2000)"}</text>
  <text x="550" y="192" fill="#9ca3b0" fontSize="6.5">retained until persisted</text>

  <rect x="382" y="202" width="140" height="32" rx="3" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <text x="452" y="216" textAnchor="middle" fill="#e4e7ed" fontSize="6.5">LogEvent 3</text>
  <text x="452" y="226" textAnchor="middle" fill="#9ca3b0" fontSize="5.5">"payload byte sequence"</text>

  <rect x="534" y="202" width="140" height="32" rx="3" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <text x="604" y="216" textAnchor="middle" fill="#e4e7ed" fontSize="6.5">LogEvent 4</text>
  <text x="604" y="226" textAnchor="middle" fill="#9ca3b0" fontSize="5.5">"payload byte sequence"</text>

</svg>

- **Single Payload Footprint**: `KeeperChunkRetentionStore` maintains a sorted map `EventSequence -> StoryChunk*`. The actual `LogEvent` payload resides solely in the `StoryChunk`'s map node accessed via `StoryChunk::findEvent()`.
- **Freed once persisted**: A chunk is sent to ChronoGrapher when it seals, but stays in keeper memory until ChronoGrapher confirms its events are written to HDF5 and no tail-index entry points at it. See [Durable Chunk Retention](./durable-retention.md).

---

## 3. Two-Phase Scatter/Gather Protocol

A story's events are striped across its assigned ChronoKeepers. To gather the global last $N$ events without transferring redundant payloads, the client executes a two-phase protocol:

<svg viewBox="0 0 720 520" width="100%" xmlns="http://www.w3.org/2000/svg" fontFamily="system-ui, sans-serif">
  <rect x="0" y="0" width="720" height="520" rx="10" fill="#1e2330"/>

  {/* Title */}
  <text x="360" y="20" textAnchor="middle" fill="#c3e04d" fontSize="10" fontWeight="600">TWO-PHASE SCATTER / GATHER PLAYBACK PROTOCOL</text>

  {/* Actor Columns */}
  {/* Lifelines */}
  <line x1="80"  y1="64" x2="80"  y2="490" stroke="#3a4050" strokeWidth="0.75" strokeDasharray="4,3"/>
  <line x1="270" y1="64" x2="270" y2="490" stroke="#3a4050" strokeWidth="0.75" strokeDasharray="4,3"/>
  <line x1="470" y1="64" x2="470" y2="490" stroke="#3a4050" strokeWidth="0.75" strokeDasharray="4,3"/>
  <line x1="630" y1="64" x2="630" y2="490" stroke="#3a4050" strokeWidth="0.75" strokeDasharray="4,3"/>

  {/* Actor Boxes */}
  {/* Client App */}
  <rect x="25" y="34" width="110" height="30" rx="5" fill="#252b3b" stroke="#c3e04d" strokeWidth="1" strokeOpacity="0.6"/>
  <text x="80" y="53" textAnchor="middle" fill="#c3e04d" fontSize="8" fontWeight="600">Client App</text>

  {/* KeeperTailReader */}
  <rect x="205" y="34" width="130" height="30" rx="5" fill="#252b3b" stroke="#c3e04d" strokeWidth="1" strokeOpacity="0.6"/>
  <text x="270" y="53" textAnchor="middle" fill="#c3e04d" fontSize="8" fontWeight="600">KeeperTailReader</text>

  {/* ChronoKeeper 1 */}
  <rect x="410" y="34" width="120" height="30" rx="5" fill="#252b3b" stroke="#4a90a4" strokeWidth="1" strokeOpacity="0.6"/>
  <text x="470" y="53" textAnchor="middle" fill="#4a90a4" fontSize="8" fontWeight="600">ChronoKeeper 1</text>

  {/* ChronoKeeper 2 */}
  <rect x="570" y="34" width="120" height="30" rx="5" fill="#252b3b" stroke="#4a90a4" strokeWidth="1" strokeOpacity="0.6"/>
  <text x="630" y="53" textAnchor="middle" fill="#4a90a4" fontSize="8" fontWeight="600">ChronoKeeper 2</text>

  {/* 1. App calls playback(N) */}
  <line x1="80" y1="84" x2="266" y2="84" stroke="#c3e04d" strokeWidth="0.8"/>
  <polygon points="268,84 262,80 262,88" fill="#c3e04d"/>
  <text x="175" y="78" textAnchor="middle" fill="#e4e7ed" fontSize="7">{"playback(N, events)"}</text>

  {/* Phase 1 Box (Scatter: Concurrent Key Lookup) */}
  <rect x="180" y="98" width="510" height="114" rx="6" fill="#1e2330" fillOpacity="0.6" stroke="#4a90a4" strokeWidth="0.75" strokeDasharray="5,3" strokeOpacity="0.4"/>
  <text x="195" y="112" fill="#4a90a4" fontSize="7" fontWeight="600">{"Phase 1 (Scatter): Concurrent Key Lookup (both phases share tail_ms, 5000 ms)"}</text>

  {/* TR -> K1 tail_get_sequences */}
  <line x1="270" y1="126" x2="466" y2="126" stroke="#c3e04d" strokeWidth="0.75" strokeOpacity="0.8"/>
  <polygon points="468,126 462,122 462,130" fill="#c3e04d"/>
  <text x="365" y="121" textAnchor="middle" fill="#c3e04d" fontSize="6.5">tail_get_sequences(story_id, N)</text>

  {/* TR -> K2 tail_get_sequences */}
  <line x1="270" y1="146" x2="626" y2="146" stroke="#c3e04d" strokeWidth="0.75" strokeOpacity="0.8"/>
  <polygon points="628,146 622,142 622,150" fill="#c3e04d"/>
  <text x="445" y="141" textAnchor="middle" fill="#c3e04d" fontSize="6.5">tail_get_sequences(story_id, N)</text>

  {/* K1 -> TR response */}
  <line x1="470" y1="168" x2="274" y2="168" stroke="#9ca3b0" strokeWidth="0.75" strokeDasharray="3,2"/>
  <polygon points="272,168 278,164 278,172" fill="#9ca3b0"/>
  <text x="370" y="163" textAnchor="middle" fill="#9ca3b0" fontSize="6.5">{"up to N EventSequence keys"}</text>

  {/* K2 -> TR response */}
  <line x1="630" y1="190" x2="274" y2="190" stroke="#9ca3b0" strokeWidth="0.75" strokeDasharray="3,2"/>
  <polygon points="272,190 278,186 278,194" fill="#9ca3b0"/>
  <text x="450" y="185" textAnchor="middle" fill="#9ca3b0" fontSize="6.5">{"up to N EventSequence keys"}</text>

  {/* Global Selection Box on KeeperTailReader */}
  <rect x="200" y="222" width="140" height="42" rx="4" fill="#252b3b" stroke="#c3e04d" strokeWidth="0.75" strokeOpacity="0.7"/>
  <text x="270" y="236" textAnchor="middle" fill="#c3e04d" fontSize="6.5" fontWeight="600">Client Key Selection</text>
  <text x="270" y="247" textAnchor="middle" fill="#e4e7ed" fontSize="6">Sort all keys globally</text>
  <text x="270" y="256" textAnchor="middle" fill="#9ca3b0" fontSize="6">Select top N; group by keeper</text>

  {/* Phase 2 Box (Gather: Fetch Winning Payloads) */}
  <rect x="180" y="272" width="510" height="116" rx="6" fill="#1e2330" fillOpacity="0.6" stroke="#4a90a4" strokeWidth="0.75" strokeDasharray="5,3" strokeOpacity="0.4"/>
  <text x="195" y="286" fill="#4a90a4" fontSize="7" fontWeight="600">{"Phase 2 (Gather): Fetch Winning Payloads (At Most N Payloads Across Group)"}</text>

  {/* TR -> K1 tail_get_events */}
  <line x1="270" y1="302" x2="466" y2="302" stroke="#c3e04d" strokeWidth="0.75" strokeOpacity="0.8"/>
  <polygon points="468,302 462,298 462,306" fill="#c3e04d"/>
  <text x="365" y="297" textAnchor="middle" fill="#c3e04d" fontSize="6.5">tail_get_events(story_id, seqs_K1)</text>

  {/* TR -> K2 tail_get_events */}
  <line x1="270" y1="324" x2="626" y2="324" stroke="#c3e04d" strokeWidth="0.75" strokeOpacity="0.8"/>
  <polygon points="628,324 622,320 622,328" fill="#c3e04d"/>
  <text x="445" y="319" textAnchor="middle" fill="#c3e04d" fontSize="6.5">tail_get_events(story_id, seqs_K2)</text>

  {/* K1 -> TR response */}
  <line x1="470" y1="348" x2="274" y2="348" stroke="#9ca3b0" strokeWidth="0.75" strokeDasharray="3,2"/>
  <polygon points="272,348 278,344 278,352" fill="#9ca3b0"/>
  <text x="370" y="343" textAnchor="middle" fill="#9ca3b0" fontSize="6.5">LogEvent payloads for winning keys</text>

  {/* K2 -> TR response */}
  <line x1="630" y1="370" x2="274" y2="370" stroke="#9ca3b0" strokeWidth="0.75" strokeDasharray="3,2"/>
  <polygon points="272,370 278,366 278,374" fill="#9ca3b0"/>
  <text x="450" y="365" textAnchor="middle" fill="#9ca3b0" fontSize="6.5">LogEvent payloads for winning keys</text>

  {/* Deduplicate & Assemble Box on KeeperTailReader */}
  <rect x="200" y="398" width="140" height="38" rx="4" fill="#252b3b" stroke="#c3e04d" strokeWidth="0.75" strokeOpacity="0.7"/>
  <text x="270" y="412" textAnchor="middle" fill="#c3e04d" fontSize="6.5" fontWeight="600">Assemble &amp; Deduplicate</text>
  <text x="270" y="423" textAnchor="middle" fill="#9ca3b0" fontSize="6">{"std::map<EventSequence, Event>"}</text>

  {/* Return std::vector<Event> to App */}
  <line x1="270" y1="450" x2="84" y2="450" stroke="#c3e04d" strokeWidth="0.85"/>
  <polygon points="82,450 88,446 88,454" fill="#c3e04d"/>
  <text x="175" y="444" textAnchor="middle" fill="#e4e7ed" fontSize="7">{"std::vector<Event> (ascending order)"}</text>

  {/* Bottom Summary Annotation */}
  <text x="360" y="482" textAnchor="middle" fill="#9ca3b0" fontSize="6.5" fontStyle="italic">{"Bounded latency (max keeper time) \u2022 At most N payloads over wire \u2022 No redundant payload transfer"}</text>
</svg>

### Phase 1 — Scatter (Keys Only)
1. The client issues asynchronous `tail_get_sequences(story_id, n)` RPCs to the keepers assigned to the story, in waves of as many as it has free RPC slots (two), so two keepers are asked at once and a story with more keepers is read two at a time.
2. Each keeper queries `KeeperChunkRetentionStore::getTailSequences` and returns up to $n$ newest `EventSequence` keys (each a tuple of `(chrono_time, clientId, index)`).
3. Within a wave, latency is bounded by the slower keeper rather than the sum. Both phases share one `tail_ms` budget (5 s by default), and each RPC is capped at `attempt_ms` and the time left, so a keeper that does not answer cannot hold the read past the budget. A keeper that fails returns `CL_ERR_PARTIAL_RESULT` with what the others gave, and gives its slot back.

### Selection
The client merges all returned keys into a single globally-ordered collection, picks the largest $N$ sequences, and groups them by their owning keeper.

### Phase 2 — Gather (Payloads for Winners Only)
1. The client issues `tail_get_events(story_id, selected_seqs)` RPCs to each keeper that holds winning keys, in the same waves, within what is left of `tail_ms`.
2. Each keeper retrieves the specific `LogEvent` payloads using `KeeperChunkRetentionStore::getTailEvents`.
3. The client inserts returned events into a `std::map<EventSequence, Event>` to ensure cross-keeper deduplication and ascending ordering, returning a `std::vector<Event>`.

**Network Guarantee**: At most $N$ event payloads are transmitted across the network, independent of the number of keepers in the recording group. Fewer cross when the keepers hold fewer than $N$ events or a selected event leaves the tail index before Phase 2.

---

## 4. Retention and Memory Bounds

Archival no longer waits for the tail: every chunk is sent to ChronoGrapher as soon as it seals, and stays in keeper memory until ChronoGrapher confirms it is written to HDF5 (see [Durable Chunk Retention](./durable-retention.md)). The tail index is bounded on its own:

1. **Capacity Eviction (`tail_capacity`, default 65536)**:
   When a story's tail index holds more events than `tail_capacity`, the oldest entries leave the index. That only shortens the tail `playback` can return; the chunk itself is freed once it is also persisted and `archive_visibility_delay_secs` has passed (see [Durable Chunk Retention](./durable-retention.md)).
2. **Release at Retirement**:
   When a story retires on the keeper (no client has it acquired and the keeper's wait for late events has passed), its whole tail index is released and `playback` returns nothing more from this keeper. A low-volume story that never fills `tail_capacity` therefore keeps its last events in memory only while it is recorded.
3. **After a Keeper Restart**:
   A restarted keeper's tail index starts empty. The durable events it recovers from its [WAL](./keeper-wal.md) are sent to ChronoGrapher and returned by a replay, but `playback` does not return them.
3. **No Time-Based Age-Out**:
   `tail_retention_secs` is removed. A low-volume story is archived anyway, because its chunks are sent at seal.
3. **Between the Two Phases**:
   Sequences returned by Phase 1 are not pinned. If new events push a sequence out of the tail index before Phase 2 arrives, Phase 2 skips it and the read returns fewer than $N$ events.
4. **Shutdown Wait (`waitUntilDurable`)**:
   During clean shutdown, before the extraction threads stop, the keeper sends again every chunk ChronoGrapher has not acknowledged and waits until ChronoGrapher confirms every chunk written, or `shutdown_confirm_timeout_secs` passes.

---

## 5. Live Reads from Unsealed Chunks (`live_tail_read`)

By default, events become visible in `playback()` once their chunk seals (with `ingest_window_mode` `reject`, about `story_chunk_duration_secs + ingest_late_bound_secs` after the chunk starts, so normally 5–16 s after an event's timestamp with the template). For latency-critical streaming applications, ChronoKeeper provides the optional **`live_tail_read`** setting. It also lets a ChronoPlayer replay fetch events from the keeper's open chunks; those provisional events do not advance `complete_through`. `TailStory` continues to read sealed events only. See [ReplayInfo](../../client/cpp/api.md#replayinfo) and [Story Tail](../../client/cpp/api.md#story-tail).

- **Mechanism**: `KeeperStoryPipeline` implements the `ActiveTailSource` interface, registering with `KeeperChunkRetentionStore`. When enabled, `getTailSequences` merges event identities from two sources: up to $n$ of the newest from the sealed tail index and up to $n$ of the newest from the unsealed active timeline (`storyTimelineMap`). It removes duplicates and keeps the newest $n$ in ascending order. When `getTailEvents` cannot find an identity in the sealed index, it falls back to `findActiveEvent()` under `sequencingMutex`.
- **Visibility delay**. Replay can miss an acknowledged event for up to about
  1 s until the keeper's next collection pass puts it in the open chunk, where
  replay can read it before the chunk seals. The same collection delay applies
  to live playback.
- **Provisional Ordering**: Because events of an open chunk arrive out of order from distributed clients, active window reads are provisional (a late event may sort behind an already-seen event until sealed).

---

## 6. Orphan Event & Chunk Recovery

To prevent data loss when stories are released, retired, or unhooked:
- **Keeper Orphan Recovery (`sealOrphanedEvents`)**: Client events that arrive when the story has no pipeline, for example after it retired, and that are inside the [ingest window](./chronokeeper.md#ingest-window) are rescued from `IngestionQueue`'s orphan queue, sealed into a recovery `StoryChunk` with retained chronicle/story names, and sent for archival. A story the keeper has never started has no names to seal with, so its events stay buffered until a start supplies them.
- **Grapher Orphan Adoption (`adoptOrphanChunks`)**: If ChronoGrapher receives an orphan chunk for an unregistered story, it adopts the chunk, instantiates a temporary pipeline using the chunk's embedded metadata, archives it to HDF5, and schedules graceful retirement.

---

## 7. Performance Characteristics

| Metric | Replay (`ReplayStory`) | Playback (`playback`) | Live Keeper Reads (`live_tail_read = true`) |
|---|---|---|---|
| **Query Latency** | About 5 to 50 ms for up to 10,000 archived events (Release build, one host, idle player) | **~0.4 ms median, 1–5 ms p90–p99** (keeper RAM) | **~0.4 ms median, 1–5 ms p90–p99** (keeper RAM) |
| **Visibility Delay** | After chunk seal by default. When `live_tail_read` is on, replay can read open events after the next keeper collection pass (up to about 1 s after acknowledgment). | After chunk seal by default | **~0.5 s mean, ~1 s max** (one keeper collection pass) |
| **Network Overhead** | Full range transfer via Player | At most $N$ payloads | Depends on reads; playback sends at most $N$ payloads |
| **Consistency** | Archive and sealed events are final; open keeper events are provisional | Strictly ordered / final by default; open events are provisional when enabled | Provisional until the chunk seals |

## Filtered read limits

These limits apply to `ReplayStory`, `TailStory`, `StoryTail` and `FindLinksTo`. `playback` takes no filter.

For replay and link lookup, an empty result means no match in the requested range only when
the status is `CL_SUCCESS` and `complete_through` has reached `end`.

- Comparisons are byte for byte. A condition for `oom` matches only `oom`. There is no case
  folding or Unicode normalization.
- A filter saves network traffic and client work. ChronoPlayer still reads the archive files
  needed for the range it scans, including files with no matches.
- The writer supplies `actor`. ChronoLog accepts it without verifying the writer's identity.
- The reading client must acquire each story before reading it.
- All servers and clients in a deployment must run the same version.
- The keeper cap for replay is 262,144 matches. For tail, `max_events` counts matches and is
  clamped to 1 through 262,144. A filtered tail can also stop once the player has scanned
  262,144 archive records. It finishes all files with the same start time before stopping.
  The next position can advance to the next file start even if the page is empty. Resume
  from the returned position.
- The default fetch budget is 5 s for all keepers of the story, fetched two at a time.
  For a scan of records with 64 attributes and a 256-term attribute filter, the measured rate
  puts a full 5 s budget at about 230,000 events after the tail position. With three or more
  keepers, later waves have less time and can hit the deadline with fewer events.
  The keeper ends a filtered scan when its time is up and discards any matches it found.
  A keeper that times out or reports an expired scan is listed as `NO_ANSWER` in `holding_back`.
  Replay returns a partial result. The tail stalls at the same position with `CL_SUCCESS`
  if no keeper reports `mode_off`.
  If the scan times out, use fewer filter values or read without a filter and check the
  events in the client. For replay, you can also read a shorter range.
