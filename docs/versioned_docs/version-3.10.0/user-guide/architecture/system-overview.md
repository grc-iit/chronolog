---
sidebar_position: 1
title: "System Overview"
---

# System Overview

ChronoLog is a distributed, tiered log storage system designed for High-Performance Computing (HPC) environments. It captures, sequences, and archives streams of timestamped **Events** — called **Stories** — without relying on a central sequencer. Each **Event** carries a physical timestamp assigned at the source, and ChronoLog's pipeline progressively merges and orders these **Events** as they move through storage tiers. The system is built on Thallium RPC with OFI transport and supports RDMA for high-throughput bulk data movement.

## Component Architecture

ChronoLog is composed of five main components, each running as an independent process:

| Component                                      | Role                                                                                                                                    | Typical deployment                             |
| ------------------------------------------------| -----------------------------------------------------------------------------------------------------------------------------------------| ------------------------------------------------|
| [**ChronoVisor**](./chronovisor.md)            | Orchestrator — client portal, metadata directory, process registry, load balancing                                                      | One per deployment, on a dedicated node        |
| [**ChronoKeeper**](./chronokeeper.md)          | Fast event ingestion — receives log events from clients, groups them into partial **StoryChunks**                                       | Many per deployment, on compute nodes          |
| [**ChronoGrapher**](./chronographer.md)        | Merge and archive — merges partial **StoryChunks** into complete ones, writes to persistent storage as HDF5 files                       | One per **Recording Group**, on a storage node |
| [**ChronoPlayer**](./chronoplayer.md)          | Read-back — serves story replay queries from the ChronoKeepers' memory and the HDF5 archives                                             | One per **Recording Group**, on a storage node |
| [**Client Library**](../../client/overview.md) | Application-facing API (`chronolog_client.h`) for connecting, creating **Chronicles**/**Stories**, recording events, and replaying data | Linked into client applications                |

## Recording Groups

A **Recording Group** is a logical grouping of recording processes that work together to handle a subset of the story recording workload:

- Each group contains **multiple ChronoKeepers**, **one ChronoGrapher**, and **one ChronoPlayer**.
- ChronoVisor assigns newly acquired **Stories** to a recording group chosen from the story id by rendezvous hashing over the active groups: stories spread evenly over the groups, and a story acquired again returns to the same group while the groups stay the same. A story keeps its group while any client holds it.
- All processes in a group register with ChronoVisor and send periodic heartbeat/statistics messages so that ChronoVisor can monitor group health and composition.
- A deployment can have multiple Recording Groups, allowing ChronoLog to scale horizontally by adding more groups.

## Data Flow

### Write path

<svg viewBox="0 0 720 200" width="100%" xmlns="http://www.w3.org/2000/svg" fontFamily="system-ui, sans-serif" role="img" aria-labelledby="write-path-title write-path-desc">
  <title id="write-path-title">Story acquisition and event writes</title>
  <desc id="write-path-desc">The client library acquires a story from ChronoVisor, which assigns a recording group and returns the keeper addresses. With the story handle, the client sends events directly to a keeper. The keeper sends sealed chunks to the grapher, which writes them to the HDF5 archive.</desc>
  <rect width="720" height="200" rx="10" fill="#1e2330"/>
  <g stroke="#c3e04d" strokeWidth="1.5" fill="none">
    <path d="M90 115 V50 H219 M214 45 L219 50 L214 55"/>
    <path d="M332 76 V99 H110 V115 M105 110 L110 115 L115 110"/>
    <path d="M166 149 H195 M190 144 L195 149 L190 154"/>
    <path d="M344 149 H373 M368 144 L373 149 L368 154"/>
    <path d="M522 149 H551 M546 144 L551 149 L546 154"/>
  </g>
  <g fill="#252b3b" stroke="#4a90a4">
    <rect x="220" y="22" width="276" height="54" rx="6"/>
    <rect x="18" y="115" width="148" height="66" rx="6"/>
    <rect x="196" y="115" width="148" height="66" rx="6"/>
    <rect x="374" y="115" width="148" height="66" rx="6"/>
    <rect x="552" y="115" width="148" height="66" rx="6"/>
  </g>
  <g fill="#c3e04d" fontSize="14" fontWeight="600" textAnchor="middle">
    <text x="358" y="44">ChronoVisor</text>
    <text x="92" y="139">Client library</text>
    <text x="270" y="139">ChronoKeeper</text>
    <text x="448" y="139">ChronoGrapher</text>
    <text x="626" y="139">HDF5 archive</text>
  </g>
  <g fill="#e4e7ed" fontSize="11" textAnchor="middle">
    <text x="155" y="43">AcquireStory</text>
    <text x="215" y="92">Keeper addresses and lease</text>
    <text x="358" y="62">Assigns a recording group and saves the hold</text>
    <text x="92" y="160">Sends events from</text>
    <text x="92" y="173">log_event()</text>
    <text x="270" y="160">Seals keeper partial</text>
    <text x="270" y="173">chunks of the story</text>
    <text x="448" y="160">Merges and writes</text>
    <text x="448" y="173">grapher chunks</text>
    <text x="626" y="160">Stores archived events</text>
  </g>
</svg>

1. The client calls `AcquireStory()`. ChronoVisor assigns the story to a recording group, starts recording as needed, saves the acquisition and returns keeper addresses and the lease.
2. The client calls `log_event()` on the story handle. The library timestamps the event and sends it directly to a keeper. Writes on an existing handle can continue during a [visor-only restart](./chronovisor.md#leases-and-visor-restart).
3. ChronoKeeper groups events into keeper partial chunks of the story. For a durable write (`LogEventOptions{Durability::Durable}`), it writes and syncs the event to the [keeper WAL](./keeper-wal.md) before returning `CL_SUCCESS`.
4. The keeper sends sealed partial chunks to ChronoGrapher and [keeps them until the grapher confirms the archive write](./durable-retention.md).
5. ChronoGrapher merges the partial chunks and writes the merged chunks to the HDF5 archive.

### Read path

<svg viewBox="0 0 720 470" width="100%" xmlns="http://www.w3.org/2000/svg" fontFamily="system-ui, sans-serif">
  <rect x="0" y="0" width="720" height="470" rx="10" fill="#1e2330"/>

  {/* Title */}
  <text x="360" y="20" textAnchor="middle" fill="#c3e04d" fontSize="10" fontWeight="600">READ PATH</text>

  {/* Client Application */}
  <rect x="110" y="36" width="500" height="44" rx="6" fill="#252b3b" stroke="#c3e04d" strokeWidth="1" strokeOpacity="0.5"/>
  <circle cx="126" cy="54" r="3" fill="#c3e04d" fillOpacity="0.8"/>
  <text x="134" y="58" fill="#c3e04d" fontSize="10" fontWeight="600">Client Application</text>
  <text x="126" y="72" fill="#9ca3b0" fontSize="7">ReplayStory(chronicle, story, start_time, end_time, events)</text>

  {/* Arrow 1 */}
  <line x1="360" y1="80" x2="360" y2="114" stroke="#c3e04d" strokeWidth="0.75" strokeOpacity="0.5"/>
  <polygon points="360,116 356,110 364,110" fill="#c3e04d" fillOpacity="0.5"/>

  {/* ChronoVisor */}
  <rect x="110" y="118" width="500" height="48" rx="6" fill="#252b3b" stroke="#c3e04d" strokeWidth="1" strokeOpacity="0.5"/>
  <circle cx="126" cy="136" r="3" fill="#c3e04d" fillOpacity="0.8"/>
  <text x="134" y="140" fill="#c3e04d" fontSize="10" fontWeight="600">Client query service</text>
  <text x="126" y="156" fill="#9ca3b0" fontSize="7">Sends the query to the ChronoPlayer of the story's Recording Group, whose address AcquireStory returned</text>

  {/* Arrow 2 */}
  <line x1="525" y1="166" x2="525" y2="210" stroke="#c3e04d" strokeWidth="0.75" strokeOpacity="0.5"/>
  <polygon points="525,212 521,206 529,206" fill="#c3e04d" fillOpacity="0.5"/>

  {/* ChronoPlayer container (dashed) */}
  <rect x="370" y="192" width="310" height="164" rx="8" fill="none" stroke="#4a90a4" strokeWidth="0.75" strokeDasharray="6,3" strokeOpacity="0.4"/>
  <text x="382" y="206" fill="#4a90a4" fontSize="8" fontWeight="600" fillOpacity="0.7">CHRONOPLAYER</text>

  {/* ChronoPlayer box */}
  <rect x="390" y="212" width="270" height="44" rx="6" fill="#252b3b" stroke="#c3e04d" strokeWidth="1" strokeOpacity="0.5"/>
  <circle cx="406" cy="228" r="3" fill="#c3e04d" fillOpacity="0.8"/>
  <text x="414" y="232" fill="#c3e04d" fontSize="10" fontWeight="600">ChronoPlayer</text>
  <text x="406" y="247" fill="#9ca3b0" fontSize="7">Queries the story's keepers and the archive</text>

  {/* Fork arrow left (crosses the player boundary to the keepers) */}
  <line x1="420" y1="256" x2="215" y2="296" stroke="#c3e04d" strokeWidth="0.75" strokeOpacity="0.5"/>
  <polygon points="213,298 217,291 220,298" fill="#c3e04d" fillOpacity="0.5"/>

  {/* Fork arrow right */}
  <line x1="525" y1="256" x2="525" y2="286" stroke="#c3e04d" strokeWidth="0.75" strokeOpacity="0.5"/>
  <polygon points="525,288 521,282 529,282" fill="#c3e04d" fillOpacity="0.5"/>

  {/* Keeper fetch (left branch, outside the player) */}
  <rect x="70" y="300" width="270" height="48" rx="6" fill="#252b3b" stroke="#c3e04d" strokeWidth="1" strokeOpacity="0.5"/>
  <circle cx="86" cy="318" r="3" fill="#c3e04d" fillOpacity="0.8"/>
  <text x="94" y="322" fill="#c3e04d" fontSize="9" fontWeight="600">ChronoKeepers (story_range_fetch)</text>
  <text x="86" y="338" fill="#9ca3b0" fontSize="7">Recent events still in keeper memory</text>

  {/* Archive Reading Agent (right branch, inside the player) */}
  <rect x="390" y="290" width="270" height="48" rx="6" fill="#252b3b" stroke="#c3e04d" strokeWidth="1" strokeOpacity="0.5"/>
  <circle cx="406" cy="308" r="3" fill="#c3e04d" fillOpacity="0.8"/>
  <text x="414" y="312" fill="#c3e04d" fontSize="9" fontWeight="600">Archive Reading Agent</text>
  <text x="406" y="328" fill="#9ca3b0" fontSize="7">Reads from HDF5 persistent storage</text>

  {/* Converge arrow left */}
  <line x1="205" y1="348" x2="355" y2="404" stroke="#c3e04d" strokeWidth="0.75" strokeOpacity="0.5"/>

  {/* Converge arrow right */}
  <line x1="525" y1="338" x2="365" y2="404" stroke="#c3e04d" strokeWidth="0.75" strokeOpacity="0.5"/>

  {/* Converge arrowhead */}
  <polygon points="360,406 356,400 364,400" fill="#c3e04d" fillOpacity="0.5"/>

  {/* Playback Response Transfer Agent */}
  <rect x="110" y="408" width="500" height="44" rx="6" fill="#252b3b" stroke="#c3e04d" strokeWidth="1" strokeOpacity="0.5"/>
  <circle cx="126" cy="426" r="3" fill="#c3e04d" fillOpacity="0.8"/>
  <text x="134" y="430" fill="#c3e04d" fontSize="10" fontWeight="600">Playback Response Transfer Agent</text>
  <text x="126" y="444" fill="#9ca3b0" fontSize="7">{"Bulk transfer back to client → merged, time-ordered event stream"}</text>
</svg>

For the most recent part of a range, the Player asks the story's ChronoKeepers, which hold every chunk until it is written, so recent events are served before they reach the archive tier.

## Communication Model

ChronoLog uses [Thallium](https://mochi.readthedocs.io/en/latest/thallium.html) as its RPC framework, layered on top of Mercury and OFI (OpenFabrics Interfaces). The default transport protocol is `ofi+tcp` (`ofi+sockets` up to 3.5.0); for clusters with RDMA support, `ofi+verbs` enables native RDMA. Every RPC has a deadline from the component's `RpcPolicy`; see [RPC Deadlines](../configuration/network-and-rpc.md#rpc-deadlines).

### Default service ports and provider IDs

| Service                     | Port | Provider ID |
| -----------------------------| ------| -------------|
| Visor Client Portal         | 5555 | 55          |
| Visor Keeper Registry       | 8888 | 88          |
| Keeper Recording Service    | 6666 | 66          |
| Keeper DataStore Admin      | 7777 | 77          |
| Keeper→Grapher Drain (RDMA) | 3333 | 33          |
| Grapher DataStore Admin     | 4444 | 44          |
| Player Playback Query       | 2525 | 25          |
| Player Recording Service    | 7878 | 78          |
| Player DataStore Admin      | 2222 | 22          |

### Registration and heartbeat protocol

1. Each Keeper, Grapher, and Player process starts by sending a **Register** RPC to ChronoVisor's Recording Process Registry Service (port 8888).
2. After registration, processes send periodic **Heartbeat/Statistics** messages so ChronoVisor can track liveness and load.
3. ChronoVisor maintains **DataStoreAdminClient** connections to every registered process and uses them to push **StartStoryRecording** / **StopStoryRecording** notifications when clients acquire or release stories.
4. A ChronoKeeper that registers again, after a restart, gets a **StartStoryRecording** for every story of its recording group that clients still hold.

## Key Concepts

| Term                | Definition                                                                                                                                                                                  |
| ---------------------| ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| **Chronicle**       | A named collection of Stories. Its attributes (indexing granularity, type) are reserved and not set by the client API.                                                                       |
| **Story**           | An individual, named log stream within a Chronicle. The unit of data acquisition — clients acquire and release stories.                                                                     |
| **StoryChunk**      | A time-range-bound container of log events for a single story. Defined by a start time and end time; events within are ordered by timestamp.                                                |
| **LogEvent**        | A single timestamped record: `{storyId, eventTime, clientId, eventIndex, logRecord}`.                                                                                                       |
| **StoryPipeline**   | The processing pipeline inside Keepers, Graphers, and Players that ingests events/chunks, orders them by time, groups them into StoryChunks, and retires completed chunks to the next tier. |
| **Recording Group** | A set of Keeper + Grapher + Player processes that collectively handle story recording for a subset of the workload.                                                                         |

For detailed data structure definitions, see the [Data Model](../data-model/overview.md) section.

## Tiered Storage Design

ChronoLog implements a three-tier storage hierarchy that progressively trades latency for capacity:

| Tier     | Location      | Component                    | Medium                         | Purpose                                      |
| ----------| ---------------| ------------------------------| --------------------------------| ----------------------------------------------|
| **Hot**  | Compute nodes | ChronoKeeper                 | In-memory (Story Pipeline), and the WAL on a local drive for durable writes | Fast event ingestion with sub-second latency, recent-data playback |
| **Warm** | Storage node  | ChronoGrapher                | In-memory (Story Pipeline)     | Chunk merging                                |
| **Cold** | Storage node  | ChronoGrapher                | HDF5 files on POSIX filesystem | Long-term persistent archive                 |

Data moves automatically from hot to cold:
- **Keepers** seal partial StoryChunks (10 seconds long in the template) once no more events of their time range can be admitted (see [Ingest Window](./chronokeeper.md#ingest-window)), or when the story stops recording and its pipeline retires.
- **Graphers** merge partials from all Keepers into complete StoryChunks and archive them to HDF5 files.
- **Players** do not serve recent events from their own memory: a replay reads the recent part of its range from the Keepers and the rest from the HDF5 archive. The player's Recording Service still accepts chunks that Keepers push with `dual_endpoint_rdma_extractor`, and its Data Store merges them into per-story StoryPipelines and discards them as they age. Replay and tail never read them. The Data Store's other job is the keeper roster of each story.

There is no per-Chronicle tiering policy: every Chronicle's events take this same path.

## Design Principles

- **Physical timestamps** — Events carry timestamps assigned at the source. There is no global sequencer; ordering is resolved progressively through the pipeline.
- **Double-buffering** — StoryPipelines use a two-deque pattern (active and passive queues) so that ingestion and extraction can proceed in parallel without blocking each other. The active deque receives new data while the passive deque is drained by sequencing/extraction threads; they swap atomically when conditions are met.
- **Parallelized ingestion** — Multiple ChronoKeepers per Recording Group accept events concurrently, distributing ingestion load across compute nodes.
- **Batch data movement** — Retired StoryChunks are transferred in bulk from Keepers to Graphers, amortizing RPC overhead.
- **RDMA-capable transport** — The Keeper→Grapher drain path uses Thallium's `tl::bulk`, which is a zero-copy RDMA transfer with an RDMA provider such as `ofi+verbs` and a copy over TCP with `ofi+tcp` or `ofi+sockets`. The receiver pulls a chunk in 1 MiB pieces (`transfer_piece_bytes`) and checks its CRC-32C.
- **Single-writer per tier** — Each Recording Group has exactly one Grapher and one Player, avoiding write conflicts at the merge and archive stages.

## Further Reading

- **Component deep-dives:** [ChronoVisor](./chronovisor.md) | [ChronoKeeper](./chronokeeper.md) | [ChronoGrapher](./chronographer.md) | [ChronoPlayer](./chronoplayer.md)
- **Durability:** [Durable Chunk Retention](./durable-retention.md) | [Keeper WAL and Durable Writes](./keeper-wal.md)
- **Playback:** [On-Demand Playback Architecture](./on-demand-tail-read.md)
- **Story tail:** [Tail reads](./chronoplayer.md#tail-reads)
- **Data Model:** [Overview](../data-model/overview.md)
