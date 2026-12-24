---
sidebar_position: 1
title: "System Overview"
---

# System Overview

ChronoLog is a distributed, tiered log storage system designed for High-Performance Computing (HPC) environments. It captures, sequences, and archives streams of timestamped **Events** — called **Stories** — without relying on a central sequencer. Each **Event** carries a physical timestamp assigned at the source, and ChronoLog's pipeline progressively merges and orders these **Events** as they move through storage tiers. The system is built on Thallium RPC with OFI transport and supports RDMA for high-throughput bulk data movement.

## Component Architecture

ChronoLog is composed of four server processes and a client library:

| Component                                      | Role                                                                                                                                    | Typical deployment                             |
| ------------------------------------------------| -----------------------------------------------------------------------------------------------------------------------------------------| ------------------------------------------------|
| [**ChronoVisor**](./chronovisor.md)            | Orchestrator — client portal, metadata directory, process registry, load balancing                                                      | One per deployment, on a dedicated node        |
| [**ChronoKeeper**](./chronokeeper.md)          | Fast event ingestion — receives log events from clients, groups them into partial **StoryChunks**                                       | Many per deployment, on compute nodes          |
| [**ChronoGrapher**](./chronographer.md)        | Merge and archive — merges received partial **StoryChunks**, writes to persistent storage as HDF5 files                       | One per **Recording Group**, on a storage node |
| [**ChronoPlayer**](./chronoplayer.md)          | Read-back — serves story replay queries from the HDF5 archive and, for recent data, the story's ChronoKeepers                                                      | One per **Recording Group**, on a storage node |
| [**Client Library**](../../client/overview.md) | Application-facing API (`chronolog_client.h`) for connecting, creating **Chronicles**/**Stories**, recording events, and replaying data | Linked into client applications                |

## Recording Groups

A **Recording Group** is a logical grouping of recording processes that work together to handle a subset of the story recording workload:

- Each group contains **one or more ChronoKeepers**, **one ChronoGrapher**, and **one ChronoPlayer**.
- ChronoVisor assigns newly acquired **Stories** to a recording group chosen from the story id by rendezvous hashing over the active groups: stories spread evenly over the groups, and a story acquired again returns to the same group while the groups stay the same. A story keeps its group while any client holds it.
- All processes in a group register with ChronoVisor and send periodic heartbeat/statistics messages so that ChronoVisor can monitor group health and composition.
- A deployment can have multiple Recording Groups, allowing ChronoLog to scale horizontally by adding more groups.

## Data Flow

### Write path

<svg viewBox="0 0 800 147" width="100%" xmlns="http://www.w3.org/2000/svg" fontFamily="system-ui, sans-serif">
  <rect x="0" y="0" width="800" height="147" rx="10" fill="#1e2330"/>

  {/* Title */}
  <text x="400" y="20" textAnchor="middle" fill="#c3e04d" fontSize="10" fontWeight="600">WRITE PATH</text>

  {/* Client Application */}
  <rect x="16" y="36" width="108" height="80" rx="6" fill="#252b3b" stroke="#c3e04d" strokeWidth="1" strokeOpacity="0.5"/>
  <circle cx="32" cy="52" r="3" fill="#c3e04d" fillOpacity="0.8"/>
  <text x="40" y="56" fill="#c3e04d" fontSize="8" fontWeight="600">Client App</text>
  <text x="24" y="72" fill="#9ca3b0" fontSize="6">log_event(record)</text>

  {/* Arrow — App → Client Library */}
  <line x1="124" y1="76" x2="136" y2="76" stroke="#c3e04d" strokeWidth="0.75" strokeOpacity="0.5"/>
  <polygon points="138,76 132,72 132,80" fill="#c3e04d" fillOpacity="0.5"/>

  {/* Client Library */}
  <rect x="142" y="36" width="98" height="80" rx="6" fill="#252b3b" stroke="#c3e04d" strokeWidth="1" strokeOpacity="0.5"/>
  <circle cx="158" cy="52" r="3" fill="#c3e04d" fillOpacity="0.8"/>
  <text x="166" y="56" fill="#c3e04d" fontSize="8" fontWeight="600">Client Library</text>
  <text x="150" y="81" fill="#9ca3b0" fontSize="6">Timestamps record,</text>
  <text x="150" y="90" fill="#9ca3b0" fontSize="6">calls RPC to send</text>
  <text x="150" y="99" fill="#9ca3b0" fontSize="6">event to the keeper</text>

  {/* Arrow — AcquireStory: client to visor */}
  <line x1="240" y1="76" x2="252" y2="76" stroke="#c3e04d" strokeWidth="0.75" strokeOpacity="0.5"/>
  <text x="246" y="70" textAnchor="middle" fill="#9ca3b0" fontSize="4.5">Acquire</text>
  <polygon points="254,76 248,72 248,80" fill="#c3e04d" fillOpacity="0.5"/>

  {/* Event data bypasses the visor */}
  <polyline points="191,116 191,127 455,127 455,119" fill="none" stroke="#c3e04d" strokeWidth="0.75"/>
  <polygon points="455,116 451,122 459,122" fill="#c3e04d" fillOpacity="0.6"/>
  <text x="323" y="138" textAnchor="middle" fill="#9ca3b0" fontSize="6">record_event RPC goes directly to the keeper</text>

  {/* ChronoVisor */}
  <rect x="258" y="36" width="115" height="80" rx="6" fill="#252b3b" stroke="#c3e04d" strokeWidth="1" strokeOpacity="0.5"/>
  <circle cx="274" cy="52" r="3" fill="#c3e04d" fillOpacity="0.8"/>
  <text x="282" y="56" fill="#c3e04d" fontSize="8" fontWeight="600">ChronoVisor</text>
  <text x="268" y="72" fill="#9ca3b0" fontSize="6">{"AcquireStory → assigns"}</text>
  <text x="268" y="81" fill="#9ca3b0" fontSize="6">story to Recording Group.</text>
  <text x="268" y="90" fill="#9ca3b0" fontSize="6">Notifies the group</text>
  <text x="268" y="99" fill="#9ca3b0" fontSize="6">via DataStoreAdmin RPCs</text>

  {/* Arrow — ChronoVisor → ChronoKeeper */}
  <line x1="373" y1="76" x2="385" y2="76" stroke="#c3e04d" strokeWidth="0.75" strokeOpacity="0.5"/>
  <polygon points="387,76 381,72 381,80" fill="#c3e04d" fillOpacity="0.5"/>

  {/* ChronoKeeper */}
  <rect x="393" y="36" width="125" height="80" rx="6" fill="#252b3b" stroke="#c3e04d" strokeWidth="1" strokeOpacity="0.5"/>
  <circle cx="409" cy="52" r="3" fill="#c3e04d" fillOpacity="0.8"/>
  <text x="417" y="56" fill="#c3e04d" fontSize="8" fontWeight="600">ChronoKeeper</text>
  <text x="403" y="72" fill="#9ca3b0" fontSize="6">{"Ingestion Queue → Story"}</text>
  <text x="403" y="81" fill="#9ca3b0" fontSize="6">Pipeline (in-memory). Events</text>
  <text x="403" y="90" fill="#9ca3b0" fontSize="6">grouped into partial StoryChunks.</text>
  <text x="403" y="99" fill="#9ca3b0" fontSize="6">Retired chunks extracted</text>

  {/* Arrow — ChronoKeeper → ChronoGrapher */}
  <line x1="518" y1="76" x2="530" y2="76" stroke="#c3e04d" strokeWidth="0.75" strokeOpacity="0.5"/>
  <polygon points="532,76 526,72 526,80" fill="#c3e04d" fillOpacity="0.5"/>

  {/* ChronoGrapher */}
  <rect x="540" y="36" width="125" height="80" rx="6" fill="#252b3b" stroke="#c3e04d" strokeWidth="1" strokeOpacity="0.5"/>
  <circle cx="556" cy="52" r="3" fill="#c3e04d" fillOpacity="0.8"/>
  <text x="564" y="56" fill="#c3e04d" fontSize="8" fontWeight="600">ChronoGrapher</text>
  <text x="550" y="72" fill="#9ca3b0" fontSize="6">Receives partial StoryChunks</text>
  <text x="550" y="81" fill="#9ca3b0" fontSize="6">from the Keepers. Merges</text>
  <text x="550" y="90" fill="#9ca3b0" fontSize="6">and archives chunks to</text>
  <text x="550" y="99" fill="#9ca3b0" fontSize="6">persistent storage</text>

  {/* Arrow — ChronoGrapher → HDF5 */}
  <line x1="665" y1="76" x2="677" y2="76" stroke="#c3e04d" strokeWidth="0.75" strokeOpacity="0.5"/>
  <polygon points="679,76 673,72 673,80" fill="#c3e04d" fillOpacity="0.5"/>

  {/* HDF5 Archives */}
  <rect x="685" y="36" width="99" height="80" rx="6" fill="#252b3b" stroke="#3a4050" strokeWidth="0.75"/>
  <circle cx="701" cy="52" r="3" fill="#c3e04d" fillOpacity="0.8"/>
  <text x="709" y="56" fill="#e4e7ed" fontSize="8" fontWeight="600">HDF5 Archives</text>
  <text x="695" y="72" fill="#9ca3b0" fontSize="6">POSIX filesystem</text>
  <text x="695" y="81" fill="#9ca3b0" fontSize="6">on storage node</text>

</svg>

1. Client app calls `log_event()` with payload → passes to Client library
2. Client library timestamps the Event and sends it directly to a ChronoKeeper
3. At story acquisition, ChronoVisor assigns the Story to a Recording Group and notifies the group processes
4. ChronoKeeper ingests Events into in-memory Story Pipeline → groups into partial StoryChunks
5. Sealed chunks are sent by Thallium bulk transfer to ChronoGrapher; each keeper keeps a chunk until ChronoGrapher reports it written (see [Durable Chunk Retention](./durable-retention.md))
6. ChronoGrapher merges partials from all Keepers → archives merged StoryChunks to HDF5 archive files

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

ChronoLog uses [Thallium](https://mochi.readthedocs.io/en/latest/thallium.html) as its RPC framework, layered on top of Mercury and OFI (OpenFabrics Interfaces). The default transport protocol is `ofi+sockets`; for clusters with RDMA support, `ofi+verbs` enables native RDMA.

### Default service ports and provider IDs

| Service                     | Port | Provider ID |
| -----------------------------| ------| -------------|
| Visor Client Portal         | 5555 | 55          |
| Visor Keeper Registry       | 8888 | 88          |
| Keeper Recording Service    | 6666 | 66          |
| Keeper→Grapher Drain        | 3333 | 33          |
| DataStore Admin Service     | 4444 | 44          |

### Registration and heartbeat protocol

1. Each Keeper, Grapher, and Player process starts by sending a **Register** RPC to ChronoVisor's Recording Process Registry Service (port 8888).
2. After registration, processes send periodic **Heartbeat/Statistics** messages so ChronoVisor can track liveness and load.
3. ChronoVisor maintains **DataStoreAdminClient** connections to every registered process and uses them to push **StartStoryRecording** / **StopStoryRecording** notifications at first acquisition and last release.

## Key Concepts

| Term                | Definition                                                                                                                                                                                  |
| ---------------------| ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| **Chronicle**       | A named collection of Stories. The client creates it by name.                                                                      |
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
| **Hot**  | Compute nodes | ChronoKeeper                 | In-memory (Story Pipeline)     | Fast event ingestion with sub-second latency |
| **Warm** | Storage node  | ChronoGrapher                | In-memory (Story Pipeline)     | Chunk merging          |
| **Cold** | Storage node  | ChronoGrapher                | HDF5 files on POSIX filesystem | Long-term persistent archive                 |

Data moves automatically from hot to cold:
- **Keepers** seal partial StoryChunks after the chunk's time range and acceptance window have passed, or when the story's pipeline retires.
- **Graphers** merge received keeper partials into StoryChunks and archive them to HDF5 files.
- **Players** serve replay from the HDF5 archive and, for recent data, the story's ChronoKeepers.

All chronicles use the same storage path.

## Design Principles

- **Physical timestamps** — Events carry timestamps assigned at the source. There is no global sequencer; ordering is resolved progressively through the pipeline.
- **Double-buffering** — StoryPipelines use a two-deque pattern (active and passive queues) so that ingestion and extraction can proceed in parallel without blocking each other. The active deque receives new data while the passive deque is drained by sequencing/extraction threads; they swap atomically when conditions are met.
- **Parallelized ingestion** — Multiple ChronoKeepers per Recording Group accept events concurrently, distributing ingestion load across compute nodes.
- **Batch data movement** — Retired StoryChunks are transferred in bulk from Keepers to Graphers, amortizing RPC overhead.
- **RDMA-capable transport** — The Keeper→Grapher drain path uses Thallium's `tl::bulk` for zero-copy RDMA transfers when the OFI provider supports it (`ofi+verbs`), using `ofi+sockets` in the shipped configuration.
- **Single-writer per tier** — Each Recording Group has one Grapher that merges and archives the group's chunks, and one Player that serves replay queries.

## Further Reading

- **Component deep-dives:** [ChronoVisor](./chronovisor.md) | [ChronoKeeper](./chronokeeper.md) | [ChronoGrapher](./chronographer.md) | [ChronoPlayer](./chronoplayer.md)
- **Tail Reads:** [On-Demand Tail Read Architecture](./on-demand-tail-read.md)
- **Data Model:** [Overview](../data-model/overview.md)
