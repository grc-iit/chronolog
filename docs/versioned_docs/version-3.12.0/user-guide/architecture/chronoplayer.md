---
sidebar_position: 5
title: "ChronoPlayer"
---

# ChronoPlayer

**ChronoPlayer** is the component responsible for the "story reading" side of the ChronoLog services, as it reads back the recorded data and serves the client applications' queries into the recorded events.

ChronoLog provides three event consumption mechanisms:
- **On-Demand Playback (`StoryHandle::playback`)**: Directly queries the in-memory `KeeperChunkRetentionStore` on ChronoKeeper compute nodes for the most recent $N$ events with millisecond-scale latency (~0.4 ms median, 1–5 ms at p90–p99), bypassing ChronoPlayer and HDF5 storage entirely. It returns the last $N$ events in keeper memory, with no resume position and no completeness claim. See [On-Demand Playback](./on-demand-tail-read.md).
- **Historical Story Replay (`Client::ReplayStory`)**: Queries **ChronoPlayer** for events across an arbitrary time range `[start, end)`. ChronoPlayer reads the part of the range that is already persisted from the HDF5 archives and fetches the rest from the story's ChronoKeepers (see [Durable Chunk Retention](./durable-retention.md#replay)). The reply also says how far that range is complete; see [Range reads](#range-reads).
- **Story Tail (`Client::TailStory`, `StoryTail`)**: Queries **ChronoPlayer** for the events of a story after a resume position, each once, in event order, with the position to resume from. It is how a reader follows a story as it grows without missing or repeating an event. See [Tail reads](#tail-reads).

<svg viewBox="0 0 840 710" width="100%" xmlns="http://www.w3.org/2000/svg" fontFamily="system-ui, sans-serif">
  <rect x="0" y="0" width="840" height="710" rx="10" fill="#1e2330"/>

  {/* Title and outer border */}
  <text x="360" y="20" textAnchor="middle" fill="#c3e04d" fontSize="10" fontWeight="600">CHRONOPLAYER COMPONENTS</text>
  <rect x="20" y="30" width="680" height="670" rx="8" fill="none" stroke="#c3e04d" strokeWidth="1" strokeOpacity="0.25" strokeDasharray="8,4"/>
  <text x="32" y="44" fill="#c3e04d" fontSize="8" fontWeight="600" fillOpacity="0.6">CHRONOPLAYER</text>

  <g transform="translate(0, 30)">
  {/* Top annotation — centered on Player Recording Service */}
  <text x="520" y="18" textAnchor="middle" fill="#9ca3b0" fontSize="7" fontStyle="italic">Partial StoryChunks from ChronoKeepers (dual_endpoint_rdma_extractor only)</text>

  {/* Arrow from annotation to Player Recording Service (vertical, box center x = 520) */}
  <line x1="520" y1="24" x2="520" y2="42" stroke="#c3e04d" strokeWidth="0.75" strokeOpacity="0.5"/>
  <polygon points="520,48 516,42 524,42" fill="#c3e04d" fillOpacity="0.6"/>

  {/* Player Recording Service */}
  <rect x="350" y="48" width="340" height="34" rx="6" fill="#252b3b" stroke="#c3e04d" strokeWidth="1" strokeOpacity="0.5"/>
  <circle cx="366" cy="65" r="3" fill="#c3e04d" fillOpacity="0.8"/>
  <text x="374" y="69" fill="#c3e04d" fontSize="10" fontWeight="600">Player Recording Service</text>

  {/* Left-side: Player Registry Client */}
  <text x="100" y="46" textAnchor="middle" fill="#9ca3b0" fontSize="6.5" fontStyle="italic">ChronoPlayer Registration</text>
  <text x="100" y="54" textAnchor="middle" fill="#9ca3b0" fontSize="6.5" fontStyle="italic">and Heartbeat Msgs</text>
  <rect x="18" y="62" width="165" height="44" rx="6" fill="#252b3b" stroke="#c3e04d" strokeWidth="1" strokeOpacity="0.5"/>
  <circle cx="34" cy="84" r="3" fill="#c3e04d" fillOpacity="0.8"/>
  <text x="42" y="88" fill="#c3e04d" fontSize="9" fontWeight="600">Player Registry Client</text>
  {/* Arrow going left out */}
  <polygon points="10,84 16,80 16,88" fill="#c3e04d" fillOpacity="0.6"/>
  <line x1="16" y1="84" x2="18" y2="84" stroke="#c3e04d" strokeWidth="0.75" strokeOpacity="0.5"/>

  {/* Left-side: Player Data Store Admin Service */}
  <rect x="18" y="120" width="165" height="44" rx="6" fill="#252b3b" stroke="#c3e04d" strokeWidth="1" strokeOpacity="0.5"/>
  <circle cx="34" cy="138" r="3" fill="#c3e04d" fillOpacity="0.8"/>
  <text x="42" y="136" fill="#c3e04d" fontSize="8" fontWeight="600">Player Data Store</text>
  <text x="42" y="148" fill="#c3e04d" fontSize="8" fontWeight="600">Admin Service</text>
  {/* Arrow coming in from left */}
  <line x1="10" y1="142" x2="18" y2="142" stroke="#c3e04d" strokeWidth="0.75" strokeOpacity="0.5"/>
  <polygon points="18,142 12,138 12,146" fill="#c3e04d" fillOpacity="0.6"/>
  <text x="100" y="176" textAnchor="middle" fill="#9ca3b0" fontSize="6.5" fontStyle="italic">Notifications from the ChronoVisor</text>
  <text x="100" y="184" textAnchor="middle" fill="#9ca3b0" fontSize="6.5" fontStyle="italic">{"to Start & Stop Story Recording"}</text>

  {/* Arrow from Recording Service down into Data Store */}
  <line x1="520" y1="82" x2="520" y2="98" stroke="#c3e04d" strokeWidth="0.75" strokeOpacity="0.5"/>
  <polygon points="520,100 516,94 524,94" fill="#c3e04d" fillOpacity="0.6"/>

  {/* Player Data Store container */}
  <rect x="250" y="100" width="440" height="236" rx="6" fill="none" stroke="#4a90a4" strokeWidth="0.75" strokeDasharray="6,3" strokeOpacity="0.4"/>
  <text x="262" y="116" fill="#4a90a4" fontSize="8" fontWeight="600" fillOpacity="0.7">PLAYER DATA STORE</text>

  {/* Vertical label bar */}
  <rect x="260" y="126" width="55" height="196" rx="4" fill="#252b3b" stroke="#3a4050" strokeWidth="0.75"/>
  <text x="288" y="230" fill="#e4e7ed" fontSize="8" transform="rotate(-90 288 230)" textAnchor="middle">Player Data Store</text>

  {/* Story 1 Pipeline */}
  <rect x="325" y="126" width="110" height="196" rx="4" fill="#252b3b" stroke="#c3e04d" strokeWidth="0.75" strokeOpacity="0.4"/>
  <text x="380" y="142" textAnchor="middle" fill="#c3e04d" fontSize="8" fontWeight="600">Story 1 Pipeline</text>
  <rect x="335" y="150" width="20" height="14" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="359" y="150" width="20" height="14" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="383" y="150" width="20" height="14" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="407" y="150" width="20" height="14" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="335" y="168" width="20" height="14" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="359" y="168" width="20" height="14" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="383" y="168" width="20" height="14" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="407" y="168" width="20" height="14" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="335" y="186" width="20" height="14" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="359" y="186" width="20" height="14" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="383" y="186" width="20" height="14" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="407" y="186" width="20" height="14" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="335" y="204" width="20" height="14" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="359" y="204" width="20" height="14" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="383" y="204" width="20" height="14" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="407" y="204" width="20" height="14" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="335" y="222" width="20" height="14" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="359" y="222" width="20" height="14" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="383" y="222" width="20" height="14" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="407" y="222" width="20" height="14" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="335" y="240" width="20" height="14" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="359" y="240" width="20" height="14" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="383" y="240" width="20" height="14" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="407" y="240" width="20" height="14" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="335" y="258" width="20" height="14" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="359" y="258" width="20" height="14" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="383" y="258" width="20" height="14" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="407" y="258" width="20" height="14" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="335" y="276" width="20" height="14" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="359" y="276" width="20" height="14" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="383" y="276" width="20" height="14" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="407" y="276" width="20" height="14" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>

  {/* Story 2 Pipeline */}
  <rect x="445" y="126" width="110" height="196" rx="4" fill="#252b3b" stroke="#c3e04d" strokeWidth="0.75" strokeOpacity="0.4"/>
  <text x="500" y="142" textAnchor="middle" fill="#c3e04d" fontSize="8" fontWeight="600">Story 2 Pipeline</text>
  <rect x="455" y="150" width="20" height="14" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="479" y="150" width="20" height="14" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="503" y="150" width="20" height="14" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="527" y="150" width="20" height="14" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="455" y="168" width="20" height="14" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="479" y="168" width="20" height="14" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="503" y="168" width="20" height="14" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="527" y="168" width="20" height="14" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="455" y="186" width="20" height="14" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="479" y="186" width="20" height="14" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="503" y="186" width="20" height="14" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="527" y="186" width="20" height="14" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="455" y="204" width="20" height="14" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="479" y="204" width="20" height="14" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="503" y="204" width="20" height="14" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="527" y="204" width="20" height="14" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="455" y="222" width="20" height="14" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="479" y="222" width="20" height="14" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="503" y="222" width="20" height="14" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="527" y="222" width="20" height="14" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="455" y="240" width="20" height="14" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="479" y="240" width="20" height="14" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="503" y="240" width="20" height="14" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="527" y="240" width="20" height="14" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="455" y="258" width="20" height="14" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="479" y="258" width="20" height="14" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="503" y="258" width="20" height="14" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="527" y="258" width="20" height="14" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="455" y="276" width="20" height="14" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="479" y="276" width="20" height="14" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="503" y="276" width="20" height="14" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="527" y="276" width="20" height="14" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>

  {/* Story 3 Pipeline */}
  <rect x="565" y="126" width="110" height="196" rx="4" fill="#252b3b" stroke="#c3e04d" strokeWidth="0.75" strokeOpacity="0.4"/>
  <text x="620" y="142" textAnchor="middle" fill="#c3e04d" fontSize="8" fontWeight="600">Story 3 Pipeline</text>
  <rect x="575" y="150" width="20" height="14" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="599" y="150" width="20" height="14" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="623" y="150" width="20" height="14" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="647" y="150" width="20" height="14" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="575" y="168" width="20" height="14" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="599" y="168" width="20" height="14" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="623" y="168" width="20" height="14" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="647" y="168" width="20" height="14" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="575" y="186" width="20" height="14" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="599" y="186" width="20" height="14" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="623" y="186" width="20" height="14" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="647" y="186" width="20" height="14" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="575" y="204" width="20" height="14" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="599" y="204" width="20" height="14" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="623" y="204" width="20" height="14" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="647" y="204" width="20" height="14" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="575" y="222" width="20" height="14" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="599" y="222" width="20" height="14" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="623" y="222" width="20" height="14" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="647" y="222" width="20" height="14" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="575" y="240" width="20" height="14" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="599" y="240" width="20" height="14" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="623" y="240" width="20" height="14" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="647" y="240" width="20" height="14" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="575" y="258" width="20" height="14" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="599" y="258" width="20" height="14" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="623" y="258" width="20" height="14" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="647" y="258" width="20" height="14" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="575" y="276" width="20" height="14" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="599" y="276" width="20" height="14" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="623" y="276" width="20" height="14" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="647" y="276" width="20" height="14" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>

  {/* Playback/Replay Service */}
  <text x="18" y="356" fill="#9ca3b0" fontSize="6.5" fontStyle="italic">Playback/Replay Requests</text>
  <text x="18" y="364" fill="#9ca3b0" fontSize="6.5" fontStyle="italic">from Client Applications</text>
  {/* Arrow into Playback/Replay Service from left */}
  <line x1="10" y1="388" x2="18" y2="388" stroke="#c3e04d" strokeWidth="0.75" strokeOpacity="0.5"/>
  <polygon points="18,388 12,384 12,392" fill="#c3e04d" fillOpacity="0.6"/>
  <rect x="18" y="372" width="220" height="40" rx="6" fill="#252b3b" stroke="#c3e04d" strokeWidth="1" strokeOpacity="0.5"/>
  <circle cx="34" cy="392" r="3" fill="#c3e04d" fillOpacity="0.8"/>
  <text x="42" y="396" fill="#c3e04d" fontSize="10" fontWeight="600">Playback/Replay Service</text>

  {/* Arrow from Data Store down to Playback/Replay Service */}
  <line x1="250" y1="280" x2="140" y2="370" stroke="#c3e04d" strokeWidth="0.75" strokeOpacity="0.5"/>
  <polygon points="140,372 136,366 144,366" fill="#c3e04d" fillOpacity="0.6"/>
  <text x="200" y="332" fill="#9ca3b0" fontSize="6.5" fontStyle="italic">Keeper roster</text>

  {/* Keeper fetch from Playback/Replay Service to the keepers outside the player */}
  <polyline points="238,384 330,384 330,355 718,355" fill="none" stroke="#c3e04d" strokeWidth="0.75" strokeOpacity="0.5"/>
  <polygon points="724,355 718,351 718,359" fill="#c3e04d" fillOpacity="0.6"/>
  <text x="420" y="349" fill="#9ca3b0" fontSize="6.5" fontStyle="italic">story_range_fetch to the story's ChronoKeepers</text>

  {/* ChronoKeepers (outside the player) */}
  <rect x="724" y="330" width="106" height="50" rx="6" fill="#252b3b" stroke="#c3e04d" strokeWidth="1" strokeOpacity="0.5"/>
  <circle cx="738" cy="350" r="3" fill="#c3e04d" fillOpacity="0.8"/>
  <text x="746" y="354" fill="#c3e04d" fontSize="9" fontWeight="600">ChronoKeepers</text>
  <text x="738" y="370" fill="#9ca3b0" fontSize="6.5">Recent events in memory</text>

  {/* Playback/Replay Response Transfer Agent 1 */}
  <rect x="18" y="432" width="280" height="36" rx="6" fill="#252b3b" stroke="#c3e04d" strokeWidth="1" strokeOpacity="0.5"/>
  <circle cx="34" cy="450" r="3" fill="#c3e04d" fillOpacity="0.8"/>
  <text x="42" y="454" fill="#c3e04d" fontSize="9" fontWeight="600">Playback/Replay Response Transfer Agent for Receiver 1</text>

  {/* Arrow from Playback/Replay Service to Transfer Agent 1 */}
  <line x1="128" y1="412" x2="128" y2="430" stroke="#c3e04d" strokeWidth="0.75" strokeOpacity="0.5"/>
  <polygon points="128,432 124,426 132,426" fill="#c3e04d" fillOpacity="0.6"/>

  {/* Playback/Replay Response Transfer Agent 2 */}
  <rect x="18" y="484" width="280" height="36" rx="6" fill="#252b3b" stroke="#c3e04d" strokeWidth="1" strokeOpacity="0.5"/>
  <circle cx="34" cy="502" r="3" fill="#c3e04d" fillOpacity="0.8"/>
  <text x="42" y="506" fill="#c3e04d" fontSize="9" fontWeight="600">Playback/Replay Response Transfer Agent for Receiver 2</text>

  {/* Arrow from Transfer Agent 1 to Transfer Agent 2 */}
  <line x1="128" y1="468" x2="128" y2="482" stroke="#c3e04d" strokeWidth="0.75" strokeOpacity="0.5"/>
  <polygon points="128,484 124,478 132,478" fill="#c3e04d" fillOpacity="0.6"/>

  {/* Arrows going left out from Transfer Agents */}
  <polygon points="10,450 16,446 16,454" fill="#c3e04d" fillOpacity="0.6"/>
  <line x1="16" y1="450" x2="18" y2="450" stroke="#c3e04d" strokeWidth="0.75" strokeOpacity="0.5"/>
  <polygon points="10,502 16,498 16,506" fill="#c3e04d" fillOpacity="0.6"/>
  <line x1="16" y1="502" x2="18" y2="502" stroke="#c3e04d" strokeWidth="0.75" strokeOpacity="0.5"/>

  <text x="18" y="536" fill="#9ca3b0" fontSize="6.5" fontStyle="italic">Playback/Replay Responses</text>
  <text x="18" y="544" fill="#9ca3b0" fontSize="6.5" fontStyle="italic">to Client Applications</text>

  {/* Archive Reading Agent */}
  <rect x="400" y="372" width="270" height="50" rx="6" fill="#252b3b" stroke="#c3e04d" strokeWidth="1" strokeOpacity="0.5"/>
  <circle cx="416" cy="392" r="3" fill="#c3e04d" fillOpacity="0.8"/>
  <text x="424" y="396" fill="#c3e04d" fontSize="10" fontWeight="600">Archive Reading Agent</text>
  <text x="424" y="410" fill="#9ca3b0" fontSize="7">{"Reads from HDF5 Archives"}</text>

  {/* Arrow from Archive Reading Agent to the response agent of the query's receiver */}
  <line x1="400" y1="414" x2="304" y2="448" stroke="#c3e04d" strokeWidth="0.75" strokeOpacity="0.5"/>
  <polygon points="298,450 303,444 306,451" fill="#c3e04d" fillOpacity="0.6"/>

  {/* Arrow from Persistent Storage up to Archive Reading Agent */}
  <line x1="535" y1="472" x2="535" y2="428" stroke="#c3e04d" strokeWidth="0.75" strokeOpacity="0.5"/>
  <polygon points="535,422 531,428 539,428" fill="#c3e04d" fillOpacity="0.6"/>

  {/* Persistent Storage Tier */}
  <rect x="400" y="472" width="270" height="40" rx="6" fill="#252b3b" stroke="#3a4050" strokeWidth="0.75"/>
  <text x="535" y="496" textAnchor="middle" fill="#e4e7ed" fontSize="10">Persistent Storage Tier</text>

  {/* Small storage icon cells */}
  <rect x="610" y="478" width="14" height="10" rx="1" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="628" y="478" width="14" height="10" rx="1" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="646" y="478" width="14" height="10" rx="1" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="610" y="492" width="14" height="10" rx="1" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="628" y="492" width="14" height="10" rx="1" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="646" y="492" width="14" height="10" rx="1" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>

  {/* Bottom annotation */}
  <text x="535" y="530" textAnchor="middle" fill="#9ca3b0" fontSize="7" fontStyle="italic">Complete StoryChunks are retrieved from the HDF5 archive</text>
  </g>
</svg>

| Component                                   | Description                                                                                                                                                                                                                                                                                                                   |
| ---------------------------------------------| -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| **Player Registry Client**                  | The client side of RPC communication between the ChronoPlayer process and ChronoVisor's ProcessRegistryService. Used to send register/unregister and periodic heartbeat/statistics messages to ChronoVisor.                                                                                                                   |
| **Player Data Store Admin Service**         | Listens to Start/Stop Story recording notifications from ChronoVisor. These notifications trigger instantiation or dismantling of the appropriate active StoryPipelines based on client data access requests.                                                                                                                 |
| **Player Recording Service**                | The RPC service that receives StoryChunks pushed by ChronoKeepers configured with `dual_endpoint_rdma_extractor`. The shipped configuration no longer pushes to ChronoPlayer: replay fetches recent events from the keepers on demand. |
| **Player Data Store**                       | Tracks the active stories and, for each one, the union of every keeper roster ChronoVisor has sent for the current incarnation of the story since this player process started. Recreating a destroyed story starts a fresh roster. Replay and tail queries use that union. See [Range reads](#range-reads). ChronoPlayer also merges the keeper partial chunks pushed to it, as ChronoGrapher does; replay and tail do not read those chunks. |
| **Playback/Replay Service**                 | Listens to replay queries from client applications and serves responses. It fetches the story's recent events from its ChronoKeepers (`story_range_fetch`), in waves of two keepers, all within one deadline of the player's `attempt_ms` (5 s) and the replay's remaining `replay_ms`; a keeper not fetched or not answering by then makes the reply partial. It splits the range at the highest persisted watermark the keepers report, except when an answered keeper reports no watermark, and reads the archive part from the HDF5 files; see [Durable Chunk Retention](./durable-retention.md#replay) and [Range reads](#range-reads). The reply carries `complete_through` and `holding_back`. It also answers tail queries (`story_tail_request`); see [Tail reads](#tail-reads). |
| **Playback/Replay Response Transfer Agent** | The RPC client responsible for bulk transfer of the range query response event series back to the requesting client application. The Playback Service creates one per receiver endpoint, from the response-receiving service credentials in a query request, and reuses it for later queries to the same endpoint until the player shuts down.                                         |
| **Archive Reading Agent**                   | Reads Chronicle and Story data persisted in HDF5 Archives, extracts the subset of events relevant to the requested range query as StoryChunks and hands them to the response transfer agent of the query's receiver. It finds a story's files through the archive manifest the ChronoGraphers keep, reading what the manifest gained before each query; see [HDF5 Archive](./hdf5-archive.md). A failed read caps `complete_through` at the replay's start. |

## Range reads

A replay of `[start, end)` fetches from the union of the rosters ChronoVisor has sent for the
current incarnation of the story. ChronoPlayer fetches from the latest roster first so an omitted
keeper cannot use up the deadline before the current keepers are asked. A keeper omitted from a
later roster can still hold the story's keeper partial chunks. The player keeps asking it and still
includes it when computing coverage. The `holding_back` list reports keepers in the order they
first appeared.

The visor sends the story's catalog incarnation with each roster. Releasing and reacquiring a
story keeps the same incarnation. Recreating a destroyed story gets a new incarnation and starts
a fresh roster.

The list is the player's memory. A restart drops it. When the player registers, ChronoVisor sends
each story a client still holds, with the roster the visor has stored. That stored roster is the
latest one the visor wrote for the story, not the union the previous player process had built, and
unregistering a keeper does not rewrite it. A story nobody holds has no stored roster, so until the
next acquire the player has no keeper to ask.

The player computes `complete_through` from the fetch replies before it moves their events out.
Event order is timestamp, then client id, then event index. A time with no identity orders before
every event at that time. Each keeper's bound is the point in that order up to which its reply
holds every event of the range the keeper holds or will hold, or leaves to the archive:

- Not fetched, not answered, `frontier_state` `none`, or a state this player does not know: bound 0,
  reason `no_answer`.
- `mode_off` or `restart_gate`: bound 0, with that reason.
- `claim`: `final_below` as a time with no identity, reason `claim`. A `final_below` of 0 with
  `claim` is a claim of nothing.
- A reply with `claim` cut short by the match cap holds a prefix, in event order, of what the keeper
  could send. Its bound is the lower of the claim and the last event it served (the later of the last
  event in `events` and the last in `unconfirmed_events`), inclusive. If the cap omitted every event,
  the bound is the fetch's start, with no identity, when that is lower. The reason is `truncated` only when
  the cut lowered the bound below `final_below`.

What one keeper's `final_below` and `frontier_state` promise, including a truncated reply, is
[Sealed Frontier](./chronokeeper.md#sealed-frontier) and
[`frontier_state`](./ingest-window-terms.md#frontier_state). The player uses those fields. It does
not restate the keeper's rule.

The story bound is the lowest keeper bound. `complete_through` is that bound's time, clamped to
`end`. A bound that names an event at time t counts as t, so the reply does not claim part of that
nanosecond. It is 0 when the bound is 0. Every keeper whose bound is 0 or equal to the story bound
is listed in `holding_back`, in roster order, with its reason. The keeper string is
`ServiceId{protocol:ip:port:provider}` (`chronolog::to_string` of the recording service). It is
empty for the archive and for no roster.

An empty roster gives bound 0 and one `holding_back` entry with an empty keeper and reason
`no_roster`.

When the archive read succeeds, and the limit below about a keeper restarting with its grapher does
not apply, a positive `complete_through` means this: every event with a timestamp strictly below
it, in `[start, complete_through)`, that any keeper admitted and still holds, or that the archive
has, is in the reply, and no keeper will admit another below it. A write with a new event identity below that time
gets `CL_ERR_EVENT_TOO_LATE`. A durable retry gets `CL_SUCCESS` without storing a second event
while the keeper's WAL still holds the event (synced and not yet released).
See [WAL release](./keeper-wal.md#release).

With the template (10 s keeper partial chunks, 5 s late bound), `complete_through` trails the
keepers' clocks by about 5 to 16 seconds, the same lag as one keeper's sealed frontier.

A keeper that answered with `mode_off`, `restart_gate` or a claim of 0 holds `complete_through` at
0. The reply is still `CL_SUCCESS` when every keeper answered, no reply was truncated, and the
archive read succeeded. The older `ReplayStory` overloads then return success and do not show the
empty claim; `ReplayInfo` does.

A failed archive read caps `complete_through` at the replay's start and appends an empty-keeper
entry with reason `archive_unreadable`. The caller that passed 0 is started at 1, because no event
has timestamp 0 and the archive request treats 0 as no range, so the cap is 1. The reply is
`CL_ERR_PARTIAL_RESULT`. Events the player already gathered stay in the reply.

The archive split is [Replay](./durable-retention.md#replay). One change from 3.7.0: when every
keeper answered and one reports `known_W` 0, the player reads the archive over the whole nonempty
range. The wire flag `complete` stays true if no keeper reply was truncated and the archive read
succeeded. A keeper keeps its watermark in memory only, so after a restart
it reports 0 until the grapher's next report, and it may have freed archived events above the
boundary the other keepers give. The older `ReplayStory` overloads return those archived events
too. Before this they could miss them and still return `CL_SUCCESS`. An empty range is not read:
there is nothing in it, and the archive request refuses a start at or after the end. When a keeper
does not answer, the whole-range read is the older rule and the reply stays partial. A truncated
reply also stays partial, including when the archive is read over the whole range. When every
answered keeper reports a watermark above 0, the read still stops at the highest of those
watermarks.

`StoryHandle::playback` is unchanged. It does not report `complete_through`. A read that follows a story as it grows is a [tail](#tail-reads).

### Filtered reads

ChronoPlayer passes the predicate to each keeper. It also applies the predicate to archive
records as it reads each file, before putting matching records into a chunk for the reply.
It derives coverage from the same bounds as an unfiltered read. When a keeper reaches its
cap and has more matches, the last served match bounds its coverage.

An empty result means no match in the requested range only when the status is
`CL_SUCCESS` and `complete_through` has reached `end`.
`holding_back` says what kept `complete_through` below `end`. The list can also contain keepers
when the range is covered.

See [Filtered read limits](./on-demand-tail-read.md#filtered-read-limits) for archive I/O
and the extra scan limit for a filtered tail.

## Limits of a range read

- A keeper that joins the roster with a clock behind the others, or with a larger
  `ingest_late_bound_secs`, can admit an event below a `complete_through` already reported. One
  replay uses the roster it copied at the start, so a keeper added while that replay runs is not
  fetched for it and is not in its claim. Keepers of one recording group need synchronized clocks
  and one late bound. This is the same class as a keeper clock that steps back; see
  [What it does not promise](./chronokeeper.md#what-it-does-not-promise).
- A keeper that left the group stays in the player's union until the player restarts or receives
  a roster for a new incarnation. Each replay waits for it within one `attempt_ms`, lists it
  with `no_answer`,
  and sets `complete_through` to 0 because that bound is the lowest. The reply is
  `CL_ERR_PARTIAL_RESULT`, and the archive is read over the whole range. A player restart drops the
  in-memory union. The visor then sends the stored roster of each held story, and unregistering a
  keeper does not rewrite that roster, so a held story can name the departed keeper again.
- When every answered keeper reports a watermark above 0, the archive read stops at the highest of
  them. That is sound while the grapher keeps running: a keeper frees a keeper partial chunk only
  once its own watermark covers it, the watermark only rises, and the first report after a keeper
  restart carries the grapher's current watermark, so everything any keeper freed lies below the
  boundary. The grapher keeps that watermark only in memory. A keeper and its grapher restarting
  together break it. The new grapher can send a watermark below events the keeper freed before the
  restart. The keeper takes that watermark, so `known_W` is above 0, the archive read stops at the
  boundary, and the replay can miss the freed events while `complete_through` claims them. Reading
  the archive over the whole range when some answered keeper reports `known_W` 0 does not cover
  this case.
- Accepted events of a keeper that crashes can vanish below a `complete_through` already reported.
  A keeper with the WAL off is gap-free only above that value after a restart. See
  [What it does not promise](./chronokeeper.md#what-it-does-not-promise).
- A failed archive read stops the claim at the start of the failed range, as above. A file the
  player cannot yet see because the archive is mounted with `nocto`, or with a long attribute
  cache, is a miss the reply does not report. A correct mount is a deployment requirement;
  `deploy_cluster.sh --start` warns. See
  [Archive on a Shared File System](../deployment/multi-node.md#archive-on-a-shared-file-system).
- After a player restart, a held story gets the latest roster stored by the visor. If an earlier
  roster named a keeper that still holds unarchived events, the restored roster can omit that
  keeper and `complete_through` can advance past those events.
- After a player restart, a story nobody holds has no roster. `complete_through` is 0 with reason
  `no_roster` until the next acquire. The player still reads a nonempty range from the archive, and
  the older `ReplayStory` overloads return `CL_SUCCESS` with those events. Events that were only
  still in keeper memory are missing, and those overloads do not say so. `ReplayInfo` does.

## Tail reads

A tail call (`Client::TailStory`, procedure `story_tail_request`) carries a resume position `after`
and `max_events`. The player admits and answers it as it does a replay, within the same `replay_ms`
budget. It caps `max_events` at 262144, and raises 0 to 1. The reply shares the replay reply's format.
A tail fills in `next`, `frontier` and `status`. It returns at most `max_events` after `after`
and within the delivery bound (step 5), each once and in event order.

Since protocol 7, the player distinguishes pending replies at the same receiver address by reader
session ID and query number. The client checks the session ID before matching a reply to a query.
A reader that restarts at the same address can therefore reject a delayed reply even if it has
reused the query number.

The player builds the reply this way:

1. It fetches every keeper of the roster union, as a replay does, from `after` on: each keeper
   serves up to `max_events` matching events strictly after `after`. Without a filter, a call
   that has an event to deliver delivers at least one. With a filter, the archive scan limit in
   step 4 can end the call before the next match, and the page is empty. Resume from `next`.
2. It computes each keeper bound and the story bound as in [Range reads](#range-reads). If an
   answered keeper reports `frontier_state` `mode_off`, the reply is `CL_ERR_FRONTIER_UNAVAILABLE`
   (-31), with no events, `next` equal to `after`, `frontier` 0, and the keeper listed in
   `holding_back` with `mode_off`.
3. It splits the hot range as a replay does, starting at `after`'s time, which gives the boundary
   B ([Replay](./durable-retention.md#replay)). When the story bound is past `after`, it reads the
   archive from `after`'s time (1 at least) up to the lower of B and the end of the story bound.
   When every keeper answered and one reports `known_W` 0, the read goes to the end of the story
   bound instead of B.
4. The archive read is bounded. It finds the same files as a replay, with the same look-back before
   the start, and reads them in start-time order, each file whole and the files that share a start
   time together. It copies the paths to read in batches. It stops when it has read every file
   that starts at or before the read's start and has reached either `max_events` matching events
   after `after` or, with a filter, 262,144 archive records scanned. It returns the stop point X: the start of the first file it did not read, or the end of the read when it read
   them all. The archive bound is X as a time with no identity.
5. The delivery bound is the lower, in event order, of the story bound and the archive bound. It is
   a time with no identity, which delivers every event below that time, or a truncated keeper's
   last served event that sets the story bound, which delivers every event up to and including it.
   A time with no identity orders before every event at that time: with a story bound at the event
   (40, client 2, index 0), an archive stop at 40 delivers no event at time 40, and a stop at 41
   leaves the bound at that event.
6. The events are the keepers' events (at or above B, and every unconfirmed one, including a late
   keeper partial chunk below B) and the archive's, each once, after `after` and within the delivery
   bound, sorted in event order and cut at `max_events`.
7. `next` is the identity of the last event returned when the cut left out an eligible event.
   Otherwise, including when exactly `max_events` events were eligible, it is the delivery bound. When the delivery bound is at or before `after`, the reply has no events and
   `next` is `after`. `next` is never before `after`.
8. `frontier` is the story bound's time (a bound that names an event at time t counts as t, so the
   reply can hold an event at time `frontier`). `StoryTail` retries a reply with no events at once
   when `next` moved past `after` and `next.time` is below `frontier`, and otherwise waits a poll
   interval. This is a polling rule for empty replies, not a test of whether another call can
   return events: with `max_events` 1 and two events at time 60 from one keeper, a reply can have
   `next.time` equal to `frontier` (60) and the next call returns the second event. `next.time`
   below `frontier` alone is not the rule either: after a failed archive read `next` stays at
   `after` while `frontier` is the keepers' bound.

`holding_back` lists the keepers that hold the story bound, as for a range read. When the archive
read fails, the archive bound is `after`'s time: the reply has no events, `next` stays at `after`,
the archive is listed in `holding_back` as `archive_unreadable`, and `frontier` is still the keepers'
story bound. The next call reads the archive again.

A tail reply is not partial. `complete` is always true and `complete_through` is not part of a tail;
the client ignores both. A keeper that did not answer, a keeper reply cut at `max_events` and an
archive read that failed show in `next` and `holding_back`. A stall is a reply whose delivery
bound is at or before `after`: `CL_SUCCESS`, no events, `next` equal to `after`, and a non-empty
`holding_back`. A reply with no events is not always a stall: from `FromTime(10)` with a delivery
bound of `FromTime(100)` and no events between, the reply is empty and `next` is `FromTime(100)`. The player never
answers `CL_ERR_NOT_EXIST`; a story it knows no keeper for is a stall with `no_roster`.

The archive part is read asynchronously. The response transfer agent makes the cut and `next` once
the archive's events and stop point arrive, from the keepers' events and bounds kept with the query.

An event is returned about 5 to 16 seconds after its timestamp with the template, the lag of the
story bound, plus up to one poll interval of `StoryTail` (1 s by default).

## Limits of a tail

The tail has the limits of a range read, as a tail sees them:

- A keeper that does not answer, or that left the recording group, holds the story bound at 0, so
  the tail stalls with that keeper listed as `no_answer` until it answers again. A departed keeper
  stays in the player's roster union until the player restarts or receives a roster for a new
  incarnation; see
  [Limits of a range read](#limits-of-a-range-read).
- After a player restart, the restored roster of a held story can omit an earlier keeper that
  still holds unarchived events. A tail can advance past those events.
- After a player restart, a story nobody holds has no roster. A tail of it stalls with an
  empty-keeper `no_roster` entry until the next acquire. It is a stall, not an error.
- Accepted (not durable) events of a keeper that crashes can vanish below a position the tail has
  already passed. A keeper with the WAL off is gap-free only above the frontier after a restart. A
  keeper clock that steps back can break the frontier. See
  [What it does not promise](./chronokeeper.md#what-it-does-not-promise).
- A keeper that joins a story's roster with a clock behind the others, or with a larger
  `ingest_late_bound_secs`, can admit events below a frontier already reported. Keepers of one
  recording group need synchronized clocks and one late bound.
- A keeper and its grapher restarting together can make the tail miss archived events between the
  new grapher's watermark and the one the keeper had, as for a range read.
- A failed archive read does not move the tail. The reply has no events, `next` stays at the
  position, the archive is listed as `archive_unreadable`, and `frontier` is still the keepers'
  story bound. This includes a missing file that the manifest still lists. A manifest deletion
  removes the file from the read. A stale manifest on an archive mounted with `nocto` or a long
  attribute cache can still hide a file the player has never seen. A correct mount is a deployment
  requirement; see
  [Archive on a Shared File System](../deployment/multi-node.md#archive-on-a-shared-file-system).
- A story destroyed and created again under the same name between two calls is followed into the
  new story without notice. The story id comes from the names, and the position is a point in event
  order, so nothing after the position is skipped.
- A keeper of the story in `ingest_window_mode` `off` gives no frontier. A tail call returns
  `CL_ERR_FRONTIER_UNAVAILABLE` (-31) when that keeper answers the fetch. When it does not answer
  in time, the player sees `no_answer`, and the call can be a successful stall instead.
- A client killed while a `TailStory` or `ReplayStory` call is in flight holds one of the
  player's two response-source permits until the posted reply ends. If the reply is still
  pending at `replay_ms` + `transfer_ms` + `attempt_ms` from query start (215 s with the
  template), or at the earlier closing limit once the player is stopping, the player requests
  cancellation. When the reply ends without an answer, the player tries to keep its memory
  until it shuts down. If that succeeds, the player releases the slot and permit at once.
  It logs an error for each park that leaves more than 64 replies or 64 MiB held. If the player cannot
  allocate a record to park the reply, the slot and permit stay taken and a managed
  `--stop` can still exit 27. With the `tcp` and `sockets` providers a send the provider
  already accepted to a stopped reader can outlast the cancellation request. Other queries
  still run while one permit is held.
  While both are held, the player refuses new queries: a 3.9.0 client that receives the
  refusal gets `CL_ERR_RPC_CAPACITY`, or `CL_ERR_NO_PLAYERS` if the player is closing, and a
  client that never receives it gets `CL_ERR_QUERY_TIMED_OUT`. See
  [Network and RPC](../configuration/network-and-rpc.md) for the exact limits.
- A tail behind the keepers' hot range reads the archive in calls of up to `max_events` events.
  The player has one archive reader thread, which takes the requests one after the other, each as
  soon as it is queued and the thread is free. A tail or replay that needs the archive waits for the
  reads queued before its own.
