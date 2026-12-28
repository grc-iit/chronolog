---
sidebar_position: 3
title: "ChronoKeeper"
---

# ChronoKeeper

**ChronoKeeper** is the component responsible for fast ingestion of the log events coming from the client processes, efficiently grouping them into partial StoryChunks and moving them down to the lower tier of ChronoLog system.

Most ChronoLog deployments would have ChronoKeeper processes running on the majority of the compute nodes and each Recording Group is expected to have multiple ChronoKeeper processes.

<svg viewBox="0 0 720 654" width="100%" xmlns="http://www.w3.org/2000/svg" fontFamily="system-ui, sans-serif">
  <rect x="0" y="0" width="720" height="654" rx="10" fill="#1e2330"/>

  {/* Title and outer border */}
  <text x="360" y="20" textAnchor="middle" fill="#c3e04d" fontSize="10" fontWeight="600">CHRONOKEEPER COMPONENTS</text>
  <rect x="20" y="30" width="680" height="614" rx="8" fill="none" stroke="#c3e04d" strokeWidth="1" strokeOpacity="0.25" strokeDasharray="8,4"/>
  <text x="32" y="44" fill="#c3e04d" fontSize="8" fontWeight="600" fillOpacity="0.6">CHRONOKEEPER</text>

  <g transform="translate(0, 30)">
  {/* Top annotation */}
  <text x="500" y="16" textAnchor="end" fill="#9ca3b0" fontSize="7" fontStyle="italic">Individual Events are streamed from the</text>
  <text x="500" y="26" textAnchor="end" fill="#9ca3b0" fontSize="7" fontStyle="italic">Client processes to the ChronoKeepers</text>

  {/* Arrow from annotation to Recording Service */}
  <line x1="440" y1="30" x2="440" y2="46" stroke="#c3e04d" strokeWidth="0.75" strokeOpacity="0.5"/>
  <polygon points="440,48 436,42 444,42" fill="#c3e04d" fillOpacity="0.6"/>

  {/* Keeper Recording Service */}
  <rect x="190" y="48" width="500" height="34" rx="6" fill="#252b3b" stroke="#c3e04d" strokeWidth="1" strokeOpacity="0.5"/>
  <circle cx="206" cy="65" r="3" fill="#c3e04d" fillOpacity="0.8"/>
  <text x="214" y="69" fill="#c3e04d" fontSize="10" fontWeight="600">Keeper Recording Service</text>

  {/* Accepted writes: Recording Service -> Ingestion Queue */}
  <line x1="545" y1="82" x2="545" y2="158" stroke="#c3e04d" strokeWidth="0.75" strokeOpacity="0.5"/>
  <polygon points="545,160 541,154 549,154" fill="#c3e04d" fillOpacity="0.6"/>
  <text x="551" y="118" fill="#9ca3b0" fontSize="6.5" fontStyle="italic">accepted writes (record_event)</text>

  {/* Durable writes: Recording Service -> Keeper Durable Writer */}
  <line x1="295" y1="82" x2="295" y2="94" stroke="#c3e04d" strokeWidth="0.75" strokeOpacity="0.5"/>
  <polygon points="295,96 291,90 299,90" fill="#c3e04d" fillOpacity="0.6"/>
  <text x="301" y="92" fill="#9ca3b0" fontSize="6.5" fontStyle="italic">durable writes (record_event_durable)</text>

  {/* Keeper Durable Writer */}
  <rect x="190" y="96" width="230" height="56" rx="6" fill="#252b3b" stroke="#c3e04d" strokeWidth="1" strokeOpacity="0.5"/>
  <circle cx="206" cy="113" r="3" fill="#c3e04d" fillOpacity="0.8"/>
  <text x="214" y="117" fill="#c3e04d" fontSize="10" fontWeight="600">Keeper Durable Writer</text>
  <text x="202" y="131" fill="#9ca3b0" fontSize="6.5">Appends the event to the WAL; after the sync,</text>
  <text x="202" y="142" fill="#9ca3b0" fontSize="6.5">passes it to the queue, then answers CL_SUCCESS</text>

  {/* Durable Writer -> Keeper WAL */}
  <line x1="190" y1="124" x2="177" y2="124" stroke="#c3e04d" strokeWidth="0.75" strokeOpacity="0.5"/>
  <polygon points="175,124 181,120 181,128" fill="#c3e04d" fillOpacity="0.6"/>

  {/* Keeper WAL */}
  <rect x="10" y="96" width="165" height="56" rx="6" fill="#252b3b" stroke="#c3e04d" strokeWidth="1" strokeOpacity="0.5"/>
  <circle cx="26" cy="113" r="3" fill="#c3e04d" fillOpacity="0.8"/>
  <text x="34" y="117" fill="#c3e04d" fontSize="9" fontWeight="600">Keeper WAL</text>
  <text x="18" y="129" fill="#9ca3b0" fontSize="6.5">Group commit and fdatasync to segments</text>
  <text x="18" y="138" fill="#9ca3b0" fontSize="6.5">on a local drive; released once ChronoGrapher</text>
  <text x="18" y="147" fill="#9ca3b0" fontSize="6.5">confirms, replayed into chunks at a restart</text>

  {/* Durable Writer -> Ingestion Queue */}
  <line x1="295" y1="152" x2="295" y2="158" stroke="#c3e04d" strokeWidth="0.75" strokeOpacity="0.5"/>
  <polygon points="295,160 291,154 299,154" fill="#c3e04d" fillOpacity="0.6"/>

  <g transform="translate(0, 64)">
  {/* Event Ingestion Queue */}
  <rect x="190" y="96" width="500" height="34" rx="6" fill="#252b3b" stroke="#c3e04d" strokeWidth="1" strokeOpacity="0.5"/>
  <circle cx="206" cy="113" r="3" fill="#c3e04d" fillOpacity="0.8"/>
  <text x="214" y="117" fill="#c3e04d" fontSize="10" fontWeight="600">Event Ingestion Queue</text>

  {/* Arrow: Ingestion Queue -> Keeper Data Store */}
  <line x1="440" y1="130" x2="440" y2="152" stroke="#c3e04d" strokeWidth="0.75" strokeOpacity="0.5"/>
  <polygon points="440,154 436,148 444,148" fill="#c3e04d" fillOpacity="0.6"/>

  {/* Keeper Data Store container */}
  <rect x="190" y="154" width="500" height="236" rx="6" fill="none" stroke="#4a90a4" strokeWidth="0.75" strokeDasharray="6,3" strokeOpacity="0.4"/>
  <text x="202" y="170" fill="#4a90a4" fontSize="8" fontWeight="600" fillOpacity="0.7">KEEPER DATA STORE</text>

  {/* Vertical label bar */}
  <rect x="200" y="180" width="60" height="196" rx="4" fill="#252b3b" stroke="#3a4050" strokeWidth="0.75"/>
  <text x="230" y="285" fill="#e4e7ed" fontSize="8" transform="rotate(-90 230 285)" textAnchor="middle">Keeper Data Store</text>

  {/* Story 1 Pipeline */}
  <rect x="275" y="180" width="125" height="196" rx="4" fill="#252b3b" stroke="#c3e04d" strokeWidth="0.75" strokeOpacity="0.4"/>
  <text x="337" y="196" textAnchor="middle" fill="#c3e04d" fontSize="8" fontWeight="600">Story 1 Pipeline</text>
  <rect x="285" y="204" width="22" height="16" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="311" y="204" width="22" height="16" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="337" y="204" width="22" height="16" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="363" y="204" width="22" height="16" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="285" y="224" width="22" height="16" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="311" y="224" width="22" height="16" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="337" y="224" width="22" height="16" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="363" y="224" width="22" height="16" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="285" y="244" width="22" height="16" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="311" y="244" width="22" height="16" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="337" y="244" width="22" height="16" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="363" y="244" width="22" height="16" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="285" y="264" width="22" height="16" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="311" y="264" width="22" height="16" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="337" y="264" width="22" height="16" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="363" y="264" width="22" height="16" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="285" y="284" width="22" height="16" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="311" y="284" width="22" height="16" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="337" y="284" width="22" height="16" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="363" y="284" width="22" height="16" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="285" y="304" width="22" height="16" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="311" y="304" width="22" height="16" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="337" y="304" width="22" height="16" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="363" y="304" width="22" height="16" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="285" y="324" width="22" height="16" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="311" y="324" width="22" height="16" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="337" y="324" width="22" height="16" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="363" y="324" width="22" height="16" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="285" y="344" width="22" height="16" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="311" y="344" width="22" height="16" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="337" y="344" width="22" height="16" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="363" y="344" width="22" height="16" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>

  {/* Story 2 Pipeline */}
  <rect x="410" y="180" width="125" height="196" rx="4" fill="#252b3b" stroke="#c3e04d" strokeWidth="0.75" strokeOpacity="0.4"/>
  <text x="472" y="196" textAnchor="middle" fill="#c3e04d" fontSize="8" fontWeight="600">Story 2 Pipeline</text>
  <rect x="420" y="204" width="22" height="16" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="446" y="204" width="22" height="16" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="472" y="204" width="22" height="16" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="498" y="204" width="22" height="16" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="420" y="224" width="22" height="16" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="446" y="224" width="22" height="16" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="472" y="224" width="22" height="16" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="498" y="224" width="22" height="16" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="420" y="244" width="22" height="16" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="446" y="244" width="22" height="16" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="472" y="244" width="22" height="16" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="498" y="244" width="22" height="16" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="420" y="264" width="22" height="16" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="446" y="264" width="22" height="16" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="472" y="264" width="22" height="16" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="498" y="264" width="22" height="16" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="420" y="284" width="22" height="16" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="446" y="284" width="22" height="16" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="472" y="284" width="22" height="16" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="498" y="284" width="22" height="16" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="420" y="304" width="22" height="16" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="446" y="304" width="22" height="16" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="472" y="304" width="22" height="16" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="498" y="304" width="22" height="16" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="420" y="324" width="22" height="16" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="446" y="324" width="22" height="16" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="472" y="324" width="22" height="16" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="498" y="324" width="22" height="16" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="420" y="344" width="22" height="16" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="446" y="344" width="22" height="16" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="472" y="344" width="22" height="16" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="498" y="344" width="22" height="16" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>

  {/* Story 3 Pipeline */}
  <rect x="545" y="180" width="125" height="196" rx="4" fill="#252b3b" stroke="#c3e04d" strokeWidth="0.75" strokeOpacity="0.4"/>
  <text x="607" y="196" textAnchor="middle" fill="#c3e04d" fontSize="8" fontWeight="600">Story 3 Pipeline</text>
  <rect x="555" y="204" width="22" height="16" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="581" y="204" width="22" height="16" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="607" y="204" width="22" height="16" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="633" y="204" width="22" height="16" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="555" y="224" width="22" height="16" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="581" y="224" width="22" height="16" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="607" y="224" width="22" height="16" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="633" y="224" width="22" height="16" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="555" y="244" width="22" height="16" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="581" y="244" width="22" height="16" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="607" y="244" width="22" height="16" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="633" y="244" width="22" height="16" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="555" y="264" width="22" height="16" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="581" y="264" width="22" height="16" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="607" y="264" width="22" height="16" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="633" y="264" width="22" height="16" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="555" y="284" width="22" height="16" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="581" y="284" width="22" height="16" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="607" y="284" width="22" height="16" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="633" y="284" width="22" height="16" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="555" y="304" width="22" height="16" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="581" y="304" width="22" height="16" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="607" y="304" width="22" height="16" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="633" y="304" width="22" height="16" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="555" y="324" width="22" height="16" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="581" y="324" width="22" height="16" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="607" y="324" width="22" height="16" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="633" y="324" width="22" height="16" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="555" y="344" width="22" height="16" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="581" y="344" width="22" height="16" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="607" y="344" width="22" height="16" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>
  <rect x="633" y="344" width="22" height="16" rx="2" fill="#1e2330" stroke="#3a4050" strokeWidth="0.5"/>

  {/* Left-side: Keeper Registry Client */}
  <text x="92" y="155" textAnchor="middle" fill="#9ca3b0" fontSize="6.5" fontStyle="italic">ChronoKeeper Registration</text>
  <text x="92" y="163" textAnchor="middle" fill="#9ca3b0" fontSize="6.5" fontStyle="italic">and Heartbeat Msgs</text>
  <rect x="10" y="170" width="165" height="50" rx="6" fill="#252b3b" stroke="#c3e04d" strokeWidth="1" strokeOpacity="0.5"/>
  <circle cx="26" cy="190" r="3" fill="#c3e04d" fillOpacity="0.8"/>
  <text x="34" y="194" fill="#c3e04d" fontSize="9" fontWeight="600">Keeper Registry Client</text>
  <text x="26" y="208" fill="#9ca3b0" fontSize="6.5">{"Registration & Heartbeat msgs"}</text>
  {/* Arrow going left out */}
  <polygon points="2,190 8,186 8,194" fill="#c3e04d" fillOpacity="0.6"/>
  <line x1="8" y1="190" x2="10" y2="190" stroke="#c3e04d" strokeWidth="0.75" strokeOpacity="0.5"/>

  {/* Left-side: Data Store Admin Service */}
  <rect x="10" y="240" width="165" height="50" rx="6" fill="#252b3b" stroke="#c3e04d" strokeWidth="1" strokeOpacity="0.5"/>
  <circle cx="26" cy="260" r="3" fill="#c3e04d" fillOpacity="0.8"/>
  <text x="34" y="264" fill="#c3e04d" fontSize="9" fontWeight="600">DataStore Admin Service</text>
  <text x="26" y="278" fill="#9ca3b0" fontSize="6.5">{"Start/Stop Story recording notifications"}</text>
  {/* Arrow coming in from left */}
  <line x1="2" y1="260" x2="10" y2="260" stroke="#c3e04d" strokeWidth="0.75" strokeOpacity="0.5"/>
  <polygon points="10,260 4,256 4,264" fill="#c3e04d" fillOpacity="0.6"/>
  <text x="92" y="302" textAnchor="middle" fill="#9ca3b0" fontSize="6.5" fontStyle="italic">Notifications from the ChronoVisor</text>
  <text x="92" y="310" textAnchor="middle" fill="#9ca3b0" fontSize="6.5" fontStyle="italic">{"to Start & Stop Story Recording"}</text>
  {/* Arrow from Admin Service to Data Store */}
  <line x1="175" y1="265" x2="188" y2="265" stroke="#c3e04d" strokeWidth="0.75" strokeOpacity="0.5"/>
  <polygon points="190,265 184,261 184,269" fill="#c3e04d" fillOpacity="0.6"/>

  {/* Arrow: Keeper Data Store -> Extraction Queue */}
  <line x1="440" y1="390" x2="440" y2="404" stroke="#c3e04d" strokeWidth="0.75" strokeOpacity="0.5"/>
  <polygon points="440,406 436,400 444,400" fill="#c3e04d" fillOpacity="0.6"/>

  {/* StoryChunk Extraction Queue */}
  <rect x="190" y="406" width="500" height="34" rx="6" fill="#252b3b" stroke="#c3e04d" strokeWidth="1" strokeOpacity="0.5"/>
  <circle cx="206" cy="423" r="3" fill="#c3e04d" fillOpacity="0.8"/>
  <text x="214" y="427" fill="#c3e04d" fontSize="10" fontWeight="600">StoryChunk Extraction Queue</text>
  <text x="380" y="427" fill="#9ca3b0" fontSize="6.5">Sealed chunks; the Chunk Retention Store keeps each until ChronoGrapher confirms</text>

  {/* Arrows to extractors */}
  <line x1="350" y1="440" x2="300" y2="462" stroke="#c3e04d" strokeWidth="0.75" strokeOpacity="0.5"/>
  <polygon points="300,464 296,458 304,458" fill="#c3e04d" fillOpacity="0.6"/>
  <line x1="530" y1="440" x2="560" y2="462" stroke="#c3e04d" strokeWidth="0.75" strokeOpacity="0.5"/>
  <polygon points="560,464 556,458 564,458" fill="#c3e04d" fillOpacity="0.6"/>

  {/* CSV File Extractor */}
  <rect x="190" y="464" width="220" height="40" rx="6" fill="#252b3b" stroke="#c3e04d" strokeWidth="1" strokeOpacity="0.5"/>
  <circle cx="206" cy="484" r="3" fill="#c3e04d" fillOpacity="0.8"/>
  <text x="214" y="488" fill="#c3e04d" fontSize="10" fontWeight="600">CSV File Extractor</text>

  {/* RDMA Extractor */}
  <rect x="430" y="464" width="260" height="40" rx="6" fill="#252b3b" stroke="#c3e04d" strokeWidth="1" strokeOpacity="0.5"/>
  <circle cx="446" cy="484" r="3" fill="#c3e04d" fillOpacity="0.8"/>
  <text x="454" y="488" fill="#c3e04d" fontSize="10" fontWeight="600">RDMA Extractor</text>

  {/* Arrows down from extractors */}
  <line x1="300" y1="504" x2="300" y2="524" stroke="#c3e04d" strokeWidth="0.75" strokeOpacity="0.5"/>
  <polygon points="300,526 296,520 304,520" fill="#c3e04d" fillOpacity="0.6"/>
  <line x1="560" y1="504" x2="560" y2="524" stroke="#c3e04d" strokeWidth="0.75" strokeOpacity="0.5"/>
  <polygon points="560,526 556,520 564,520" fill="#c3e04d" fillOpacity="0.6"/>

  {/* Bottom annotation */}
  <text x="360" y="545" textAnchor="middle" fill="#9ca3b0" fontSize="7" fontStyle="italic">Partial StoryChunks are drained to the ChronoGrapher or extracted to the local files</text>
  </g>
  </g>
</svg>

| Component                       | Description                                                                                                                                                                                                                                                                                                                                                                                                                                       |
| ---------------------------------| ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| **Keeper Data Store**           | The main ChronoKeeper module. A collection of Story pipelines for all actively recorded Stories in the Recording Group. Instantiates a Story pipeline when ChronoKeeper receives a StartStoryRecording notification and dismantles it after StopStoryRecording. Sequencing threads are responsible for ordering ingested log events and grouping them into time-range bound StoryChunks. (See ChronoLog Story Pipeline Data Model for reference.) |
| **Keeper Recording Service**    | Listens to incoming streams of log events from client applications (`record_event` for accepted writes, `record_event_durable` for durable ones), checks new events against the [ingest window](#ingest-window), serves on-demand playback directly from keeper memory via `tail_get_sequences` and `tail_get_events`, and serves ChronoPlayer's replay range fetches (`story_range_fetch`), each reply with the keeper's [sealed frontier](#sealed-frontier). |
| **Keeper Durable Writer (`KeeperDurableWriter`)** | Answers `record_event_durable`. It checks that the story id matches the chronicle and story names, checks new events against the [ingest window](#ingest-window), refuses the write with `CL_ERR_DURABILITY_FULL` above `durable_cap_mb` of chunks ChronoGrapher has not confirmed, appends the event to the WAL, and after the WAL's sync passes the event to the Ingestion Queue and answers `CL_SUCCESS`. A durable retry gets `CL_SUCCESS` without storing a second event while the keeper's WAL still holds the event (synced and not yet released). A retry that arrives while an earlier attempt is in progress waits for it and gets that attempt's answer, which can be a refusal. See [WAL release](./keeper-wal.md#release). |
| **Keeper WAL (`KeeperWal`)** | The write-ahead log, used only when `WAL.enabled` is set. It writes every durable event queued while the previous `fdatasync` ran as one group to pre-zeroed segments on a local drive, and answers the whole group after the sync. The retention store tells it when a chunk is confirmed, and a segment can be deleted once the WAL has released every event in it. At startup the keeper recovers the WAL and replays its events into sealed chunks before it takes requests. See [Keeper WAL](./keeper-wal.md). |
| **Keeper Chunk Retention Store (`KeeperChunkRetentionStore`)** | Owns every sealed StoryChunk until ChronoGrapher confirms it is written to HDF5, and indexes the most recent sealed events per story to serve `playback(N)` from memory with no payload copy. See [Durable Chunk Retention](./durable-retention.md). |
| **Ingestion Queue**             | A collection of IngestionHandles for actively recorded stories the ChronoKeeper is expecting events for. Receives log events from the Keeper Recording Service and attributes them to the appropriate Story Ingestion Handles. Also recovers late orphaned events for retired stories before archival.                                                                                                                                            |
| **StoryChunk Extraction Queue** | A mutex-protected deque of StoryChunk pointers, serving as the communication boundary between the Chunk Retention Store and the ExtractionModule. |
| **ExtractionModule**            | A configurable pipeline of extractors that consumes retired StoryChunks from the extraction queue and forwards each chunk through every extractor in the chain. The module owns a fixed-size pool of extraction-stream threads (`extraction_stream_count`) that drain the queue in parallel. Available extractor types: **`csv_extractor`** writes chunks to a local POSIX directory; **`single_endpoint_rdma_extractor`** drains chunks to a single RDMA endpoint (typically a ChronoGrapher); **`dual_endpoint_rdma_extractor`** fans chunks out to two RDMA endpoints simultaneously (typically a ChronoGrapher and a ChronoPlayer). The chain is assembled from JSON at startup — see [Server Configuration → ExtractionModule](../configuration/server-configuration.md#extractionmodule). |
| **KeeperRegistryClient**        | The client side of RPC communication between the ChronoKeeper process and ChronoVisor's Recording Process Registry Service. Sends register/unregister and heartbeat/statistics messages to ChronoVisor.                                                                                                                                                                                                                                           |
| **DataStoreAdminService**       | Listens to Start/Stop Story recording notifications from ChronoVisor, which trigger instantiation or dismantling of the appropriate StoryPipelines, and to ChronoGrapher's persisted-watermark reports (`report_story_watermarks`), which let the retention store free persisted chunks. |

---

## Ingest Window

A ChronoKeeper admits an event only if its timestamp, which the client assigned, falls inside the
keeper's ingest window. The window is judged by the keeper's own clock and applies to every story the
keeper records:

- **Admission floor.** The oldest timestamp the keeper admits. It never decreases while the keeper
  runs. Whenever the keeper updates it from a clock sample, it raises it to at least the
  clock-derived floor: the keeper's clock minus `ingest_late_bound_secs` (5 s), or 0 if the clock
  reads less. Each window check does that before it compares the timestamp; between updates the
  floor can lag the clock-derived floor. A keeper clock that steps back does not move the floor back,
  so the floor can then be above the clock-derived floor. A write with a new event identity
  older than the floor gets `CL_ERR_EVENT_TOO_LATE` (-14).
- **Early bound.** An event more than `ingest_early_bound_secs` (30 s) ahead of the keeper's clock is
  refused with `CL_ERR_EVENT_TOO_EARLY` (-15).

The check covers accepted and durable writes, also for a story the keeper has no pipeline for yet. A
refused attempt stores nothing: not in a chunk and not in the WAL. (An earlier attempt of a retried
durable write may still be stored.) See
[the error codes](../../client/cpp/error-codes.md#ingest-window-codes) for what the client does.

The keeper checks for a durable retry before checking the window. A durable retry gets
`CL_SUCCESS` without storing a second event while the keeper's WAL still holds the event (synced
and not yet released). A retry that arrives while an earlier attempt is in progress waits for
it and gets that attempt's answer, which can be a refusal. The identity is the story ID,
timestamp, client ID and event index.

The WAL releases the event when its chunk is confirmed (archived by the grapher or extracted
by a keeper that has no grapher), when the pipeline discards the event or its chunk, or when
the story is destroyed. See [WAL release](./keeper-wal.md#release).

The keeper does not check the window again for events it reads from the WAL after a restart.

A running keeper holds the floor in memory. With the WAL on in `reject` mode, it also saves a
[floor reservation](./keeper-wal.md#floor-reservation), and a keeper restarted with a valid one starts
the floor at the higher of the reservation and the clock-derived floor. Otherwise a restarted keeper
starts the floor at the clock-derived floor again.

The keeper logs its admission counts at INFO, every minute while they or `slot_waits` change and once
at exit, in the line that starts `Ingest counts`. The line ends with `slot_waits=<n>`: the number of
admission checks whose scan of the 64 admission slots found none it could claim and that then waited,
yielding and scanning again until it claimed one. A check counts once, however many scans it takes.
The scan tries the slots one at a time, so a check can wait while fewer than 64 slots are held at any
one instant. A refused write releases its slot inside the check. An admitted accepted write releases
it when its event is queued. A durable write releases it when the request returns, which can include
pipeline setup, the enqueue and the WAL `fdatasync`; a durable retry answered from the WAL takes no
slot. Under `off` the slot is released before the check returns, though a concurrent check can still
wait.

The settings are the keeper's
[`DataStoreInternals`](../configuration/server-configuration.md#ingest-window) keys, and the clocks
of client and keeper hosts have to be [synchronized](../deployment/multi-node.md#clock-synchronization).
[Ingest Window Terms](./ingest-window-terms.md) lists the terms of this section and the next.

### Sealing follows the admission floor

With `ingest_window_mode` `reject`, the default, the keeper's periodic sealing pass seals a chunk once
the **seal bound** has reached the chunk's end; a pipeline that retires seals its remaining chunks
without waiting for it (below). The seal bound is the admission floor, which can be held back by:

- any admission still in progress on the keeper, of any story, from the window check until the event
  is queued. A durable write waiting for its WAL sync can therefore hold back another story's seal;
- any event of the story that the keeper admitted and has not yet merged into a chunk.

[What bounds it](#what-bounds-it) gives the exact rule. Nothing older than the bound can still arrive
in that chunk. An idle story seals too, because the sealing pass advances the floor itself.

So in normal operation `story_chunk_duration_secs` and `ingest_late_bound_secs` set how soon the
sealing pass seals a chunk. With the
template's 10 s and 5 s, the chunk starting at time `c` normally seals at about `c + 15 s`, plus up to
about 1 s for the keeper's collection pass, which is about 5 to 16 s after an event's timestamp. That
is an estimate for normal operation, not a limit on the time from a write to its visibility: a held
back bound delays the seal, and an event stamped ahead of the keeper's clock waits that much longer.
In this mode the sealing pass does not use `acceptance_window_secs`; the setting is only a minimum wait
before a story's pipeline retires, such as after the story stops (below). Also, no chunk is ever added
before the start of a story's timeline for a late event.

When a story stops recording, its pipeline stays until the seal bound has passed the time of the stop
plus `ingest_early_bound_secs`, so that every event admitted before the stop, including one stamped
ahead of the keeper's clock, is in the pipeline when it retires. With the template this is about 35 s.
It is never shorter than `acceptance_window_secs`. Chunks that have not sealed by then are sealed
when the pipeline retires. The exception is a keeper clock that steps backward between an event's
admission and the stop: the event can miss the pipeline, and then goes to a recovery chunk, which is
archived. A keeper that is shutting down does not wait for the seal bound: it retires each pipeline
once its `acceptance_window_secs` wait is over.

A new pipeline starts early enough to take the admitted events that are already waiting for it.

### `off` mode

With `ingest_window_mode` `off`, the keeper behaves as in 3.7.0: it admits every event, and seals a
chunk `acceptance_window_secs` after the chunk's end (the decay grace). An event older than the
story's timeline makes the keeper add chunks before it and change that story's decay grace.

### Change from 3.7.0

Up to 3.7.0 a keeper answered a late event with `CL_SUCCESS`. The event could end up in a recovery
chunk, or be dropped, and the writer was not told. Chunks sealed `acceptance_window_secs` after their
end, 25 s after their start with the template. With the default `reject` mode a late or early event is
now refused with an error, and chunks seal about 10 s sooner.

---

## Sealed Frontier

With each reply to a replay range fetch (`story_range_fetch`), a keeper returns `final_below`, its
**sealed frontier** for the story: a time up to which the keeper's answer is final. With it comes
`frontier_state`, which says whether the value is a claim and, when it is not, why. ChronoPlayer
uses both to decide `complete_through` for a replay, and how far a tail can go; see
[Range reads](./chronoplayer.md#range-reads) and [Tail reads](./chronoplayer.md#tail-reads).

### What it promises

Take a reply to a fetch of `[start, end)` whose `frontier_state` is `claim`. Every matching event of
the story in `[start, end)` with a timestamp strictly below `final_below`, that this keeper holds or
will ever hold, is in that reply or is already visible in the archive. The keeper leaves out of a reply the
events that are visible in the archive below its last known
[persisted watermark](./durable-retention.md) (`known_W`), and it frees a chunk only after that.
The reply says nothing about events outside `[start, end)`.

A reply cut short by the fetch's match cap (`truncated`) carries the same value and state, and
narrows this keeper's promise above by its last served key. The keeper walks its retained events of
`[start, end)` in event order (timestamp, then client id, then event index), leaves out those already
visible in the archive below `known_W`, and sends matching events until the cap. The capped reply
holds a prefix of the events the keeper could send. Every matching event of the story that the keeper
holds or will ever hold is in the reply or visible in the archive if it is in `[start, end)`, its
timestamp is below `final_below`, and its key is at most the last served key. The last served key is
the larger of the last keys in `events` and `unconfirmed_events`. A capped reply
that served no event claims nothing at or above `start`. The limits under
[What it does not promise](#what-it-does-not-promise), such as a destroyed story, apply to it too.

The keeper samples the value **before** it takes the snapshot of its retained chunks for the reply.
So a chunk that seals between the two is in the reply or above `final_below`, never below it and
missing.

`final_below` never decreases on one keeper while that keeper runs, apart from the replies that carry
0. A reader that wants a value that survives keeper restarts keeps the largest one it has seen.

A value covers one keeper. A story is spread over the keepers of its recording group, so a statement
about the whole story needs the smallest bound over all of them (for a capped reply, its last
served key when that is lower), and no claim if any of them does not answer or answers without a
claim.

### When it is 0

0 claims nothing. It is not a time, and a reader must not compare event timestamps with it.
`frontier_state` says why the value is 0. It is one byte, `chronolog::FrontierState` in
`HotRangeResponse.h`:

| `frontier_state` | Value | `final_below` | Meaning |
|---|---:|---|---|
| `claim` | 1 | the sealed frontier | The promise above holds. A value above 0 always comes with `claim`. With 0, the keeper answered and its frontier is 0, so the reply claims nothing; a keeper whose clock reads at most `ingest_late_bound_secs` past the Unix epoch, as a test clock can, reports this. |
| `mode_off` | 2 | 0 | The keeper runs with `ingest_window_mode` `off`. |
| `restart_gate` | 3 | 0 | The keeper has not passed its restart gate (below). |
| `none` | 0 | 0 | No claim. The keeper has no frontier source, the predicate is invalid, the filtered scan ran out of time, or ChronoPlayer filled in the reply for a keeper that did not answer. |

The restart gate, in `reject` mode: a keeper that starts without a floor reservation (WAL off, or no
valid `admission_floor` file) reports 0 for at least the first `ingest_late_bound_secs` after it
starts, measured on the steady clock. With the WAL on it also reports 0 until it has saved and synced
its first reservation, so a WAL drive that refuses the write leaves the keeper without a claim. A
keeper that restores a valid file has no gate.

For a keeper that did not answer a fetch, ChronoPlayer fills in 0 with `none`. Its `answered` field,
which ChronoPlayer sets and the keeper does not send, is the only sign that the keeper did not answer.
`none` is the zero value, so a reply that sets neither field makes no claim.

A reply cut short by the match cap keeps the sampled value and state. Its `claim` stops at the last
served key. An invalid predicate or a filtered scan that ran out of time returns an empty reply with
`truncated` set, `frontier_state` `none` and `final_below` 0.

The two fields are added to the end of the `story_range_fetch` reply, `final_below` after `truncated`
and `frontier_state` after `final_below`, so keepers and players have to run the same version.

### What bounds it

For a story the keeper records, the frontier is the start of the story's oldest open chunk, that is,
the end of the last chunk it sealed. It therefore moves one chunk at a time. The chunks seal by the
[seal bound](#sealing-follows-the-admission-floor): the lower of a keeper-wide high-water mark and
the story's oldest [pending event](./ingest-window-terms.md#pending-event). The high-water mark is the
largest value the keeper has computed so far of the lower of the admission floor and the lowest floor
published by an admission in progress on the keeper, so an admission that registers late does not
pull the bound back. An admission publishes the floor it read before its check raises the floor to at
least the clock-derived floor, so the published value can be lower than the floor the admission
checks against. With the template, the frontier of a recorded story
trails the keeper's clock by about 5 to 16 s; in normal operation `story_chunk_duration_secs` and
`ingest_late_bound_secs` set that lag, and a held back seal bound makes it longer.

For a story the keeper does not record (its pipeline retired, or the keeper never had one since it
started), the frontier is the seal bound itself.

A keeper therefore keeps reporting the seal bound after it stops recording a story, and the value
keeps rising after the writers have released it. Acquiring the story again does not lower it: the
keeper keeps a high-water mark for each story it has had a pipeline for, and seeds it with the seal
bound when it creates the pipeline. A new pipeline can start its timeline at an earlier chunk boundary
than a value already reported; the keeper reports the higher value.

With the WAL on, a keeper never reports a value above the floor reservation in force: the one it
restored at startup, or the last one it saved and synced since. If saving fails, the frontier stops
rising at that reservation. With the WAL off there is no such limit once the restart gate is past.

### What it does not promise

`final_below` is not a durability promise.

- An accepted write is only in keeper memory until ChronoGrapher confirms its chunk. A keeper that
  crashes loses the accepted events of its unconfirmed chunks, including events below a `final_below`
  it reported. Durable events come back from the [WAL](./keeper-wal.md).
- A destroyed story's chunks are freed without being written.
- A restart without a reservation (the WAL off, or the WAL on with `admission_floor` missing or
  corrupt) only brings the restart gate. A keeper clock that stepped back across such a restart can
  then admit events below a value the old process reported.
- An acknowledged write that would be merged below the start of its story's timeline is discarded, not
  added below the frontier. With `reject` this can happen only after a keeper clock steps backward. The
  keeper logs an ERROR with `late_merge` and counts it as `late_merges` in its periodic and exit
  `[ChronoKeeper] Ingest counts` lines.
- A keeper that leaves the recording group takes its frontier with it, while its events may not be in
  the archive yet.

---

## On-Demand Playback

In ChronoLog 3.1+, ChronoKeeper directly serves playback queries from client applications (`StoryHandle::playback`):

1. **`tail_get_sequences(story_id, n)`**: Returns up to $n$ newest `EventSequence` keys for a story held in keeper memory.
2. **`tail_get_events(story_id, seqs)`**: Returns the full `LogEvent` payloads for the specific sequences requested by the client after client-side global merging.

`playback` returns the last $N$ events in keeper memory, with no resume position and no completeness claim. A reader that follows a story as it grows uses the story tail through ChronoPlayer instead; see [Tail reads](./chronoplayer.md#tail-reads). For full architectural details on zero-copy indexing, capacity bounds, and live unsealed reads, see [On-Demand Playback Architecture](./on-demand-tail-read.md). How sealed chunks are kept until they are persisted is described in [Durable Chunk Retention](./durable-retention.md).

### Filtered reads

The keeper checks the predicate while scanning retained events and, for replay when enabled,
events in open chunks. It checks each event before copying it into the reply, so the fetch cap
counts matches. The scan runs in slices and releases its locks between slices. It pauses before
taking the locks again so writers can use them. A scan that finishes within its budget reports how
far the archive had confirmed the story and the oldest event time the keeper still held when the
scan ended.

See [Filtered read limits](./on-demand-tail-read.md#filtered-read-limits) for the fetch budget
and the effect on archive reads.
