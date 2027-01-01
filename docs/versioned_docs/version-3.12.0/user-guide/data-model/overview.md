---
sidebar_position: 1
title: "Overview"
---

# Data Model Overview

ChronoLog's data model organizes time-series log events from distributed HPC applications into a hierarchical structure. Events flow from client processes through a multi-tier distributed pipeline, ultimately reaching persistent storage. The model is designed to support high-throughput ingestion from many concurrent clients while preserving global event ordering.

## Key Concepts

Client-oriented:
- **[Chronicle](./concepts.md#chronicle)** — A named top-level container that groups related Stories. Identified by `CityHash64(chronicleName)`.
- **[Story](./concepts.md#story)** — A time-series dataset within a Chronicle representing a logical event stream. Attributes for indexing, tiering, and access control are reserved for future use.
- **[Event](./concepts.md#event)** — The atomic data unit, carrying a timestamp, client ID, event index, an opaque payload, and optionally a kind, an actor, attributes and links. Ordered within each story by `EventSequence = (eventTime, clientId, eventIndex)`.

Internal:
- **[StoryChunk](./concepts.md#storychunk)** — A time-windowed batch of Events `[startTime, endTime)`. The unit of data movement through the distributed pipeline, merged from partial chunks produced by multiple ChronoKeepers. It is transparent to the users. Keepers buffer events in these chunks, and the grapher writes its merged chunks to the archive.
- **[Archive](./concepts.md#archive)** — The on-disk HDF5 files and manifest logs that store archived story data.

For detailed definitions and configuration options, see [Concepts](./concepts.md).

## Data Lifecycle

Events follow a well-defined path through the system. Client applications create Events and send them to ChronoKeeper processes running on compute nodes; a durable Event is written to the keeper's write-ahead log and synced before the client is answered (see [Keeper WAL](../architecture/keeper-wal.md)). ChronoKeepers batch events into keeper partial chunks and send them to ChronoGrapher after sealing. The grapher merges received keeper partial chunks and writes its merged chunks to HDF5. For a detailed walkthrough of this pipeline, see [Distributed Story Pipeline](./story-pipeline.md).

## Further Reading

| Topic | Page |
|---|---|
| Concept definitions and details | [Concepts](./concepts.md) |
| Distributed pipeline design | [Distributed Story Pipeline](./story-pipeline.md) |
