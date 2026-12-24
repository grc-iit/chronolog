---
sidebar_position: 1
title: "Overview"
---

# Data Model Overview

ChronoLog's data model organizes time-series log events from distributed HPC applications into a hierarchical structure. Events flow from client processes through a multi-tier distributed pipeline, ultimately reaching persistent storage. The model is designed to support high-throughput ingestion from many concurrent clients while preserving event ordering within each Story.

## Key Concepts

Client-oriented:
- **[Chronicle](./concepts.md#chronicle)** — A named top-level container that groups related Stories. Identified by `CityHash64(chronicleName)`.
- **[Story](./concepts.md#story)** — A time-series dataset within a Chronicle representing a logical event stream. Carries internal default attributes for indexing granularity, type, tiering policy, and access permission.
- **[Event](./concepts.md#event)** — The atomic data unit, carrying a timestamp, client ID, event index, and an opaque payload. Ordered within its Story by `EventSequence = (eventTime, clientId, eventIndex)`.

Internal:
- **[StoryChunk](./concepts.md#storychunk)** — A time-windowed batch of Events `[startTime, endTime)`. The unit of data movement through the distributed pipeline, merged from partial chunks produced by multiple ChronoKeepers. It is transparent to the users.
- **[Archive](./concepts.md#archive)** — HDF5 files written by the Grapher and read by the Player for replay.

For detailed definitions and configuration options, see [Concepts](./concepts.md).

## Data Lifecycle

Events follow a well-defined path through the system. Client applications create Events and send them to ChronoKeeper processes running on compute nodes. ChronoKeepers batch these Events into StoryChunks during time-windowed acceptance periods. When the window closes, the StoryChunk is shipped to a ChronoGrapher process on a storage node, which merges partial chunks from different ChronoKeepers into a unified StoryPipeline. Finally, merged StoryChunks are extracted and persisted to the storage layer (HDF5 files). For a detailed walkthrough of this pipeline, see [Distributed Story Pipeline](./story-pipeline.md).

## Further Reading

| Topic | Page |
|---|---|
| Concept definitions and details | [Concepts](./concepts.md) |
| Distributed pipeline design | [Distributed Story Pipeline](./story-pipeline.md) |
