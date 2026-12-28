---
sidebar_position: 5
title: "Performance Tuning"
---

# Performance Tuning

This page covers the configuration knobs that most directly affect ChronoLog's throughput, latency, and memory usage. All settings below live in `default_conf.json` under the relevant component block.

## Story Chunk Settings

A *story chunk* is the unit of data that flows through the pipeline: Keeper buffers events into chunks, drains them to Grapher, which persists them to storage. Three parameters govern chunk behavior in `DataStoreInternals`.

### `max_story_chunk_size`

Maximum size of a single story chunk in the number of Events.

| Component     | Default |
| ---------------| ---------|
| ChronoKeeper  | `4096`  |
| ChronoGrapher | `4096`  |
| ChronoPlayer  | `4096`  |

**Effect**: larger chunks reduce per-chunk overhead (fewer RPC calls, fewer I/O operations) but increase memory usage and the minimum latency before an event reaches persistent storage. Tune this based on your expected event payload size.

### `story_chunk_duration_secs`

Length of the time range covered by each chunk, in seconds. A chunk can accept events after its range ends.

| Component | Default |
|---|---|
| ChronoKeeper | `10` |
| ChronoGrapher | `30` |
| ChronoPlayer | `60` |

**Effect**: shorter durations reduce end-to-end latency from write to persistent storage at the cost of more frequent RPC round-trips. Longer durations improve batching efficiency. The ChronoKeeper value is the most latency-sensitive; the ChronoGrapher/ChronoPlayer values affect how quickly data becomes queryable.

### `acceptance_window_secs`

Extra time after a chunk's end before the pipeline seals it, in seconds.

| Component | Default |
|---|---|
| ChronoKeeper | `15` |
| ChronoGrapher | `60` |

**Effect**: a wider window accommodates clock skew between client hosts and the ChronoKeeper nodes, and allows late-arriving events to be stored correctly. Narrowing the window closes chunks sooner and can leave late arrivals out of the initial merge.

### `inactive_story_delay_secs`

Delay in seconds the grapher and player uses when retiring a stopped story.

| Component | Default |
|---|---|
| ChronoPlayer | `300` |
| ChronoGrapher | `300` |

**Effect**: longer delays keep story state warm, reducing re-initialization cost when a story becomes active again. Shorter delays free memory sooner in workloads with many short-lived or bursty stories.

## Ingestion Thread Count

Each component's ingestion RPC service exposes an `IngestionThreadCount` knob that controls how many worker threads serve incoming requests.

| Component                                       | Default | Tunes                                                                          |
| ----------------------------------------------- | ------- | ------------------------------------------------------------------------------ |
| `KeeperRecordingService.IngestionThreadCount`   | `4`     | Concurrent client → Keeper event ingestion. Raise for high client fan-in.      |
| `KeeperGrapherDrainService.IngestionThreadCount`| `1`     | Concurrent Keeper → Grapher chunk drain. Raise for multi-Keeper deployments.   |
| `PlaybackQueryService.IngestionThreadCount`     | `1`     | Concurrent client → Player replay queries. Raise for concurrent readers.     |

**Effect**: more threads improve RPC concurrency at the cost of CPU and contention on internal queues. The Keeper default (`4`) reflects the heavier ingestion workload; Grapher and Player default to `1` and only need raising when the corresponding traffic is concurrent.

## Extraction Pipeline

The `ExtractionModule` block in `chrono_keeper` and `chrono_grapher` controls how sealed StoryChunks are drained downstream. Two knobs affect throughput directly:

### `extraction_stream_count`

Number of parallel worker threads draining the extraction queue through the configured extractor chain.

| Component     | Default |
| ------------- | ------- |
| ChronoKeeper  | `2`     |
| ChronoGrapher | `2`     |

**Effect**: higher values increase chunk-throughput when downstream extractors (CSV writes, RDMA fan-out, HDF5 archive) are the bottleneck. The benefit plateaus when storage or network bandwidth saturates.

### `extractors`

The composition of the extractor chain itself is a tuning surface: chains can be shortened (drop CSV mirroring), lengthened (add a parallel RDMA target), or swapped (use `dual_endpoint_rdma_extractor` to deliver chunks to both ChronoGrapher and ChronoPlayer in one pass). See [Server Configuration → ExtractionModule](./server-configuration.md#extractionmodule) for the schema.

## Recording Groups

```json
"RecordingGroup": 7
```

Applies to: `chrono_keeper`, `chrono_grapher`, `chrono_player`.

A recording group contains one or more ChronoKeepers, a ChronoGrapher and a ChronoPlayer. The default group ID in the template is `7`. Assign distinct IDs to separate groups.

## Clock Source

```json
"clock": {
  "clocksource_type": "CPP_STYLE",
  "drift_cal_sleep_sec": 10,
  "drift_cal_sleep_nsec": 0
}
```

### `clocksource_type`

The server parses `"C_STYLE"` (0), `"CPP_STYLE"` (1) and `"TSC"` (2). The code default is `"C_STYLE"`. The template sets `"CPP_STYLE"`. The value does not select a timestamp source. Clients use `std::chrono::high_resolution_clock` for event timestamps.

### `drift_cal_sleep_sec` / `drift_cal_sleep_nsec`

Parsed drift interval in seconds and nanoseconds. The defaults are 10 seconds and 0 nanoseconds. No drift calibration runs.

## Shutdown Grace Period

```json
"chrono_visor": {
  "delayed_data_admin_exit_in_secs": 3
}
```

Number of seconds ChronoVisor waits after receiving a shutdown signal before terminating the data administration service. This grace period allows in-flight RPC calls and pending data acknowledgements to complete cleanly. Increase this value if you observe data loss at shutdown under heavy write load.

## Summary of Tuning Recommendations

| Goal                                           | Recommended change                                                                            |
| ------------------------------------------------| -----------------------------------------------------------------------------------------------|
| Lower write-to-query latency                   | Reduce `story_chunk_duration_secs` on ChronoKeeper (e.g., `5`) and ChronoGrapher (e.g., `30`) |
| Higher throughput / better batching            | Increase `max_story_chunk_size` (e.g., `16384` or `65536`)                                    |
| Tolerate high clock skew across nodes          | Increase `acceptance_window_secs` on ChronoKeeper (e.g., `60`)                                |
| Shorten stopped-story retirement              | Decrease `inactive_story_delay_secs` on grapher and player                                    |

| Prevent data loss at shutdown under heavy load | Increase `delayed_data_admin_exit_in_secs` to `10` or more                                    |
| High client fan-in into ChronoKeeper           | Raise `KeeperRecordingService.IngestionThreadCount` (e.g., `8` or `16`)                       |
| Many ChronoKeepers draining one ChronoGrapher  | Raise `KeeperGrapherDrainService.IngestionThreadCount` to match concurrent drain RPCs         |
| Extraction-bound ChronoKeeper or ChronoGrapher | Raise `ExtractionModule.extraction_stream_count` until storage/network saturates              |
