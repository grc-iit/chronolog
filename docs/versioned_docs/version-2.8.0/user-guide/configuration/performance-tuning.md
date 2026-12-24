---
sidebar_position: 5
title: "Performance Tuning"
---

# Performance Tuning

This page covers the configuration knobs that most directly affect ChronoLog's throughput, latency, and memory usage. All settings below live in `default_conf.json` under the relevant component block.

## Story Chunk Settings

A *story chunk* is the unit of data that flows through the pipeline: Keeper buffers events into chunks, drains them to Grapher, which persists them to storage. Four parameters govern chunk behavior in `DataStoreInternals`.

### `max_story_chunk_size`

Intended maximum size of a single story chunk in the number of Events. ChronoKeeper and ChronoGrapher store the value but do not enforce it; chunks are bounded by time only.

| Component     | Default |
| ---------------| ---------|
| ChronoKeeper  | `4096`  |
| ChronoGrapher | `4096`  |
| ChronoPlayer  | `4096`  |

**Effect**: none in this release.

### `story_chunk_duration_secs`

Time range (in seconds) covered by one chunk. A chunk is drained downstream once the acceptance window has passed after its end.

| Component | Default |
|---|---|
| ChronoKeeper | `10` |
| ChronoGrapher | `60` |
| ChronoPlayer | `60` |

**Effect**: shorter durations reduce end-to-end latency from write to persistent storage at the cost of more frequent RPC round-trips. Longer durations improve batching efficiency. The ChronoKeeper value is the most latency-sensitive; the ChronoGrapher/ChronoPlayer values affect how quickly data becomes queryable.

### `acceptance_window_secs`

Time (in seconds) a chunk stays in memory after its end time before it is extracted and drained. An event older than the oldest chunk is not rejected: the pipeline prepends chunks for it and widens its window to the event's delay.

| Component | Default |
|---|---|
| ChronoKeeper | `15` |
| ChronoGrapher | `180` |

**Effect**: a wider window accommodates clock skew between client hosts and the ChronoKeeper nodes, and allows late-arriving events to be stored correctly. Narrowing the window drains chunks sooner; events from slow or clock-skewed producers then arrive after their chunk was drained and go into a prepended chunk.

### `inactive_story_delay_secs`

How long (in seconds) ChronoGrapher keeps a story's pipeline after recording of the story stops. ChronoKeeper parses the value but waits the acceptance window instead.

| Component | Default |
|---|---|
| ChronoKeeper | `120` |
| ChronoGrapher | `300` |

**Effect**: longer delays keep story state warm, reducing re-initialization cost when a story becomes active again. Shorter delays free memory sooner in workloads with many short-lived or bursty stories.

## Ingestion Thread Count

Each component's ingestion RPC service exposes an `IngestionThreadCount` knob that controls how many worker threads serve incoming requests.

| Component                                       | Default | Tunes                                                                          |
| ----------------------------------------------- | ------- | ------------------------------------------------------------------------------ |
| `KeeperRecordingService.IngestionThreadCount`   | `4`     | Concurrent client → Keeper event ingestion. Raise for high client fan-in.      |
| `KeeperGrapherDrainService.IngestionThreadCount`| `1`     | Concurrent Keeper → Grapher chunk drain. Raise for multi-Keeper deployments.   |
| `PlaybackQueryService.IngestionThreadCount`     | `1`     | Concurrent client → Player playback queries. Raise for concurrent readers.     |

**Effect**: more threads improve RPC concurrency at the cost of CPU and contention on internal queues. The Keeper default (`4`) reflects the heavier ingestion workload; Grapher and Player default to `1` and only need raising when the corresponding traffic is concurrent.

## Extraction Pipeline

The `ExtractionModule` block in `chrono_keeper` and `chrono_grapher` controls how retired StoryChunks are drained downstream. Two knobs affect throughput directly:

### `extraction_stream_count`

Number of parallel worker threads draining the extraction queue through the configured extractor chain.

| Component     | Default |
| ------------- | ------- |
| ChronoKeeper  | `2`     |
| ChronoGrapher | `2`     |

**Effect**: higher values increase chunk-throughput when downstream extractors (CSV writes, RDMA fan-out, HDF5 archive) are the bottleneck. The benefit plateaus when storage or network bandwidth saturates.

### `extractors`

The composition of the extractor chain itself is a tuning surface: chains can be shortened (drop CSV mirroring), lengthened (add an extractor of another type; the loader keeps one entry per type), or swapped (use `dual_endpoint_rdma_extractor` to attempt delivery to a Grapher and a second endpoint; this release’s Player starts no Keeper chunk receiver). See [Server Configuration → ExtractionModule](./server-configuration.md#extractionmodule) for the schema.

## Recording Groups

```json
"RecordingGroup": 7
```

Applies to: `chrono_keeper`, `chrono_grapher`, `chrono_player`.

Recording groups are logical partitions that pair ChronoKeeper and ChronoGrapher instances. In a multi-node deployment, processes register with ChronoVisor under their group ID, and ChronoVisor assigns each new story to one active group (one with a ChronoGrapher and at least one ChronoKeeper). The ChronoGrapher that drains a ChronoKeeper is set by the keeper's extractor `receiving_endpoint`. The default value of `7` is a single-group configuration. When deploying multiple ChronoKeeper+ChronoGrapher pairs, assign each pair the same group ID and ensure no two pairs share the same ID.

## Clock Source

```json
"clock": {
  "clocksource_type": "CPP_STYLE",
  "drift_cal_sleep_sec": 10,
  "drift_cal_sleep_nsec": 0
}
```

### `clocksource_type`

Names a mechanism for generating event timestamps. The value is parsed but not used in this release: clients stamp events with `std::chrono::high_resolution_clock`.

| Value | Enum | Description |
|---|---|---|
| `"C_STYLE"` | `C_STYLE` (0) | Uses C `gettimeofday`. Portable but lowest resolution. |
| `"CPP_STYLE"` | `CPP_STYLE` (1) | Uses C++ `std::chrono::high_resolution_clock`. Template value; the compiled default is `C_STYLE`. Good balance of portability and precision. |
| `"TSC"` | `TSC` (2) | Reads the CPU timestamp counter directly. Lowest latency and highest resolution, but requires a stable, invariant TSC across all sockets. Not suitable for systems with dynamic CPU frequency scaling unless `constant_tsc` is set. |

:::caution
`TSC` mode requires that all CPUs in the system have synchronized, invariant TSCs. Verify with `grep -m1 constant_tsc /proc/cpuinfo` on Linux. Do not use `TSC` on virtual machines or heterogeneous CPU clusters.
:::

### `drift_cal_sleep_sec` / `drift_cal_sleep_nsec`

Interval between clock drift calibration runs (default: every 10 seconds). The drift calibration corrects for slow clock drift between the ChronoLog clock and the system wall clock. Reducing this interval increases correction frequency at a small CPU cost; increasing it reduces CPU overhead but allows more drift to accumulate between corrections. Currently, it has no effect in ChronoLog v2.8.0.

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
| Tolerate high clock skew across nodes          | Increase `acceptance_window_secs` on ChronoKeeper (e.g., `60`)                                |
| Reduce memory usage with many stories          | Decrease `inactive_story_delay_secs` on ChronoGrapher                                         |
| Prevent data loss at shutdown under heavy load | Increase `delayed_data_admin_exit_in_secs` to `10` or more                                    |
| High client fan-in into ChronoKeeper           | Raise `KeeperRecordingService.IngestionThreadCount` (e.g., `8` or `16`)                       |
| Many ChronoKeepers draining one ChronoGrapher  | Raise `KeeperGrapherDrainService.IngestionThreadCount` to match concurrent drain RPCs         |
| Extraction-bound ChronoKeeper or ChronoGrapher | Raise `ExtractionModule.extraction_stream_count` until storage/network saturates              |
