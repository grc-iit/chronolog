---
sidebar_position: 5
title: "Performance Tuning"
---

# Performance Tuning

This page covers the configuration knobs that most directly affect ChronoLog's throughput, latency, and memory usage. Use the installed `conf/default-chrono-conf.json` to set these values.

## Story Chunk Settings

A *story chunk* is the unit of data that flows through the pipeline: Keeper buffers events into chunks, drains them to Grapher, which persists them to storage. Four fields describe chunk behavior in `DataStoreInternals`.

### `max_story_chunk_size`

Intended maximum size of a story chunk in Events. ChronoKeeper and ChronoGrapher parse the value but do not enforce a count limit.

| Component     | Default |
| ---------------| ---------|
| ChronoKeeper  | `4096`  |
| ChronoGrapher | `4096`  |
| ChronoPlayer  | `4096`  |

**Effect**: none in this release.

### `story_chunk_duration_secs`

Time range, in seconds, covered by a chunk. The acceptance window adds time after the end of that range before extraction.

| Component | Default |
|---|---|
| ChronoKeeper | `10` |
| ChronoGrapher | `60` |
| ChronoPlayer | `60` |

**Effect**: shorter durations reduce end-to-end latency from write to persistent storage at the cost of more frequent RPC round-trips. Longer durations improve batching efficiency. Keeper and Grapher durations both affect archive latency. The Player replay path reads the archive.

### `acceptance_window_secs`

Time, in seconds, after the end of a chunk before extraction is eligible. The pipeline may prepend chunks and increase the acceptance window on late arrivals.

| Component | Default |
|---|---|
| ChronoKeeper | `15` |
| ChronoGrapher | `180` |

**Effect**: a wider window accommodates clock skew between client hosts and the ChronoKeeper nodes, and allows late-arriving events to be stored correctly. Narrowing the window makes chunks eligible for extraction sooner.

### `inactive_story_delay_secs`

How long, in seconds, the Grapher keeps a Story pipeline after it stops recording. The Keeper parses the value but waits its acceptance window.

| Component | Default |
|---|---|
| ChronoKeeper | `120` |
| ChronoGrapher | `300` |

**Effect**: longer delays keep story state warm, reducing re-initialization cost when a story becomes active again. Shorter delays free memory sooner in workloads with many short-lived or bursty stories.

## Recording Groups

```json
"RecordingGroup": 7
```

Applies to: `chrono_keeper`, `chrono_grapher`, `chrono_player`.

Recording groups are logical partitions that pair ChronoKeeper and ChronoGrapher instances. In a multi-node deployment, processes register under their group ID. The Keeper uses its `KeeperGrapherDrainService.rpc` endpoint to send chunks to its Grapher. The default value of `7` is a single-group configuration. When deploying multiple ChronoKeeper+ChronoGrapher pairs, assign each pair the same group ID and ensure no two pairs share the same ID.

## Clock Source

```json
"clock": {
  "clocksource_type": "CPP_STYLE",
  "drift_cal_sleep_sec": 10,
  "drift_cal_sleep_nsec": 0
}
```

### `clocksource_type`

Parsed clock name. Clients timestamp events with `std::chrono::high_resolution_clock`.

| Value | Enum | Description |
|---|---|---|
| `"C_STYLE"` | `C_STYLE` (0) | Compiled default clock name. |
| `"CPP_STYLE"` | `CPP_STYLE` (1) | Template clock name. |
| `"TSC"` | `TSC` (2) | Recognized clock name. |

### `drift_cal_sleep_sec` / `drift_cal_sleep_nsec`

Parsed calibration interval. The template sets 10 seconds and zero additional nanoseconds. ChronoLog runs no calibration for these settings.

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
| Reduce memory usage with many stories          | Decrease `inactive_story_delay_secs` on Grapher                                    |
| Prevent data loss at shutdown under heavy load | Increase `delayed_data_admin_exit_in_secs` to `10` or more                                    |
