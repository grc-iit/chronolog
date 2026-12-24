---
sidebar_position: 5
title: "Performance Tuning"
---

# Performance Tuning

This page covers the configuration knobs that most directly affect ChronoLog's throughput, latency, and memory usage. All settings below live in `default_conf.json` under the relevant component block.

## Story Chunk Settings

A *story chunk* is the unit of data that flows through the pipeline: Keeper buffers events into chunks, drains them to Grapher, which persists them to storage. These settings live in `DataStoreInternals`. The defaults shown are the template's. A key left out of the file takes the compiled value (see [Server Configuration → DataStoreInternals](./server-configuration.md#datastoreinternals--story-chunk-tuning)). If you change them, keep the [timing rules across components](./server-configuration.md#timing-rules-across-components).

### `max_story_chunk_size`

Not used for now. Every component reads it (the template sets `4096`), but nothing limits a chunk by its number of events: a chunk covers a time range of `story_chunk_duration_secs`, so changing this key has no effect.

### `story_chunk_duration_secs`

Length of the chunk's time range, in seconds.

| Component | Default |
|---|---|
| ChronoKeeper | `10` |
| ChronoGrapher | `30` |
| ChronoPlayer | `60` |

**Effect**: shorter durations reduce end-to-end latency from write to persistent storage at the cost of more frequent RPC round-trips. Longer durations improve batching efficiency. The keeper and grapher values affect how quickly data reaches the archive. The player's value applies to chunks sent to its `PlayerRecordingService`; the default replay path reads recent events from the keepers and older events from the archive.

### `acceptance_window_secs`

How long (in seconds) after its end a chunk stays open before it is sealed or written (the decay grace). No event is rejected for its age.

| Component | Default |
|---|---|
| ChronoKeeper | `15` |
| ChronoGrapher | `60` |
| ChronoPlayer | `300` |

**Effect**: a wider window accommodates clock skew between client hosts and the ChronoKeeper nodes, and lets late-arriving events join their chunk before it is sealed. Narrowing the window seals chunks sooner; on ChronoKeeper, an event that arrives after its chunk was sealed goes into a new chunk added before the story's timeline, which is sent separately.

### `inactive_story_delay_secs`

Delay, in seconds, before a stopped story pipeline can retire on the grapher and player. The keeper parses the setting but does not use it.

| Component | Default |
|---|---|
| ChronoKeeper | `120` |
| ChronoGrapher | `300` |
| ChronoPlayer | `300` |

**Effect**: longer delays keep stopped story pipelines in memory longer on the grapher and player. See the [timing rules across components](./server-configuration.md#timing-rules-across-components) for sizing the grapher delay.

## Ingestion Thread Count

Each component's ingestion RPC service exposes an `IngestionThreadCount` knob that controls how many worker threads serve incoming requests.

| Component                                       | Default | Tunes                                                                          |
| ----------------------------------------------- | ------- | ------------------------------------------------------------------------------ |
| `KeeperRecordingService.IngestionThreadCount`   | `4`     | Concurrent client → Keeper event ingestion. Raise for high client fan-in.      |
| `KeeperGrapherDrainService.IngestionThreadCount`| `1`     | Concurrent Keeper → Grapher chunk drain. Raise for multi-Keeper deployments.   |
| `PlaybackQueryService.IngestionThreadCount`     | `1`     | Client → Player replay RPC handling. Raise for concurrent readers.     |

**Effect**: more threads improve RPC concurrency at the cost of CPU and contention on internal queues. The Keeper default (`4`) reflects the heavier ingestion workload; Grapher and Player default to `1` and only need raising when the corresponding traffic is concurrent.

## Extraction Pipeline

The `ExtractionModule` block in `chrono_keeper` and `chrono_grapher` controls how sealed keeper partial chunks and merged grapher chunks are drained downstream. Two knobs affect throughput directly:

### `extraction_stream_count`

Number of parallel worker threads draining the extraction queue through the configured extractor chain.

| Component     | Default |
| ------------- | ------- |
| ChronoKeeper  | `2`     |
| ChronoGrapher | `2`     |

A file without the key gets `1`.

**Effect**: higher values increase chunk-throughput when downstream extractors (CSV writes, bulk transfer, HDF5 archive) are the bottleneck. The benefit plateaus when storage or network bandwidth saturates.

### `extractors`

The composition of the extractor chain itself is a tuning surface: chains can be shortened (drop CSV mirroring), lengthened (add CSV mirroring), or swapped (use `dual_endpoint_rdma_extractor` to deliver chunks to both ChronoGrapher and ChronoPlayer in one pass). See [Server Configuration → ExtractionModule](./server-configuration.md#extractionmodule) for the schema.

## Recording Groups

```json
"RecordingGroup": 7
```

Applies to: `chrono_keeper`, `chrono_grapher`, `chrono_player`.

Recording groups are logical partitions that pair ChronoKeeper and ChronoGrapher instances. A group ID identifies one ChronoGrapher, one ChronoPlayer, and one or more ChronoKeepers. The template uses `7` for all three components. The deploy scripts assign group IDs and set the keeper extraction endpoints for each group.

## Clock Source

```json
"clock": {
  "clocksource_type": "CPP_STYLE",
  "drift_cal_sleep_sec": 10,
  "drift_cal_sleep_nsec": 0
}
```

### `clocksource_type`

The loader recognizes `"C_STYLE"` (0), `"CPP_STYLE"` (1), and `"TSC"` (2). The template sets `"CPP_STYLE"`. A file without the key gets `"C_STYLE"`. The loader only parses the value. The client stamps events with `std::chrono::system_clock` regardless of this setting.

### `drift_cal_sleep_sec` / `drift_cal_sleep_nsec`

The template and compiled defaults are `10` and `0`. The loader only parses these values. ChronoLog does not run drift calibration.

## Keeper WAL

These matter only for durable writes, with `chrono_keeper.WAL.enabled` set. See [Keeper WAL](../architecture/keeper-wal.md) and the [`WAL` block](./server-configuration.md#wal--keeper-write-ahead-log).

- **Where the WAL lives decides its cost.** A durable write waits for an `fdatasync` of the WAL's drive: about 0.23–0.25 ms at the median for a 1 KB event with one writer on a local NVMe drive (Debug build), and about 0.1 ms on tmpfs, which does not survive a node reboot. Put it on a local NVMe or SSD drive, not NFS or the boot disk.
- **`group_commit_window_us`** (default `0`): how long the committer waits for more events before a sync. `0` syncs as soon as the previous sync returns, which already groups every write that arrived during it; with 8 writers that reached about 15,000 durable events/s. A window helps only when writers arrive just after a sync, and it adds up to its length to a durable write's latency.
- **`group_commit_max_bytes`** (default 4 MiB): the largest group written and synced at once.
- **`durable_cap_mb`** (default `4096`): the memory of chunks the grapher has not confirmed above which durable writes get `CL_ERR_DURABILITY_FULL`. Size it for the longest grapher outage durable writers should ride out.

## Shutdown

```json
"chrono_keeper": {
  "DataStoreInternals": { "shutdown_confirm_timeout_secs": 150 }
}
```

A keeper stopped with SIGTERM waits up to `shutdown_confirm_timeout_secs` for ChronoGrapher to confirm its chunks written, then logs any chunk still unconfirmed and exits. Keep it above the grapher's `story_chunk_duration_secs` plus `acceptance_window_secs` (90 s in the template), stop the graphers only after the keepers have exited, and give a keeper more time to stop than this timeout. See [Durable Chunk Retention](../architecture/durable-retention.md#failure-behavior).

The deploy scripts' `--stop` gives the whole stop one budget of `shutdown_confirm_timeout_secs` plus 180 s, so raising it also lengthens how long a stop may take. Each stop attempt of a keeper has its `RpcPolicy.shutdown_ms` (30 s); the wait for the grapher keeps running across attempts.

ChronoVisor's `delayed_data_admin_exit_in_secs` (template `3`) is not a data setting: it is how long the visor keeps its admin RPC client for a process that left before destroying it, and it holds no events.

## RPC Deadlines

Every RPC has a budget from the component's `RpcPolicy` (see [RPC Deadlines](./network-and-rpc.md#rpc-deadlines)). The defaults (5 s for writes, metadata calls and tail reads, 180 s for a replay) leave room on an idle host. A host whose cores are taken by other work, for example MPI ranks that busy-poll, can push calls past them; calls then fail with `CL_ERR_OUTCOME_UNCONFIRMED` or, once slots fill, `CL_ERR_RPC_CAPACITY`. Freeing CPU for the daemons helps more than raising the budgets; see [MPI Applications](../../client/cpp/mpi.md#ranks-that-wait-by-polling).

## Summary of Tuning Recommendations

| Goal                                           | Recommended change                                                                            |
| ------------------------------------------------| -----------------------------------------------------------------------------------------------|
| Lower write-to-query latency                   | Reduce `story_chunk_duration_secs` on ChronoKeeper (e.g., `5`) and ChronoGrapher (e.g., `15`), keeping the [timing rules](./server-configuration.md#timing-rules-across-components) |
| Tolerate high clock skew across nodes          | Increase `acceptance_window_secs` on ChronoKeeper (e.g., `60`), and the grapher's above the keeper's `story_chunk_duration_secs` plus `acceptance_window_secs` |
| Reduce memory usage with many stories          | Decrease `inactive_story_delay_secs` on the grapher or player for stopped story pipelines                                    |
| Keepers exit before their last chunks are written | Raise `shutdown_confirm_timeout_secs` on ChronoKeeper above the grapher's write window, and stop graphers after keepers |
| High client fan-in into ChronoKeeper           | Raise `KeeperRecordingService.IngestionThreadCount` (e.g., `8` or `16`)                       |
| Many ChronoKeepers draining one ChronoGrapher  | Raise `KeeperGrapherDrainService.IngestionThreadCount` to match concurrent drain RPCs         |
| Lower durable write latency                    | Put the keeper WAL on a local NVMe drive and keep `group_commit_window_us` at `0`             |
| Durable writes refused during a grapher outage | Raise `WAL.durable_cap_mb` on ChronoKeeper, with keeper memory to match                       |
| Extraction-bound ChronoKeeper or ChronoGrapher | Raise `ExtractionModule.extraction_stream_count` until storage/network saturates              |
| Control calls fail with `CL_ERR_OUTCOME_UNCONFIRMED` under load | Give the daemons cores of their own; then raise `control_ms` and `attempt_ms` in `RpcPolicy` |
