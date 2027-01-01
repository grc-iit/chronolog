---
sidebar_position: 2
title: "Server Configuration"
---

# Server Configuration File

ChronoLog server executables share a single JSON configuration file. The repository ships a template at `conf/default_conf.json.in`; a fully expanded example is installed as `conf/default-chrono-conf.json` and is used by `tools/deploy/deploy_local.sh`.

The file is organized into two shared blocks (`clock`, `authentication`) and four per-component sections (`chrono_visor`, `chrono_keeper`, `chrono_grapher`, `chrono_player`). See the [Overview](./overview.md) page for the loader architecture behind these sections.

```json
{
  "clock":          { ... },
  "authentication": { ... },
  "chrono_visor":   { ... },
  "chrono_keeper":  { ... },
  "chrono_grapher": { ... },
  "chrono_player":  { ... }
}
```

---

## Shared Blocks

These blocks are parsed once by `ConfigurationManager` and are visible to every process.

### `clock`

The loader parses and validates this block: a non-string `clocksource_type` or a non-integer drift field exits with `CL_ERR_INVALID_CONF`. The settings have no other runtime effect. The client uses `std::chrono::system_clock` for event timestamps regardless of these settings. The table shows the template values. A file without `clocksource_type` gets `"C_STYLE"`.

| Field                  | Type    | Default       | Description                                                    |
| ---------------------- | ------- | ------------- | -------------------------------------------------------------- |
| `clocksource_type`     | string  | `"CPP_STYLE"` | One of `"C_STYLE"`, `"CPP_STYLE"`, `"TSC"`.                    |
| `drift_cal_sleep_sec`  | integer | `10`          | Seconds field, parsed only.                       |
| `drift_cal_sleep_nsec` | integer | `0`           | Nanoseconds field, parsed only.      |

Backed by `ClockConf` in `src/chrono-common/include/ConfigurationBlocks.h`.

### `authentication`

The loader parses and validates this block: a non-string `auth_type` or `module_location` exits with `CL_ERR_INVALID_CONF`. It has no effect on authentication or access control.

| Field             | Type   | Default  | Description                                                |
| ----------------- | ------ | -------- | ---------------------------------------------------------- |
| `auth_type`       | string | `"RBAC"` | Authentication type string. The template and compiled default both use `"RBAC"`. |
| `module_location` | string | `"/path/to/auth_module"` | Module path string. ChronoLog does not load a module from this path. The template's value is a placeholder; a file without the key gets `""`. |

Backed by `AuthConf` in `src/chrono-common/include/ConfigurationBlocks.h`.

---

## Common Per-Component Sub-Blocks

Several JSON sub-blocks appear in more than one component. They always have the same shape, parsed by the same C++ building block.

### `rpc` — Thallium endpoint

Every service endpoint is described by an `rpc` block, parsed by `RPCProviderConf`.

| Field                 | Type    | Example         | Description                                                                   |
| --------------------- | ------- | --------------- | ----------------------------------------------------------------------------- |
| `protocol_conf`       | string  | `"ofi+tcp"` | Thallium/Mercury transport string. See [Network & RPC](./network-and-rpc.md). |
| `service_ip`          | string  | `"127.0.0.1"`   | IP the service binds to (servers) or connects to (clients).                   |
| `service_base_port`   | integer | `5555`          | TCP port.                                                                     |
| `service_provider_id` | integer | `55`            | Thallium provider ID; multiplexes services on the same address.               |

### `RpcPolicy` — RPC deadlines

Each of `chrono_visor`, `chrono_keeper`, `chrono_grapher` and `chrono_player` (and `chrono_client` in the client file) reads an `RpcPolicy` block of eight budgets in milliseconds: `append_ms`, `control_ms`, `tail_ms`, `replay_ms`, `attempt_ms`, `startup_ms`, `shutdown_ms` and `transfer_ms`. The block and each key are optional; a component refuses a value that is not a positive integer. What each budget bounds is described under [RPC Deadlines](./network-and-rpc.md#rpc-deadlines).

### `Monitoring` — logging

Per-component log sink. Wrapped under a `monitor` key and parsed by `LogConf`.

```json
"Monitoring": {
  "monitor": {
    "type": "file",
    "file": "chrono-visor-1.log",
    "level": "debug",
    "name": "ChronoVisor",
    "filesize": 104857600,
    "filenum": 3,
    "flushlevel": "warning"
  }
}
```

| Field        | Type    | Description                                                                         |
| ------------ | ------- | ----------------------------------------------------------------------------------- |
| `type`       | string  | Log sink type. Use `"file"` or `"console"`.                                |
| `file`       | string  | Log file name.                                                                      |
| `level`      | string  | Minimum log level: `trace`, `debug`, `info`, `warning`, `error`, `critical`, `off`. |
| `name`       | string  | Logger name that appears in log lines.                                              |
| `filesize`   | integer | Maximum file size in bytes before rotation.                                         |
| `filenum`    | integer | Number of rotated files to keep.                                                    |
| `flushlevel` | string  | Minimum level that triggers an immediate flush of the log sink.                             |

### `DataStoreInternals` — story-chunk, tail and retention tuning {#datastoreinternals--story-chunk-tuning}

Appears in `chrono_keeper`, `chrono_grapher`, and `chrono_player`. Parsed by `DataStoreConf`. See [Performance Tuning → Story Chunk Settings](./performance-tuning.md#story-chunk-settings) for the semantics of each field.

The defaults below are the template's. Some values differ by component. A key left out of the file takes the compiled value: `story_chunk_duration_secs` 30 on the keeper and 60 on the grapher and player, `acceptance_window_secs` 10 on the keeper and 180 on the grapher and player, `inactive_story_delay_secs` 180 on the keeper and 300 on the grapher and player, and `max_story_chunk_size` 4096. The other keys compile to their template values.

| Field                       | Type    | Default | Description                                                           |
| --------------------------- | ------- | ------- | --------------------------------------------------------------------- |
| `max_story_chunk_size`      | integer | `4096`  | Not used for now. Each component reads it, but nothing limits a chunk by its event count: a chunk covers a time range of `story_chunk_duration_secs`. |
| `story_chunk_duration_secs` | integer | keeper `10`, grapher `30`, player `60` | Length of a chunk's time range in seconds. |
| `acceptance_window_secs`    | integer | keeper `15`, grapher `60`, player `300` | How long after its end a chunk stays open before it is sealed or written (the decay grace). On the keeper it is the decay grace with `ingest_window_mode` `off`; with `reject` the keeper's sealing pass does not use it, and it is only a minimum wait before a story's pipeline retires, such as after the story stops. See [Ingest window](#ingest-window). |
| `inactive_story_delay_secs` | integer | keeper `120`, grapher `300`, player `300` | Delay before a stopped story pipeline can retire on the grapher and player. The keeper parses the setting but does not use it. |
| `ingest_window_mode`        | string  | `"reject"` | *(Keeper only)* `"reject"` or `"off"`. See [Ingest window](#ingest-window). |
| `ingest_late_bound_secs`    | integer | `5`     | *(Keeper only)* How far behind the keeper's clock an event's timestamp may be at most. The [admission floor](../architecture/chronokeeper.md#ingest-window) never decreases, so after a backward clock step or a restored floor reservation it can refuse a timestamp that is less far behind. |
| `ingest_early_bound_secs`   | integer | `30`    | *(Keeper only)* How far ahead of the keeper's clock an event's timestamp may be. |
| `tail_capacity`             | integer | `65536` | *(Keeper only)* Maximum most-recent sealed events indexed per story for playback. A chunk with events in the index stays in memory; the index is released when the story retires. Must be $>0$. |
| `live_tail_read`            | boolean | `false` | *(Keeper only)* When true, playback and replay can read unsealed events from the active timeline in addition to sealed chunks. Replay can miss an acknowledged event for up to about 1 s until the keeper's next collection pass puts it in the open chunk, where replay can read it before the chunk seals. `TailStory` remains sealed-only. |
| `retention_cap_mb`          | integer | `4096`  | *(Keeper only)* Retained-chunk memory, in MB, above which the keeper logs a warning while it waits for ChronoGrapher to persist chunks. Nothing is dropped. Set it above the memory a healthy keeper holds, or the warning fires in normal operation: about `3 × 116 s × peak per-keeper MB/s` with the template's windows. `0` turns the warning off. See [Durable Chunk Retention](../architecture/durable-retention.md). The keeper's [`WAL`](#wal--keeper-write-ahead-log) block has its own cap, `durable_cap_mb`, on the part of that memory the grapher has not confirmed. |
| `watermark_resend_timeout_secs` | integer | `300` | *(Keeper only)* Seconds a keeper waits for ChronoGrapher to confirm a chunk written before sending it again. Keep it at least twice ChronoGrapher's `story_chunk_duration_secs` plus `acceptance_window_secs`; see [Timing rules across components](#timing-rules-across-components). Must be positive. |
| `archive_visibility_delay_secs` | integer | `10` | *(Keeper only)* Seconds a keeper keeps a chunk after ChronoGrapher confirms it written, serving its events to replays meanwhile. ChronoGrapher records the file in the [archive manifest](../architecture/hdf5-archive.md#archive-manifest) before it confirms, and a player reads the manifest before each archive read, so this only covers a replay already under way when the confirmation arrives; see [Timing rules across components](#timing-rules-across-components). `0` frees on confirmation. See [Durable Chunk Retention](../architecture/durable-retention.md). |
| `shutdown_confirm_timeout_secs` | integer | `150` | *(Keeper only)* Seconds a keeper stopped with SIGTERM waits for ChronoGrapher to confirm its chunks written before it exits. Cover ChronoGrapher's `story_chunk_duration_secs` plus `acceptance_window_secs`; see [Timing rules across components](#timing-rules-across-components). `0` exits without waiting. |
| `watermark_report_interval_secs` | integer | `1` | *(Grapher only)* How often ChronoGrapher sends changed persisted watermarks and unwritten receipts to the keepers. |
| `duplicate_receipt_hold_secs` | integer | `600` | *(Grapher only)* Seconds ChronoGrapher remembers a keeper partial chunk it received after its events are written, so a keeper that sends it again gets the first receipt instead of the events being written twice. Keep it above the keepers' `watermark_resend_timeout_secs`. `0` or more. |


#### Ingest window {#ingest-window}

The three `ingest_*` keys go in `chrono_keeper.DataStoreInternals`. They have no effect on the grapher
or the player. One setting applies to every story a keeper records; give the keepers of a deployment
the same values.

```json
"chrono_keeper": {
  "DataStoreInternals": {
    "ingest_window_mode": "reject",
    "ingest_late_bound_secs": 5,
    "ingest_early_bound_secs": 30
  }
}
```

- `ingest_window_mode`: `reject` refuses an event older than the admission floor (never decreasing,
  and at least the keeper's clock minus the late bound when it checks an event) or further ahead than
  the early bound, and its periodic sealing pass seals chunks by the
  [seal bound](../architecture/chronokeeper.md#sealing-follows-the-admission-floor), which follows that
  floor. `off` skips the timestamp rejection and seals periodically by `acceptance_window_secs`, as
  3.7.0 did. In both modes a pipeline that retires seals its remaining chunks.
- `ingest_late_bound_secs` and `ingest_early_bound_secs`: seconds, each a positive integer.

A missing key takes the default, so a configuration written for 3.7.0 runs in `reject` mode. The mode
must be exactly the string `reject` or `off`, and a bound must be a positive integer that fits in a
32-bit signed integer; with any other value the keeper prints an error and does not start.

With `reject`, a larger late bound admits events that took longer to arrive and shifts the
nominal periodic seal of each chunk later by the same amount, though admissions in progress, pending
events, or an admission floor above the clock-derived floor (after a backward clock step or a restored
floor reservation) can change that effect. The early bound sets the stop cutoff a stopped story's
pipeline waits for, but does not directly set when the periodic pass seals a chunk. With `off` neither
bound affects sealing.
See [ChronoKeeper → Ingest Window](../architecture/chronokeeper.md#ingest-window),
[Clock synchronization](../deployment/multi-node.md#clock-synchronization) and the
[ingest window terms](../architecture/ingest-window-terms.md).

### Timing rules across components

Several timing settings only work together with a setting of another component: a keeper waits for
ChronoGrapher to write its chunks, and a player has to find a file before the keeper lets its copy
go. Each component reads only its own settings, so nothing checks these relations when a component
starts. If you change any of the settings below, keep the rules. The values are the template's.

In the rules, the keeper's **seal delay**, the nominal time from a chunk's end to its periodic seal, is
`ingest_late_bound_secs` (5 s) with `ingest_window_mode` `reject`, and the keeper's
`acceptance_window_secs` (15 s) with `off`.

| Rule | Template values | Why | If it is broken |
| --- | --- | --- | --- |
| grapher `acceptance_window_secs` > keeper `story_chunk_duration_secs` + keeper seal delay | 60 > 10 + 5 | A keeper normally ships a chunk that long after the chunk starts; it has to reach the grapher before the grapher's window for that time closes. | Every keeper chunk arrives after its window was written and lands in a second file for that window. |
| grapher `story_chunk_duration_secs` + `acceptance_window_secs` (the write window) stays short | 30 + 60 = 90 s | An event reaches the archive within the write window, and a keeper holds each chunk at least that long. | Keepers hold more memory and replays read more from the keepers. |
| keeper `watermark_resend_timeout_secs` ≥ 2 × the grapher's write window | 300 ≥ 180 | A keeper sends a chunk again only when the grapher has had time to write it. | A delivery about to be confirmed is replaced by a new one that has to be confirmed from the start; chunks are sent and written again, and a keeper can wait indefinitely. |
| grapher `duplicate_receipt_hold_secs` > keeper `watermark_resend_timeout_secs` | 600 > 300 | A resend of a chunk already written still finds its receipt. | The resent chunk's events are written a second time; reads drop the copies, but the archive holds them twice. |
| keeper `shutdown_confirm_timeout_secs` ≥ the grapher's write window | 150 ≥ 90 | A keeper stopped with SIGTERM waits for the grapher to write the chunks it just sent. | The keeper exits before its last chunks are confirmed, and frees them unconfirmed with a warning. |
| keeper `retention_cap_mb` ≥ 3 × peak per-keeper MB/s × (keeper `story_chunk_duration_secs` + keeper seal delay + the grapher's write window + grapher `watermark_report_interval_secs` + keeper `archive_visibility_delay_secs`) | 4096 ≥ 3 × 10 × 116 | That is how long a healthy keeper holds each chunk; the factor 3 leaves room for a short grapher stall. | The retention warning fires in normal operation and stops meaning anything. Nothing is dropped. |
| grapher `watermark_report_interval_secs` well below keeper `archive_visibility_delay_secs` | 1 vs 10 | Keepers learn that a chunk is written from these reports. | Chunks stay on the keepers longer than they need to. |
| grapher `inactive_story_delay_secs` > keeper `story_chunk_duration_secs` + the time a keeper keeps a released story | 300 > 10 + 35 | A keeper seals a released story's last chunk when the story's pipeline retires: with `reject`, after the larger of `ingest_early_bound_secs` + `ingest_late_bound_secs` and `acceptance_window_secs`; with `off`, after `acceptance_window_secs`. The grapher's pipeline for the story should still be there. | The last chunks arrive after the pipeline retired and are written as reopened windows. |

No rule ties a player's settings to a keeper's: a player finds files through the
[archive manifest](../architecture/hdf5-archive.md#archive-manifest), which ChronoGrapher appends to
before it confirms a window written, and reads it before each archive read.

It also helps to make the grapher's `story_chunk_duration_secs` a multiple of the keeper's (30 and
10), so that a keeper's chunk does not straddle two grapher windows.

A client waits up to its `replay_ms` for a replay (180 s by default; see
[Client Configuration](./client-configuration.md#rpcpolicy)). A player gives each keeper its `RpcPolicy.attempt_ms` (5 s) to answer before it returns a partial result, so this leaves the archive read most of that time.

### `WAL` — keeper write-ahead log {#wal--keeper-write-ahead-log}

Appears in `chrono_keeper` only. Parsed by `WalConf` (`src/chrono-keeper/include/ChronoKeeperConfiguration.h`). The WAL holds the events of durable writes on the keeper's disk until ChronoGrapher confirms the chunks that contain them. With `enabled` false, which is the default, a durable `log_event` is refused with `CL_ERR_DURABILITY_UNAVAILABLE` and the keeper behaves as it did before the WAL existed. A missing `WAL` block leaves every field at its default.

```json
"WAL": {
  "enabled": false,
  "dir": "",
  "segment_bytes": 67108864,
  "max_bytes": 1073741824,
  "group_commit_max_bytes": 4194304,
  "group_commit_window_us": 0,
  "reserve_min_bytes": 268435456,
  "reserve_percent": 10,
  "durable_cap_mb": 4096
}
```

| Field                    | Type    | Default      | Description |
| ------------------------ | ------- | ------------ | ----------- |
| `enabled`                | boolean | `false`      | Turns the WAL on. `deploy_local.sh` sets it with `--wal`; `deploy_cluster.sh` and `single_user_deploy.sh` with `--wal` or `--wal-dir`. All three also read `WAL_ENABLED=1` from the environment. |
| `dir`                    | string  | `""`         | Absolute path of the WAL directory. Required when `enabled` is true. The deploy scripts fill it in for each keeper. |
| `segment_bytes`          | integer | `67108864`   | Size of one WAL segment file, 64 MiB. At least `1048576` (1 MiB). Checked even when the WAL is off. |
| `max_bytes`              | integer | `1073741824` | Total size of the WAL segments above which the keeper logs a warning, at most once a minute, while it waits for ChronoGrapher to confirm events. Nothing is refused or dropped. |
| `group_commit_max_bytes` | integer | `4194304`    | Largest group of queued events written and synced together, 4 MiB. A group always holds at least one event. |
| `group_commit_window_us` | integer | `0`          | Microseconds the committer waits after the first queued event for more events before it syncs. `0` syncs as soon as the committer is free, so the group size follows the load. The wait also ends early when the queued bytes reach `group_commit_max_bytes`. At most `10000`. |
| `reserve_min_bytes`      | integer | `268435456`  | Free space, in bytes, the WAL directory's file system keeps (256 MiB). The reserve is the larger of this and `reserve_percent` of the file system. |
| `reserve_percent`        | integer | `10`         | Percentage of the WAL directory's file system kept free. `0` to `100`. Below the reserve, durable writes get `CL_ERR_DURABILITY_FULL` until space is back. |
| `durable_cap_mb`         | integer | `4096`       | Memory, in MB, of retained chunks the grapher has not confirmed, above which a durable write gets `CL_ERR_DURABILITY_FULL`. Durable writes are admitted again once it is down to three quarters of the cap. A confirmed chunk the tail index still holds does not count; `retention_cap_mb` watches all retained memory and only warns. |

Validation runs when the keeper starts, and a refused value stops the keeper:

- `enabled` must be a boolean, `dir` a string, and the numeric fields integers.
- With `enabled` true, `dir` must be non-empty and begin with `/`.
- Every size (`segment_bytes`, `max_bytes`, `group_commit_max_bytes`, `reserve_min_bytes`, `durable_cap_mb`) must be at least 1.
- `segment_bytes` must be at least 1 MiB, `group_commit_window_us` at most 10000, and `reserve_percent` between 0 and 100.
- `durable_cap_mb` must not exceed the largest value whose size in bytes fits in a signed 64-bit integer.
- A key the keeper does not know is printed to standard error and ignored.

The keeper also exits at startup when it cannot open `dir` or when the recovery of the WAL fails.

The longest durable event is 256 MiB minus 36 bytes. That limit is fixed and has no key. A longer durable event gets `CL_ERR_INVALID_ARG` and is not stored.

### `ExtractionModule`

Present under `chrono_keeper` and `chrono_grapher`. Parsed by `ExtractionModuleConfiguration` (`src/chrono-common/include/ExtractionModuleConfiguration.h`). Defines the extractors that send sealed keeper partial chunks or write merged grapher chunks. See [Architecture → ChronoKeeper](../architecture/chronokeeper.md) for the concept and [Performance Tuning → Extraction Pipeline](./performance-tuning.md#extraction-pipeline) for tuning guidance.

| Field                     | Type    | Description                                                                                                                                                                       |
| ------------------------- | ------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `extraction_stream_count` | integer | Number of parallel extraction-stream threads draining the extraction queue. Template: `2`. Compiled default: `1`.                                                                                         |
| `extraction_protocol`     | string  | Thallium protocol of the keeper's engine for its RDMA extractors. Default: `"ofi+tcp"`. Read by the keeper only.                                                              |
| `extractors`              | object  | Map of extractor entries. Each key is a label of your choice (the template uses `extractor_to_grapher` and `hdf5_archive_extractor`), and each entry must set `"type"` to one of the extractor types listed below; additional fields depend on the type. A component keeps one extractor per type: of two entries with the same `type`, only the last one in the file is used. An entry whose `type` the component does not know is ignored. |

**Supported extractor types**

| `type`                            | Available in        | Required fields                                                                            | Behavior                                                                                                              |
| --------------------------------- | ------------------- | ------------------------------------------------------------------------------------------ | --------------------------------------------------------------------------------------------------------------------- |
| `csv_extractor`                   | keeper, grapher     | `csv_archive_dir` (string)                                                                 | Writes each StoryChunk as a CSV file under `csv_archive_dir`.                                                         |
| `single_endpoint_rdma_extractor`  | keeper              | `receiving_endpoint` (object: `protocol_conf`, `service_ip`, `service_base_port`, `service_provider_id`) | Drains each keeper partial chunk to the ChronoGrapher's `KeeperGrapherDrainService` using Mercury bulk transfer.                |
| `dual_endpoint_rdma_extractor`    | keeper              | `grapher_receiving_endpoint` and `player_receiving_endpoint` (objects with the same fields as `receiving_endpoint`) | Sends each StoryChunk to the ChronoGrapher's `KeeperGrapherDrainService` and to the ChronoPlayer's `PlayerRecordingService`. |
| `hdf5_extractor`                  | grapher (required)  | `hdf5_archive_dir` (string)                                                                 | Serializes each StoryChunk into the HDF5 archive under `hdf5_archive_dir`.                                            |
| `logging_extractor`               | keeper, grapher     | none                                                                                        | Logs one INFO line per StoryChunk (story, time range, event count) and stores nothing.                                |

A ChronoGrapher's chain must include `hdf5_extractor`: it is the only extractor that confirms chunks written, and keepers free a chunk only once the grapher confirms it. A grapher whose `extractors` list is empty or absent gets an `hdf5_extractor` with `hdf5_archive_dir` `/tmp`; one whose list leaves it out, such as a `csv_extractor` alone, fails to start. Other extractors may run alongside it.

Keepers ship with `single_endpoint_rdma_extractor` to ChronoGrapher. Replay reads recent events from the keepers directly, so the ChronoPlayer copy that `dual_endpoint_rdma_extractor` sends is no longer needed.

See the keeper and grapher blocks in [`conf/default_conf.json.in`](https://github.com/grc-iit/ChronoLog/blob/develop/conf/default_conf.json.in) for fully expanded examples.

### `ArchiveReaders` — story files directory

Present under `chrono_player`. Parsed by `ExtractorReaderConf`.

| Field             | Type   | Description                                                                  |
| ----------------- | ------ | ---------------------------------------------------------------------------- |
| `story_files_dir` | string | The archive directory the player reads from: ChronoGrapher's `hdf5_archive_dir`. The player finds files through the archive manifest there; see [HDF5 Archive](../architecture/hdf5-archive.md) and [Archive on a Shared File System](../deployment/multi-node.md#archive-on-a-shared-file-system). |

### `IngestionThreadCount` — ingestion-thread parallelism

A scalar field that sits inside the ingestion service object of each component:

| Component      | Path                                                          | Default | Description                                                                  |
| -------------- | ------------------------------------------------------------- | ------- | ---------------------------------------------------------------------------- |
| ChronoKeeper   | `chrono_keeper.KeeperRecordingService.IngestionThreadCount`   | `4`     | Number of worker threads serving the Keeper recording RPC.                   |
| ChronoGrapher  | `chrono_grapher.KeeperGrapherDrainService.IngestionThreadCount` | `1`   | Number of worker threads serving the Grapher drain RPC.                      |
| ChronoPlayer   | `chrono_player.PlaybackQueryService.IngestionThreadCount`     | `1`     | Number of worker threads serving the Player playback-query RPC.              |
| ChronoPlayer   | `chrono_player.PlayerRecordingService.IngestionThreadCount`   | `1`     | Number of worker threads receiving chunks from a keeper's `dual_endpoint_rdma_extractor`. |

---

## `chrono_visor`

Parsed by `VisorConfiguration` (`src/chrono-visor/include/ChronoVisorConfiguration.h`).

| Field                             | Type    | Description                                                                                   |
| --------------------------------- | ------- | --------------------------------------------------------------------------------------------- |
| `VisorClientPortalService`        | object  | `{ "rpc": { ... } }` — endpoint used by clients to connect to ChronoVisor.                    |
| `VisorKeeperRegistryService`      | object  | `{ "rpc": { ... } }` — endpoint where ChronoKeeper/Grapher/Player register and heartbeat.     |
| `Monitoring`                      | object  | See [`Monitoring`](#monitoring--logging).                                                     |
| `RpcPolicy`                       | object  | See [`RpcPolicy`](#rpcpolicy--rpc-deadlines). Bounds ChronoVisor's start, stop and destroy calls to the keepers, graphers and players. |
| `delayed_data_admin_exit_in_secs` | integer | Seconds ChronoVisor keeps its admin RPC client for a keeper, grapher or player after that process unregisters or registers again, and while ChronoVisor shuts down, before destroying it, so calls already sent on it can finish. It holds no events. Default `3`; a value outside 1–59 becomes `5`. |
| `catalog_db_path`                 | string  | The SQLite file where ChronoVisor keeps its chronicles and stories, so they survive a restart. Default `visor/catalog.sqlite`, relative to ChronoVisor's working directory; the deploy scripts write an absolute path (`<work-dir>/visor/catalog.sqlite`, or the `--catalog-dir` of `deploy_cluster.sh` and `single_user_deploy.sh`). An empty value is refused at startup. The file must be on a local disk: ChronoVisor warns at startup when its directory is on a recognized shared or network file system. See [Visor catalog](#visor-catalog). |
| `rpc_slots`                       | integer | How many RPCs ChronoVisor works on at once, client requests and its own calls to graphers, keepers and players together; each slot has a worker thread. Default `32`, allowed 1–255; any other value is refused at startup. An acquire of a new story needs the number of keepers in its recording group + 3 at once; see [RPC slots](../architecture/chronovisor.md#starting-and-stopping-a-story). |
| `acquisition_lease_secs`          | integer | Lease for client connections and story acquisitions. Default `300`. Clients renew confirmed holds every third of the lease period. |
| `task_claim_max_secs`             | integer | The longest time, in seconds, that a [task claim](../../client/cpp/api.md#task-claims) can be made or extended for. A longer request, or one of 0 seconds, is refused with `CL_ERR_INVALID_ARG`. An integer from 1 to 4294967295; default `604800` (7 days). Another value is refused at startup. |

### Visor catalog

ChronoVisor writes each chronicle and story to the database in `catalog_db_path` before it answers the client, and reads them back at startup before it opens its ports. After a full restart of every component, `ShowChronicles` and `ShowStories` list what they listed before, a client can acquire an old story without creating its chronicle, and a replay returns the events the archive holds. A story destroyed before the restart stays destroyed.

The catalog also stores client connections, acquisitions, recording groups and rosters, pending stops and destroys, and task claims. It is at schema version 3, which an older visor refuses to open. See [Leases and visor restart](../architecture/chronovisor.md#leases-and-visor-restart) and [Pending destroys](../architecture/chronovisor.md#pending-destroys). A schema 1 catalog upgrades with an empty recording-group list. When starting with an empty list, including after a 3.6.0 upgrade, wait for every grapher to register before sending a destroy so the visor can track the work for every group.

A deployment upgraded from 3.6.0, or one whose database file is lost, starts with an empty catalog. Its archived stories are not listed until a client creates the chronicle and acquires them again. The database is local to the visor's node, so losing that node loses the catalog.

The database runs SQLite in WAL mode with `synchronous=FULL`, so it needs local file locking and fsync (it uses `locking_mode=EXCLUSIVE` and no `-shm` file). Keep it on a local disk, not on NFS. `deploy_local.sh --clean` and `deploy_cluster.sh --clean` remove the catalog file with the archive; without `--clean` a restart keeps it. See [Single-Node](../deployment/single-node.md) and [Multi-Node](../deployment/multi-node.md).

## `chrono_keeper`

Parsed by `KeeperConfiguration` (`src/chrono-keeper/include/ChronoKeeperConfiguration.h`).

| Field                         | Type    | Description                                                                                |
| ----------------------------- | ------- | ------------------------------------------------------------------------------------------ |
| `RecordingGroup`              | integer | Logical group this keeper belongs to. Must match its paired ChronoGrapher.                 |
| `KeeperRecordingService`      | object  | `{ "rpc": { ... } }` — endpoint that receives events from clients for recording.       |
| `KeeperDataStoreAdminService` | object  | `{ "rpc": { ... } }` — endpoint for admin actions on the keeper's data store.              |
| `VisorKeeperRegistryService`  | object  | `{ "rpc": { ... } }` — endpoint **on ChronoVisor** where this keeper registers.            |
| `KeeperGrapherDrainService`   | object  | `{ "rpc": { ... } }` — parsed and printed only. The keeper sends chunks to the destination configured under `ExtractionModule.extractors`.   |
| `Monitoring`                  | object  | See [`Monitoring`](#monitoring--logging).                                                  |
| `DataStoreInternals`          | object  | See [`DataStoreInternals`](#datastoreinternals--story-chunk-tuning).                       |
| `ExtractionModule`            | object  | See [`ExtractionModule`](#extractionmodule).                                               |
| `WAL`                         | object  | Write-ahead log for durable writes. Optional; off by default. See [`WAL`](#wal--keeper-write-ahead-log). |
| `RpcPolicy`                   | object  | See [`RpcPolicy`](#rpcpolicy--rpc-deadlines). Bounds the keeper's chunk sends, its registration and each stop attempt (`shutdown_ms`). |

`KeeperRecordingService` carries an `IngestionThreadCount` field — see [`IngestionThreadCount`](#ingestionthreadcount--ingestion-thread-parallelism).

## `chrono_grapher`

Parsed by `GrapherConfiguration` (`src/chrono-grapher/include/ChronoGrapherConfiguration.h`).

| Field                       | Type    | Description                                                                                |
| --------------------------- | ------- | ------------------------------------------------------------------------------------------ |
| `RecordingGroup`            | integer | Logical group this grapher serves.                                                         |
| `KeeperGrapherDrainService` | object  | `{ "rpc": { ... } }` — endpoint where this grapher receives drained chunks from a keeper.  |
| `DataStoreAdminService`     | object  | `{ "rpc": { ... } }` — endpoint for admin actions on the grapher's data store.             |
| `VisorRegistryService`      | object  | `{ "rpc": { ... } }` — endpoint **on ChronoVisor** where this grapher registers.           |
| `Monitoring`                | object  | See [`Monitoring`](#monitoring--logging).                                                  |
| `DataStoreInternals`        | object  | See [`DataStoreInternals`](#datastoreinternals--story-chunk-tuning).                       |
| `ExtractionModule`          | object  | See [`ExtractionModule`](#extractionmodule).                                               |
| `RpcPolicy`                 | object  | See [`RpcPolicy`](#rpcpolicy--rpc-deadlines). Bounds the pull of a keeper's chunk (`transfer_ms`), the answer to the keeper and the watermark reports. |

`KeeperGrapherDrainService` carries an `IngestionThreadCount` field — see [`IngestionThreadCount`](#ingestionthreadcount--ingestion-thread-parallelism) — and `transfer_piece_bytes`, the largest piece in which the grapher pulls a keeper partial chunk: default `1048576` (1 MiB), at least `4096`.

## `chrono_player`

Parsed by `PlayerConfiguration` (`src/chrono-player/include/ChronoPlayerConfiguration.h`).

| Field                     | Type    | Description                                                                                |
| ------------------------- | ------- | ------------------------------------------------------------------------------------------ |
| `RecordingGroup`          | integer | Logical group this player serves.                                                          |
| `PlayerStoreAdminService` | object  | `{ "rpc": { ... } }` — endpoint for admin actions on the player's data store.              |
| `PlaybackQueryService`    | object  | `{ "rpc": { ... } }` — endpoint that receives replay and tail queries from clients.               |
| `VisorRegistryService`    | object  | `{ "rpc": { ... } }` — endpoint **on ChronoVisor** where this player registers.            |
| `Monitoring`              | object  | See [`Monitoring`](#monitoring--logging).                                                  |
| `DataStoreInternals`      | object  | See [`DataStoreInternals`](#datastoreinternals--story-chunk-tuning).                       |
| `PlayerRecordingService`  | object  | `{ "rpc": { ... } }` — endpoint that receives chunks from a keeper's `dual_endpoint_rdma_extractor`. Keepers ship with `single_endpoint_rdma_extractor`, so nothing sends to it by default. |
| `ArchiveReaders`          | object  | See [`ArchiveReaders`](#archivereaders--story-files-directory).                            |
| `RpcPolicy`               | object  | See [`RpcPolicy`](#rpcpolicy--rpc-deadlines). Bounds a replay's fetch from the keepers, its answer to the client and the pull of a chunk from a keeper. |

`PlaybackQueryService` and `PlayerRecordingService` carry an `IngestionThreadCount` field — see [`IngestionThreadCount`](#ingestionthreadcount--ingestion-thread-parallelism). `PlayerRecordingService` also carries `transfer_piece_bytes`, as the grapher's `KeeperGrapherDrainService` does: default `1048576`, at least `4096`.

---

## Full Example

The repository ships a fully expanded example at [`conf/default_conf.json.in`](https://github.com/grc-iit/ChronoLog/blob/develop/conf/default_conf.json.in). A key left out of the file takes the value set in the constructor of the component's configuration class, which is not always the template's value; see [`DataStoreInternals`](#datastoreinternals--story-chunk-tuning).
