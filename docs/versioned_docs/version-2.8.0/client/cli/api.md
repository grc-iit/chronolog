---
sidebar_position: 2
title: "API Reference"
---

# CLI API Reference

Startup options and interactive commands for `chrono-client-cli`.

## Syntax

```bash
tools/cli/chrono-client-cli --config conf/default-chrono-client-conf.json
```

## Flags

### Startup Flags

| Flag | Arguments | Description |
|---|---|---|
| `-c`, `--config` | `<file>` | Read client configuration from a JSON file |
| `-u`, `--usage` | — | Print startup options |

The flags below are commands entered after the CLI connects.

### Chronicle Operations

| Flag | Arguments | Description |
|---|---|---|
| `-c` | `<chronicle>` | Create a Chronicle with the given name |
| `-d -c` | `<chronicle>` | Destroy a Chronicle |

### Story Operations

| Flag | Arguments | Description |
|---|---|---|
| `-a -s` | `<chronicle> <story>` | Acquire (open) a Story in a Chronicle |
| `-q -s` | `<chronicle> <story>` | Release a Story in a Chronicle |
| `-d -s` | `<chronicle> <story>` | Destroy a Story in a Chronicle |

### Event Operations

| Flag | Arguments | Description |
|---|---|---|
| `-w` | `<event>` | Write an Event with the given string payload |
| `-r` | `<chronicle> <story> <start> <end>` | Replay archived Events in the acquired Story using positive nanosecond bounds |

### Connection

| Flag | Arguments | Description |
|---|---|---|
| `-disconnect` | — | Disconnect from the ChronoLog server |

### Benchmark Options

Use `tools/benchmark/chrono-bench` for scripted workloads.

| Flag | Arguments | Description |
|---|---|---|
| `-c`, `--config` | `<file>` | Load the client configuration |
| `-w`, `--write` | — | Record events (default) |
| `-r`, `--read` | — | Replay a prior workload with matching names |
| `-h`, `--chronicle_count` | `<count>` | Chronicles per MPI rank |
| `-t`, `--story_count` | `<count>` | Stories per rank, divided among the Chronicles |
| `-a`, `--min_event_size` | `<bytes>` | Minimum generated payload size |
| `-s`, `--ave_event_size` | `<bytes>` | Mean generated payload size |
| `-b`, `--max_event_size` | `<bytes>` | Maximum generated payload size |
| `-n`, `--event_count` | `<count>` | Generated events per rank, divided among the Stories |
| `-g`, `--event_interval` | `<microseconds>` | Delay between generated events |
| `-y`, `--barrier` | — | Barrier between workload operations |
| `-f` | `<file>` | Read timestamped payloads (also `--event_payload_file=<file>`) |
| `-u`, `--usage` | — | Print benchmark options |
| `-p`, `--perf` | — | Report performance metrics after the benchmark completes |
| `-o`, `--shared_story` | — | Have the MPI ranks record to the same Story |

## Notes

- Acquire the named Story before entering `-r`. The CLI exits on a zero, unparseable, or out-of-range timestamp.
- `-d` is used for both Chronicle and Story destruction; the object type is determined by the subsequent `-c` or `-s` flag.
- `-a -s` must be called before `-w` — Events are written into the currently acquired Story.
- Use `-disconnect` to close the CLI after releasing acquired Stories.
