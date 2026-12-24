---
sidebar_position: 2
title: "API Reference"
---

# CLI API Reference

Startup options and interactive commands for the `chrono-client-admin` binary.

## Syntax

```bash
bin/chrono-client-admin [flags]
```

## Flags

### Mode Flags

| Flag | Arguments | Description |
|---|---|---|
| `-i` | — | Launch interactive mode (REPL) |
| `-r`, `--read` | — | Enable a reader, or run the replay workload in benchmark mode |
| `-c`, `--config` | `<file>` | Load client configuration |
| `-f`, `--event_payload_file` | `<file>` | Read timestamped benchmark events from a payload file |

The following commands are entered in the interactive shell.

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
| `-r` | `<chronicle> <story> <start> <end>` | Replay archived events in an acquired Story using positive nanosecond bounds |

### Connection

| Flag | Arguments | Description |
|---|---|---|
| `-disconnect` | — | Disconnect from the ChronoLog server |

### Optional Modifiers

| Flag | Arguments | Description |
|---|---|---|
| `--perf` | — | Collect and report performance metrics for operations |
| `--shared_story` | — | Enable collaborative (shared) Story access for testing |

## Notes

- Start with `-i -r` to enable replay in the interactive shell. Then acquire the named Story before entering `-r`. The CLI exits on a zero, unparseable, or out-of-range timestamp.
- `-d` is used for both Chronicle and Story destruction; the object type is determined by the subsequent `-c` or `-s` flag.
- `-a -s` must be called before `-w` — Events are written into the currently acquired Story.
- Chronicle, Story, Event and disconnect commands are entered after starting interactive mode.
