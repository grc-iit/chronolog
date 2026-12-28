---
sidebar_position: 2
title: "API Reference"
---

# CLI API Reference

Full command reference for the `chrono-client-cli` binary.

## Launching the CLI

```bash
tools/cli/chrono-client-cli [-c <config_file>] [-u|--usage]
```

| Flag | Argument | Description |
|---|---|---|
| `-c`, `--config` | `<config_file>` | Path to a ChronoLog client configuration file |
| `-u`, `--usage` | — | Print the usage page and exit |

On startup, `chrono-client-cli` connects to the ChronoVisor portal and starts its local replay response listener. It uses WRITER + READER mode with or without a config file. Each line on stdin is parsed as a single command.

## REPL commands

### Chronicle Operations

| Command | Arguments | Description |
|---|---|---|
| `-c` | `<chronicle>` | Create a Chronicle with the given name |
| `-l -c` | — | List all Chronicles visible to this client |
| `-d -c` | `<chronicle>` | Destroy a Chronicle (and all its Stories) |

### Story Operations

| Command | Arguments | Description |
|---|---|---|
| `-a -s` | `<chronicle> <story>` | Acquire (open) a Story in a Chronicle. Creates the Story if it does not exist. |
| `-q -s` | `<chronicle> <story>` | Release the named Story |
| `-l -s` | `<chronicle>` | List all Stories in a Chronicle |
| `-d -s` | `<chronicle> <story>` | Destroy a Story |

### Event Operations

| Command | Arguments | Description |
|---|---|---|
| `-w` | `<event>` | Write an Event with the given string payload to the currently acquired Story |
| `-p` | `<num_events>` | Tail-read: play back the most recent `<num_events>` Events of the currently acquired Story from ChronoKeeper memory and print them to stdout |
| `-r` | `<chronicle> <story> <start> <end>` | Replay events from an acquired Story over `[start, end)` and print them on success |

### Session

| Command | Arguments | Description |
|---|---|---|
| `-disconnect` | — | Disconnect from the ChronoLog server and exit the REPL |

## Notes

- `-d` is used for both Chronicle and Story destruction; the object type is determined by the subsequent `-c` or `-s` flag.
- `-l` is used for both Chronicle and Story listing in the same way.
- `-w` writes into the most recently acquired Story; `-a -s` must be called first.
- `-p` reads from the most recently acquired Story, so like `-w` it requires `-a -s` first. This is why it takes only a count, while `-r` takes explicit Chronicle and Story names.
- `-p` talks directly to the Story's assigned ChronoKeepers. See [On-Demand Tail Read](../../user-guide/architecture/on-demand-tail-read.md).
- `-p` only sees Events whose chunk has sealed (`chunk_duration + acceptance_window`, ~25–30 s with the shipped defaults). Enable the keeper's `live_tail_read` knob to also read the open, unsealed chunk.
- Requesting more Events than the Story holds is **not** an error: `-p 100` against a Story with 8 retained Events returns all 8 and reports a complete result.
- If Events are evicted from the keeper tail between the tail read's two internal phases, the CLI prints the Events it did retrieve and appends a note naming `CL_ERR_PARTIAL_RESULT`, rather than discarding a usable answer. See [Error Codes](../cpp/error-codes.md).
- Use positive nanosecond timestamps for `-r`. Zero, non-numeric input and overflow exit the CLI.
