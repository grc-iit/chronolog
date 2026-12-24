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
| `-r` | `<chronicle> <story> <start> <end>` | Replay events from an acquired Story over `[start, end)` and print them on success |

### Session

| Command | Arguments | Description |
|---|---|---|
| `-disconnect` | — | Disconnect from the ChronoLog server and exit the REPL |

## Notes

- `-d` is used for both Chronicle and Story destruction; the object type is determined by the subsequent `-c` or `-s` flag.
- `-l` is used for both Chronicle and Story listing in the same way.
- `-w` writes into the most recently acquired Story; `-a -s` must be called first.
- Use positive nanosecond timestamps for `-r`. Zero, non-numeric input and overflow exit the CLI.
