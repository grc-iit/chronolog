---
sidebar_position: 2
title: "API Reference"
---

# CLI API Reference

Full command reference for the `chrono-client-cli` binary.

## Launching the CLI

```bash
chrono-client-cli [-c <config_file>] [-u|--usage]
```

| Flag | Argument | Description |
|---|---|---|
| `-c`, `--config` | `<config_file>` | Path to a ChronoLog client configuration file |
| `-u`, `--usage` | — | Print the usage page and exit |

On startup, `chrono-client-cli` connects to the ChronoVisor portal (and, if configured, the ChronoPlayer query service) and enters an interactive REPL on stdin. Each line is parsed as a single command.

:::warning
The CLI and the deployment must be the same version. A `chrono-client-cli` from ChronoLog 3.4.0 or older cannot reach 3.5.0 or newer servers, and a newer one cannot reach 3.4.0 or older servers: its connection at startup gets no answer and no error.
:::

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
| `-q -s` | `<chronicle> <story>` | Release the currently acquired Story |
| `-l -s` | `<chronicle>` | List all Stories in a Chronicle |
| `-d -s` | `<chronicle> <story>` | Destroy a Story |

### Event Operations

| Command | Arguments | Description |
|---|---|---|
| `-w` | `<event>` | Write an Event with the given string payload to the currently acquired Story |
| `-p` | `<num_events>` | Playback: print the last `<num_events>` Events of the currently acquired Story in ChronoKeeper memory (`StoryHandle::playback`), with no resume position and no completeness claim |
| `-r` | `<chronicle> <story> <start> <end>` | Replay events from `[start, end)` and print them to stdout |

### Session

| Command | Arguments | Description |
|---|---|---|
| `-disconnect` | — | Disconnect from the ChronoLog server and exit the REPL |

## Notes

- `-d` is used for both Chronicle and Story destruction; the object type is determined by the subsequent `-c` or `-s` flag.
- `-l` is used for both Chronicle and Story listing in the same way.
- `-w` writes into the most recently acquired Story; `-a -s` must be called first.
- `-p` reads from the most recently acquired Story, so like `-w` it requires `-a -s` first. This is why it takes only a count, while `-r` takes explicit Chronicle and Story names.
- `-p` does **not** require READER mode. Playback talks directly to the Story's assigned ChronoKeepers, so a writer-only configuration (`ClientPortalServiceConf` alone) is sufficient — no `ClientQueryServiceConf` and no ChronoPlayer are involved. See [On-Demand Playback](../../user-guide/architecture/on-demand-tail-read.md).
- `-p` only sees Events whose chunk has sealed (with `ingest_window_mode` `reject`, about `story_chunk_duration_secs + ingest_late_bound_secs` after the chunk starts; normally 5–16 s after an event's timestamp with the shipped defaults). Enable the keeper's `live_tail_read` knob to also read the open, unsealed chunk.
- `-p` is not a resumable tail; the CLI has no command for `Client::TailStory`. See [Story Tail](../cpp/api.md#story-tail).
- Requesting more Events than the Story holds is **not** an error: `-p 100` against a Story with 8 retained Events returns all 8 and reports a complete result.
- If Events are evicted from the keeper tail between playback's two internal phases, the CLI prints the Events it did retrieve and appends a note naming `CL_ERR_PARTIAL_RESULT`, rather than discarding a usable answer. See [Error Codes](../cpp/error-codes.md).
- `-r` requires the CLI to be running in WRITER + READER mode (a `ClientQueryServiceConf` is set in the config file).
