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

On startup, `chrono-client-cli` connects to the ChronoVisor portal and starts a local query service for ChronoPlayer replies. It reads one command per line from stdin. The optional `chrono_client.ClientQueryService.rpc` config section overrides the local service defaults.

:::warning
The CLI and the deployment must be the same version. A `chrono-client-cli` from ChronoLog 3.4.0 or older cannot reach 3.5.0 or newer servers, and a newer one cannot reach 3.4.0 or older servers: its connection at startup gets no server reply.
:::

## REPL commands

### Chronicle Operations

| Command | Arguments | Description |
|---|---|---|
| `-c` | `<chronicle>` | Create a Chronicle with the given name |
| `-l -c` | — | List all Chronicles visible to this client |
| `-d -c` | `<chronicle>` | Request deletion of a Chronicle and all its Stories |

### Story Operations

| Command | Arguments | Description |
|---|---|---|
| `-a -s` | `<chronicle> <story>` | Acquire (open) a Story in a Chronicle. Creates the Story if it does not exist. |
| `-q -s` | `<chronicle> <story>` | Release the named Story |
| `-l -s` | `<chronicle>` | List all Stories in a Chronicle |
| `-d -s` | `<chronicle> <story>` | Request deletion of a Story |

### Event Operations

| Command | Arguments | Description |
|---|---|---|
| `-w` | `<event>` | Write an Event with the given string payload to the currently acquired Story |
| `-p` | `<num_events>` | Playback: print the last `<num_events>` Events of the currently acquired Story in ChronoKeeper memory (`StoryHandle::playback`), with no resume position and no completeness claim |
| `-r` | `<chronicle> <story> <start> <end>` | Replay events from `[start, end)` and print them to stdout on success. Both timestamps must be positive: a zero, non-numeric or out-of-range timestamp exits the whole CLI without `-disconnect`. |

### Session

| Command | Arguments | Description |
|---|---|---|
| `-disconnect` | — | Disconnect from the ChronoLog server and exit the REPL |

## Notes

- `-d` is used for both Chronicle and Story destruction; the object type is determined by the subsequent `-c` or `-s` flag.
- `-l` is used for both Chronicle and Story listing in the same way.
- `-w` writes into the most recently acquired Story; `-a -s` must be called first.
- `-p` reads from the most recently acquired Story, so like `-w` it requires `-a -s` first. This is why it takes only a count, while `-r` takes explicit Chronicle and Story names.
- Playback talks directly to the Story's assigned ChronoKeepers. The underlying `StoryHandle::playback` API also works for library clients in writer-only mode. See [On-Demand Playback](../../user-guide/architecture/on-demand-tail-read.md).
- By default, `-p` only sees Events whose chunk has sealed (with `ingest_window_mode` `reject`, about `story_chunk_duration_secs + ingest_late_bound_secs` after the chunk starts; normally 5–16 s after an event's timestamp with the shipped defaults). Enable the keeper's `live_tail_read` knob to also read the open, unsealed chunk.
- `-p` is not a resumable tail; the CLI has no command for `Client::TailStory`. See [Story Tail](../cpp/api.md#story-tail).
- Requesting more Events than the Story holds is **not** an error: `-p 100` against a Story with 8 retained Events returns all 8 and reports a complete result.
- On `CL_ERR_PARTIAL_RESULT`, the CLI prints the Events it retrieved and appends a note with the status. Playback can report this status if Events leave keeper memory between its two phases or a keeper could not be read. See [Error Codes](../cpp/error-codes.md).
- Before `-r`, acquire the named Story with `-a -s`. If ChronoPlayer returns `CL_ERR_PARTIAL_RESULT`, the CLI prints the status and omits the events from that reply.
