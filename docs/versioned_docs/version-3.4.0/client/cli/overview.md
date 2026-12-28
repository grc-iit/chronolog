---
sidebar_position: 1
title: "Overview"
---

# CLI Tool Overview

`chrono-client-cli` is the command-line tool for interacting with a running ChronoLog deployment. It is installed under `tools/cli/`. It lets you create and destroy Chronicles, acquire and release Stories, write Events, tail-read the most recent Events from ChronoKeeper memory, and replay events from the archive and the keepers — all without writing application code.

## Invocation

`chrono-client-cli` is launched once with an optional config-file argument and then enters an interactive REPL on stdin:

```bash
chrono-client-cli -c conf/default-chrono-client-conf.json
```

Each line on stdin is parsed as a single command (see [API Reference](./api)). Scripted workloads are run by piping a file into stdin or via shell redirection:

```bash
chrono-client-cli -c conf/default-chrono-client-conf.json < scripted_workload.txt
```

End interactive and scripted sessions with `-disconnect`. Closing stdin alone does not exit the REPL.

## Key Capabilities

- **Chronicles** — create, list, and destroy named Chronicle containers
- **Stories** — acquire (open), release, list, and destroy Stories within a Chronicle
- **Events** — write string-payload Events into an acquired Story
- **Playback** — play back the most recent $N$ Events of the acquired Story directly from ChronoKeeper memory (`-p`)
- **Replay** — read events back from a Story over a time range (the client starts in WRITER + READER mode)

See [API Reference](./api) for the full command reference and [Examples](./examples) for walkthroughs.
