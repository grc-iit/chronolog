---
sidebar_position: 1
title: "Overview"
---

# CLI Tool Overview

`chrono-client-cli` is the command-line tool for interacting with a running ChronoLog deployment. It lets you create and destroy Chronicles, acquire and release Stories, write Events, and replay events — all without writing application code.

## Invocation

From the ChronoLog install root, run `tools/cli/chrono-client-cli` with an optional config-file argument to start an interactive REPL on stdin:

```bash
tools/cli/chrono-client-cli -c conf/default-chrono-client-conf.json
```

Each line on stdin is parsed as a single command (see [API Reference](./api)). Scripted workloads are run by piping a file into stdin or via shell redirection:

```bash
tools/cli/chrono-client-cli -c conf/default-chrono-client-conf.json < scripted_workload.txt
```

The REPL exits when the special `-disconnect` command is read.

## Key Capabilities

- **Chronicles** — create, list, and destroy named Chronicle containers
- **Stories** — acquire (open), release, list, and destroy Stories within a Chronicle
- **Events** — write string-payload Events into an acquired Story
- **Replay** — read events back from a Story over a time range after acquiring it

See [API Reference](./api) for the full command reference and [Examples](./examples) for walkthroughs.
