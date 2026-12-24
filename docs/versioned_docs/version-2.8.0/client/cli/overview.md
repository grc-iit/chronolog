---
sidebar_position: 1
title: "Overview"
---

# CLI Tool Overview

`chrono-client-cli` is the interactive tool for a running ChronoLog deployment. It lets you create and destroy Chronicles, acquire and release Stories, write Events, and replay archived Events.

## Invocation Modes

The installation includes an interactive CLI and a separate benchmark tool.

### Interactive Mode

Launches a REPL-style session where you enter commands one at a time and see results immediately.

```bash
tools/cli/chrono-client-cli --config conf/default-chrono-client-conf.json
```

Use interactive mode for:
- Exploring a live deployment
- Debugging Chronicle/Story state
- Running ad-hoc operations during development

### Scripted Workloads

`chrono-bench` runs workloads with generated or file-based event payloads.

```bash
tools/benchmark/chrono-bench --config conf/default-chrono-client-conf.json -n 1000
```

Use the benchmark for:
- Automation and CI/CD pipelines
- Synthetic workload generation
- Repeatable performance testing

## Key Capabilities

- **Chronicles** — create and destroy named Chronicle containers
- **Stories** — acquire (open), release, and destroy Stories within a Chronicle
- **Events** — write string-payload Events into an acquired Story and replay archived Events
- **Performance metrics** — collect timing data with `--perf`
- **Collaborative access** — test shared Story scenarios with `--shared_story`

See [API Reference](./api) for the full flag reference and [Examples](./examples) for walkthroughs.
