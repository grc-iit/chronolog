---
sidebar_position: 1
title: "Overview"
---

# CLI Tool Overview

`chrono-client-admin` is the command-line tool for interacting with a running ChronoLog deployment. It lets you create and destroy Chronicles, acquire and release Stories, write Events, and run scripted workloads — all without writing application code.

## Invocation Modes

`chrono-client-admin` supports two modes of operation:

### Interactive Mode (`-i`)

Launches a REPL-style session where you enter commands one at a time and see results immediately.

```bash
bin/chrono-client-admin -c conf/default-chrono-client-conf.json -i
```

Use interactive mode for:
- Exploring a live deployment
- Debugging Chronicle/Story state
- Running ad-hoc operations during development

### Benchmark Mode

Runs a benchmark with generated events or an event payload file.

```bash
bin/chrono-client-admin -c conf/default-chrono-client-conf.json -n 1000
```

Use scripted mode for:
- Automation and CI/CD pipelines
- Synthetic workload generation
- Repeatable performance testing

## Key Capabilities

- **Chronicles** — create and destroy named Chronicle containers
- **Stories** — acquire (open), release, and destroy Stories within a Chronicle
- **Events** — write string-payload Events into an acquired Story
- **Performance metrics** — collect timing data with `--perf`
- **Collaborative access** — test shared Story scenarios with `--shared_story`

See [API Reference](./api) for the full flag reference and [Examples](./examples) for walkthroughs.
