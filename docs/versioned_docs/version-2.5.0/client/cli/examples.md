---
sidebar_position: 3
title: "Examples"
---

# CLI Examples

## 1. Interactive Session

Launch `chrono-client-admin` in interactive mode and manage a Chronicle/Story lifecycle step by step.

```bash
bin/chrono-client-admin -c conf/default-chrono-client-conf.json -i
```

Once the prompt appears, enter commands one at a time:

```
-c my_chronicle
-a -s my_chronicle my_story
-w "This is event 1"
-w "This is event 2"
-q -s my_chronicle my_story
-d -s my_chronicle my_story
-d -c my_chronicle
-disconnect
```

Each command prints a status message confirming the result. Use interactive mode when exploring a deployment or debugging Story state.

## 2. Scripted Workload

Run a benchmark from the installation root:

```bash
bin/chrono-client-admin -c conf/default-chrono-client-conf.json -n 1000
```

Use `-f` to supply timestamped payloads.

## 3. Performance Testing

Add `--perf` to report operation timings and throughput:

```bash
bin/chrono-client-admin -c conf/default-chrono-client-conf.json -n 1000 --perf
```

Use `--shared_story` with an MPI run to write to the same Story from multiple ranks.
