---
sidebar_position: 3
title: "Examples"
---

# CLI Examples

## 1. Interactive Session

From the installation root, launch `chrono-client-cli` and manage a Chronicle and Story interactively.

```bash
tools/cli/chrono-client-cli --config conf/default-chrono-client-conf.json
```

Once the prompt appears, enter commands one at a time:

```
-c my_chronicle
-a -s my_chronicle my_story
-w This is event 1
-w This is event 2
-q -s my_chronicle my_story
-d -s my_chronicle my_story
-d -c my_chronicle
-disconnect
```

Each command prints a status message confirming the result. Use interactive mode when exploring a deployment or debugging Story state.

## 2. Scripted Workload

Run the benchmark from the installation root to generate and record 1,000 events in one Story:

```bash
tools/benchmark/chrono-bench --config conf/default-chrono-client-conf.json -n 1000
```

The benchmark generates its own events. Its `-f` option takes a timestamped event payload file.

## 3. Performance Testing

Add `--perf` to report operation timings and throughput:

```bash
tools/benchmark/chrono-bench --config conf/default-chrono-client-conf.json -n 1000 --perf
```

With MPI, add `--shared_story` to send the ranks' events to the same Story:

```bash
mpiexec -n 2 tools/benchmark/chrono-bench --config conf/default-chrono-client-conf.json -n 1000 --perf --shared_story
```
