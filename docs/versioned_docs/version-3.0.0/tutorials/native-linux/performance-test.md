---
sidebar_position: 2
title: "How to Run a Performance Test"
---

# How to Run a Performance Test

## Introduction

Welcome to the second tutorial for ChronoLog! In this tutorial, we will run a performance test on the system using the `chrono-bench` tool. By the end of this guide, you'll be able to execute a scripted test and analyze the system's performance metrics.

### Prerequisites

Before starting, ensure that you have completed **Tutorial 1** (First Steps with ChronoLog), where we set up the system and ran the first test. This tutorial assumes that your ChronoLog system is already running.

---

## Step 1: Verify ChronoLog is Running

To check if ChronoLog is running, execute the following command:

```bash
pgrep -fla "chrono-visor|chrono-grapher|chrono-keeper|chrono-player"
```

If this command does not show all four ChronoLog services, it means ChronoLog is not running properly. In that case, follow the instructions in the [First Steps with ChronoLog](./first-steps) tutorial to set up and start the system.

---

## Step 2: Prepare the Payload file (Optional)

The benchmark can generate payloads or read them from a file. For file input, create a `payload.txt` with timestamped syslog lines.

Example:

```
Nov  5 14:36:49 node app: event 1
Nov  5 14:36:50 node app: event 2
Nov  5 14:36:51 node app: event 3
Nov  5 14:36:52 node app: event 4
Nov  5 14:36:53 node app: event 5
Nov  5 14:36:54 node app: event 6
Nov  5 14:36:55 node app: event 7
Nov  5 14:36:56 node app: event 8
Nov  5 14:36:57 node app: event 9
Nov  5 14:36:58 node app: event 10
```

---

## Step 3: Run the Performance Test

Execute the following command to start the performance test:

```bash
"$HOME/chronolog-install/chronolog/tools/benchmark/chrono-bench" \
  --config "$HOME/chronolog-install/chronolog/conf/default-chrono-client-conf.json" \
  -f payload.txt --perf
```

### Breakdown of the Command

- `-f payload.txt`: Specifies the payload file containing all event payloads, one timestamped syslog record per line. Omit this option to generate payloads.
- `--config $HOME/chronolog-install/chronolog/conf/default-chrono-client-conf.json`: Points to the system's configuration file for clients.
- `--perf`: Enables performance testing mode.

---

## Step 4: Analyze the Output

Once you run the test, the result will display several sections, including system status, configuration details, and performance results.

### Parameters

The benchmark prints the client configuration path, rank count, per-rank workload and payload source.

### Configuration Details

The benchmark prints the loaded client configuration, including the visor portal endpoint and logging settings.

### Performance Results

Finally, the system will display the performance test results:

```bash
======================================
======== Performance results: ========
======================================
Total payload written: 1638400000 bytes
Connect throughput: 844.619 connections/s
CreateChronicle throughput: 4093.63 creations/s
AcquireStory throughput: 554.781 acquisitions/s
ReleaseStory throughput: 247.978 releases/s
DestroyStory throughput: 1119.15 destructions/s
DestroyChronicle throughput: 6111.26 destructions/s
Disconnect throughput: 217.764 disconnections/s
End-to-end (incl. metadata time) bandwidth: 209.729 MB/s
Record-event (incl. metadata time) bandwidth: 26.8209 MB/s
Record-event (incl. metadata time) throughput: 0.00654807 events/s
```

These values provide insight into how efficiently ChronoLog is handling operations.

## Conclusion

Congratulations! You have successfully run a performance test on ChronoLog using the `chrono-bench` tool. This process allows you to measure system throughput and analyze performance under different conditions.

If you encountered any issues, double-check that the system is running and verify your script file. For additional support, refer to the [First Steps with ChronoLog](./first-steps) tutorial or reach out to the ChronoLog community.

Stay tuned for the next tutorial!
