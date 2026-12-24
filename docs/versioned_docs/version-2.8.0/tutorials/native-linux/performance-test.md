---
sidebar_position: 2
title: "How to Run a Performance Test"
---

# How to Run a Performance Test

## Introduction

Welcome to the second tutorial for ChronoLog! In this tutorial, we will run a performance test on the system using **`chrono-bench`**, the benchmark client installed under `tools/benchmark/`. By the end of this guide, you'll be able to execute a scripted test and analyze the system's performance metrics.

### Prerequisites

Before starting, ensure that you have completed **Tutorial 1** (First Steps with ChronoLog), where we set up the system and used the interactive CLI. This tutorial assumes that your ChronoLog system is already running.

---

## Step 1: Verify ChronoLog is Running

To check if ChronoLog is running, execute the following command:

```bash
pgrep -fla "chrono-visor|chrono-grapher|chrono-keeper|chrono-player"
```

If this command does not show all four ChronoLog services, it means ChronoLog is not running properly. In that case, follow the instructions in the [First Steps with ChronoLog](./first-steps) tutorial to set up and start the system.

---

## Step 2: Prepare the Payload file (Optional)

We will use **`chrono-bench`** to run a performance test. To do this, create a payload file (e.g., `payload.txt`) containing syslog-style event lines beginning with a timestamp in `Mon DD HH:MM:SS` format.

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

Execute the following command from the `tools/benchmark` directory of the installation (`/home/$USER/chronolog-install/chronolog/tools/benchmark` by default) to start the performance test:

```bash
./chrono-bench -f payload.txt -c /home/$USER/chronolog-install/chronolog/conf/default-chrono-client-conf.json --perf
```

### Breakdown of the Command

- `-f payload.txt`: Specifies the payload file containing all event payloads, one timestamped event per line. Omit `-f` to use generated payloads.
- `-c /home/$USER/chronolog-install/chronolog/conf/default-chrono-client-conf.json`: Points to the system's configuration file for clients.
- `--perf`: Reports performance metrics after the test completes.

---

## Step 4: Analyze the Output

Once you run the test, the result will display several sections, including system status, configuration details, and performance results.

### Parameters

After executing the command, you will see the parameters of the run:

```bash
Config file specified: /home/$USER/chronolog-install/chronolog/conf/default-chrono-client-conf.json
Number of processes: 1
Chronicle count (#chronicles per proc): 1
Story count (#stories per proc): 1
Event payload file specified (event payloads in lines): payload.txt
Barrier (hold on next ChronoLog API call until completion of the previous one): false
Shared story (all procs access the same story): false
[PerformanceTest] Configuration file loaded successfully from '/home/$USER/chronolog-install/chronolog/conf/default-chrono-client-conf.json'.
```

### Configuration Details

The tool will then output the client configuration it loaded:

```bash
===== ChronoLog Client Configuration =====
[PORTAL_CONF]
  protocol: ofi+sockets
  IP: 127.0.0.1
  port: 5555
  provider ID: 55
[QUERY_CONF]
  protocol: ofi+sockets
  IP: 127.0.0.1
  port: 5557
  provider ID: 57
[LOG_CONF]
  type: file
  file: chrono-client.log
  level: debug
  name: ChronoClient
  filesize: 1048576
  filenum: 3
  flushlevel: warning
```

### Performance Results

Finally, the system will display the performance test results:

```bash
==================================================================
=================      Performance results:      =================
==================================================================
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

Congratulations! You have successfully run a performance test on ChronoLog using **`chrono-bench`**. This process allows you to measure system throughput and analyze performance under different conditions.

If you encountered any issues, double-check that the system is running and verify your script file. For additional support, refer to the [First Steps with ChronoLog](./first-steps) tutorial or reach out to the ChronoLog community.

Stay tuned for the next tutorial!
