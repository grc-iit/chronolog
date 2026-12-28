---
sidebar_position: 2
title: "How to Run a Performance Test"
---

# How to Run a Performance Test

## Introduction

Welcome to the second tutorial for ChronoLog! In this tutorial, we will run a performance test on the system using the **Scripted Client Admin** tool. By the end of this guide, you'll be able to execute a scripted test and analyze the system's performance metrics.

### Prerequisites

Before starting, ensure that you have completed **Tutorial 1** (First Steps with ChronoLog), where we set up the system and ran the first test. This tutorial assumes that your ChronoLog system is already running.

---

## Step 1: Verify System is Running

To check if ChronoLog is running, execute the following command:

```bash
pgrep -laf "chronovisor_server|chrono_grapher|chrono_keeper|chrono_player"
```

If this command does not return any output, it means ChronoLog is not running. In that case, follow the instructions in the [First Steps with ChronoLog](./first-steps) tutorial to set up and start the system.

---

## Step 2: Prepare the Scripted Client Admin Test

We will use **Scripted Client Admin** to run a performance test. To do this, create a payload file (e.g., `payload.txt`) with one syslog-style event per line.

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

From the directory containing `payload.txt`, run:

```bash
~/chronolog-install/chronolog/bin/client_admin -f payload.txt -c ~/chronolog-install/chronolog/conf/client_conf.json --perf
```

### Breakdown of the Command

- `-f payload.txt`: Specifies the file containing timestamped event payloads.
- `-c ~/chronolog-install/chronolog/conf/client_conf.json`: Points to the system's configuration file.
- `--perf`: Enables performance testing mode.

---

## Step 4: Analyze the Log Output

Once you run the test, the log will display several sections, including system status, configuration details, and performance results.

### 1. System Run Mode

After executing the command, you will see the system's operational status:

```bash
Config file specified: ~/chronolog-install/chronolog/conf/client_conf.json
Interactive mode: off
Chronicle count: 1
Story count: 1
Event input file specified: payload.txt
Barrier: false
Shared story: false
[ClientAdmin] Configuration file loaded successfully from '~/chronolog-install/chronolog/conf/client_conf.json'.
```

### 2. Configuration Details

The client prints its configured portal, query, and logging settings. The default portal uses `ofi+sockets`, address `127.0.0.1`, port `5555`, and provider ID `55`.

### 3. Performance Results

Finally, the system will display the performance test results:

```bash
======================================
======== Performance results: ========
======================================
Total payload written: 229
Connect throughput: 895.689 op/s
CreateChronicle throughput: 1870.4 op/s
AcquireStory throughput: 640.482 op/s
ReleaseStory throughput: 1341.22 op/s
DestroyStory throughput: 10957.6 op/s
DestroyChronicle throughput: 10387.3 op/s
Disconnect throughput: 11117.4 op/s
End-to-end bandwidth: 0.0491442 MB/s
Data-access bandwidth: 0.143056 MB/s
```

These values provide insight into how efficiently ChronoLog is handling operations.

## Conclusion

Congratulations! You have successfully run a performance test on ChronoLog using the **Scripted Client Admin** tool. This process allows you to measure system throughput and analyze performance under different conditions.

If you encountered any issues, double-check that the system is running and verify your script file. For additional support, refer to the [First Steps with ChronoLog](./first-steps) tutorial or reach out to the ChronoLog community.

Stay tuned for the next tutorial!
