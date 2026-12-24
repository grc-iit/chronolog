---
sidebar_position: 3
title: "Scripted Client Admin"
---

# Scripted Client Admin

Use the noninteractive mode of `client_admin` to run a benchmark workload.

### Key Features

- Accepts workload flags and optional timestamped event payloads.
- Automates the creation, acquisition, and management of Chronicles, Stories, and Events.
- Suitable for running synthetic workloads or batch processing tasks.

### Example Payload File

Save timestamped events in `payload.txt`:

```text
Nov  5 14:36:49 node app: event 1
Nov  5 14:36:50 node app: event 2
```

### Running the Workload

From the installation directory, run the benchmark with the client configuration generated at startup:

```bash
bin/client_admin --config conf/client_conf.json -f payload.txt
```

Omit `-f` and use `-n 1000` to generate 1,000 events for the default Story.

### Additional Features

- Use `--perf` to report timing and throughput.
- Use `--shared_story` with MPI to have ranks write to the same Story.

### Workload Flags

- `-c, --config`: client configuration file.
- `-i, --interactive`: interactive shell mode.
- `-w, --write` and `-r, --read`: record or retrieve events.
- `-h, --chronicle_count` and `-t, --story_count`: Chronicles and Stories per process.
- `-a, --min_event_size`, `-s, --ave_event_size`, `-b, --max_event_size`: event sizes in bytes.
- `-n, --event_count`: events per process.
- `-g, --event_interval`: interval between events in microseconds.
- `-y, --barrier`: hold the next API call until the previous one completes.
- `-f, --event_payload_file`: payload file.
- `-o, --shared_story`: all processes record to the same Chronicle.
- `-p, --perf`: report performance metrics.
- `-u, --usage`: print the usage text.
