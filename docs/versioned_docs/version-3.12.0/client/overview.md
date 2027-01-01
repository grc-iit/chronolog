---
sidebar_position: 0
title: "Overview"
---

# Client API Overview

The Client API section documents every interface available for interacting with a ChronoLog deployment programmatically. ChronoLog provides three client interfaces — a native C++ library, a Python wrapper, and a command-line tool — so you can choose the one that best fits your workflow.

## Available interfaces

| Interface | Language | Primary use case | Link |
|---|---|---|---|
| C++ Client | C++ | Full API access for high-performance applications | [C++ Client](./cpp/overview.md) |
| Python Client | Python | Scripting, data science, and rapid prototyping | [Python Client](./python/overview.md) |
| CLI Tool | Shell | Admin tasks, quick tests, and scripted workflows | [CLI Tool](./cli/overview.md) |

:::warning
All three interfaces use the same C++ client library, so a client of any kind built against ChronoLog 3.4.0 or older cannot reach 3.5.0 or newer servers, and a newer client cannot reach 3.4.0 or older servers: the request gets no server reply. Build clients and servers from the same version.
:::

### C++ Client

The native C++ client library provides full access to the ChronoLog API. Use it when you need maximum throughput, fine-grained control over event layout, or are integrating ChronoLog into an existing C++ or MPI-based application. The library exposes the core `Client`, `StoryHandle`, and `Event` classes along with error codes and logging configuration.

See [C++ Client](./cpp/overview.md) for the complete API reference.

### Python Client

A pybind11-based wrapper that exposes the C++ client API to Python. It is well suited for data-science workflows, prototyping, and any situation where development speed matters more than raw throughput. The Python client supports chronicle creation, story acquisition, event logging, and playback queries.

See [Python Client](./python/overview.md) for setup instructions and the API reference.

### CLI Tool

`chrono-client-cli` (installed under `tools/cli/`) is a command-line client for interacting with a running ChronoLog deployment. It reads one command per line, typed or piped from a file, which makes it useful for ad-hoc administration, quick smoke tests and scripted workloads. Performance tests use `chrono-bench`, installed under `tools/benchmark/`.

See [CLI Tool](./cli/overview.md) for the full command reference and usage examples.

A second command, `chronolog-claim`, manages [task claims](./cpp/api.md#task-claims) from shell and job scripts. See [chronolog-claim](./cli/chronolog-claim.md).

---

## Event Consumption Modes

ChronoLog provides these modes for reading events:

| Feature | On-Demand Playback (`playback`) | Historical Replay (`ReplayStory`) |
|---|---|---|
| **Target Data** | Most recent $N$ events of a story | Available events in time range `[start, end)` |
| **Data Source** | ChronoKeeper in-memory buffers (`KeeperChunkRetentionStore`) | ChronoPlayer: HDF5 archives, plus ChronoKeeper memory for events not yet persisted |
| **Latency** | **~0.4 ms median, 1–5 ms at p90–p99** | About 5 to 50 ms for up to 10,000 archived events (Release build, one host, idle player) |
| **Client Mode** | Writer-only mode supported | Requires Reader mode (`ClientQueryServiceConf`) |
| **Use Cases** | Live dashboards, real-time alerts | Historical analysis, batch processing, audit logs |

`playback` returns the last $N$ events in keeper memory, with no resume position and no completeness claim. To follow a story as it grows and read every event once, in order, use the story tail (`Client::TailStory`, `StoryTail`, since 3.8.0), served by ChronoPlayer in reader mode. See [Story Tail](./cpp/api.md#story-tail) and [Tail reads](../user-guide/architecture/chronoplayer.md#tail-reads).

