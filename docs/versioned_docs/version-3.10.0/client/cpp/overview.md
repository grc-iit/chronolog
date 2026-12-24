---
sidebar_position: 1
title: "Overview"
---

# C++ Client Overview

The **C++ Client** is ChronoLog's native client library, providing direct integration with the ChronoLog distributed chronicle storage system. It is designed for high-performance applications that require low-latency event logging and replay.

### Key Features

- Pass event payloads as `std::string` records. The client sends them to ChronoKeeper by RPC.
- On-demand in-memory reads of the last $N$ events (`StoryHandle::playback`) directly from ChronoKeeper RAM, in milliseconds, with no resume position and no completeness claim.
- A resumable story tail (`Client::TailStory`, `StoryTail`) that returns every event once, in event order, with the position to resume from. See [Story Tail](./api.md#story-tail).
- Full API coverage: chronicle and story lifecycle management, event logging, in-memory playback, the story tail, and historical story replay.
- Configurable structured logging via [spdlog](https://github.com/gabime/spdlog).

### Requirements

- C++17 or later.
- Linked against the ChronoLog client library (`chronolog_client`).
- [libfabric](https://ofiwg.github.io/libfabric/) (required for the Thallium/Margo RPC transport).

### Including the Library

```cpp
#include <chronolog_client.h>       // Client, StoryHandle, Event
#include <ClientConfiguration.h>   // ClientConfiguration, ClientPortalServiceConf, ClientQueryServiceConf
#include <client_errcode.h>         // ClientErrorCode constants
```

### Client Modes

The `Client` class supports two modes depending on which constructor is used:

| Mode | Constructor | Capabilities |
|------|-------------|-------------|
| **WRITER_MODE** | `Client(ClientPortalServiceConf const &)` | Chronicle and story management, event logging, and in-memory playback |
| **WRITER + READER MODE** | `Client(ClientPortalServiceConf const &, ClientQueryServiceConf const &)` | Writer-mode operations, historical replay, and the story tail |

Use the single-argument constructor for writer mode. Pass both a portal and a query service configuration to enable `ReplayStory` and the story tail.

### Configuration

The `ClientConfiguration` class aggregates all configuration structs and can load settings from a JSON file or use built-in defaults.

```cpp
chronolog::ClientConfiguration config;
config.load_from_file("/path/to/client_conf.json"); // optional

chronolog::ClientPortalServiceConf portalConf = config.PORTAL_CONF;
chronolog::ClientQueryServiceConf  queryConf  = config.QUERY_CONF;
```

Default values:

| Struct | Field | Default |
|--------|-------|---------|
| `ClientPortalServiceConf` | `PROTO_CONF` | `"ofi+tcp"` |
| `ClientPortalServiceConf` | `IP` | `"127.0.0.1"` |
| `ClientPortalServiceConf` | `PORT` | `5555` |
| `ClientPortalServiceConf` | `PROVIDER_ID` | `55` |
| `ClientQueryServiceConf` | `PROTO_CONF` | `"ofi+tcp"` |
| `ClientQueryServiceConf` | `IP` | `"127.0.0.1"` |
| `ClientQueryServiceConf` | `PORT` | `0` (ephemeral) |
| `ClientQueryServiceConf` | `PROVIDER_ID` | `57` |

### Connection Lifecycle

A typical session follows this sequence:

1. **Connect** — establish a session with ChronoVisor.
2. **CreateChronicle** — create a named chronicle (top-level namespace).
3. **AcquireStory** — open a story within the chronicle and obtain a `StoryHandle`.
4. **log_event** — append events through the `StoryHandle`. With `LogEventOptions{Durability::Durable}` the call returns `CL_SUCCESS` only once the keeper has synced the event to its write-ahead log (see [`StoryHandle`](./api.md#storyhandle-class)).
5. **playback** — retrieve the most recent $N$ events from keeper memory (writer or reader mode).
6. **ReplayStory** — read back historical events within a time range (READER mode only).
7. **ReleaseStory** — release the story handle.
8. **DestroyStory / DestroyChronicle** — clean up resources when no longer needed.
9. **Disconnect** — close the session.

```cpp
chronolog::Client client(portalConf, queryConf);
client.Connect();

client.CreateChronicle("MyChronicle");

auto [ret, handle] = client.AcquireStory("MyChronicle", "MyStory");
handle->log_event("hello world");

client.ReleaseStory("MyChronicle", "MyStory");
client.Disconnect();
```

### Next Steps

- [API Reference](./api.md) — full method signatures and return codes.
- [Examples](./examples.md) — annotated end-to-end example including story replay.
