---
sidebar_position: 4
title: "Examples"
---

# C++ Client Examples

## Basic Example

This example demonstrates the full lifecycle of a ChronoLog session: connecting to ChronoVisor, creating a chronicle, acquiring a story, logging events, replaying the events, and cleaning up. It is adapted from `client_lib_basic_example.cpp` in the source tree.

```cpp
#include <cstdlib>
#include <iostream>
#include <map>
#include <string>
#include <unistd.h>
#include <vector>

#include <ClientConfiguration.h>
#include <chronolog_client.h>
#include <chrono_monitor.h>
#include <cmd_arg_parse.h>

int main(int argc, char** argv)
{
    // ── 1. Load configuration ────────────────────────────────────────────────
    // parse_conf_path_arg reads -c <path> or --config <path>.
    // If no path is supplied the ClientConfiguration defaults are used:
    //   portal → 127.0.0.1:5555, query → 127.0.0.1:0 (ephemeral)
    std::string conf_file_path = parse_conf_path_arg(argc, argv);
    chronolog::ClientConfiguration confManager;
    if(!conf_file_path.empty())
    {
        if(!confManager.load_from_file(conf_file_path))
            std::cerr << "[ClientExample] Failed to load config. Using defaults.\n";
        else
            std::cout << "[ClientExample] Config loaded from '" << conf_file_path << "'.\n";
    }
    else
    {
        std::cout << "[ClientExample] No config file provided. Using defaults.\n";
    }
    confManager.log_configuration(std::cout);

    // ── 2. Initialise structured logging ────────────────────────────────────
    int result = chronolog::chrono_monitor::initialize(
        confManager.LOG_CONF.LOGTYPE,
        confManager.LOG_CONF.LOGFILE,
        confManager.LOG_CONF.LOGLEVEL,
        confManager.LOG_CONF.LOGNAME,
        confManager.LOG_CONF.LOGFILESIZE,
        confManager.LOG_CONF.LOGFILENUM,
        confManager.LOG_CONF.FLUSHLEVEL);
    if(result == 1) return EXIT_FAILURE;

    // ── 3. Build service configurations ─────────────────────────────────────
    chronolog::ClientPortalServiceConf portalConf;
    portalConf.PROTO_CONF  = confManager.PORTAL_CONF.PROTO_CONF;
    portalConf.IP          = confManager.PORTAL_CONF.IP;
    portalConf.PORT        = confManager.PORTAL_CONF.PORT;
    portalConf.PROVIDER_ID = confManager.PORTAL_CONF.PROVIDER_ID;

    chronolog::ClientQueryServiceConf queryConf;
    queryConf.PROTO_CONF  = confManager.QUERY_CONF.PROTO_CONF;
    queryConf.IP          = confManager.QUERY_CONF.IP;
    queryConf.PORT        = confManager.QUERY_CONF.PORT;
    queryConf.PROVIDER_ID = confManager.QUERY_CONF.PROVIDER_ID;

    // ── 4. Create client and connect ─────────────────────────────────────────
    // Passing both portalConf and queryConf enables WRITER + READER mode,
    // which allows both log_event and ReplayStory to be used.
    chronolog::Client client(portalConf, queryConf);

    int ret = client.Connect();
    std::cout << "[ClientExample] Connect: " << chronolog::to_string_client(ret) << "\n";

    // ── 5. Create a chronicle ────────────────────────────────────────────────
    std::string chronicle_name = "MyChronicle";
    ret = client.CreateChronicle(chronicle_name);
    std::cout << "[ClientExample] CreateChronicle: " << chronolog::to_string_client(ret) << "\n";

    // ── 6. Acquire a story ───────────────────────────────────────────────────
    std::string story_name = "MyStory";
    auto [acquire_ret, story_handle] = client.AcquireStory(chronicle_name, story_name);
    std::cout << "[ClientExample] AcquireStory: " << chronolog::to_string_client(acquire_ret) << "\n";

    // ── 7. Log events ────────────────────────────────────────────────────────
    // log_event returns the event's timestamp once the keeper acknowledged it, or 0.
    story_handle->log_event("Event 1");
    story_handle->log_event("Event 2");
    story_handle->log_event("Event 3");

    // ── 8. Wait for persistence ──────────────────────────────────────────────
    // Wait for the events to become readable. The delay depends on keeper
    // chunk sealing, archive progress, and configuration.
    sleep(120);

    // ── 9. Replay events ─────────────────────────────────────────────────────
    // Use a wide time range to capture all events regardless of exact timing.
    uint64_t start_time = 1;
    uint64_t end_time   = 2000000000000000000ULL;

    std::vector<chronolog::Event> events;
    ret = client.ReplayStory(chronicle_name, story_name, start_time, end_time, events);
    std::cout << "[ClientExample] ReplayStory: " << chronolog::to_string_client(ret) << "\n";

    if(ret == chronolog::CL_SUCCESS)
    {
        std::cout << "[ClientExample] Replayed " << events.size() << " event(s):\n";
        for(const auto& ev : events)
            std::cout << ev.to_string() << "\n";
    }

    // ── 10. Clean up ─────────────────────────────────────────────────────────
    ret = client.ReleaseStory(chronicle_name, story_name);
    std::cout << "[ClientExample] ReleaseStory: " << chronolog::to_string_client(ret) << "\n";

    ret = client.DestroyStory(chronicle_name, story_name);
    std::cout << "[ClientExample] DestroyStory: " << chronolog::to_string_client(ret) << "\n";

    ret = client.DestroyChronicle(chronicle_name);
    std::cout << "[ClientExample] DestroyChronicle: " << chronolog::to_string_client(ret) << "\n";

    ret = client.Disconnect();
    std::cout << "[ClientExample] Disconnect: " << chronolog::to_string_client(ret) << "\n";

    return 0;
}
```

### Key Steps Explained

| Step | What it does |
|------|-------------|
| **Load configuration** | `ClientConfiguration::load_from_file` parses a JSON config file and populates the portal and query service structs. If no file is provided the defaults (`127.0.0.1:5555` / query port `0`, chosen at bind) are used. |
| **Connect** | Opens a session with ChronoVisor over the configured transport (`ofi+tcp` by default). |
| **CreateChronicle** | Registers a top-level namespace. Returns `CL_ERR_CHRONICLE_EXISTS` if one already exists with that name, which is safe to ignore if you just want to ensure it exists. |
| **AcquireStory** | Opens (and creates if necessary) a story within the chronicle. The returned `StoryHandle*` is used for all subsequent writes. |
| **log_event** | Appends an event record to the story and waits for the keeper to acknowledge it, at most the client's `append_ms` (5 s by default); it returns the event's timestamp, or 0 if the keeper did not acknowledge it. The keeper holds the event in a chunk that reaches the archive later. A durable write (`LogEventOptions{Durability::Durable}`) blocks until the keeper has synced the event to its write-ahead log; see [`StoryHandle`](./api.md#storyhandle-class). |
| **sleep(120)** | Gives the keeper and archive time to make the events readable before the replay. |
| **ReplayStory** | Fetches available events in the given time range, from the archive and, for the most recent ones, from keeper memory. Requires the client to have been constructed with a `ClientQueryServiceConf` (READER mode). |
| **ReleaseStory** | Releases the acquisition and invalidates the story handle. |
| **DestroyStory / DestroyChronicle** | Request deletion of the story and chronicle; deletion can stay pending. Both fail with `CL_ERR_ACQUIRED` if another client holds a story being destroyed. |

### Expected Console Output

```text
[ClientExample] No config file provided. Using defaults.
...
[ClientExample] Connect: CL_SUCCESS
[ClientExample] CreateChronicle: CL_SUCCESS
[ClientExample] AcquireStory: CL_SUCCESS
[ClientExample] ReplayStory: CL_SUCCESS
[ClientExample] Replayed 3 event(s):
{Event: 1234567890:42:0:Event 1}
{Event: 1234567891:42:1:Event 2}
{Event: 1234567892:42:2:Event 3}
[ClientExample] ReleaseStory: CL_SUCCESS
[ClientExample] DestroyStory: CL_SUCCESS
[ClientExample] DestroyChronicle: CL_SUCCESS
[ClientExample] Disconnect: CL_SUCCESS
```

Actual timestamps and client IDs will differ on each run.

---

## On-Demand Playback Example (`playback`)

This example demonstrates how to play back the most recent $N$ events directly from ChronoKeeper in-memory buffers using `StoryHandle::playback`. `playback` returns the last $N$ events in keeper memory, with no resume position and no completeness claim. To read every event of a story once, in order, and resume from a saved position, see [Story Tail](./api.md#story-tail).

```cpp
#include <chrono>
#include <iostream>
#include <string>
#include <thread>
#include <vector>

#include <ClientConfiguration.h>
#include <chronolog_client.h>
#include <chrono_monitor.h>

int main(int argc, char** argv)
{
    chronolog::ClientConfiguration confManager;
    // Writer-mode configuration is sufficient; no QueryServiceConf needed
    chronolog::Client client(confManager.PORTAL_CONF);

    if(client.Connect() != chronolog::CL_SUCCESS)
    {
        std::cerr << "Failed to connect to ChronoVisor\n";
        return 1;
    }

    std::string chronicle_name = "PlaybackChronicle";
    std::string story_name = "PlaybackStory";

    client.CreateChronicle(chronicle_name);
    auto [rc, story_handle] = client.AcquireStory(chronicle_name, story_name);
    if(rc != chronolog::CL_SUCCESS || !story_handle)
    {
        std::cerr << "Failed to acquire story\n";
        client.Disconnect();
        return 1;
    }

    // Log 20 events
    for(int i = 0; i < 20; ++i)
    {
        story_handle->log_event("Sensor-reading-" + std::to_string(i));
    }
    std::cout << "Logged 20 events.\n";

    // Keep the story acquired while the keeper partial chunks seal.
    std::this_thread::sleep_for(std::chrono::seconds(40));

    // Playback the last 5 events from keeper memory
    std::vector<chronolog::Event> playback_events;
    int playback_rc = story_handle->playback(5, playback_events);

    if(playback_rc == chronolog::CL_SUCCESS || playback_rc == chronolog::CL_ERR_PARTIAL_RESULT)
    {
        std::cout << chronolog::to_string_client(playback_rc) << ": retrieved "
                  << playback_events.size() << " event(s):\n";
        for(auto const& ev : playback_events)
        {
            std::cout << "  [" << ev.time() << "] " << ev.log_record() << "\n";
        }
    }
    else
    {
        std::cerr << "Playback failed: " << chronolog::to_string_client(playback_rc) << "\n";
    }

    client.ReleaseStory(chronicle_name, story_name);
    client.Disconnect();
    return 0;
}
```


## Filter replay and tail

This example uses the default local portal and a reader on an available port.
For replay and `FindLinksTo`, the example checks the end of the range.
An empty result means no match in the requested range only when the status is
`CL_SUCCESS` and `complete_through` has reached `end`.
A filtered tail can return an empty page before it has caught up. Resume from `info.next`.

```cpp
#include <algorithm>
#include <chrono>
#include <iostream>
#include <stdexcept>
#include <thread>

#include <chronolog_client.h>

int main()
{
    using namespace chronolog;
    Client client(ClientPortalServiceConf{}, ClientQueryServiceConf{});
    auto check = [](int status)
    {
        if(status != CL_SUCCESS)
            throw std::runtime_error(to_string_client(status));
    };

    check(client.Connect());
    std::string const chronicle = "filter-demo";
    std::string const story = "jobs";
    int status = client.CreateChronicle(chronicle);
    if(status != CL_ERR_CHRONICLE_EXISTS)
        check(status);
    auto [acquired, handle] = client.AcquireStory(chronicle, story);
    check(acquired);

    auto write = [&](std::string const& record, EventFields const& fields)
    {
        auto result = handle->append_event(record, fields);
        check(result.status);
        return result;
    };
    auto first = write("Try 32 GB", {"failure", "worker", {{"job", "17"}}, {}});
    EventId original{chronicle, story, first.timestamp, client.client_id(), first.event_index};
    auto middle = write("Job restarted", {"progress", "worker", {{"job", "17"}}, {}});
    auto last = write("Use 64 GB", {"failure", "worker", {{"job", "17"}}, {{"replaces", original}}});
    auto start = std::min({first.timestamp, middle.timestamp, last.timestamp});
    auto end = std::max({first.timestamp, middle.timestamp, last.timestamp}) + 1;

    EventPredicate filter;
    filter.kinds = {"failure"};
    filter.attributes = {{"job", "17"}};
    std::vector<Event> events;
    ReplayInfo replay;
    for(int poll = 0; poll < 60; ++poll)
    {
        status = client.ReplayStory(chronicle, story, start, end, filter, events, replay);
        if(status == CL_SUCCESS && replay.complete_through >= end)
            break;
        if(status != CL_ERR_PARTIAL_RESULT)
            check(status);
        std::this_thread::sleep_for(std::chrono::seconds(1));
    }
    if(status != CL_SUCCESS || replay.complete_through < end)
        throw std::runtime_error("Replay did not cover the example range");
    std::cout << "Replay matches " << events.size() << ", checked through " << replay.complete_through << '\n';

    auto position = TailPosition::FromTime(start);
    for(int poll = 0; position.time < end && poll < 60; ++poll)
    {
        TailInfo info;
        check(client.TailStory(chronicle, story, position, 64, filter, events, info));
        for(auto const& event: events)
            if(event.time() < end)
                std::cout << event.log_record() << '\n';
        bool stalled = info.next == position;
        position = info.next; // Advance even when the page is empty.
        if(stalled)
            std::this_thread::sleep_for(std::chrono::seconds(1));
    }
    if(position.time < end)
        throw std::runtime_error("Tail stalled before the end of the example range");

    std::vector<FoundLink> links;
    status = client.FindLinksTo(chronicle, story, {original}, "replaces", start, end, links, replay);
    if(status != CL_ERR_PARTIAL_RESULT)
        check(status);
    for(auto const& link: links) std::cout << "Replacement at " << link.source.time << '\n';
    std::cout << "Links checked through " << replay.complete_through << '\n';
    if(status == CL_SUCCESS && replay.complete_through >= end && links.empty())
        std::cout << "No replacement in the range\n";
    if(status != CL_SUCCESS || replay.complete_through < end)
        std::cout << "Replacement lookup did not cover the full range\n";

    check(client.ReleaseStory(chronicle, story));
    check(client.Disconnect());
}
```
