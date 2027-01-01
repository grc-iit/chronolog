---
sidebar_position: 4
title: "Examples"
---

# Python Client Examples

## Writer Client

This example demonstrates the basic writer lifecycle: connecting to ChronoVisor, creating a chronicle, acquiring a story, logging events, and cleaning up.

```python
import py_chronolog_client

print("Basic test for py_chronolog_client")

# Create ClientPortalServiceConf with connection credentials
client_conf = py_chronolog_client.ClientPortalServiceConf("ofi+tcp", "127.0.0.1", 5555, 55)

# Instantiate a write-only Client
client = py_chronolog_client.Client(client_conf)

# Connect to ChronoVisor
return_code = client.Connect()
print("\nclient.Connect() returned:", return_code)

# Create a chronicle
return_code = client.CreateChronicle("py_chronicle")
print("\nclient.CreateChronicle() returned:", return_code)

# Acquire a story within the chronicle
return_tuple = client.AcquireStory("py_chronicle", "my_story")
print("\nclient.AcquireStory() returned:", return_tuple)

if return_tuple[0] == 0:
    print("\nAcquired story 'my_story' in chronicle 'py_chronicle'")

    # Log events through the StoryHandle
    story_handle = return_tuple[1]
    story_handle.log_event("py_event_1")
    story_handle.log_event("py_event_2")
    story_handle.log_event("py_event_3")
    story_handle.log_event("py_event_4")
    print("\nLogged 4 events to 'my_story'")

# Release the story
return_code = client.ReleaseStory("py_chronicle", "my_story")
print("\nclient.ReleaseStory() returned:", return_code)

# Disconnect from ChronoVisor
return_code = client.Disconnect()
print("\nclient.Disconnect() returned:", return_code)
```

### Key Steps Explained

| Step | What it does |
|------|-------------|
| **Connect** | Opens a session with ChronoVisor over the configured transport. |
| **CreateChronicle** | Registers a top-level namespace. Returns `-6` (`CL_ERR_CHRONICLE_EXISTS`) if one already exists with that name, which is safe to ignore when you just want to ensure it exists. |
| **AcquireStory** | Opens (and creates if necessary) a story. Returns a `tuple` — check `[0]` for the return code and use `[1]` as the `StoryHandle`. |
| **log_event** | Appends an event record and waits for the keeper to acknowledge it, at most the client's `append_ms` (5 s by default). Returns the event's timestamp, or 0 if the keeper did not acknowledge it. |
| **ReleaseStory** | Releases the acquisition and invalidates the story handle. |

---

## Reader Client

This example demonstrates WRITER + READER mode by replaying events written by another example using `ReplayStory`. It is adapted from `reader_client.py` in the source tree; this snippet uses port `0` to request an available port, while that script defaults to `5557`.

```python
import py_chronolog_client

print("Basic test for py_chronolog_client reader")

# Configure both the portal service (writes) and the query service (reads)
client_conf = py_chronolog_client.ClientPortalServiceConf("ofi+tcp", "127.0.0.1", 5555, 55)
query_conf  = py_chronolog_client.ClientQueryServiceConf("ofi+tcp", "127.0.0.1", 0, 57)

# Passing both configs enables WRITER + READER mode
client = py_chronolog_client.Client(client_conf, query_conf)

return_code = client.Connect()
print("\nclient.Connect() returned:", return_code)

# Acquire the story to read from (use a story that already has events to replay)
return_tuple = client.AcquireStory("py_chronicle", "my_story")
print("\nclient.AcquireStory() returned:", return_tuple)

# Create an EventList to hold the replayed events
event_series = py_chronolog_client.EventList()

# Replay events within the half-open range [start, end) (uint64_t nanosecond timestamps)
start_time = 1
end_time   = 2000000000000000000
return_code = client.ReplayStory("py_chronicle", "my_story", start_time, end_time, event_series)

print("\nclient.ReplayStory() returned:", return_code)
print("Replayed", len(event_series), "event(s)")

if len(event_series) > 0:
    for event in event_series:
        print("event:", event.time(), event.client_id(), event.index(), event.log_record())

# Release the story
return_code = client.ReleaseStory("py_chronicle", "my_story")
print("\nclient.ReleaseStory() returned:", return_code)

# Disconnect
return_code = client.Disconnect()
print("\nclient.Disconnect() returned:", return_code)
```

### Key Steps Explained

| Step | What it does |
|------|-------------|
| **`ClientQueryServiceConf`** | Required for reader mode. The address and port the client listens on for ChronoPlayer's replay and tail responses (default port `0`, chosen at bind). |
| **`Client(client_conf, query_conf)`** | Passing both configs enables WRITER + READER mode and unlocks `ReplayStory`. |
| **`EventList()`** | An empty container that `ReplayStory` populates. Supports `len()` and iteration. |
| **`ReplayStory`** | Fetches available events whose timestamps fall in the half-open range `[start, end)`, from the archive and, for the most recent ones, from keeper memory. Returns `-11` if the client is not in READER mode. |
| **`event.time()`** | The `uint64_t` timestamp assigned when the event was logged. |
| **`event.log_record()`** | The string payload that was passed to `log_event`. |

:::note
Events logged by `log_event` are held by the keepers in chunks that reach the archive later. By default, a replay reads the newest ones from keeper memory after their chunks seal.
With keeper `live_tail_read` enabled, replay can read open chunks.
Replay can miss an acknowledged event for up to about 1 s until the keeper's
next collection pass puts it in the open chunk, where replay can read it before
the chunk seals. Open events do not advance `complete_through`.
:::

### Expected Console Output

```text
client.Connect() returned: 0
client.AcquireStory() returned: (0, <py_chronolog_client.StoryHandle object>)
client.ReplayStory() returned: 0
Replayed 3 event(s):
event: 1750968100000000001 42 0 py_event_1
event: 1750968100000000002 42 1 py_event_2
event: 1750968100000000003 42 2 py_event_3
client.ReleaseStory() returned: 0
client.Disconnect() returned: 0
```

Actual timestamps and client IDs will differ on each run.

---

## Replay with coverage (`ReplayStoryInfo`)

`replay_info_client.py` reads one range and prints how far the reply is complete. It takes `--config` or the `--visor-*` flags, as `tail_reader_client.py` does. It also takes `--query-ip`, `--query-port` and `--query-provider`, which `tail_reader_client.py` does not have, plus `--chronicle`, `--story`, `--start` and `--end`. The defaults are a local visor, chronicle `py_chronicle`, story `my_story`, start `1` and a large end.

```python
status, event_series, complete_through, holding_back = reader_client.ReplayStoryInfo(
    args.chronicle, args.story, args.start, args.end
)

print("complete_through:", complete_through)
for keeper, reason in holding_back:
    print("  keeper:", repr(keeper), "reason:", reason)
```

| Step | What it does |
|------|-------------|
| **`ReplayStoryInfo`** | Returns `(status, EventList, complete_through, holding_back)`. `status` matches `ReplayStory` for the same reply. |
| **`complete_through`** | The time below which the reply holds every matching event of the range that will ever be readable, clamped to `end`. `0` means the player claims nothing. See [Limits of a range read](../../user-guide/architecture/chronoplayer.md#limits-of-a-range-read). |
| **`holding_back`** | A list of `(keeper, HoldingBackReason)`. `keeper` is empty for the archive and for no roster. |

---

## Playback Client (`playback`)

This example reads the last events of a story (`StoryHandle.playback`) directly from ChronoKeeper in-memory buffers. It is adapted from `tail_reader_client.py` in the repository. `playback` returns the last `n` events in keeper memory, with no resume position and no completeness claim. To read every event once, in order, and resume after a restart, use the [Gap-free Tail Reader](#gap-free-tail-reader-storytail).

```python
import time
import py_chronolog_client

print("Basic test for py_chronolog_client playback")

# Create ClientPortalServiceConf (writer mode is sufficient for playback)
client_conf = py_chronolog_client.ClientPortalServiceConf("ofi+tcp", "127.0.0.1", 5555, 55)

client = py_chronolog_client.Client(client_conf)
return_code = client.Connect()
print("\nclient.Connect() returned:", return_code)

client.CreateChronicle("py_chronicle")
return_tuple = client.AcquireStory("py_chronicle", "tail_story")
print("\nclient.AcquireStory() returned:", return_tuple)

if return_tuple[0] == 0:
    story_handle = return_tuple[1]

    # Log 30 events
    event_count = 30
    print(f"\nLogging {event_count} events for tail_story...")
    for i in range(event_count):
        story_handle.log_event(f"py_tail_event.{i}")

    # Keep the story acquired while the keeper partial chunks seal.
    time.sleep(40)

    # Play back the most recent 10 events directly from keeper memory
    events = py_chronolog_client.EventList()
    return_code = story_handle.playback(10, events)
    print(f"\nstory_handle.playback(10, events) returned: {return_code}")
    print(f"Playback returned {len(events)} event(s):")
    for i, event in enumerate(events):
        print(f"    [{i}] time={event.time()} : {event.log_record()}")

    # Asking for more than is available returns everything currently in the tail
    all_events = py_chronolog_client.EventList()
    return_code = story_handle.playback(1000, all_events)
    print(f"\nstory_handle.playback(1000, events) returned {len(all_events)} event(s)")

client.ReleaseStory("py_chronicle", "tail_story")
client.Disconnect()
```

---

## Gap-free Tail Reader (`StoryTail`)

`tail_gapfree_reader.py` in the repository reads one story with `StoryTail`, prints each event, and
keeps the resume position in a JSON file (`time`, `has_id`, `client_id`, `index`). A missing file
starts at `TailPosition.FromStart()`. A second run with the same file continues where the first one
stopped.

```bash
python3 tail_gapfree_reader.py --config "$CLIENT_CONF" \
    --chronicle py_chronicle --story my_story \
    --position-file tail.pos --seconds 60
```

Give `--events`, `--seconds`, or both; the run stops at the first limit reached. `--max-events`
(4096) is the events per call, `--poll-interval` (1000 ms) the wait after a call with no events,
and `--max-wait` (5000 ms) how long one `StoryTail.next` may keep polling. Both limits are checked
between batches, so one call can still run up to the replay budget. `--events` is a threshold, not
a cap: the script prints every event of a batch and then saves the batch's `next`, which can be
later than the last event printed. With `--events 1` and ten events in the first batch, the last
at time 110, and a delivery bound of `FromTime(120)`, it prints all ten and saves `FromTime(120)`.

With `--expect-manifest FILE`, give one `<time> <payload>` line per event the writer stored.
After printing at least as many events as the file lists, the reader makes one more `next()`
call. It exits with status 1 if that call returns an event or an error, if the printed
`(time, payload)` pairs differ from the file's ordered list, or if the `(time, client_id, index)`
identities do not strictly increase. The reader prints the reason to stderr. It reports the
status of a failed `next()` call, a repeated identity, the first out-of-order identity pair,
the counts of missing, repeated and unexpected events, or `read once but not in the order written`.

`$CLIENT_CONF` is the path of a client configuration JSON file. The core of the reader is the short
script below. It runs from the examples directory, so it can import the helpers `load_position`,
`save_position` and `record_text` from `tail_gapfree_reader.py`, and it connects to the visor at the script's default address and starts a local
query service for the player's replies. It reads until a call fails or it is interrupted. This
snippet uses query port `0`; `tail_gapfree_reader.py` defaults to `5557`.

```python
import sys

import py_chronolog_client
from tail_gapfree_reader import load_position, record_text, save_position

CL_ERR_RPC_CAPACITY = -24  # no free RPC slot; the binding does not export the constant

path = "tail.pos"
chronicle, story = "py_chronicle", "my_story"
portal = py_chronolog_client.ClientPortalServiceConf("ofi+tcp", "127.0.0.1", 5555, 55)
query = py_chronolog_client.ClientQueryServiceConf("ofi+tcp", "127.0.0.1", 0, 57)
client = py_chronolog_client.Client(portal, query)  # reader mode
if client.Connect() != 0:
    sys.exit("Connect failed")
status, handle = client.AcquireStory(chronicle, story)
if status != 0:
    client.Disconnect()
    sys.exit(f"AcquireStory returned {status}")
try:
    position = load_position(path, py_chronolog_client)
    tail = py_chronolog_client.StoryTail(client, chronicle, story, position,
                                         max_events=4096, poll_interval_ms=1000)
    while True:
        status, events = tail.next(5000)
        if status == CL_ERR_RPC_CAPACITY:  # transient; position() keeps any earlier advance
            continue
        if status != 0:
            save_position(path, tail.position())
            print("StoryTail.next returned", status, file=sys.stderr)
            break
        for event in events:
            print(event.time(), event.client_id(), event.index(), record_text(event))
            sys.stdout.flush()
        save_position(path, tail.position())
finally:
    client.ReleaseStory(chronicle, story)
    client.Disconnect()
```

The full script adds the command-line options, reads the addresses from `--config`, pauses after an
empty return or a capacity error so a short `--max-wait` does not spin, and exits without saving on a broken stdout
pipe.

- **Print, flush, then save.** Each event is printed and flushed before the position file is
  replaced. A kill between the flush and the save repeats at most the last batch on the next run,
  and never skips one. A broken stdout pipe exits without saving, so the next run repeats that batch
  too.
- **Atomic position file.** `save_position` writes a new temporary file in the same directory,
  flushes and fsyncs it, and renames it over the old file.
- **Records that are not UTF-8.** `log_record()` raises `UnicodeDecodeError` for such a record. The
  reader prints it with the bad bytes escaped (`backslashreplace`) and moves on.
- **Acquire.** The reader acquires the story before it tails it, and releases it at exit.
  `AcquireStory` creates a missing story, so a misspelled `--story` gives an empty tail, not an
  error.

| API | Purpose |
|---|---|
| **`TailPosition`** | A resume position: `FromStart()`, `FromTime(t)`, `After(event)`, or its four fields set from a saved file. |
| **`StoryTail`** | Polls `Client.TailStory` and keeps the position. `next(max_wait_ms)` returns `(status, EventList)`; `position()` is the position to save. |

See [Story Tail](./api.md#story-tail) for the API.

## Filter replay and tail

Run this against a local deployment with the default portal settings. The example uses
`ReplayStoryInfo` to get the coverage time.
An empty result means no match in the requested range only when the status is
`0` (`CL_SUCCESS`) and `complete_through` has reached `end`.
The same check applies to `FindLinksTo`. A filtered tail can return an empty page before it has
caught up. Resume from `info.next`.

```python
import time

import py_chronolog_client as cl


def check(status, allowed=(0,)):
    if status not in allowed:
        raise RuntimeError(f"ChronoLog returned {status}")


def main():
    portal = cl.ClientPortalServiceConf("ofi+tcp", "127.0.0.1", 5555, 55)
    query = cl.ClientQueryServiceConf("ofi+tcp", "127.0.0.1", 0, 57)
    client = cl.Client(portal, query)
    chronicle, story = "filter-demo", "jobs"
    check(client.Connect())
    try:
        check(client.CreateChronicle(chronicle), (0, -6))  # Allow an existing chronicle.
        status, handle = client.AcquireStory(chronicle, story)
        check(status)

        def write(record, kind, links=None):
            result = handle.append_event(
                record, kind=kind, actor="worker", attributes={"job": "17"}, links=links
            )
            check(result.status)
            return result

        first = write("Try 32 GB", "failure")
        original = cl.EventId(chronicle, story, first.timestamp, client.client_id(), first.event_index)
        middle = write("Job restarted", "progress")
        last = write("Use 64 GB", "failure", [cl.EventLink("replaces", original)])
        times = (first.timestamp, middle.timestamp, last.timestamp)
        start, end = min(times), max(times) + 1
        predicate = {"kinds": ["failure"], "attributes": {"job": "17"}}

        for _ in range(60):
            status, events, through, _ = client.ReplayStoryInfo(chronicle, story, start, end, predicate=predicate)
            check(status, (0, -18))
            if status == 0 and through >= end:
                break
            time.sleep(1)
        else:
            raise RuntimeError("Replay did not cover the example range")
        print(f"Replay matches {len(events)}, checked through {through}")

        position = cl.TailPosition.FromTime(start)
        for _ in range(60):
            status, events, info = client.TailStory(chronicle, story, position, 64, predicate=predicate)
            check(status)
            for event in events:
                if event.time() < end:
                    print(event.log_record())
            stalled = info.next == position
            position = info.next  # Advance even when the page is empty.
            if position.time >= end:
                break
            if stalled:
                time.sleep(1)
        else:
            raise RuntimeError("Tail stalled before the end of the example range")

        status, links, through, _ = client.FindLinksTo(chronicle, story, [original], "replaces", start, end)
        check(status, (0, -18))
        for link in links:
            print(f"Replacement at {link.source.time}")
        print(f"Links checked through {through}")
        if status == 0 and through >= end and not links:
            print("No replacement in the range")
        if status != 0 or through < end:
            print("Replacement lookup did not cover the full range")
        check(client.ReleaseStory(chronicle, story))
    finally:
        check(client.Disconnect())


if __name__ == "__main__":
    main()
```
