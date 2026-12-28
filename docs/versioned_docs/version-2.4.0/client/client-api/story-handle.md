---
sidebar_position: 2
title: "StoryHandle Class"
---

# StoryHandle Class

The class used to manage all Story-specific data access ChronoLog APIs such as recording.

```cpp
uint64_t StoryHandle::log_event(std::string const &event_record)
```

- Record Events to ChronoLog
- Returns the event timestamp when the Keeper acknowledges the write, or zero on failure.
- Replay is done through `Client::ReplayStory`.
