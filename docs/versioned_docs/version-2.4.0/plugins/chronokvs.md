---
sidebar_position: 2
title: "ChronoKVS"
---

# ChronoKVS

ChronoKVS turns ChronoLog into a **multi-version key-value store (MV-KVS)**. It allows storing, retrieving, and auditing key-value pairs with full version history, enabling temporal queries and state reconstruction at any point in time.

### Initialization

```cpp
chronokvs::ChronoKVS();
```

The default constructor uses the adapter’s local ChronoLog connection settings.

### API

```cpp
std::uint64_t put(const std::string& key, const std::string& value);
```

Stores a key-value pair and returns the timestamp assigned to it.

```cpp
std::string get(const std::string& key, uint64_t timestamp);
```

Retrieves the value of a key at the given timestamp. Returns an empty string if no event exists at that exact timestamp.

```cpp
std::vector<EventData> get_history(const std::string& key);
```

Returns the available archived values for a key.
