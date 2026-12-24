---
sidebar_position: 1
title: "Client Class"
---

# Client Class

The class used to manage the metadata interaction with ChronoLog through the ChronoLog Client Library.

```cpp
Client::Client(chronolog::ClientPortalServiceConf const &portal_conf)
Client::Client(chronolog::ClientPortalServiceConf const &portal_conf,
               chronolog::ClientQueryServiceConf const &query_conf)
```

- The portal configuration identifies the ChronoVisor endpoint. `Connect()` opens the session. Supply a local query service configuration to receive replay results.

```cpp
int Client::Connect()
```

- Connect to a ChronoLog deployment
- Return `CL_SUCCESS` on success, error code otherwise

```cpp
int Client::Disconnect()
```

- Disconnect from a ChronoLog deployment
- Return `CL_SUCCESS` on success, error code otherwise
- If the client still holds acquired Stories, `CL_ERR_ACQUIRED` is returned and the client stays connected

```cpp
int Client::CreateChronicle(std::string const &chronicle_name, std::map <std::string, std::string> const &attrs, int &flags)
```

- Create a Chronicle named `chronicle_name`
- Return `CL_SUCCESS` on success, error code otherwise
- The server accepts and logs `attrs`. The Chronicle is created with its default attributes.
- Pass a flags argument. This release defines no creation flags.
- If there is no existing Chronicle with the same name, Chronicle `chronicle_name` will be created. Otherwise, an error code `CL_ERR_CHRONICLE_EXISTS` will be returned

```cpp
int Client::DestroyChronicle(std::string const &chronicle_name)
```

- Destroy the Chronicle named `chronicle_name`
- Return `CL_SUCCESS` on success, error code otherwise
- If the Chronicle has no Story being acquired, it will be destroyed. Otherwise, an error code `CL_ERR_ACQUIRED` will be returned

```cpp
std::pair <int, StoryHandle*> Client::AcquireStory(std::string const &chronicle_name, std::string const &story_name, const std::map <std::string, std::string> &attrs, int &flags)
```

- Acquire the Story with the name story_name under the Chronicle named chronicle_name to get ready for data access
- A `pair<int, StoryHandle *>` will be returned on success. The first variable is the return value which should be `CL_SUCCESS` on success. The second one is a pointer to a StoryHandle object which manages access to the acquired Story.
- A missing Chronicle returns `CL_ERR_NOT_EXIST`. Within an existing Chronicle, acquisition creates the Story if needed.

```cpp
int Client::ReleaseStory(std::string const &chronicle_name, std::string const &story_name)
```

- Release the Story with the name `story_name` under the Chronicle named `chronicle_name`
- Return `CL_SUCCESS` on success, error code otherwise

```cpp
int Client::DestroyStory(std::string const &chronicle_name, std::string const &story_name)
```

- Destroy the Story with the name of `story_name` under the Chronicle named `chronicle_name`
- Return `CL_SUCCESS` on success, error code otherwise
- If the Story is being acquired, an error code `CL_ERR_ACQUIRED` will be returned

```cpp
int Client::ReplayStory(std::string const &chronicle, std::string const &story,
                         uint64_t start, uint64_t end,
                         std::vector<chronolog::Event> &events)
```

Replay reads archived events over `[start, end)` in reader mode. Keep the Story acquired during the replay. A write-only client returns `CL_ERR_NOT_READER_MODE`, and a Story that is not acquired returns `CL_ERR_NOT_ACQUIRED`. If the Player acknowledges the request but the event response misses the query deadline, the client returns `CL_ERR_QUERY_TIMED_OUT` (-12).
