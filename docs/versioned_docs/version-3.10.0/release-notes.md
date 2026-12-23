---
title: "Release notes"
---

# ChronoLog 3.10.0

## Replay reads open keeper chunks

With `live_tail_read` enabled on a keeper, C++ `ReplayStory` and Python
`ReplayStory` and `ReplayStoryInfo` can return events from its open chunks.
An acknowledged event can take up to about 1 s to reach an open chunk at the
keeper's next collection pass. Replay can then read the event before the chunk seals.
Open events leave `complete_through` unchanged. `TailStory` continues to read
sealed chunks. See [ReplayInfo](client/cpp/api.md#replayinfo) and
[Story Tail](client/cpp/api.md#story-tail).

## Python client calls release the GIL

Other Python threads can run while blocking client calls wait.
`Event.log_record_bytes()` returns the raw payload, including embedded NULs
and invalid UTF-8. An acquired `StoryHandle` keeps its `Client` alive. Calls
through a handle ended by `ReleaseStory` or `Disconnect` raise
`StoryReleasedError`. A native release or disconnect with an uncertain outcome
can also end handles. `DestroyStory` leaves their lifetime to `ReleaseStory`
and `Disconnect`.

A handle lock timeout returns `CL_ERR_DEADLINE_EXCEEDED`. The one-argument
`log_event` returns 0 and `append_event` returns an `AppendResult` with outcome
`NotSubmitted` and status `CL_ERR_DEADLINE_EXCEEDED`. `AcquireStory`,
`ReleaseStory`, `DestroyStory` and `Disconnect` can also return
`CL_ERR_DEADLINE_EXCEEDED` while waiting for the lock. See
[Python StoryHandle](client/python/api.md#storyhandle-class).

## Reader query ports can be chosen at bind time

Reader clients use port `0` for `ClientQueryService` by default. The operating system chooses an
available port when the client binds, and the client advertises that bound port for replay and tail
responses. A fixed port still works. This allows several reader processes to run on one host without
choosing a different port for each. Writer mode is unchanged.

If the query service cannot bind or start, `Connect()`, `ReplayStory` and `TailStory` return
`CL_ERR_QUERY_SERVICE_UNAVAILABLE` (`-32`) instead of crashing or returning an unrelated error. The
log names the requested address and the failing Margo call.

Readers use an ephemeral port by default. Sites with a firewall can configure a fixed port or open
the ephemeral range defined on Linux by `net.ipv4.ip_local_port_range` (`sysctl
net.ipv4.ip_local_port_range`). A third concurrent replay or tail can return `CL_ERR_RPC_CAPACITY`
(`-24`); retry after a short delay. The query was not run, and nothing is written to the output.

See [`ClientQueryService`](user-guide/configuration/client-configuration.md#clientqueryservice) and
[Client Error Codes](client/cpp/error-codes.md#client-error-codes).

## Upgrade

Upgrade the visor, keepers, graphers, players and clients together, and install the Python client
built with them. `CLIENT_PROTOCOL_VERSION` stays 7.

3.10.0 changes the default reader query port and adds `CL_ERR_QUERY_SERVICE_UNAVAILABLE` (`-32`). A
client configuration that still sets `service_base_port` to `5557` keeps using that port. A client
that loads the shipped default, or that omits the port, now binds an ephemeral port. If a firewall
sits between readers and ChronoPlayer, either open the ephemeral range or set a fixed query port and
allow it. Client code that treated a failed reader `Connect` as `CL_ERR_UNKNOWN` now sees `-32` when
the query service cannot bind or start.

The internal `story_range_fetch` request between ChronoPlayer and ChronoKeeper now carries
`include_open`, so a player and its keepers must run the same version. To enable live replay, set
`live_tail_read` on the keepers, or start a local deployment with `deploy_local.sh --live-tail`
(`LIVE_TAIL=1` also works). The template defaults to off. In Python, acquire the story again before
using it through a handle ended by `ReleaseStory` or `Disconnect`.
