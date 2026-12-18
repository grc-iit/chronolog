---
title: "Release notes"
---

# ChronoLog 3.9.0

## A busy player refuses a replay or a tail at once

A ChronoPlayer runs at most two queries at a time, for all its clients. It now answers a query it
cannot take, and `ReplayStory` and `TailStory` return `CL_ERR_RPC_CAPACITY` (-24) at once. The query
was not run: nothing is written to the output, a tail's position does not move, and you can retry
after a short delay. A player that is closing also answers, and the call returns
`CL_ERR_NO_PLAYERS`. In 3.8.0, the player did not answer such a query, and the call returned
`CL_ERR_QUERY_TIMED_OUT` after `replay_ms` (180 s by default). The Python `ReplayStory`,
`ReplayStoryInfo` and `TailStory` return the same codes.

`CLIENT_PROTOCOL_VERSION` stays 7. A 3.8.0 client takes any answer other than its query id as a
failed submission, so with a 3.9.0 player its `ReplayStory` and `TailStory` return
`CL_ERR_NO_PLAYERS` when it sees the refusal, in both cases. A 3.8.0 client whose wait for the
submission ends before it sees the answer ignores the refusal, and the call returns
`CL_ERR_QUERY_TIMED_OUT` after `replay_ms`; a 3.9.0 client keeps watching for the answer after that
wait ends. A 3.9.0 client with a 3.8.0 player still waits out `replay_ms`.

See [Event Replay](client/cpp/api.md#event-replay) and
[Deadline and capacity codes](client/cpp/error-codes.md#deadline-and-capacity-codes).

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
(`-24`); see [the busy player note](#a-busy-player-refuses-a-replay-or-a-tail-at-once) for the
retry behavior.

See [`ClientQueryService`](user-guide/configuration/client-configuration.md#clientqueryservice) and
[Client Error Codes](client/cpp/error-codes.md#client-error-codes).
