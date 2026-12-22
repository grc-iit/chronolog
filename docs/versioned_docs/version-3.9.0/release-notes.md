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

## ChronoPlayer frees query slots after failed replies and dead readers

A ChronoPlayer runs at most two replay or tail queries at a time. In 3.8.0, it kept one of those
slots for the rest of its life when a reader was killed during a query, when a reader answered with
0 bytes because its session did not match or its pull failed, or when a query ended after its
acknowledgement without a reply: its archive read outlasted the query deadline, preparing the reply
failed, the acknowledgement succeeded but the reply could not be dispatched, or sending the
acknowledgement failed. A killed reader's reply that never completed likewise kept one of the two
response-source permits. Once either pool was used up, by two query slots or by two source permits,
the player turned away every later replay and tail until it was restarted, and
`deploy_local.sh --stop` waited out its 330 s budget and exited 27.

A query that ends after its acknowledgement without a reply send now frees its slot and permits, as
does a query whose acknowledgement fails. A reader that answers, even with 0 bytes, frees them once
Mercury completes that reply. A reply to a reader that is gone holds one response-source permit
until it ends. A reply to a killed reader's closed port typically fails after about 10 s with the
default `NA_OFI_OP_RETRY_TIMEOUT`. If the reply is still pending at its deadline, the player asks
Mercury to cancel it. That deadline is the replay time left plus `transfer_ms` and `attempt_ms`
(215 s with the template), or at most 35 s with the template after the reply sees the player
stopping.

When a reply ends without an answer, the player cannot tell whether the reader can still read the
reply's memory, so it tries to keep that memory until it shuts down. If that succeeds, it frees
the slot and permit at once and logs one message with the query id:

```text
[QueryResponseTransferAgent] query <id> bulk send ended without a response; retaining exposed source ... until shutdown
```

The player logs a warning for each parked reply and raises it to an error when the hold exceeds 64
replies or 64 MiB. Restart the player to reclaim that memory. If the player cannot allocate a record
to park the reply, the slot and permit stay taken for the life of the player, as in 3.8.0, and
`deploy_local.sh --stop` can still exit 27.

While one dead reader's reply is pending, other queries still run. While two hold both
response-source permits, the player refuses every replay and tail. A 3.9.0 client that receives the
refusal gets `CL_ERR_RPC_CAPACITY`, or `CL_ERR_NO_PLAYERS` if the player is closing. A client that
never receives the refusal gets `CL_ERR_QUERY_TIMED_OUT`. With the `tcp` and `sockets` providers, a
reader that is stopped, not killed, with a full socket buffer can keep a send the provider already
accepted pending past its deadline. Keepers' chunk sends to the grapher are unchanged. See
[Network and RPC](user-guide/configuration/network-and-rpc.md) for the exact limits.

## A replay or tail that times out on the archive no longer stays in the player's memory

When a replay's or tail's archive read outlasted the query deadline, ChronoPlayer gave up on the
query but kept its reply for the rest of its life: up to 262,144 hot events per keeper, plus any
archive events the late read added. A slow or large archive read, a slow NFS mount or a busy player
left one such reply per timed-out query. The player now drops the reply when its worker next sees
the deadline passed. An archive read that completes first may still update the old reply, which is
then discarded. A read that completes after the drop changes nothing, even when a newer query of
the same reader has taken the reply's place. The caller still gets `CL_ERR_QUERY_TIMED_OUT`, and
no events are published and no tail position moves.

## Upgrade

3.9.0 changes ChronoPlayer, the client library and the RPC code they share. `CLIENT_PROTOCOL_VERSION`
stays 7, and the public C++ headers and the Python API do not change. No stored format changes:
3.9.0 opens the visor catalog, the keeper WAL and the archive that 3.8.0 wrote as they are. A 3.8.0
client still connects to 3.9.0 services, but reports a refused query as described in the first
section. Upgrade the visor, keepers, graphers, players and clients together, and install the Python
client built with them.
