---
sidebar_position: 4
title: "Network & RPC"
---

# Network & RPC Configuration

ChronoLog includes built-in scripts installed under `tools/` under the installation directory to help deploy ChronoLog in both local and distributed setups. The remaining sections on this page describe manual network and RPC configuration.

ChronoLog uses [Thallium](https://mochi.readthedocs.io/en/latest/thallium.html) (a Mochi RPC framework built on Mercury) for all inter-component communication. Every service endpoint in the configuration follows the same `rpc` block structure.

## RPC Block Structure

Each service in `default_conf.json` contains an `rpc` sub-block:

```json
"SomeService": {
  "rpc": {
    "protocol_conf": "ofi+tcp",
    "service_ip": "127.0.0.1",
    "service_base_port": 5555,
    "service_provider_id": 55
  }
}
```

| Field | Description |
|---|---|
| `protocol_conf` | Thallium/Mercury transport string. Controls the network layer used for RPC. |
| `service_ip` | IP address this service binds to (servers) or connects to (clients). |
| `service_base_port` | TCP/UDP port number for the service. |
| `service_provider_id` | Thallium provider ID, used to multiplex multiple services on the same address. Must be unique per address. |

## Protocol Options

The transport is set via `protocol_conf`. ChronoLog passes the string to Mercury as the address prefix (`<protocol_conf>://<service_ip>:<service_base_port>`), so any transport that the installed Mercury and libfabric support can be named. These are the ones ChronoLog is run with:

| `protocol_conf` value | Use case |
|---|---|
| `"ofi+tcp"` | TCP through libfabric's tcp provider. Works everywhere, no special hardware required. The template's value since 3.6.0, and what CI uses. |
| `"ofi+sockets"` | TCP through libfabric's sockets provider, the template's value up to 3.5.0. It still works and the tests run on it, but libfabric deprecates this provider, and on it a reply that arrives after its call's deadline keeps the receiving process's progress thread at 100% CPU for the rest of its life. Prefer `ofi+tcp`. |
| `"ofi+verbs"` | RDMA through libfabric's verbs provider, on InfiniBand or RoCE NICs. |

:::note
Each service has its own `protocol_conf`. A service and every component that connects to it must use the same value. The template uses `ofi+tcp` everywhere; running different transports on different services is not covered by CI.
:::

### Choosing the interface for `ofi+tcp`

libfabric's tcp provider binds the network interface named by the `FI_TCP_IFACE` environment variable, or one it picks itself when the variable is unset. Its own pick is not always the interface that carries the configured `service_ip`:

- **One host, every `service_ip` is `127.0.0.1`:** set `FI_TCP_IFACE=lo` for the daemons, the deploy scripts' stop controller and the clients. `deploy_local.sh` exports it for the processes it starts when the conf uses `ofi+tcp`, every `service_ip` is loopback and the variable is not already set. Without it, a reply can be sent from another interface and time out; in testing this made a stop wait its whole budget.
- **Several hosts or containers:** set it to the interface that carries the configured addresses, for example `FI_TCP_IFACE=eth0` in the distributed CI containers. Never carry `lo` into a distributed deployment.

### Ports for service RPC replies

ChronoVisor sends admin requests from an ephemeral port. Keepers, graphers and
players use their own ephemeral sending ports for registry requests. In
multi-node deployments, permit peers to open TCP connections back to these
ports in both directions between the visor and the daemons. Keep the published
service ports open as well. If you set `FI_TCP_PORT_LOW_RANGE` and
`FI_TCP_PORT_HIGH_RANGE` to constrain libfabric's ephemeral ports, open that
range between those hosts and keep the range clear of fixed service ports.

With `ofi+tcp`, the service programs set `NA_OFI_OP_RETRY_TIMEOUT=10000`
(milliseconds) and `FI_TCP_MAX_SAVED=1024` when the variables are unset.
Set them in the service environment to override the defaults. Mercury gives up
on retryable posts after the first limit. This affects keeper chunk transfers and posted player query replies. The retry limit applies only while Mercury
retries a post the provider has not accepted. A player reply to a closed port
typically hits it after about 10 s with the default. The second limit bounds
unmatched messages saved per peer. Services log warnings as timed-out calls
to a peer approach that limit. If late replies fill it, restart the process
that sent the requests.

The player posts the bulk reply and the accepted query acknowledgement
without a Margo timer. The runtime waiter still gives up by the attempt
deadline. The posted bulk forward's deadline is the replay time left plus
the player's `transfer_ms` for the reader's pull and the player's
`attempt_ms` for its timed answer. With the shipped defaults, that is
up to 180 s + 30 s + 5 s from query start. Raising `replay_ms` lengthens
this wait. The deadline applies even when delivery is unconfirmed. The
reader uses its own timeout settings for pulling and answering. A reader
configured with longer budgets, or running a callback past the replay
deadline, can finish after the player has requested cancellation. The
reader still uses its own query deadline to decide whether to publish the
result.

When a posted call observes that the player is closing, it uses the earlier
of its existing deadline and the time it observed closing plus the player's
`transfer_ms` and `attempt_ms` (35 s with the defaults). The accepted
acknowledgement keeps its earlier attempt deadline. The local and cluster
stop scripts share one budget of `shutdown_confirm_timeout_secs + 180`
seconds (330 s by default) across visor and player quiescence and all
service stops. Player query quiescence comes before the controller signals
the keepers. For replies already posted, that leaves about 295 s before
native completion and other stop overhead, including the keepers' 150 s
confirmation wait. A query still waiting on an archive read when stop starts
can use its remaining replay time before posting a reply.

Managed stop quiesces queries first. Once a component has `SIGTERM`, it
works on its stop in rounds of `shutdown_ms` each (30 s by default) until
the stop is complete. If a dead reader holds a posted reply
until a closing cutoff of 35 s, the player's first round runs out and the
next one goes on by itself; no second `SIGTERM` is needed.

In a deployment made by the deploy scripts, a visor, player or grapher that
gets `SIGTERM` from elsewhere does not exit, because other components may
still need it. It waits, with at most one warning per minute, until the
scripts' `--stop` stops the deployment. A visor that runs alone, with no other
component recorded, exits.

If a posted call is still pending at its deadline, the player calls
`HG_Cancel` once, logs a Mercury error if cancellation fails, and waits for
the completion callback. The deadline is the point where the player requests
cancellation, not a guarantee that the send ends then. Mercury can cancel
a forward's pending reply receive. The libfabric 2.6.0 `tcp` and `sockets`
providers cannot cancel a send they already accepted. A killed reader's
kernel closes the connection. A send that has not completed can then finish
when TCP reports the close or a socket error and the provider processes it.
For a stopped reader with a full socket, the kernel can keep answering TCP
zero-window probes while the process reads nothing. A provider-accepted send
can stay pending indefinitely in that case. Neither provider exposes a
timeout for sends it already accepted.

A posted bulk reply holds one of the player's two response-source permits
until Mercury completes its forward. When the forward completes without an
answer, the player tries to park the exposed source until shutdown,
because a live reader may still be pulling it. If parking succeeds, the
player releases the slot and permit and keeps the registered memory until
shutdown. The player logs an error for each park that leaves the held total
above 64 sources or 64 MiB. Restart the player to reclaim that memory. If
the player cannot allocate a record to park the reply, the slot and permit
stay held for the life of the player. The player refuses every replay and
tail while both permits are held.

The visor records its sending ports in `<catalog_db_path>.sender-ports`. If the
new sending port matches a retained port, the visor logs the collision and
exits before opening its service listeners. Start it again so it can get
another port. `--clean` removes the catalog but keeps this file, so a visor
directory that holds it is not removed. If you raise a daemon's Mercury retry
timeout above 120 seconds, set the visor's retry timeout at least as high to
retain port history long enough for the daemon's late replies.

## RPC Deadlines

Since 3.6.0 every RPC that a client or a server component makes has a deadline. Each component reads its budgets from an `RpcPolicy` block at the top of its section (`chrono_client`, `chrono_visor`, `chrono_keeper`, `chrono_grapher`, `chrono_player`); the shipped templates set the same values everywhere:

```json
"RpcPolicy": {
  "append_ms": 5000,
  "control_ms": 5000,
  "tail_ms": 5000,
  "replay_ms": 180000,
  "attempt_ms": 5000,
  "startup_ms": 30000,
  "shutdown_ms": 30000,
  "transfer_ms": 30000
}
```

| Key | Default (ms) | Bounds |
|---|---|---|
| `append_ms` | 5000 | One accepted `log_event` / `append_event` |
| `control_ms` | 5000 | One metadata call: connect, disconnect, chronicle and story create, acquire, release and destroy, show; and ChronoVisor's start and stop of a story on its components |
| `tail_ms` | 5000 | One playback (`StoryHandle::playback`), both its phases |
| `replay_ms` | 180000 | One `ReplayStory` or `TailStory` query, including the player's answer |
| `attempt_ms` | 5000 | The cap on any single RPC attempt inside an operation; a component's answer to another also uses it |
| `startup_ms` | 30000 | A server component's startup: its RPC services, its registration with ChronoVisor and, on a keeper, the WAL replay |
| `shutdown_ms` | 30000 | One round of a component's stop |
| `transfer_ms` | 30000 | One chunk or replay transfer (the bulk pull and its answer) |

The block and each key are optional; a missing key takes the default above. A value must be a positive integer no larger than the steady clock can hold, or the component refuses its configuration. An operation's budget starts when the call is made and covers lookup, serialization, waiting for a free RPC slot and the wait for the answer; each attempt within it is also capped at `attempt_ms`. Durable writes keep their own budget, `attempts × timeout_ms` from `LogEventOptions`.

Each component runs a fixed number of RPC slots (the client two, ChronoVisor's admin calls 32). A call that finds every slot held, and no slot that frees within 50 µs, fails at once with `CL_ERR_RPC_CAPACITY` and sends nothing. A slot whose call got no answer stays held until Mercury is done with it. See [Error Codes](../../client/cpp/error-codes.md) for what each new result means to a caller.

:::tip
On busy hosts, for example with MPI ranks that busy-poll on the same cores as the daemons, a control call can run out of its 5 s budget and fail with `CL_ERR_OUTCOME_UNCONFIRMED`. Give the daemons cores of their own, or leave them headroom; raising `control_ms` and `attempt_ms` helps less than freeing CPU.
:::

## Default Port Assignments

The table below lists the default ports for every service across all ChronoLog components. These must be consistent between the component that **listens** on a port and the component that **connects** to it.

| Component | Service | Default Port | Provider ID | Connects from |
|---|---|---|---|---|
| **ChronoVisor** | `VisorClientPortalService` | 5555 | 55 | ChronoClient |
| **ChronoVisor** | `VisorKeeperRegistryService` | 8888 | 88 | ChronoKeeper, ChronoGrapher, ChronoPlayer |
| **ChronoKeeper** | `KeeperRecordingService` | 6666 | 66 | ChronoClient (event logging & playback) |
| **ChronoKeeper** | `KeeperDataStoreAdminService` | 7777 | 77 | ChronoVisor (admin) |
| **ChronoGrapher** | `KeeperGrapherDrainService` | 3333 | 33 | ChronoKeeper |
| **ChronoGrapher** | `DataStoreAdminService` | 4444 | 44 | ChronoVisor (admin) |
| **ChronoPlayer** | `PlayerStoreAdminService` | 2222 | 22 | ChronoVisor (admin) |
| **ChronoPlayer** | `PlaybackQueryService` | 2525 | 25 | ChronoClient (replay and tail queries) |
| **ChronoPlayer** | `PlayerRecordingService` | 7878 | 78 | ChronoKeeper with `dual_endpoint_rdma_extractor` |
| **ChronoClient** | `VisorClientPortalService` | 5555 | 55 | → ChronoVisor |
| **ChronoClient** | `ClientQueryService` | 0 (ephemeral) | 57 | ← ChronoPlayer (responses) |

The reader's query service uses an ephemeral port by default. Set a fixed port in the client configuration when a firewall requires a specific opening, or allow the ephemeral range for traffic from ChronoPlayer to the reader. On Linux, `net.ipv4.ip_local_port_range` defines that range (`sysctl net.ipv4.ip_local_port_range`).

## Multi-Node Setup

In single-node deployments, every `service_ip` defaults to `127.0.0.1`. For distributed deployments, each component's `service_ip` must be set to the actual IP address of the host it runs on.

**Example: three-node deployment**

| Host | IP | Components |
|---|---|---|
| `node01` | `10.0.0.1` | ChronoVisor |
| `node02` | `10.0.0.2` | ChronoKeeper + ChronoGrapher |
| `node03` | `10.0.0.3` | ChronoPlayer |

On `node01` (`chrono_visor` block):
```json
"VisorClientPortalService": {
  "rpc": { "service_ip": "10.0.0.1", "service_base_port": 5555, ... }
},
"VisorKeeperRegistryService": {
  "rpc": { "service_ip": "10.0.0.1", "service_base_port": 8888, ... }
}
```

On `node02`, `chrono_keeper.VisorKeeperRegistryService` and `chrono_grapher.VisorRegistryService` point to the visor. Set `KeeperRecordingService` in the keeper block to the keeper host:
```json
"VisorKeeperRegistryService": {
  "rpc": { "service_ip": "10.0.0.1", "service_base_port": 8888, ... }
},
"KeeperRecordingService": {
  "rpc": { "service_ip": "10.0.0.2", "service_base_port": 6666, ... }
}
```

On the client host, `VisorClientPortalService.service_ip` must point to `node01`:
```json
"VisorClientPortalService": {
  "rpc": { "service_ip": "10.0.0.1", "service_base_port": 5555, ... }
}
```

**Firewall**: ensure the fixed service ports listed in the table above are open between the relevant hosts. For `ofi+tcp` and `ofi+sockets`, all communication is TCP; the port numbers are exactly the `service_base_port` values. Also allow the reader query port described above.
