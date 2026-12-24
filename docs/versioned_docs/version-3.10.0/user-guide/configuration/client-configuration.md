---
sidebar_position: 3
title: "Client Configuration"
---

# Client Configuration

The ChronoLog client uses a separate JSON configuration file that is independent of the server-side `default_conf.json`. The file tells the client how to reach ChronoVisor. The CLI and benchmark accept it via `--config`. For your application, pass the file path to the client configuration loader.

## Passing the Config File

```bash
tools/cli/chrono-client-cli --config conf/default-chrono-client-conf.json
```

## File Structure

The entire client configuration lives under a top-level `chrono_client` key:

```json
{
  "chrono_client": {
    "RpcPolicy": { ... },
    "VisorClientPortalService": { ... },
    "ClientQueryService": { ... },
    "Monitoring": { ... }
  }
}
```

## Full Default Configuration

```json
{
  "chrono_client": {
    "RpcPolicy": {
      "append_ms": 5000,
      "control_ms": 5000,
      "tail_ms": 5000,
      "replay_ms": 180000,
      "attempt_ms": 5000,
      "startup_ms": 30000,
      "shutdown_ms": 30000,
      "transfer_ms": 30000
    },
    "VisorClientPortalService": {
      "rpc": {
        "protocol_conf": "ofi+tcp",
        "service_ip": "127.0.0.1",
        "service_base_port": 5555,
        "service_provider_id": 55
      }
    },
    "ClientQueryService": {
      "rpc": {
        "protocol_conf": "ofi+tcp",
        "service_ip": "127.0.0.1",
        "service_base_port": 0,
        "service_provider_id": 57
      }
    },
    "Monitoring": {
      "monitor": {
        "type": "file",
        "file": "chrono-client.log",
        "level": "debug",
        "name": "ChronoClient",
        "filesize": 1048576,
        "filenum": 3,
        "flushlevel": "warning"
      }
    }
  }
}
```

## Field Reference

### `RpcPolicy`

The budgets, in milliseconds, of the client's calls: `append_ms` for a write, `control_ms` for each metadata call, `tail_ms` for a playback, `replay_ms` for replay and tail queries, `attempt_ms` for each RPC attempt within one, and `transfer_ms` for the pull of a replay's answer. The client does not use `startup_ms` and `shutdown_ms`. The block and each key are optional; missing keys take the defaults shown above, and a value that is not a positive integer makes the configuration invalid. [RPC Deadlines](./network-and-rpc.md#rpc-deadlines) describes each budget, and [Error Codes](../../client/cpp/error-codes.md#deadline-and-capacity-codes) what a call returns when one runs out. An application can also set them with `Client::SetRpcTimeoutPolicy` before its first `Connect`.

When the client runs on the same host as ChronoVisor over `ofi+tcp` with `127.0.0.1` addresses, set `FI_TCP_IFACE=lo` in its environment, as the deploy scripts do for the daemons; see [Choosing the interface for `ofi+tcp`](./network-and-rpc.md#choosing-the-interface-for-ofitcp).

### `VisorClientPortalService`

Defines how the client connects to ChronoVisor's client-facing portal. **These values must match the `VisorClientPortalService` block in the ChronoVisor's server configuration.**

| Field | Default | Description |
|---|---|---|
| `protocol_conf` | `"ofi+tcp"` | Thallium transport protocol. See [Network & RPC](./network-and-rpc.md) for options. |
| `service_ip` | `"127.0.0.1"` | IP address of the host running ChronoVisor. Change to the visor's actual IP for remote connections. |
| `service_base_port` | `5555` | Port on which ChronoVisor listens for client connections. |
| `service_provider_id` | `55` | Thallium provider ID. Must match the visor's configured value. |

### `ClientQueryService`

Configures the client's local endpoint used for query responses from ChronoPlayer.

| Field | Default | Description |
|---|---|---|
| `protocol_conf` | `"ofi+tcp"` | Transport protocol (must match the rest of the deployment). |
| `service_ip` | `"127.0.0.1"` | IP address the client binds for receiving query responses. A loopback address is replaced when `VisorClientPortalService.service_ip` is not loopback: the client then listens on this host's address on the route to the visor, so one client conf serves clients on every host. Any other address is used as given; a host name is resolved to its IPv4 address. |
| `service_base_port` | `0` | Port the client listens on for playback query responses. `0` asks the operating system to choose an available port when the client binds; the client advertises that bound port to ChronoVisor and uses it for replay and tail responses. Set a fixed port when your firewall requires it. |
| `service_provider_id` | `57` | Thallium provider ID for this service endpoint. |

Reader query ports are ephemeral by default. If a firewall filters traffic between clients and ChronoPlayer, configure a fixed port and allow it through, or open the ephemeral port range. On Linux, the kernel range is set by `net.ipv4.ip_local_port_range` (read it with `sysctl net.ipv4.ip_local_port_range`).

### `Monitoring`

Controls client-side logging. Uses the same structure as the server-side monitoring blocks.

| Field | Default | Description |
|---|---|---|
| `type` | `"file"` | Log sink type. Use `"file"` or `"console"`. |
| `file` | `"chrono-client.log"` | Log file name (written to the working directory). |
| `level` | `"debug"` | Minimum log level to record: `"trace"`, `"debug"`, `"info"`, `"warning"`, `"error"`, `"critical"`, or `"off"`. |
| `name` | `"ChronoClient"` | Logger name that appears in log entries. |
| `filesize` | `1048576` | Maximum log file size in bytes (1 MB) before rotation. |
| `filenum` | `3` | Number of rotated log files to retain. |
| `flushlevel` | `"warning"` | Minimum level at which the log sink flushes. |

## Connecting to a Remote ChronoVisor

For deployments where the client and ChronoVisor run on different hosts, update `service_ip` in `VisorClientPortalService` to point at the visor's host:

```json
"VisorClientPortalService": {
  "rpc": {
    "protocol_conf": "ofi+tcp",
    "service_ip": "192.168.1.10",
    "service_base_port": 5555,
    "service_provider_id": 55
  }
}
```

Ensure the `protocol_conf`, `service_base_port`, and `service_provider_id` match exactly what is set in the server's `chrono_visor.VisorClientPortalService.rpc` block. A mismatch will cause the client to fail to connect.
