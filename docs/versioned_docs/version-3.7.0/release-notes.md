---
title: "Release notes"
---

# ChronoLog 3.7.0

## ChronoVisor restart and recovery

The visor saves chronicles and stories in a local SQLite catalog. It also saves
client connections, story holds and recording assignments. Use
`--restart-visor` to restart the visor while other services continue to run.
Existing writers can keep writing to their keepers, and daemons register again
when the visor returns. Leases release holds left by clients that die. Pending
stops and destroys survive restart, and a name waiting for a grapher's deletion
can return `CL_ERR_DESTROY_PENDING` (-30).

Upgrade servers and rebuild C++ clients or install a matching Python client.
ChronoVisor 3.7.0 uses client protocol 4. Allow TCP replies back to the sending
ports of the visor and the daemons in multi-node deployments.

See [ChronoVisor](user-guide/architecture/chronovisor.md) and
[Network and RPC](user-guide/configuration/network-and-rpc.md#ports-for-service-rpc-replies).
