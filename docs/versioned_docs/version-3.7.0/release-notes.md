---
title: "Release notes"
---

# ChronoLog 3.7.0

## ChronoVisor catalog

ChronoVisor writes each chronicle and story to a SQLite database before it
answers the client, and reads it back at startup. After a full restart of every
component, `ShowChronicles` and `ShowStories` list what they listed before, a
client can acquire an old story without creating its chronicle again, and a
story destroyed before the restart stays destroyed. The file is set by
`catalog_db_path`; `deploy_cluster.sh` and `single_user_deploy.sh` take
`--catalog-dir`, and `--clean` removes the catalog with the archive.

See [Visor catalog](user-guide/configuration/server-configuration.md#visor-catalog).

## ChronoVisor restart and recovery

The visor saves chronicles and stories in a local SQLite catalog. It also saves
client connections, story holds and recording assignments. Use
`--restart-visor` to restart the visor while other services continue to run.
Existing writers can keep writing to their keepers, and daemons register again
when the visor returns. Leases release holds left by clients that die. Pending
stops and destroys survive restart, and a name waiting for a grapher's deletion
can return `CL_ERR_DESTROY_PENDING` (-30).

See [ChronoVisor](user-guide/architecture/chronovisor.md) and
[Network and RPC](user-guide/configuration/network-and-rpc.md#ports-for-service-rpc-replies).
The [restart diagram](user-guide/architecture/chronovisor.md#leases-and-visor-restart)
shows how the daemons resume work after the visor comes back.

## Upgrading from 3.6.0

- Upgrade every component and client together. ChronoVisor 3.7.0 uses client
  protocol 4 and answers a 3.6.0 client's `Connect()` with
  `CL_ERR_PROTOCOL_VERSION_MISMATCH`: rebuild C++ applications and install the
  matching Python client. The destroy and stats messages between the visor and
  the graphers change too.
- Building from source needs `sqlite@3.53.1`, now in `spack.yaml`: run
  `spack install` in the activated environment again before building.
- Keep the catalog on a local disk of the visor's node. The deploy scripts put
  it under the work directory, which is on the shared file system in a cluster;
  use `--catalog-dir`. ChronoVisor warns at startup when the directory is on a
  network file system.
- A deployment upgraded from 3.6.0 starts with an empty catalog. Its archived
  stories are not listed until a client creates the chronicle and acquires them
  again. Wait for all graphers to register before the first destroy so the
  catalog knows which recording groups may have archive files.
- In multi-node deployments, allow TCP replies back to the sending ports of the
  visor and the daemons.
