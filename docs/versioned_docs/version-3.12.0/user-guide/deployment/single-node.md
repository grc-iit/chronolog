---
sidebar_position: 1
title: "Single Node Deployment"
---

# Single Node Deployment

`deploy_local.sh` starts, stops, restarts and cleans a single-machine deployment. The script is at `tools/deploy/deploy_local.sh` in the repository and at `<work-dir>/tools/deploy/deploy_local.sh` in the install.

## Prerequisites

The following tools must be available on `PATH`:

| Tool | Purpose |
|------|---------|
| `jq` | Parse and generate JSON configuration files |
| `ldd` | Inspect shared library dependencies |
| `python3` | Run the managed deployment controller |
| `readlink` | Resolve symbolic links |
| `realpath` | Canonicalize file paths |
| `chrpath` | Adjust RPATH entries in binaries |

## Directory Layout

The script operates on a ChronoLog installation tree with the following structure:

```
<work-dir>/
├── bin/          # ChronoLog binaries (chrono-visor, chrono-keeper, …)
├── lib/          # Shared libraries
├── conf/         # Configuration files (default-chrono-conf.json, …)
├── monitor/      # Log output (created automatically)
└── output/       # Story file output (created automatically)
```

If `--work-dir` is absent, the script looks one directory above the script directory and falls back to `$HOME/chronolog-install/chronolog` if it finds no `bin/` there. For the installed script under `tools/deploy/`, pass the installation root explicitly to select a different install.

## Configuration Files

The script expects two template configuration files under `<work-dir>/conf/`:

- `default-chrono-conf.json` — main configuration for all server components
- `default-chrono-client-conf.json` — configuration for ChronoLog clients

At startup, per-component configuration files are generated from these templates (e.g., `chrono-keeper-conf-1.json`, `chrono-grapher-conf-1.json`, etc.) and written back into `conf/`. These generated files are removed by `--clean`.

The generated visor conf sets `catalog_db_path` to the absolute path `<work-dir>/visor/catalog.sqlite`, where ChronoVisor keeps its chronicles and stories across restarts (see [Visor catalog](../configuration/server-configuration.md#visor-catalog)). `deploy_local.sh` has no option for another directory; the work directory should be on a local disk.

## Execution Modes

Exactly one mode must be specified per invocation:

| Mode | Description |
|------|-------------|
| `--start` | Start all ChronoLog processes. Each process writes a status record next to its generated conf (`<conf>.lifecycle.json`); `--start` refuses, with status 27, while a process recorded by an earlier start may still run, and replaces the old records once every recorded process is gone |
| `--stop` | Stop all ChronoLog processes with SIGTERM only, in phases: the visor quiesces its public requests, the players wait for their queries to finish, then the keepers, then the players and graphers, then the visor get SIGTERM. All phases share one budget of the keeper's `shutdown_confirm_timeout_secs` plus 180 s (330 s with the template), so a player holding a quarantined reply can use it up before any keeper gets SIGTERM. A process still running when the budget ends is not killed: the stop exits with status 27 (`CL_ERR_SHUTDOWN_INCOMPLETE`) and leaves the processes and their records in place; run `--stop` again. With the keeper WAL on, it then reads each keeper's `exit-summary` and reports durable events still pending in a WAL |
| `--clean` | Remove generated config files and logs, and the archive in the output directory: the files its manifest names, their story directories if empty, then `%manifest`. Other files in the output directory stay. It also removes the visor's catalog (`<work-dir>/visor/catalog.sqlite` and its `-wal` and `-shm` files), so the next start has no chronicles or stories; without `--clean` a restart keeps them. Requires all processes to be stopped first. A keeper WAL directory is removed only when its `exit-summary` shows no pending events; one with pending events or no summary is reported and nothing is removed, unless `--force` is given |
| `--restart-keeper <n>` | Start keeper `n` again with the configuration `--start` generated for it, so it reuses the same ports and WAL directory. Refused while the keeper it recorded still runs. Exits with status 3 if the new keeper exits during startup (a WAL it cannot recover, for one), leaving the rest of the deployment running |
| `--restart-visor` | Relaunch only ChronoVisor in a running deployment, using its generated configuration and existing catalog. Pass the same work directory and `-f` path used at start. The command returns when the visor is running. Other daemons may still be registering again. See [Leases and visor restart](../architecture/chronovisor.md#leases-and-visor-restart). |

## Options

| Option | Default | Description |
|--------|---------|-------------|
| `-w, --work-dir <path>` | Script location `/../` or `$HOME/chronolog-install/chronolog` | Root of the installed ChronoLog tree |
| `-k, --keepers <n>` | `1` | Total number of ChronoKeeper processes |
| `-r, --record-groups <n>` | `1` | Number of recording groups (one ChronoGrapher + one ChronoPlayer per group) |
| `-m, --monitor-dir <path>` | `<work-dir>/monitor` | Directory for process launch logs |
| `-u, --output-dir <path>` | `<work-dir>/output` | Directory for story file output |
| `-v, --visor-bin <path>` | `<work-dir>/bin/chrono-visor` | Path to the ChronoVisor binary |
| `-g, --grapher-bin <path>` | `<work-dir>/bin/chrono-grapher` | Path to the ChronoGrapher binary |
| `-p, --keeper-bin <path>` | `<work-dir>/bin/chrono-keeper` | Path to the ChronoKeeper binary |
| `-a, --player-bin <path>` | `<work-dir>/bin/chrono-player` | Path to the ChronoPlayer binary |
| `--wal` | off | Turn the keeper WAL on, with each keeper's WAL in `<work-dir>/wal/keeper-<n>` (`WAL_ENABLED=1` does the same). Needed for durable writes; see [Keeper WAL](../architecture/keeper-wal.md) |
| `--live-tail` | off | Turn `live_tail_read` on in each generated keeper config (also `LIVE_TAIL=1`). |
| `--force` | off | With `--clean`, also remove keeper WAL directories that hold unconfirmed events |
| `-f, --conf-file <path>` | `<work-dir>/conf/default-chrono-conf.json` | Main configuration template. The generated per-component confs go in its directory, also with `--work-dir`; give `--stop`, `--restart-keeper`, `--restart-visor` and `--clean` the same `-f` |
| `-n, --client-conf-file <path>` | `<work-dir>/conf/default-chrono-client-conf.json` | Client configuration template |

## Process Startup Order

When `--start` is invoked, the deployment controller starts processes in this order:

1. **ChronoVisor** — the central coordinator
2. **ChronoGraphers** — one per recording group
3. **ChronoPlayers** — one per recording group
4. **ChronoKeepers** — distributed evenly across recording groups

The Python deployment controller launches each process in its own session. Launch output goes to `<monitor-dir>/`.

## Examples

From the installation root, start with default settings:

```bash
tools/deploy/deploy_local.sh --start --work-dir "$PWD"
```

Start with 5 keepers and 2 recording groups:

```bash
tools/deploy/deploy_local.sh --start --work-dir "$PWD" --keepers 5 --record-groups 2
```

Start from a custom installation directory:

```bash
tools/deploy/deploy_local.sh --start --work-dir /path/to/install
```

Stop the deployment:

```bash
tools/deploy/deploy_local.sh --work-dir "$PWD" --stop
```

Clean up generated files (run after stopping):

```bash
tools/deploy/deploy_local.sh --work-dir "$PWD" --clean
```

Start with the keeper WAL on, so durable writes are accepted, and restart keeper 1 after it stops or crashes:

```bash
tools/deploy/deploy_local.sh --start --work-dir "$PWD" --wal
tools/deploy/deploy_local.sh --work-dir "$PWD" --restart-keeper 1
```

Restart only ChronoVisor in the running deployment.

```bash
tools/deploy/deploy_local.sh --work-dir "$PWD" --restart-visor
```
