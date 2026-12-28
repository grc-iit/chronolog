---
sidebar_position: 5
title: "Deployment"
---

# Deployment

## 4.1 Single Node Deployment

This document provides a technical reference for the ChronoLog deployment script. It describes the script's purpose, functionalities, command-line arguments, and usage.

### Overview

The ChronoLog deployment script is a Bash utility that streamlines building, installing, starting, stopping, and cleaning a ChronoLog deployment environment. It automates tasks such as generating configuration files, managing processes, and organizing output and log directories.

Key functionalities include:

1. **Building** (Compile the ChronoLog project)
2. **Installing** (Copy the compiled binaries and libraries to a target location)
3. **Starting** (Start Visor, Grapher, Player, and Keeper processes in the ChronoLog environment)
4. **Stopping** (Stop all ChronoLog processes gracefully)
5. **Cleaning** (Remove generated configuration and log files)

### Execution Modes (choose only one)

- **-b | --build**: Build ChronoLog with the specified build type (Debug or Release).
- **-i | --install**: Install ChronoLog binaries and libraries into target directories. Use `--install-dir` to set the installation prefix.
- **-d | --start**: Start the ChronoLog services. The working directory houses the lib, bin, and conf directories, as well as output and monitoring directories.
- **-s | --stop**: Stop services in the order Player, Keeper, Grapher, and Visor, with a 100-second timeout per service.
- **-c | --clean**: Remove generated configuration files, logs, and output artifacts. The script checks that no ChronoLog processes are active.

### Options

| **Option** | **Description** |
|------------|-----------------|
| `-h, --help` | Display script usage help and exit. |
| `-b, --build` | **(Mode)** Build ChronoLog. |
| `-i, --install` | **(Mode)** Install ChronoLog. |
| `-d, --start` | **(Mode)** Start ChronoLog services. |
| `-s, --stop` | **(Mode)** Stop ChronoLog services. |
| `-c, --clean` | **(Mode)** Clean log and config artifacts. |
| `-I, --install-dir` | Installation prefix for build and install commands (default: `$HOME/chronolog-install`). |
| `-w, --work-dir` | Installed tree for start, stop, and clean (default: `$HOME/chronolog-install/chronolog`). |
| `-t, --build-type` | **(Optional)** Define the build type: **Debug** or **Release** (default: **Release**). |
| `-k, --keepers` | **(Optional)** Number of **Keeper** processes to launch (default: **1**). |
| `-r, --record-groups` | **(Optional)** Number of **Recording Groups**/**Grapher** processes (default: **1**). |
| `-m, --monitor-dir` | **(Optional)** Directory for log output (default: `$INSTALL_DIR/monitor`). |
| `-u, --output-dir` | **(Optional)** Directory for generated output (default: `$INSTALL_DIR/output`). |
| `-v, --visor-bin` | **(Optional)** Path to the **ChronoVisor** binary (default: `$INSTALL_DIR/bin/chronovisor_server`). |
| `-g, --grapher-bin` | **(Optional)** Path to the **ChronoGrapher** binary (default: `$INSTALL_DIR/bin/chrono_grapher`). |
| `-p, --keeper-bin` | **(Optional)** Path to the **ChronoKeeper** binary (default: `$INSTALL_DIR/bin/chrono_keeper`). |
| `-a, --player-bin` | **(Optional)** Path to the **ChronoPlayer** binary (default: `$INSTALL_DIR/bin/chrono_player`). |
| `-f, --conf-file` | **(Optional)** Path to the **default_conf.json** (default: `$INSTALL_DIR/conf/default_conf.json`). |

### Examples

1. Build the project in Debug mode:

```bash
./local_single_user_deploy.sh --build --build-type Debug
```

2. Install into the default directories (requires a matching build):

```bash
./local_single_user_deploy.sh --install --build-type Debug --install-dir ~/chronolog-install
```

3. Start ChronoLog with 5 Keeper processes and 2 Recording Groups:

```bash
./local_single_user_deploy.sh --start --keepers 5 --record-groups 2 --work-dir ~/chronolog-install/chronolog
```

4. Stop ChronoLog deployment:

```bash
./local_single_user_deploy.sh --stop --work-dir ~/chronolog-install/chronolog
```

5. Clean logs and generated config files:

```bash
./local_single_user_deploy.sh --clean --work-dir ~/chronolog-install/chronolog
```

### Important Notes

- Ensure only one mode (--build, --install, --start, --stop, --clean) is used per execution.
- This script relies on certain dependencies: `jq`, `ldd`, `nohup`, `pkill`, `readlink`. Make sure they are installed.

---

## 4.2 Distributed Deployment

ChronoLog is designed to work in a distributed environment. We prepare a script at `tools/deploy/ChronoLog/single_user_deploy.sh` to help deploying it in a distributed environment.

`parallel-ssh` and [jq](https://jqlang.github.io/jq/) are needed to run the script. Passwordless SSH needs to be configured for the script to work.

By default, the script reads hosts files, `hosts_visor`, `hosts_keeper`, `hosts_grapher`, and `hosts_player` under `~/chronolog-install/chronolog/conf` directory for the hosts to run the ChronoLog server daemons.

If the cluster uses **Slurm** for job scheduling, you can deploy ChronoLog in your active job using the following command:

```bash
./single_user_deploy.sh -d -r NUM_RECORDING_GROUP -j JOB_ID
```

The script will fetch the node list from Slurm, assign the first node to run the ChronoVisor, all the nodes to run ChronoKeepers, and the last `NUM_RECORDING_GROUP` nodes to run ChronoGraphers.

```
Execution modes (select only one):
-b|--build Build ChronoLog (default: false)
-i|--install Install ChronoLog (default: false)
-d|--start Start ChronoLog deployment (default: false)
-s|--stop Stop ChronoLog deployment (default: false)
-c|--clean Clean ChronoLog logging artifacts and output of previous deployments (default: false)
Build and install options:
-t|--build-type <Debug|Release> (default: Release)
-B|--build-dir BUILD_DIR (default: $HOME/chronolog-build/)
-I|--install-dir INSTALL_DIR (default: $HOME/chronolog-install/)
Deployment options:
-r|--record-groups NUM_RECORDING_GROUP Number of RecordingGroups or ChronoGrapher processes
-j|--job-id JOB_ID Slurm job ID to get hosts from (default: "")
-q|--visor-hosts VISOR_HOSTS (default: work_dir/conf/hosts_visor)
-k|--grapher-hosts GRAPHER_HOSTS (default: work_dir/conf/hosts_grapher)
-o|--keeper-hosts KEEPER_HOSTS (default: work_dir/conf/hosts_keeper)
Directory settings:
-w|--work-dir WORK_DIR (default: ~/chronolog-install/chronolog)
-m|--monitor-dir MONITOR_DIR (default: work_dir/monitor)
-u|--output-dir OUTPUT_DIR (default: work_dir/output)
Binary paths:
-v|--visor-bin VISOR_BIN (default: work_dir/bin/chronovisor_server)
-g|--grapher-bin GRAPHER_BIN (default: work_dir/bin/chrono_grapher)
-p|--keeper-bin KEEPER_BIN (default: work_dir/bin/chrono_keeper)
-a|--player-bin PLAYER_BIN (default: work_dir/bin/chrono_player)
Configuration settings:
-f|--conf-file CONF_FILE (default: work_dir/conf/default_conf.json)
-n|--client-conf-file CLIENT_CONF_FILE (default: work_dir/conf/client_conf.json)
-e|--verbose Enable verbose output (default: false)
-h|--help Display this help and exit
```
