---
sidebar_position: 3
title: "Quick Start"
---

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

# Quick Start

Get ChronoLog running on your machine in minutes. Choose the method that best fits your environment:
- ChronoLog can be installed via five primary methods:
  - Release archive (tarball) — no build tools required, no source code either
  - RPM package (for RHEL, Fedora, and compatible distributions)
  - DEB package (for Debian, Ubuntu, and compatible distributions)
  - Source build using CMake and Make (for advanced users and developers)
  - Official Docker image (for containerized deployments with a pre-installed release build)
- The steps below start a single-node deployment. See [Multi-Node Deployment](../user-guide/deployment/multi-node.md) and [Docker Compose Deployment](../user-guide/deployment/docker-compose.md) for a distributed setup.
- See below for detailed, step-by-step instructions for each option.


<Tabs>
<TabItem value="tarball" label="Release Archive (tarball)" default>

## Download the Tarball

Download the pre-built binary tarball for v3.6.0 from the [ChronoLog GitHub Releases](https://github.com/grc-iit/ChronoLog/releases) page:

```bash
wget https://github.com/grc-iit/ChronoLog/releases/download/v3.6.0/chronolog-3.6.0-linux-x86_64.tar.gz
```

## Extract the Archive

Extract the tarball:

```bash
tar -xzf chronolog-3.6.0-linux-x86_64.tar.gz
```

Enter the extracted directory:

```bash
cd chronolog-3.6.0
```

## Verify Executables

After extracting, the installation should contain the following executables:

- `chrono-visor` — ChronoVisor server
- `chrono-keeper` — ChronoKeeper server
- `chrono-grapher` — ChronoGrapher server
- `chrono-player` — ChronoPlayer server
- `tools/cli/chrono-client-cli` — interactive CLI tool
- `tools/benchmark/chrono-bench` — scripted runs and performance test

Check the binary paths:

```bash
ls bin/ tools/cli/chrono-client-cli tools/benchmark/chrono-bench
```

## Set Up Configuration

The default configuration file is located at `conf/default-chrono-conf.json`. Review and adjust it for your environment before starting ChronoLog.

View the default configuration:

```bash
cat conf/default-chrono-conf.json
```

Refer to the [Configuration](/docs/user-guide/configuration/overview) documentation for a full description of all available options.

## Start ChronoLog

From inside the extracted directory (`chronolog-3.6.0`), run the deployment script:

```bash
tools/deploy/deploy_local.sh --start --work-dir "$PWD"
```

## Verify Deployment

Check that the ChronoLog processes are running:

```bash
pgrep -fla 'chrono-visor|chrono-keeper|chrono-grapher|chrono-player'
```

You should see `chrono-visor`, `chrono-keeper`, `chrono-grapher`, and `chrono-player` listed.

## Stop ChronoLog

To stop all ChronoLog services:

```bash
tools/deploy/deploy_local.sh --stop --work-dir "$PWD"
```

To also remove generated logs, configuration artifacts and stored data:

```bash
tools/deploy/deploy_local.sh --clean --work-dir "$PWD"
```

## Next Steps

For full deployment options and configuration, see the [Single Node Deployment](/docs/user-guide/deployment/single-node) guide.

</TabItem>

<TabItem value="rpm" label="RPM Package">

## Prerequisites

Ensure you have `rpm` and either `yum` or `dnf` available (RHEL, Fedora, Rocky Linux, AlmaLinux, and compatible distributions).

## Download the RPM Package

Download the RPM package for v3.6.0 from the [ChronoLog GitHub Releases](https://github.com/grc-iit/ChronoLog/releases/tag/v3.6.0) page:

```bash
wget https://github.com/grc-iit/ChronoLog/releases/download/v3.6.0/chronolog-3.6.0-linux-x86_64.rpm
```

## Install the Package

Install ChronoLog using your package manager:

```bash
# With dnf (Fedora, RHEL 8+, Rocky, Alma)
sudo dnf install ./chronolog-3.6.0-linux-x86_64.rpm

# Or with yum (RHEL 7, CentOS)
sudo yum install ./chronolog-3.6.0-linux-x86_64.rpm
```

## Verify Executables

After installation, the ChronoLog installation is under `/opt/chronolog`:

- `chrono-visor` — ChronoVisor server
- `chrono-keeper` — ChronoKeeper server
- `chrono-grapher` — ChronoGrapher server
- `chrono-player` — ChronoPlayer server
- `tools/cli/chrono-client-cli` — interactive CLI tool
- `tools/benchmark/chrono-bench` — scripted runs and performance test

Confirm the installation:

```bash
ls /opt/chronolog/bin/chrono-visor
```

## Set Up Configuration

The default configuration file is installed at `/opt/chronolog/conf/default-chrono-conf.json`. Review and adjust it for your environment before starting ChronoLog.

View the default configuration:

```bash
cat /opt/chronolog/conf/default-chrono-conf.json
```

Refer to the [Configuration](/docs/user-guide/configuration/overview) documentation for a full description of all available options.

## Start ChronoLog

Run the deployment script with write access to the package installation:

```bash
sudo /opt/chronolog/tools/deploy/deploy_local.sh --start --work-dir /opt/chronolog
```

## Verify Deployment

Check that the ChronoLog processes are running:

```bash
pgrep -fla 'chrono-visor|chrono-keeper|chrono-grapher|chrono-player'
```

You should see `chrono-visor`, `chrono-keeper`, `chrono-grapher`, and `chrono-player` listed.

## Stop ChronoLog

To stop all ChronoLog services:

```bash
sudo /opt/chronolog/tools/deploy/deploy_local.sh --stop --work-dir /opt/chronolog
```

To also remove generated logs, configuration artifacts and stored data:

```bash
sudo /opt/chronolog/tools/deploy/deploy_local.sh --clean --work-dir /opt/chronolog
```

## Next Steps

For full deployment options and configuration, see the [Single Node Deployment](/docs/user-guide/deployment/single-node) guide.

</TabItem>

<TabItem value="deb" label="DEB Package">

## Prerequisites

Ensure you have `apt` available (Debian, Ubuntu, and compatible distributions).

## Download the DEB Package

Download the DEB package for v3.6.0 from the [ChronoLog GitHub Releases](https://github.com/grc-iit/ChronoLog/releases/tag/v3.6.0) page:

```bash
wget https://github.com/grc-iit/ChronoLog/releases/download/v3.6.0/chronolog-3.6.0-linux-x86_64.deb
```

## Install the Package

Install ChronoLog using `apt`:

```bash
sudo apt install ./chronolog-3.6.0-linux-x86_64.deb
```

## Verify Executables

After installation, the ChronoLog installation is under `/opt/chronolog`:

- `chrono-visor` — ChronoVisor server
- `chrono-keeper` — ChronoKeeper server
- `chrono-grapher` — ChronoGrapher server
- `chrono-player` — ChronoPlayer server
- `tools/cli/chrono-client-cli` — interactive CLI tool
- `tools/benchmark/chrono-bench` — scripted runs and performance test

Confirm the installation:

```bash
ls /opt/chronolog/bin/chrono-visor
```

## Set Up Configuration

The default configuration file is installed at `/opt/chronolog/conf/default-chrono-conf.json`. Review and adjust it for your environment before starting ChronoLog.

View the default configuration:

```bash
cat /opt/chronolog/conf/default-chrono-conf.json
```

Refer to the [Configuration](/docs/user-guide/configuration/overview) documentation for a full description of all available options.

## Start ChronoLog

Run the deployment script with write access to the package installation:

```bash
sudo /opt/chronolog/tools/deploy/deploy_local.sh --start --work-dir /opt/chronolog
```

## Verify Deployment

Check that the ChronoLog processes are running:

```bash
pgrep -fla 'chrono-visor|chrono-keeper|chrono-grapher|chrono-player'
```

You should see `chrono-visor`, `chrono-keeper`, `chrono-grapher`, and `chrono-player` listed.

## Stop ChronoLog

To stop all ChronoLog services:

```bash
sudo /opt/chronolog/tools/deploy/deploy_local.sh --stop --work-dir /opt/chronolog
```

To also remove generated logs, configuration artifacts and stored data:

```bash
sudo /opt/chronolog/tools/deploy/deploy_local.sh --clean --work-dir /opt/chronolog
```

## Next Steps

For full deployment options and configuration, see the [Single Node Deployment](/docs/user-guide/deployment/single-node) guide.

</TabItem>

<TabItem value="source" label="Build from Source">

## Prerequisites

### Spack

ChronoLog requires various packages managed by Spack.

Spack needs a few system packages, among them a Fortran compiler: Spack builds `py-scikit-build-core`, a build dependency of `py-pybind11`, only when one is installed. On Debian or Ubuntu:

```bash
sudo apt install file bzip2 ca-certificates g++ gcc gfortran git gzip lsb-release patch python3 tar unzip xz-utils zstd
```

Clone Spack v1.2.2:

```bash
git clone --depth 1 --branch v1.2.2 https://github.com/spack/spack.git
```

Load Spack into your shell environment:

```bash
source /path-to-where-spack-was-cloned/spack/share/spack/setup-env.sh
```

## Checkout ChronoLog

Clone the ChronoLog repository:

```bash
git clone https://github.com/grc-iit/ChronoLog.git
```

## Installing Dependencies

Enter the repository and check out the stable release:

```bash
cd ChronoLog
git checkout v3.6.0
```

Activate the Spack environment defined in the repository:

```bash
spack env activate -p .
```

:::info
The repository's `spack.yaml` pins the package recipes to a commit of the `releases/v2026.10` branch of [spack-packages](https://github.com/spack/spack-packages) and takes Margo 0.24.4 from its own recipe in `tools/spack/`. Spack clones the pinned recipes into `.spack-env/` the first time the environment is used, so that step needs network access.
:::

Install all required dependencies:

```bash
spack install -v
```

:::info
Installation can take more than 30 minutes.
:::

## Building ChronoLog

Create and enter the build directory:

```bash
mkdir build && cd build
```

Configure the build with CMake:

```bash
# Use Debug instead of Release for a debug build
cmake -DCMAKE_BUILD_TYPE=Release ..
```

Compile ChronoLog:

```bash
make all
```

## Install

Install ChronoLog to the default directory:

```bash
make install
```

This installs executables, libraries, configuration, and deploy scripts into `~/chronolog-install/chronolog/`.

## Start ChronoLog

Run the deployment script from the install tree:

```bash
~/chronolog-install/chronolog/tools/deploy/deploy_local.sh --start
```

## Verify Deployment

Check that the ChronoLog processes are running:

```bash
pgrep -fla 'chrono-visor|chrono-keeper|chrono-grapher|chrono-player'
```

You should see `chrono-visor`, `chrono-keeper`, `chrono-grapher`, and `chrono-player` listed.

## Stop ChronoLog

To stop all ChronoLog services:

```bash
~/chronolog-install/chronolog/tools/deploy/deploy_local.sh --stop
```

To also remove generated logs, configuration artifacts and stored data:

```bash
~/chronolog-install/chronolog/tools/deploy/deploy_local.sh --clean
```

## Next Steps

For full deployment options and configuration, see the [Single Node Deployment](/docs/user-guide/deployment/single-node) guide.

</TabItem>

<TabItem value="docker" label="Docker">

## Prerequisites

Ensure [Docker](https://docs.docker.com/get-docker/) is installed and the Docker daemon is running on your system.

## Pull the ChronoLog Image

Pull the official ChronoLog image from GitHub Container Registry:

```bash
docker pull ghcr.io/grc-iit/chronolog:v3.6.0
```

## Run the Container

```bash
docker run -it --rm ghcr.io/grc-iit/chronolog:v3.6.0 bash
```

This opens an interactive shell inside the container with ChronoLog pre-installed. The working directory is automatically set to the ChronoLog installation (`$CHRONOLOG_HOME`).

## Verify Executables

After entering the container, the installation should contain the following executables:

- `chrono-visor` — ChronoVisor server
- `chrono-keeper` — ChronoKeeper server
- `chrono-grapher` — ChronoGrapher server
- `chrono-player` — ChronoPlayer server
- `tools/cli/chrono-client-cli` — interactive CLI tool
- `tools/benchmark/chrono-bench` — scripted runs and performance test

Check the binary paths:

```bash
ls bin/ tools/cli/chrono-client-cli tools/benchmark/chrono-bench
```

## Set Up Configuration

The default configuration file is located at `conf/default-chrono-conf.json`. Review and adjust it for your environment before starting ChronoLog.

View the default configuration:

```bash
cat conf/default-chrono-conf.json
```

Refer to the [Configuration](/docs/user-guide/configuration/overview) documentation for a full description of all available options.

## Start ChronoLog

Inside the container, run the deployment script:

```bash
tools/deploy/deploy_local.sh --start --work-dir "$PWD"
```

## Verify Deployment

Check that the ChronoLog processes are running:

```bash
pgrep -fla 'chrono-visor|chrono-keeper|chrono-grapher|chrono-player'
```

You should see `chrono-visor`, `chrono-keeper`, `chrono-grapher`, and `chrono-player` listed.

## Stop ChronoLog

To stop all ChronoLog services:

```bash
tools/deploy/deploy_local.sh --stop --work-dir "$PWD"
```

To also remove generated logs, configuration artifacts and stored data:

```bash
tools/deploy/deploy_local.sh --clean --work-dir "$PWD"
```

## Next Steps

For step-by-step Docker tutorials, see the [Single Node Tutorial](/docs/tutorials/docker-single-node/running-chronolog) and [Multi Node Tutorial](/docs/tutorials/docker-multi-node/running-chronolog).

</TabItem>
</Tabs>
