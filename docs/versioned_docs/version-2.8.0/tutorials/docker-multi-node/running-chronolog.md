---
sidebar_position: 1
title: "Running ChronoLog"
---

# Running ChronoLog with Docker (Multi Node)

## Welcome!

This tutorial will guide you through quickly setting up **ChronoLog** in a multi-node environment using our automated deployment script. The v2.8.0 helper starts the containers but stalls before it deploys the services.

If you're looking for a simpler single-node setup instead, see [Docker (single node) - Running ChronoLog](../docker-single-node/running-chronolog).

## Overview

### What You'll Learn

- Start the containers using the release helper.
- Customize your ChronoLog deployment with flexible configuration options.
- Check that the containers are running.

## Prerequisites: Docker & Docker Compose

ChronoLog runs inside **Docker containers**, orchestrated by **Docker Compose**, for easy multi-node management.

### Install Docker & Docker Compose

- [Docker Installation Guide](https://docs.docker.com/get-docker/)
- [Docker Compose Installation Guide](https://docs.docker.com/compose/install/)

### Verify Installation

```bash
docker --version
```

```bash
docker compose version
```

## Setting Up ChronoLog Using Automated Deployment

### Step 1: Pull ChronoLog Docker Image

```bash
docker pull ghcr.io/grc-iit/chronolog:v2.8.0
```

### Step 2: Download the Deployment Script

Retrieve the dynamic deployment script and make it executable:

```bash
wget https://raw.githubusercontent.com/grc-iit/ChronoLog/v2.8.0/docker/dynamic_deploy.sh
```

```bash
chmod +x dynamic_deploy.sh
```

### Step 3: Run the Deployment Script

**Default deployment (1 of each component):**

```bash
./dynamic_deploy.sh -i ghcr.io/grc-iit/chronolog:v2.8.0
```

**Customized deployment:**

Use flags for a custom setup:

- `-n` total number of components (ChronoVisor + sum of the rest)
- `-k` number of ChronoKeepers
- `-g` number of ChronoGraphers
- `-p` number of ChronoPlayers

Example:

```bash
./dynamic_deploy.sh -n 7 -k 2 -g 2 -p 2 -i ghcr.io/grc-iit/chronolog:v2.8.0
```

This example starts a Docker container for the ChronoVisor, 2 instances for ChronoKeepers, 2 for ChronoGraphers and 2 for ChronoPlayers.

The script uses the pre-built ChronoLog release image. It generates a Docker Compose file, starts the containers, and sets up SSH keys. The tagged helper waits for its background SSH restart jobs, which run `sleep infinity`. It stalls before generating host files. See the [SSH restart loop](https://github.com/grc-iit/ChronoLog/blob/v2.8.0/docker/dynamic_deploy.sh#L142-L145). The helper expects `~/chronolog-release-install/chronolog` and `tools/deploy_cluster.sh`. The release image installs to `~/chronolog-install/chronolog` and ships the script at `tools/deploy/deploy_cluster.sh`. See the [helper paths](https://github.com/grc-iit/ChronoLog/blob/v2.8.0/docker/dynamic_deploy.sh#L147-L170) and [image build](https://github.com/grc-iit/ChronoLog/blob/v2.8.0/.github/workflows/create-release.yml#L311-L320).

Check that the containers are running:

```bash
docker ps
```

## Stopping ChronoLog

Stop all containers:

```bash
docker compose -f dynamic-compose.yaml down
```

Remove volumes (required when upgrading to a new ChronoLog image version):

```bash
docker compose -f dynamic-compose.yaml down -v
```

## Next: Client Performance Test

Once your multi-node deployment is running, continue with the [Client + Performance test](./client-performance-test) to generate load and validate the distributed setup.
