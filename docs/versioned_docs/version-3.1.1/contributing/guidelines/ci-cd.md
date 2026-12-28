---
sidebar_position: 4
title: "CI/CD"
---

# CI/CD Pipeline

ChronoLog uses **GitHub Actions**. Three workflows check pull requests: the format check (`.github/workflows/check-format.yml`), the Local Pipeline (`.github/workflows/local-pipeline.yml`) and the Distributed Pipeline (`.github/workflows/distributed-pipeline.yml`).

## Clang Format Check

**File:** `.github/workflows/check-format.yml`

| | |
|---|---|
| **Triggers** | Pull requests that modify C/C++ files (`.cpp`, `.h`, `.hpp`, `.cc`, `.cxx`, `.c`) or the format config; manual dispatch |
| **Runner** | `ubuntu-24.04` |
| **Timeout** | 10 minutes |

This workflow installs clang-format-18 from the default Ubuntu repositories and checks only the files changed in the PR. If any file doesn't match the expected formatting:

1. A comment is posted on the PR listing affected files with fix instructions
2. A `clang-format-patches` artifact is uploaded containing individual and combined patch files (retained for 7 days)
3. The workflow exits with a failure status

See [Code Style](./code-style.md) for how to format code locally and set up the pre-commit hook.

## Local and Distributed Pipelines

**Files:** `.github/workflows/local-pipeline.yml` and `.github/workflows/distributed-pipeline.yml`

| | |
|---|---|
| **Triggers** | Pull requests to `develop`/`main`; manual dispatch |
| **Runner** | `ubuntu-24.04` |

Each pipeline first calls the reusable workflow `.github/workflows/chronolog-base.yml`, then runs its own job.

### 1. `chronolog-base` (90 min timeout)

Builds a Docker base image containing all Spack dependencies. The image is tagged with a content hash of the Spack environment files and Docker configuration, so it is only rebuilt when dependencies actually change.

- Computes a hash of `spack.yaml`, `client/spack.yaml`, and `docker/**`
- Checks `ghcr.io` for an existing image with that tag
- If no cached image exists, builds a new one and pushes it (except from a fork's pull request)
- Outputs the full image name for downstream jobs

### 2. `local-deployment` (Local Pipeline, 90 min timeout)

Builds ChronoLog from source inside the base image, installs it, and runs a single-node deployment test:

1. **Build & install** — a Release build with the test executables, installed into the container
2. **Deploy** — starts a single-node ChronoLog instance with 5 ChronoKeepers and 3 recording groups (ChronoVisor, ChronoKeepers, ChronoGraphers, ChronoPlayers)
3. **Verify** — checks that all expected processes are running
4. **Test** — runs CTest against the deployment; test failures are reported in the job summary and the `ctest-results-<branch>` artifact and do not fail the job
5. **Stop & clean** — gracefully shuts down all services

The resulting image (with ChronoLog installed) is pushed to `ghcr.io`.

### 3. `distributed-deployment` (Distributed Pipeline, 120 min timeout)

Runs a multi-node deployment test using Docker Compose:

1. **Network setup** — creates a Docker network with 7 containers (1 visor, 2 keepers, 2 graphers, 2 players)
2. **SSH configuration** — sets up passwordless SSH between containers for MPI
3. **Distributed deploy** — builds ChronoLog in one container, shares the install with the others, and starts the services across the containers
4. **Integration tests** — an MPI-based client performance test, a read-path test (tail reads from the keepers and a replay from the archive), a check that every recording group archived data, a Python tail-read test across two containers, and a keeper shutdown check
5. **Teardown** — stops services and removes containers

## Build System

ChronoLog uses **CMake** as its build system and **Spack** for dependency management. The CI Docker images pre-install all Spack dependencies so that CI builds only need to compile ChronoLog itself. See [Building for Development](../development/building-for-development.md) for local build instructions.

## Troubleshooting CI Failures

### Format check failures

The PR comment includes the exact files and fix commands. You can also:

1. Download the `clang-format-patches` artifact from the workflow run
2. Apply it: `git apply format_fixes.patch`
3. Commit and push

### Build failures

- Check the CMake configure and build logs in the `local-deployment` job
- Verify your changes compile locally with the same CMake flags used in CI
- If Spack dependencies changed, the `chronolog-base` job logs show the full Spack install output

### Deployment failures

- The `local-deployment` job logs show process start/stop output — look for missing processes or early exits
- The `distributed-deployment` job logs include SSH setup, container networking, and MPI output
- Check that any new configuration options have valid defaults
