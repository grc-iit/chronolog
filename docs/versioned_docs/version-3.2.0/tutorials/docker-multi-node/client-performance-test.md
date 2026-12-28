---
sidebar_position: 2
title: "Client + Performance test"
---

# Client + Performance test (Multi Node)

With your multi-node ChronoLog deployment running, you can now run a client performance test to exercise the system and validate the distributed setup.

> **Prerequisite:** Make sure you have already completed the steps in [Running ChronoLog](./running-chronolog) so that the multi-node ChronoLog deployment is up and running.

## Running a Client Performance Test

Run four MPI benchmark ranks inside `chronolog-c1`. The deployment helper has already set up the cluster, so no MPI hosts file is needed for this single-container client workload.

```bash
docker exec chronolog-c1 bash -c '
  source "$HOME/spack/share/spack/setup-env.sh"
  "$(spack location -i mpich)/bin/mpiexec" -n 4 \
    "$CHRONOLOG_HOME/tools/benchmark/chrono-bench" \
    --config "$CHRONOLOG_HOME/conf/default-chrono-client-conf.json" \
    -a 4096 -b 4096 -s 4096 -n 4096 -t 1 -h 1 -p
'
```

Each rank attempts 4,096 writes of 4,096 bytes each. This is a write benchmark; `-r` would switch it to replay mode.

## Stopping ChronoLog

Follow [Stopping ChronoLog](./running-chronolog.md#stopping-chronolog) to stop the services and containers.

## What's Next?

With ChronoLog running and your performance test completed, you can:

- **Deploy workloads within containers**.
- **Integrate ChronoLog into your infrastructure**.
- **Customize setups** based on your needs.

If you haven't yet explored the single-node Docker workflow, see [Docker (single node) - Running ChronoLog](../docker-single-node/running-chronolog) for a simpler starting point.
