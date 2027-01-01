---
title: "Release notes"
---

# ChronoLog 3.12.0

3.12.0 adds task claims: a program claims a named task before it starts expensive work, at most one
request is told to start, and later ones are told who holds the task or how it ended. See
[Upgrade](#upgrade) before upgrading a deployment.

## Task claims

C++ and Python clients can claim, extend, finish, release, take over and list task claims. The visor
keeps them in its catalog, so no keeper, grapher or player is needed, and they survive a visor restart.
The calls return four new codes, `CL_ERR_TASK_CLAIM_HELD` (-33), `CL_ERR_TASK_DONE` (-34),
`CL_ERR_TASK_FAILED_BEFORE` (-35) and `CL_ERR_TASK_CLAIM_LOST` (-36).
`chrono_visor.task_claim_max_secs` limits how long a claim can last (default 7 days).

See the [C++ API](client/cpp/api.md#task-claims), the [Python API](client/python/api.md#task-claims) and
[ChronoVisor](user-guide/architecture/chronovisor.md#task-claims).

## Limits of task claims

- Each new claim needs a new request id.
- A claim does not stop the work of a holder that lost it.
- Claim times are the visor's clock.
- A new visor catalog forgets all claims, including finished and failed ones.
- A list filtered for a state that few tasks are in reads all tasks of the chronicle and holds the
  catalog for about 0.15 s at 100,000 tasks.
- There is no access control on task claims.

## Upgrade

3.12.0 uses client protocol 10. Upgrade the visor, keepers, graphers, players and clients together. The
visor upgrades its catalog to schema version 3 when it first opens it, and an older visor refuses that
catalog, so copy the catalog file first if you may need to go back.
