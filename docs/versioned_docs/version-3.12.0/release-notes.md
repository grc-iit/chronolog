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

## Task helper and `chronolog-claim`

- `TaskClaims` in C++ and Python starts, confirms and finishes a task with one call each. It repeats a
  request that got no answer, writes an outcome record to the story `task.outcomes` when a task ends, and
  looks for such a record before it says "start". So a finished task stays finished when ChronoLog starts
  with a new catalog and the old archive, if its outcome record was written and had reached the archive.
- `makeTaskName` (`task_name` in Python) builds task names from a type and parameters. With a step size,
  nearby values are the same task.
- The new command `chronolog-claim` does the same from shell and job scripts. `chronolog-claim run` runs a
  command under a task claim, records how it ended, and stops it if someone else takes the task over.

[Dividing work between agents](user-guide/dividing-work.md) shows a submit script and a job script. The
references are [chronolog-claim](client/cli/chronolog-claim.md), [C++](client/cpp/api.md#task-helper) and
[Python](client/python/api.md#task-helper).

## Limits of task claims

- Each new claim needs a new request id. The helper and `chronolog-claim` make one.
- A claim does not stop the work of a holder that lost it, unless the work runs under
  `chronolog-claim run`.
- Claim times are the visor's clock.
- A new visor catalog forgets all claims, including finished and failed ones. Tasks that were finished with
  the helper or `chronolog-claim` are still found if their outcome records are in the archive.
- All programs that divide work must use the same task names and step sizes. ChronoLog does not check that.
- [More limits](user-guide/dividing-work.md#limits) of the helper and of `chronolog-claim`.
- A list filtered for a state that few tasks are in reads all tasks of the chronicle and holds the
  catalog for about 0.15 s at 100,000 tasks.
- There is no access control on task claims.

## Upgrade

3.12.0 uses client protocol 10. Upgrade the visor, keepers, graphers, players and clients together. The
visor upgrades its catalog to schema version 3 when it first opens it, and an older visor refuses that
catalog, so copy the catalog file first if you may need to go back.
