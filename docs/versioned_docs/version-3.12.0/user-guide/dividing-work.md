---
sidebar_position: 6
title: "Dividing work between agents"
---

# Dividing work between agents

Several agents or programs work on one problem and must not run the same expensive thing twice, such as
the same simulation. Reading what the others plan is not enough: another agent can write its plan between
that read and the start of your run. A **task claim** checks and takes a task in one step, so at most one
request is told to start.

Use task claims when a repeated run costs more than asking first. Asking needs a running ChronoLog
deployment, and `start` also reads the earlier outcomes of the task.

There are two layers:

| Layer | Use it for |
|---|---|
| The command [`chronolog-claim`](../client/cli/chronolog-claim.md), and `TaskClaims` in [C++](../client/cpp/api.md#task-helper) and [Python](../client/python/api.md#task-helper) | Normal use. It names tasks, repeats a request that got no answer, records how a task ended and finds that record again |
| The [task claim calls](../client/cpp/api.md#task-claims) of the client | Programs with rules of their own |

This page uses the command. The best place for it is the code that starts the work, such as a submit
script: then no agent has to remember to claim.

## What happens to a task

1. **Start.** You ask for the task by name, for a time you set. The answer is `start`, or it says who holds
   the task or how it ended.
2. **Work.** The claim has a number. Whoever knows the task name and the number can extend or finish the
   claim, so a job can go on with a claim that a submit script made.
3. **Finish.** The code that did the work says `done` or `failed`. This writes an outcome record to the
   story `task.outcomes` of the chronicle, and later requests for the task get that answer.

A task that is done or failed can be done again on purpose: pass the number of its claim with `--after`.
If a program crashes, its claim ends at the time that was set, and the task is free again. A `start` within a
few seconds after a claim ran out or was given back takes longer, typically 9 to 12 s and up to about 16 s with
the default settings: the old holder may have written an outcome just before the end of its claim, so `start`
waits until the read is complete past that time.

Otherwise the search for an earlier outcome adds about 7 ms to a `start`, and about 16 ms with 10,000 archived
outcomes. Many starts at the same moment take longer, because ChronoPlayer runs two reads at a time and
`start` asks again after a second. In our measurements with eight programs that start tasks without a pause,
the median was between 0.1 and 1.2 s, in most runs about 1 s, and the slowest start took 3.2 s.

## Agents that claim by themselves

An agent that starts expensive work itself, with no script in between, can claim it with the task tools of the
[ChronoLog MCP server](../plugins/chrono-mcp.md#tools). It calls `context_task_claim` before the work, starts only
on the verdict `start`, and calls `context_task_end` with the record of the result when the work is over. The
server's `--identity` and the `agent` argument name the holder, so agents that work at the same time need different
values. Each other verdict says what to do next:

| Verdict | Next step |
|---|---|
| `already_yours` | Go on with its number only if the work is running. If not, end the claim as `released` and claim again |
| `held` | Do not start. Choose other work, or ask again after the time the answer names |
| `done` | Do not start. Read the result. To do the task again, claim it with `after` |
| `failed_before` | Do not start. Read about the failure. To try again, claim it with `after` |
| `unknown` | Do not start. Ask again; if the answer says the claim may be yours, release it first |

`lost`, from `context_task_extend` or `context_task_end`, means that the task is no longer the agent's: it stops the
work and keeps what is done. `refused` means that nothing was changed.

After ChronoLog was started with a new catalog, `context_search` does not look into the story of an old result
until someone opens it, and can find nothing although `done` named the record. Open the story with
`context_open`, with its name, `create=true` and `access="read_only"`, and search again. `context_open`
opens stories of the server's own chronicle.

This depends on the agent doing it. Where a program starts the work, let the program claim, and tell the agent not
to claim as well.

`context_task_end` answers within `--timeout` (10 s by default), while the finish can go on for about 15 s, or longer
if a keeper does not answer. `unknown` there does not mean that it failed. The agent can call again with the same
arguments.

## A batch job

Set the client configuration and the chronicle once. The chronicle must exist, also after ChronoLog was
started with a new catalog.

```bash
export CHRONOLOG_CLIENT_CONF=~/chronolog-install/chronolog/conf/default-chrono-client-conf.json
export CHRONOLOG_CHRONICLE=MeltingPoint
export PATH=~/chronolog-install/chronolog/tools/cli:$PATH
```

The submit script claims the task for 10 minutes, submits the job, and then extends the claim to the time
the job may need. If the script crashes before it submits, the task is free after 10 minutes. It uses `jq`
and Slurm's `sbatch`, and the job must run in the directory of the script, as Slurm does by default.

```bash title="submit.sh"
#!/bin/bash
# submit.sh TEMPERATURE: submits the simulation, unless the task is taken, done or failed before.
# Exit code 0 means that the job is submitted.
command -v jq > /dev/null || { echo "Not submitted: jq is missing." >&2; exit 1; }
name=(--type melt --param temperature_k="$1" --step temperature_k=5)
answer=$(chronolog-claim start "${name[@]}" --seconds 600 --json)
code=$?
if [ $code -ne 0 ]; then
    jq -r '"Not submitted: \(.task) is \(.answer). \(.reason)",
           (.claim // empty | "Claim \(.number) of \(.holder), \(.left_s) s left, note: \(.note)")' <<< "$answer"
    exit $code
fi
task=$(jq -r '.task // empty' <<< "$answer")
number=$(jq -r '.number // empty' <<< "$answer")
valid_until=$(jq -r '.claim.until_ns // empty' <<< "$answer")
if [ -z "$task" ] || [ -z "$number" ] || [ -z "$valid_until" ]; then
    echo "Not submitted: cannot read the answer of chronolog-claim: $answer" >&2
    [ -z "$number" ] || chronolog-claim release "${name[@]}" --number "$number"
    exit 1
fi

if ! job=$(sbatch --parsable job.sh "$1" "$task" "$number" "$valid_until"); then
    chronolog-claim release --task "$task" --number "$number"
    exit 1
fi

# 4 hours of work and up to 24 hours in the queue. The job reads the new end of the claim from a file.
extend=(chronolog-claim extend --task "$task" --number "$number" --seconds $((28 * 3600)) --note "slurm $job")
if answer=$("${extend[@]}" --json); then
    until_file="$PWD/claim-$number.until"
    jq -r '.claim.until_ns // empty' <<< "$answer" > "$until_file.new" && mv "$until_file.new" "$until_file"
    echo "Submitted: job $job, task $task, claim $number"
else
    echo "Job $job is submitted, but its claim was not extended: $answer" >&2
    echo "The claim may end 10 minutes after the start. To extend it, run: ${extend[*]@Q}" >&2
fi
```

The new end of the claim goes into the file `claim-<number>.until`. A job that starts while ChronoLog does
not answer may go ahead only as long as the claim lasts, so it has to know this time. A job that starts
before the file is there uses the first 10 minutes.

If the claim could not be extended, the job is submitted all the same. The script prints the `extend` command;
run it again when ChronoLog answers. If it ends with 3, someone else has the task: cancel the job with
`scancel`. If you do nothing, the claim ends after 10 minutes and another agent can start the task. `run`
checks that when the job starts, and does not start the command then.

The job runs its work under `chronolog-claim run`:

```bash title="job.sh"
#!/bin/bash
#SBATCH --time=04:00:00
# job.sh TEMPERATURE TASK NUMBER VALID_UNTIL
log="$PWD/melt-$3.log"
valid_until=$(cat "$PWD/claim-$3.until" 2> /dev/null)
[[ $valid_until =~ ^[0-9]+$ ]] || valid_until=$4
exec chronolog-claim run --task "$2" --number "$3" --until "$valid_until" --seconds $((4 * 3600)) \
    --text "$log" -- ./melt.sh "$1" "$log"
```

`run` confirms the claim first and does not start the command if someone else has the task by now. It
finishes the task when the command ends: `done` for exit code 0, otherwise `failed` with `exit:<code>` or
`signal:<number>` as the error type. The text, here the path of the log, is stored in the outcome record.

Slurm sees the exit code of `melt.sh`, or a code from 115 to 119 if `run` did not start it or stopped it. If the
work succeeded but `run` could not save the outcome, the job still ends with 0, and only a message on standard
error says so. `chronolog-claim list` shows whether the task is done.

A script with several steps can confirm the claim at its start and finish it at its end instead. A takeover
then does not stop it.

```bash title="steps.sh"
#!/bin/bash
#SBATCH --time=04:00:00
# steps.sh TEMPERATURE TASK NUMBER VALID_UNTIL
claim=(--task "$2" --number "$3")
log="$PWD/melt-$3.log"
valid_until=$(cat "$PWD/claim-$3.until" 2> /dev/null)
[[ $valid_until =~ ^[0-9]+$ ]] || valid_until=$4
chronolog-claim confirm "${claim[@]}" --until "$valid_until" --seconds $((4 * 3600)) || exit 1

./prepare.sh "$1" && ./melt.sh "$1" "$log"
code=$?
if [ $code -eq 0 ]; then
    finish=(chronolog-claim finish "${claim[@]}" --outcome done --text "$log")
else
    finish=(chronolog-claim finish "${claim[@]}" --outcome failed --error-type "exit:$code" --text "$log")
fi
"${finish[@]}"
finished=$?
if [ $finished -ne 0 ]; then
    echo "The task is not finished. Run this again: ${finish[*]@Q}" >&2
    [ $code -ne 0 ] || code=$finished
fi
exit $code
```

If the work succeeded but `finish` did not, this job ends with the code of `finish`, not with 0, so Slurm shows
it as failed. Do not repeat the work: run the printed `finish` command again, which works with the same number.
If it ends with 3, the claim was lost or the task has already ended; `chronolog-claim list` shows who has it.

Rules for scripts of your own:

- Start the work only on exit code 0, and check that code before you use the number: a refusal names the
  claim of someone else, and whoever knows its number can end it. Exit code 3 means that the task is taken or
  has ended, and 4 means that nobody could tell. **Never start on 4.**
- Finish the task in the code that does the work, as soon as it ends. End the script with the exit code of the
  work, so that the scheduler sees a failure too. A script that calls `finish` itself must never end with 0 if
  `finish` failed.
- Extend the claim to the time limit of the job plus the time it may wait in the queue. `extend` and `run`
  never shorten a claim.

## Names and step sizes

A name is built from a type and parameters: `melt/temperature_k=1350`. Parameters are sorted by key, and a
number is written in its shortest form, so `1350` and `1350.0` give the same name. `%`, `/`, `=` and `,`
inside a value are percent-encoded. You can also pass any text of your own with `--task`.

A step size makes nearby values the same task. With `--step temperature_k=5`, the values 1348 and 1350 both
give `melt/temperature_k=1350`. The value is rounded to the nearest multiple of the step, halves upwards.

- Only the name is rounded. The work still runs with the value you asked for.
- Values on two sides of a boundary stay two tasks, such as 1352 and 1353 with a step of 5.
- **All programs that divide work must use the same names and the same step sizes.** ChronoLog does not
  check that.

## Seeing and ending the claims of others

```bash
chronolog-claim list --prefix melt/
```

prints one line for each task: its name, state, claim number, holder, seconds left and note.

If a holder has crashed and its claim still has hours to go, a person can free the task with the number
from the list. To do the task yourself, take it over instead:

```bash
chronolog-claim free --task melt/temperature_k=1350 --number 1798765432123456
chronolog-claim take-over --task melt/temperature_k=1350 --number 1798765432123456 --seconds 600
```

Both work only while that number is still the current claim, so of two takeovers at once one wins. The
answer to `take-over` has the new number.

**What a takeover does to the old work.** Nothing by itself: a claim does not stop the work of a holder
that lost it. Work under `chronolog-claim run` is the exception. `run` asks once a minute whether its
number is still the current claim. If it is not, `run` ends the command with SIGTERM, and after 30 s with
SIGKILL, and writes no outcome. So the old and the new work can overlap for about a minute and a half.

## When ChronoLog does not answer

| Moment | What happens |
|---|---|
| `start` | Tries to connect and asks, together for up to 60 s, then answers `unknown`. Do not start |
| `start`, looking for an earlier outcome | Reads for up to 30 s. If the read is not complete, it releases the claim and answers `unknown`. Without an answer to the release, the claim stays until its time is over, and `reason` says so |
| `confirm`, and `run` before the command starts | While more than 30 s are left until the time given with `--until`: ask for up to 30 s, then go ahead. Otherwise: ask for up to 5 minutes, then do not start |
| `run`, while the command works | The command goes on until the time of the claim is over, and is then ended |
| `run`, after the command ended | Tries to save the outcome. No new try begins after 5 minutes, and one that has begun can take about 1.5 minutes more with the default settings |
| `extend`, `release` | Asks once and answers `unknown`. The change may have been made or not. You can repeat the command |
| `finish` | Tries to connect for up to 60 s, then to write the outcome record and to finish the claim, and answers `unknown`. You can repeat the command: a second record of the same claim does no harm. If only the record was written, and that before the end of the claim, the next `start` after the end of the claim finds it |

If ChronoVisor answers and the time of the claim is over, `run` lets the command go on as long as nobody
else has claimed the task.

After a restart ChronoVisor answers about a second before it knows the keepers again. After a quick restart it
can take about 10 s, because a keeper reports to ChronoVisor every 10 s. The commands wait for that. If the
keepers do not come back, `finish` ends the claim without the outcome record and says so (`record_missing`).
How long that takes depends on what ChronoVisor knows:

- No keeper is registered: `finish` tries for up to 15 s.
- A keeper is registered but does not answer, for example because it has just crashed: writing the record takes
  up to 30 s. If `finish` first had to wait for a keeper to register, both times add up.

`start` reads for up to 30 s in both cases before it answers `unknown`. A `start` that comes after a keeper has
registered again but before ChronoPlayer has can also answer `unknown` after that time. Ask again then.

## When the scheduler ends the job

- **Time limit.** Slurm sends SIGTERM to the job, and SIGKILL after the time set as `KillWait`, 30 s by
  default. `run` passes SIGTERM on to the command. If that ends the command, `run` writes `failed` with
  `signal:15`. A command that catches SIGTERM counts by its exit code, so it must not end with 0 if its work
  is not complete. Saving the outcome takes well under a second when ChronoLog works. If ChronoVisor or the
  keepers do not answer, 30 s may not be enough, and no outcome is written. If no keeper is registered, `run`
  tries for 15 s to write the outcome record before it ends the claim. `steps.sh` has no such help: it is ended
  by SIGTERM and writes no outcome.
- **SIGKILL or a lost node.** No outcome is written.

Without an outcome the task stays claimed until the time of the claim is over, here up to 28 hours after the
job was submitted. Then it is free. If you know that the job is gone, free the task earlier with
`chronolog-claim free`.

## After a new catalog

ChronoVisor keeps the claims in its catalog. When the next batch job starts ChronoLog with an empty
catalog, the claims are gone, but the outcome records are still in the archive. `start` looks for them, and
answers `done` or `failed_before` for a task that ended in an earlier deployment. This needs the old
archive directory, and only works if the outcome record was written and has reached the archive: a task that was
finished with `record_missing` can be started again. A claim that was still held is forgotten, and its task can
be started again too.

## What we measured

### Agents with and without claims

In the [melting point demo](https://github.com/grc-iit/ChronoLog/tree/develop/plugins/chrono-mcp/demo/melting_point)
three agents with a model (Qwen4-35B-A3B) look for a melting point with simulations and share their records.
Five pairs of campaigns ran with and without claims on one host, with a step of 5 K.

| Sum over five campaigns | Without claims | With claims |
|---|---:|---:|
| Runs | 27 | 24 |
| Runs within 5 K of an earlier one | 5 | 0 |
| Rounds (the most runs of one agent, summed over the five campaigns) | 12 | 15 |
| Minutes to the first right range, mean | 13.0 | 13.3 |
| Tokens read, millions | 22.2 | 25.7 |

Claims stopped the repeated runs. They did not make the search faster, and they did not show a saving of runs:
by pair the runs fell twice, stayed the same twice and rose once. Nine of the 12 refusals were followed by
another request from the same agent, for a temperature 40 to 200 K away and not a neighbouring step; after the
other three the agent asked for no further run. Some refused agents waited for the holder's result and ran
nothing. The launcher claimed, so the agents had nothing new to learn. Five pairs with one model and one
problem are few.

### Task claims and lock files

Programs that share a directory can also divide work with a lock file that is created exclusively.
[`lock_file_comparison.py`](https://github.com/grc-iit/ChronoLog/blob/develop/client/python/examples/lock_file_comparison.py)
runs the same cases both ways. "With an end time" is a lock file that says how long it holds and that another
program may take over after that. Where the holder was killed or the time ran out, the holder asked for 1 s.
For a finished task and a new batch job both sides asked for 600 s. The times are from one host, with the lock
files in a local directory.

| Case | Task claim | Lock file | Lock file with an end time |
|---|---|---|---|
| Two ask at once | one starts, 200 of 200 rounds | one starts, 200 of 200 | one starts, 200 of 200 |
| The holder is killed | free after 12.1 s | stays taken | free after 2.0 s |
| The time runs out | one starts, 30 of 30 rounds | nobody starts | one starts, 200 of 200 |
| The task is already finished | refused with the result, 2.6 ms | 0.3 ms | 0.3 ms |
| A new batch job, new catalog | refused with the result, 2.04 s | under 1 ms | under 1 ms |
| Needs | a running ChronoLog | a shared directory | a shared directory, clocks that agree |

For these cases a lock file with an end time does as well or better, and answers sooner. Task claims are for
programs that share no directory: the claim's times are ChronoVisor's clock, and the outcome is stored with
the records of the work.

These runs had one host and one clock. The lock files were also measured on NFS, exported to the same host.
Every case ended the same way there, but the answers for a finished task and a new batch job took 0.7 to 1.8 ms
instead of 0.1 to 0.4 ms. ChronoLog's archive was not on NFS. On that mount a file that a program had looked for
before it existed was seen 29 to 58 s late.

## Limits

- Each new claim needs a new request id. The command and the helper make one for every `start`. Pass
  `--request-id` only to repeat a request that got no answer.
- A process whose first `Connect` got no answer cannot connect again. `start`, `finish`, `confirm` and `run`
  of `chronolog-claim` are not affected, because they ask from short-lived processes. A Python job script has
  to start a new process.
- `confirm` goes ahead without an answer only while more than 30 s of the claim are left. A job that was
  suspended for some seconds during that call can get the same answer, although ChronoVisor was running.
- `run` stops the processes in the process group of the command. A program that makes a session or a
  process group of its own goes on.
- The lookup in `start` can take up to its time limit. If the claim is lost meanwhile, for example to a
  takeover, `start` notices it afterwards and answers `unknown`. If ChronoVisor does not answer at that moment,
  `start` tells you to go ahead, and you find out at your next call. The claim can also be lost between the answer
  and the start of your work; you find out at your next call then too.
- A holder can write an outcome after its claim has ended, because the time ran out, the claim was given back or
  somebody took the task over. A `start` that comes soon after can miss that outcome, and the task is then
  started again. Extend the claim in time, or run the work under `chronolog-claim run`, which stops it when
  somebody else has the task and then writes no outcome.
- The time asked for also limits the lookup, so do not claim for less than 30 s. Directly after ChronoLog was
  started, or after another claim of the task has ended, the read stays incomplete for some seconds, and a
  shorter claim can get `unknown`. The claim is then released, nothing was started, and you can ask again with a
  longer time. With a few seconds each time, every `start` can get `unknown`.
- All programs that divide work must use the same names and step sizes. ChronoLog does not check that.
- A claim does not stop the work of a holder that lost it, unless the work runs under
  `chronolog-claim run`.
- A new catalog forgets claims. The outcome records in the archive then answer, for finished tasks only.
- `start` compares times of ChronoVisor with times of the hosts that write. Their clocks must agree within
  a few seconds.
- There is no access control. Whoever can reach ChronoVisor can end any claim.
