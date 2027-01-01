---
sidebar_position: 4
title: "chronolog-claim"
---

# chronolog-claim

`chronolog-claim` manages [task claims](../cpp/api.md#task-claims) from the shell. It is installed as
`tools/cli/chronolog-claim`, beside `chrono-client-cli`. Each call does one thing and tells the result with
its exit code. [Dividing work between agents](../../user-guide/dividing-work.md) shows how to use it in batch
jobs.

```bash
chronolog-claim COMMAND [options]
```

## Commands

| Command | Options | Does |
|---|---|---|
| `start` | `[--seconds S] [--holder NAME] [--note TEXT] [--request-id ID] [--after N] [--no-lookup]` | Claims a task and looks for an earlier outcome |
| `confirm` | `--number N --until NS [--seconds S]` | Extends the claim at the start of a job, and tells whether to go ahead |
| `extend` | `--number N [--seconds S] [--note TEXT]` | Sets the end of the claim to now plus `S`, but never earlier than it was |
| `finish` | `--number N --outcome done\|failed [--result EVENT] [--text TEXT] [--error-type TYPE]` | Writes the outcome record and finishes the claim |
| `release` | `--number N` | Gives the task up without an outcome |
| `take-over` | `--number N [--seconds S] [--holder NAME] [--note TEXT] [--request-id ID]` | Ends claim `N`, whoever holds it, and claims the task |
| `free` | `--number N [--holder NAME] [--note TEXT] [--request-id ID]` | Takes claim `N` over and releases it |
| `list` | `[--prefix PREFIX] [--state STATE] [--after NAME] [--limit N]` | Lists the current claim of each task |
| `run` | `--number N --until NS [--seconds S] [--check-every S] [--kill-after S] [--text TEXT] -- COMMAND [ARGUMENT...]` | Runs a command under a claim, see [run](#run) |

These options work with every command:

| Option | Meaning |
|---|---|
| `--config FILE` | The client configuration. Without it, `CHRONOLOG_CLIENT_CONF`; without both, the defaults of the client library |
| `--chronicle NAME` | The chronicle. Without it, `CHRONOLOG_CHRONICLE` |
| `--task NAME` | The task name |
| `--type T`, `--param K=V`, `--step K=S` | Build the task name instead. `--param` and `--step` can be repeated. See [task names](../cpp/api.md#task-names) |
| `--json` | Print one JSON object. Not with `run` |

- `--seconds` is 600 if it is missing. The largest value is the visor's
  [`task_claim_max_secs`](../../user-guide/configuration/server-configuration.md), 7 days by default.
- `--holder` is `<login name>@<host>` if it is missing.
- `--until` is the end of the claim in nanoseconds since the epoch, as `claim.until_ns` in the JSON answer
  gives it.
- `--result` is `CHRONICLE/STORY/TIME/CLIENT/INDEX`. Percent-encode `/` and `%` inside a part.
- `--after` with `start` is the number of the finished claim whose task you want to do again. `--after` with
  `list` is the task name to continue after.
- `--state` is `held`, `done`, `failed`, `released`, `replaced` or `expired` and can be repeated. `--limit`
  is 100 if it is missing and at most 1,000.
- `list` with a task name shows all claims of that task, the newest first.
- `--check-every` and `--kill-after` are at most 86,400 seconds (24 hours).
- Only `start` with a lookup reads records, so only it listens on the port of `ClientQueryService` in the
  configuration. If another program has that port, `start` answers `unknown` with
  `CL_ERR_QUERY_SERVICE_UNAVAILABLE`. Port 0 takes any free port.
- Write `--option=VALUE` for a value that begins with `--`.

## Exit codes

| Code | Meaning |
|---|---|
| 0 | Go ahead, or carried out as asked |
| 1 | Wrong use, or refused, for example because the chronicle does not exist |
| 3 | The task is held, done or failed before, or the claim is lost |
| 4 | Unknown. For `start`, `confirm` and `take-over`: do not start the work |

`start`, `confirm`, `take-over` and `extend` also end with 4 if the time of the claim was over before they could
print the answer. If standard output is a full pipe that is read only after that time, the exit code is 4 although
the printed answer is a success.

`run` has [codes of its own](#exit-codes-of-run).

## Output

The answer goes to standard output, and all messages of the client library go to standard error. Without
`--json` the answer is one line that begins with the same word as `answer` below. `list` prints no such line,
only one for each task: name, state, number, holder, seconds left and note.

```bash
if answer=$(chronolog-claim start --task calibrate --json); then
    number=$(jq .number <<< "$answer")
    chronolog-claim finish --task calibrate --number "$number" --outcome done --text "offset 0.31"
fi
```

Check the exit code before you use the number. When a task is refused, `claim` is the claim of someone else, and
nothing stops you from ending it.

| JSON field | Meaning |
|---|---|
| `answer` | `ok`, `start`, `start_unconfirmed`, `already_yours`, `held`, `done`, `failed_before`, `lost`, `refused` or `unknown` |
| `status` | The [client error code](../cpp/error-codes.md) that fits the answer. Not always the code of a call: a `start` that finds an earlier outcome gives `CL_ERR_TASK_DONE` or `CL_ERR_TASK_FAILED_BEFORE` |
| `task`, `rounded` | The task name, and for each parameter whose value the step changed its `key`, the value `asked` and the value `used`. Empty if no value changed |
| `number` | The number of your claim. Only there when `answer` is `start`; otherwise the number of the current claim is only in `claim` |
| `left_s` | The seconds left if the current claim is held |
| `request_id`, `reason` | The id of the request, and a sentence about the answer |
| `record_missing` | `finish` got no confirmation that the outcome record was written. `answer` says what became of the claim; it can also be `unknown` or `lost`. If the keeper did not answer, the record may have been written all the same |
| `claim`, `previous` | The claim that the answer is about, as ChronoVisor last described it, and the one before it, or `null`. If `start` found an earlier outcome but could not save it on the new claim, `claim` is the new claim as it was before that, and someone else may have the task by now |
| `claims`, `more` | Only for `list`: the claims, and whether there are more than `--limit` |

A claim has `task`, `number`, `holder`, `note`, `state`, `claimed_at_ns`, `until_ns`, `left_s` and `result`.
The times in ns and the parts of `result` are strings, because `jq` and JavaScript would round such large
numbers.

`extend`, `finish`, `release`, `free` and, with `--json`, `list` answer `ok` when they were carried out.
`claim.state` tells how the claim is then. `done` and `failed_before` mean that the task had ended before the
call.

## run

`run` needs the number of the claim and the time until which it is valid, both from the answer to `start`:

```bash
if answer=$(chronolog-claim start --task calibrate --json); then
    number=$(jq .number <<< "$answer")
    valid_until=$(jq -r .claim.until_ns <<< "$answer")
    chronolog-claim run --task calibrate --number "$number" --until "$valid_until" --seconds 3600 \
        -- ./calibrate.sh input.dat
fi
```

1. `run` confirms the claim, which extends it to `--seconds` from now. If that fails, the command is not
   started.
2. It starts the command in a process group of its own. Standard input, output and error are those of `run`.
   Signals such as SIGTERM and SIGINT are passed on to that group.
3. Every `--check-every` seconds (60), and when the time of the claim is over, it asks whether the claim was
   lost. If so, it ends the command with
   SIGTERM, and after `--kill-after` seconds (30) with SIGKILL, and writes no outcome.
4. If ChronoVisor does not answer, the command goes on until the time of the claim is over, and is then ended
   in the same way.
5. When the command ends, `run` finishes the task: `done` for exit code 0, otherwise `failed` with the error
   type `exit:<code>` or `signal:<number>`. `--text` becomes the content of the outcome record. Without an
   answer it tries again. No new try begins after 5 minutes, and one that has begun can take about 1.5 minutes
   more with the default settings. If the outcome cannot be saved, `run` says so on standard error and still ends
   with the code of the command.

Once an extension has been confirmed, `run` does not extend the claim again while the command works. If the
command was started without an answer, each check asks for the extension until one is confirmed. Set `--seconds` to the
time limit of the job. When that time is over and ChronoVisor answers, the command goes on as long as nobody
else has claimed the task.

If `run` itself is killed with SIGKILL, the command goes on, no outcome is written, and the claim stays until
its time is over.

Processes of the command that make a session or a process group of their own are not stopped.

If standard error is a pipe that is full and nobody reads it, messages of `run` can be lost. It goes on checking
the claim.

### Exit codes of run

| Code | Meaning |
|---|---|
| Code of the command | The command ended by itself. After a signal it is 128 plus the signal number |
| 115 | Wrong use |
| 116 | Not started, because the claim is lost or was refused |
| 117 | Not started, because nobody could tell |
| 118 | The command was stopped, because the claim was lost |
| 119 | The command was stopped, because the time of the claim ended without an answer |

A command that cannot be started counts as exit code 127 if it is not found and 126 otherwise. A command can
end with 115 to 119 too; the messages of `run` on standard error tell the difference.
