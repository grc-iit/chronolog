# Failure memory demo

Agent A gets three jobs that fail if submitted unchanged and records each
failure it encounters with its fix. A can find the memory fix in the
background records and avoid that failure. Agents B and C, under different
identities, then get related jobs. The demo runs two arms with the same
agent, prompt, jobs and tools; one arm also offers `context_search`. Both
arms offer `context_recall` and `context_latest`.

The scheduler, jobs and 2,000 background records are simulated. ChronoLog
and the MCP server are real. With `--serve`, `--model-url` or `--agent-cli`,
the model is real too. Without those options, a scripted model plays the
agents; that checks the demo and says nothing about model performance.

## Run on one host

Install ChronoLog with MCP support and Python 3.10 or later. The install
needs the native client and MCP Python packages; the deploy script installs
them. Install `uv` and make it available on `PATH` or in `~/.local/bin`; the
MCP install step needs it. Load Spack using the repository's
[documented build setup](../../../../docs/versioned_docs/version-3.11.0/contributing/development/environment-setup.md).
Use a Linux Python with pidfd support to run the demo. From the repository
root:

```sh
tools/deploy/local_single_user_deploy.sh -b
tools/deploy/local_single_user_deploy.sh -i --with-mcp
export WORK_DIR="$HOME/chronolog-install/chronolog"
plugins/chrono-mcp/demo/failure_memory/demo.py
```

The demo uses a scripted model by default and runs five times per arm. For a
local GGUF model, install `llama-server` and pass the model file:

```sh
plugins/chrono-mcp/demo/failure_memory/demo.py --serve MODEL.gguf --runs 5
```

The demo starts `llama-server` on `127.0.0.1` at a free port and calls its
OpenAI-compatible API at `/v1`. To use a running compatible server instead,
pass `--model-url http://127.0.0.1:8000/v1`; the URL must include `/v1`.
`--model NAME` sets the name sent to the server and shown in the results;
with `--model-url`, the default name is `Qwen4-35B-A3B`; with `--serve`, it
is the GGUF filename. The demo sends no API key. Model-backed runs default
to five per arm. `--runs N` sets the count, and `--seed N` sets the first
seed (default `20261224`; each run adds one). The default temperature is
`0.6`. `--keep DIR` saves run lines, transcripts and the model server log.
`--llama-server PATH` selects the server executable (default: `llama-server`,
or `LLAMA_SERVER`); `--llama-args='ARGS'` passes extra server arguments. The
demo takes the ChronoLog daemon lock and requires the host's ChronoLog
daemons to be stopped. Its private deployment starts two keepers.

For Claude Code or Codex, install the program and sign in with a subscription
account, then run on one host:

```sh
plugins/chrono-mcp/demo/failure_memory/demo.py \
    --agent-cli claude --model NAME --runs 1
plugins/chrono-mcp/demo/failure_memory/demo.py \
    --agent-cli codex --model NAME --runs 1
```

Without `--runs 1` the demo makes five runs per arm, 30 agents in all.

`distributed.py` has no `--agent-cli` option. These runs count against the
program's subscription: the demo removes API key variables from the child
environment. The provider receives the demo prompt, jobs and simulated records
that an agent reads. Codex also sends your `~/.codex/AGENTS.md`. Claude Code
gets only the demo's MCP tools. Codex also keeps a few tools of its own, but
no shell, and its read-only sandbox refuses file changes. Tool calls after the
60th are refused, and an agent is stopped after 15 minutes. Claude Code also
stops after 30 turns. The program sets the temperature; `--temperature` has
no effect. These agents get no reminder about open jobs; the demo's own loop
gives one to an agent that stops with open jobs. Files saved with `--keep`
can contain the account's email address.

The MCP SDK cancels pending calls when the agent closes its input. The demo
keeps the record of any call it started without a reply.

## Run in containers

This uses the seven containers from `docker/local_distributed_ci.sh`. Docker
must be installed first. The driver, scheduler and model stay on the host.
ChronoLog daemons, agent MCP servers and the loader's MCP servers run in
containers. The first command opens a shell and holds the daemon lock until
`exit`. Run every command from the root of one checkout:

```sh
flock -w 7200 /tmp/chronolog-daemons.lock bash
docker/local_distributed_ci.sh --keep -i IMAGE
docker exec --user grc-iit chronolog-c1 bash -c '
    cd ~/chronolog-repo && . ~/spack/share/spack/setup-env.sh && spack env activate -p . &&
    pip3 install --user --break-system-packages uv && export OMP_NUM_THREADS=4 &&
    tools/deploy/local_single_user_deploy.sh -b -t Debug -I ~/failure-memory-install &&
    tools/deploy/local_single_user_deploy.sh -i -t Debug -I ~/failure-memory-install --with-mcp'
uv sync --frozen --project plugins/chrono-mcp
plugins/chrono-mcp/demo/failure_memory/distributed.py
docker compose -f dynamic-compose.local-ci.yaml down -v
rm dynamic-compose.local-ci.yaml
exit
```

Use an image with the build dependencies for `IMAGE`. If `-i IMAGE` is
omitted, the cluster script uses `ghcr.io/grc-iit/chronolog-base:latest` and
pulls it only if it is not present.

Before starting, make sure the checkout contains neither `spack.lock` nor
`.spack-env`. The cluster script copies the checkout into the containers, and
those host files make the container build fail. The one-host build creates
these files, so use a clean checkout for the container run. The script uses
`~/chronolog-repo` inside the containers. Install `uv` on the host for the
Python agent runner.

The seven containers are ChronoVisor on c1, keepers on c2 and c3, graphers
on c4 and c5, and players on c6 and c7. Agent MCP servers run on c4 (A), c5
(B) and c1 (C), away from keepers and players; the loader's MCP servers run
on c7. The scripted model runs once per arm by default. `--serve MODEL.gguf`
and `--model-url URL` work as on one host; the model runs on the host, so
containers need no route to it. Real-model runs default to five per arm.
The same `--runs`, `--seed`, `--temperature` and `--keep` options apply.

Each container run also checks that A, B and C's servers ran on the required
hosts, exactly one keeper logged each durable record A stored, acknowledged
records read back as sent (including their content and content type), each
extra record matches a distinct unanswered write by story, actor and operation ID,
and no search claimed completeness while a matching record was missing. For the
scripted model it also requires all jobs to complete, no known failure to be
repeated with search, B and C in search runs to find all three failures A
recorded, and the logs to show B's records came from a keeper and the archive.
At least one pair must count under the pairing rule below.

## What counts

For each agent arm, the demo counts B and C's known failures repeated,
submissions until success, and completed jobs. The submission count includes
failed attempts and the successful attempt for each job that completed; jobs
that never completed do not count. It also counts all agents' input and
output tokens, tool-result bytes, cut replies, wrong complete answers, and
runs that ended early. A pair matches a search run with a no-search run that
has the same seed. Pairs with a missing or duplicate arm, a missing agent,
or a technical ending do not count.

A known failure is a failure with the same app, partition and error class
as a failure A had in that run or as a failure in the background records
loaded before the run. This includes the memory failure when A finds its
fix in the background and avoids it: B and C can still repeat that known
failure.

With five planned pairs, the rule requires five counted pairs, zero wrong
complete answers, fewer repeated known failures with search, and a positive
number of B and C jobs completed with search that is at least the no-search
total. If exclusions leave fewer than five counted pairs, the comparison is
not decided. With fewer than five runs planned, the program can print
“Met.” and also says the rule asks for five pairs.

## One-host results

Both series used Qwen4-35B-A3B (UD-Q4_K_XL), temperature 0.6, five runs per
arm and series, on one host on 2026-12-26. The first series took 51.5
minutes; the second took 68 minutes. Before the first series, with server
options `-c 800000 --parallel 2 -ngl all --fit off --no-context-shift`,
prompt processing ran at about 1,130 tokens per second and output at 41 to
44 tokens per second. Server RSS was 12 to 13 GiB; whole-host GPU memory
(GTT) rose from 3.9 to 46.6 GiB. These are observed values, not requirements.

The first prompt did not meet the pass rule: search and no-search each had
30 repeated failures, one for each of B and C's 30 jobs. Eight of the ten B
and C agents with search had A's notes and submitted the unchanged job on
purpose. After seeing those results, the sentence “A failed submission
wastes cluster time, so avoid failures you can foresee.” was added to both
arms, and the ten runs were repeated.

| Median per run | First prompt, search | First prompt, no search | Second prompt, search | Second prompt, no search |
| --- | ---: | ---: | ---: | ---: |
| Known failures repeated | 6 | 6 | 0 [0–3] | 6 |
| Submissions until success | 12 | 14 | 6 | 12 |
| B and C jobs completed | 6 of 6 | 6 of 6 | 6 of 6 | 6 of 6 |
| Input tokens | 491,678 | 271,371 | 543,771 | 659,921 |
| Output tokens | 15,602 | 10,554 | 16,320 | 14,646 |
| Tool-result bytes | 142,646 | 103,633 | 173,496 | 289,227 |
| Wrong complete answers | 0 | 0 | 0 | 0 |
| Total repeated failures across five runs | 30 | 30 | 3 | 30 |
| Pass rule | Not met |  | Met |  |

On one host, no B or C agent without search saw A's notes in either series.
They read the first page or the newest records and did not page on. A recall
page held 10 events, and A's notes start about 25 pages into their story. This
result does not say how an agent that pages would do. The fix for the memory
failure was also in the background records, and agents with search found it
there.

In the second one-host series, A with search never hit the memory failure. B
and C with search had only the background records for that job. The results
cover one model, one host and five pairs per series.

## Container results

The container series used the same model, server options, seeds, temperature
and second prompt as the one-host series. Ten runs took 83 minutes. The pass
rule was met: search had 3 repeated failures and no search had 24. Search
completed 30 of 30 B and C jobs; no search completed 29 of 30.

| Median per run | Containers, search | Containers, no search |
| --- | ---: | ---: |
| Known failures repeated | 0 [0–3] | 6 [0–6] |
| Submissions until success | 6 [6–9] | 13 [6–17] |
| B and C jobs completed | 6 of 6 [6–6] | 6 of 6 [5–6] |
| Input tokens | 563,609 | 689,751 |
| Output tokens | 13,662 | 14,384 |
| Tool-result bytes | 147,414 | 246,808 |
| Wrong complete answers | 0 | 0 |
| Total repeated failures across five runs | 3 | 24 |
| Pass rule | Met |  |

The three repeats with search came from one agent that never searched. In
one no-search run (seed 20261225), A put its notes in a small story of its
own, `job-failure-log`. B and C opened it, read all of it with one recall and
repeated nothing. In that run recall alone did as well as search.

Four runs had one agent hit the token or output limit, two in each arm.
Three of those agents had completed their jobs; the fourth, in a no-search
run, completed two of three. Every run read back 2,005 to 2,011 records on
another container, with no difference in kind, actor, attributes or links.
The pair before the series was not counted: it had 3 repeated failures with
search and 6 without.

Five runs per arm do not show whether containers change what agents do.

## Claude Code and Codex results

One run per arm and program, on one host, 2026-12-26, seed 20261224, with the
second prompt. Claude Code 2.1.358 used claude-haiku-5-5; codex-cli 0.180.0
used gpt-6-luna.

| One run | Haiku 5.5, search | Haiku 5.5, no search | GPT-6 Luna, search | GPT-6 Luna, no search |
| --- | ---: | ---: | ---: | ---: |
| Known failures repeated by B and C | 0 | 6 | 0 | 6 |
| Submissions until success | 4 | 12 | 6 | 12 |
| B and C jobs completed | 4 of 6 | 6 of 6 | 6 of 6 | 6 of 6 |
| Input tokens | 310,665 | 462,092 | 180,694 | 1,037,507 |
| of these cached | 257,995 | 382,375 | 165,050 | 900,913 |
| Output tokens | 12,649 | 15,343 | 2,795 | 8,463 |
| Tool-result bytes | 77,182 | 149,236 | 14,255 | 493,268 |
| Wrong complete answers | 0 | 0 | 0 | 0 |

The first three rows count B and C. The other rows count all three agents.

Haiku with search repeated nothing, but completed fewer jobs, so the demo does
not decide this pair. A stopped after its module and time-limit failures
without trying a fix, and wrote notes that give no tested fix. B and C found
them. Both tried 30 minutes for the time limit, which worked, and held back
the job with the MPI module because no note named one that works. Without
search, all three agents guessed the module from the library name in the
error message and completed every job.

With Luna and search, B and C each made one search and three submissions; all
jobs completed. Without search, each agent read the first 10 records of all
four stories, submitted the unchanged jobs, then read further pages (A and C
one more of each story, B one more of one story). None of those pages held a
note of A or the background fix.

These runs differ from the local runs: the model gets no temperature or seed,
there is no reminder, and each program adds its own instructions beside the
demo prompt. Codex calls the tools from code and got one extra sentence in
both arms to keep long results whole. One style line from the user's
`~/.codex/AGENTS.md` also reached the Codex agents in both arms.

One pair per program shows that the tools work with these agents. It does not
show how much search helps.
