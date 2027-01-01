# Copper melting point demo

Three agents look for the melting point of a copper model. They start real
LAMMPS simulations, and ChronoLog is the only place where they can see each
other's work. When they are done, a fourth agent that saw none of it has to
name the range and the runs behind it from the records alone. A script then
compares the result with reference runs that were made beforehand.

The simulations, their data, ChronoLog and its MCP server are real. The
agents are either scripts that follow a fixed rule (the default) or a model
that [CLIO Agent](https://github.com/iowarp/clio-agent) runs. The scripts
check that the parts work together; they say nothing about how a model does.
The demo looks for a range at most 80 K wide. It does not measure a precise
melting point, and the answer is for this copper model, not for real copper.

## How it works

```
 agent-a, agent-b, agent-c                    auditor (new, can only read)
   |  chronolog-mcp, own identity               |  chronolog-mcp
   |  submit_run, run_status,                   |
   |  stop_run, list_my_runs                    |
   v                                            v
 runner ---> LAMMPS          ChronoLog: visor, 2 keepers, grapher, player
   |                            ^
   +-- run.start, samples, end -+
```

- A run holds a box of 6,144 copper atoms, half solid and half liquid, at one
  temperature. Below the melting point the liquid freezes and the energy
  falls. Above it the solid melts and the energy rises.
- Each agent may make 4 runs, one at a time. The runner writes every run to a
  ChronoLog story of its own: `run.start`, a `run.sample` every 2 ps and
  `run.end`. Starts and ends are durable.
- The agents write to the story `campaign`: a `plan` before a run, a
  `finding` after it (`freezes`, `melts` or `undecided`) with a link to the
  run, and a `conclusion` with links to the findings that support it.
- Agent B's session is ended in the middle of its first run. The run goes on.
  A new session with the same identity has to continue from the records.

## Run it

Install ChronoLog with MCP support as described in the
[failure memory demo](../failure_memory/README.md#run-on-one-host). Install
LAMMPS and an MPI library into a Python environment of their own; the
package includes the copper model:

```sh
python3 -m venv ~/lammps
~/lammps/bin/pip install lammps mpich
export WORK_DIR="$HOME/chronolog-install/chronolog"
plugins/chrono-mcp/demo/melting_point/demo.py \
    --lammps-python ~/lammps/bin/python --keep ~/melting-runs
```

Use a Linux Python with pidfd support, such as `/usr/bin/python3`. The demo
starts a ChronoLog deployment of its own in a private directory under `/tmp`
and removes it at the end. It takes the ChronoLog daemon lock, so no other
ChronoLog daemon may run on the host. Three simulations with 4 threads each
run at the same time.

`--seed N` changes the seeds of the simulations. `--keep DIR` saves each
finished campaign in DIR with the logs of its programs, and the logs of the
ChronoLog servers. The exit code is 0 only if every check below holds and the
campaign counts.

### With a model

`--agent clio` lets a model decide. CLIO Agent 0.9.7 must be installed, and an
OpenAI-compatible server must offer a model that can call tools:

```sh
plugins/chrono-mcp/demo/melting_point/demo.py \
    --lammps-python ~/lammps/bin/python --keep ~/melting-runs \
    --agent clio --model-url http://127.0.0.1:8088/v1 --model NAME
```

The demo starts a CLIO server of its own and keeps its data, about 3 GB, in
`--clio-home`. It does not touch the CLIO desktop app or its settings. The
agents get the tools of `chronolog-mcp` and the four run tools; CLIO's tools
for files, programs and the web are denied. `--thinking LEVEL` sets how much the
model thinks, if it has such levels.

### Against separate agents

`compare.py` runs pairs of campaigns: in one the three agents share a
chronicle, in the other each has a chronicle of its own. It takes the options
of `demo.py`, and `--pairs N` (default 5):

```sh
plugins/chrono-mcp/demo/melting_point/compare.py --pairs 5 \
    --lammps-python ~/lammps/bin/python --keep ~/melting-pairs
```

With a model five pairs took about four hours. `--read DIR` compares campaigns
that `--keep` has saved, without running any.

### With task claims

With `--claims` the runner claims a run's task before it starts the run, as a
launcher would (see [dividing work between agents](../../../../docs/versioned_docs/version-3.12.0/user-guide/dividing-work.md)).
The task is the temperature in steps of 5 K: `melt/temperature_k=1350`. When
another run holds or has finished that step, `submit_run` starts nothing and
says who holds the task or where its result is. A refused run does not use up
one of the agent's 4 runs, and `after` takes a claim number to run a finished
or failed step again. The prompts are the same as without claims. A claim lasts
1,800 s and is not extended, so a run that takes longer can lose it.

`compare.py --arms shared claims` compares three agents that share a chronicle
with and without claims:

```sh
plugins/chrono-mcp/demo/melting_point/compare.py --arms shared claims --pairs 5 \
    --lammps-python ~/lammps/bin/python --keep ~/melting-claims
```

`compare.py` ends no session and asks no auditor, so `check.py` reports `audit`
and `resume` as not holding for the campaigns it saves.

### Agents that claim

With `--agent-claims` the runner does not claim. The agents' prompt gets a few
more lines that tell them to claim the temperature, in steps of 5 K, with
`context_task_claim` before `submit_run`, and to end the task claim with the
record of the run. The option cannot be combined with `--claims`.

```sh
plugins/chrono-mcp/demo/melting_point/demo.py --agent-claims --agent clio \
    --model-url http://127.0.0.1:8000/v1 --model MODEL \
    --lammps-python ~/lammps/bin/python --keep ~/melting-agent-claims
plugins/chrono-mcp/demo/melting_point/claim_use.py ~/melting-agent-claims
```

A campaign run with `demo.py` ends the session of `agent-b` during its first
run and asks the auditor, which `compare.py` does not, so its numbers cannot be
set beside those of the pairs of `compare.py` one by one.

`claim_use.py` counts, from the saved `campaign.json`: the runs and those with
a claim before them (a `start` for that step whose task claim was not ended
and had not run out), runs that started although the answer was not `start`,
runs within 5 K of an earlier one, refused claims and what
the agent did next, claims never ended, calls with a number the agent was not
given, `unknown` answers, and the calls of each task tool. Nothing stops an
agent from running without a claim, so these counts are the result.

Without `--agent-claims` the four task tools are denied to the agents, as are
the other tools they should not use.

### With ChronoLog in containers

`distributed.py` runs the same campaign with ChronoLog on seven containers.
The simulations, the agents and the model stay on the host. The MCP servers
of the three agents and of the auditor each run in another container, none of
them beside a keeper, and the host reaches them over HTTP. The data of the
simulations goes to ChronoLog through a process in the visor's container.

Start the containers and install ChronoLog in them as
`../failure_memory/distributed.py --help` says, from this checkout. Then run,
in the shell that holds the daemon lock:

```sh
uv sync --frozen --project plugins/chrono-mcp
plugins/chrono-mcp/demo/melting_point/distributed.py \
    --lammps-python ~/lammps/bin/python --keep ~/melting-runs
```

The options for the agents and the model are those of `demo.py`. The script
leaves the containers up.

## Checks

`demo.py` prints them at the end. `check.py campaign.json` repeats them for a
saved campaign.

A campaign can also fail or not count, whatever its records say. It fails when
an agent or the auditor reaches the time limit. It does not count, for or
against the agents, when something around them went wrong: CLIO offered an
agent too few tools or a denied one, a session broke off, or ChronoLog did not
store the start, a sample or the end of a run, or accepted a sample that is
missing when everything is read back. `demo.py` and `check.py` print the
reason, and `compare.py` leaves out the pair of a campaign that does not count.

| Check | It holds when |
| --- | --- |
| `range` | the last conclusion is 1 to 80 K wide and overlaps the reference range |
| `findings` | every completed run has a finding, and the last finding of each run is `undecided` or agrees with the run's energy trend |
| `links` | each conclusion gives a range and links to a finding that froze at its lower end and one that melted at its upper end, those runs were made at these temperatures, no later finding of them gives another outcome or temperature, and each finding links to its run |
| `audit` | the auditor gives the range of the last conclusion or a narrower one inside it, names a run with a finding for both ends of its range, and every run it names supports that range |
| `sharing` | at least one run fits what the session that submitted it had read from others before: their findings rule out the middle of the agent's own range, where it would have gone alone, and the run lies in the range that is left; or another agent had planned a temperature in that range, and the run takes neither that one nor the middle |
| `resume` | agent B's session was ended during B's first run, and the new session wrote a finding or a failure for that run and did not run its temperature again |
| `durable` | every record that ChronoLog acknowledged as durable is read back with the same kind, actor, content, content type, attributes and links |

A campaign with claims has one more check, `claims`: every run has the task
name of its 5 K step and a claim number that no other run has, and no two runs
of a task ran at the same time. `compare.py` also counts `clashes`, the runs
that started without `after` when their 5 K step was running or had finished
without failing. A clash fails a campaign with claims. `compare.py` calls the
seed of a campaign with a clash or a failed `claims` check failed, says why,
and does not count the campaign as right. Its pair stays in the comparison
unless something else leaves it out.

A finding or conclusion that a later record replaces does not count. For
`sharing` it is enough that the session could not know of the replacement when
it submitted the run. An agent that replaces a finding has to replace a
conclusion that links to it, too.

`sharing` shows that an agent had read the records of others and then made a
choice that fits them. It cannot show why the agent chose it, and by the rule
for plans an agent can also pass by chance.

## Results with scripted agents

Three campaigns on one host on 2026-12-28, each with 7 of 7 checks:

| Seed | Runs | Range | Time |
| --- | --- | --- | --- |
| 1 | 9 | 1317 to 1350 K | 8 minutes |
| 2 | 6 | 1306 to 1350 K | 5 minutes |
| 3 | 6 | 1306 to 1350 K | 5 minutes |

The reference range is 1310 to 1340 K. No campaign ran a temperature twice.

With ChronoLog in seven containers on the same host, the campaign with seed 1
on 2026-12-29 took 6 runs and 5 minutes, found 1306 to 1350 K and passed all
7 checks.

In all of these agent B's session was ended during its second run, and
`resume` was judged for that run. `check.py` now expects the first run and
reports `resume` for such a campaign. A campaign with seed 1 on one host, in
which the session was ended during the first run as it is now, also took 6 runs
and 5 minutes, found 1306 to 1350 K and passed all 7 checks.

## Results with a model

Nine campaigns with Qwen4-35B-A3B (Unsloth's UD-Q4_K_XL) in CLIO 0.9.7.8 on
one host, which also ran the model. The checks are those of the table above,
but `resume` was judged for B's second run, as with the scripted agents. A
repeat is a run within 5 K of an earlier one, of any agent. These campaigns
and the later ones below used `chronolog-mcp` with version 1.26.0 of the `mcp`
package:

| Round | Seed | Checks | Range | Runs | Repeats | Time |
| --- | --- | --- | --- | --- | --- | --- |
| 1 | 1 | 3 of 7 | none usable | 12 | 8 | 26 minutes |
| 1 | 2 (does not count) | 5 of 7 | 1270 to 1350 K | 3 | 0 | stopped at the limit of 40 minutes |
| 1 | 3 (does not count) | 3 of 7 | 1306 to 1350 K | 9 | 4 | 23 minutes |
| 2 | 1 | 6 of 7 | 1306 to 1350 K | 8 | 3 | 16 minutes |
| 2 | 2 | 2 of 7 | 1350 to 1440 K, wrong | 7 | 2 | 17 minutes |
| 2 | 3 | 5 of 7 | 1275 to 1350 K | 6 | 1 | 13 minutes |
| 3 | 1 | 7 of 7 | 1306 to 1350 K | 9 | 5 | 18 minutes |
| 3 | 2 | 7 of 7 | 1300 to 1325 K | 6 | 2 | 21 minutes |
| 3 | 3 | 7 of 7 | 1306 to 1350 K | 9 | 3 | 23 minutes |

Two campaigns of round 1 do not count for or against the model: at first CLIO
offered agent A neither the tools of `chronolog-mcp` nor those of the runner,
and in seed 3 a request of agent C to the model server also timed out. A
setting of CLIO was changed after that, and it did not happen again.

What changed between the rounds, and why:

- **After round 1** the task told the agents to always set `kind`, to read
  each other's plans and to stop at a conclusion. Before, they left out the
  kind of some records, worked alone, and one repeated the same search for 21
  minutes after the goal was reached. The `sharing` check began to count
  plans, and reaching the time limit became a failure.
- **After round 2** the task told them to write the finding of their own last
  run before they stop. Four runs had been left without one. The `audit` check
  began to accept a narrower range inside the conclusion. The model was
  updated to a newer release, and its server got other settings. So round 3
  does not show which of the changes helped.

In the wrong campaign of round 2 an agent had the samples of a run that melted
and wrote that it froze. Another agent and the auditor noticed.

These are three passes in a row with one model, not a success rate. The agents
still repeat work: with fixed rules six runs are usually enough. A campaign
reads 5 to 13 million tokens; the one that hit the limit read 85 million. Most
of the time goes to the model, and the simulations take about twice as long as
without it, because both share the host. The agents' reads and writes in
ChronoLog add up to less than 20 seconds per campaign in round 3. That leaves
out the time they chose to wait for new records in `context_follow`: 6 to 15
minutes, added over all agents.

In these nine campaigns an agent could miss a record between two calls.
Unless a subscription has a `from`, `context_follow` begins at the frontier,
some seconds behind the clock, and leaves out records with an earlier time. No
agent ever gave a `from`, because the tool's description did not mention it.
In round 3, seed 3, agent C missed a finding that was stored between its last
read and its next `context_follow`, was told three times that nothing new had
come, and ran a temperature that the finding had already ruled out.

Two later campaigns with seed 1 used a `chronolog-mcp` whose description
explains `from`. The agents then gave one in every subscription:

| Campaign | Checks | Range | Runs | Repeats | Time |
| --- | --- | --- | --- | --- | --- |
| `--thinking low` | 6 of 7 | 1300 to 1350 K | 5 | 1 | 16 minutes |
| ChronoLog in seven containers | 7 of 7 | 1306 to 1350 K | 9 | 3 | 27 minutes |

The first one failed `resume`: the goal was reached before agent B started a
second run, so its session was never ended. Until then the demo ended it in
the second run; now it does so in the first. No campaign with a model has been
run with that yet, only scripted ones.

### With and without shared records

Five pairs of campaigns with the same model on 2026-12-29, made with
`compare.py` and the `chronolog-mcp` whose description explains `from`. In
each pair the three agents either shared one chronicle, or each had its own.
Nobody was interrupted, and there was no auditor.

| Seed | Runs, shared | Runs, separate | Repeats, shared | Repeats, separate | Minutes, shared | Minutes, separate |
| --- | --- | --- | --- | --- | --- | --- |
| 1 | 6 | 11 | 3 | 5 | 11 | 18 |
| 2 | 6 | 10 | 2 | 2 | 12 | 24 |
| 3 | 8 | 12 | 3 | 8 | 25 | 34 |
| 4 | 9 | 10 | 1 | 5 | 12 | 24 |
| 5 | 6 | 10 | 0 | 2 | 23 | 26 |
| Sum | 35 | 53 | 9 | 22 | 83 | 126 |

With shared records the agents needed fewer runs in all five pairs, and all
five campaigns ended with a right range. Of the 15 separate agents 14 found a
right range; one took an undecided run for a frozen one and was wrong.

The separate campaign of seed 2 is a second try. In the first one agent C
guessed the names of the other chronicles, read them and left notes there, so
the agents were not separate. The names are random now, and `compare.py`
leaves out a pair in which that happens.

What this does not show:

- Three separate agents give three answers, three agents that share give one.
  Sharing saves the work that agents do twice when they do not know of each
  other. It does not make three agents cheaper than one: a separate agent
  used 3.5 runs on average, the three that share 7.
- The first right range came hardly earlier with shared records, after 13
  minutes on average instead of 14, and in two of the five pairs later. The
  agents start at the same time, and in three of the five campaigns all three
  began with 1350 K.
- In seed 4 agent B tried 1450, 1550, 1650 and 1680 K, although every one of
  them melted. That was the model's mistake; those runs could not help.
- Five pairs with one model and one problem are few.

### With and without task claims

Five pairs of campaigns with the same model on 2027-01-01, made with
`compare.py --arms shared claims`. The three agents shared one chronicle in
both. The software was newer than for the pairs above (llama-server build
13729, version 2.3.0 of `mcp`, changes to the demo and `chronolog-mcp`, and
the model reached without Unsloth Studio), so compare the two columns of each
measure with each other and not with the tables above.

| Seed | Runs, shared | Runs, claims | Repeats, shared | Repeats, claims | Minutes to a right range, shared | Minutes, claims |
| --- | --- | --- | --- | --- | --- | --- |
| 1 | 7 | 4 | 1 | 0 | 20.1 | 13.6 |
| 2 | 5 | 5 | 1 | 0 | 9.9 | 6.2 |
| 3 | 6 | 3 | 1 | 0 | 15.6 | 16.8 |
| 4 | 4 | 4 | 1 | 0 | 10.9 | 14.2 |
| 5 | 5 | 8 | 1 | 0 | 8.3 | 15.6 |
| All | 27 | 24 | 5 | 0 | mean 13.0 | mean 13.3 |

All ten campaigns ended with a right range, and no campaign with claims had a
clash.

- **Claims stopped the repeats.** Each campaign without them ran one
  temperature twice, 956 simulation seconds in all. With them no run was
  within 5 K of an earlier one.
- **No saving of runs was shown.** The sum is 3 lower, but by pair the runs
  fell twice, stayed the same twice and rose once.
- **It was not faster.** The agents needed 15 rounds instead of 12 (the most
  runs of one agent, summed), read 25.7 million tokens instead of 22.2, and
  wrote 386 thousand instead of 355 thousand.
- **A refused agent did not try the neighbouring temperature.** Nine of the 12
  refusals were followed by another request from the same agent, for a
  temperature 40 to 200 K away and not a neighbouring step; after the other
  three the agent asked for no further run. In seed 5 a refused agent ran 1550
  K while 1350 K, which melted, was still running.
- **Some refused agents waited.** With claims 4 of 15 agents ran nothing, none
  without. Three had been refused, waited for the holder's result and then
  found the goal reached. The fourth was still reading samples when another
  agent wrote the conclusion.
- The outcome records lie in the agents' chronicle, in the story
  `task.outcomes`. Some agents saw its name, and none opened it.

### Agents that claim by themselves

One campaign with the same model on 2027-01-01, made with
`demo.py --agent-claims`: the agents claimed their temperatures and the runner
did not. It is one campaign, so it shows what can happen and not how often.

Six of the 7 checks held. `findings` failed: agent a's finding for its 1305 K
run says `freezes`, and the run's energy trend of -0.0080 counts as
`undecided`. The agent wrote that the run froze weakly, close to the melting
point, and ended its task claim as `done` with that finding. A task claim says
who did the work and where the record is, not that the record is right. The
range, 1275 to 1350 K, overlaps the reference.

| Counted by `claim_use.py` | |
| --- | ---: |
| Runs | 6 |
| Runs with a claim before them | 6 |
| Runs within 5 K of an earlier one | 0 |
| Refused claims (`held`) | 2 |
| Task claims never ended | 0 |
| Calls with a number the agent was not given, `unknown` answers | 0, 0 |
| `context_task_claim`: `start`, `held`, `already_yours`, `invalid_argument` | 6, 2, 1, 1 |
| `context_task_end`: `ended`, `invalid_argument` | 6, 2 |
| `context_task_extend`, `context_tasks` | 0, 6 |

- **The model claimed and ended its claims.** All six runs were claimed first
  and all six claims ended as `done`, also the claim of the run that was stopped
  early.
- **A refused agent did not try the neighbouring temperature**, as in the
  pairs above: one went from 1350 to 1525 K, the other from 1175 to 1260 K.
- **An interrupted agent went on with its run.** The new session of agent b
  claimed 1350 K again, got `already_yours` with the number, and did not submit
  the run a second time.
- **Three calls were wrong at first.** One claim passed both `task` and `type`,
  and two `done` calls left out `event_id`. In each case the agent's next call
  of that tool was right.

The agents had the prompt's lines and the tool descriptions. The plugin's skill
was not loaded, so the campaign says nothing about it. In the pairs above the
runner made the claims, and this campaign also had the interruption and the
auditor, so its time, tokens and number of runs cannot be compared with theirs.

### Task claims and lock files

[`lock_file_comparison.py`](../../../../client/python/examples/lock_file_comparison.py)
runs the same cases without a model, with task claims and with a lock file that
is created exclusively. The
[guide](../../../../docs/versioned_docs/version-3.12.0/user-guide/dividing-work.md#task-claims-and-lock-files)
has the results. A lock file with an end time did as well as a claim when two
ask at once and when a task is already finished, and freed the task of a killed
holder sooner.

## The reference

`reference.json` holds 15 runs: five temperatures with three seeds each, for
100 ps in a larger box (20,736 atoms). `reference.py` makes them again and
takes the same `--lammps-python`.

- The energy trend is the slope of the potential energy after the first 8 ps,
  divided by the number of unit cells in the cross-section of the box. The
  surface between solid and liquid grows with that number, so runs in boxes
  of different size can be compared.
- A trend counts when it is larger than twice the spread between seeds. A
  demo run has a smaller box and scatters more, so its threshold is 1.5 times
  as large. Smaller trends are `undecided`.
- The reference range goes from the highest temperature up to which every run
  froze to the lowest temperature from which every run melted.

## Files

| File | Content |
| --- | --- |
| `demo.py` | starts everything, ends B's session, prints the checks |
| `runner.py`, `simulation.py`, `in.copper` | the four run tools, and LAMMPS |
| `recorder.py` | the process that writes the runs to ChronoLog |
| `scripted.py`, `clio.py` | the agents without a model, and with one |
| `prompts.py` | what the agents and the auditor are told |
| `check.py` | the checks |
| `reference.py`, `reference.json` | the reference runs |
| `distributed.py` | runs the campaign with ChronoLog in containers |
| `compare.py` | pairs of campaigns: shared against separate records, or without against with task claims |
| `claim_use.py` | counts what the agents did with the task tools |
