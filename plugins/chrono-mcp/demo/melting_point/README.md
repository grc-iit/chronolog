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
ChronoLog servers. The exit code is 0 only if every check below holds.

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

| Check | It holds when |
| --- | --- |
| `range` | the last conclusion is 1 to 80 K wide and overlaps the reference range |
| `findings` | the last finding of each run is `undecided` or agrees with the run's energy trend |
| `links` | each conclusion links to a finding that froze at its lower end and one that melted at its upper end, and each finding links to its run |
| `audit` | the auditor gives the range of the last conclusion or a narrower one inside it, names a run with a finding for both ends of its range, and every run it names supports that range |
| `sharing` | some run lies in a range that its agent knew only from another agent's finding, or its agent took another temperature than the one another agent had planned in that range, and not the middle of its own range, where it would have gone alone. The agent had read the finding or the plan before |
| `resume` | agent B went on after its session was ended and did not repeat a run it had finished |
| `durable` | every record that ChronoLog acknowledged as durable is read back unchanged |

A finding or conclusion that a later record replaces does not count.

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

In all of these agent B's session was ended during its second run. A campaign
with seed 1 on one host, in which it was ended during the first run as it is
now, gave the same: 6 runs, 5 minutes, 1306 to 1350 K, 7 of 7 checks.

## Results with a model

Nine campaigns with Qwen4-35B-A3B (Unsloth's UD-Q4_K_XL) in CLIO 0.9.7.8 on
one host, which also ran the model. The checks are those of the table above:

| Round | Seed | Checks | Range | Runs | Repeats | Time |
| --- | --- | --- | --- | --- | --- | --- |
| 1 | 1 | 4 of 7 | none usable | 12 | 8 | 26 minutes |
| 1 | 2 | 5 of 7 | 1270 to 1350 K | 3 | 0 | stopped at the limit of 40 minutes |
| 1 | 3 | 4 of 7 | 1306 to 1350 K | 9 | 4 | 23 minutes |
| 2 | 1 | 6 of 7 | 1306 to 1350 K | 8 | 3 | 16 minutes |
| 2 | 2 | 2 of 7 | 1350 to 1440 K, wrong | 7 | 2 | 17 minutes |
| 2 | 3 | 5 of 7 | 1275 to 1350 K | 6 | 1 | 13 minutes |
| 3 | 1 | 7 of 7 | 1306 to 1350 K | 9 | 5 | 18 minutes |
| 3 | 2 | 7 of 7 | 1300 to 1325 K | 6 | 2 | 21 minutes |
| 3 | 3 | 7 of 7 | 1306 to 1350 K | 9 | 3 | 23 minutes |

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
ChronoLog add up to less than 20 seconds per campaign in round 3.

In these nine campaigns an agent could miss a record between two calls.
`context_follow` begins at the present unless a subscription has a `from`, and
no agent ever gave one, because the tool's description did not mention it. In
round 3, seed 3, agent C read the story, missed a finding that was stored just
then, was told three times that nothing new had come, and ran a temperature
that the finding had already ruled out.

Two later campaigns with seed 1 used a `chronolog-mcp` whose description
explains `from`. The agents then gave one in every subscription:

| Campaign | Checks | Range | Runs | Repeats | Time |
| --- | --- | --- | --- | --- | --- |
| `--thinking low` | 6 of 7 | 1300 to 1350 K | 5 | 1 | 16 minutes |
| ChronoLog in seven containers | 7 of 7 | 1306 to 1350 K | 9 | 3 | 27 minutes |

The first one failed `resume`: the goal was reached before agent B started a
second run, so its session was never ended. Until then the demo ended it in
the second run; now it does so in the first.

### With and without shared records

Five pairs of campaigns with the same model on 2026-12-29, made with
`compare.py`. In each pair the three agents either shared one chronicle, or
each had its own and knew nothing of the others. Nobody was interrupted, and
there was no auditor.

| Seed | Runs, shared | Runs, separate | Repeats, shared | Repeats, separate | Minutes, shared | Minutes, separate |
| --- | --- | --- | --- | --- | --- | --- |
| 1 | 6 | 11 | 3 | 5 | 11 | 18 |
| 2 | 6 | 10 | 2 | 6 | 12 | 28 |
| 3 | 8 | 12 | 3 | 8 | 25 | 34 |
| 4 | 9 | 10 | 1 | 5 | 12 | 24 |
| 5 | 6 | 10 | 0 | 2 | 23 | 26 |
| Sum | 35 | 53 | 9 | 26 | 83 | 130 |

With shared records the agents needed fewer runs in all five pairs, and all
five campaigns ended with a right range. Of the 15 separate agents 14 found a
right range; one stopped without a conclusion.

What this does not show:

- Three separate agents give three answers, three agents that share give one.
  Sharing saves the work that agents do twice when they do not know of each
  other. It does not make three agents cheaper than one: a separate agent
  used 3.5 runs on average, the three that share 7.
- The first right range came only a little earlier with shared records, after
  13 minutes on average instead of 16, and in two of the five pairs later.
  The agents start at the same time, and in three of the five campaigns all
  three began with 1350 K.
- In seed 4 agent B tried 1450, 1550, 1650 and 1680 K, although every one of
  them melted. That was the model's mistake; those runs could not help.
- Five pairs with one model and one problem are few.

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
| `compare.py` | agents that share their records against agents that do not |
