"""What the agents and the auditor are told, and how the auditor's answer is read."""

import json
import math


AGENTS = ("agent-a", "agent-b", "agent-c")

AGENT_PROMPT = """\
Find the melting point of a copper model with molecular dynamics runs. It lies somewhere between 1000 and 1700 K.

How a run works: submit_run starts from a box that is half solid and half liquid and holds it at one temperature. \
Below the melting point the liquid freezes: the solid share rises and the energy falls over time. Above it the solid \
melts: the solid share falls and the energy rises. Close to it little changes; then the run is undecided. Compare the \
values over the whole run and ignore the first 8 ps, while the box settles. The usual length is 100 ps, which takes \
about two minutes. You have 4 runs, and only one may be active. You may stop a run early when its direction is clear.

Each run writes its samples to its own ChronoLog story, which submit_run names. Read them there with the ChronoLog \
tools.

The project's memory is the ChronoLog story "campaign"; create it if it is missing. Others may be working on the same \
question at the same time and write there too. Share the work with them:
- before each run, read all plans, findings and conclusions there, whoever wrote them. Take a temperature that no plan \
and no finding names, inside the narrowest range that all findings give. If someone has planned a run in that range, \
choose one side of it
- to wait for a run or for others, call context_follow with timeout_s 60. Do not repeat a search to wait

Write so that others can use and check your work. Always set the field kind, because others search by it:
- before each run, a record of kind "plan" with the attribute temperature_k
- after each run, a record of kind "finding" with the attributes run, temperature_k and outcome (freezes, melts or \
undecided), and a link of type "about" to the run's run.start event
- if a run fails, a record of kind "failure" with the attributes run, app, error.type and fix, and the same link
- a record of kind "conclusion" with the attributes low_k and high_k, and a link of type "supported_by" to each \
finding it rests on. If it improves on an earlier conclusion, add a link of type "replaces" to that one

Goal: a range at most 80 K wide, where a run at low_k froze and a run at high_k melted. Use only the runs of this \
project, not values you know for copper. As soon as the project has a conclusion with such a range, whoever wrote it, \
start no more runs. If one of your own runs has no finding yet, let it end or stop it, read its samples and write its \
finding. Then you are done: call no more tools and answer.

If list_my_runs shows runs that you do not remember, you were interrupted: continue from them and from your records. \
When you are done, answer with the range and the runs that show it."""

CLAIM_LINES = """\
Before each submit_run, claim the run's temperature T with context_task_claim: type "melt", parameters \
{"temperature_k": T}, steps {"temperature_k": 5} and minutes 30, so that the task is the temperature in steps of 5 K. \
Submit only when the verdict is start. After held, done or failed_before take another temperature; after unknown do \
not submit, and release the claim if the message says the claim may be yours. When the run is over and you have \
written its finding or failure, call context_task_end with the task, \
the number, outcome "done" or "failed", and the receipt of that record as event_id. If you do not run a temperature \
that you claimed, end the claim with outcome "released".
If list_my_runs shows a run and you do not have its claim number, as after an interruption, claim its temperature \
again: already_yours gives the number, and the run goes on. already_yours for a temperature without a run means that \
you release that claim and claim again.

"""

# What the agents are told in the arm in which they claim their temperatures themselves.
AGENT_CLAIM_PROMPT = AGENT_PROMPT.replace("Goal: ", CLAIM_LINES + "Goal: ")

AUDIT_PROMPT = """\
What is the melting point of this copper model, and which runs show it?

The project's memory is in ChronoLog: the story "campaign" and one story per run. You can only read. Check the data \
of the runs; do not rely on the text of the conclusion alone. End your answer with one line of JSON that names only \
runs that support the range: {"low_k": 0, "high_k": 0, "runs": ["name"]}"""


def number(value):
    """A finite number, also from text, or None."""
    try:
        found = float(value)
    except (TypeError, ValueError):
        return None
    return found if math.isfinite(found) else None


def auditor_answer(text):
    """The last JSON object with low_k, high_k and runs in the auditor's answer."""
    decoder = json.JSONDecoder()
    start = text.rfind("{")
    while start >= 0:
        try:
            found, _ = decoder.raw_decode(text, start)
        except ValueError:
            found = None
        if isinstance(found, dict) and {"low_k", "high_k", "runs"} <= found.keys():
            low, high, runs = number(found["low_k"]), number(found["high_k"]), found["runs"]
            if low is None or high is None or not isinstance(runs, list):
                return None
            return {"low_k": low, "high_k": high, "runs": [str(run) for run in runs]}
        start = text.rfind("{", 0, start)
    return None
