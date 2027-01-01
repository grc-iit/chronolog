#!/usr/bin/python3
"""Count what the agents of a melting point campaign did with the task claim tools, from its campaign.json.

For the arm in which the agents claim themselves (demo.py --agent-claims).
"""

import argparse
from collections import Counter
import json
import math
from pathlib import Path
import sys


SAME_K = 5
TOOLS = ("context_task_claim", "context_task_extend", "context_task_end", "context_tasks")
REFUSALS = ("held", "done", "failed_before")


def _step(temperature):
    return math.floor(temperature / SAME_K + 0.5) * SAME_K


def _answer(call):
    """The answer of a tool, or an empty one when the call itself failed and gave only text."""
    return call["answer"] if isinstance(call["answer"], dict) else {}


def _temperature(task):
    """The temperature in a task name such as melt/temperature_k=1350, or None."""
    try:
        return float(str(task).partition("melt/temperature_k=")[2])
    except ValueError:
        return None


def _started(calls, agent, before):
    """The claims that an agent was told to start and had not ended when it did something, as
    {number: (task, until)}. The until is the newest that an answer gave; it may have passed."""
    started = {}
    for call in calls:
        if call["agent"] != agent or call["finished_at_ns"] > before:
            continue
        answer = _answer(call)
        verdict, claim = answer.get("verdict"), answer.get("claim") or {}
        if call["tool"] == "context_task_claim" and verdict == "start":
            started[answer.get("number")] = answer.get("task"), int(claim["until"])
        elif call["tool"] == "context_task_claim" and verdict == "already_yours" \
                or call["tool"] == "context_task_extend" and verdict == "extended":
            number = claim.get("number")
            if number in started:
                started[number] = started[number][0], int(claim["until"])
        elif call["tool"] == "context_task_end" and verdict == "ended":
            started.pop(call["arguments"].get("number"), None)
    return started


def _followed(calls, position, refusal):
    """What the agent did next after a refused claim."""
    step = _temperature(_answer(refusal).get("task"))
    for call in calls[position + 1:]:
        if call["agent"] != refusal["agent"]:
            continue
        if call["tool"] == "submit_run":
            temperature = call["arguments"].get("temperature_k")
            same = step is not None and temperature is not None and _step(temperature) == step
            return "ran the refused temperature" if same else "ran another temperature without a claim"
        # An answer without a task, as to wrong arguments or without a deployment, means that nothing was claimed.
        if call["tool"] == "context_task_claim" and _answer(call).get("task"):
            if call["arguments"].get("after"):
                return "claimed again with after"
            return "claimed the same task again" if _answer(call).get("task") == _answer(refusal).get("task") \
                else "claimed another task"
    return "nothing more"


def use(campaign):
    calls = sorted(campaign["calls"], key=lambda call: call["started_at_ns"])
    runs = sorted(campaign["runs"], key=lambda run: run["started_at_ns"])
    claimed, unallowed, near = [], [], []
    for position, run in enumerate(runs):
        task = f"melt/temperature_k={_step(run['temperature_k']):g}"
        answers = [_answer(call) for call in calls
                   if call["tool"] == "context_task_claim" and call["agent"] == run["agent"]
                   and call["finished_at_ns"] <= run["started_at_ns"] and _answer(call).get("task") == task]
        latest = answers[-1] if answers else {}
        named, until = _started(calls, run["agent"], run["started_at_ns"]).get(latest.get("number"), (None, 0))
        covered = named == task and until > run["started_at_ns"]
        # already_yours is no permission to submit, but it does not take away the start of its own number.
        if answers and latest.get("verdict") != "start" and not (latest.get("verdict") == "already_yours" and covered):
            unallowed.append(run["run"])
        elif covered:
            claimed.append(run["run"])
        if any(abs(run["temperature_k"] - earlier["temperature_k"]) <= SAME_K for earlier in runs[:position]):
            near.append(run["run"])
    refusals, wrong, unknown = [], [], []
    counts = {tool: Counter() for tool in TOOLS}
    given = {}
    for position, call in enumerate(calls):
        tool, agent, answer = call["tool"], call["agent"], _answer(call)
        if tool not in counts:
            continue
        verdict = answer.get("verdict", "error")
        counts[tool][verdict] += 1
        if verdict == "unknown":
            unknown.append(f"{agent}: {tool}")
        if tool == "context_task_claim":
            if verdict in REFUSALS:
                refusals.append({"agent": agent, "task": answer.get("task"), "verdict": verdict,
                                 "followed_by": _followed(calls, position, call)})
            # Some other answers leave the claim with the agent too, and their message tells it to end the claim.
            if verdict in ("start", "already_yours") or (answer.get("claim") or {}).get("state") == "held" \
                    and verdict in ("unknown", "done", "failed_before"):
                given[agent, answer.get("number")] = answer.get("task")
        elif tool in ("context_task_extend", "context_task_end"):
            number, task = call["arguments"].get("number"), call["arguments"].get("task")
            if given.get((agent, number)) != task:
                wrong.append(f"{agent}: {tool} of {number} {task}")
    ended = {(call["agent"], call["arguments"].get("number")) for call in calls
             if call["tool"] == "context_task_end" and _answer(call).get("verdict") == "ended"}
    never = [f"{agent}: {number} {task}" for (agent, number), task in given.items() if (agent, number) not in ended]
    return {"runs": len(runs), "runs_with_a_claim_before_them": claimed,
            "started_although_the_answer_was_not_start": unallowed, "runs_within_5_k_of_an_earlier_one": near,
            "refusals": refusals, "claims_never_ended": never, "wrong_numbers": wrong, "unknown_answers": unknown,
            "calls": {tool: dict(sorted(found.items())) for tool, found in counts.items()}}


def lines(counts):
    yield f"runs: {counts['runs']}"
    yield (f"runs with a claim before them: {len(counts['runs_with_a_claim_before_them'])} of {counts['runs']}"
           f" {counts['runs_with_a_claim_before_them']}")
    for name in ("started_although_the_answer_was_not_start", "runs_within_5_k_of_an_earlier_one",
                 "claims_never_ended", "wrong_numbers", "unknown_answers"):
        yield f"{name.replace('_', ' ').replace(' 5 k ', ' 5 K ')}: {len(counts[name])} {counts[name]}"
    yield f"refusals: {len(counts['refusals'])}"
    for entry in counts["refusals"]:
        yield f"  {entry['agent']}: {entry['task']} was {entry['verdict']}, then {entry['followed_by']}"
    for tool, verdicts in counts["calls"].items():
        shown = ", ".join(f"{verdict} {count}" for verdict, count in verdicts.items())
        yield f"{tool}: {sum(verdicts.values())}" + (f" ({shown})" if shown else "")


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path, help="a directory that --keep saved campaigns in, or one of them")
    args = parser.parse_args(argv)
    saved = sorted(args.directory.rglob("campaign.json"))
    for path in saved:
        print(f"{path.parent.name}:")
        for line in lines(use(json.loads(path.read_text(encoding="utf-8")))):
            print(f"  {line}")
    return 0 if saved else 1


if __name__ == "__main__":
    sys.exit(main())
