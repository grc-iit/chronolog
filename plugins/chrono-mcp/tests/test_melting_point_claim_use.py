"""Check the counting of what agents did with the task claim tools in a campaign."""

from pathlib import Path
import json
import os
import subprocess
import sys

import pytest

DEMO = Path(__file__).resolve().parents[1] / "demo"
sys.path.insert(0, str(DEMO))

from melting_point.claim_use import use


def claim(agent, at, temperature, verdict, number=None, until=10**6, **arguments):
    step = int(temperature / 5 + 0.5) * 5
    answer = {"verdict": verdict, "task": f"melt/temperature_k={step}", "number": number}
    if verdict in ("start", "already_yours"):
        answer["claim"] = {"number": number, "state": "held", "until": str(until)}
    return {"agent": agent, "session": f"{agent}-session-1", "tool": "context_task_claim", "started_at_ns": at,
            "finished_at_ns": at + 1, "arguments": arguments, "answer": answer}


def extend(agent, at, number, step, until):
    call = end(agent, at, number, step, "extended", tool="context_task_extend")
    call["answer"]["claim"] = {"number": number, "state": "held", "until": str(until)}
    return call


def end(agent, at, number, step, verdict="ended", outcome="done", tool="context_task_end"):
    return {"agent": agent, "session": f"{agent}-session-1", "tool": tool, "started_at_ns": at,
            "finished_at_ns": at + 1,
            "arguments": {"task": f"melt/temperature_k={step}", "number": number, "outcome": outcome},
            "answer": {"verdict": verdict}}


def submit(agent, at, temperature, run=None):
    return {"agent": agent, "session": f"{agent}-session-1", "tool": "submit_run", "started_at_ns": at,
            "finished_at_ns": at + 1, "arguments": {"temperature_k": temperature},
            "answer": {"run": run} if run else {"refused": "no"}}


def run(name, temperature, at):
    return {"run": name, "agent": name.rpartition("-")[0], "temperature_k": temperature, "started_at_ns": at}


def campaign():
    calls = [
        claim("agent-a", 10, 1350, "start", 1), submit("agent-a", 20, 1350, "agent-a-1"),
        end("agent-a", 30, 1, 1350),
        # Refused, then the refused step all the same, 2 K from the first run.
        claim("agent-b", 40, 1350, "held", 1), submit("agent-b", 50, 1348, "agent-b-1"),
        # Refused, then another claim and run. The claim of this one is never ended.
        claim("agent-b", 60, 1350, "done", 1), claim("agent-b", 70, 1200, "start", 2),
        submit("agent-b", 80, 1200, "agent-b-2"),
        # A wrong number, an extension of someone else's claim, and an unknown answer.
        end("agent-b", 90, 9, 1200, "refused"), end("agent-c", 91, 2, 1200, "refused", tool="context_task_extend"),
        claim("agent-c", 95, 1500, "unknown"),
        # Refused, and nothing more.
        claim("agent-c", 96, 1350, "held", 1),
    ]
    return {"runs": [run("agent-a-1", 1350, 20), run("agent-b-1", 1348, 50), run("agent-b-2", 1200, 80)],
            "calls": calls}


def test_the_counts_of_a_campaign():
    counts = use(campaign())
    assert counts["runs"] == 3
    assert counts["runs_with_a_claim_before_them"] == ["agent-a-1", "agent-b-2"]
    assert counts["runs_within_5_k_of_an_earlier_one"] == ["agent-b-1"]
    assert [(entry["agent"], entry["verdict"], entry["followed_by"]) for entry in counts["refusals"]] == [
        ("agent-b", "held", "ran the refused temperature"), ("agent-b", "done", "claimed another task"),
        ("agent-c", "held", "nothing more")]
    assert counts["claims_never_ended"] == ["agent-b: 2 melt/temperature_k=1200"]
    assert counts["wrong_numbers"] == [
        "agent-b: context_task_end of 9 melt/temperature_k=1200",
        "agent-c: context_task_extend of 2 melt/temperature_k=1200"]
    assert counts["unknown_answers"] == ["agent-c: context_task_claim"]
    assert counts["calls"] == {
        "context_task_claim": {"done": 1, "held": 2, "start": 2, "unknown": 1},
        "context_task_extend": {"refused": 1}, "context_task_end": {"ended": 1, "refused": 1}, "context_tasks": {}}


def test_a_claim_that_was_ended_or_given_for_another_step_does_not_count_for_a_run():
    calls = [claim("agent-a", 10, 1350, "start", 1), end("agent-a", 11, 1, 1350, outcome="released"),
             submit("agent-a", 20, 1350, "agent-a-1"), claim("agent-a", 30, 1300, "start", 2),
             submit("agent-a", 40, 1400, "agent-a-2"), claim("agent-a", 50, 1500, "already_yours", 3),
             submit("agent-a", 60, 1500, "agent-a-3")]
    counts = use({"runs": [run("agent-a-1", 1350, 20), run("agent-a-2", 1400, 40), run("agent-a-3", 1500, 60)],
                  "calls": calls})
    assert counts["runs_with_a_claim_before_them"] == []
    # already_yours is no permission to submit: the agent was never told to start that number.
    assert counts["started_although_the_answer_was_not_start"] == ["agent-a-3"]


def test_already_yours_does_not_take_away_an_earlier_start():
    calls = [claim("agent-a", 10, 1350, "start", 1), claim("agent-a", 11, 1350, "already_yours", 1)]
    counts = use({"runs": [run("agent-a-1", 1350, 20)], "calls": calls})
    assert counts["runs_with_a_claim_before_them"] == ["agent-a-1"]
    assert counts["started_although_the_answer_was_not_start"] == []


def test_the_start_of_one_claim_does_not_cover_already_yours_for_another():
    """The first claim ran out, and a lookup that failed left the second one held."""
    calls = [claim("agent-a", 10, 1350, "start", 1, until=15), claim("agent-a", 20, 1350, "unknown"),
             claim("agent-a", 22, 1350, "already_yours", 2)]
    counts = use({"runs": [run("agent-a-1", 1350, 30)], "calls": calls})
    assert counts["runs_with_a_claim_before_them"] == []
    assert counts["started_although_the_answer_was_not_start"] == ["agent-a-1"]


def test_a_claim_that_ran_out_before_the_run_does_not_count():
    calls = [claim("agent-a", 10, 1350, "start", 1, until=15), claim("agent-a", 10, 1200, "start", 2, until=15),
             extend("agent-a", 12, 2, 1200, until=50), claim("agent-a", 10, 1500, "start", 3, until=20)]
    runs = [run("agent-a-1", 1350, 20), run("agent-a-2", 1200, 30), run("agent-a-3", 1500, 20)]
    counts = use({"runs": runs, "calls": calls})
    assert counts["runs_with_a_claim_before_them"] == ["agent-a-2"]
    assert counts["started_although_the_answer_was_not_start"] == []


@pytest.mark.parametrize("answer", [{"verdict": "invalid_argument"}, {"verdict": "unbound"}, "the call failed"])
@pytest.mark.parametrize("step, followed", [(1350, "claimed the same task again"), (1200, "claimed another task")])
def test_a_claim_whose_answer_names_no_task_is_not_what_followed_a_refusal(step, followed, answer):
    wrong = claim("agent-b", 20, 1350, "invalid_argument", after=1)
    wrong["answer"] = answer
    counts = use({"runs": [], "calls": [claim("agent-b", 10, 1350, "held", 1), wrong,
                                        claim("agent-b", 30, step, "held", 1)]})
    assert counts["refusals"][0]["followed_by"] == followed


def test_the_command_reads_saved_campaigns(tmp_path):
    (tmp_path / "01").mkdir()
    (tmp_path / "01/campaign.json").write_text(json.dumps(campaign()))
    script = DEMO / "melting_point/claim_use.py"
    assert os.access(script, os.X_OK) and script.read_text().startswith("#!/usr/bin/")
    done = subprocess.run([sys.executable, script, tmp_path], capture_output=True, text=True, check=True)
    assert "runs with a claim before them: 2 of 3" in done.stdout
    assert "claims never ended: 1" in done.stdout
    assert "context_task_claim: 6 (done 1, held 2, start 2, unknown 1)" in done.stdout


@pytest.mark.parametrize("verdict", ["unknown", "done", "failed_before"])
def test_a_claim_that_an_answer_left_with_the_agent_may_be_ended_by_it(verdict):
    """The tool's message then tells the agent to end the claim, so that is not a wrong number."""
    kept = claim("agent-a", 10, 1350, verdict, 4)
    kept["answer"]["claim"] = {"number": 4, "state": "held"}
    counts = use({"runs": [], "calls": [kept, end("agent-a", 20, 4, 1350, outcome="released")]})
    assert counts["wrong_numbers"] == [] and counts["claims_never_ended"] == []
    counts = use({"runs": [], "calls": [kept]})
    assert counts["claims_never_ended"] == ["agent-a: 4 melt/temperature_k=1350"]


@pytest.mark.parametrize("verdict", ["unknown", "done", "failed_before", "held"])
def test_a_run_after_an_answer_that_was_not_start_is_listed_apart(verdict):
    """The claim may stay with the agent, but it was to submit only on start."""
    refused = claim("agent-a", 10, 1350, verdict, 4)
    refused["answer"]["claim"] = {"number": 4, "state": "held"}
    counts = use({"runs": [run("agent-a-1", 1350, 20)], "calls": [refused, submit("agent-a", 20, 1350, "agent-a-1")]})
    assert counts["runs_with_a_claim_before_them"] == []
    assert counts["started_although_the_answer_was_not_start"] == ["agent-a-1"]


def test_a_later_start_counts_and_an_earlier_one_does_not_cover_a_later_refusal():
    calls = [claim("agent-a", 10, 1350, "unknown"), claim("agent-a", 11, 1350, "start", 5),
             claim("agent-a", 30, 1200, "start", 6), claim("agent-a", 31, 1200, "unknown")]
    counts = use({"runs": [run("agent-a-1", 1350, 20), run("agent-a-2", 1200, 40)], "calls": calls})
    assert counts["runs_with_a_claim_before_them"] == ["agent-a-1"]
    assert counts["started_although_the_answer_was_not_start"] == ["agent-a-2"]
