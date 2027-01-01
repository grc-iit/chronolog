"""Check the comparison of agents that share ChronoLog with agents that do not."""

import json
from pathlib import Path
import sys

import pytest


HERE = Path(__file__).resolve().parent
sys.path[:0] = [str(HERE.parent / "demo"), str(HERE)]

from melting_point import compare
from melting_point.compare import plan, row, table
from test_melting_point_check import REFERENCE, good


def test_order_alternates():
    assert plan(3, 1) == [("shared", 1), ("separate", 1), ("separate", 2), ("shared", 2), ("shared", 3),
                          ("separate", 3)]


def one(arm, seed, runs, right, **values):
    return {"arm": arm, "seed": seed, "technical": [], "unfinished": [], "ranges": 1 if arm == "shared" else 3, "runs": runs,
            "right": right, "conclusions": right, "runs_until_right": runs if right else None,
            "core_seconds": 400 * runs, "rounds": 2, "repeated_temperatures": 0, "tokens_input": 1000, "tokens_output": 10, **values}


def pairs(count, shared=(6, 1), separate=(12, 3)):
    return [entry for seed in range(1, count + 1) for entry in (one("shared", seed, *shared),
                                                                one("separate", seed, *separate))]


@pytest.mark.parametrize("shared,separate,text", [
    ((6, 1), (12, 3), "Sharing saved 30 of 60 runs."),
    ((6, 1), (12, 0), "Sharing saved 30 of 60 runs."),
    ((12, 1), (12, 3), "Sharing did not save runs."),
    ((13, 1), (12, 3), "Sharing did not save runs."),
    ((6, 0), (12, 1), "Sharing used 30 fewer of 60 runs, but was right less often."),
    ((12, 0), (12, 1), "Sharing did not save runs, and was right less often."),
])
def test_verdicts(shared, separate, text):
    assert text in table(pairs(5, shared, separate)).splitlines()


def test_a_technical_campaign_removes_its_pair_and_is_named():
    rows = pairs(3)
    rows[3]["technical"] = ["agent-b-session-1: web_search was offered"]
    text = table(rows)
    assert "Sharing saved 12 of 24 runs." in text
    assert "Seed 2 is left out: separate: agent-b-session-1: web_search was offered" in text


def test_separate_agents_that_reach_each_others_records_do_not_count():
    made = good()
    made.update(arm="separate", chronicles={"agent-a": "melting-1", "agent-b": "melting-2", "agent-c": "melting-3"})
    assert row(made, REFERENCE)["technical"] == []
    call = {"agent": "agent-c", "session": "c-1", "tool": "context_list", "started_at_ns": 1, "finished_at_ns": 2,
            "arguments": {"chronicle": "melting-1"}, "answer": {"verdict": "ok", "chronicle": "melting-1", "stories": []}}
    made["calls"] += [call, call]
    assert row(made, REFERENCE)["technical"] == ["agent-c reached the chronicle of agent-a"]
    assert made["technical"] == []


def test_an_auditor_may_read_the_shared_chronicle():
    made = good()
    made["calls"].append({"agent": "auditor", "session": "auditor", "tool": "context_list", "started_at_ns": 1,
                          "finished_at_ns": 2, "arguments": {}, "answer": {"verdict": "ok", "chronicle": "melting"}})
    assert row(made, REFERENCE)["technical"] == []


def test_an_unfinished_campaign_stays_and_counts_as_not_right():
    rows = pairs(5)
    rows[0]["unfinished"] = ["agent-b-session-2 did not finish in 2400 s"]
    text = table(rows)
    assert "Sharing used 30 fewer of 60 runs, but was right less often." in text
    assert "Seed 1 failed: shared: agent-b-session-2 did not finish in 2400 s" in text


def test_a_saved_campaign_tells_whether_it_finished():
    assert row(good(), REFERENCE)["unfinished"] == []
    assert row(dict(good(), unfinished=["late"]), REFERENCE)["unfinished"] == ["late"]


def test_a_pair_with_one_campaign_is_left_out():
    text = table(pairs(2)[:3])
    assert "Seed 2 is left out: separate: no finished campaign" in text and "Sharing saved 6 of 12 runs." in text


@pytest.mark.parametrize("count,few", [(1, True), (4, True), (5, False)])
def test_fewer_than_five_pairs_says_so(count, few):
    lines = table(pairs(count)).splitlines()
    assert any(line.startswith(f"{count} pair") and "too few" in line for line in lines) == few


def test_no_pair_at_all():
    assert "There is no complete pair to compare." in table([one("shared", 1, 6, 1)])


def test_a_separate_campaign_has_three_answers():
    [line] = [line for line in table(pairs(1, separate=(12, 2))).splitlines() if line.startswith("separate")]
    assert "2 of 3" in line


def test_a_campaign_that_was_never_right_shows_no_number():
    [line] = [line for line in table(pairs(1, shared=(6, 0))).splitlines() if line.startswith("shared")]
    assert line.split()[:4] == ["shared", "1", "6", "-"]


def test_row_of_a_campaign():
    made = row(good(), REFERENCE)
    assert (made["arm"], made["seed"], made["ranges"], made["runs"], made["right"], made["technical"]) == (
        "shared", 1, 1, 6, 1, [])


def test_the_command_runs_every_campaign_without_interruption_and_audit(monkeypatch, tmp_path, capsys):
    monkeypatch.setenv("WORK_DIR", str(tmp_path))
    asked = []

    def execute(args, settings, finish):
        asked.extend(settings)
        return finish([dict(good(), arm=entry["arm"], seed=entry["seed"]) for entry in settings], REFERENCE)
    monkeypatch.setattr(compare, "execute", execute)
    assert compare.main(["--lammps-python", "/x", "--pairs", "1", "--seed", "4"]) == 0
    assert asked == [{"arm": arm, "seed": 4, "interrupt": False, "audit": False} for arm in ("shared", "separate")]
    assert "Sharing did not save runs." in capsys.readouterr().out


def test_saved_campaigns_can_be_compared_later(tmp_path, monkeypatch, capsys):
    monkeypatch.setattr(compare, "load_reference", lambda: REFERENCE)
    for number, arm in enumerate(("shared", "separate")):
        (tmp_path / f"run/{number}").mkdir(parents=True)
        (tmp_path / f"run/{number}/campaign.json").write_text(json.dumps(dict(good(), arm=arm)))
    assert compare.main(["--read", str(tmp_path)]) == 0
    assert "1 pair" in capsys.readouterr().out
    (tmp_path / "empty").mkdir()
    assert compare.main(["--read", str(tmp_path / "empty")]) == 1


def test_arms_shared_and_claims_and_clashes_fail(monkeypatch, tmp_path, capsys):
    assert plan(2, 1, ("shared", "claims")) == [
        ("shared", 1), ("claims", 1), ("claims", 2), ("shared", 2)]
    rows = [one("shared", 1, 8, 1, ranges=1, clashes=2, redone=0, refused=0, repeated_seconds=200),
            one("claims", 1, 6, 1, ranges=1, clashes=0, redone=0, refused=2, repeated_seconds=0)]
    text = table(rows, ("shared", "claims"))
    assert "Sharing" not in text
    assert "claims" in text and "shared" in text
    assert "2 fewer of 8 runs" in text

    rows[1]["clashes"] = 1
    bad = table(rows, ("shared", "claims"))
    assert "clash" in bad.lower()

    monkeypatch.setenv("WORK_DIR", str(tmp_path))
    monkeypatch.setattr(compare, "load_reference", lambda: REFERENCE)
    repeated = _with_claims(good())
    first, again = repeated["runs"][0], repeated["runs"][-1]
    again.update(temperature_k=first["temperature_k"], task=first["task"])
    # One after the other, and the first is complete: only the rule on clashes objects.
    assert first["state"] == "completed" and first["ended_at_ns"] < again["started_at_ns"] and "after" not in again
    made = row(repeated, REFERENCE)
    assert (made["clashes"], made["claims_problems"], made["technical"]) == (1, [], [])
    for number, campaign in enumerate((dict(good(), arm="shared"), repeated)):
        (tmp_path / f"c/{number}").mkdir(parents=True)
        (tmp_path / f"c/{number}/campaign.json").write_text(json.dumps(campaign))
    assert compare.main(["--arms", "shared", "claims", "--read", str(tmp_path / "c")]) == 1
    printed = capsys.readouterr().out.splitlines()
    assert "Seed 1 failed: claims: 1 clash" in printed
    assert "Comparison failed: claims had clashes." in printed


def _with_claims(campaign):
    made = dict(campaign, arm="claims", runs=[dict(run) for run in campaign["runs"]])
    for number, run in enumerate(made["runs"], 1):
        run["claim_number"] = number
        run["task"] = f"melt/temperature_k={int(round(run['temperature_k'] / 5) * 5)}"
    return made


def test_claims_arm_allows_shared_chronicle():
    assert row(_with_claims(good()), REFERENCE)["technical"] == []


def test_unknown_claim_refusal_makes_pair_technical():
    shared = dict(good(), arm="shared")
    claims = _with_claims(good())
    drop = [r["run"] for r in claims["runs"] if r["agent"] == "agent-c"][-1:]
    claims["runs"] = [r for r in claims["runs"] if r["run"] not in drop]
    claims["records"] = [r for r in claims["records"] if r["attributes"].get("run") not in drop]
    at = claims["runs"][-1]["ended_at_ns"]
    for n in range(3):
        claims["calls"].append({
            "agent": "agent-c", "session": "c-1", "tool": "submit_run",
            "started_at_ns": at + n, "finished_at_ns": at + n + 1,
            "arguments": {"temperature_k": 1300},
            "answer": {"refused": "The run was not started because the task claim could not be checked.",
                       "reason": "unknown"}})
    rows = [row(c, REFERENCE) for c in (shared, claims)]
    assert rows[0]["technical"] == []
    assert rows[1]["technical"]
    text = table(rows, ("shared", "claims"))
    assert "Seed 1 is left out" in text
    assert "There is no complete pair to compare." in text
    assert "fewer" not in text


def test_a_claims_campaign_that_fails_its_checks_is_not_right():
    rows = [entry for seed in range(1, 6) for entry in (
        one("shared", seed, 12, 1, ranges=1), one("claims", seed, 6, 1, ranges=1, clashes=0, claims_problems=[]))]
    rows[1]["claims_problems"] = ["agent-a-1 has no claim number"]
    lines = table(rows, ("shared", "claims")).splitlines()
    assert "Seed 1 failed: claims: agent-a-1 has no claim number" in lines
    assert "claims used 30 fewer of 60 runs than shared, but was right less often." in lines
    assert "Comparison failed: claims did not pass their checks." in lines


def test_a_failed_claims_check_is_named_when_the_pair_is_left_out():
    rows = [one("shared", 1, 8, 1, ranges=1), one("claims", 1, 6, 1, ranges=1, claims_problems=["no number"])]
    rows[0]["technical"] = ["broke off"]
    lines = table(rows, ("shared", "claims")).splitlines()
    assert "Seed 1 is left out: shared: broke off" in lines
    assert "Seed 1 failed: claims: no number" in lines
    assert "Comparison failed: claims did not pass their checks." in lines


def test_compare_refuses_claims_campaign_without_claim_numbers(tmp_path, monkeypatch, capsys):
    shared = dict(good(), arm="shared")
    claims = dict(good(), arm="claims")  # no claim_number or task on runs
    rows = [row(c, REFERENCE) for c in (shared, claims)]
    assert any("has no claim number" in reason for reason in rows[1]["claims_problems"])
    text = table(rows, ("shared", "claims"))
    lines = text.splitlines()
    assert any(line.startswith("Seed 1 failed: claims: ") and "has no claim number" in line for line in lines)
    assert "Comparison failed: claims did not pass their checks." in lines
    assert "left out" not in text and "clash" not in text.split("ranges right")[1]

    monkeypatch.setattr(compare, "load_reference", lambda: REFERENCE)
    for number, made in enumerate((shared, claims)):
        (tmp_path / f"c/{number}").mkdir(parents=True)
        (tmp_path / f"c/{number}/campaign.json").write_text(json.dumps(made))
    assert compare.main(["--arms", "shared", "claims", "--read", str(tmp_path / "c")]) == 1
    assert "has no claim number" in capsys.readouterr().out
