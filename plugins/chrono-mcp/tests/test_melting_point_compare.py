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
