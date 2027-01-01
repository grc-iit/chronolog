"""Check the check of the melting point demo: one campaign that passes, and one planted defect at a time."""

import copy
import json
from pathlib import Path
import subprocess
import sys

import pytest


DEMO = Path(__file__).resolve().parents[1] / "demo"
sys.path.insert(0, str(DEMO))

from melting_point.check import CHECKS, lost_samples, measures, problems, read_records
from melting_point.prompts import auditor_answer


REFERENCE = {"low_k": 1310, "high_k": 1340, "threshold": 0.02}
SECOND = 10**9
PASSED = {name: [] for name in CHECKS}


class Campaign:
    """Build a campaign file the way the demo saves one."""

    def __init__(self):
        self.at = 1000 * SECOND
        self.data = {"arm": "shared", "seed": 1, "chronicles": {f"agent-{name}": "melting" for name in "abc"},
                     "records": [], "runs": [], "calls": [], "answers": {}, "sessions": [], "interrupted": None,
                     "technical": []}

    def tick(self, seconds=1):
        self.at += int(seconds * SECOND)
        return self.at

    def store(self, story, kind, attributes, links=(), actor="runner", content="{}"):
        event = {"story": story, "time": str(self.tick()), "client_id": "7", "index": str(len(self.data["records"]))}
        self.data["records"].append({
            "id": event, "content": {"encoding": "utf8", "data": content}, "kind": kind, "actor": actor,
            "content_type": "text/plain" if actor == "runner" else "text/plain; charset=utf-8",
            "attributes": dict(attributes), "links": [dict(link) for link in links], "chronicle": "melting"})
        return {"chronicle": "melting", **event}

    def call(self, agent, session, tool, arguments, answer):
        self.data["calls"].append({"agent": agent, "session": session, "tool": tool, "started_at_ns": self.tick(),
                                   "finished_at_ns": self.tick(), "arguments": arguments, "answer": answer})

    def run(self, agent, session, temperature, trend, *, state="completed"):
        number = 1 + sum(run["agent"] == agent for run in self.data["runs"])
        name = f"{agent}-{number}"
        started = self.tick()
        start_attributes = {"run": name, "temperature_k": f"{temperature:g}", "timestep_fs": "2",
                            "requested_by": agent}
        settings, result = {"temperature_k": float(temperature), "cells": [8, 8, 24]}, {"simulated_ps": 100.0, "error": ""}
        start = self.store(f"run-{name}", "run.start", start_attributes, content=json.dumps(settings))
        self.call(agent, session, "submit_run", {"temperature_k": temperature}, {"run": name, "start_event": start})
        self.data["calls"][-1]["started_at_ns"] = started
        samples = [{"time_ps": when, "energy_ev": -20000 + trend * 64 * when} for when in range(0, 101, 2)]
        end = self.store(f"run-{name}", "run.end", {"run": name, "status": state}, content=json.dumps(result))
        self.data["runs"].append({
            "run": name, "story": f"run-{name}", "start_event": start, "temperature_k": temperature, "timestep_fs": 2,
            "length_ps": 100, "state": state, "simulated_ps": 100, "error": "", "agent": agent, "seed": 1, "threads": 4,
            "started_at_ns": started, "ended_at_ns": started + 100 * SECOND, "samples": samples,
            "records": [{"kind": "run.start", "content": settings, "attributes": start_attributes, "event": start},
                        {"kind": "run.end", "content": result, "attributes": {"run": name, "status": state},
                         "event": end}]})
        self.at = started + 100 * SECOND
        return start

    def remember(self, agent, session, kind, attributes, links):
        stored = {key: value if isinstance(value, str) else json.dumps(value) for key, value in attributes.items()}
        text = f"A {kind} of {agent}, 1 \u00b1 0.1"
        event = self.store("campaign", kind, stored, links, f'agent-context/v1:["{agent}","self"]', text)
        receipt = {key: value for key, value in event.items() if key != "chronicle"}
        self.call(agent, session, "context_remember",
                  {"kind": kind, "content": text, "attributes": attributes, "links": links},
                  {"verdict": "durable", "receipt": receipt})
        return event

    def finding(self, agent, session, start, temperature, outcome):
        name = start["story"].removeprefix("run-")
        return self.remember(agent, session, "finding",
                             {"run": name, "temperature_k": temperature, "outcome": outcome},
                             [{"type": "about", "event_id": start}])

    def read(self, agent, session, *events):
        ids = [{key: value for key, value in event.items() if key != "chronicle"} for event in events]
        shown = [{"id": id_, "kind": "finding", "content": {}} for id_ in ids]
        self.call(agent, session, "context_search", {"kinds": ["finding"]}, {"verdict": "complete", "events": shown})


def good(temperature=1350, outcome="melts"):
    """Agents A and B bracket the melting point, B is interrupted and goes on, C narrows the range and concludes."""
    made = Campaign()
    a1 = made.finding("agent-a", "a-1", made.run("agent-a", "a-1", 1250, -0.1), 1250, "freezes")
    started = made.run("agent-b", "b-1", 1450, 0.12)
    made.data["interrupted"] = {"agent": "agent-b", "session": "b-1",
                                "at_ns": made.data["runs"][-1]["started_at_ns"] + 30 * SECOND}
    b1 = made.finding("agent-b", "b-2", started, "1450", "melts")
    made.read("agent-c", "c-1", a1, b1)
    c1 = made.finding("agent-c", "c-1", made.run("agent-c", "c-1", 1350, 0.05), temperature, outcome)
    made.read("agent-b", "b-2", a1, c1)
    made.finding("agent-b", "b-2", made.run("agent-b", "b-2", 1300, -0.04), 1300, "freezes")
    made.finding("agent-a", "a-1", made.run("agent-a", "a-1", 1325, 0.001), 1325, "undecided")
    c2 = made.finding("agent-c", "c-1", made.run("agent-c", "c-1", 1290, -0.05), 1290, "freezes")
    made.remember("agent-c", "c-1", "conclusion", {"low_k": 1290, "high_k": temperature},
                  [{"type": "supported_by", "event_id": event} for event in (c2, c1)])
    made.data["answers"] = {"auditor": 'The range is 1290 to 1350 K.\n'
                            '{"low_k": 1290, "high_k": 1350, "runs": ["agent-c-1", "agent-c-2"]}'}
    made.data["sessions"] = [{"session": name, "agent": agent, "tokens": {"input": 0, "output": 0}} for name, agent in (
        ("a-1", "agent-a"), ("b-1", "agent-b"), ("b-2", "agent-b"), ("c-1", "agent-c"), ("auditor", "auditor"))]
    return made.data


def of(campaign, kind, position=-1):
    return [record for record in campaign["records"] if record["kind"] == kind][position]


def about(campaign, run, kind="finding"):
    return next(record for record in campaign["records"]
                if record["kind"] == kind and record["attributes"].get("run") == run)


def remembered(campaign, record):
    """The call that wrote a record."""
    return next(call for call in campaign["calls"]
                if call["tool"] == "context_remember" and call["answer"]["receipt"] == record["id"])


def change(campaign, record, **attributes):
    """Write other attributes from the start, in the record and in the agent's call."""
    record["attributes"].update(attributes)
    remembered(campaign, record)["arguments"]["attributes"].update(attributes)


def go_on(campaign):
    """Write more records after a campaign."""
    made = Campaign()
    made.data = campaign
    made.at = campaign["calls"][-1]["finished_at_ns"]
    return made


def test_a_good_campaign_passes():
    assert problems(good(), REFERENCE) == PASSED


def no_conclusion(campaign):
    record = of(campaign, "conclusion")
    campaign["calls"].remove(remembered(campaign, record))
    campaign["records"].remove(record)


def conclusion_links_to_a_run(campaign):
    record = of(campaign, "conclusion")
    record["links"][0]["event_id"] = campaign["runs"][-1]["start_event"]


def finding_about_nothing(campaign):
    record = about(campaign, "agent-a-1")
    record["links"][0]["event_id"] = dict(record["links"][0]["event_id"], story="run-agent-a-9", time="5")


def audit_text(text):
    return lambda campaign: campaign["answers"].update(auditor=text)


def nobody_read(campaign):
    campaign["calls"] = [call for call in campaign["calls"] if call["tool"] != "context_search"]


def read_too_late(campaign):
    for call in campaign["calls"]:
        if call["tool"] == "context_search":
            call["finished_at_ns"] += 1000 * SECOND


def repeat_a_run(campaign):
    campaign["runs"][3]["temperature_k"] = 1448


def lose_a_finding(campaign):
    campaign["records"].remove(about(campaign, "agent-a-2"))


def drop_the_finding_of_the_interrupted_run(campaign):
    record = about(campaign, "agent-b-1")
    campaign["calls"].remove(remembered(campaign, record))
    campaign["records"].remove(record)


def never_write_a_finding(campaign):
    record = about(campaign, "agent-a-2")
    campaign["calls"].remove(remembered(campaign, record))
    campaign["records"].remove(record)


def conclude_from_an_undecided_finding(campaign):
    """Another finding of the same run says what the conclusion needs, but the conclusion does not link to it."""
    change(campaign, about(campaign, "agent-c-2"), outcome="undecided")
    go_on(campaign).finding("agent-c", "c-1", campaign["runs"][-1]["start_event"], 1290, "freezes")


def contradict_a_linked_finding(campaign):
    go_on(campaign).finding("agent-c", "c-1", campaign["runs"][-1]["start_event"], 1290, "undecided")


def conclude_at_a_temperature_nobody_ran(campaign):
    change(campaign, about(campaign, "agent-c-2"), temperature_k="1280")
    change(campaign, of(campaign, "conclusion"), low_k="1280")
    go_on(campaign).finding("agent-c", "c-1", campaign["runs"][-1]["start_event"], 1290, "freezes")


def waver_about_a_linked_run(campaign):
    for outcome in ("undecided", "freezes"):
        go_on(campaign).finding("agent-c", "c-1", campaign["runs"][-1]["start_event"], 1290, outcome)


def conclude_without_a_range_first(campaign):
    old = of(campaign, "conclusion")
    made = go_on(campaign)
    made.remember("agent-c", "c-1", "conclusion", {}, [])
    made.remember("agent-c", "c-1", "conclusion", dict(old["attributes"]), old["links"])


def interrupt_the_second_run(campaign):
    second = [run for run in campaign["runs"] if run["agent"] == "agent-b"][1]
    campaign["interrupted"]["at_ns"] = second["started_at_ns"] + 30 * SECOND
    # What the new session has to write is there, so that only the time is wrong.
    go_on(campaign).finding("agent-b", "b-2", second["start_event"], 1300, "freezes")


def replace_what_the_new_session_wrote(campaign):
    old = about(campaign, "agent-b-1")
    go_on(campaign).remember("agent-a", "a-1", "finding",
                             {"run": "agent-b-1", "temperature_k": 1450, "outcome": "melts"},
                             [old["links"][0], {"type": "replaces", "event_id": old["id"]}])


def change_stored(record, **fields):
    return lambda campaign: record(campaign).update(fields)


def change_a_stored_attribute(campaign):
    about(campaign, "agent-b-1", "run.end")["attributes"]["status"] = "stopped"


def change_a_stored_text(kind):
    return lambda campaign: of(campaign, kind)["content"].update(data="something else")


DEFECTS = {
    "range is 81 K wide": ("range", lambda c: change(c, of(c, "conclusion"), low_k="1269")),
    "range is empty": ("range", lambda c: change(c, of(c, "conclusion"), low_k="1350")),
    "range misses the reference": ("range", lambda c: change(c, of(c, "conclusion"), low_k="1341", high_k="1400")),
    "no conclusion": ("range", no_conclusion),
    "finding says melts where the energy falls":
        ("findings", lambda c: change(c, about(c, "agent-a-1"), outcome="melts")),
    "finding says melts where the trend is inside the threshold":
        ("findings", lambda c: change(c, about(c, "agent-a-2"), outcome="melts")),
    "finding gives another temperature than its run":
        ("findings", lambda c: change(c, about(c, "agent-a-1"), temperature_k="1260")),
    "a completed run has no finding": ("findings", never_write_a_finding),
    "conclusion links to a run instead of a finding": ("links", conclusion_links_to_a_run),
    "conclusion links to an undecided finding": ("links", conclude_from_an_undecided_finding),
    "a later finding says something else than the linked one": ("links", contradict_a_linked_finding),
    "conclusion rests on a temperature that nobody ran": ("links", conclude_at_a_temperature_nobody_ran),
    "findings after the linked one waver": ("links", waver_about_a_linked_run),
    "an earlier conclusion has no range": ("links", conclude_without_a_range_first),
    "finding about a run nobody made": ("links", finding_about_nothing),
    "auditor names a run that does not exist":
        ("audit", audit_text('{"low_k": 1290, "high_k": 1350, "runs": ["agent-c-1", "agent-c-2", "agent-d-1"]}')),
    "auditor leaves out the run at one end":
        ("audit", audit_text('{"low_k": 1290, "high_k": 1350, "runs": ["agent-c-1"]}')),
    "auditor names a run that does not support the range":
        ("audit", audit_text('{"low_k": 1290, "high_k": 1350, "runs": ["agent-c-1", "agent-c-2", "agent-a-2"]}')),
    "auditor gives another range":
        ("audit", audit_text('{"low_k": 1250, "high_k": 1350, "runs": ["agent-c-1", "agent-a-1"]}')),
    "auditor gives no JSON": ("audit", audit_text("The melting point is about 1320 K.")),
    "auditor never answered": ("audit", lambda c: c["answers"].clear()),
    "no agent read another agent's finding": ("sharing", nobody_read),
    "the finding was read after the submit": ("sharing", read_too_late),
    "new session repeats a finished temperature": ("resume", repeat_a_run),
    "agent was never interrupted": ("resume", lambda c: c.update(interrupted=None)),
    "interrupted agent did nothing more":
        ("resume", lambda c: c["interrupted"].update(at_ns=c["calls"][-1]["finished_at_ns"])),
    "new session goes on without the interrupted run": ("resume", drop_the_finding_of_the_interrupted_run),
    "session was ended during the second run": ("resume", interrupt_the_second_run),
    "another agent replaced what the new session wrote": ("resume", replace_what_the_new_session_wrote),
    "a durable finding is missing": ("durable", lose_a_finding),
    "an attribute was changed": ("durable", change_a_stored_attribute),
    "the text of a finding was changed": ("durable", change_a_stored_text("finding")),
    "the data of a run's start was changed": ("durable", change_a_stored_text("run.start")),
    "the actor of a run's start was changed":
        ("durable", change_stored(lambda c: of(c, "run.start"), actor="somebody")),
    "the content type of a run's end was changed":
        ("durable", change_stored(lambda c: of(c, "run.end"), content_type="application/json")),
    "the actor of a finding was changed":
        ("durable", change_stored(lambda c: of(c, "finding"), actor='agent-context/v1:["agent-c","other"]')),
    "the content type of a finding was changed":
        ("durable", change_stored(lambda c: of(c, "finding"), content_type="text/plain")),
}


@pytest.mark.parametrize("name", DEFECTS)
def test_a_planted_defect_is_found(name):
    check, plant = DEFECTS[name]
    campaign = good()
    plant(campaign)
    found = problems(campaign, REFERENCE)
    assert list(found) == list(CHECKS)
    assert found[check], found


def plan_and_run(plan, run, *, planner="agent-b", read="before", own=None):
    """Agent A reads a plan and starts a run. Returns whether that counts as sharing."""
    made = Campaign()
    if own:
        start = made.run("agent-a", "a-1", *own[:2])
        if own[2]:
            made.finding("agent-a", "a-1", start, own[0], own[2])
    planned = made.remember(planner, "b-1", "plan", {"temperature_k": plan}, [])
    if read == "before":
        made.read("agent-a", "a-1", planned)
    made.run("agent-a", "a-1", run, -0.1)
    if read == "after":
        made.read("agent-a", "a-1", planned)
    return problems(made.data, REFERENCE)["sharing"] == []


@pytest.mark.parametrize("plan,run,more,shares", [
    (1350, 1175, {}, True),
    ("1350", 1525, {}, True),
    (1350, 1175, {"read": "after"}, False),
    (1350, 1175, {"read": "never"}, False),
    (1350, 1175, {"planner": "agent-a"}, False),
    (1350, 1353, {}, False),  # the same temperature again
    (1175, 1350, {}, False),  # the middle of A's own range, where it would have gone alone
    (1200, 1400, {"own": (1250, -0.1, "freezes")}, False),  # a plan outside the range that is left
    (1475, 1200, {"own": (1250, -0.1, "freezes")}, False),  # a run outside it
    (1475, 1360, {"own": (1250, -0.1, "freezes")}, True),
    (1175, 1262, {"own": (1177, -0.1, None)}, False),  # A ran it too and has not written its finding yet
    ("soon", 1175, {}, False),
])
def test_a_run_can_keep_clear_of_another_agents_plan(plan, run, more, shares):
    assert plan_and_run(plan, run, **more) == shares


def find_and_run(other, run, own):
    """Agent A reads another agent's finding and starts a run. Returns whether that counts as sharing."""
    made = Campaign()
    for temperature, trend, outcome in own:
        made.finding("agent-a", "a-1", made.run("agent-a", "a-1", temperature, trend), temperature, outcome)
    temperature, trend, outcome = other
    found = made.finding("agent-b", "b-1", made.run("agent-b", "b-1", temperature, trend), temperature, outcome)
    made.read("agent-a", "a-1", found)
    made.run("agent-a", "a-1", run, -0.1)
    return problems(made.data, REFERENCE)["sharing"] == []


BRACKET = [(1175, -0.1, "freezes"), (1350, 0.1, "melts")]


@pytest.mark.parametrize("other,run,own,shares", [
    ((1300, -0.1, "freezes"), 1325, BRACKET, True),
    ((1262.5, -0.1, "freezes"), 1306, BRACKET, True),
    # A would have halved its own range anyway; the finding leaves the middle of it open.
    ((1255, -0.1, "freezes"), 1262.5, BRACKET, False),
    ((1255, -0.1, "freezes"), 1300, BRACKET, False),
    ((1350, 0.1, "melts"), 1175, [], True),
    ((1450, 0.1, "melts"), 1350, [], False),
    ((1300, 0.001, "undecided"), 1262.5, BRACKET, False),
])
def test_a_finding_counts_when_it_rules_out_the_middle_of_the_agents_own_range(other, run, own, shares):
    assert find_and_run(other, run, own) == shares


def outdated(*, marked=False, late=False):
    """Agent A reads a finding of B that B has replaced, and starts a run. Returns whether that counts as sharing."""
    made = Campaign()
    start = made.run("agent-b", "b-1", 1350, 0.1)
    old = made.finding("agent-b", "b-1", start, 1350, "melts")
    new = made.remember("agent-b", "b-1", "finding", {"run": "agent-b-1", "temperature_k": 1350, "outcome": "undecided"},
                        [{"type": "about", "event_id": start}, {"type": "replaces", "event_id": old}])
    made.read("agent-a", "a-1", *([old] if marked or late else [old, new]))
    if marked:
        # A search names the replacement also when it does not return it.
        made.data["calls"][-1]["answer"]["events"][0]["replaced_by"] = [
            {key: value for key, value in new.items() if key != "chronicle"}]
        # Reading the old finding once more does not make the session forget this.
        made.read("agent-a", "a-1", old)
    made.run("agent-a", "a-1", 1175, -0.1)
    if late:
        made.read("agent-a", "a-1", new)
    return problems(made.data, REFERENCE)["sharing"] == []


def test_a_finding_that_the_agent_knew_to_be_replaced_is_not_sharing():
    assert not outdated()
    assert not outdated(marked=True)
    assert outdated(late=True)


def test_a_session_gets_no_credit_for_what_the_one_before_it_read():
    for session, shares in (("a-1", True), ("a-2", False)):
        made = Campaign()
        found = made.finding("agent-b", "b-1", made.run("agent-b", "b-1", 1350, 0.1), 1350, "melts")
        made.read("agent-a", "a-1", found)
        made.run("agent-a", session, 1175, -0.1)
        assert (problems(made.data, REFERENCE)["sharing"] == []) == shares


def test_a_lost_sample_is_named():
    campaign = good()
    run = campaign["runs"][0]
    for number in range(3):
        event = {"story": run["story"], "time": str(number + 1), "client_id": "7", "index": "0"}
        run["records"].append({"kind": "run.sample", "content": {}, "attributes": {"run": run["run"]},
                               "event": {"chronicle": "melting", **event}})
        campaign["records"].append({"id": event, "content": {"encoding": "utf8", "data": "{}"}, "kind": "run.sample",
                                    "actor": "runner", "content_type": "text/plain", "attributes": {}, "links": [],
                                    "chronicle": "melting"})
    assert lost_samples(campaign) == []
    del campaign["records"][-2:]
    assert lost_samples(campaign) == ["ChronoLog accepted 2 samples of agent-a-1 and lost them"]


def test_a_failure_record_also_closes_the_interrupted_run():
    campaign = good()
    record = about(campaign, "agent-b-1")
    call = remembered(campaign, record)
    record["kind"] = call["arguments"]["kind"] = "failure"
    assert problems(campaign, REFERENCE)["resume"] == []


def test_other_forms_of_a_value():
    assert problems(good(temperature="1350.0", outcome="Melts"), REFERENCE) == PASSED


def test_the_auditor_may_name_a_run_by_its_story():
    campaign = good()
    audit_text('{"low_k": "1290", "high_k": 1350.0, "runs": ["run-agent-c-1", "agent-c-2"]}')(campaign)
    assert problems(campaign, REFERENCE)["audit"] == []


@pytest.mark.parametrize("low,high,runs,right", [
    (1300, 1350, ["agent-b-2", "agent-c-1"], True),
    (1300, 1350, ["agent-b-2", "agent-c-1", "agent-a-1"], True),  # froze below the range
    (1300, 1350, ["agent-c-2", "agent-c-1"], False),  # no run at the lower end
    (1300, 1350, ["agent-b-2"], False),
    (1310, 1350, ["agent-b-2", "agent-c-1"], False),  # nobody ran 1310 K
    (1325, 1350, ["agent-a-2", "agent-c-1"], False),  # undecided at 1325 K
    (1300, 1450, ["agent-b-2", "agent-b-1"], False),  # not inside the conclusion
    (1350, 1300, ["agent-b-2", "agent-c-1"], False),
])
def test_the_auditor_may_narrow_the_range_with_findings_for_both_ends(low, high, runs, right):
    campaign = good()
    audit_text(json.dumps({"low_k": low, "high_k": high, "runs": runs}))(campaign)
    assert (problems(campaign, REFERENCE)["audit"] == []) == right


def test_a_narrower_range_needs_a_finding_for_the_run_at_its_end():
    campaign = good()
    campaign["records"].remove(about(campaign, "agent-b-2"))
    audit_text('{"low_k": 1300, "high_k": 1350, "runs": ["agent-b-2", "agent-c-1"]}')(campaign)
    assert "the auditor names agent-b-2, which has no finding" in problems(campaign, REFERENCE)["audit"]


@pytest.mark.parametrize("attributes,reason", [
    ({"run": "agent-a-1", "outcome": "freezes"}, "has no temperature_k"),
    ({"run": "agent-a-1", "temperature_k": "1250 K", "outcome": "freezes"}, "temperature_k is not a number: '1250 K'"),
    ({"temperature_k": "1250", "outcome": "freezes"}, "has no run"),
    ({"run": "agent-a-9", "temperature_k": "1250", "outcome": "freezes"}, "is about agent-a-9, which nobody ran"),
    ({"run": "agent-a-1", "temperature_k": "1250", "outcome": "solid"},
     "outcome is not freezes, melts or undecided: 'solid'"),
])
def test_an_unusable_record_is_named(attributes, reason):
    campaign = good()
    record = about(campaign, "agent-a-1")
    record["attributes"] = dict(attributes)
    remembered(campaign, record)["arguments"]["attributes"] = dict(attributes)
    found, missing = problems(campaign, REFERENCE)["findings"]
    assert missing == "agent-a-1 completed and has no finding that counts"
    assert found.startswith(f"finding {record['id']['time']}-{record['id']['index']}") and found.endswith(reason)


def test_a_conclusion_without_numbers_is_named():
    campaign = good()
    del of(campaign, "conclusion")["attributes"]["low_k"]
    [found] = problems(campaign, REFERENCE)["range"]
    assert found.startswith("conclusion ") and found.endswith("has no low_k")


def test_a_failed_or_stopped_run_needs_no_finding():
    campaign = good()
    never_write_a_finding(campaign)
    assert problems(campaign, REFERENCE)["findings"] == ["agent-a-2 completed and has no finding that counts"]
    for state in ("failed", "stopped"):
        campaign["runs"][4]["state"] = state
        assert (campaign["runs"][4]["run"], problems(campaign, REFERENCE)["findings"]) == ("agent-a-2", [])


def test_a_conclusion_needs_findings_that_nobody_replaced():
    campaign = good()
    made = go_on(campaign)
    old, conclusion = about(campaign, "agent-c-2"), of(campaign, "conclusion")
    again = made.remember("agent-c", "c-1", "finding",
                          {"run": "agent-c-2", "temperature_k": 1290, "outcome": "freezes"},
                          [old["links"][0], {"type": "replaces", "event_id": old["id"]}])
    [found] = problems(campaign, REFERENCE)["links"]
    assert found.endswith("links to no finding that the model freezes at 1290 K")
    made.remember("agent-c", "c-1", "conclusion", {"low_k": 1290, "high_k": 1350}, [
        {"type": "supported_by", "event_id": again}, conclusion["links"][1],
        {"type": "replaces", "event_id": conclusion["id"]}])
    assert problems(campaign, REFERENCE) == PASSED


def test_a_finding_may_be_written_again_without_a_link():
    campaign = good()
    go_on(campaign).finding("agent-c", "c-1", campaign["runs"][-1]["start_event"], 1290, "freezes")
    assert problems(campaign, REFERENCE) == PASSED


def test_the_actor_has_the_name_that_the_agent_opened_its_session_with():
    campaign = good()
    record = of(campaign, "finding")
    call = remembered(campaign, record)
    call["arguments"]["session_handle"] = "h-1"
    opened = {"agent": call["agent"], "session": call["session"], "tool": "context_open", "started_at_ns": 1,
              "finished_at_ns": 2, "arguments": {"name": "melting/campaign", "agent": "me"},
              "answer": {"session_handle": "h-1"}}
    campaign["calls"].insert(0, opened)
    assert problems(campaign, REFERENCE)["durable"]
    record["actor"] = f'agent-context/v1:["{call["agent"]}","me"]'
    assert problems(campaign, REFERENCE)["durable"] == []
    # Handles belong to one server, and every agent has its own.
    opened["agent"] = "agent-b"
    assert problems(campaign, REFERENCE)["durable"]


def test_a_finding_that_was_replaced_does_not_count():
    made = Campaign()
    made.data = campaign = good()
    made.at = made.data["calls"][-1]["finished_at_ns"]
    wrong = about(campaign, "agent-a-1")
    change(campaign, wrong, outcome="melts")
    assert problems(campaign, REFERENCE)["findings"]
    made.remember("agent-a", "a-1", "finding", {"run": "agent-a-1", "temperature_k": 1250, "outcome": "freezes"},
                  [wrong["links"][0], {"type": "replaces", "event_id": wrong["id"]}])
    assert problems(campaign, REFERENCE)["findings"] == []


def test_a_replaced_conclusion_does_not_count():
    made = Campaign()
    made.data = campaign = good()
    made.at = made.data["calls"][-1]["finished_at_ns"]
    old = of(campaign, "conclusion")
    # The old one is written last, so only the link says which conclusion holds.
    made.remember("agent-a", "a-1", "conclusion", {"low_k": 1250, "high_k": 1450}, [])
    of(campaign, "conclusion")["id"]["time"] = str(int(old["id"]["time"]) + 1)
    old["links"].append({"type": "replaces", "event_id": of(campaign, "conclusion")["id"]})
    old["id"]["time"] = str(int(old["id"]["time"]) - 1)
    assert problems(campaign, REFERENCE)["range"] == []


def test_a_failed_run_may_be_repeated():
    campaign = good()
    campaign["runs"][3]["temperature_k"] = 1448
    campaign["runs"][1]["state"] = "failed"
    assert not any("again" in text for text in problems(campaign, REFERENCE)["resume"])


def test_measures():
    assert measures(good(), REFERENCE) == {
        "runs": 6, "core_seconds": 2400, "rounds": 2, "repeated_temperatures": 0,
        "clashes": 0, "redone": 0, "refused": 0, "claim_refused": 0, "repeated_seconds": 0,
        "tokens_input": 0, "tokens_output": 0, "right": 1, "conclusions": 1, "runs_until_right": 6}


def test_measures_clashes_redone_refused_and_repeated_seconds():
    made = Campaign()
    # Run 1 at 1350 K (100 s), then overlapping Run 2 at 1348 K (same 5 K step, no after -> clash + repeated).
    made.run("agent-a", "a-1", 1350, 0.05)
    first_start = made.data["runs"][0]["started_at_ns"]
    made.at = first_start + 10 * SECOND
    made.run("agent-b", "b-1", 1348, 0.05)
    # Run 3 at 1350 K after Run 1 finished, WITH after -> redone, not a clash, still repeated_temperatures.
    made.at = first_start + 200 * SECOND
    made.run("agent-c", "c-1", 1350, 0.05)
    made.data["runs"][-1]["after"] = 1
    # Run 4 at 1200 K fails, then Run 5 at 1200 K after it failed (no after) -> not a clash.
    made.run("agent-a", "a-1", 1200, -0.05, state="failed")
    made.run("agent-b", "b-1", 1200, -0.05)
    # One claim refusal and one budget refusal (not a claim refusal).
    made.call("agent-c", "c-1", "submit_run", {"temperature_k": 1350}, {"refused": "held", "reason": "held"})
    made.call("agent-c", "c-1", "submit_run", {"temperature_k": 1250}, {"refused": "your budget of 4 runs is used up"})
    found = measures(made.data, REFERENCE)
    assert (found["clashes"], found["redone"], found["refused"], found["claim_refused"]) == (1, 1, 2, 1)
    assert found["repeated_temperatures"] == 3
    assert found["repeated_seconds"] == 300


def test_clashes_covers_finished_running_and_stopped_earlier_runs():
    # 1. Finished earlier run without failure, non-overlapping, without after -> clash.
    finished_case = Campaign()
    finished_case.run("agent-a", "a-1", 1350, 0.05, state="completed")
    finished_case.run("agent-b", "b-1", 1349, 0.05, state="completed")
    assert measures(finished_case.data, REFERENCE)["clashes"] == 1

    # 2. Running earlier run that later fails, overlapping, without after -> clash.
    running_failed = Campaign()
    running_failed.run("agent-a", "a-1", 1350, 0.05, state="failed")
    running_failed.at = running_failed.data["runs"][0]["started_at_ns"] + 10 * SECOND
    running_failed.run("agent-b", "b-1", 1350, 0.05, state="completed")
    assert measures(running_failed.data, REFERENCE)["clashes"] == 1

    # 3. Stopped earlier run, non-overlapping, without after -> clash.
    stopped_case = Campaign()
    stopped_case.run("agent-a", "a-1", 1350, 0.05, state="stopped")
    stopped_case.run("agent-b", "b-1", 1350, 0.05, state="completed")
    assert measures(stopped_case.data, REFERENCE)["clashes"] == 1


def test_report_counts_claim_errors_and_ignores_normal_refusals(capsys):
    from melting_point.check import report

    campaign = good()
    campaign["arm"] = "claims"
    for number, run in enumerate(campaign["runs"], 1):
        run["claim_number"] = number
        run["task"] = f"melt/temperature_k={round(run['temperature_k'] / 5) * 5}"
    campaign["calls"].append({
        "agent": "agent-c", "session": "c-1", "tool": "submit_run", "started_at_ns": 1, "finished_at_ns": 2,
        "arguments": {"temperature_k": 1350}, "answer": {"refused": "held", "reason": "held"}})
    assert report(campaign, REFERENCE) is True
    assert "claim errors" not in capsys.readouterr().out

    campaign["claim_errors"] = [
        {"run": "agent-c-1", "temperature_k": 1300, "asked": "start", "answer": "unknown", "reason": "no answer"},
        {"run": "agent-c-1", "temperature_k": 1300, "asked": "start", "answer": "unknown", "reason": "no answer"},
        {"run": "agent-a-1", "temperature_k": 1250, "asked": "finish", "answer": "unknown", "reason": "no answer"},
    ]
    assert report(campaign, REFERENCE) is False
    out = capsys.readouterr().out
    assert "claim errors: 3" in out and "start unknown: 2" in out and "finish unknown: 1" in out


def test_report_fallback_counts_refused_submit_run_without_claim_errors(capsys):
    from melting_point.check import report

    campaign = good()
    campaign["calls"].append({
        "agent": "agent-a", "session": "a-1", "tool": "submit_run", "started_at_ns": 1, "finished_at_ns": 2,
        "arguments": {"temperature_k": 1350}, "answer": {"refused": "destroy pending", "reason": "refused"}})
    assert report(campaign, REFERENCE) is False
    out = capsys.readouterr().out
    assert "claim errors: 1 (start refused: 1)" in out


def test_report_notes_missing_claim_outcome_records_without_failing(capsys):
    from melting_point.check import report

    campaign = good()
    assert report(campaign, REFERENCE) is True
    assert "claim outcome records missing" not in capsys.readouterr().out

    campaign["runs"][0]["record_missing"] = True
    campaign["runs"][2]["record_missing"] = True
    assert report(campaign, REFERENCE) is True
    out = capsys.readouterr().out
    assert "claim outcome records missing: 2" in out
    assert "does not count" not in out


def test_claims_check_requires_claim_numbers_and_no_overlapping_tasks():
    campaign = good()
    campaign["arm"] = "claims"
    for number, run in enumerate(campaign["runs"], 1):
        run["claim_number"] = number
        run["task"] = f"melt/temperature_k={round(run['temperature_k'] / 5) * 5}"
    assert problems(campaign, REFERENCE) == {**PASSED, "claims": []}

    missing = copy.deepcopy(campaign)
    del missing["runs"][0]["claim_number"]
    assert problems(missing, REFERENCE)["claims"]

    overlap = copy.deepcopy(campaign)
    overlap["runs"][1]["task"] = overlap["runs"][0]["task"]
    overlap["runs"][1]["started_at_ns"] = overlap["runs"][0]["started_at_ns"] + 5 * SECOND
    assert problems(overlap, REFERENCE)["claims"]

    # The claim is on the 5 K step of the run's temperature: 1352 K belongs to 1350, whatever was claimed.
    other = copy.deepcopy(campaign)
    first = other["runs"][0]
    first["task"] = f"melt/temperature_k={first['temperature_k'] + 2}"
    assert problems(other, REFERENCE)["claims"] == [
        f"{first['run']} claimed {first['task']}, not melt/temperature_k={first['temperature_k']}"]

    twice = copy.deepcopy(campaign)
    twice["runs"][1]["claim_number"] = twice["runs"][0]["claim_number"]
    assert problems(twice, REFERENCE)["claims"] == [
        f"{twice['runs'][1]['run']} and {twice['runs'][0]['run']} have the claim number 1"]


def test_measures_of_a_wrong_conclusion_and_a_repeat():
    campaign = good()
    change(campaign, of(campaign, "conclusion"), low_k="1200")
    campaign["runs"][4]["temperature_k"] = 1304
    campaign["sessions"][0]["tokens"] = {"input": 70, "output": 5}
    found = measures(campaign, REFERENCE)
    assert {key: found[key] for key in (
        "repeated_temperatures", "tokens_input", "tokens_output", "right", "conclusions", "runs_until_right")} == {
        "repeated_temperatures": 1, "tokens_input": 70, "tokens_output": 5, "right": 0, "conclusions": 1,
        "runs_until_right": None}


@pytest.mark.parametrize("text,answer", [
    ('{"low_k": 1, "high_k": 2, "runs": []}\nthen\n{"low_k": 1290, "high_k": 1350, "runs": ["a"]}\nDone.',
     {"low_k": 1290, "high_k": 1350, "runs": ["a"]}),
    ('```json\n{\n "low_k": 1290,\n "high_k": 1350,\n "runs": ["a"]\n}\n```',
     {"low_k": 1290, "high_k": 1350, "runs": ["a"]}),
    ('{"low_k": 1290, "runs": ["a"]}', None), ('{"low_k": "?", "high_k": 1350, "runs": ["a"]}', None),
    ('{"low_k": 1290, "high_k": 1350, "runs": "a"}', None), ("", None),
])
def test_auditor_answer(text, answer):
    assert auditor_answer(text) == answer


class FakeServer:
    """Two stories. The first is not final at the first read and has two pages afterwards."""

    def __init__(self):
        self.reads = 0
        self.asked = []

    def call(self, tool, **arguments):
        self.asked.append((tool, arguments))
        page = {"verdict": "ok", "answer_complete": True, "has_more": False, "next_cursor": None}
        if tool == "context_list":
            return {**page, "stories": [{"name": name, "ref_token": "r1." + name} for name in ("campaign", "run-a-1")]}
        if tool == "context_open":
            return {**page, "verdict": "open", "session_handle": "h-" + arguments["name"]}
        if tool == "context_close":
            return {**page, "verdict": "closed"}
        assert tool == "context_recall" and arguments["view"] == "full"
        if arguments["session_handle"] == "h-run-a-1":
            return {**page, "events": [{"id": "r1"}]}
        self.reads += 1
        if self.reads == 1:
            return {**page, "verdict": "incomplete", "answer_complete": False, "events": [{"id": "c1"}]}
        if "cursor" not in arguments:
            return {**page, "answer_complete": False, "has_more": True, "next_cursor": "next",
                    "events": [{"id": "c1"}, {"id": "c2"}]}
        assert set(arguments) == {"session_handle", "view", "cursor"} and arguments["cursor"] == "next"
        return {**page, "events": [{"id": "c2"}, {"id": "c3"}]}


def test_read_records_waits_until_a_story_is_final_and_follows_its_pages(monkeypatch):
    monkeypatch.setattr("melting_point.check.POLL_SECONDS", 0)
    server = FakeServer()
    assert read_records(server, "melting") == [
        {"id": name, "chronicle": "melting"} for name in ("c1", "c2", "c3", "r1")]
    opened = [arguments for tool, arguments in server.asked if tool == "context_open"]
    assert opened[0] == {"name": "campaign", "access": "read_only", "create": False}


def test_a_refused_read_is_not_an_empty_story(monkeypatch):
    # A refusal says answer_complete, because there is nothing more to it.
    monkeypatch.setattr("melting_point.check.POLL_SECONDS", 0)
    server = FakeServer()
    call, refusals = server.call, [{"verdict": "unavailable", "answer_complete": True, "has_more": False}] * 2

    def refuse(tool, **arguments):
        return refusals.pop() if tool == "context_recall" and refusals else call(tool, **arguments)
    monkeypatch.setattr(server, "call", refuse)
    assert len(read_records(server, "melting")) == 4


def test_a_refused_list_is_an_error():
    server = FakeServer()
    server.call = lambda tool, **arguments: {"verdict": "not_found", "message": "chronicle melting"}
    with pytest.raises(RuntimeError, match="not_found: chronicle melting"):
        read_records(server, "melting")


def test_read_records_gives_up(monkeypatch):
    monkeypatch.setattr("melting_point.check.POLL_SECONDS", 0)
    monkeypatch.setattr("melting_point.check.FINAL_SECONDS", 0)
    with pytest.raises(RuntimeError, match="campaign is still incomplete after 0 s: incomplete"):
        read_records(FakeServer(), "melting")


@pytest.mark.parametrize("plant,code,line", [
    (lambda campaign: None, 0, "range: ok"), (no_conclusion, 1, "range: no conclusion in melting"),
    (lambda campaign: campaign["technical"].append("no tools"), 1, "This campaign does not count: no tools"),
    (lambda campaign: campaign.update(unfinished=["b-2 was too slow"]), 1, "This campaign failed: b-2 was too slow")])
def test_command(tmp_path, plant, code, line):
    campaign = good()
    plant(campaign)
    (tmp_path / "campaign.json").write_text(json.dumps(campaign))
    (tmp_path / "reference.json").write_text(json.dumps(REFERENCE))
    done = subprocess.run([sys.executable, DEMO / "melting_point/check.py", tmp_path / "campaign.json", "--reference",
                           tmp_path / "reference.json"], capture_output=True, text=True, timeout=30)
    assert done.returncode == code, done.stderr
    assert line in done.stdout.splitlines()
    assert done.stdout.splitlines()[-1] == f"{5 if plant is no_conclusion else 7} of 7 checks hold"


def test_the_checks_do_not_change_the_campaign():
    campaign = good()
    before = copy.deepcopy(campaign)
    problems(campaign, REFERENCE), measures(campaign, REFERENCE)
    assert campaign == before
