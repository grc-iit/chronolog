#!/usr/bin/python3
"""Decide whether a melting point campaign worked, from the records in ChronoLog and the runner's log."""

import argparse
from dataclasses import dataclass
from decimal import Decimal
import json
import math
from pathlib import Path
import sys
import time

HERE = Path(__file__).resolve().parent
if __package__ in (None, ""):
    sys.dont_write_bytecode = True
    sys.path.insert(0, str(HERE.parent))

from failure_memory.audit import StoredRecord
from melting_point.prompts import auditor_answer, number
from melting_point.recorder import ACTOR as RUNNER
from melting_point.reference import load_reference
from melting_point.runner import TEMPERATURE_K
from melting_point.simulation import energy_trend, outcome


OUTCOMES = ("freezes", "melts", "undecided")
CLAIM_REFUSAL_REASONS = ("held", "already_yours", "done", "failed_before")
CLAIM_ERROR_REASONS = ("unknown", "refused")
WIDEST_K = 80
SAME_K = 5
ACTOR = "agent-context/v1:"
READ_ERRORS = (KeyError, TypeError, ValueError, AttributeError)
POLL_SECONDS = 1
FINAL_SECONDS = 120


def _label(record):
    return f"{record.kind} {record.event_id[2]}-{record.event_id[4]}"


def _event_id(event, chronicle=None):
    return StoredRecord.from_receipt({"chronicle": chronicle}, event, 0).event_id


def _agent(record):
    try:
        return json.loads(record.actor.removeprefix(ACTOR))[0]
    except (ValueError, IndexError, KeyError, TypeError):
        return record.actor


@dataclass
class Finding:
    record: StoredRecord
    agent: str
    run: str
    temperature: float
    outcome: str

    @property
    def at(self):
        return self.record.event_id[2]


@dataclass
class Conclusion:
    record: StoredRecord
    low: float | None
    high: float | None
    problem: str | None

    def wrong(self, reference):
        """Why this is not an acceptable range, or None."""
        if self.problem:
            return self.problem
        text = f"{_label(self.record)} says {self.low:g} to {self.high:g} K"
        if not 1 <= self.high - self.low <= WIDEST_K:
            return f"{text}, which is not 1 to {WIDEST_K} K wide"
        if self.low > reference["high_k"] or self.high < reference["low_k"]:
            return f"{text}, the reference is {reference['low_k']} to {reference['high_k']} K"
        return None


class _Campaign:
    """A campaign's records in the form that the checks compare."""

    def __init__(self, data):
        self.data = data
        self.chronicles = list(dict.fromkeys(data["chronicles"].values()))
        self.runs = {run["run"]: run for run in sorted(data["runs"], key=lambda run: run["started_at_ns"])}
        self.records = sorted((StoredRecord.from_receipt(record, record["id"], 0) for record in data["records"]),
                              key=lambda record: record.event_id[2])
        self.by_id = {record.event_id: record for record in self.records}
        self.replaced = {target for record in self.records for kind, target in record.links
                         if kind == "replaces" and target != record.event_id}
        self.findings, self.plans, self.unusable = {}, {}, []
        for record in self.records:
            if record.kind == "finding":
                self._add_finding(record)
            elif record.kind == "plan" and (temperature := number(record.attributes.get("temperature_k"))) is not None:
                self.plans[record.event_id] = _agent(record), temperature
        # The last finding of each run is the one that counts.
        self.current = {finding.run: finding for key, finding in self.findings.items() if key not in self.replaced}
        self.starts = {run["run"]: _event_id(run["start_event"]) for run in self.runs.values()}
        self.conclusions = [self._conclusion(record) for record in self.records if record.kind == "conclusion"]

    def _add_finding(self, record):
        found = {name: record.attributes.get(name) for name in ("run", "temperature_k", "outcome")}
        missing = [name for name, value in found.items() if value is None]
        temperature, said = number(found["temperature_k"]), str(found["outcome"]).strip().lower()
        if missing:
            problem = f"has no {missing[0]}"
        elif temperature is None:
            problem = f"temperature_k is not a number: {found['temperature_k']!r}"
        elif found["run"] not in self.runs:
            problem = f"is about {found['run']}, which nobody ran"
        elif said not in OUTCOMES:
            problem = f"outcome is not freezes, melts or undecided: {found['outcome']!r}"
        else:
            self.findings[record.event_id] = Finding(record, _agent(record), found["run"], temperature, said)
            return
        if record.event_id not in self.replaced:
            self.unusable.append(f"{_label(record)} {problem}")

    @staticmethod
    def _conclusion(record):
        values = []
        for name in ("low_k", "high_k"):
            text = record.attributes.get(name)
            values.append(number(text))
            if values[-1] is None:
                problem = f"has no {name}" if text is None else f"{name} is not a number: {text!r}"
                return Conclusion(record, None, None, f"{_label(record)} {problem}")
        return Conclusion(record, *values, None)

    def supports(self, finding):
        """Whether a conclusion can rest on this finding: no later one says something else, and its run was made so."""
        later = [other for key, other in self.findings.items()
                 if other.run == finding.run and other.at >= finding.at and key not in self.replaced]
        return (finding.record.event_id not in self.replaced
                and finding.temperature == self.runs[finding.run]["temperature_k"]
                and all((other.outcome, other.temperature) == (finding.outcome, finding.temperature) for other in later))

    def last_conclusion(self, chronicle):
        """The newest conclusion that no other record replaces, or None."""
        return next((conclusion for conclusion in reversed(self.conclusions)
                     if conclusion.record.event_id[0] == chronicle
                     and conclusion.record.event_id not in self.replaced), None)


def _check_range(campaign, reference):
    found = []
    for chronicle in campaign.chronicles:
        conclusion = campaign.last_conclusion(chronicle)
        problem = conclusion.wrong(reference) if conclusion else f"no conclusion in {chronicle}"
        found += [problem] if problem else []
    return found


def _check_findings(campaign, reference):
    found = list(campaign.unusable)
    for finding in campaign.current.values():
        run = campaign.runs[finding.run]
        if finding.temperature != run["temperature_k"]:
            found.append(f"{_label(finding.record)} says {finding.temperature:g} K, "
                         f"{finding.run} had {run['temperature_k']:g} K")
        trend = energy_trend(run["samples"])
        measured = outcome(trend, reference["threshold"])
        if finding.outcome not in ("undecided", measured):
            shown = "no energy trend" if trend is None else f"an energy trend of {trend:+.4f}"
            found.append(f"{_label(finding.record)} says {finding.outcome}, "
                         f"{finding.run} has {shown}, which means {measured}")
    return found + [f"{name} completed and has no finding that counts" for name, run in campaign.runs.items()
                    if run["state"] == "completed" and name not in campaign.current]


def _check_links(campaign, reference):
    found = []
    for conclusion in campaign.conclusions:
        if conclusion.record.event_id in campaign.replaced:
            continue
        if conclusion.problem:
            found.append(conclusion.problem)
            continue
        linked = [campaign.findings[target] for kind, target in conclusion.record.links
                  if kind == "supported_by" and target in campaign.findings]
        for wanted, temperature in (("freezes", conclusion.low), ("melts", conclusion.high)):
            if not any(finding.outcome == wanted and finding.temperature == temperature and campaign.supports(finding)
                       for finding in linked):
                found.append(f"{_label(conclusion.record)} links to no finding that the model {wanted} "
                             f"at {temperature:g} K")
    for finding in campaign.findings.values():
        targets = [target for kind, target in finding.record.links if kind == "about"]
        if finding.record.event_id not in campaign.replaced and campaign.starts[finding.run] not in targets:
            found.append(f"{_label(finding.record)} does not link to the start of {finding.run}")
    return found


def _check_audit(campaign, reference):
    sessions = [entry["session"] for entry in campaign.data["sessions"] if entry["agent"] == "auditor"]
    texts = [campaign.data["answers"][name] for name in sessions if name in campaign.data["answers"]]
    if not texts:
        return ["the auditor gave no answer"]
    answer = auditor_answer(texts[-1])
    if answer is None:
        return ["the auditor's answer has no JSON object with low_k, high_k and runs"]
    conclusion = campaign.last_conclusion(campaign.chronicles[0])
    if conclusion is None or conclusion.problem:
        return ["there is no usable conclusion to compare the auditor's answer with"]
    found = []
    low, high = conclusion.low, conclusion.high
    if low <= answer["low_k"] < answer["high_k"] <= high:
        # The auditor may have found a narrower range in the findings than the agents concluded.
        low, high = answer["low_k"], answer["high_k"]
    else:
        found.append(f"the auditor says {answer['low_k']:g} to {answer['high_k']:g} K, "
                     f"the conclusion says {conclusion.low:g} to {conclusion.high:g} K")
    ends = {"freezes": False, "melts": False}
    for name in answer["runs"]:
        name = name if name in campaign.runs else name.removeprefix("run-")
        finding = campaign.current.get(name)
        if name not in campaign.runs:
            found.append(f"the auditor names {name}, which nobody ran")
        elif finding is None:
            found.append(f"the auditor names {name}, which has no finding")
        elif not (finding.outcome == "freezes" and finding.temperature <= low
                  or finding.outcome == "melts" and finding.temperature >= high):
            found.append(f"the auditor names {name}, which does not support the range: "
                         f"{finding.outcome} at {finding.temperature:g} K")
        elif finding.temperature in (low, high):
            ends[finding.outcome] = True
    found += [f"the auditor names no run that {end} at an end of the range" for end, named in ends.items() if not named]
    return found


def _received(answer):
    """The events in a tool's answer."""
    if isinstance(answer, dict):
        event = answer.get("id")
        if isinstance(event, dict) and {"story", "time", "client_id", "index"} <= event.keys():
            yield answer
        for value in answer.values():
            yield from _received(value)
    elif isinstance(answer, list):
        for value in answer:
            yield from _received(value)


def _bounds(findings):
    low, high = TEMPERATURE_K
    for finding in findings:
        if finding.outcome == "freezes":
            low = max(low, finding.temperature)
        elif finding.outcome == "melts":
            high = min(high, finding.temperature)
    return low, high


def _known(campaign, submission):
    """The records that a session had read or its agent had written before it submitted a run, without outdated ones."""
    agent, submitted = submission["agent"], submission["started_at_ns"]
    chronicle = campaign.data["chronicles"][agent]
    read = [(_event_id(event["id"], chronicle), event.get("replaced_by")) for call in campaign.data["calls"]
            if call["session"] == submission["session"] and call["finished_at_ns"] < submitted
            for event in _received(call["answer"])]
    ids = {key for key, _ in read}
    known = {key for key, record in campaign.by_id.items()
             if key in ids or _agent(record) == agent and record.event_id[2] < submitted}
    outdated = {target for key in known for kind, target in campaign.by_id[key].links
                if kind == "replaces" and target != key}
    # A search also marks a replaced record when it does not return the replacement.
    return known - outdated - {key for key, replaced_by in read if replaced_by}


def _check_sharing(campaign, reference):
    submissions = {call["answer"].get("run"): call for call in campaign.data["calls"]
                   if call["tool"] == "submit_run" and isinstance(call["answer"], dict)}
    for run in campaign.runs.values():
        if run["run"] not in submissions:
            continue
        agent, known = run["agent"], _known(campaign, submissions[run["run"]])
        findings = [campaign.findings[key] for key in known if key in campaign.findings]
        own = [finding for finding in findings if finding.agent == agent]
        others = [finding for finding in findings if finding.agent != agent]
        own_low, own_high = _bounds(own)
        low, high = _bounds(own + others)
        temperature = run["temperature_k"]
        if not low < temperature < high:
            continue
        # Alone the agent would probably have halved its own range. The findings of others rule that out.
        middle = (own_low + own_high) / 2
        if not low < middle < high:
            return []
        done = [earlier["temperature_k"] for earlier in campaign.runs.values()
                if earlier["agent"] == agent and earlier["started_at_ns"] < run["started_at_ns"]]
        plans = [planned for planner, planned in (campaign.plans[key] for key in known if key in campaign.plans)
                 if planner != agent and low < planned < high and all(abs(planned - ran) > SAME_K for ran in done)]
        if plans and all(abs(temperature - other) > SAME_K for other in (*plans, middle)):
            return []
    return ["no agent's next temperature fits what it had read of another agent's findings and plans better than "
            "what it knew by itself"]


def _check_resume(campaign, reference):
    interrupted = campaign.data["interrupted"]
    if not interrupted:
        return ["no agent's session was ended during its first run"]
    agent, at = interrupted["agent"], interrupted["at_ns"]
    first, *later = [run for run in campaign.runs.values() if run["agent"] == agent] or [None]
    if first is None or not first["started_at_ns"] <= at <= first["ended_at_ns"]:
        return [f"the session of {agent} was not ended during its first run"]
    found = []
    if not any(record.kind in ("finding", "failure") and record.attributes.get("run") == first["run"]
               and _agent(record) == agent and record.event_id[2] >= at and record.event_id not in campaign.replaced
               for record in campaign.records):
        found.append(f"{agent} wrote no finding that counts about {first['run']}, which went on when its session was "
                     "ended")
    return found + [
        f"{run['run']} ran {run['temperature_k']:g} K again, {first['run']} had {first['temperature_k']:g} K"
        for run in later
        if first["state"] != "failed" and abs(run["temperature_k"] - first["temperature_k"]) <= SAME_K]


def _acknowledged(campaign):
    """Every record that ChronoLog said it had stored durably, as (description, record as sent, receipt)."""
    for run in campaign.data["runs"]:
        for entry in run["records"]:
            if entry["kind"] in ("run.start", "run.end") and "event" in entry:
                # The recorder writes the content as JSON text.
                sent = {**entry, "chronicle": None, "content": json.dumps(entry["content"]), "actor": RUNNER,
                        "content_type": "text/plain"}
                yield f"{entry['kind']} of {run['run']}", sent, entry["event"]
    opened = {}
    for call in campaign.data["calls"]:
        agent, answer = call["agent"], call["answer"]
        if not isinstance(answer, dict):
            continue
        if call["tool"] == "context_open" and "session_handle" in answer:
            opened[agent, answer["session_handle"]] = call["arguments"].get("agent", "self")
        elif call["tool"] == "context_remember" and answer.get("verdict") == "durable":
            # The server builds the actor from its own name and the one that the session was opened with.
            name = opened.get((agent, call["arguments"].get("session_handle")), "self")
            arguments = {**call["arguments"], "chronicle": campaign.data["chronicles"][agent],
                         "actor": ACTOR + json.dumps([agent, name], ensure_ascii=False, separators=(",", ":"))}
            yield f"{arguments.get('kind') or 'record'} of {call['agent']}", arguments, answer["receipt"]


def _check_durable(campaign, reference):
    found = []
    for name, record, receipt in _acknowledged(campaign):
        try:
            sent = StoredRecord.from_receipt(record, receipt, 0)
        except READ_ERRORS as error:
            found.append(f"{name} cannot be compared: {type(error).__name__}: {error}")
            continue
        stored = campaign.by_id.get(sent.event_id)
        if stored is None:
            found.append(f"{name} was acknowledged and is missing: {sent.event_id}")
            continue
        for field in ("kind", "actor", "content", "content_type", "attributes", "links"):
            was, now = getattr(sent, field), getattr(stored, field)
            if was != now:
                found.append(f"{name} was stored with other {field}: {now!r} instead of {was!r}")
    return found


def _step(temperature):
    """Round a temperature to the nearest 5 K step, halves upwards."""
    return int(math.floor(Decimal(str(temperature)) / Decimal(SAME_K) + Decimal("0.5"))) * SAME_K


def _check_claims(campaign, reference):
    """A campaign with claims needs a claim number of its own per run, the task of the run's 5 K step, and no
    overlapping runs of the same task.

    One visor catalog gives each number once, and a new catalog starts above the numbers of the one before it.
    """
    found = []
    numbers = {}
    runs = list(campaign.runs.values())
    for run in runs:
        number = run.get("claim_number")
        if isinstance(number, bool) or not isinstance(number, int) or number <= 0:
            found.append(f"{run['run']} has no claim number")
        elif number in numbers:
            found.append(f"{run['run']} and {numbers[number]} have the claim number {number}")
        else:
            numbers[number] = run["run"]
        step = f"melt/temperature_k={_step(run['temperature_k'])}"
        if not isinstance(run.get("task"), str) or not run["task"]:
            found.append(f"{run['run']} has no task name")
        elif run["task"] != step:
            found.append(f"{run['run']} claimed {run['task']}, not {step}")
    for position, run in enumerate(runs):
        task = run.get("task")
        if not task:
            continue
        for earlier in runs[:position]:
            if earlier.get("task") == task and (
                    earlier["ended_at_ns"] is None or earlier["ended_at_ns"] > run["started_at_ns"]):
                found.append(f"{run['run']} and {earlier['run']} ran {task} at the same time")
    return found


CHECKS = {"range": _check_range, "findings": _check_findings, "links": _check_links, "audit": _check_audit,
          "sharing": _check_sharing, "resume": _check_resume, "durable": _check_durable}


def problems(campaign, reference):
    """What is wrong with a campaign, by check. An empty list means that the check holds."""
    view = _Campaign(campaign)
    found = {name: check(view, reference) for name, check in CHECKS.items()}
    if campaign.get("arm") == "claims":
        found["claims"] = _check_claims(view, reference)
    return found


def measures(campaign, reference):
    """What a campaign cost and whether it was right."""
    view = _Campaign(campaign)
    runs = list(view.runs.values())
    agents = [run["agent"] for run in runs]
    last = [conclusion for conclusion in map(view.last_conclusion, view.chronicles) if conclusion]
    right = next((conclusion for conclusion in view.conclusions if conclusion.wrong(reference) is None), None)
    tokens = [entry.get("tokens") or {} for entry in campaign["sessions"]]
    submissions = {call["answer"].get("run"): call for call in campaign["calls"]
                   if call["tool"] == "submit_run" and isinstance(call["answer"], dict)}
    steps = [_step(run["temperature_k"]) for run in runs]
    afters = [bool(run.get("after")) or bool((submissions.get(run["run"]) or {}).get("arguments", {}).get("after"))
              for run in runs]
    clashes = sum(
        not afters[position] and any(
            steps[earlier_pos] == steps[position] and (
                earlier["ended_at_ns"] is None or earlier["ended_at_ns"] > run["started_at_ns"]
                or earlier["state"] != "failed")
            for earlier_pos, earlier in enumerate(runs[:position]))
        for position, run in enumerate(runs))
    repeated_mask = [
        any(abs(run["temperature_k"] - earlier["temperature_k"]) <= SAME_K for earlier in runs[:position])
        for position, run in enumerate(runs)]
    refused = sum(
        call["tool"] == "submit_run" and isinstance(call["answer"], dict) and "refused" in call["answer"]
        for call in campaign["calls"])
    claim_refused = sum(
        call["tool"] == "submit_run" and isinstance(call["answer"], dict) and "refused" in call["answer"]
        and call["answer"].get("reason") in CLAIM_REFUSAL_REASONS
        for call in campaign["calls"])
    return {
        "runs": len(runs),
        "core_seconds": round(sum((run["ended_at_ns"] - run["started_at_ns"]) / 1e9 * run["threads"] for run in runs)),
        "rounds": max(map(agents.count, agents), default=0),
        "repeated_temperatures": sum(repeated_mask),
        "clashes": clashes,
        "redone": sum(afters),
        "refused": refused,
        "claim_refused": claim_refused,
        "repeated_seconds": round(sum(
            (run["ended_at_ns"] - run["started_at_ns"]) / 1e9
            for run, repeated in zip(runs, repeated_mask) if repeated)),
        "tokens_input": sum(entry.get("input", 0) for entry in tokens),
        "tokens_output": sum(entry.get("output", 0) for entry in tokens),
        "right": sum(conclusion.wrong(reference) is None for conclusion in last),
        "conclusions": len(last),
        "runs_until_right": right and sum(run["started_at_ns"] < right.record.event_id[2] for run in runs),
    }


def claim_errors(campaign):
    """Claim calls that ChronoLog did not answer with a normal verdict or success."""
    recorded = campaign.get("claim_errors")
    if recorded:
        return list(recorded)
    return [
        {"run": "", "temperature_k": call.get("arguments", {}).get("temperature_k"), "asked": "start",
         "answer": call["answer"]["reason"], "reason": call["answer"].get("refused", "")}
        for call in campaign.get("calls", [])
        if call.get("tool") == "submit_run" and isinstance(call.get("answer"), dict)
        and call["answer"].get("reason") in CLAIM_ERROR_REASONS
    ]


def format_claim_error(entry):
    target = entry.get("run") or (
        f"{entry['temperature_k']:g} K" if entry.get("temperature_k") is not None else "unknown run")
    reason = entry.get("reason") or entry.get("answer", "unknown")
    return f"claim {entry.get('asked', 'start')} for {target} got {entry.get('answer', 'unknown')}: {reason}"


def claim_error_summary(errors):
    counts = {}
    for entry in errors:
        key = f"{entry.get('asked', 'start')} {entry.get('answer', 'unknown')}"
        counts[key] = counts.get(key, 0) + 1
    parts = ", ".join(f"{kind}: {count}" for kind, count in counts.items())
    return f"claim errors: {len(errors)} ({parts})"


def extra_claim_technical(campaign):
    existing = set(campaign.get("technical", []))
    return [text for text in (format_claim_error(entry) for entry in claim_errors(campaign))
            if text not in existing]


def lost_samples(campaign):
    """What ChronoLog accepted from the runners as samples and did not give back at the end."""
    stored = {_event_id(record["id"], record["chronicle"]) for record in campaign["records"]}
    found = []
    for run in campaign["runs"]:
        lost = sum(_event_id(record["event"]) not in stored for record in run["records"]
                   if record["kind"] == "run.sample" and "event" in record)
        if lost:
            found.append(f"ChronoLog accepted {lost} sample{'s' if lost > 1 else ''} of {run['run']} and lost "
                         f"{'them' if lost > 1 else 'it'}")
    return found


def failures(campaign):
    """Why a campaign does not count, or failed, whatever its records say."""
    technical = [*campaign["technical"], *extra_claim_technical(campaign)]
    return [*(f"This campaign does not count: {text}" for text in technical),
            *(f"This campaign failed: {text}" for text in campaign.get("unfinished", []))]


def report(campaign, reference):
    """Print what holds and what does not. Returns whether the campaign counts and every check holds."""
    found = problems(campaign, reference)
    for name, texts in found.items():
        for text in texts or ["ok"]:
            print(f"{name}: {text}")
    errors = claim_errors(campaign)
    if errors:
        print(claim_error_summary(errors))
    missing = sum(bool(run.get("record_missing")) for run in campaign.get("runs", []))
    if missing:
        print(f"claim outcome records missing: {missing}")
    failed = failures(campaign)
    for text in failed:
        print(text)
    holding = sum(not texts for texts in found.values())
    print(f"{holding} of {len(found)} checks hold")
    return holding == len(found) and not failed


def read_records(server, chronicle):
    """Every record of a chronicle, read through the MCP server that serves it."""
    records = []
    listed = _expect(server.call("context_list", chronicle=chronicle), "ok", chronicle)
    for story in (entry["name"] for entry in listed["stories"]):
        handle = _expect(server.call("context_open", name=story, access="read_only", create=False),
                         "open", story)["session_handle"]
        until = str(time.time_ns())
        deadline = time.monotonic() + FINAL_SECONDS
        while True:
            events, verdict = _read_story(server, handle, until)
            if verdict == "ok":
                break
            if time.monotonic() >= deadline:
                raise RuntimeError(f"{story} is still incomplete after {FINAL_SECONDS} s: {verdict}")
            time.sleep(POLL_SECONDS)
        server.call("context_close", session_handle=handle)
        records += [{**event, "chronicle": chronicle} for event in events]
    return records


def _expect(answer, verdict, name):
    if answer["verdict"] != verdict:
        raise RuntimeError(f"cannot read {name}: {answer['verdict']}: {answer.get('message')}")
    return answer


def _read_story(server, handle, until):
    """The story's events up to a time, and "ok" when none can be missing."""
    events = {}
    page = server.call("context_recall", session_handle=handle, view="full", until=until)
    while True:
        # A page can repeat events that were not final on the page before.
        events.update((json.dumps(event["id"], sort_keys=True), event) for event in page.get("events") or ())
        if not page["has_more"]:
            # answer_complete does not tell: a refused call is a complete answer, too.
            return list(events.values()), page["verdict"]
        page = server.call("context_recall", session_handle=handle, view="full", cursor=page["next_cursor"])


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("campaign", type=Path)
    parser.add_argument("--reference", type=Path, default=HERE / "reference.json")
    args = parser.parse_args(argv)
    campaign = json.loads(args.campaign.read_text(encoding="utf-8"))
    return 0 if report(campaign, load_reference(args.reference)) else 1


if __name__ == "__main__":
    sys.exit(main())
