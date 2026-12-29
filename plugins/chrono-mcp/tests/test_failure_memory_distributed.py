"""Check what the container demo computes, without containers.

A stand-in for the docker command runs each command on this host. Its container name becomes the host name.
"""

import contextlib
import json
import os
from pathlib import Path
import re
import shutil
import signal
import subprocess
import sys
import time
from types import SimpleNamespace
from uuid import uuid4

import pytest


DEMO = Path(__file__).resolve().parents[1] / "demo"
sys.path.insert(0, str(DEMO))

from failure_memory import demo, distributed


CHRONICLE = "failure-memory-test"
SECOND = 10**9
FAKE_DOCKER = f"""#!{sys.executable}
import os, sys, time
arguments = sys.argv[1:]
assert arguments.pop(0) == "exec"
while arguments[0].startswith("--"):
    option = arguments.pop(0)
    if option in ("--user", "--env", "--workdir"):
        value = arguments.pop(0)
        if option == "--env":
            os.environ.update([value.split("=", 1)])
        if option == "--workdir":
            os.chdir(value)
os.environ["CONTAINER"] = arguments.pop(0).removeprefix("chronolog-")
if os.environ["CONTAINER"] == os.environ.get("BROKEN_CONTAINER"):
    with open(os.environ["BROKEN_LOG"], "a") as log:
        log.write("asked\\n")
    if os.environ["BROKEN_BY"] == "hang":
        time.sleep(60)
    sys.exit("Error response from daemon")  # exit status 1, as for a paused container
os.execvp(arguments[0], arguments)
"""


@pytest.fixture
def cluster(tmp_path, monkeypatch):
    """A cluster whose containers are this host. Its tag is in no other command line."""
    commands = tmp_path / "commands"
    commands.mkdir()
    for name, text in (("docker", FAKE_DOCKER), ("hostname", '#!/bin/sh\necho "$CONTAINER"\n')):
        (commands / name).write_text(text)
        (commands / name).chmod(0o700)
    monkeypatch.setenv("PATH", str(commands), prepend=os.pathsep)
    monkeypatch.setattr(distributed, "HOME", str(tmp_path))
    work = tmp_path / "host" / f"distributed-test-{uuid4().hex}"
    work.mkdir(parents=True)
    found = distributed.Cluster(str(tmp_path / "install"), work)
    yield found
    subprocess.run(["pkill", "-KILL", "-f", work.name], timeout=5)
    shutil.rmtree(found.local, ignore_errors=True)


def event(stamp, *, story="run-notes", client=7, index=0):
    return (CHRONICLE, story, stamp, client, index)


def event_reply(event_id):
    _, story, stamp, client, index = event_id
    return {"id": {"story": story, "time": str(stamp), "client_id": str(client), "index": str(index)}}


def agent_row(arm, label, repeated=0):
    jobs = len(demo.JOBS[label])
    return {
        "identity": f"failure-memory-{arm}-{label}",
        "known_failures_repeated": repeated, "submissions_until_success": {}, "input_tokens": 1, "output_tokens": 1,
        "tool_result_bytes": 1, "cut_replies": 0, "jobs_completed": jobs, "last_job_completed_turn": 3,
        "end_reason": "jobs_completed", "transcript": f"run.{label}.json",
    }


def run_row(arm="search", seed=42):
    repeated = 0 if arm == "search" else 3
    return {"arm": arm, "seed": seed, "model": "scripted", "temperature": 0.6, "wrong_complete_answers": 0,
            "end_reason": "agents_ended",
            "agents": {label: agent_row(arm, label, repeated if label != "A" else 0) for label in "ABC"}}


# ----------------------------------------------------------------- a run in files and logs ----

# The loader's two failures are old enough for the archive. A's three are still in keeper c3.
NOW = 2_000_000 * SECOND
OLD, NEW = NOW - 300 * SECOND, NOW - 299 * SECOND
LEARNED = [NOW - (20 - number) * SECOND for number in range(3)]
SINCE = NOW - 3600 * SECOND - 5
BOUNDARY = NOW - 60 * SECOND
STORY_ID = 11


# What context_remember answers without an acknowledgement.
REFUSED = {"verdict": "rejected", "stored": "rejected", "outcome": "REJECTED", "original_ack_received": False,
           "receipt": None}
UNKNOWN = dict(REFUSED, verdict="unknown; call context_reconcile", stored="unknown", outcome="UNKNOWN")


def receipt(stamp):
    return {"story": "run-notes", "time": str(stamp), "client_id": "8", "index": "0"}


def write_run(trial):
    """Write the transcripts and loader log of a search run and return the events a reader gets back."""
    trial.mkdir(parents=True)
    loader = []
    for stamp, links in ((OLD, []), (NEW, [{"type": "replaces", "event_id": {
            "chronicle": CHRONICLE, "story": "run-notes", "time": str(OLD), "client_id": "7", "index": "0"}}])):
        loader.append({
            "record": {"chronicle": CHRONICLE, "story": "run-notes", "kind": "failure", "links": links,
                       "actor": 'agent-context/v1:["sim-notes-run-notes","self"]',
                       "attributes": {"app": "plankton", "partition": "standard", "error.type": "out_of_memory"}},
            "receipt": {"story": "run-notes", "time": str(stamp), "client_id": "7", "index": "0"},
            "acknowledged_at_ns": stamp + 1,
        })
    (trial / "loader.jsonl").write_text("".join(json.dumps(row) + "\n" for row in loader))

    calls = [{"name": "context_open", "arguments": {"name": "run-notes", "create": True}, "body": {
        "verdict": "open", "session_handle": "h", "chronicle": CHRONICLE, "story": "run-notes", "agent": "self"}}]
    for job, stamp in zip(demo.JOBS["A"], LEARNED):
        calls.append({
            "name": "context_remember", "finished_at_ns": stamp + 1,
            "arguments": {"session_handle": "h", "kind": "failure", "content": "text", "attributes": {
                "app": job["app"], "partition": job["partition"], "error.type": "reason"}},
            "body": {"original_ack_received": True, "stored": "durable", "receipt": receipt(stamp)},
        })
    found = [event(stamp) for stamp in (OLD, NEW)] + [event(stamp, client=8) for stamp in LEARNED]
    search = {"name": "context_search", "arguments": {"kinds": ["failure"]}, "started_at_ns": NOW - SECOND,
              "finished_at_ns": NOW + SECOND, "body": {
                  "verdict": "complete", "searched_from": str(SINCE), "searched_through": str(NOW - 1),
                  "events": [event_reply(key) for key in found]}}
    for label, tool_calls in (("A", calls), ("B", [search]), ("C", [search])):
        (trial / f"run.{label}.json").write_text(json.dumps(
            {"identity": f"failure-memory-search-{label}", "tool_calls": tool_calls}))

    rows = []
    sent = distributed.load_records(trial / "loader.jsonl")
    sent += [record for record, _ in distributed.sent_records(json.loads((trial / "run.A.json").read_text()))]
    for record in sent:
        rows.append({"id": list(record.event_id), "kind": record.kind, "actor": record.actor,
                     "attributes": dict(record.attributes), "links": [[kind, list(key)] for kind, key in record.links],
                     "content": record.content.decode(), "content_encoding": "utf8",
                     "content_type": record.content_type})
    return rows


def keeper_line(stamp, client):
    return ("[KeeperRecordingService] Recording durable event: "
            f"Chronicle={CHRONICLE}, Story=run-notes, storyId={STORY_ID}, time={stamp}, clientId={client}, index=0\n")


def logs(reads=((SINCE + 5, NOW, 3), (SINCE, SINCE + 5, 0), (SINCE + 9, NOW, 3))):
    keeper = "".join([keeper_line(OLD, 7), keeper_line(NEW, 7), *(keeper_line(stamp, 8) for stamp in LEARNED)])
    # B's search read the last hour, then the rest back to its lower bound. C's bound is another one.
    player = ""
    for start, end, hot in reads:
        keeper += (f"[KeeperRecordingService] story_range_fetch StoryId={STORY_ID} {start}-{end} start_after=0 "
                   f"include_open=1 -> 0 confirmed, {hot} unconfirmed, hot_floor=1\n")
        player += (f"[PlaybackService] query_id 5 story_id {STORY_ID} range {start}-{end} keepers 1 "
                   f"hot_boundary {min(BOUNDARY, end)} hot_events {hot} complete_through {end} holding_back \n")
        if hot:
            # One line for each archive file in which the read found records.
            player += (f"[HDF5ArchiveReadingAgent] Inserted a StoryChunk with 1 events {CHRONICLE}-run-notes range "
                       f"{start:,}-{BOUNDARY:,} into list\n") * 2
    return {"keeper": {"c2": "", "c3": keeper}, "player": {"c6": "", "c7": player}}


SERVERS = {**{f"failure-memory-{run}-{label}": {host}
              for run in demo.ARMS for label, host in (("A", "c4"), ("B", "c5"), ("C", "c1"))},
           "sim-notes-run-notes": {"c7"}}


def prove(tmp_path, change=None, *, arm="search", scripted=True, gaps=()):
    trial = tmp_path / "trial"
    rows, text = write_run(trial), logs()
    if change:
        change(trial, rows, text)
    stand_in = SimpleNamespace(logs=text.__getitem__, read_back=lambda chronicle: (rows, list(gaps)))
    return distributed.proof(trial, run_row(arm), CHRONICLE, stand_in, SERVERS, scripted)


def test_proof_names_the_machines_and_both_sources(tmp_path):
    lines, problems = prove(tmp_path)
    assert problems == []
    text = "\n".join(lines)
    assert text.startswith(f"search, seed 42: where the records went, from the logs of chronicle {CHRONICLE}\n")
    assert text.count("sent from c4: taken by keeper c3") == 3
    for label in "BC":
        assert f"  {label}'s answered searches: 1, with 3 of A's 3 failure records\n" in text
    assert ("B's first search, sent from c5:\n    run-notes: player c7 and keeper c3 answered, "
            "3 records from the keeper and 2 from the archive\n  Checked for each story") in text
    assert "Read back on c7: 5 records. 0 differences in kind, actor, attributes, links, content, content_type." in text


def test_a_run_without_search_keeps_its_records_too(tmp_path):
    lines, problems = prove(tmp_path, arm="no-search")
    assert problems == []
    text = "\n".join(lines)
    assert text.count("taken by keeper c3") == 3 and "Read back on c7: 5 records." in text
    assert "searches" not in text
    lines, problems = prove(tmp_path / "again", lambda _trial, rows, _text: rows.pop(), arm="no-search")
    assert len(problems) == 1 and "was not read back" in problems[0]


def lose_a_keeper_line(_trial, _rows, text):
    text["keeper"]["c3"] = text["keeper"]["c3"].replace(keeper_line(LEARNED[1], 8), "")


def nothing_archived(_trial, rows, text):
    text["player"]["c7"] = text["player"]["c7"].replace(f"hot_boundary {BOUNDARY}", f"hot_boundary {NOW}")


def no_search(label):
    def change(trial, _rows, _text):
        path = trial / f"run.{label}.json"
        path.write_text(json.dumps(dict(json.loads(path.read_text()), tool_calls=[])))
    return change


def drop_from_search(label, stamp):
    def change(trial, _rows, _text):
        path = trial / f"run.{label}.json"
        agent = json.loads(path.read_text())
        body = agent["tool_calls"][0]["body"]
        body["events"] = [row for row in body["events"] if row["id"]["time"] != str(stamp)]
        path.write_text(json.dumps(agent))
    return change


def search_targets_another_chronicle(trial, _rows, _text):
    path = trial / "run.C.json"
    agent = json.loads(path.read_text())
    agent["tool_calls"][0]["arguments"]["chronicle"] = "earlier-run"
    path.write_text(json.dumps(agent))


def drop_a_write(trial, _rows, _text):
    path = trial / "run.A.json"
    agent = json.loads(path.read_text())
    agent["tool_calls"][-1]["body"] = REFUSED
    path.write_text(json.dumps(agent))


def second_keeper(_trial, _rows, text):
    text["keeper"]["c2"] = keeper_line(LEARNED[0], 8)


@pytest.mark.parametrize("change,message", [
    (lose_a_keeper_line, "0 keepers logged A's record"),
    (second_keeper, "2 keepers logged A's record"),
    (drop_a_write, "A stored 2 failure records, expected 3"),
    (drop_from_search("B", LEARNED[0]), "B's searches did not return 1 of A's failure records"),
    (drop_from_search("C", LEARNED[0]), "C's searches did not return 1 of A's failure records"),
    (search_targets_another_chronicle, "C's searches did not return 3 of A's failure records"),
    (no_search("B"), "B's searches did not return 3 of A's failure records"),
    (no_search("C"), "C's searches did not return 3 of A's failure records"),
    (nothing_archived, "did not read records from both the keepers and the archive"),
    (lambda _trial, rows, _text: rows[-1].update(kind="note"), "kind is 'note', sent 'failure'"),
])
def test_proof_reports_what_is_not_shown(tmp_path, change, message):
    _, problems = prove(tmp_path, change)
    assert any(message in problem for problem in problems), problems


def refused_search(trial, _rows, _text):
    path = trial / "run.B.json"
    refused = {"verdict": "invalid_argument", "answer_complete": False}
    path.write_text(json.dumps(dict(json.loads(path.read_text()), tool_calls=[
        {"name": "context_search", "arguments": {"kind": "failure"}, "body": body} for body in ({}, refused)])))


@pytest.mark.parametrize("change,line", [
    (no_search("B"), "  B's answered searches: 0, with 0 of A's 3 failure records"),
    (refused_search, "  B's answered searches: 0, with 0 of A's 3 failure records"),
    (drop_from_search("C", LEARNED[0]), "  C's answered searches: 1, with 2 of A's 3 failure records"),
    (drop_from_search("B", LEARNED[0]), "  The logs do not show who answered B's first search: run-notes: the player"),
    (nothing_archived, "  The logs do not show who answered B's first search: run-notes: the player"),
])
def test_what_another_model_finds_is_a_result(tmp_path, change, line):
    lines, problems = prove(tmp_path, change, scripted=False)
    assert problems == []
    assert any(text.startswith(line) for text in lines), lines
    _, problems = prove(tmp_path / "scripted", change)
    assert problems


@pytest.mark.parametrize("change,message", [
    (lose_a_keeper_line, "0 keepers logged A's record"),
    (lambda _trial, rows, _text: rows[-1].update(kind="note"), "kind is 'note', sent 'failure'"),
    (lambda _trial, rows, _text: rows.pop(0), "was not read back"),
])
def test_records_must_survive_with_every_model(tmp_path, change, message):
    _, problems = prove(tmp_path, change, scripted=False)
    assert len(problems) == 1 and message in problems[0]


def test_proof_names_the_fix_with_changed_text(tmp_path):
    def change(trial, rows, _text):
        add_calls(trial, "A", remember("fix", acknowledged(NOW - SECOND, "ram_only_may_vanish"),
                                       content="Correct fix", content_type="text/markdown", kind="fix"))
        rows.append(dict(rows[-1], id=list(event(NOW - SECOND, client=8)), kind="fix", attributes={},
                         content="Wrong fix " + "x" * 400, content_type="text/markdown", content_encoding="utf8"))

    _, (problem,) = prove(tmp_path, change, scripted=False)
    assert str(event(NOW - SECOND, client=8)) in problem
    assert "Wrong fix" in problem and "Correct fix" in problem
    assert len(problem) < 250


def test_read_back_preserves_a_binary_body(tmp_path):
    record = distributed.StoredRecord.from_receipt(
        {"chronicle": CHRONICLE, "kind": "note", "actor": "a",
         "content": {"encoding": "base64", "data": "/wA="}},
        event_reply(event(1))["id"], 2,
    )
    rows, _ = read_events(tmp_path, "0/5")
    assert distributed.compare_fields([record], rows[:1]) == []
    row = rows[0]
    assert (row["content_encoding"], row["content"], row["content_type"]) == (
        "base64", "/wA=", "application/octet-stream")


def test_an_incomplete_read_back_is_a_failed_check(tmp_path):
    """Also when it happens to hold all records."""
    _, problems = prove(tmp_path, scripted=False, gaps=["the read of run-notes covers less"])
    assert problems == ["the read of run-notes covers less"]


def test_an_earlier_run_on_the_cluster_proves_nothing(tmp_path):
    """The logs hold every run since the start, with the same story names and the same loader."""
    def beside(drop):
        def change(_trial, _rows, text):
            for hosts in text.values():
                for host, lines in hosts.items():
                    earlier = lines.replace(CHRONICLE, "failure-memory-before")
                    for name in ("storyId=", "StoryId=", "story_id "):
                        earlier = earlier.replace(f"{name}{STORY_ID}", f"{name}12")
                    hosts[host] = earlier + ("" if drop else lines)
        return change

    assert prove(tmp_path, beside(False)) == prove(tmp_path / "alone")
    _, problems = prove(tmp_path / "lost", beside(True))
    assert sum("0 keepers logged A's record" in problem for problem in problems) == 3
    assert "no logged read fits the time of the search" in problems

    record = SimpleNamespace(event_id=event(OLD))
    freed = f"[KeeperChunkRetentionStore] freeing StoryId=12 chunk {OLD}-{OLD + 1} eventCount 1 (W=9 covers it)\n"
    before = keeper_line(OLD, 7).replace(CHRONICLE, "failure-memory-before").replace(f"={STORY_ID},", "=12,")
    assert not distributed.left_keepers({"c2": before + keeper_line(OLD, 7) + freed, "c3": ""}, [record])


# ------------------------------------------------------- what a model can ask of the server ----


def remember(operation, body, **arguments):
    return {"name": "context_remember", "finished_at_ns": 9, "body": body,
            "arguments": {"session_handle": "h", "operation_id": operation, "kind": "note", **arguments}}


def acknowledged(stamp, stored="durable"):
    return {"original_ack_received": True, "stored": stored, "receipt": receipt(stamp)}


def test_records_of_a_model_that_makes_mistakes():
    agent = {"identity": "failure-memory-1-A", "tool_calls": [
        {"name": "context_open", "arguments": {"name": "run-notes", "agent": "é"}, "body": {
            "verdict": "open", "session_handle": "h", "chronicle": CHRONICLE, "story": "run-notes", "agent": "é"}},
        remember("1", acknowledged(1)),
        # A retry gets the receipt of the first write.
        remember("1", acknowledged(1), kind="other"),
        remember("2", REFUSED),
        remember("2", dict(REFUSED, verdict="read_only")),
        remember("3", acknowledged(3), session_handle="unknown"),
        dict(remember("4", dict(REFUSED, verdict="invalid_argument")), wrong=True),
        dict(remember("5", {}), arguments="not an object", wrong=True),
        {"name": "context_open", "raw_arguments": "{", "body": {}, "wrong": True},
    ]}
    (record, stored), = distributed.sent_records(agent)
    assert (record.event_id, record.kind, stored) == (event(1, client=8), "note", "durable")
    assert record.actor == 'agent-context/v1:["failure-memory-1-A","é"]'
    assert distributed.unanswered_writes(agent) == set()
    # The server does not know the outcome of one write, also when asked again, and another got no answer in time.
    agent["tool_calls"] += [remember("6", UNKNOWN), remember("6", UNKNOWN), remember("7", UNKNOWN),
                            {"name": "context_remember", "arguments": {}, "error": "MCP request timed out"}]
    assert len(distributed.sent_records(agent)) == 1
    write = (CHRONICLE, "run-notes", record.actor)
    assert distributed.unanswered_writes(agent) == {(*write, "6"), (*write, "7")}
    # A retry tells that the write of one of them was acknowledged later.
    agent["tool_calls"].append(remember("7", acknowledged(7)))
    assert [record.event_id for record, _ in distributed.sent_records(agent)] == [
        event(1, client=8), event(7, client=8)]
    assert distributed.unanswered_writes(agent) == {(*write, "6")}


def add_calls(trial, label, *calls):
    path = trial / f"run.{label}.json"
    agent = json.loads(path.read_text())
    agent["tool_calls"] += calls
    path.write_text(json.dumps(agent))


@pytest.mark.parametrize("calls,changes,unexpected", [
    ([], [{}], 1),
    ([remember("1", REFUSED)], [{}], 1),
    ([remember("1", None)], [{}], 0),
    ([remember("1", UNKNOWN)], [{}], 0),
    ([remember("1", UNKNOWN)], [{"story": "other-notes"}], 1),
    ([remember("1", UNKNOWN)], [{"actor": "someone else"}], 1),
    ([remember("1", UNKNOWN)], [{"operation_id": "other"}], 1),
    ([remember("1", UNKNOWN)], [{}, {}], 1),
])
def test_only_a_matching_unanswered_write_may_explain_an_extra_record(tmp_path, calls, changes, unexpected):
    def change(trial, rows, _text):
        add_calls(trial, "A", *calls)
        for index, fields in enumerate(changes):
            key = event(NOW - SECOND + index, story=fields.get("story", "run-notes"), client=8)
            rows.append(dict(rows[-1], id=list(key), actor=fields.get("actor", rows[-1]["actor"]),
                             operation_id=fields.get("operation_id", "1")))

    lines, problems = prove(tmp_path, change, scripted=False)
    assert len(problems) == unexpected
    assert all("was read but not sent" in problem for problem in problems)
    assert ("  1 more came from a write without an answer" in lines) == (unexpected < len(changes))


def test_extra_copy_of_an_acknowledged_write_is_reported(tmp_path):
    def change(trial, rows, _text):
        add_calls(trial, "A", remember("1", acknowledged(NOW - SECOND, "ram_only_may_vanish")), remember("2", None))
        row = dict(rows[-1], id=list(event(NOW - SECOND, client=8)), kind="note", attributes={},
                   content="", operation_id="1")
        rows.extend([row, dict(row, id=list(event(NOW, client=8)))])

    _, problems = prove(tmp_path, change, scripted=False)
    assert problems == [f"record {event(NOW, client=8)} was read but not sent"]


def test_a_write_that_need_not_be_durable_is_read_back_too(tmp_path):
    """The keeper has no "Recording durable event" for it."""
    def accepted(lost):
        def change(trial, rows, _text):
            add_calls(trial, "A", remember("9", acknowledged(NOW - SECOND, "ram_only_may_vanish"),
                                           durability="accepted"))
            if not lost:
                rows.append({"id": [CHRONICLE, "run-notes", NOW - SECOND, 8, 0], "kind": "note", "attributes": {},
                             "actor": rows[-1]["actor"], "links": [], "content": "", "content_encoding": "utf8",
                             "content_type": "text/plain; charset=utf-8"})
        return change

    lines, problems = prove(tmp_path, accepted(False), scripted=False)
    assert problems == []
    assert "  A's note record, sent from c4: accepted by a keeper, not asked to be durable" in lines
    assert any("6 records. 0 differences" in line for line in lines), lines
    _, problems = prove(tmp_path / "lost", accepted(True), scripted=False)
    assert len(problems) == 1 and "was not read back" in problems[0]


def open_search(top):
    """The reads of a search of run-notes without a lower bound: the last hour, then four times as much each time."""
    reads, width = [], 3600 * SECOND
    while top > 0:
        reads.append((max(1, top - width), top, 0 if reads else 3))
        top, width = max(0, top - width), 4 * width
    return reads


def find_open_search(reads, change=lambda keeper: keeper, **body):
    search = {"arguments": {}, "started_at_ns": NOW - 5, "finished_at_ns": NOW + 5, "body": {
        "searched_from": "0", "searched_through": str(NOW - SECOND),
        "events": [event_reply(event(stamp)) for stamp in (OLD, NEW, *LEARNED)], **body}}
    text = logs(reads)
    text["keeper"]["c3"] = change(text["keeper"]["c3"])
    return distributed.search_sources(search, CHRONICLE, text["keeper"], text["player"])


def test_searches_without_a_lower_bound_are_told_apart():
    """Both agents' searches then read from the start of time. Only the time of the call tells whose reads they are."""
    mine, other = open_search(NOW), open_search(NOW + 9)
    found = ([("run-notes", ["c7"], ["c3"], 3, 2)], [])
    assert len(mine) > 4
    assert find_open_search(mine) == find_open_search(mine + other) == find_open_search(other + mine) == found
    # At the time of the call another agent searched too, but with a lower bound that does not fit the answer.
    assert find_open_search([*mine, (OLD - 5, NOW - 2, 3), (OLD - 5, NOW + 2, 3)]) == found

    def without_mine(keeper):
        kept = [line for line in keeper.splitlines(True) if f"{NOW - 3600 * SECOND}-{NOW} " not in line]
        assert len(kept) == len(keeper.splitlines()) - 1
        return "".join(kept)

    _, problems = find_open_search(mine + other, without_mine)
    assert problems == [f"run-notes: no keeper logged a fetch of {NOW - 3600 * SECOND}-{NOW}"]
    _, problems = find_open_search(other)
    assert problems == ["no logged read fits the time of the search"]
    _, problems = find_open_search(mine + open_search(NOW + 2))
    assert problems == ["the logged reads of 2 searches fit"]


def test_a_search_that_covered_no_time_proves_nothing():
    """Its deadline came while it split the first range, so nothing before its upper end was searched."""
    nothing = dict(searched_from=str(NOW), searched_through=str(NOW), events=[])
    assert find_open_search(open_search(NOW), **nothing) == ([], ["no logged read fits the time of the search"])


def test_a_search_reads_only_the_stories_it_names():
    def one_story(run):
        run["search"]["arguments"]["stories"] = ["run-notes"]
        drop_lines("player", "c7", "query_id", "12141685380340274185")(run)

    assert live_sources(one_story) == ([("run-notes", ["c7"], ["c3"], 3, 2)], [])


# The first search of B in a live run: its two reads for each of four stories, with the reads of run-notes that C's
# search, both agents' look-ups of replacements and the field reader made at the same time.
LIVE = Path(__file__).with_name("failure_memory_distributed_live.json")
OLDER_READ, NEWER_READ = "1798243942571166000-1798243942587830722", "1798243942587830722-1798247542587830722"
LIVE_NOTES = "433260250787635205"


def live_sources(change=None):
    run = json.loads(LIVE.read_text())
    if change:
        change(run)
    logs = [{host: "\n".join(lines) for host, lines in run[role].items()} for role in ("keeper", "player")]
    return distributed.search_sources(run["search"], run["chronicle"], *logs)


def drop_lines(role, host, *parts):
    def change(run):
        kept = [line for line in run[role][host] if not all(part in line for part in parts)]
        assert len(kept) < len(run[role][host])
        run[role][host] = kept
    return change


def edit_line(role, host, part, old, new):
    def change(run):
        lines = run[role][host]
        index, = [number for number, line in enumerate(lines) if part in line and old in line]
        lines[index] = lines[index].replace(old, new)
    return change


def add_event(story, stamp):
    def change(run):
        run["search"]["body"]["events"].append(
            {"id": {"story": story, "time": str(stamp), "client_id": "1", "index": "0"}})
    return change


def test_sources_of_a_live_search():
    empty = [(story, ["c7"], ["c3"], 0, 0) for story in ("analysis-notes", "field-notes", "instrument-checks")]
    assert live_sources() == ([*empty, ("run-notes", ["c7"], ["c3"], 3, 2)], [])


def test_sources_of_a_live_search_without_a_lower_bound():
    """The first answered search of B in a model run: it starts at 0, which the player and the keepers log as 1."""
    run = json.loads(LIVE.with_name("failure_memory_distributed_from_zero.json").read_text())
    logs = [{host: "\n".join(lines) for host, lines in run[role].items()} for role in ("keeper", "player")]
    found = [("analysis-notes", ["c6"], ["c2"], 0, 0), ("field-notes", ["c7"], ["c3"], 0, 0),
             ("instrument-checks", ["c7"], ["c3"], 0, 0), ("run-notes", ["c6"], ["c2"], 2, 2)]
    assert distributed.search_sources(run["search"], run["chronicle"], *logs) == (found, [])


def test_a_keeper_may_return_records_that_the_player_drops():
    more = edit_line("keeper", "c3", f"{LIVE_NOTES} {NEWER_READ}", "-> 0 confirmed", "-> 2 confirmed")
    assert live_sources(more) == live_sources()


@pytest.mark.parametrize("change,message", [
    # Every other read of the same search still has its keeper line.
    (drop_lines("keeper", "c3", "story_range_fetch", NEWER_READ),
     f"run-notes: no keeper logged a fetch of {NEWER_READ}"),
    (drop_lines("keeper", "c3", f"{LIVE_NOTES} {OLDER_READ}"), f"run-notes: no keeper logged a fetch of {OLDER_READ}"),
    # A story without records needs both reads too.
    (drop_lines("player", "c7", "query_id", "12141685380340274185", NEWER_READ),
     f"analysis-notes: no player logged a read of {NEWER_READ}"),
    (drop_lines("player", "c7", "query_id", "12141685380340274185", OLDER_READ),
     f"analysis-notes: no player logged a read of {OLDER_READ}"),
    # C's read and the look-ups of replacements found the same records in the archive.
    (drop_lines("player", "c7", "run-notes range 1,798,243,942,587,830,722-"),
     "run-notes: the player logged 3 records from keepers and 0 from the archive, the answer has 3 and 2"),
    (edit_line("player", "c7", "run-notes range 1,798,243,942,587,830,722-", "with 2 events", "with 1 events"),
     "run-notes: the player logged 3 records from keepers and 1 from the archive, the answer has 3 and 2"),
    (edit_line("player", "c7", f"{LIVE_NOTES} range {NEWER_READ}", "hot_events 3", "hot_events 2"),
     "run-notes: the player logged 2 records from keepers and 2 from the archive, the answer has 3 and 2"),
    (edit_line("keeper", "c3", f"{LIVE_NOTES} {NEWER_READ}", "3 unconfirmed", "0 unconfirmed"),
     "run-notes: the keepers returned 0 records, the player used 3"),
    (add_event("phantom-story", 1798247536728998270), "the logged reads account for 5 of 6 records"),
    (add_event("run-notes", 1798243942571165999), "the logged reads account for 5 of 6 records"),
])
def test_a_live_search_without_one_of_its_lines(change, message):
    _, problems = live_sources(change)
    assert any(message in problem for problem in problems), problems


@pytest.mark.parametrize("field,value", [
    ("kind", "note"), ("actor", "someone"), ("content_type", "text/markdown"), ("attributes", {"app": "plankton"}), ("links", []),
    ("links", [["replaces", [CHRONICLE, "run-notes", OLD, 7, 1]]]), ("links", [["causes", list(event(OLD))]]),
])
def test_field_comparison_finds_one_changed_field(tmp_path, field, value):
    rows = write_run(tmp_path / "trial")
    sent = distributed.load_records(tmp_path / "trial/loader.jsonl")
    assert distributed.compare_fields(sent, rows[:2]) == []
    changed = [rows[0], dict(rows[1], **{field: value})]
    problem, = distributed.compare_fields(sent, changed)
    assert f"record {event(NEW)}: {field} is " in problem


def test_field_comparison_finds_missing_repeated_and_foreign_records(tmp_path):
    rows = write_run(tmp_path / "trial")
    sent = distributed.load_records(tmp_path / "trial/loader.jsonl")
    assert distributed.compare_fields(sent, rows[:1]) == [f"record {event(NEW)} was not read back"]
    assert distributed.compare_fields(sent, [*rows[:2], rows[1]]) == ["1 records were read twice"]
    assert distributed.compare_fields(sent, rows[:3]) == [f"record {event(LEARNED[0], client=8)} was read but not sent"]


FAKE_CLIENT = """
import os
from types import SimpleNamespace
from chronomcp.envelope import Memory, encode
PAYLOAD, _ = encode(Memory("op", "note", "a", "application/octet-stream", b"\\xff\\x00", {}, []))
ANSWERS = [tuple(map(int, text.split("/"))) for text in os.environ["ANSWERS"].split()]
ClientPortalServiceConf = ClientQueryServiceConf = lambda *_: None
class Client:
    def __init__(self, *_): pass
    def Connect(self): return 0
    def ShowStories(self, chronicle):
        assert chronicle == "failure-memory-test"
        return 0, ["run-notes", "field-notes"]
    def AcquireStory(self, *_):
        self.answers = list(ANSWERS)
        return 0, None
    def ReleaseStory(self, *_): pass
    def Disconnect(self): pass
    def ReplayStoryInfo(self, chronicle, story, start, end):
        assert start == 0 and end == 5
        status, through = self.answers.pop(0) if len(self.answers) > 1 else self.answers[0]
        found = [SimpleNamespace(time=lambda stamp=stamp: stamp, client_id=lambda: 7, index=lambda: 0, links=list,
                                 kind=lambda: "note", actor=lambda: "a", attributes=dict,
                                 log_record_bytes=lambda: PAYLOAD.encode())
                 for stamp in (1, 3, 4) if stamp < through]
        return status, found, through, [("keeper-2", "CLAIM")]  # it names the slowest keeper after a full answer too
"""


def test_cluster_read_back_requests_the_whole_chronicle_up_to_now(tmp_path, monkeypatch):
    monkeypatch.setattr(distributed, "HOME", str(tmp_path))
    monkeypatch.setattr(distributed.time, "time_ns", lambda: NOW)
    work = tmp_path / "work"
    work.mkdir()
    cluster = distributed.Cluster(str(tmp_path / "install"), work)

    def read(command, _label, **_options):
        assert command[-4:] == [CHRONICLE, str(NOW), str(distributed.READ_WAIT), "1"]
        return "[[], []]"

    monkeypatch.setattr(distributed, "output", read)
    assert cluster.read_back(CHRONICLE) == [[], []]


@pytest.mark.parametrize("answers,found,gap", [
    ("0/5", [1, 3, 4], None),
    ("0/2 0/4 0/5", [1, 3, 4], None),
    ("-24/0 0/5", [1, 3, 4], None),
    ("0/2", [1], "the read of run-notes returned 0 and covers 0-5 only to 2, held back by keeper-2 (CLAIM)"),
    ("-16/5", [1, 3, 4], "the read of run-notes returned -16 and covers 0-5 only to 5, held back by keeper-2 (CLAIM)"),
])
def test_a_read_back_waits_until_it_covers_its_range(tmp_path, answers, found, gap):
    """A keeper answers a read before it has put the newest records into the story. The reply tells how far it goes."""
    rows, gaps = read_events(tmp_path, answers)
    assert [row["id"] for row in rows] == [
        [CHRONICLE, story, stamp, 7, 0] for story in ("run-notes", "field-notes") for stamp in found]
    assert gaps == ([gap, gap.replace("run-notes", "field-notes")] if gap else [])


def read_events(tmp_path, answers):
    (tmp_path / "py_chronolog_client.py").write_text(FAKE_CLIENT)
    rpc = {"rpc": dict.fromkeys(("protocol_conf", "service_ip", "service_base_port", "service_provider_id"))}
    (tmp_path / "conf.json").write_text(json.dumps(
        {"chrono_client": {"VisorClientPortalService": rpc, "ClientQueryService": rpc}}))
    reply = subprocess.run(
        [sys.executable, "-c", distributed.READ_EVENTS, str(tmp_path / "conf.json"), CHRONICLE, "5", "0.3", "0.01"],
        env={"PYTHONPATH": os.pathsep.join((str(tmp_path), str(DEMO.parent / "src"))), "ANSWERS": answers}, capture_output=True, text=True, timeout=20)
    assert reply.returncode == 0, reply.stderr
    return json.loads(reply.stdout)


def test_a_model_can_name_a_story_with_a_comma():
    line = keeper_line(OLD, 7).replace("Story=run-notes", "Story=runs, storyId=3, and notes")
    assert distributed.durable_writes({"c3": line}) == (
        {event(OLD, story="runs, storyId=3, and notes"): {"c3"}}, {(CHRONICLE, "runs, storyId=3, and notes"): STORY_ID})


def test_archive_wait_needs_every_keeper_to_free_the_record():
    record = SimpleNamespace(event_id=event(OLD))
    held = {"c2": keeper_line(OLD, 7), "c3": keeper_line(OLD, 7)}

    def freed(start, end, story_id=STORY_ID):
        return (f"[KeeperChunkRetentionStore] freeing StoryId={story_id} chunk {start}-{end} eventCount 1 "
                "(W=9 covers it)\n")

    assert not distributed.left_keepers({"c2": "", "c3": ""}, [record])
    assert not distributed.left_keepers(held, [record])
    held["c2"] += freed(OLD, OLD + 1)
    assert not distributed.left_keepers(held, [record])
    for wrong in (freed(OLD - 5, OLD), freed(OLD, OLD + 1, 12)):
        assert not distributed.left_keepers(dict(held, c3=held["c3"] + wrong), [record])
    held["c3"] += freed(OLD, OLD + 1)
    assert distributed.left_keepers(held, [record])


# ------------------------------------------------------------------- hosts and exit status ----


@pytest.mark.parametrize("change,message", [
    ({}, None),
    ({"failure-memory-no-search-C": None}, "C's MCP server expected on c1, ran on c1, unknown"),
    ({"failure-memory-search-B": None}, "B's MCP server expected on c5, ran on c5, unknown"),
    ({f"failure-memory-{arm}-C": None for arm in demo.ARMS}, "C's MCP server expected on c1, ran on unknown"),
    ({"failure-memory-no-search-A": {"c4", "c5"}}, "A's MCP server expected on c4, ran on c4, c5"),
    ({"failure-memory-no-search-A": {"c1"}}, "A's MCP server expected on c4, ran on c1, c4"),
    ({"failure-memory-search-C": {"c5"}, "failure-memory-no-search-C": {"c5"}}, "C's MCP server expected on c1, ran on c5"),
    *(({f"failure-memory-{arm}-C": {host} for arm in demo.ARMS}, f"beside a keeper or a player on {host}")
      for host in ("c2", "c3", "c6", "c7")),
])
def test_host_list(change, message):
    rows = [run_row(arm) for arm in demo.ARMS]
    servers = {identity: hosts for identity, hosts in {**SERVERS, **change}.items() if hosts}
    lines, problems = distributed.host_lines(distributed.ROLES, servers, rows)
    if message:
        assert any(message in problem for problem in problems)
    else:
        assert problems == []
        assert lines == ["Host names", "  visor c1", "  keeper c2, c3", "  grapher c4, c5", "  player c6, c7",
                         "  MCP server of agent A c4", "  MCP server of agent B c5", "  MCP server of agent C c1"]


def test_host_list_reports_swapped_agent_hosts():
    rows = [run_row()]
    servers = dict(SERVERS, **{"failure-memory-search-A": {"c5"}, "failure-memory-search-B": {"c4"}})
    _, problems = distributed.host_lines(distributed.ROLES, servers, rows)
    assert problems == [
        "agent A's MCP server expected on c4, ran on c5",
        "agent B's MCP server expected on c5, ran on c4",
    ]


def wrong_answer(rows):
    rows["no-search"]["wrong_complete_answers"] = 1


def repeated_failure(rows):
    rows["search"]["agents"]["C"]["known_failures_repeated"] = 1


def unfinished_job(rows):
    rows["no-search"]["agents"]["B"]["jobs_completed"] = 2


def early_end(rows):
    rows["search"]["agents"]["A"]["end_reason"] = "output_limit"


@pytest.mark.parametrize("change,proof,servers,code,message", [
    (None, [], SERVERS, 0, "All checks passed."),
    (wrong_answer, [], SERVERS, 1, "no-search, seed 42: 1 wrong complete answers"),
    (repeated_failure, [], SERVERS, 1, " search, seed 42: C repeated 1 known failures"),
    (unfinished_job, [], SERVERS, 1, "no-search, seed 42: B completed 2 of 3 jobs"),
    (early_end, [], SERVERS, 1, " search, seed 42: A=output_limit"),
    (None, ["a field differs"], SERVERS, 1, "Check failed: search, seed 42: a field differs"),
    *((None, [], dict(SERVERS, **{f"failure-memory-{arm}-B": {"c4"}}), 1,
       "Check failed: agent B's MCP server expected on c5, ran on c4, c5")
      for arm in demo.ARMS),
])
def test_exit_status(tmp_path, monkeypatch, capsys, change, proof, servers, code, message):
    rows = {arm: run_row(arm) for arm in demo.ARMS}
    if change:
        change(rows)
    use_stand_ins(monkeypatch, lambda _trial, arm, _seed: rows[arm], servers=servers, proof=proof)
    assert distributed.main(["--python", sys.executable]) == code
    printed = capsys.readouterr().out
    assert message in printed
    # Hosts come first, then the demo's table with its last line, then the proofs.
    order = [printed.index(text) for text in
             ("Host names", "| Arm ", "1 counted pair. The rule asks for five pairs.", "proof of search, seed 42")]
    assert order == sorted(order)
    assert ("All checks passed." in printed) == (code == 0)


def use_stand_ins(monkeypatch, trial, *, servers=SERVERS, proof=(), events=None):
    """Run main() without containers and models. trial returns the row of one run."""
    events = [] if events is None else events
    cluster = SimpleNamespace(daemons=lambda: distributed.ROLES, servers=lambda: servers,
                              retire=lambda chronicle: events.append(("retire", chronicle)))

    def run_trial(_args, _cluster, directory, url, arm, seed, chronicle):
        events.append((directory.name, arm, seed, chronicle, url))
        return json.dumps(trial(directory, arm, seed))

    def prove_run(_trial, row, _chronicle, _cluster, _servers, scripted):
        events.append(("proof", scripted))
        return [f"proof of {row['arm']}, seed {row['seed']}"], list(proof)

    monkeypatch.setattr(os, "pidfd_open", object(), raising=False)
    monkeypatch.setattr(demo, "scripted_model", lambda _: contextlib.nullcontext(("http://scripted/v1", None)))
    monkeypatch.setattr(demo, "check_model", lambda url, *_: events.append(("preflight", url)))
    monkeypatch.setattr(distributed, "deployment", lambda *_: contextlib.nullcontext(cluster))
    monkeypatch.setattr(distributed, "run_trial", run_trial)
    monkeypatch.setattr(distributed, "proof", prove_run)


REAL = ["--python", sys.executable, "--model-url", "http://127.0.0.1:9/v1", "--runs", "1"]


@pytest.mark.parametrize("change,code,message", [
    (repeated_failure, 0, "All checks passed."),
    (unfinished_job, 0, "All checks passed."),
    (early_end, 0, "A=output_limit"),
    (wrong_answer, 1, "Check failed: no-search, seed 42: 1 wrong complete answers"),
    # No pair of runs counts when the model server failed in one of them.
    (lambda rows: rows["search"]["agents"]["B"].update(end_reason="model_error"), 1,
     "Check failed: no pair of runs counts"),
])
def test_exit_status_with_another_model(monkeypatch, capsys, change, code, message):
    rows, events = {arm: run_row(arm) for arm in demo.ARMS}, []
    change(rows)
    use_stand_ins(monkeypatch, lambda _trial, arm, _seed: rows[arm], events=events)
    assert distributed.main(REAL) == code
    printed = capsys.readouterr().out
    assert message in printed and ("All checks passed." in printed) == (code == 0)
    assert events[0] == ("preflight", "http://127.0.0.1:9/v1")
    assert {event[4] for event in events if len(event) == 5} == {"http://127.0.0.1:9/v1"}
    assert [event for event in events if event[0] == "proof"] == [("proof", False)] * 2


def test_each_run_starts_after_the_servers_of_the_last_one_are_gone(monkeypatch, capsys):
    events = []
    use_stand_ins(monkeypatch, lambda _trial, arm, seed: run_row(arm, seed), events=events)
    assert distributed.main(["--python", sys.executable, "--runs", "2", "--seed", "5"]) == 0
    runs = [event for event in events if len(event) == 5]
    assert [event[:3] for event in runs] == [("trial-1", "search", 5), ("trial-2", "no-search", 5),
                                             ("trial-3", "no-search", 6), ("trial-4", "search", 6)]
    chronicles = [event[3] for event in runs]
    assert len(set(chronicles)) == 4
    assert [event for event in events if event[0] != "proof"] == [
        event for run, chronicle in zip(runs, chronicles) for event in (run, ("retire", chronicle))]
    printed = capsys.readouterr().out
    assert "2 planned runs per arm, 4 finished runs." in printed and "2 counted pairs." in printed
    assert printed.count("proof of ") == 4 and "All checks passed." in printed


@pytest.mark.parametrize("failure,complete,code", [
    (RuntimeError("later trial failed"), False, 1), (subprocess.TimeoutExpired("later trial", 10), False, 1),
    (demo.Stopped(signal.SIGINT), False, 130), (demo.Stopped(signal.SIGTERM), True, 143),
])
def test_a_failed_run_keeps_the_lines_before_it(tmp_path, monkeypatch, capsys, failure, complete, code):
    def trial(directory, arm, seed):
        directory.mkdir()
        line = json.dumps(run_row(arm, seed)) + "\n"
        if directory.name != "trial-3" or complete:
            (directory / "run.jsonl").write_text(line)
        if directory.name == "trial-3":
            raise failure
        return run_row(arm, seed)

    use_stand_ins(monkeypatch, trial, proof=["a field differs"])
    arguments = ["--python", sys.executable, "--runs", "2", "--seed", "5", "--keep", str(tmp_path / "saved")]
    assert distributed.main(arguments) == code
    output = capsys.readouterr()
    assert "later trial" in output.err or "Demo interrupted by SIG" in output.err
    finished = 3 if complete else 2
    assert f"2 planned runs per arm, {finished} finished runs." in output.out
    assert len(list((tmp_path / "saved").rglob("run.jsonl"))) == finished
    # The runs before it were checked. What the checks found is printed too.
    assert output.out.count("proof of ") == output.out.count("Check failed: ") == 2
    assert "2 of 4 planned runs were not checked." in output.out
    assert "All checks passed." not in output.out and "Host names" in output.out


# ------------------------------------------------------------------ the options and the model ----


MODEL_OPTIONS = [
    "--runs", "3", "--temperature", "0.2", "--token-limit", "1000", "--max-tokens", "77", "--model-timeout", "11",
    "--trial-timeout", "12", "--load-timeout", "13", "--model", "name", "--llama-server", "/opt/llama-server",
    "--llama-args=-ngl 99 --alias 'a b'", "--serve", "/models/a.gguf"]


@pytest.mark.parametrize("argv", [
    [], ["--runs", "2"], MODEL_OPTIONS, ["--serve", "a.gguf"], ["--model-url", "http://x/v1"]])
def test_model_options_are_those_of_the_demo(monkeypatch, argv):
    seen = []
    monkeypatch.setenv("WORK_DIR", "/nowhere")
    for module in (demo, distributed):
        monkeypatch.setattr(module, "run_demo", lambda args: seen.append(dict(vars(args))) or 0)
        assert module.main(argv) == 0
    expected, args = seen
    if not argv:
        assert expected.pop("runs") == 5 and args.pop("runs") == 1  # the scripted model does the same in every run
    assert args.keys() - expected.keys() == {"install", "python"}
    assert {name: args[name] for name in expected} == expected


@pytest.mark.parametrize("argv", [
    ["--llama-args=--host 0.0.0.0"], ["--llama-args=--port=80"], ["--runs", "0"], ["--max-tokens", "0"],
    ["--token-limit", "0"], ["--temperature", "-1"], ["--model-timeout", "0"], ["--serve", "a", "--model-url", "b"],
])
def test_model_options_are_checked(monkeypatch, capsys, argv):
    monkeypatch.setattr(distributed, "run_demo", lambda args: pytest.fail("the demo started"))
    with pytest.raises(SystemExit) as refused:
        distributed.main(argv)
    assert refused.value.code == 2 and "error: " in capsys.readouterr().err


def test_a_run_gets_the_options(tmp_path, monkeypatch):
    monkeypatch.setattr(distributed, "run_demo", lambda args: seen.append(args) or 0)
    seen, calls, waited = [], [], []
    distributed.main([*MODEL_OPTIONS, "--python", "/opt/python"])

    def command(argv, env, _label, timeout):
        calls.append((argv, env, timeout))
        if "--out" in argv:
            Path(argv[argv.index("--out") + 1]).write_text('{"a": "line"}\n')
        elif argv[-1] == "1":
            Path(argv[argv.index("--log") + 1]).write_text("")

    monkeypatch.setattr(demo, "run_command", command)
    monkeypatch.setattr(demo, "retire_run_children", lambda _: None)
    stand_in = SimpleNamespace(server=tmp_path / "bin/chronolog-mcp", work=tmp_path, wait_for_archive=waited.append)
    line = distributed.run_trial(seen[0], stand_in, tmp_path / "trial-1", "http://127.0.0.1:9/v1", "search", 5,
                                 "failure-memory-5")
    assert line == '{"a": "line"}' and waited == [[]]
    (loader, _, _), (runner, env, timeout) = calls
    assert loader[-2:] == ["--phase", "1"] and runner[0] == "/opt/python" and timeout == 12
    given = dict(zip(runner[3::2], runner[4::2]))
    assert {name: given[name] for name in (
        "--model-url", "--model", "--temperature", "--token-limit", "--max-tokens", "--model-timeout", "--seed")} == {
        "--model-url": "http://127.0.0.1:9/v1", "--model": "name", "--temperature": "0.2", "--token-limit": "1000",
        "--max-tokens": "77", "--model-timeout": "11.0", "--seed": "5"}
    assert env[demo.CHILD_TAG] == "failure-memory-5"
    assert "127.0.0.1" not in given["--server-command"]  # nothing in a container needs the model


FAKE_LLAMA = f"""#!{sys.executable}
import json, os, sys
from http.server import BaseHTTPRequestHandler, HTTPServer
with open(os.environ["LLAMA_CALL"], "w") as call:
    json.dump([os.getpid(), *sys.argv[1:]], call)
CALL = {{"id": "1", "type": "function", "function": {{"name": "demo_ready", "arguments": '{{"ready": true}}'}}}}
class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        self.rfile.read(int(self.headers.get("Content-Length", 0)))
        self.send_response(200)
        self.end_headers()
        message = {{"role": "assistant", "tool_calls": [CALL]}}
        self.wfile.write(json.dumps({{"choices": [{{"message": message}}]}}).encode())
    do_POST = do_GET
HTTPServer(("127.0.0.1", int(sys.argv[sys.argv.index("--port") + 1])), Handler).serve_forever()
"""


@pytest.mark.parametrize("ending,code", [
    ("done", 0), ("failed-start", 1), ("error", 1), ("interrupt", 130), ("daemons-left", 1)])
def test_the_model_server_is_local_and_stops_on_every_way_out(tmp_path, monkeypatch, capsys, ending, code):
    binary, call, works = tmp_path / "llama-server", tmp_path / "call", []
    binary.write_text(FAKE_LLAMA)
    binary.chmod(0o700)
    monkeypatch.setenv("LLAMA_CALL", str(call))
    preflight = demo.check_model

    def trial(_directory, arm, seed):
        if ending == "error":
            raise RuntimeError("no run")
        if ending == "interrupt":
            signal.raise_signal(signal.SIGINT)
            demo.check_interrupt()
        return run_row(arm, seed)

    @contextlib.contextmanager
    def deployment(_install, work, _keep):
        works.append(work)
        if ending == "failed-start":
            raise RuntimeError("no start")
        yield cluster
        if ending == "daemons-left":
            raise demo.DaemonsLeft("still there")

    events = []
    use_stand_ins(monkeypatch, trial, events=events)
    with distributed.deployment() as cluster:
        pass
    monkeypatch.setattr(distributed, "deployment", deployment)
    monkeypatch.setattr(demo, "check_model", preflight)
    try:
        assert distributed.main(["--python", sys.executable, "--runs", "1", "--serve", "/models/a.gguf",
                                 "--llama-server", str(binary), "--llama-args=-ngl 99",
                                 "--keep", str(tmp_path / "saved")]) == code
    finally:
        for work in works:
            shutil.rmtree(work, ignore_errors=True)
    pid, *arguments = json.loads(call.read_text())
    port = arguments[arguments.index("--port") + 1]
    assert arguments == ["-m", "/models/a.gguf", "--host", "127.0.0.1", "--port", port, "-ngl", "99"]
    assert {event[4] for event in events if len(event) == 5} <= {f"http://127.0.0.1:{port}/v1"}
    with pytest.raises(ProcessLookupError):
        os.kill(pid, 0)
    log, = (tmp_path / "saved").glob("*/model.log")
    assert "POST /v1/chat/completions" in log.read_text()
    if ending == "done":
        assert "Model scripted" in capsys.readouterr().out  # as the stand-in's run lines say


def test_the_log_of_a_model_server_that_cannot_start_is_kept(tmp_path, monkeypatch, capsys):
    binary = tmp_path / "llama-server"
    binary.write_text("#!/bin/sh\necho no memory >&2\nexit 3\n")
    binary.chmod(0o700)
    use_stand_ins(monkeypatch, None)
    monkeypatch.setattr(distributed, "deployment", lambda *_: pytest.fail("the cluster started without a model"))
    assert distributed.main(["--python", sys.executable, "--serve", "/models/a.gguf", "--llama-server", str(binary),
                             "--keep", str(tmp_path / "saved")]) == 1
    log, = (tmp_path / "saved").glob("*/model.log")
    assert log.read_text() == "no memory\n" and "model server exited 3" in capsys.readouterr().err


# ----------------------------------------------------------------- containers and cleanup ----


@pytest.mark.parametrize("identity,host", [
    ("failure-memory-9-A", "c4"), ("failure-memory-9-B", "c5"), ("failure-memory-9-C", "c1"),
    ("sim-notes-run-notes", "c7"), ("someone-else", None),
])
def test_each_server_starts_in_its_own_container(cluster, monkeypatch, identity, host):
    Path(cluster.run).mkdir()
    launcher = Path(cluster.install, "bin/chronolog-mcp")
    launcher.parent.mkdir(parents=True)
    launcher.write_text('#!/bin/bash\nprintf "%s\\n" "$CONTAINER" "$CHRONOLOG_HOME" "$@"\ncat\n')
    launcher.chmod(0o700)
    command = [cluster.server, "--client-conf", "/on/the/host", "--chronicle", "a b", "--identity", identity]
    monkeypatch.setenv(demo.CHILD_TAG, "failure-memory-9")
    done = subprocess.run(command, input="request", capture_output=True, text=True, timeout=10)
    if host is None:
        assert done.returncode == 2 and "no container for identity someone-else" in done.stderr
        return
    assert done.stdout.splitlines() == [
        host, f"{cluster.local}/state/failure-memory-9", "--client-conf", "/on/the/host", "--chronicle", "a b",
        "--identity", identity,
        "--client-conf", f"{cluster.run}/conf/default-chrono-client-conf.json", "--work-dir", cluster.local, "request"]
    assert cluster.servers() == {identity: {host}}
    with Path(cluster.run, "servers").open("a") as servers:
        servers.write(f"{identity} c2\n")
    assert cluster.servers() == {identity: {host, "c2"}}
    # The state of an identity belongs to one run. Without a run there is no place for it.
    monkeypatch.delenv(demo.CHILD_TAG)
    done = subprocess.run(command, input="request", capture_output=True, text=True, timeout=10)
    assert done.returncode and not done.stdout and demo.CHILD_TAG in done.stderr


def test_configuration_turns_on_the_lines_that_the_proof_reads():
    template = Path(__file__).resolve().parents[3] / "conf/default_conf.json.in"
    conf = distributed.configure(json.loads(template.read_text()))
    assert conf["chrono_keeper"]["DataStoreInternals"]["live_tail_read"] is True
    for component in ("chrono_keeper", "chrono_player"):
        monitor = conf[component]["Monitoring"]["monitor"]
        assert (monitor["level"], monitor["flushlevel"]) == ("trace", "trace")


def stubborn_daemon(cluster):
    """A daemon leaves the process group of the command that started it. This one ignores a polite stop."""
    ready = Path(cluster.run, "ready")
    daemon = subprocess.Popen(
        [sys.executable, "-c", "import pathlib, signal, sys, time; signal.signal(15, signal.SIG_IGN); "
         "pathlib.Path(sys.argv[1]).touch(); time.sleep(60)", str(ready)], start_new_session=True)
    while not ready.exists():
        assert daemon.poll() is None
        time.sleep(0.01)
    return daemon


@pytest.mark.parametrize("ending", ["done", "error", "interrupt", "failed-start", "failed-save"])
def test_every_way_out_stops_the_processes_and_removes_the_files(cluster, tmp_path, monkeypatch, ending):
    daemons = []

    def start(self):
        Path(self.run).mkdir()
        Path(self.local).mkdir()
        daemons.append(stubborn_daemon(self))
        if ending == "failed-start":
            raise RuntimeError("no start")

    def save(self, keep):
        if ending == "failed-save":
            raise subprocess.TimeoutExpired("docker cp", 1)

    monkeypatch.setattr(distributed.Cluster, "check", lambda self: None)
    monkeypatch.setattr(distributed.Cluster, "start", start)
    monkeypatch.setattr(distributed.Cluster, "save_logs", save)
    monkeypatch.setattr(distributed, "Cluster", lambda install, work: cluster)
    expected = {"done": contextlib.nullcontext(), "interrupt": pytest.raises(KeyboardInterrupt, match="SIGINT"),
                "failed-save": pytest.raises(subprocess.TimeoutExpired)}
    try:
        with expected.get(ending, pytest.raises(RuntimeError, match="no start|agent failed")):
            with demo.signal_handlers(), distributed.deployment(cluster.install, None, tmp_path):
                if ending == "error":
                    raise RuntimeError("agent failed")
                if ending == "interrupt":
                    signal.raise_signal(signal.SIGINT)
                    signal.raise_signal(signal.SIGINT)
                    demo.check_interrupt()
        assert daemons[0].wait(5) == -signal.SIGKILL
        assert not Path(cluster.run).exists() and not Path(cluster.local).exists()
    finally:
        daemons[0].kill()
        daemons[0].wait()


@pytest.mark.parametrize("trouble", ["hang", "fail"])
def test_a_broken_container_does_not_keep_the_others_from_being_cleaned(tmp_path, cluster, monkeypatch, trouble):
    daemon = None

    def start(self):
        nonlocal daemon
        self.local = str(tmp_path / "local")  # here /tmp/<tag> of a container would be the host's work directory
        Path(self.run).mkdir()
        Path(self.local).mkdir()
        daemon = stubborn_daemon(self)
        monkeypatch.setenv("BROKEN_CONTAINER", "c1")
        monkeypatch.setenv("BROKEN_BY", trouble)
        monkeypatch.setenv("BROKEN_LOG", str(tmp_path / "asked"))

    monkeypatch.setattr(distributed, "ANSWER_WAIT", 1)
    pause = time.sleep
    monkeypatch.setattr(time, "sleep", lambda seconds: pause(min(seconds, 0.01)))
    monkeypatch.setattr(distributed.Cluster, "check", lambda self: None)
    monkeypatch.setattr(distributed.Cluster, "start", start)
    work = None
    try:
        with pytest.raises(demo.DaemonsLeft) as error, demo.private_directory() as work:
            with distributed.deployment(cluster.install, work, None) as found:
                pass
        message = str(error.value)
        assert f"Processes of {work.name} may still run on c1." in message
        assert str(work) in message and work.is_dir()
        assert daemon.wait(5) == -signal.SIGKILL
        assert not Path(found.run).exists() and not Path(found.local).exists()
        if trouble == "hang":  # each question to it costs ANSWER_WAIT
            assert (tmp_path / "asked").read_text() == "asked\n"
    finally:
        daemon.kill()
        daemon.wait()
        shutil.rmtree(work, ignore_errors=True)


@pytest.mark.parametrize("trouble", [None, "hang", "fail"])
def test_the_servers_of_a_run_end_with_it(tmp_path, cluster, monkeypatch, trouble):
    """A server that hangs would keep the loader's identity locked for the next run."""
    cluster.local = str(tmp_path / "local")
    Path(cluster.run).mkdir()
    chronicle = f"failure-memory-{uuid4().hex}"
    daemon = stubborn_daemon(cluster)
    server = subprocess.Popen(
        [sys.executable, "-c", "import signal, time; signal.signal(15, signal.SIG_IGN); time.sleep(60)", chronicle],
        start_new_session=True)
    monkeypatch.setattr(distributed, "ANSWER_WAIT", 1)
    pause = time.sleep
    monkeypatch.setattr(time, "sleep", lambda seconds: pause(min(seconds, 0.01)))
    if trouble:
        monkeypatch.setenv("BROKEN_CONTAINER", "c5")
        monkeypatch.setenv("BROKEN_BY", trouble)
        monkeypatch.setenv("BROKEN_LOG", str(tmp_path / "asked"))
    try:
        with pytest.raises(RuntimeError, match=f"MCP servers of {chronicle} may still run on c5"
                           ) if trouble else contextlib.nullcontext():
            cluster.retire(chronicle)
        assert server.wait(5) == -signal.SIGKILL
        assert daemon.poll() is None
        # The cleanup asks every container again.
        monkeypatch.delenv("BROKEN_CONTAINER", raising=False)
        cluster.clear()
        assert daemon.wait(5) == -signal.SIGKILL
    finally:
        for process in (daemon, server):
            process.kill()
            process.wait()


CHECKOUT = str(Path(__file__).resolve().parents[3])


@pytest.mark.parametrize("owners,processes,message", [
    ([CHECKOUT] * 7, "77 /opt/chrono-keeper --config other.json\n", "already runs on c3: 77 "),
    ([CHECKOUT] * 7, "", "no ChronoLog installation with MCP"),
    ([*[CHECKOUT] * 6, "/home/someone/other"], "", "chronolog-c7 belongs to /home/someone/other, not to " + CHECKOUT),
    ([""] * 7, "", "chronolog-c1 belongs to no checkout"),
])
def test_start_refuses_a_cluster_that_it_cannot_use(cluster, monkeypatch, owners, processes, message):
    commands = []

    def printed(command, _label, **_):
        commands.append(command)
        if command[1] == "inspect":
            return "".join(f"{owner}\n" for owner in owners)
        return processes if "chronolog-c3" in command else ""

    monkeypatch.chdir(CHECKOUT)
    monkeypatch.setattr(distributed, "output", printed)
    with pytest.raises(RuntimeError, match=re.escape(message)):
        cluster.check()
    if set(owners) != {CHECKOUT}:
        assert [command[1] for command in commands] == ["inspect"]  # nothing ran in a container of another checkout


def test_daemons_must_run_where_the_script_places_them(cluster, monkeypatch):
    placed = {host: role for role, hosts in distributed.ROLES.items() for host in hosts}

    def printed(command, _label, **_):
        host = command[command.index("grc-iit") + 1].removeprefix("chronolog-")
        run = cluster.run if host != stranger else "/other/deployment"
        return f"{host}\n9 /opt/bin/chrono-{placed[host]} --config {run}/conf/x.json\n"

    monkeypatch.setattr(distributed, "output", printed)
    stranger = None
    assert cluster.daemons() == distributed.ROLES
    stranger = "c5"
    with pytest.raises(RuntimeError, match="'grapher': \\['c4'\\]"):
        cluster.daemons()


def test_an_interrupt_ends_a_command_in_a_container(cluster):
    started = time.monotonic()
    with pytest.raises(KeyboardInterrupt), demo.signal_handlers():
        previous = signal.signal(signal.SIGALRM, lambda *_: signal.raise_signal(signal.SIGINT))
        signal.setitimer(signal.ITIMER_REAL, 0.3)
        try:
            distributed.output(distributed.in_container("c1", "sleep", "30"), "wait")
        finally:
            signal.signal(signal.SIGALRM, previous)
    assert time.monotonic() - started < 5
