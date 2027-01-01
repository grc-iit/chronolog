"""Check the process that writes the melting point demo's data, with a stand-in for the ChronoLog client."""

import json
import os
from pathlib import Path
import signal
import sys
import time

import pytest


DEMO = Path(__file__).resolve().parents[1] / "demo"
sys.path.insert(0, str(DEMO))

from melting_point.recorder import RecordError, Recorder


FAKE_CLIENT = '''
import enum, json, os
print("a line the native client prints", flush=True)
def store(entry):
    with open(os.environ["STORED"], "a") as out:
        out.write(json.dumps(entry) + "\\n")
class Durability(enum.Enum):
    Accepted = 0
    Durable = 1
class LogEventOptions:
    durability = Durability.Accepted
class Result:
    def __init__(self, status, timestamp, index):
        self.status, self.timestamp, self.event_index = status, timestamp, index
class Handle:
    def __init__(self, story):
        self.story, self.count = story, 0
    def append_event(self, record, kind="", actor="", attributes=None, links=None, options=None):
        if self.story == "refused":
            return Result(-20, 0, 0)
        self.count += 1
        store(dict(story=self.story, record=record, kind=kind, actor=actor, attributes=attributes,
                   durability=options.durability.name))
        return Result(0, 999 + self.count, self.count)
class ClientPortalServiceConf:
    def __init__(self, *values): self.values = values
class ClientQueryServiceConf(ClientPortalServiceConf): pass
class Client:
    def __init__(self, portal, query): self.endpoints = [portal.values, query.values]
    def Connect(self):
        return -8 if "UNREACHABLE" in os.environ else 0
    def Disconnect(self):
        store({"call": "Disconnect"}); return 0
    def client_id(self): return 42
    def CreateChronicle(self, name):
        store({"call": "CreateChronicle", "name": name, "endpoints": self.endpoints}); return -6
    def AcquireStory(self, chronicle, story):
        store({"call": "AcquireStory", "story": story}); return 0, Handle(story)
    def ReleaseStory(self, chronicle, story):
        store({"call": "ReleaseStory", "story": story}); return 0
'''


def endpoint(port, provider):
    return {"rpc": {"protocol_conf": "ofi+tcp", "service_ip": "127.0.0.1", "service_base_port": port,
                    "service_provider_id": provider}}


@pytest.fixture
def start(tmp_path):
    (tmp_path / "py_chronolog_client.py").write_text(FAKE_CLIENT)
    conf = tmp_path / "client.json"
    conf.write_text(json.dumps({"chrono_client": {"VisorClientPortalService": endpoint(5555, 55),
                                                  "ClientQueryService": endpoint(5557, 57)}}))
    started = []

    def launch(**extra):
        env = dict(os.environ, PYTHONPATH=os.pathsep.join((str(tmp_path), str(DEMO))),
                   STORED=str(tmp_path / "stored.jsonl"), PYTHONDONTWRITEBYTECODE="1", **extra)
        command = [sys.executable, "-m", "melting_point.recorder", "--client-conf", str(conf),
                   "--chronicle", "melting"]
        started.append(Recorder(command, env, tmp_path / "recorder.log"))
        return started[-1]

    yield launch
    for recorder in started:
        recorder.close()


@pytest.fixture
def recorder(start):
    return start()


@pytest.fixture
def stored(tmp_path):
    def read(*, calls=False):
        rows = map(json.loads, (tmp_path / "stored.jsonl").read_text().splitlines())
        return [row for row in rows if ("call" in row) == calls]
    return read


def test_a_durable_record_returns_its_event_id(recorder, stored):
    event = recorder.append("run-a-1", "run.start", {"seed": 7}, {"run": "a-1", "temperature_k": "1350"}, durable=True)
    assert event == {"chronicle": "melting", "story": "run-a-1", "time": "1000", "client_id": "42", "index": "1"}
    assert stored()[0] == {"story": "run-a-1", "record": '{"seed": 7}', "kind": "run.start", "actor": "runner",
                           "attributes": {"run": "a-1", "temperature_k": "1350"}, "durability": "Durable"}


def test_a_sample_is_not_durable_and_the_story_is_acquired_once(recorder, stored):
    for step in (0, 1000):
        recorder.append("run-a-1", "run.sample", {"step": step}, {"run": "a-1"})
    assert [row["durability"] for row in stored()] == ["Accepted", "Accepted"]
    assert [row["call"] for row in stored(calls=True)] == ["CreateChronicle", "AcquireStory"]
    assert stored(calls=True)[0]["endpoints"] == [["ofi+tcp", "127.0.0.1", 5555, 55],
                                                  ["ofi+tcp", "127.0.0.1", 5557, 57]]


def test_a_refused_write_raises_and_the_next_one_works(recorder):
    with pytest.raises(RecordError, match="run.start.*refused.*-20"):
        recorder.append("refused", "run.start", {}, {}, durable=True)
    assert recorder.append("run-a-1", "run.start", {}, {}, durable=True)["index"] == "1"


def test_a_dead_recorder_raises_instead_of_waiting(recorder, tmp_path):
    recorder.append("run-a-1", "run.start", {}, {})
    os.kill(recorder.process.pid, signal.SIGKILL)
    started = time.monotonic()
    for _ in range(2):
        with pytest.raises(RecordError, match="recorder.log"):
            recorder.append("run-a-1", "run.sample", {}, {})
    assert time.monotonic() - started < 5


def test_a_recorder_that_does_not_answer_is_ended(recorder, monkeypatch):
    recorder.append("run-a-1", "run.start", {}, {})
    monkeypatch.setattr("melting_point.recorder.ANSWER_SECONDS", 0.2)
    os.kill(recorder.process.pid, signal.SIGSTOP)
    with pytest.raises(RecordError, match="no answer"):
        recorder.append("run-a-1", "run.sample", {}, {})
    assert recorder.process.wait(timeout=5) == -signal.SIGKILL


def test_no_connection_is_an_error_of_the_first_record(start):
    with pytest.raises(RecordError, match="recorder.log"):
        start(UNREACHABLE="1").append("run-a-1", "run.start", {}, {}, durable=True)


def test_last_releases_the_story(recorder, stored):
    recorder.append("run-a-1", "run.sample", {}, {})
    recorder.append("run-a-1", "run.end", {}, {}, durable=True, last=True)
    assert [row["call"] for row in stored(calls=True)] == ["CreateChronicle", "AcquireStory", "ReleaseStory"]
    assert stored()[-1]["kind"] == "run.end"
    recorder.close()
    assert [row["call"] for row in stored(calls=True)][-1] == "Disconnect"
    assert recorder.process.returncode == 0


def test_close_releases_open_stories(recorder, stored):
    recorder.append("run-a-1", "run.sample", {}, {})
    recorder.close()
    assert [row["call"] for row in stored(calls=True)][-2:] == ["ReleaseStory", "Disconnect"]


FAKE_CLAIMS_CLIENT = FAKE_CLIENT + '''
class EventId:
    def __init__(self, chronicle, story, time, client_id, index):
        self.chronicle, self.story, self.time, self.client_id, self.index = chronicle, story, time, client_id, index
class TaskClaimState(enum.Enum):
    Held = 1
    Done = 2
    Failed = 3
    Released = 4
    Replaced = 5
    Expired = 6
class TaskAnswer(enum.Enum):
    Start = 1
    StartUnconfirmed = 2
    AlreadyYours = 3
    Held = 4
    Done = 5
    FailedBefore = 6
    Lost = 7
    Unknown = 8
    Refused = 9
class TaskName:
    def __init__(self, name, rounded):
        self.name, self.rounded = name, rounded
def task_name(type_name, parameters=None, steps=None):
    t = parameters["temperature_k"]
    step = (steps or {}).get("temperature_k", 5)
    used = int(round(t / step) * step)
    rounded = [("temperature_k", f"{t:g}", str(used))] if used != t else []
    return TaskName(f"{type_name}/temperature_k={used}", rounded)
class TaskClaim:
    def __init__(self, chronicle, task, holder, note, number, claimed_at, until, state, result=None):
        self.chronicle, self.task, self.holder, self.note = chronicle, task, holder, note
        self.request_id, self.number, self.claimed_at, self.until = "req-1", number, claimed_at, until
        self.state, self.result = state, result
class TaskResult:
    def __init__(self, answer, status, task, claim=None, now=10**12, reason=""):
        self.answer, self.status, self.task, self.request_id = answer, status, task, "req-1"
        self.reason, self.now, self.claim, self.previous = reason, now, claim, None
        self.outcome_record, self.record_missing = None, False
class TaskClaimReply:
    def __init__(self, status, claim=None):
        self.status, self.claim = status, claim
class TaskClaims:
    def __init__(self, client, chronicle, ask_for_ms=60000, look_up_for_ms=30000):
        self.client, self.chronicle = client, chronicle
        store({"call": "TaskClaims", "chronicle": chronicle, "ask_for_ms": ask_for_ms,
               "look_up_for_ms": look_up_for_ms})
    def start(self, task, holder, seconds=600, note="", request_id="", after=0, look_up=True):
        store({"call": "start", "task": task, "holder": holder, "seconds": seconds, "note": note, "after": after})
        if task.endswith("=1400") and after == 0:
            claim = TaskClaim(self.chronicle, task, "agent-b", "agent-b-1", 7, 10**12, 10**12 + 600 * 10**9,
                              TaskClaimState.Held)
            return TaskResult(TaskAnswer.Held, -33, task, claim, now=10**12)
        claim = TaskClaim(self.chronicle, task, holder, note, 8, 10**12, 10**12 + seconds * 10**9, TaskClaimState.Held)
        return TaskResult(TaskAnswer.Start, 0, task, claim, now=10**12)
    def finish(self, task, number, outcome, result=None, text="", error_type=""):
        ev = None if result is None else {"chronicle": result.chronicle, "story": result.story,
                                          "time": str(result.time), "client_id": str(result.client_id),
                                          "index": str(result.index)}
        store({"call": "finish", "task": task, "number": number, "outcome": outcome.name, "result": ev,
               "text": text, "error_type": error_type})
        claim = TaskClaim(self.chronicle, task, "agent-a", text, number, 10**12, 10**12, outcome, result)
        ans = TaskAnswer.FailedBefore if outcome == TaskClaimState.Failed else TaskAnswer.Done
        return TaskResult(ans, 0, task, claim, now=10**12)
Client.ReleaseTaskClaim = lambda self, chronicle, task, number: (
    store({"call": "ReleaseTaskClaim", "chronicle": chronicle, "task": task, "number": number})
    or TaskClaimReply(0, TaskClaim(chronicle, task, "agent-a", "", number, 0, 0, TaskClaimState.Released))
)
'''


@pytest.fixture
def claims_recorder(tmp_path):
    (tmp_path / "py_chronolog_client.py").write_text(FAKE_CLAIMS_CLIENT)
    conf = tmp_path / "client.json"
    conf.write_text(json.dumps({"chrono_client": {"VisorClientPortalService": endpoint(5555, 55),
                                                  "ClientQueryService": endpoint(5557, 57)}}))
    env = dict(os.environ, PYTHONPATH=os.pathsep.join((str(tmp_path), str(DEMO))),
               STORED=str(tmp_path / "stored.jsonl"), PYTHONDONTWRITEBYTECODE="1")
    command = [sys.executable, "-m", "melting_point.recorder", "--client-conf", str(conf), "--chronicle", "melting"]
    rec = Recorder(command, env, tmp_path / "recorder.log")
    yield rec
    rec.close()


def test_task_claims_start_finish_and_release(claims_recorder, stored):
    started = claims_recorder.start_task("melt", {"temperature_k": 1348}, {"temperature_k": 5},
                                         "agent-a", 1800, note="agent-a-1")
    assert started["answer"] == "start"
    assert started["task"] == "melt/temperature_k=1350"
    assert started["rounded"] == [["temperature_k", "1348", "1350"]]
    assert started["claim"]["number"] == 8

    held = claims_recorder.start_task("melt", {"temperature_k": 1400}, {"temperature_k": 5},
                                      "agent-a", 1800, note="agent-a-2")
    assert held["answer"] == "held" and held["claim"]["holder"] == "agent-b" and held["claim"]["number"] == 7

    event = {"chronicle": "melting", "story": "run-agent-a-1", "time": "2000", "client_id": "42", "index": "5"}
    finished = claims_recorder.finish_task("melt/temperature_k=1350", 8, "done", result=event, text="agent-a-1")
    assert finished["answer"] == "done" and finished["claim"]["result"] == event

    released = claims_recorder.release_task("melt/temperature_k=1350", 8)
    assert released["status"] == 0

    calls = stored(calls=True)
    tc = next(c for c in calls if c["call"] == "TaskClaims")
    assert (tc["chronicle"], tc["ask_for_ms"], tc["look_up_for_ms"]) == ("melting", 10000, 20000)
    fin = next(c for c in calls if c["call"] == "finish")
    assert (fin["outcome"], fin["result"]) == ("Done", event)
    assert any(c["call"] == "ReleaseTaskClaim" and c["number"] == 8 for c in calls)


def test_claim_timeout_returns_unknown(claims_recorder, monkeypatch):
    claims_recorder.append("run-a-1", "run.start", {}, {})
    monkeypatch.setattr("melting_point.recorder.CLAIM_ANSWER_SECONDS", 0.2)
    os.kill(claims_recorder.process.pid, signal.SIGSTOP)
    answer = claims_recorder.start_task("melt", {"temperature_k": 1350}, {"temperature_k": 5},
                                        "agent-a", 1800, note="agent-a-1")
    assert answer["answer"] == "unknown"
    assert answer.get("recorder_gone") is True
    assert "no answer" in answer["reason"]
    assert claims_recorder.process.wait(timeout=5) == -signal.SIGKILL


def test_recorder_error_on_claim_counts_as_unknown(claims_recorder, monkeypatch):
    monkeypatch.setattr(claims_recorder, "_exchange", lambda req, timeout: ({"error": "client crashed"}, None))
    started = claims_recorder.start_task("melt", {"temperature_k": 1350}, {"temperature_k": 5},
                                         "agent-a", 1800, note="agent-a-1")
    assert started == {"answer": "unknown", "reason": "client crashed"}
    finished = claims_recorder.finish_task("melt/temperature_k=1350", 8, "done")
    assert finished == {"answer": "unknown", "reason": "client crashed"}


def test_claim_calls_wait_sixty_seconds(claims_recorder, monkeypatch):
    from melting_point import recorder as mod
    assert mod.CLAIM_ANSWER_SECONDS == 60
    timeouts = []
    real_exchange = claims_recorder._exchange

    def spy(req, timeout):
        timeouts.append(timeout)
        return real_exchange(req, timeout)

    monkeypatch.setattr(claims_recorder, "_exchange", spy)
    claims_recorder.start_task("melt", {"temperature_k": 1350}, {"temperature_k": 5}, "agent-a", 1800, note="agent-a-1")
    claims_recorder.finish_task("melt/temperature_k=1350", 8, "done")
    assert timeouts == [60, 60]
