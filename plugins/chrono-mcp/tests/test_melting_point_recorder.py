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
