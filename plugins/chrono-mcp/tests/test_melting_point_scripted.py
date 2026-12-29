"""Check the scripted agents of the melting point demo against stand-ins for ChronoLog and the runners."""

import asyncio
import json
from pathlib import Path
import sys
import time

import pytest


DEMO = Path(__file__).resolve().parents[1] / "demo"
sys.path.insert(0, str(DEMO))

from melting_point import scripted
from melting_point.prompts import auditor_answer
from melting_point.scripted import Agent, Auditor, choose


def test_scripted_choice():
    assert [choose(1000, 1700, [], index) for index in range(3)] == [1175, 1350, 1525]
    assert choose(1175, 1525, [1350], 1) == 1393.75  # 1350 is taken: next point


def test_scripted_choice_goes_round_and_ends():
    assert choose(1000, 1700, [1525, 1612.5], 2) == 1087.5
    assert choose(1300, 1390, [1310, 1330, 1350, 1370, 1388], 0) is None


class World:
    """Records, runs and the melting point of one project, shared by the agents' tool calls."""

    def __init__(self, melting=1329.0, budget=4):
        self.melting, self.budget = melting, budget
        self.records, self.runs, self.failing = [], {}, set()
        self.unfinished_search = 1
        self.last_time = self.covered = 0

    def store(self, story, kind, attributes, content="", links=(), actor="runner"):
        self.last_time = max(self.last_time + 1, time.time_ns())
        event = {"story": story, "time": str(self.last_time), "client_id": "7", "index": str(len(self.records))}
        self.records.append({"id": event, "story": story, "kind": kind, "actor": actor, "links": list(links),
                             "attributes": {key: value if isinstance(value, str) else json.dumps(value)
                                            for key, value in attributes.items()},
                             "content": {"encoding": "utf8", "data": content}, "replaced_by": [], "final": True})
        return event

    def runner(self, agent):
        def start(temperature_k, timestep_fs=2, length_ps=100):
            mine = [run for run in self.runs.values() if run["agent"] == agent]
            if len(mine) >= self.budget:
                return {"refused": "used up"}
            name = f"{agent}-{len(mine) + 1}"
            story = f"run-{name}"
            event = self.store(story, "run.start", {"run": name}, "{}")
            failed = temperature_k in self.failing
            for when in range(0, 101, 2):
                energy = -20000 + (temperature_k - self.melting) * 0.00116 * 64 * when
                self.store(story, "run.sample", {"run": name}, json.dumps({"time_ps": when, "energy_ev": energy}))
            self.store(story, "run.end", {"run": name, "status": "failed" if failed else "completed",
                                          **({"error.type": "lost_atoms"} if failed else {})},
                       json.dumps({"status": "failed" if failed else "completed", "simulated_ps": 100}))
            self.runs[name] = {"run": name, "story": story, "start_event": {"chronicle": "melting", **event},
                               "agent": agent, "temperature_k": temperature_k, "state": "completed"}
            return self.runs[name]
        return start

    def tools(self, agent):
        """The call function of one agent, with the answers its two MCP servers give."""
        start, token = self.runner(agent), {}

        async def call(server, tool, **arguments):
            await asyncio.sleep(0)
            if server == "lammps":
                if tool == "submit_run":
                    return start(**arguments)
                mine = [run for run in self.runs.values() if run["agent"] == agent]
                return {"runs": mine, "left": self.budget - len(mine)}
            answer = {"verdict": "ok", "answer_complete": True, "has_more": False, "next_cursor": None}
            if tool == "context_open":
                return {**answer, "verdict": "open", "session_handle": arguments["name"],
                        "unresolved_operation_ids": []}
            if tool == "context_remember":
                event = self.store("campaign", arguments["kind"], arguments["attributes"], arguments["content"],
                                   arguments["links"], f'agent-context/v1:["{agent}","self"]')
                return {**answer, "verdict": "durable", "receipt": event}
            if tool == "context_search":
                assert set(arguments) & {"kinds", "event_ids"}
                if self.unfinished_search:
                    self.unfinished_search -= 1
                    return {**answer, "verdict": "incomplete: a keeper is starting", "events": []}
                # A search does not see the newest records yet, and says up to which time it looked.
                through, self.covered = self.covered, time.time_ns()
                keys = [{key: value for key, value in event.items() if key != "chronicle"}
                        for event in arguments.get("event_ids") or ()]
                found = [record for record in reversed(self.records)
                         if ("kinds" not in arguments or record["kind"] in arguments["kinds"])
                         and (not keys or record["id"] in keys)
                         and int(record["id"]["time"]) < int(arguments.get("until", through + 1))]
                return {**answer, "verdict": f"complete through {through}", "searched_through": str(through),
                        "events": found[:3], "has_more": len(found) > 3,
                        "searched_from": found[:3][-1]["id"]["time"] if found else "0"}
            # Unlike a search, these two leave the attributes out unless they are asked for all of a record.
            left_out = () if arguments.get("view") == "full" else ("attributes",)

            def read(name):
                return [{key: value for key, value in record.items()
                         if key not in ("story", "replaced_by", "final", *left_out)}
                        for record in self.records if record["story"] == name]
            if tool == "context_follow":
                [subscription] = arguments["subscriptions"]
                name = subscription["session_handle"]
                origin = subscription.get("from", "now")
                assert origin in ("now", "beginning", token.get(name))
                position = {"now": len(read(name)), "beginning": 0}.get(origin)
                position = int(origin) if position is None else position
                token[name] = str(position + 20)
                page = {"session_handle": name, "next_follow_token": token[name],
                        "events": read(name)[position:position + 20]}
                return {**answer, "verdict": "new events", "answer_complete": False, "pages": [page]}
            if tool == "context_recall":
                return {**answer, "events": read(arguments["session_handle"])}
            assert tool == "context_close"
            return {**answer, "verdict": "closed"}
        return call


@pytest.fixture(autouse=True)
def fast(monkeypatch):
    monkeypatch.setattr(scripted, "READ_SECONDS", 1)
    monkeypatch.setattr(scripted, "PAUSE_SECONDS", 0)


def work(world, *names, threshold=0.012):
    async def all_of_them():
        return await asyncio.gather(*(Agent(name, "abc".index(name[-1]), world.tools(name), threshold).run()
                                      for name in names))
    return asyncio.run(asyncio.wait_for(all_of_them(), 20))


def kinds(world, kind):
    return [record for record in world.records if record["kind"] == kind]


def test_three_agents_share_the_work():
    world = World()
    answers = work(world, "agent-a", "agent-b", "agent-c")
    conclusions = kinds(world, "conclusion")
    assert conclusions and all(
        (float(record["attributes"]["low_k"]), float(record["attributes"]["high_k"])) == (1306.25, 1350)
        for record in conclusions)
    assert len(world.runs) == 6
    assert all("1306.25" in answer and "1350" in answer for answer in answers)
    findings = {record["id"]["index"]: record for record in kinds(world, "finding")}
    for record in conclusions:
        support = [findings[link["event_id"]["index"]]["attributes"] for link in record["links"]
                   if link["type"] == "supported_by"]
        assert [(one["outcome"], float(one["temperature_k"])) for one in support] == [("freezes", 1306.25),
                                                                                    ("melts", 1350)]


def test_one_agent_alone_narrows_the_range_with_its_own_runs():
    world = World()
    work(world, "agent-b")
    assert len(world.runs) == 4 or kinds(world, "conclusion")
    assert {record["attributes"]["run"] for record in kinds(world, "finding")} == set(world.runs)


def test_each_finding_links_to_the_start_of_its_run():
    world = World()
    work(world, "agent-a", "agent-b", "agent-c")
    for record in kinds(world, "finding"):
        assert record["links"] == [{"type": "about", "event_id":
                                    world.runs[record["attributes"]["run"]]["start_event"]}]


def test_an_agent_that_was_interrupted_finishes_its_run_first():
    world = World()
    world.runner("agent-b")(1350)
    work(world, "agent-b")
    first = next(record for record in world.records if record["story"] == "campaign")
    assert (first["kind"], first["attributes"]["run"], first["attributes"]["outcome"]) == (
        "finding", "agent-b-1", "melts")
    assert [run["temperature_k"] for run in world.runs.values()].count(1350) == 1


def test_an_agent_stops_when_the_project_has_a_conclusion():
    world = World()
    world.store("campaign", "conclusion", {"low_k": 1300, "high_k": 1350})
    [answer] = work(world, "agent-a")
    assert "1300" in answer and not world.runs


def test_a_replaced_or_too_wide_conclusion_does_not_end_the_work():
    world = World()
    world.store("campaign", "conclusion", {"low_k": 1300, "high_k": 1350})
    world.records[0]["replaced_by"] = [{"story": "campaign"}]
    world.store("campaign", "conclusion", {"low_k": 1100, "high_k": 1500})
    work(world, "agent-a")
    assert world.runs


def test_a_failed_run_gives_a_failure_and_no_finding():
    world = World()
    world.failing = {1350}
    work(world, "agent-b")
    [record] = kinds(world, "failure")
    assert record["attributes"] == {"run": "agent-b-1", "app": "lammps", "error.type": "lost_atoms",
                                    "fix": "use a smaller timestep"}
    assert "agent-b-1" not in {found["attributes"]["run"] for found in kinds(world, "finding")}


def test_the_auditor_checks_the_runs_and_answers():
    world = World()
    work(world, "agent-a", "agent-b", "agent-c")
    text = asyncio.run(Auditor(world.tools("auditor"), 0.012).run())
    answer = auditor_answer(text)
    assert (answer["low_k"], answer["high_k"]) == (1306.25, 1350)
    assert sorted(answer["runs"]) == sorted(
        name for name, run in world.runs.items() if run["temperature_k"] in (1306.25, 1350))


def test_the_auditor_leaves_out_a_run_that_says_something_else():
    world = World()
    work(world, "agent-a", "agent-b", "agent-c")
    liar = next(name for name, run in world.runs.items() if run["temperature_k"] == 1350)
    for record in world.records:
        if record["story"] == f"run-{liar}" and record["kind"] == "run.sample":
            record["content"]["data"] = json.dumps({**json.loads(record["content"]["data"]), "energy_ev": -20000})
    assert liar not in auditor_answer(asyncio.run(Auditor(world.tools("auditor"), 0.012).run()))["runs"]


def test_a_write_that_is_not_durable_is_tried_again_with_the_same_operation():
    world, asked = World(), []
    call = world.tools("agent-b")

    async def shaky(server, tool, **arguments):
        if tool == "context_remember":
            asked.append(arguments["operation_id"])
            if len(asked) == 1:
                return {"verdict": "unknown", "message": "the event may be stored"}
        return await call(server, tool, **arguments)
    asyncio.run(Agent("agent-b", 1, shaky, 0.012).run())
    assert asked[0] == asked[1] and len(set(asked[1:])) == len(asked) - 1


def test_a_write_that_never_works_is_an_error():
    world = World()
    call = world.tools("agent-b")

    async def refused(server, tool, **arguments):
        if tool == "context_remember":
            return {"verdict": "rejected", "message": "the keeper WAL is full"}
        return await call(server, tool, **arguments)
    with pytest.raises(RuntimeError, match="context_remember.*WAL is full"):
        asyncio.run(Agent("agent-b", 1, refused, 0.012).run())


def test_an_agent_finds_what_it_wrote_before_it_was_interrupted():
    world = World()
    run = world.runner("agent-b")(1350)
    world.store("campaign", "finding", {"run": "agent-b-1", "temperature_k": 1350, "outcome": "melts"},
                links=[{"type": "about", "event_id": run["start_event"]}], actor='agent-context/v1:["agent-b","self"]')
    work(world, "agent-b")
    assert [record["attributes"]["run"] for record in kinds(world, "finding")].count("agent-b-1") == 1


def test_a_search_that_stays_behind_is_an_error():
    async def behind(server, tool, **arguments):
        return {"verdict": "complete through 5", "searched_through": "5", "events": [], "has_more": False}
    with pytest.raises(RuntimeError, match="complete through 5"):
        asyncio.run(Auditor(behind, 0.012).run())
