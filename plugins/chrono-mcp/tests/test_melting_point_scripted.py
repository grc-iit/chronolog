"""Check the scripted agents of the melting point demo against stand-ins for ChronoLog and the runners."""

import asyncio
import json
from pathlib import Path
import sys
import time
from types import SimpleNamespace

import pytest


HERE = Path(__file__).resolve().parent
DEMO = HERE.parent / "demo"
sys.path[:0] = [str(DEMO), str(HERE)]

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
        self.records, self.runs, self.failing, self.not_starting = [], {}, set(), set()
        self.unfinished_search = 1
        self.last_time = self.covered = 0
        self.operations = {}

    def store(self, story, kind, attributes, content="", links=(), actor="runner"):
        # The next search looks exactly up to this record, which is then not in its answer.
        self.last_time = self.covered = max(self.last_time + 1, time.time_ns())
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
            error = ("start_error" if temperature_k in self.not_starting
                     else "lost_atoms" if temperature_k in self.failing else None)
            status, simulated = "failed" if error else "completed", 0 if error == "start_error" else 100
            for when in range(0, simulated + 1, 2) if simulated else ():
                energy = -20000 + (temperature_k - self.melting) * 0.00116 * 64 * when
                self.store(story, "run.sample", {"run": name}, json.dumps({"time_ps": when, "energy_ev": energy}))
            self.store(story, "run.end", {"run": name, "status": status, **({"error.type": error} if error else {})},
                       json.dumps({"status": status, "simulated_ps": simulated}))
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
                # The MCP server keeps the operations of an agent, also for its next session.
                digest = json.dumps({key: value for key, value in arguments.items() if key != "session_handle"})
                if self.operations.setdefault((agent, arguments["operation_id"]), digest) != digest:
                    return {**answer, "verdict": "rejected", "message": "this operation id has other content"}
                event = self.store("campaign", arguments["kind"], arguments["attributes"], arguments["content"],
                                   arguments["links"], f'agent-context/v1:["{agent}","self"]')
                return {**answer, "verdict": "durable", "receipt": event}
            if tool == "context_search":
                assert set(arguments) & {"kinds", "event_ids"}
                if self.unfinished_search:
                    self.unfinished_search -= 1
                    return {**answer, "verdict": "incomplete: a keeper is starting", "events": []}
                # A search does not see the newest records yet, and says before which time it looked.
                through, self.covered = self.covered, time.time_ns()
                keys = [{key: value for key, value in event.items() if key != "chronicle"}
                        for event in arguments.get("event_ids") or ()]
                found = [record for record in reversed(self.records)
                         if ("kinds" not in arguments or record["kind"] in arguments["kinds"])
                         and (not keys or record["id"] in keys)
                         and int(record["id"]["time"]) < int(arguments.get("until", through))]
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


def test_a_run_that_failed_before_its_first_sample_gives_a_failure_and_the_agent_goes_on():
    world = World()
    world.not_starting = {1350}
    work(world, "agent-b")
    assert [record["kind"] for record in world.records if record["story"] == "run-agent-b-1"] == [
        "run.start", "run.end"]
    [record] = kinds(world, "failure")
    assert (record["attributes"]["run"], record["attributes"]["error.type"]) == ("agent-b-1", "start_error")
    assert "agent-b-2" in {found["attributes"]["run"] for found in kinds(world, "finding")}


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


def test_two_agents_asking_for_the_same_temperature_one_runs_and_the_refused_goes_on():
    world = World()
    claimed = set()
    refusals = []

    def claiming_tools(agent):
        base_call = world.tools(agent)

        async def call(server, tool, **arguments):
            if server == "lammps" and tool == "submit_run":
                step = round(arguments["temperature_k"] / 5) * 5
                if step in claimed:
                    reply = {"refused": f"The run was not started because melt/temperature_k={step} is held.",
                             "reason": "held", "task": f"melt/temperature_k={step}", "number": 1,
                             "holder": "agent-a", "minutes_left": 29.0, "note": "agent-a-1", "result": None}
                    refusals.append((agent, arguments["temperature_k"], reply))
                    return reply
                claimed.add(step)
            return await base_call(server, tool, **arguments)
        return call

    async def race():
        # Both agents have index 0 so both pick 1175 K first.
        return await asyncio.gather(
            Agent("agent-a", 0, claiming_tools("agent-a"), 0.012).run(),
            Agent("agent-b", 0, claiming_tools("agent-b"), 0.012).run(),
        )

    answers = asyncio.run(asyncio.wait_for(race(), 20))
    assert len(refusals) >= 1
    assert sum(run["temperature_k"] == 1175 for run in world.runs.values()) == 1
    assert all(any(run["agent"] == agent for run in world.runs.values()) for agent in ("agent-a", "agent-b"))
    assert all(answers)


def test_a_plan_after_a_refusal_and_an_interruption_gets_a_number_of_its_own():
    class Interrupted(Exception):
        pass

    world, asked = World(), []
    base_call = world.tools("agent-b")

    async def call(server, tool, **arguments):
        if tool == "submit_run":
            asked.append(arguments["temperature_k"])
            if len(asked) == 1:
                return {"refused": "The run was not started because the task is held.", "reason": "held"}
            await base_call(server, tool, **arguments)
            raise Interrupted
        return await base_call(server, tool, **arguments)

    with pytest.raises(Interrupted):
        asyncio.run(Agent("agent-b", 1, call, 0.012).run())
    asyncio.run(asyncio.wait_for(Agent("agent-b", 1, base_call, 0.012).run(), 20))
    plans = [operation for _, operation in world.operations if operation.startswith("plan-")]
    assert plans == [f"plan-{number}" for number in range(1, len(plans) + 1)] and len(plans) > 2


def test_a_search_sees_the_record_that_was_written_before_it():
    async def write_and_look():
        agent = Agent("agent-b", 1, World().tools("agent-b"), 0.012)
        await agent.remember("plan-1", "plan", {"temperature_k": 1350}, [], "")
        return await agent.records()
    assert [row["kind"] for row in asyncio.run(asyncio.wait_for(write_and_look(), 5))] == ["plan"]


def test_a_plan_number_is_not_used_again_when_no_search_shows_the_plan():
    world, refused = World(), []
    base_call = world.tools("agent-b")

    async def call(server, tool, **arguments):
        if tool == "submit_run" and not refused:
            refused.append(arguments["temperature_k"])
            return {"refused": "The run was not started because the task is held.", "reason": "held"}
        answer = await base_call(server, tool, **arguments)
        if tool == "context_search":
            answer["events"] = [row for row in answer["events"] if row["kind"] != "plan"]
        return answer
    asyncio.run(asyncio.wait_for(Agent("agent-b", 1, call, 0.012).run(), 20))
    plans = [operation for _, operation in world.operations if operation.startswith("plan-")]
    assert plans == [f"plan-{number}" for number in range(1, len(plans) + 1)] and len(plans) > 2


def slow_to_finish(world, agent, shown):
    """The runner goes on for some calls after run.end, because it still finishes the task claim."""
    base_call, left = world.tools(agent), {}

    async def call(server, tool, **arguments):
        answer = await base_call(server, tool, **arguments)
        if tool == "submit_run":
            if any(left.values()):
                return {"refused": "a run is still running; wait for it or stop it"}
            left[answer["run"]] = shown
        if tool == "list_my_runs":
            answer = {**answer, "runs": [{**run, "state": "running" if left[run["run"]] else "completed"}
                                         for run in answer["runs"]]}
            left.update((name, count - 1) for name, count in left.items() if count)
        return answer
    return call


def test_an_agent_waits_until_the_runner_has_finished_the_last_run():
    world = World()
    asyncio.run(asyncio.wait_for(Agent("agent-b", 1, slow_to_finish(world, "agent-b", 4), 0.012).run(), 20))
    assert len(world.runs) > 1


def test_a_run_that_the_runner_never_finishes_is_an_error(monkeypatch):
    monkeypatch.setattr(scripted, "RUN_END_SECONDS", 0.1, raising=False)
    world = World()
    with pytest.raises(RuntimeError, match="agent-b-1 is still running after"):
        asyncio.run(asyncio.wait_for(Agent("agent-b", 1, slow_to_finish(world, "agent-b", 10**9), 0.012).run(), 20))


def test_one_scripted_run_matches_with_and_without_claims(tmp_path):
    """Without refusals, a scripted agent sees the same tool answers and writes the same records with or without claims."""
    from melting_point.runner import Runs
    from test_melting_point_runner import FakeClaimRecorder, FakeRecorder, FakeSimulation

    def execute_one(with_claims):
        world = World(budget=1)
        rec = FakeClaimRecorder() if with_claims else FakeRecorder()
        out = tmp_path / ("claims" if with_claims else "plain")
        out.mkdir()
        runs = Runs("agent-a", 1, 100, None, rec, out, simulate=FakeSimulation, claims=with_claims)
        base_call = world.tools("agent-a")
        seen = []

        async def call(server, tool, **arguments):
            if server == "lammps":
                if tool == "submit_run":
                    ans = runs.submit_run(**arguments)
                    seen.append((tool, ans))
                    # Mirror the runner's records into World so Agent.follow reads them.
                    while runs.run_status(ans["run"])["state"] == "running":
                        await asyncio.sleep(0.005)
                    for entry in rec.records:
                        if entry["story"] == ans["story"]:
                            world.store(entry["story"], entry["kind"], entry["attributes"],
                                        json.dumps(entry["content"]))
                    return ans
                if tool == "list_my_runs":
                    ans = runs.list_my_runs()
                    seen.append((tool, ans))
                    return ans
            return await base_call(server, tool, **arguments)

        try:
            answer = asyncio.run(asyncio.wait_for(Agent("agent-a", 0, call, 0.012).run(), 10))
        finally:
            runs.close()
        saved_runs = [json.loads(line) for line in (out / "runs.jsonl").read_text().splitlines()]
        return answer, seen, saved_runs, rec

    plain_ans, plain_seen, [plain_run], _ = execute_one(False)
    claim_ans, claim_seen, [claim_run], claim_rec = execute_one(True)
    assert plain_ans == claim_ans
    assert plain_seen == claim_seen
    assert "task" not in plain_run and "claim_number" not in plain_run
    assert claim_run["task"] == "melt/temperature_k=1175" and claim_run["claim_number"] == 11
    assert claim_rec.finished_claims[0]["outcome"] == "done"


class ClaimWorld(World):
    """A world with the task claim tools of the ChronoLog servers, as one agent after another sees them."""

    def __init__(self, **options):
        super().__init__(**options)
        self.claims, self.ends, self.calls, self.number = {}, [], [], 100

    def tools(self, agent):
        base_call = super().tools(agent)

        async def call(server, tool, **arguments):
            if tool == "context_task_claim":
                assert (arguments["type"], arguments["steps"]) == ("melt", {"temperature_k": 5})
                step = int(arguments["parameters"]["temperature_k"] / 5 + 0.5) * 5
                self.calls.append((agent, "claim", step))
                held = self.claims.get(step)
                if held is None:
                    self.number += 1
                    held = self.claims[step] = {"number": self.number, "holder": agent, "state": "held"}
                    verdict = "start"
                elif held["state"] == "done":
                    verdict = "done"
                else:
                    verdict = "already_yours" if held["holder"] == agent else "held"
                return {"verdict": verdict, "task": f"melt/temperature_k={step}", "number": held["number"]}
            if tool == "context_task_end":
                step = int(arguments["task"].rpartition("=")[2])
                assert self.claims[step]["number"] == arguments["number"]
                assert self.claims[step]["holder"] == agent
                self.claims[step]["state"] = arguments["outcome"]
                if arguments["outcome"] == "released":
                    del self.claims[step]  # A released task is free again.
                self.ends.append((agent, step, arguments["outcome"], arguments.get("event_id")))
                return {"verdict": "ended"}
            if tool == "submit_run":
                self.calls.append((agent, "submit", int(arguments["temperature_k"] / 5 + 0.5) * 5))
            return await base_call(server, tool, **arguments)
        return call


def claiming(world, *agents):
    async def all_of_them():
        return await asyncio.gather(*(
            Agent(name, index, world.tools(name), 0.012, claims=True).run() for name, index in agents))
    return asyncio.run(asyncio.wait_for(all_of_them(), 20))


def test_a_claiming_agent_claims_before_each_run_and_ends_the_claim_with_its_finding():
    world = ClaimWorld()
    claiming(world, ("agent-a", 0), ("agent-b", 1), ("agent-c", 2))
    assert world.runs
    for position, (agent, what, step) in enumerate(world.calls):
        if what == "submit":
            assert (agent, "claim", step) in world.calls[:position]
    findings = {record["attributes"]["run"]: record["id"] for record in kinds(world, "finding")}
    assert len(world.ends) == len(world.runs) == len(findings)
    assert {outcome for _, _, outcome, _ in world.ends} == {"done"}
    assert sorted(event["index"] for _, _, _, event in world.ends) == sorted(
        event["index"] for event in findings.values())


def test_a_refused_claim_makes_a_claiming_agent_take_another_temperature():
    world = ClaimWorld()
    claiming(world, ("agent-a", 0), ("agent-b", 0))
    steps = [step for _, what, step in world.calls if what == "submit"]
    assert len(steps) == len(set(steps))
    assert sum(step == 1175 for step in steps) == 1
    assert {run["agent"] for run in world.runs.values()} == {"agent-a", "agent-b"}


def test_a_failed_run_ends_its_claim_as_failed_with_the_failure_record():
    world = ClaimWorld()
    world.failing = {1350}
    claiming(world, ("agent-b", 1))
    [record] = kinds(world, "failure")
    assert world.ends[0] == ("agent-b", 1350, "failed", {**record["id"]})


def test_an_interrupted_claiming_agent_ends_the_claim_of_its_old_run():
    world = ClaimWorld()
    world.runner("agent-b")(1350)
    world.claims[1350] = {"number": 7, "holder": "agent-b", "state": "held"}
    claiming(world, ("agent-b", 1))
    assert world.ends[0][:3] == ("agent-b", 1350, "done")


def test_a_claiming_agent_releases_a_claim_it_was_not_told_to_start_and_claims_again():
    """A lookup can fail and leave the claim held. The next answer is already_yours, which is no start."""
    world = ClaimWorld(budget=1)
    base_call, log = world.tools("agent-b"), []

    async def call(server, tool, **arguments):
        answer = await base_call(server, tool, **arguments)
        if tool == "context_task_claim":
            if not log:
                answer = {**answer, "verdict": "unknown", "message": "the claim may be yours"}
            log.append(answer["verdict"])
        if tool == "context_task_end":
            log.append(arguments["outcome"])
        if tool == "submit_run":
            log.append("submit")
        return answer

    asyncio.run(asyncio.wait_for(Agent("agent-b", 1, call, 0.012, claims=True).run(), 20))
    assert log == ["unknown", "already_yours", "released", "start", "submit", "done"]


@pytest.mark.parametrize("answers", [
    # Twice a lookup fails and leaves the claim held, each followed by already_yours.
    ["unknown", "already_yours", "unknown", "already_yours"],
    # No lookup ever succeeds, so the agent gives up.
    ["unknown"] * scripted.WRITE_TRIES,
])
def test_a_claiming_agent_leaves_no_claim_held_at_a_temperature_it_does_not_run(answers):
    world, left = ClaimWorld(budget=1), list(answers)
    base_call = world.tools("agent-b")

    async def call(server, tool, **arguments):
        answer = await base_call(server, tool, **arguments)
        if tool == "context_task_claim" and left:
            verdict = left.pop(0)
            assert verdict == "unknown" or answer["verdict"] == verdict
            answer = {**answer, "verdict": verdict, "claim": {"number": answer["number"], "state": "held"}}
        return answer

    agent = Agent("agent-b", 1, call, 0.012, claims=True)
    if len(set(answers)) == 1:
        with pytest.raises(RuntimeError, match="context_task_claim"):
            asyncio.run(asyncio.wait_for(agent.run(), 20))
    else:
        asyncio.run(asyncio.wait_for(agent.run(), 20))
    assert [claim for claim in world.claims.values() if claim["state"] == "held"] == []


@pytest.mark.parametrize("late, submitted", [(1799, True), (1800, False)])
def test_a_claiming_agent_does_not_submit_after_the_time_of_its_claim(monkeypatch, late, submitted):
    """The answer to the claim and the record of the plan can take so long that another agent has the temperature."""
    world, passed = ClaimWorld(budget=1), [0]
    monkeypatch.setattr(scripted, "time", SimpleNamespace(
        time_ns=time.time_ns, monotonic=lambda: passed[0]))
    base_call, steps = world.tools("agent-b"), []

    async def call(server, tool, **arguments):
        answer = await base_call(server, tool, **arguments)
        if tool == "context_task_claim" or tool == "context_remember" and len(steps) == 1:
            steps.append(tool)
            if len(steps) <= 2:
                passed[0] += late / 2
        return answer

    asyncio.run(asyncio.wait_for(Agent("agent-b", 1, call, 0.012, claims=True).run(), 20))
    first = [step for _, what, step in world.calls if what == "claim"][0]
    assert ((("agent-b", "submit", first) in world.calls), len(world.runs)) == (submitted, 1)


def test_a_claiming_agent_keeps_no_claim_when_the_runner_never_finishes(monkeypatch):
    monkeypatch.setattr(scripted, "RUN_END_SECONDS", 0.1)
    world = ClaimWorld()
    call = slow_to_finish(world, "agent-b", 10**9)
    with pytest.raises(RuntimeError, match="agent-b-1 is still running after"):
        asyncio.run(asyncio.wait_for(Agent("agent-b", 1, call, 0.012, claims=True).run(), 20))
    assert [claim["state"] for claim in world.claims.values()] == ["done"]


def test_a_claiming_scripted_agent_is_asked_for_on_the_command_line(tmp_path, monkeypatch):
    commands = []

    class Popen:
        def __init__(self, command, **options):
            commands.append([str(part) for part in command])

    monkeypatch.setattr(scripted.subprocess, "Popen", Popen)
    for claims in (False, True):
        sessions = scripted.ScriptedSessions("python", tmp_path, 0.012, {}, agent_claims=claims)
        sessions.start("agent-a", {"chronolog": "u", "lammps": "v"}, "prompt")
    assert ["--claims" in command for command in commands] == [False, True]
