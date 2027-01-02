"""Agents without a model. They use the same tools as a model does and follow a fixed rule."""

import argparse
import asyncio
from contextlib import AsyncExitStack
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import time

from melting_point.prompts import AGENTS, number
from melting_point.runner import TEMPERATURE_K
from melting_point.simulation import SAMPLE_PS, energy_trend, outcome


GOAL_K = 80
PARTS = 8
APART_K = 10
WAIT_SECONDS = 300
READ_SECONDS = 60
RUN_END_SECONDS = 120  # The runner waits up to 60 s for the answer to a finished task claim.
WRITE_TRIES = 5
PAUSE_SECONDS = 2
STEP_K = 5
CLAIM_MINUTES = 30


def choose(low, high, tried, index):
    """The temperature for the agent with this index: one of seven points, the first that nobody has taken."""
    first = 2 * (index + 1)
    for offset in range(PARTS - 1):
        point = (first - 1 + offset) % (PARTS - 1) + 1
        temperature = low + (high - low) * point / PARTS
        if all(abs(temperature - other) > APART_K for other in tried):
            return temperature
    return None


def _time(row):
    return int(row["id"]["time"])


def _temperature(row):
    return number(row["attributes"].get("temperature_k"))


class _Tools:
    """Calls that both kinds of agent make."""

    def __init__(self, call, threshold):
        self.call = call
        self.threshold = threshold
        self.known = time.time_ns()  # Records up to here exist; a search must have looked at them.

    async def search(self, **filters):
        """Every matching record that no other replaces, newest first.

        A search sees records only some seconds after they were written. searched_through is the first time at
        which it did not look.
        """
        rows, until, deadline = [], None, time.monotonic() + READ_SECONDS
        while True:
            bound = {} if until is None else {"until": until}
            page = await self.call("chronolog", "context_search", max_results=50, **filters, **bound)
            if page["verdict"].startswith("complete") and (until or int(page["searched_through"]) > self.known):
                rows += page["events"]
                if not page["has_more"]:
                    return [row for row in rows if not row["replaced_by"]]
                until = page["searched_from"]
            elif time.monotonic() >= deadline:
                raise RuntimeError(f"context_search: {page['verdict']}: {page.get('message')}")
            else:
                await asyncio.sleep(PAUSE_SECONDS)

    async def open(self, name, access, create=False):
        opened = await self.call("chronolog", "context_open", name=name, access=access, create=create)
        if opened["verdict"] != "open":
            raise RuntimeError(f"context_open {name}: {opened['verdict']}: {opened.get('message')}")
        if opened["unresolved_operation_ids"] and access == "read_write":
            await self.call("chronolog", "context_reconcile", session_handle=opened["session_handle"])
        return opened["session_handle"]

    def judge(self, events):
        """What a run's records say, as (trend, outcome)."""
        samples = [json.loads(event["content"]["data"]) for event in events if event["kind"] == "run.sample"]
        trend = energy_trend(sorted(samples, key=lambda sample: sample["time_ps"]))
        return trend, outcome(trend, self.threshold)


class Agent(_Tools):
    """Look at the shared records, take a temperature nobody has, run it and write down what happened."""

    def __init__(self, name, index, call, threshold, *, claims=False):
        super().__init__(call, threshold)
        self.claims = claims
        self._claimed = {}
        self._claim_ends = {}  # by this host's steady clock
        self.name = name
        self.index = index
        self.handle = None
        self._refused = []
        self._plans = 0

    async def run(self):
        self.handle = await self.open("campaign", "read_write", create=True)
        while True:
            mine = await self.call("lammps", "list_my_runs")
            written = {row["attributes"].get("run") for row in await self.records()
                       if row["kind"] in ("finding", "failure") and self._is_mine(row)}
            for run in mine["runs"]:
                if run["run"] not in written:
                    await self.finish(run)
            rows = await self.after_the_others()
            done = self._conclusion(rows)
            if done:
                return "The project has a range: {low_k} to {high_k} K.".format(**done["attributes"])
            low, high = self._bounds(rows)
            if low[1] and high[1] and high[0] - low[0] <= GOAL_K:
                return await self.conclude(low, high)
            if not mine["left"]:
                return f"No runs left. The range is {low[0]:g} to {high[0]:g} K."
            tried = [_temperature(row) for row in rows if row["kind"] in ("plan", "finding")] + self._refused
            temperature = choose(low[0], high[0], [value for value in tried if value is not None], self.index)
            if temperature is None:
                return f"No untried temperature left. The range is {low[0]:g} to {high[0]:g} K."
            # Before the claim, so that a wait that ends in an error leaves no task claim held.
            await self.runner_is_free()
            if self.claims and not await self.may_run(temperature):
                self._refused.append(temperature)
                continue
            # Also counts the plans of refused runs and of a session that was ended: their operation ids are used.
            saved = sum(row["kind"] == "plan" and self._is_mine(row) for row in rows)
            self._plans = max(self._plans, saved) + 1
            await self.remember(f"plan-{self._plans}", "plan", {"temperature_k": temperature}, [],
                                f"Next run at {temperature:g} K, inside {low[0]:g} to {high[0]:g} K.")
            if self.claims and time.monotonic() >= self._claim_ends[temperature]:
                # Somebody else may have the temperature since. Its plan is written, so it is not chosen again.
                del self._claimed[temperature]
                continue
            run = await self.call("lammps", "submit_run", temperature_k=temperature)
            if "refused" in run:
                if run.get("reason") in ("held", "already_yours", "done", "failed_before"):
                    self._refused.append(temperature)
                    continue
                raise RuntimeError(f"submit_run: {run['refused']}")

    async def claim(self, temperature):
        """The answer to a claim of the temperature's 5 K step: start, already_yours or a refusal."""
        for attempt in range(WRITE_TRIES):
            if attempt:
                await asyncio.sleep(PAUSE_SECONDS)
            asked = time.monotonic()
            answer = await self.call("chronolog", "context_task_claim", type="melt",
                                     parameters={"temperature_k": temperature}, steps={"temperature_k": STEP_K},
                                     minutes=CLAIM_MINUTES)
            if answer["verdict"] in ("start", "already_yours"):
                self._claimed[temperature] = answer
                self._claim_ends[temperature] = asked + 60 * CLAIM_MINUTES
            if answer["verdict"] in ("start", "already_yours", "held", "done", "failed_before"):
                return answer
        held = answer.get("claim") or {}
        if answer["verdict"] == "unknown" and held.get("state") == "held":
            await self.call("chronolog", "context_task_end", task=answer["task"], number=held["number"],
                            outcome="released")
        raise RuntimeError(f"context_task_claim at {temperature:g} K: {answer['verdict']}: {answer.get('message')}")

    async def may_run(self, temperature):
        """Whether a claim of the temperature told this agent to start a new run there."""
        for _ in range(2):
            claimed = await self.claim(temperature)
            if claimed["verdict"] != "already_yours":
                return claimed["verdict"] == "start"
            # No run of this agent is going on, so it releases the claim, and claims once more.
            await self.end_claim(temperature, "released")
        return False

    async def end_claim(self, temperature, outcome, event_id=None):
        """End the claim of a run with its record. A session that took over an interrupted one asks for the number."""
        claimed = self._claimed.pop(temperature, None) or await self.claim(temperature)
        if claimed["verdict"] not in ("start", "already_yours"):
            return
        answer = await self.call("chronolog", "context_task_end", task=claimed["task"], number=claimed["number"],
                                 outcome=outcome, event_id=event_id)
        if answer["verdict"] != "ended":
            raise RuntimeError(f"context_task_end {claimed['task']}: {answer['verdict']}: {answer.get('message')}")

    async def runner_is_free(self):
        """Wait for the runner, which finishes the last run's task claim after it has written run.end."""
        deadline = time.monotonic() + RUN_END_SECONDS
        while True:
            runs = (await self.call("lammps", "list_my_runs"))["runs"]
            running = [run["run"] for run in runs if run["state"] == "running"]
            if not running:
                return
            if time.monotonic() >= deadline:
                raise RuntimeError(f"{running[0]} is still running after {RUN_END_SECONDS} s")
            await asyncio.sleep(PAUSE_SECONDS)

    def _is_mine(self, row):
        return f'["{self.name}",' in row["actor"]

    async def records(self):
        return await self.search(kinds=["plan", "finding", "failure", "conclusion"], stories=["campaign"])

    async def after_the_others(self):
        """The records once every plan made before my last result has a result, or after a time limit."""
        deadline = time.monotonic() + WAIT_SECONDS
        while True:
            rows = await self.records()
            results = [row for row in rows if row["kind"] in ("finding", "failure")]
            last = max((_time(row) for row in results if self._is_mine(row)), default=0)
            open_plans = [plan for plan in rows if plan["kind"] == "plan" and _time(plan) < last and not any(
                row["actor"] == plan["actor"] and _time(row) > _time(plan) for row in results)]
            if not open_plans or self._conclusion(rows) or time.monotonic() >= deadline:
                return rows
            await asyncio.sleep(PAUSE_SECONDS)

    @staticmethod
    def _conclusion(rows):
        for row in rows:
            low, high = (number(row["attributes"].get(name)) for name in ("low_k", "high_k"))
            if row["kind"] == "conclusion" and None not in (low, high) and 0 < high - low <= GOAL_K:
                return row
        return None

    @staticmethod
    def _bounds(rows):
        """The highest temperature that froze and the lowest that melted, each with its finding."""
        low, high = (TEMPERATURE_K[0], None), (TEMPERATURE_K[1], None)
        for row in rows:
            temperature = _temperature(row)
            if row["kind"] != "finding" or temperature is None:
                continue
            if row["attributes"].get("outcome") == "freezes" and temperature > low[0]:
                low = temperature, row
            if row["attributes"].get("outcome") == "melts" and temperature < high[0]:
                high = temperature, row
        return low, high

    async def finish(self, run):
        """Follow a run to its end and write what it shows."""
        events, end = await self.follow(run["story"])
        about = [{"type": "about", "event_id": run["start_event"]}]
        if end["attributes"]["status"] == "failed":
            receipt = await self.remember(f"failure-{run['run']}", "failure", {
                "run": run["run"], "app": "lammps", "error.type": end["attributes"].get("error.type", "unknown"),
                "fix": "use a smaller timestep"}, about, f"{run['run']} failed.")
            if self.claims:
                await self.end_claim(run["temperature_k"], "failed", receipt)
            return
        trend, said = self.judge(events)
        receipt = await self.remember(f"finding-{run['run']}", "finding", {
            "run": run["run"], "temperature_k": run["temperature_k"], "outcome": said}, about,
            f"{run['run']} at {run['temperature_k']:g} K: "
            + ("too few samples." if trend is None else f"energy trend {trend:+.4f} eV/ps per cell, {said}."))
        if self.claims:
            await self.end_claim(run["temperature_k"], "done", receipt)

    async def follow(self, story):
        """Every record of a run from its first on, as they arrive, and its run.end."""
        handle = await self.open(story, "read_only")
        events, end, position, quiet = {}, None, {"from": "beginning"}, time.monotonic()
        while True:
            answer = await self.call("chronolog", "context_follow", timeout_s=10, view="full",
                                     subscriptions=[{"session_handle": handle, **position}])
            for page in answer.get("pages") or ():
                position = {"from": page["next_follow_token"]}
                for event in page["events"]:
                    events[event["id"]["index"]] = event
                    quiet = time.monotonic()
                    end = event if event["kind"] == "run.end" else end
            if end:
                # The end can arrive before the last samples. A failed run may have none, and none are needed.
                if end["attributes"]["status"] == "failed":
                    break
                samples = sum(event["kind"] == "run.sample" for event in events.values())
                if samples > json.loads(end["content"]["data"])["simulated_ps"] / SAMPLE_PS:
                    break
            if time.monotonic() - quiet > READ_SECONDS:
                raise RuntimeError(f"{story} gave nothing new for {READ_SECONDS} s: {answer['verdict']}")
        await self.call("chronolog", "context_close", session_handle=handle)
        return list(events.values()), end

    async def conclude(self, low, high):
        links = [{"type": "supported_by", "event_id": found["id"]} for _, found in (low, high)]
        runs = " and ".join(found["attributes"]["run"] for _, found in (low, high))
        text = f"The melting point is between {low[0]:g} and {high[0]:g} K, shown by {runs}."
        await self.remember("conclusion", "conclusion", {"low_k": low[0], "high_k": high[0]}, links, text)
        return text

    async def remember(self, operation, kind, attributes, links, content):
        """Store a record durably and return its receipt. A repeat with the same operation id stores it once."""
        for attempt in range(WRITE_TRIES):
            if attempt:
                await asyncio.sleep(PAUSE_SECONDS)
            answer = await self.call("chronolog", "context_remember", session_handle=self.handle,
                                     operation_id=operation, content=content, kind=kind, attributes=attributes,
                                     links=links)
            if answer["verdict"] == "durable":
                self.known = max(self.known, int(answer["receipt"]["time"]))
                return answer["receipt"]
        raise RuntimeError(f"context_remember {operation}: {answer['verdict']}: {answer.get('message')}")


class Auditor(_Tools):
    """Read the conclusion, follow its links and look at the runs' own data."""

    async def run(self):
        conclusions = await self.search(kinds=["conclusion"], stories=["campaign"])
        if not conclusions:
            return "The project has no conclusion."
        newest = conclusions[0]
        support = [link["event_id"] for link in newest["links"] if link["type"] == "supported_by"]
        found = await self.search(event_ids=support) if support else []
        confirmed = []
        for row in found:
            run = row["attributes"].get("run")
            trend, said = self.judge(await self.recall(f"run-{run}"))
            if said == row["attributes"].get("outcome"):
                confirmed.append(run)
        low, high = (number(newest["attributes"].get(name)) for name in ("low_k", "high_k"))
        return (f"The conclusion says {low:g} to {high:g} K. {len(confirmed)} of {len(found)} runs show it.\n"
                + json.dumps({"low_k": low, "high_k": high, "runs": confirmed}))

    async def recall(self, story):
        handle = await self.open(story, "read_only")
        events, position, deadline = {}, {}, time.monotonic() + READ_SECONDS
        while True:
            page = await self.call("chronolog", "context_recall", session_handle=handle, **position)
            events.update((event["id"]["index"], event) for event in page.get("events") or ())
            position = {"cursor": page["next_cursor"]} if page["has_more"] else {}
            if any(event["kind"] == "run.end" for event in events.values()):
                await self.call("chronolog", "context_close", session_handle=handle)
                return list(events.values())
            if time.monotonic() >= deadline:
                raise RuntimeError(f"{story} has no run.end: {page['verdict']}")
            if not page["has_more"]:
                await asyncio.sleep(PAUSE_SECONDS)


class ScriptedSessions:
    """Start scripted agents as processes of their own and read what they did from their logs."""

    def __init__(self, python, directory, threshold, env, *, agent_claims=False):
        self.agent_claims = agent_claims
        self.python = python
        self.directory = Path(directory)
        self.threshold = threshold
        self.env = dict(env, PYTHONPATH=str(Path(__file__).resolve().parents[1]), PYTHONDONTWRITEBYTECODE="1")
        self._processes = {}
        self._ended = set()

    def start(self, agent, servers, prompt):
        session = f"{agent}-session-{1 + sum(name.startswith(agent) for name in self._processes)}"
        command = [self.python, "-m", "melting_point.scripted", "--agent", agent, "--threshold", repr(self.threshold),
                   "--log", self.directory / f"{session}.jsonl"]
        for name, url in servers.items():
            command += [f"--{name}", url]
        if self.agent_claims and "lammps" in servers:
            command += ["--claims"]
        with (self.directory / f"{session}.log").open("wb") as out:
            self._processes[session] = subprocess.Popen(
                command, env=self.env, stdin=subprocess.DEVNULL, stdout=out, stderr=subprocess.STDOUT,
                start_new_session=True)
        return session

    def running(self, session):
        return self._processes[session].poll() is None

    def end(self, session):
        if self.running(session):
            self._ended.add(session)
            os.killpg(self._processes[session].pid, signal.SIGKILL)
            self._processes[session].wait()

    def close(self):
        for session in self._processes:
            self.end(session)

    def _entries(self, session):
        try:
            lines = (self.directory / f"{session}.jsonl").read_text(encoding="utf-8").splitlines(keepends=True)
        except FileNotFoundError:
            return []
        # A session that was ended can leave half a line.
        return [json.loads(line) for line in lines if line.endswith("\n")]

    def calls(self, session):
        agent = session.rsplit("-session-", 1)[0]
        return [{"agent": agent, "session": session, **entry} for entry in self._entries(session) if "tool" in entry]

    def answer(self, session):
        return next((entry["text"] for entry in self._entries(session) if "text" in entry), "")

    def tokens(self, session):
        return {"input": 0, "output": 0}

    def technical(self, session):
        code = self._processes[session].poll()
        if code and session not in self._ended:
            return [f"{session} ended with status {code}; see {session}.log"]
        return []


async def _work(args):
    # The only place that uses the MCP client.
    from mcp import ClientSession
    from mcp.client.streamable_http import streamable_http_client

    with args.log.open("a", encoding="utf-8") as log:
        async with AsyncExitStack() as stack:
            servers = {}
            for name in ("chronolog", "lammps"):
                if getattr(args, name):
                    read, write = await stack.enter_async_context(streamable_http_client(getattr(args, name)))
                    servers[name] = await stack.enter_async_context(ClientSession(read, write))
                    await servers[name].initialize()

            async def call(server, tool, **arguments):
                started = time.time_ns()
                result = await servers[server].call_tool(tool, arguments)
                text = result.content[0].text if result.content else ""
                if result.is_error:
                    raise RuntimeError(f"{tool}: {text}")
                answer = json.loads(text)
                log.write(json.dumps({"tool": tool, "started_at_ns": started, "finished_at_ns": time.time_ns(),
                                      "arguments": arguments, "answer": answer}) + "\n")
                log.flush()
                return answer

            agent = (Agent(args.agent, AGENTS.index(args.agent), call, args.threshold, claims=args.claims)
                     if args.lammps else Auditor(call, args.threshold))
            text = await agent.run()
        log.write(json.dumps({"text": text}) + "\n")


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--agent", required=True)
    parser.add_argument("--threshold", type=float, required=True)
    parser.add_argument("--chronolog", required=True, metavar="URL")
    parser.add_argument("--lammps", metavar="URL", help="the agent's runner; without one it is the auditor")
    parser.add_argument("--log", type=Path, required=True)
    parser.add_argument("--claims", action="store_true", help="claim each temperature before its run")
    asyncio.run(_work(parser.parse_args(argv)))
    return 0


if __name__ == "__main__":
    sys.exit(main())
