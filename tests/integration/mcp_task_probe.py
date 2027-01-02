#!/usr/bin/env python3
"""The checks of mcp_task_test.sh: the task claim tools of real MCP servers against a private deployment.

The deployment, the servers and the searches are those of mcp_probe.py and mcp_search_probe.py.
"""

import argparse
import contextlib
import json
import os
from pathlib import Path
import re
import select
import shutil
import signal
import subprocess
import tempfile
import time
import traceback

from event_filter_probe import archived_ranges
from mcp_probe import (CHRONICLE, INTERRUPTS, MARGIN, NS, cleanup_on_exit, interrupt, read_json, require, say, wait_for)
from mcp_search_probe import (ACCEPT, CHUNK, LATE, READABLE, Command, Scenario, SearchStack, actor_of, opened, remember,
                              search, settled, wait_shown)

RESULTS, OUTCOMES = "Results", "task.outcomes"
TOOL = 10  # seconds, the server's own limit for one tool call
CLAIM = TOOL + 35  # context_task_claim has 30 s more to look for an earlier outcome, and 5 s to end after it
SLACK = 2  # for the way of a question and its answer on a busy host
EXIT = 5 + SLACK  # a server that is told to stop has 5 s to release and disconnect
SHORT = 0.5  # minutes of a task claim that nobody ends
READY = 60  # a keeper that has just started, or registered again, makes reads complete within a few seconds
ROUNDS = 5
TRIES = 5  # to meet a certain moment
DAEMONS_LOCK = Path("/tmp/chronolog-daemons.lock")
CLAIM_KEYS = ("story", "time", "client_id", "index")


def session_of(pid):
    """Processes of the session that a server started, without those that have ended."""
    found = []
    for path in Path("/proc").glob("[0-9]*/stat"):
        with contextlib.suppress(FileNotFoundError, ProcessLookupError):
            fields = path.read_text().rsplit(")", 1)[1].split()
            if int(fields[3]) == pid and fields[0] not in "ZX":
                found.append(int(path.parent.name))
    return found


class TaskStack(SearchStack):
    """The deployment with the WAL sync hold in its daemons. Its clean() also finds what a job started in a process
    group of its own."""

    def __init__(self, install, work, protocol, hold_lib):
        super().__init__(install, work, protocol, None, None)
        self.tool = TOOL
        self.deploy_env.update(
            LD_PRELOAD=os.pathsep.join(filter(None, (str(hold_lib), self.env.get("LD_PRELOAD")))),
            CHRONOLOG_TEST_HOLD_WAL_SYNC=str(self.hold), CHRONOLOG_TEST_WAL_SYNC_HELD=str(self.held))

    def visor_log(self):
        path = read_json(self.work / "conf/chrono-visor-conf.json")["chrono_visor"]["Monitoring"]["monitor"]["file"]
        return Path(path).read_text(errors="replace")

    def lookups_begun(self):
        """How many clients acquired the outcome story, which is how a lookup begins. Only a Debug visor logs it."""
        return self.visor_log().count(f"is added to StoryName={OUTCOMES}")

    def daemon(self, name):
        if name != "visor":
            return super().daemon(name)
        pid, = [pid for pid, path in self.pids().items() if Path(path) == self.work / "conf/chrono-visor-conf.json"]
        return pid

    def kill_visor(self):
        pid = self.daemon("visor")
        self.signal_owned(pid, signal.SIGKILL)
        wait_for("the visor to be gone", MARGIN, lambda _: pid not in self.pids(), 0.02)

    def start_visor(self):
        """Starts the visor again and waits until every daemon has registered with it."""
        for attempt in range(1, TRIES + 1):
            before = len(self.visor_log())
            try:
                self.command(f"restart-visor-{attempt}", self.start_budget, "--restart-visor")
                break
            except AssertionError:
                # It does not start on a port for answers that the one before it used shortly ago.
                if attempt == TRIES or "Refusing startup on recent sending port" not in self.visor_log()[before:]:
                    raise

        def registered(_):
            log = self.visor_log()[before:]
            return log.count("New Keeper Registered") >= 2 and "Register Player" in log

        wait_for("the keepers and the player to register with the new visor", READY, registered)

    def is_own(self, pid):
        """Whether this live process is one that this run started: all of them inherited its CHRONOLOG_HOME."""
        mark = os.fsencode(f"CHRONOLOG_HOME={self.env['CHRONOLOG_HOME']}")
        with contextlib.suppress(OSError):
            return mark in Path(f"/proc/{pid}/environ").read_bytes().split(b"\0")
        return False

    def kill_own(self, pid):
        """The pidfd binds the signal to the process that is looked at again here, even if the PID is reused."""
        with contextlib.suppress(ProcessLookupError):
            fd = os.pidfd_open(pid)
            try:
                if self.is_own(pid):
                    signal.pidfd_send_signal(fd, signal.SIGKILL)
            finally:
                os.close(fd)

    def clean(self):
        def retire(_):
            left = [pid for pid in (int(path.name) for path in Path("/proc").glob("[0-9]*")) if self.is_own(pid)]
            for pid in left:
                self.kill_own(pid)
            return not left

        with cleanup_on_exit(lambda: wait_for("every process of the run to be gone", MARGIN, retire, 0.05)):
            super().clean()


# ----------------------------------------------------------------- answers ----


def timed(*questions, limit=None):
    """Ask every (server, tool, arguments) before the first answer is read. Returns the answers, each of which came
    within `limit` or the limit of its tool."""
    asked = [(server, tool, server.begin(tool, **arguments), time.monotonic()) for server, tool, arguments in questions]
    answers = []
    for server, tool, request, began in asked:
        allowed = limit or (CLAIM if tool == "context_task_claim" else TOOL)
        answer = server.finish(request, tool, began + allowed + TOOL)
        took = time.monotonic() - began
        say(f"{server.label}: {tool} {took:.2f}s: {answer['verdict']}: {answer.get('message')}")
        require(took <= allowed + SLACK, f"{server.label}: {tool} took {took:.2f}s, its limit is {allowed}s")
        answers.append(answer)
    return answers


def claim(server, task):
    return timed((server, "context_task_claim", {"task": task}))[0]


def end(server, task, number, event_id):
    return timed((server, "context_task_end",
                  {"task": task, "number": number, "outcome": "done", "event_id": event_id}))[0]


def claimed(server, task, unsure=False):
    """Ask until the answer is known, and do what an unknown one says. unsure: an answer before this call was unknown.
    A task claim that such an answer left behind is given back, because its look for an earlier outcome never ended."""
    deadline = time.monotonic() + READY
    while True:
        answer = claim(server, task)
        if answer["verdict"] != "unknown" and not (unsure and answer["verdict"] == "already_yours"):
            return answer
        unsure = True
        require(time.monotonic() < deadline, f"{server.label}: {task} is still not known: {answer}")
        require("ot start" in answer["message"], f"the answer does not say that the work must wait: {answer}")
        if answer["claim"] and answer["claim"]["state"] == "held":
            server.call("context_task_end", task=task, number=answer["number"], outcome="released")


def started(server, task, unsure=False):
    answer = claimed(server, task, unsure)
    require(answer["verdict"] == "start" and answer["claim"]["state"] == "held"
            and answer["claim"]["holder"] == actor_of(server.label), f"{server.label}: no start of {task}: {answer}")
    return answer


def listed(server, task):
    """The newest task claim of a task."""
    answer = server.call("context_tasks", prefix=task)
    return next((row for row in answer.get("tasks", []) if row["task"] == task), None)


def ended(server, task, number, receipt):
    answer = end(server, task, number, receipt)
    require(answer["verdict"] == "ended" and answer["claim"]["state"] == "done" and answer["number"] == number
            and not answer["record_missing"] and answer["outcome_record"]["story"] == OUTCOMES
            and same_id(answer["claim"]["result"], receipt), f"{server.label}: end of {task}: {answer}")
    return answer


def same_id(one, other):
    """A record's id names its chronicle only outside of it."""
    return all(one[key] == other[key] for key in CLAIM_KEYS) \
        and one.get("chronicle", CHRONICLE) == other.get("chronicle", CHRONICLE)


def followed(server, answer):
    """The one record that a claim's result names, found as the answer's text says."""
    result = answer["claim"]["result"]
    require("context_search" in answer["message"] and result["chronicle"] == CHRONICLE,
            f"no way to the result: {answer}")

    def look():
        found = search(server, chronicle=result["chronicle"], event_ids=[result])
        return len(found["events"]) == 1, found

    row, = wait_shown("the record that the claim names", READABLE + MARGIN, look)["events"]
    require(same_id(row["id"], result), f"another record than {result}: {row}")
    return row


def outcome_records(server, tasks, since):
    """The claim numbers in the outcome records of each task, from a read that is complete and final."""
    until = time.time_ns()

    def look():
        found = search(server, stories=[OUTCOMES], kinds=["task.done", "task.failed"], since=str(since),
                       until=str(until), max_results=1000)
        return settled(found), found

    rows = wait_shown("a complete read of the outcome records", CHUNK + LATE + READY, look, 0.5)["events"]
    return {task: [row["attributes"]["task.claim_number"] for row in rows if row["attributes"]["task.name"] == task]
            for task in tasks}


# --------------------------------------------------------------- the checks ----


CHECKS = {
    1: "of two servers that claim a task at once one may start, and the other finds its result",
    2: "a server killed after its start goes on with the same number",
    3: "a task finished by chronolog-claim run is done for an agent",
    4: "a new catalog knows from the archive what is done",
    5: "without the visor the tools answer in time, and later the same calls leave one record",
    6: "a server that stops during the lookup of a start ends in time, and one agent starts",
}


class TaskScenario(Scenario):
    """Check 4 replaces the catalog, so it is the last one. What it must find was written by check 1."""

    def __init__(self, stack, claim_cli):
        super().__init__(stack, CHECKS)
        self.claim_cli = claim_cli
        self.finished = None

    def run(self):
        self.stack.start("start")
        for number, action in ((1, self.two_at_once), (3, self.batch_job), (2, self.killed), (6, self.stopping),
                               (5, self.without_visor), (4, self.new_catalog)):
            self.check(number, action)

    def result(self, server, handle, text):
        return remember(server, handle, f"{text}-{time.time_ns()}", text, kind="run.end")

    def two_at_once(self):
        with self.stack.server("one") as one, self.stack.server("two") as two:
            handles = {server: opened(server, RESULTS) for server in (one, two)}
            for server in (one, two):  # the first reads of a new keeper are not complete yet
                started(server, f"warm-up/{server.label}")
            wins, tries = {one: 0, two: 0}, 0
            while sum(wins.values()) < ROUNDS:
                tries += 1
                require(tries <= ROUNDS + TRIES, f"only {sum(wins.values())} of {tries - 1} rounds without an unknown")
                task = f"race/{tries}"
                order = (one, two) if tries % 2 else (two, one)
                answers = timed(*((server, "context_task_claim", {"task": task}) for server in order))
                verdicts = [answer["verdict"] for answer in answers]
                require(verdicts.count("start") <= 1, f"{task}: both may start: {answers}")
                if "unknown" in verdicts:
                    say(f"not counted: {task}: {verdicts}")
                    continue
                require(sorted(verdicts) == ["held", "start"], f"{task}: {verdicts}: {answers}")
                (loser, lost), (winner, won) = sorted(zip(order, answers), key=lambda pair: pair[1]["verdict"])
                wins[winner] += 1
                require(won["claim"]["holder"] == lost["claim"]["holder"] == actor_of(winner.label)
                        and won["number"] == lost["number"] and "Do not start it" in lost["message"],
                        f"{task}: started {won}, held {lost}")
                receipt = self.result(winner, handles[winner], f"{task} by {winner.label}")
                done = ended(winner, task, won["number"], receipt)
                told = claim(loser, task)
                require(told["verdict"] == "done" and told["number"] == won["number"]
                        and same_id(told["claim"]["result"], receipt), f"{task}: not done for {loser.label}: {told}")
                row = followed(loser, told)
                require(row["content"]["data"] == f"{task} by {winner.label}"
                        and row["actor"] == actor_of(winner.label), f"{task}: the result is {row}")
                self.finished = {"task": task, "receipt": receipt, "record": done["outcome_record"],
                                 "number": won["number"], "text": row["content"]["data"]}
            say(f"{ROUNDS} tasks with one start each: {', '.join(f'{s.label} {n}' for s, n in wins.items())}")

    def killed(self):
        task = "killed/holder"
        with self.stack.server("killed") as server:
            first = started(server, task)
            os.kill(server.proc.pid, signal.SIGKILL)
            require(server.proc.wait(MARGIN) == -signal.SIGKILL, "the server was not killed")
        with self.stack.server("killed-again", "killed") as server, self.stack.server("other") as other:
            again = claim(server, task)
            require(again["verdict"] == "already_yours" and again["number"] == first["number"]
                    and again["claim"]["until"] == first["claim"]["until"], f"before {first}, then {again}")
            longer, = timed((server, "context_task_extend",
                             {"task": task, "number": again["number"], "minutes": 30, "note": "job 7"}))
            added = int(longer["claim"]["until"]) - int(first["claim"]["until"])
            require(longer["verdict"] == "extended" and longer["number"] == first["number"] and added > 19 * 60 * NS,
                    f"extend: {longer}")
            held = claim(other, task)
            require(held["verdict"] == "held" and held["number"] == first["number"] and "job 7" in held["message"],
                    f"for another agent: {held}")
            receipt = self.result(server, opened(server, RESULTS), "after the kill")
            ended(server, task, first["number"], receipt)
            told = claim(other, task)
            require(told["verdict"] == "done" and same_id(told["claim"]["result"], receipt), f"after the end: {told}")
        self.killed_while_ending()

    def killed_while_ending(self):
        """A server is killed when its outcome record is on the way and its task claim not yet finished. The agent does
        what the answer says to one who does not do the work: release and claim again. Nobody can read the record until
        the keepers have synced it, which they do only some time after the new claim was made. The lookup that follows the
        claim must wait for the record."""
        task = "killed/ending"
        with contextlib.ExitStack() as later, self.stack.server("ending") as server, \
                self.stack.server("ending-watcher") as watcher:
            first = started(server, task)
            receipt = self.result(server, opened(server, RESULTS), task)
            with self.stack.held_sync():
                server.begin("context_task_end", task=task, number=first["number"], outcome="done", event_id=receipt)
                wait_for("a keeper that holds the outcome record", TOOL, lambda _: self.stack.held.exists(), 0.05)
                os.kill(server.proc.pid, signal.SIGKILL)
                require(server.proc.wait(MARGIN) == -signal.SIGKILL, "the server was not killed")
                back = later.enter_context(self.stack.server("ending-again", "ending"))
                again = claim(back, task)
                require(again["verdict"] == "already_yours" and again["number"] == first["number"]
                        and 'outcome="released"' in again["message"], f"before {first}, then {again}")
                freed = back.call("context_task_end", task=task, number=again["number"], outcome="released")
                require(freed["verdict"] == "ended" and freed["claim"]["state"] == "released", f"release: {freed}")
                began = time.monotonic()
                question = back.begin("context_task_claim", task=task)

                def made():
                    row = listed(watcher, task)
                    return bool(row) and row["number"] > again["number"], row

                wait_shown("the task claim after the release", TOOL, made, 0.05)
                # A lookup that does not wait for the record answers in this time.
                select.select([back.proc.stdout], [], [], SLACK)
            told = back.finish(question, "context_task_claim", began + CLAIM + SLACK)
            say(f"{task} after a release: {told['verdict']} in {time.monotonic() - began:.2f}s")
            require(told["verdict"] == "done" and same_id(told["claim"]["result"], receipt),
                    f"work that was done is not found after a release: {told}")

    def batch_job(self):
        task, output = "job/melt", self.stack.work / "job.out"
        with self.stack.server("submitter") as submitter, self.stack.server("asker") as asker:
            mine = started(submitter, task)
            variables = {"CHRONOLOG_HOME": self.stack.env["CHRONOLOG_HOME"], "CHRONOLOG_CHRONICLE": CHRONICLE,
                         "CHRONOLOG_CLIENT_CONF": self.stack.client_conf,
                         "LD_LIBRARY_PATH": self.stack.env["LD_LIBRARY_PATH"]}
            job = ["env", *(f"{name}={value}" for name, value in variables.items()), self.claim_cli, "run", "--task",
                   task, "--number", str(mine["number"]), "--until", mine["claim"]["until"], "--text", "melted", "--",
                   "sh", "-c", 'echo melted > "$1"', "sh", output]
            with self.stack.running(lambda: Command(*job)):
                pass  # it must end with 0
            require(output.read_text() == "melted\n", "the job did not run")
            for server in (asker, submitter):
                told = claim(server, task)
                require(told["verdict"] == "done" and told["number"] == mine["number"]
                        and told["claim"]["holder"] == actor_of("submitter"), f"for {server.label}: {told}")
                row = followed(server, told)
                require(row["kind"] == "task.done" and row["content"]["data"] == "melted"
                        and row["attributes"] == {"task.name": task, "task.claim_number": str(mine["number"])},
                        f"the outcome record: {row}")

    # A server that stops during a start

    def stopping(self):
        with self.stack.server("watcher") as watcher:
            started(watcher, "warm-up/watcher")
            for attempt in range(1, TRIES + 1):
                tasks = self.stop_two(watcher, attempt)
                if tasks:
                    break
            else:
                raise AssertionError(f"none of {TRIES} tries stopped both servers during their lookup")
            for task, victim in tasks.items():
                self.one_start(watcher, task, victim)

    def stop_two(self, watcher, attempt):
        """Stop one server with SIGTERM and one by the end of its input while the player is stopped, so that both look
        for an earlier outcome. Returns their last claims, or None when one had answered before."""
        ways = {"sigterm": lambda server: server.proc.send_signal(signal.SIGTERM),
                "eof": lambda server: server.proc.stdin.close()}
        with contextlib.ExitStack() as servers:
            victims = {way: servers.enter_context(self.stack.server(f"{way}-{attempt}")) for way in ways}
            begun = self.stack.lookups_begun()
            require(begun, "the visor did not log the lookups before this check. Is this a Debug install?")
            with self.stack.stopped("player-1"):
                tasks = {way: f"stopping/{way}-{attempt}" for way in ways}
                for way, victim in victims.items():
                    victim.begin("context_task_claim", task=tasks[way], minutes=SHORT)

                def claims():
                    found = {way: listed(watcher, task) for way, task in tasks.items()}
                    return all(row and row["state"] == "held" for row in found.values()), found

                held = wait_shown("both task claims", TOOL, claims, 0.05)
                # A server asks for the claim first and then begins the lookup, which cannot end without the player.
                wait_for("both servers to begin the lookup", TOOL,
                         lambda _: self.stack.lookups_begun() >= begun + len(victims), 0.02)
                met = True
                for way, victim in victims.items():
                    pid, began = victim.proc.pid, time.monotonic()
                    ways[way](victim)
                    try:
                        status = victim.proc.wait(EXIT)
                    except subprocess.TimeoutExpired:
                        raise AssertionError(f"{victim.label} still runs {EXIT}s after it was told to stop") from None
                    say(f"{victim.label} ended with {status} after {time.monotonic() - began:.2f}s")
                    require(status == 0, f"{victim.label} ended with {status}")
                    require(not session_of(pid), f"{victim.label} left {session_of(pid)}")
                    verdicts = self.verdicts_of(victim)
                    require("start" not in verdicts, f"{victim.label} was told to start")
                    if verdicts:
                        say(f"not counted: {victim.label} had answered {verdicts}")
                        met = False
        return {tasks[way]: held[way] for way in ways} if met else None

    @staticmethod
    def verdicts_of(server):
        """The verdicts that an ended server wrote and nobody has read."""
        data = server.buffer
        while select.select([server.proc.stdout], [], [], MARGIN)[0]:
            more = os.read(server.proc.stdout.fileno(), 65536)
            if not more:
                replies = [json.loads(line) for line in data.splitlines()]
                return [json.loads(reply["result"]["content"][0]["text"])["verdict"] for reply in replies
                        if reply.get("result", {}).get("content")]
            data += more
        raise AssertionError(f"{server.label}: its output is still open after it ended")

    def one_start(self, watcher, task, before):
        """The task claim of a server that has gone is released or runs out. Then one call is enough for a start, and
        again after the agent has released that one."""
        def asked():
            answer = claim(watcher, task)
            return (answer["verdict"], answer["number"]) != ("held", before["number"]), answer

        answer = wait_shown(f"the end of the claim on {task}", SHORT * 60 + CLAIM, asked, 2)
        previous = answer["previous"]
        require(answer["verdict"] == "start" and answer["number"] > before["number"]
                and previous["number"] == before["number"] and previous["state"] in ("released", "expired"),
                f"{task} after the claim {before}: {answer}")
        again = claim(watcher, task)
        require(again["verdict"] == "already_yours" and again["number"] == answer["number"], f"{task} again: {again}")
        say(f"{task}: the claim of the ended server was {previous['state']}; then one start")

        freed = watcher.call("context_task_end", task=task, number=answer["number"], outcome="released")
        require(freed["verdict"] == "ended", f"release: {freed}")
        # The reads are complete past the release only after some seconds. Another tool must not wait for that: each
        # answer read here must be the one to the question named, so the list comes before the claim.
        began = time.monotonic()
        question = watcher.begin("context_task_claim", task=task)
        listing = watcher.begin("context_tasks", prefix=task)
        watcher.finish(listing, "context_tasks", began + TOOL)
        listed_after = time.monotonic() - began
        answer = watcher.finish(question, "context_task_claim", began + CLAIM + SLACK)
        say(f"{task} after a release: {answer['verdict']} in {time.monotonic() - began:.2f}s, a list beside it in "
            f"{listed_after:.2f}s")
        require(listed_after < SLACK, f"a list waited {listed_after:.2f}s beside a claim")
        require(answer["verdict"] == "start" and answer["previous"]["state"] == "released",
                f"{task} after a release: {answer}")

    # Without the visor

    def without_visor(self):
        since = time.time_ns()
        with self.stack.server("worker") as worker, self.stack.server("starter") as starter:
            handle, tasks = opened(worker, RESULTS), []
            started(starter, "warm-up/starter")  # a server whose first Connect gets no answer stays unbound
            for way, visor in (("silent", lambda: self.stack.stopped("visor")), ("gone", self.no_visor)):
                work, new = f"visor/{way}-work", f"visor/{way}-new"
                number = started(worker, work)["number"]
                receipt = self.result(worker, handle, work)
                with visor():
                    ending, starting = timed(
                        (worker, "context_task_end",
                         {"task": work, "number": number, "outcome": "done", "event_id": receipt}),
                        (starter, "context_task_claim", {"task": new}), limit=TOOL)
                    require(ending["verdict"] == "unknown" and ending["answer_complete"] is False
                            and f"not known whether task claim {number} on task {work} was ended" in ending["message"],
                            f"end with a {way} visor: {ending}")
                    require(starting["verdict"] == "unknown" and "Do not start the work" in starting["message"],
                            f"claim with a {way} visor: {starting}")
                began = time.monotonic()
                answer = end(worker, work, number, receipt)
                while answer["verdict"] == "unknown" and time.monotonic() < began + READY:
                    answer = end(worker, work, number, receipt)
                require(answer["verdict"] == "ended" and answer["claim"]["state"] == "done"
                        and same_id(answer["claim"]["result"], receipt), f"end with the visor back: {answer}")
                started(starter, new, unsure=True)
                tasks.append((work, number))
            tasks.append(self.late_finish(worker, starter, handle))
            records = outcome_records(starter, [task for task, _ in tasks], since)
            require(records == {task: [str(number)] for task, number in tasks}, f"not one record each: {records}")

    @contextlib.contextmanager
    def no_visor(self):
        self.stack.kill_visor()
        yield
        self.stack.start_visor()

    def late_finish(self, worker, watcher, handle):
        """The keepers hold the outcome record for longer than the tool may take. The tool says that the end is not
        known, its finish goes on, and the next call sees the end."""
        task = "visor/late-finish"
        number = started(worker, task)["number"]
        receipt = self.result(worker, handle, task)
        with self.stack.held_sync():
            answer = end(worker, task, number, receipt)
            require(self.stack.held.exists(), "no keeper held the outcome record")
            require(answer["verdict"] == "unknown" and "not known whether" in answer["message"],
                    f"held finish: {answer}")
            row = listed(watcher, task)
            require(row["state"] == "held" and row["number"] == number, f"the claim ended before its record: {row}")

        def done():
            row = listed(watcher, task)
            return row["state"] == "done", row

        wait_shown("the finish that went on", READY, done)
        answer = end(worker, task, number, receipt)
        require(answer["verdict"] == "refused" and "has already ended as done" in answer["message"]
                and same_id(answer["claim"]["result"], receipt), f"the next call: {answer}")
        return task, number

    # A new catalog

    def new_catalog(self):
        old = self.finished
        require(old, "check 1 finished no task")
        written = {RESULTS: int(old["receipt"]["time"]), OUTCOMES: int(old["record"]["time"])}

        def archived(_):
            return all(any(start <= stamp < start + CHUNK * NS
                           for start, _ in archived_ranges(str(self.stack.work / "output"), CHRONICLE, story))
                       for story, stamp in written.items())

        wait_for("the result and its outcome record in the archive", CHUNK + ACCEPT + READY, archived, 0.5)
        self.stack.stop("stop")
        for name in ("visor", "wal"):
            (self.stack.work / name).rename(self.stack.work / f"{name}.old")
        self.stack.start("new-catalog")
        with self.stack.server("newcomer") as server:
            require(server.call("context_tasks")["verdict"] != "ok", "the new catalog knows the chronicle")
            told = claimed(server, old["task"])
            require(told["verdict"] == "done" and told["claim"]["state"] == "done"
                    and told["claim"]["holder"] == actor_of("newcomer")
                    and told["claim"]["note"] == "from an earlier record"
                    and same_id(told["claim"]["result"], old["receipt"])
                    and same_id(told["outcome_record"], old["record"]), f"was {old}, now {told}")
            started(server, "new/task")
            # The story of the result is not in the new catalog before someone opens it.
            opened(server, RESULTS)
            require(followed(server, told)["content"]["data"] == old["text"], "another result")


# -------------------------------------------------------------------- main ----


def holds_lock(lock):
    """Whether this process or one that it descends from holds the flock on this file. That somebody holds it is not
    enough: it can be another session, whose daemons this run would disturb."""
    pid = os.getpid()
    while pid > 1:
        with contextlib.suppress(OSError):
            for fd in Path(f"/proc/{pid}/fd").iterdir():
                with contextlib.suppress(OSError):
                    # fdinfo lists the locks of this open file only.
                    if fd.samefile(lock) and re.search(r"^lock:.* FLOCK .* WRITE ",
                                                       Path(f"/proc/{pid}/fdinfo/{fd.name}").read_text(), re.M):
                        return True
        pid = int(Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()[1])
    return False


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--install", type=Path, required=True)
    parser.add_argument("--hold-lib", type=Path, required=True)
    parser.add_argument("--run-root", type=Path, required=True)
    parser.add_argument("--protocols", required=True)
    parser.add_argument("--keep", action="store_true")
    args = parser.parse_args()
    # Before all else, so that these can be tried with an install that does not exist.
    require(holds_lock(DAEMONS_LOCK), f"neither this run nor its caller holds {DAEMONS_LOCK}; nothing was started")
    running = subprocess.run(["pgrep", "-af", "chrono-(visor|keeper|grapher|player) --config"],
                             capture_output=True, text=True, timeout=MARGIN)
    require(running.returncode == 1, f"daemon check exited {running.returncode}: {running.stdout}{running.stderr}")
    install, hold_lib = args.install.resolve(), args.hold_lib.resolve()
    claim_cli = install / "tools/cli/chronolog-claim"
    require((install / "venv/.chronolog-mcp-complete").is_file(),
            f"no MCP server in {install}; install it with --with-mcp")
    require(os.access(claim_cli, os.X_OK), f"missing {claim_cli}")
    require(hold_lib.is_file(), f"missing WAL sync preload {hold_lib}")
    require(hasattr(os, "pidfd_open") and hasattr(signal, "pidfd_send_signal"),
            "the probe needs a Linux Python with pidfd support")
    require(args.protocols.split(), "no protocol given")
    args.run_root.mkdir(parents=True, exist_ok=True)
    run = Path(tempfile.mkdtemp(prefix="mcp_task_test.", dir=args.run_root)).resolve()
    say(f"logs, configs, archive, WAL and recovery state in {run}")
    for sig in INTERRUPTS:
        signal.signal(sig, interrupt)
    started_at, passed, total = time.monotonic(), 0, 0
    for protocol in args.protocols.split():
        say(f"=== protocol {protocol}")
        began = time.monotonic()
        scenario = TaskScenario(TaskStack(install, run / re.sub(r"[^a-z0-9]", "_", protocol), protocol, hold_lib),
                                claim_cli)
        with cleanup_on_exit(scenario.clean):
            try:
                scenario.run()
            except Exception as error:
                say(f"{protocol}: the checks stopped: {error}")
                traceback.print_exc()
        for number in sorted(CHECKS.keys() - scenario.passed):
            say(f"{protocol}: not passed: {number}: {CHECKS[number]}")
        say(f"{protocol}: {len(scenario.passed)}/{len(CHECKS)} passed in {time.monotonic() - began:.0f}s")
        passed += len(scenario.passed)
        total += len(CHECKS)
    if passed == total and not args.keep:
        shutil.rmtree(run)
    else:
        say(f"the run directory is kept: {run}")
    say(f"{passed}/{total} passed ({total - passed} failed) in {time.monotonic() - started_at:.0f}s")
    return 0 if passed == total else 1


if __name__ == "__main__":
    raise SystemExit(main())
