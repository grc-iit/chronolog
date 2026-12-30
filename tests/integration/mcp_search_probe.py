#!/usr/bin/env python3
"""The checks of mcp_search_test.sh, and the ChronoLog program without MCP that they use.

What the servers must answer is worked out here from what was sent, with a matcher and texts written from
the rules of the event fields. Nothing of the MCP server's own code is used for it.

``run`` drives everything and needs only the standard library. ``client`` is the program without MCP: it runs
with the interpreter of the servers, writes events with fields and reads stories without a filter.
"""

import argparse
import base64
import collections
import concurrent.futures
import contextlib
import io
import itertools
import json
import os
from pathlib import Path
import re
import select
import shlex
import shutil
import signal
import subprocess
import sys
import tarfile
import tempfile
import threading
import time
import traceback
import types

from event_fields_probe import acquire, load_client, player_lines, seen_row
from mcp_probe import (DAEMONS, INTERRUPTS, MARGIN, NS, POLL, Mcp, Stack, cleanup_on_exit, interrupt, read_json,
                       require, say, stop_process, wait_for)

# 3.10.0. The nightly workflow's "Fetch the 3.10.0 commit" step names the same hash.
OLD_COMMIT = "187e1bc44a336d5064c657dc45fe3b72659e2924"
CL_SUCCESS = 0
CL_ERR_RPC_CAPACITY = -24

# Seconds. A keeper seals a chunk LATE after its end. The grapher writes it to the archive ACCEPT after its end,
# which leaves 5 s to send it, and keepers stop returning it VISIBILITY after they learned of that.
CHUNK, LATE, ACCEPT, VISIBILITY = 5, 8, 13, 2
READABLE = 5  # an acknowledged event is in a replay once its keeper collected it, about a second later
PLAYER_LOG_BYTES = 100 << 20  # the template's size keeps too few lines for a whole run

SEARCH, LIMITS, UPGRADE, PAGES = "Search", "Limits", "Upgrade", "Pages"
STORIES = ("Runs", "Fixes")
PHASES = ("archive", "retained", "open")
ROBOT = "robot/7"  # the actor of the program without MCP
TEXT = "text/plain; charset=utf-8"

PAGE_BYTES = 20 << 10
PAGE_WRITERS, PAGE_EVENTS = 3, 125
CLOCK_STEP = 100_000_000

# Values of attributes that are not text, and the text they must be stored as.
TEXTS = [(137, "137"), (0.5, "0.5"), (True, "true"), (None, "null"),
         ({"b": [1, "x"], "a": "\u00e9"}, '{"a":"\u00e9","b":[1,"x"]}')]


# ----------------------------------------------------- what must be shown ----


def text_of(value):
    if isinstance(value, str):
        return value
    return next(text for given, text in TEXTS if type(given) is type(value) and given == value)


def actor_of(identity, agent="self"):
    return f'agent-context/v1:["{identity}","{agent}"]'


def event_id(story, stamp, client_id, index):
    return {"story": story, "time": str(stamp), "client_id": str(client_id), "index": str(index)}


def link_to(link_type, target, **chronicle):
    return {"type": link_type, "event_id": {**target, **chronicle}}


def record(chronicle, identity, *, kind="", actor="", attributes=(), links=(), data="", encoding="utf8",
           content_type=TEXT, **more):
    """An event as context_search must show it, from what its writer sent."""
    return {"id": identity, "story": identity["story"], "kind": kind or None, "actor": actor or None,
            "attributes": {key: text_of(value) for key, value in dict(attributes).items()},
            "links": [{"type": link["type"], "event_id": {"chronicle": chronicle, **link["event_id"]}}
                      for link in links],
            "content_type": content_type, "content": {"encoding": encoding, "data": data}, **more}


def key_of(row):
    return tuple(row["id"][name] for name in ("story", "time", "client_id", "index"))


def time_of(row):
    return int(row["id"]["time"])


def matches(chronicle, filters, row):
    """Every filter given must hold, and a link condition's type and target must hold on the same link."""
    def linked(condition):
        target = condition.get("event_id")
        return any(condition.get("type", link["type"]) == link["type"]
                   and (target is None or {"chronicle": chronicle, **target} == link["event_id"])
                   for link in row["links"])

    return (("kinds" not in filters or row["kind"] in filters["kinds"])
            and ("actors" not in filters or row["actor"] in filters["actors"])
            and all(row["attributes"].get(key) == text_of(value)
                    for key, value in filters.get("attributes", {}).items())
            and all(linked(condition) for condition in filters.get("link_to", []))
            and ("event_ids" not in filters or row["id"] in filters["event_ids"]))


SHOWN = ("story", "kind", "actor", "attributes", "links", "content_type", "content")


def differences(expected, rows, names=SHOWN):
    """How rows differ from the expected ones: missing, repeated, not wanted, or with another value in a field. A
    field that is left out is not the same as null. Two expected rows with one id are an error too."""
    wanted = {key_of(row): row for row in expected}
    counts = collections.Counter(key_of(row) for row in rows)
    given = collections.Counter(key_of(row) for row in expected)
    problems = [f"{len(found)} {what}: {found[:3]}" for what, found in (
        ("expected more than once", [key for key, count in given.items() if count > 1]),
        ("missing", [key for key in wanted if key not in counts]),
        ("not wanted", [key for key in counts if key not in wanted]),
        ("more than once", [key for key, count in counts.items() if count > 1])) if found]
    for row in rows:
        sent = wanted.get(key_of(row))
        if sent is not None:
            problems += [f"{key_of(row)}: {name} is {row.get(name, 'left out')!r:.300}, not {sent[name]!r:.300}"
                         for name in names if name not in row or row[name] != sent[name]]
    return problems


def same(expected, rows, label, names=SHOWN):
    problems = differences(expected, rows, names)
    require(not problems, f"{label}: " + "; ".join(problems[:5]))


def wait_shown(label, seconds, look, interval=POLL):
    """wait_for, whose message also has what was last seen. look returns whether that is enough, and what it saw."""
    seen = None

    def probe(_):
        nonlocal seen
        enough, seen = look()
        return enough

    try:
        wait_for(label, seconds, probe, interval)
    except TimeoutError as error:
        raise TimeoutError(f"{error}; last seen: {seen}") from error
    return seen


# ------------------------------------------------------------- deployment ----


def interpreter(install):
    """The Python that bin/chronolog-mcp starts the server with."""
    for line in (install / "bin/chronolog-mcp").read_text().splitlines():
        if line.startswith("PYTHON="):
            return shlex.split(line)[0].removeprefix("PYTHON=")
    raise RuntimeError(f"{install}/bin/chronolog-mcp names no interpreter")


def set_protocol(config, protocol):
    if isinstance(config, dict):
        for key, value in config.items():
            if key in ("protocol_conf", "extraction_protocol"):
                config[key] = protocol
            else:
                set_protocol(value, protocol)
    elif isinstance(config, list):
        for value in config:
            set_protocol(value, protocol)


def thread_states(pid):
    """The states of all threads of a process, each once: {"T"} when it is stopped."""
    states = set()
    for path in Path(f"/proc/{pid}/task").glob("*/stat"):
        with contextlib.suppress(FileNotFoundError, ProcessLookupError):
            states.add(path.read_text().rsplit(")", 1)[1].split()[0])
    return states


def end_process(process):
    if process.proc.poll() is None:
        stop_process(process.proc)


@contextlib.contextmanager
def signals_held():
    """A signal that comes in this block takes effect after it. Only the main thread is interrupted by signals, so
    there is nothing to do for the others."""
    if threading.current_thread() is not threading.main_thread():
        yield
        return
    came = []
    handlers = {sig: signal.signal(sig, lambda number, _: came.append(number)) for sig in INTERRUPTS}
    try:
        yield
    finally:
        for sig, handler in handlers.items():
            signal.signal(sig, handler)
        for number in came[:1]:
            signal.raise_signal(number)


class SearchStack(Stack):
    """The private deployment of mcp_probe.py with short chunks, and every process this run started."""

    def __init__(self, install, work, protocol, old_source, old_python):
        super().__init__(install, work, None)
        self.python = interpreter(install)
        self.old_source = old_source
        self.old_python = old_python
        # Guards the list of processes. Once the run has ended, nothing is added to it.
        self.lock = threading.Lock()
        self.ended = threading.Event()
        # Held while the grapher is stopped. The last release of a story needs the grapher, so no server
        # closes meanwhile.
        self.releases = threading.RLock()
        path = work / "conf/default-chrono-conf.json"
        config = read_json(path)
        set_protocol(config, protocol)
        for component in DAEMONS:
            # A failed run has every line although its daemons are killed.
            config[f"chrono_{component}"]["Monitoring"]["monitor"]["flushlevel"] = "debug"
        config["chrono_player"]["Monitoring"]["monitor"]["filesize"] = PLAYER_LOG_BYTES
        # The keeper's acceptance window is only how long a stop waits for the pipelines of released stories.
        config["chrono_keeper"]["DataStoreInternals"].update(
            story_chunk_duration_secs=CHUNK, ingest_late_bound_secs=LATE, archive_visibility_delay_secs=VISIBILITY,
            acceptance_window_secs=VISIBILITY)
        config["chrono_grapher"]["DataStoreInternals"].update(
            story_chunk_duration_secs=CHUNK, acceptance_window_secs=ACCEPT)
        path.write_text(json.dumps(config, indent=2))
        self.read_timing(config["chrono_keeper"]["DataStoreInternals"])
        client = read_json(self.template_client)
        set_protocol(client, protocol)
        self.template_client.write_text(json.dumps(client, indent=2))

    @contextlib.contextmanager
    def running(self, start):
        """A process that this run stops: it closes at the end of the block, and clean() kills it. It leaves the
        list only when it has ended, so one that does not close in time is killed here."""
        with signals_held(), self.lock:
            require(not self.ended.is_set(), "the run is ending")
            process = start()
            self.servers.append(process)

        def close():
            with self.closing():
                try:
                    process.close()
                finally:
                    end_process(process)
                    with self.lock:
                        self.servers.remove(process)

        with cleanup_on_exit(close):
            yield process

    @contextlib.contextmanager
    def closing(self):
        """Not while the grapher is stopped. A side check that has to wait here makes no calls, so it is marked as
        resting: the main thread, which has the lock then, must not wait for it."""
        side = threading.current_thread()
        if isinstance(side, Side):
            side.resting.set()
        with self.releases:
            if isinstance(side, Side):
                side.resting.clear()
            yield

    @contextlib.contextmanager
    def agent(self, label, identity, chronicle, *, old=False):
        """An MCP server with its default time limits. old runs the code of 3.10.0 against this deployment."""
        options = ["--transport", "stdio", "--client-conf", self.client_conf, "--work-dir", self.work,
                   "--chronicle", chronicle, "--identity", identity]
        command, env = [self.install / "bin/chronolog-mcp", *options], self.env
        if old:
            command = [self.old_python, "-m", "chronomcp.server", *options]
            env = dict(env, PYTHONPATH=os.pathsep.join(map(str, (self.old_source, self.install / "lib"))))
        with self.running(lambda: Mcp(command, env, self.work, label, self.call)) as server:
            server.initialize()
            yield server

    def program(self, label, **environment):
        """The program without MCP."""
        return self.running(lambda: Program(self, label, environment))

    def daemon(self, name):
        component, number = name.split("-")
        conf = self.work / f"conf/chrono-{component}-conf-{number}.json"
        pid, = [pid for pid, path in self.pids().items() if Path(path) == conf]
        return pid

    @contextlib.contextmanager
    def stopped(self, name):
        """Stops a daemon with SIGSTOP and yields its pid. SIGCONT is sent on every way out."""
        pid = self.daemon(name)
        try:
            self.signal_owned(pid, signal.SIGSTOP)
            wait_for(f"every thread of {name} (pid {pid}) to stop", MARGIN, lambda _: thread_states(pid) == {"T"}, 0.02)
            yield pid
        finally:
            self.signal_owned(pid, signal.SIGCONT)
            wait_for(f"{name} (pid {pid}) to go on", MARGIN, lambda _: "T" not in thread_states(pid), 0.02)

    def sleep_until_sealed(self, stamp):
        """Until both keepers sealed the chunk of this time, by the clock: they look once a second. Whether they did
        is left to the checks. The player runs two reads at a time, so asking again and again would hold up the
        others."""
        step = CHUNK * NS
        sealed = (stamp // step + 1) * step + LATE * NS + 3 * NS // 2
        require(not self.ended.wait(max(0, sealed - time.time_ns()) / NS), "the run is ending")

    def clean(self):
        """Kills every process of the run, also when one of them makes trouble. Side checks still change the list
        meanwhile, so this goes through a copy, which is complete because nothing starts any more."""
        with self.lock:
            self.ended.set()
            processes = list(self.servers)
        with contextlib.ExitStack() as rest:
            rest.callback(super().clean)
            for process in processes:
                rest.callback(end_process, process)


class Command:
    """A command that ends by itself."""

    def __init__(self, *command):
        self.proc = subprocess.Popen(command, stdin=subprocess.DEVNULL, start_new_session=True)

    def close(self):
        require(self.proc.wait(timeout=30) == 0, f"{self.proc.args} exited {self.proc.returncode}")


class Program:
    """This file's client command. One JSON line asks for a call and one answers it."""

    def __init__(self, stack, label, environment):
        self.label = label
        self.buffer = b""
        env = dict(stack.env, PYTHONPATH=str(stack.install / "lib"), **environment)
        with (stack.work / f"{label}.stderr").open("wb") as errors:
            self.proc = subprocess.Popen(
                [stack.python, __file__, "client", "--config", stack.client_conf], env=env, cwd=stack.work,
                stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=errors, start_new_session=True)

    def begin(self, call, **arguments):
        self.proc.stdin.write((json.dumps({"call": call, **arguments}) + "\n").encode())
        self.proc.stdin.flush()

    def finish(self, seconds=30):
        deadline = time.monotonic() + seconds
        while b"\n" not in self.buffer:
            if not select.select([self.proc.stdout], [], [], max(0, deadline - time.monotonic()))[0]:
                raise TimeoutError(f"{self.label}: no answer within {seconds}s")
            data = os.read(self.proc.stdout.fileno(), 65536)
            if not data:
                raise EOFError(f"{self.label}: ended; see its .stderr file")
            self.buffer += data
        line, self.buffer = self.buffer.split(b"\n", 1)
        reply = json.loads(line)
        require("error" not in reply, f"{self.label}: {reply.get('error')}")
        return reply["reply"]

    def call(self, call, **arguments):
        self.begin(call, **arguments)
        return self.finish()

    def close(self):
        try:
            self.proc.stdin.close()
            require(self.proc.wait(timeout=30) == 0, f"{self.label} exited {self.proc.returncode}")
        finally:
            self.proc.stdout.close()


def sent_by_program(data, kind="", actor=ROBOT, attributes=(), links=()):
    """The arguments of an append, from the same values record() takes."""
    return {"record": base64.b64encode(data).decode(), "kind": kind, "actor": actor, "attributes": dict(attributes),
            "links": [[link["type"], link["event_id"]["chronicle"], link["event_id"]["story"],
                       *(int(link["event_id"][name]) for name in ("time", "client_id", "index"))] for link in links]}


# ----------------------------------------------------------------- answers ----


def search(server, **arguments):
    """One context_search, whose answer keeps the common rules."""
    began = time.monotonic()
    answer = server.call("context_search", **arguments)
    say(f"{server.label}: context_search {time.monotonic() - began:.2f}s: {len(answer.get('events', []))} events, "
        f"{answer['verdict']}")
    keeps_rules(server, answer, arguments)
    return answer


def keeps_rules(server, answer, arguments):
    """What every answer to these arguments must keep, whatever it found."""
    require("events" in answer, f"{server.label}: context_search refused: {answer}")
    # One that was cut, stopped early or left out a story never calls itself complete, not even up to a time.
    partial = answer["has_more"] or bool(answer["not_covered"])
    require(answer["answer_complete"] is (answer["verdict"] == "complete")
            and answer["verdict"].startswith("incomplete: " if partial else "complete"),
            f"verdict and completeness: {answer}")
    first, since = int(answer["searched_from"]), int(arguments.get("since", 0))
    require(first >= since and answer["has_more"] is (first > since), f"searched_from is not {since}: {answer}")
    current = [time_of(row) for row in answer["events"] if not row["replaced_by"]]
    replaced = [time_of(row) for row in answer["events"] if row["replaced_by"]]
    require([time_of(row) for row in answer["events"]]
            == sorted(current, reverse=True) + sorted(replaced, reverse=True),
            f"not newest first with replaced records last: {answer['events']}")
    require(all(first <= stamp for stamp in current + replaced), f"a record is older than searched_from: {answer}")


def whole(answer):
    return answer["answer_complete"] is True and not answer["has_more"] and not answer["not_covered"]


def settled(answer):
    """whole, for a wait. A keeper that has just started or gone on can delay that, but "unavailable" is an error
    at once: the server repeats refused reads itself, and a start ends only when every daemon is registered."""
    require("unavailable" not in [item["reason"] for item in answer["not_covered"]],
            f"refused, not late: {answer['not_covered']}")
    return whole(answer)


def wire_size(value):
    """The bytes a value takes in an answer."""
    return len(json.dumps(value, separators=(",", ":"), ensure_ascii=False).encode())


def remember(server, handle, op, content, **arguments):
    result = server.call("context_remember", session_handle=handle, operation_id=op, content=content, **arguments)
    stored = {"durable": "durable", "accepted": "ram_only_may_vanish"}[arguments.get("durability", "durable")]
    require(result["stored"] == stored and result["receipt"], f"remember {op}: {result}")
    return result["receipt"]


def opened(server, story, agent="self", access="read_write"):
    result = server.call("context_open", name=story, agent=agent, access=access, create=True)
    require(result["verdict"] == "open", f"open {story}: {result}")
    return result["session_handle"]


class Side(threading.Thread):
    """A check that needs no phase of the time line and runs beside it.

    ``wait`` returns when it makes no calls: it has ended, or it waits for the lock that closing() takes, which the
    caller of wait holds. ``result`` returns when the whole check came to its end, and raises what went wrong."""

    def __init__(self, name, action):
        super().__init__(name=name, daemon=True)
        self.action = action
        self.done = False
        self.error = None
        self.resting = threading.Event()
        self.start()

    def run(self):
        try:
            self.action()
            self.done = True
        except BaseException as error:  # whatever ends the check early is reported as its failure
            self.error = error
        finally:
            self.resting.set()

    def wait(self, seconds):
        require(self.resting.wait(seconds), f"{self.name}: not done after {seconds}s")

    def result(self, seconds=60):
        self.join(seconds)
        require(not self.is_alive(), f"{self.name}: not ended after {seconds}s")
        if not self.done:
            raise RuntimeError(f"{type(self.error).__name__}: {self.error}") from self.error


# --------------------------------------------------------------- the checks ----


CHECKS = {
    1: "found by kind, attribute and link in the archive, in sealed and in open chunks",
    2: "a replaced record is marked and last",
    3: "the same searches are complete and final once all is sealed",
    4: "no complete answer while a keeper is stopped",
    5: "fields at every limit are stored, found and read back, and one more is refused",
    6: "records and state of the 3.10.0 server",
    7: "pages over ties give every match once",
    8: "a new server finds the same after a restart of all services",
    9: "a search without since reaches the beginning within the tool's time",
}

REPLAY_LINE = re.compile(r"\] query_id \d+ .* range (\d+)-(\d+) keepers (\d+) hot_boundary (\d+) hot_events (\d+) "
                         r"complete_through (\d+) ")
Place = collections.namedtuple("Place", "archived boundary hot through")


class Scenario:
    """The time line of one deployment.

    Records are written in three phases, each at the start of a keeper chunk. The first is waited for until the
    archive has it and the keepers have dropped it. Then the grapher is stopped, so that nothing moves any more:
    the second phase stays in sealed chunks of the keepers, and the third in a chunk that is open for 13 s. The
    grapher runs again after check 1. Stopped for longer, it would wait longer for every later chunk too."""

    def __init__(self, stack, checks):
        self.stack = stack
        self.checks = checks
        self.checked, self.passed = set(), set()
        self.sides = {}
        self.sealed = None
        self.rows = []
        self.starts = {}
        self.ends = itertools.count(1)

    def check(self, number, action, *arguments):
        began = time.monotonic()
        self.checked.add(number)
        try:
            action(*arguments)
        except Exception as error:
            say(f"FAIL {number}: {self.checks[number]} ({time.monotonic() - began:.2f}s): {error}")
            traceback.print_exc()
        else:
            self.passed.add(number)
            say(f"PASS {number}: {self.checks[number]} ({time.monotonic() - began:.2f}s)")

    def run(self):
        self.stack.start("start")
        for number, action in ((5, self.limits), (6, self.upgrade), (7, self.pages)):
            self.sides[number] = Side(self.checks[number], action)
        try:
            self.time_line()
        except Exception:
            self.check_sides()
            raise
        self.check(8, self.restart)

    def check_sides(self):
        """The side checks that have not been reported yet, each under its own number."""
        for number, side in self.sides.items():
            if number not in self.checked:
                self.check(number, side.result)

    def clean(self):
        """Ends every process of the run and then the side checks, which cannot go on without their servers. Nothing
        of them reaches into the next protocol. A signal waits until all of it is done."""
        with signals_held():
            self.stack.clean()
            deadline = time.monotonic() + 30
            for side in self.sides.values():
                side.join(max(0, deadline - time.monotonic()))
            left = [side.name for side in self.sides.values() if side.is_alive()]
            require(not left, f"side checks go on without their servers: {left}")

    def time_line(self):
        with (self.stack.agent("a", "writer-a", SEARCH) as self.a, self.stack.agent("b", "reader-b", SEARCH) as self.b,
              self.stack.program("program") as self.program):
            self.handles = {story: opened(self.a, story) for story in STORIES}
            self.write("archive")
            self.write("retained", after=self.starts["archive"] + 3 * CHUNK * NS)
            self.settle()
            with self.stack.releases, self.stack.stopped("grapher-1"):
                for side in self.sides.values():
                    side.wait(60)  # their reads would hold up those of check 1
                self.stack.sleep_until_sealed(self.starts["retained"])
                self.write("open")
                self.wait_places(PHASES, READABLE)
                self.check(1, self.three_places)
            self.check_sides()  # none of them may meet a stopped keeper
            self.stack.sleep_until_sealed(self.starts["open"])
            self.check(2, self.replaced)
            self.check(3, self.all_final)
            self.check(9, self.without_since)
            self.check(4, self.stopped_keeper)

    # The time line

    def write(self, phase, after=0):
        """Writes the records of a phase at the start of a chunk, and checks that they are all in that chunk."""
        step = CHUNK * NS
        start = max(after, (time.time_ns() + NS // 5 + step) // step * step)
        time.sleep(max(0, start + NS // 5 - time.time_ns()) / NS)
        rows = self.records(phase)
        require(all(start <= time_of(row) < start + step for row in rows), f"phase {phase} is not in one chunk")
        self.starts[phase] = start
        self.rows += rows
        say(f"phase {phase}: {len(rows)} records in the chunk at {start}")

    def records(self, phase):
        rows, ids = [], {row["name"]: row["id"] for row in self.rows}

        def by_a(story, name, content, links=(), **sent):
            op = f"{phase}-{name}"
            receipt = remember(self.a, self.handles[story], op, content, links=list(links), **sent)
            sent.pop("durability", None)
            more = {key: sent.pop(key, "") for key in ("trace_id", "span_id")}
            # Both are attributes of the stored record too, under their own names.
            attributes = {**sent.pop("attributes", {}), **{key: value for key, value in more.items() if value}}
            rows.append(record(SEARCH, receipt, actor=actor_of("writer-a"), attributes=attributes, links=links,
                               data=content, name=op, phase=phase, operation_id=op, **more, **sent))
            ids[op] = receipt

        def by_program(story, name, data, shown, **sent):
            stamp, = self.program.call("append", chronicle=SEARCH, story=story, events=[sent_by_program(data, **sent)])
            rows.append(record(SEARCH, event_id(story, *stamp), actor=ROBOT, name=f"{phase}-{name}", phase=phase,
                               operation_id=None, trace_id="", span_id="", **shown, **sent))

        by_a("Fixes", "fix", "use --mem=128G", kind="failure",
             attributes={"app": "ior", "error": "out_of_memory", "exit_code": 137, "fix": "--mem=128G"},
             links=[link_to("replaces", ids["archive-oom"])] if phase == "retained" else [])
        by_a("Runs", "mpi", "wrong MPI\nmodule \u201cx\u201d", kind="failure", durability="accepted",
             attributes={"app": "lammps", "error": "wrong_module", "exit_code": "1"})
        by_a("Runs", "oom", "train.sh: OUT_OF_MEMORY", kind="failure", trace_id="trace-1", span_id="span-1",
             attributes={"app": "ior", "error": "out_of_memory", "exit_code": 137, "fix": "--mem=64G"})
        far = event_id("other.story", 1, 2**64 - 1, 2**32 - 1)
        by_a("Runs", "note", "seen twice", kind="note",
             attributes={"ratio": 0.5, "known": True, "until": None, "nested": {"b": [1, "x"], "a": "\u00e9"}},
             links=[link_to("related", far, chronicle="Elsewhere"), link_to("caused_by", ids["archive-oom"])])
        # Close to a match, but not one: case, a trailing space, a leading zero.
        by_a("Runs", "near", "not a match", kind="Failure", durability="accepted",
             attributes={"error": "out_of_memory ", "exit_code": "0137"})
        by_a("Runs", "bare", "no fields but the actor")
        cause = [link_to("caused_by", ids["archive-oom"], chronicle=SEARCH)]
        by_program("Runs", "robot", b"job 7 failed", {"data": "job 7 failed", "content_type": "text/plain"},
                   kind="failure", links=cause,
                   attributes={"error": "out_of_memory", "exit_code": "137", "k\u00e9y": "v\u00e4lue"})
        by_program("Fixes", "binary", b"\xff\0\x01", {"data": "/wAB", "encoding": "base64",
                                                     "content_type": "application/octet-stream"},
                   kind="note", links=cause)
        return rows

    def archived(self, story):
        """How many events of a story the manifest records in archive files."""
        count = 0
        for path in (self.stack.work / "output/%manifest").glob("*.log"):
            for line in path.read_text(errors="replace").splitlines():
                with contextlib.suppress(ValueError):
                    entry = json.loads(line)
                    if entry.get("op") == "publish" and (entry["chronicle"], entry["story"]) == (SEARCH, story):
                        count += int(entry["events"])
        return count

    def places(self):
        """Where the events of each story are, from the manifest and from what the player logs for an unfiltered
        replay: where its archive part ends, how many events came from keepers and how far they are sealed. Each
        replay has an end of its own, by which its line is found. None while the archive does not have the first
        phase or a replay does not have every event."""
        archived = {story: self.archived(story) for story in STORIES}
        if any(count < len(self.times(story, "archive")) for story, count in archived.items()):
            return None
        begin = self.starts["archive"]
        ranges = [[story, begin, time.time_ns() + 60 * NS + next(self.ends)] for story in STORIES]
        replies = self.program.call("replay", chronicle=SEARCH, ranges=ranges)
        lines = {}

        def logged(_):
            for line in player_lines(str(self.stack.work / "monitor/chrono-player-1*.log")):
                match = REPLAY_LINE.search(line) if "hot_boundary" in line else None
                if match:
                    numbers = [int(number) for number in match.groups()]
                    lines[tuple(numbers[:2])] = numbers[2:]
            return all((start, end) in lines for _story, start, end in ranges)

        wait_for("the player's log lines of two replays", MARGIN, logged, 0.05)
        found = {}
        for (story, start, end), reply in zip(ranges, replies):
            sent = sorted(tuple(int(row["id"][name]) for name in ("time", "client_id", "index"))
                          for row in self.rows if row["story"] == story)
            got = [(row["time"], row["client_id"], row["index"]) for row in reply["events"]]
            if reply["status"] != CL_SUCCESS or got != sent:
                say(f"unfiltered replay of {story}: status {reply['status']}, {len(got)} events, {len(sent)} written")
                return None
            keepers, boundary, hot, through = lines[(start, end)]
            require(keepers == 2, f"the player asked {keepers} keepers for {story}")
            found[story] = Place(archived[story], boundary, hot, through)
        return found

    def times(self, story, phase):
        return [time_of(row) for row in self.rows if row["story"] == story and row["phase"] == phase]

    def in_places(self, found, phases):
        """Whether the first phase is only in the archive, the second only in sealed chunks of the keepers, and
        the third only in chunks that are not sealed."""
        for story, place in (found or {}).items():
            archive, retained, unsealed = (self.times(story, phase) for phase in PHASES)
            if not (place.archived == len(archive) and max(archive) < place.boundary <= min(retained)
                    and place.hot == len(retained) + len(unsealed)):
                return False
            if len(phases) > 1 and place.through <= max(retained):
                return False
            if len(phases) > 2 and place.through > min(unsealed):
                return False
        return bool(found)

    def wait_places(self, phases, seconds):
        def there():
            found = self.places()
            return self.in_places(found, phases), found

        found = wait_shown(f"the records of {', '.join(phases)} in their places", seconds, there, 0.05)
        say(f"places: {found}")

    def settle(self):
        """Until the archive has the first phase and the keepers have dropped it. The second is not due yet."""
        due = self.starts["retained"] + (CHUNK + ACCEPT) * NS
        self.wait_places(PHASES[:1], max(1, (due - time.time_ns()) / NS - 1))

    def wait_archived(self):
        """Until a replay takes every event from the archive and none from a keeper."""
        def archived():
            found = self.places()
            return bool(found) and all(place.hot == 0 for place in found.values()), found

        found = wait_shown("every record only in the archive", CHUNK + ACCEPT + MARGIN, archived, 0.5)
        say(f"places: {found}")

    def prove_sealed(self):
        """Every record is in a sealed chunk, by the player's line for an unfiltered replay and not by the word of a
        search. A sealed chunk stays sealed, so this is proved once."""
        until = int(self.range()["until"])

        def sealed():
            found = self.places()
            return bool(found) and all(place.through >= until for place in found.values()), found

        if self.sealed is None:
            self.sealed = wait_shown("every record in a sealed chunk", CHUNK + LATE, sealed, 0.5)
            say(f"places: {self.sealed}")

    # Searches

    def range(self):
        """Closed: it ends after the last chunk of the time line."""
        last = max(self.starts.values()) + CHUNK * NS
        return {"since": str(self.starts["archive"]), "until": str(last)}

    def expected(self, filters, stories=STORIES):
        return [row for row in self.rows if row["story"] in stories and matches(SEARCH, filters, row)]

    def replaced_by(self, row):
        """The ids of the records whose links replace this one."""
        target = {"chronicle": SEARCH, **row["id"]}
        return [{"chronicle": SEARCH, **other["id"]} for other in self.rows
                for link in other["links"] if link["type"] == "replaces" and link["event_id"] == target]

    def found_all(self, server, filters, *, stories=None, full=False, bounds=None, wait=0):
        """A search whose events are exactly the expected ones, with their fields and replacements. wait is how
        long an answer may still say that it is not complete, after a keeper started or went on."""
        arguments = {**filters, **(self.range() if bounds is None else bounds), "max_results": 100}
        if stories is not None:
            arguments["stories"] = list(stories)
        if full:
            arguments["view"] = "full"
        deadline = time.monotonic() + wait
        answer = search(server, **arguments)
        while not settled(answer) and time.monotonic() < deadline:
            time.sleep(0.5)
            answer = search(server, **arguments)
        # What the answer says it left out comes first: it is the cause of events or marks that are missing.
        require(answer["not_covered"] == [] and not answer["has_more"], f"not covered or cut: {answer}")
        # The replacements were looked up after the search, so the keepers had sealed at least as much.
        since, through = answer["replacements_checked_from"], answer["replacements_checked_through"]
        require(through is not None and int(answer["searched_through"]) <= int(through) <= time.time_ns()
                and since is not None and int(since) <= int(through),
                f"replacements were not checked: {answer}")
        expected = self.expected(filters, stories or STORIES)
        same(expected, answer["events"], f"{server.label}: {filters}",
             SHOWN + (("operation_id", "trace_id", "span_id") if full else ()))
        wanted = {key_of(row): self.replaced_by(row) for row in expected}
        wrong = [(key_of(row), row["replaced_by"]) for row in answer["events"]
                 if row["replaced_by"] != wanted[key_of(row)]]
        require(not wrong, f"{server.label}: {filters}: wrong replaced_by: {wrong}")
        return answer

    def filters(self):
        """By kind, by attribute and by link. Each must find records of every phase, of both stories and of both
        writers, and leave some out."""
        first = next(row["id"] for row in self.rows if row["name"] == "archive-oom")
        filters = [{"kinds": ["failure"]}, {"attributes": {"error": "out_of_memory", "exit_code": 137}},
                   {"link_to": [{"type": "caused_by", "event_id": first}]}]
        for one in filters:
            rows = self.expected(one)
            require(len({(row["story"], row["phase"]) for row in rows}) == len(STORIES) * len(PHASES)
                    and {row["actor"] for row in rows} == {ROBOT, actor_of("writer-a")} and len(rows) < len(self.rows),
                    f"{one} does not tell enough: {[row['name'] for row in rows]}")
        return filters

    def traced(self):
        """By trace id: exactly the records written with it, one of each phase."""
        filters = {"attributes": {"trace_id": "trace-1"}}
        names = [row["name"] for row in self.expected(filters)]
        require(names == [f"{phase}-oom" for phase in PHASES], f"{filters} expects {names}")
        return filters

    def three_places(self):
        for filters in [*self.filters(), self.traced()]:
            answer = self.found_all(self.b, filters, full="kinds" not in filters)
            names = {key_of(row): row for row in self.rows}
            wrong = [names[key_of(row)]["name"] for row in answer["events"]
                     if row["final"] is not (names[key_of(row)]["phase"] != "open")]
            require(not wrong, f"wrong final for {wrong}")
            through = int(answer["searched_through"])
            require(answer["verdict"] == f"complete through {through}", f"verdict: {answer['verdict']}")
            for name, story in itertools.product(("searched_through", "replacements_checked_through"), STORIES):
                require(max(self.times(story, "retained")) < int(answer[name]) <= min(self.times(story, "open")),
                        f"{name} {answer[name]} is not between the sealed and the open records")
        found = self.places()
        say(f"places after the searches: {found}")
        require(self.in_places(found, PHASES), f"the records are not where they should be: {found}")

    def replaced(self):
        self.prove_sealed()
        answer = self.complete(self.b, {"kinds": ["failure"]}, stories=["Runs"])
        names = {key_of(row): row["name"] for row in self.rows}
        order = [names[key_of(row)] for row in answer["events"]]
        newest = [row["name"] for row in sorted(self.expected({"kinds": ["failure"]}, ["Runs"]), key=time_of,
                                                reverse=True)]
        newest.remove("archive-oom")
        require(newest[-1] == "archive-mpi", "the replaced record is the oldest one, so its place shows nothing")
        require(order == newest + ["archive-oom"], f"order: {order}")
        replacement, = answer["events"][-1]["replaced_by"]
        require(replacement["story"] == "Fixes", f"the replacement is not in the other story: {replacement}")

    def complete(self, server, filters, **options):
        """found_all, and every record final, nothing missing."""
        answer = self.found_all(server, filters, **options)
        require(whole(answer), f"not complete: {answer['verdict']}")
        require(all(row["final"] is True for row in answer["events"]), f"a record is not final: {answer['events']}")
        require(answer["searched_through"] == self.range()["until"], f"searched_through: {answer}")
        return answer

    def all_final(self):
        self.prove_sealed()
        self.complete(self.b, self.filters()[0])
        ids = [row["id"] for row in self.rows if row["name"] != "archive-robot"]
        together = {"kinds": ["failure", "note"], "actors": [ROBOT, "nobody"], "link_to": [{"type": "caused_by"}],
                    "attributes": {"exit_code": 137}, "event_ids": ids}
        require([row["name"] for row in self.expected(together)] == ["retained-robot", "open-robot"], "wrong filter")
        self.complete(self.b, together)
        nothing = {"attributes": {"error": "out_of_memory", "exit_code": "0137"}}
        require(not self.expected(nothing), "wrong filter")
        self.complete(self.b, nothing)

    def without_since(self):
        """What an agent asks first. The newest seconds are never final, so the verdict is "complete through"."""
        for filters in ({"kinds": ["failure"]}, {"kinds": ["success"]}):
            began = time.monotonic()
            answer = self.found_all(self.b, filters, bounds={})
            seconds = time.monotonic() - began
            say(f"without since, {filters}: {seconds:.2f}s")
            require(seconds < 10, f"{filters} took {seconds:.1f}s")
            through = answer["searched_through"]
            require(answer["verdict"] == f"complete through {through}" and answer["searched_from"] == "0"
                    and int(through) >= int(self.range()["until"]), f"{filters}: {answer['verdict']}")

    def stopped_keeper(self):
        """Both servers search at once: B a story with matches, A one for something that is not there."""
        failure, nothing = {"kinds": ["failure"]}, {"kinds": ["success"]}
        asked = [(self.b, "Runs", {"stories": ["Runs"], **failure, **self.range()}),
                 (self.a, "Fixes", {"stories": ["Fixes"], **nothing, **self.range()})]
        with self.stack.stopped("keeper-1") as pid:
            requests = [server.begin("context_search", **arguments) for server, _story, arguments in asked]
            answers = [server.finish(request, "context_search", time.monotonic() + self.stack.call)
                       for (server, _story, _arguments), request in zip(asked, requests)]
            require(thread_states(pid) == {"T"}, f"keeper 1 did not stay stopped: {thread_states(pid)}")
        for (server, story, arguments), answer in zip(asked, answers):
            say(f"{server.label} with keeper 1 stopped: {len(answer.get('events', []))} events, {answer['verdict']}")
            keeps_rules(server, answer, arguments)
            require(answer["answer_complete"] is False and answer["verdict"].startswith(f"incomplete: {story} ("),
                    f"{server.label}: an answer without keeper 1 does not say so: {answer}")
            require({"story": story, "reason": "no_answer"} in answer["not_covered"],
                    f"{server.label}: {story} is not named: {answer['not_covered']}")
            require(answer["searched_through"] == answer["searched_from"], f"a range was covered: {answer}")
        # Keeper 1 can have the only copy of a later record, so some may be missing. The first phase was in the
        # archive before, and no keeper is needed for it.
        found = answers[0]["events"]
        seen = {key_of(row) for row in found}
        same([row for row in self.expected(failure, ["Runs"]) if key_of(row) in seen or row["phase"] == "archive"],
             found, "with keeper 1 stopped")
        require(not answers[1]["events"], f"found what is not there: {answers[1]['events']}")
        require(not any(row["final"] for row in found), "a record of a story not covered is final")
        require(answers[0]["replacements_checked_from"] is None
                and answers[0]["replacements_checked_through"] is None, "replacements were checked without keeper 1")

        self.complete(self.b, failure, wait=30)

    def restart(self):
        old = self.stack.pids()
        self.stack.stop("stop")
        self.stack.start("start-again")
        require(not old.keys() & self.stack.pids().keys(), "a daemon was not started again")
        with self.stack.agent("c", "reader-c", SEARCH) as server:
            kind, _attribute, link = self.filters()
            self.complete(server, kind, wait=30)
            self.complete(server, link)
            # Check 1 found the trace while its later records were not in the archive. Now all of them are.
            with self.stack.program("restart-reader") as self.program:
                self.wait_archived()
            self.complete(server, self.traced(), full=True)

    # Beside the time line

    @staticmethod
    def replayed(program, chronicle, story, stamps):
        """The events of a story in an unfiltered replay, which must become those of these times and no others."""
        events = []

        def complete():
            reply, = program.call("replay", chronicle=chronicle, ranges=[[story, stamps[0] - 60 * NS, time.time_ns()]])
            events[:] = reply["events"]
            return len(events) >= len(stamps), f"status {reply['status']}, {len(events)} events"

        wait_shown(f"{len(stamps)} events of {chronicle}/{story} in a replay", READABLE + 1, complete)
        found = [row["time"] for row in events]
        require(found == stamps, f"{story} has the events {found}, not {stamps}")
        return events

    def limits(self):
        """Every limit reached at once, then each passed by one with all others kept."""
        # The actor is 24 bytes and the names of the identity and the agent. An agent's name has at most 64.
        identity, agents = "i" * 169, {"fits": "a" * 63, "too long": "a" * 64}
        story = "Limits"
        target = event_id("s" * 100, 2**64 - 1, 2**64 - 1, 2**32 - 1)

        def fields(kind=64, attributes=64, links=16, agent="fits", block=65536):
            sent = {"kind": "k" * (kind - 2) + "\u00e9",
                    "attributes": {"k" * 256: "v", **{f"key-{n:02d}": "\u4e8b" * 40 for n in range(attributes - 2)}},
                    "links": [link_to("t" * 64 if n == 0 else "related", target, chronicle="Elsewhere")
                              for n in range(links)]}
            sent["attributes"]["fill"] = ""
            # The size of the block by the layout of the fields: 7 bytes, 6 an attribute and 25 a link beside the text.
            actor = actor_of(identity, agents[agent])
            size = (7 + len(sent["kind"].encode()) + len(actor.encode())
                    + sum(6 + len(key.encode()) + len(value.encode()) for key, value in sent["attributes"].items())
                    + sum(25 + len(link["type"]) + len("Elsewhere") + len(target["story"]) for link in sent["links"]))
            sent["attributes"]["fill"] = "f" * (block - size)
            return sent, actor

        over = {"kind": ({"kind": 65}, "kind must be at most 64 bytes"),
                "actor": ({"agent": "too long"}, "must be at most 256 bytes"),
                "attributes": ({"attributes": 65}, "at most 64 attributes"),
                "links": ({"links": 17}, "at most 16 links"),
                "block": ({"block": 65537}, "take 65537 bytes, over the limit of 65536")}
        sent, actor = fields()
        require((len(sent["kind"].encode()), len(actor.encode()), len(sent["attributes"]), len(sent["links"]))
                == (64, 256, 64, 16) and len(fields(agent="too long")[1].encode()) == 257, "not at the limits")
        with self.stack.agent("limits", identity, LIMITS) as server, self.stack.program("limits-reader") as program:
            handles = {name: opened(server, story, agent) for name, agent in agents.items()}
            receipt = remember(server, handles["fits"], "at-the-limits", "all limits", **sent)
            state = Path(server.call("context_status", session_handle=handles["fits"])["state_path"])

            def operations():
                return sorted(item["op"] for agent in read_json(state)["contexts"].values()
                              for context in agent.values() for item in context["operations"])

            for name, (change, reason) in over.items():
                refused = server.call("context_remember", session_handle=handles[change.get("agent", "fits")],
                                      operation_id=f"over-{name}", content=name, **fields(**change)[0])
                require(refused["stored"] == "rejected" and refused["receipt"] is None
                        and reason in refused.get("message", ""), f"{name} over its limit: {refused}")
            require(operations() == ["at-the-limits"], f"operations in the state file: {operations()}")
            expected = [record(LIMITS, receipt, actor=actor, data="all limits", **sent)]
            stamp = time_of(expected[0])
            self.replayed(program, LIMITS, story, [stamp])
            answer = search(server, kinds=[sent["kind"]], actors=[actor], attributes={"k" * 256: "v"},
                            link_to=[{"type": "t" * 64, "event_id": {**target, "chronicle": "Elsewhere"}}],
                            since=str(stamp), max_json_bytes=1 << 20)
            same(expected, answer["events"], "search at the limits")
            reply = server.call("context_recall", session_handle=handles["fits"], until="now", view="full",
                                max_json_bytes=1 << 20)
            same(expected, [dict(row, story=story) for row in reply["events"]], "recall at the limits")
            # Seconds after the refused ones were sent, so one that was stored would be there.
            row, = self.replayed(program, LIMITS, story, [stamp])
            require((row["kind"], row["actor"], row["attributes"], len(row["links"]))
                    == (sent["kind"], actor, sent["attributes"], 16), "the program without MCP reads other fields")

    def upgrade(self):
        """What 3.10.0 left behind: its records, and its state file for the same identity."""
        story, identity = "Upgrade", "upgraded"
        first = {"operation_id": "old-1", "content": "OOM at 32G", "kind": "failure",
                 "attributes": {"app": "ior", "exit_code": 137},
                 "links": [link_to("caused_by", event_id(story, 5, 6, 7))]}
        with self.stack.agent("old", identity, UPGRADE, old=True) as old:
            handle = opened(old, story)
            receipt = old.call("context_remember", session_handle=handle, **first)["receipt"]
            require(receipt and receipt["client_id"] is None, f"receipt of 3.10.0: {receipt}")
            state = Path(old.call("context_status", session_handle=handle)["state_path"])
        require(read_json(state)["version"] == 2, "the state file is not one of 3.10.0")
        with self.stack.agent("new", identity, UPGRADE) as new, self.stack.program("upgrade-reader") as program:
            handle = opened(new, story)
            again = new.call("context_remember", session_handle=handle, **first)
            require(again["stored"] == "durable" and again["receipt"] == receipt, f"retry of the operation: {again}")
            changed = new.call("context_remember", session_handle=handle, **dict(first, content="OOM at 64G"))
            require(changed["stored"] == "rejected" and "reused with other content" in changed.get("message", ""),
                    f"the operation with other content: {changed}")
            added = remember(new, handle, "new-1", "OOM again", kind="failure", attributes={"app": "ior"})
            require(read_json(state)["version"] == 3, "the state file was not upgraded")

            stamp = int(receipt["time"])
            events = self.replayed(program, UPGRADE, story, [stamp, int(added["time"])])
            stored = json.loads(base64.b64decode(events[0]["record"]))
            require(stored["chronolog_mcp"] == 1 and stored["kind"] == "failure" and events[0]["kind"] == "",
                    f"the first record is not of version 1: {stored}")

            rows = new.call("context_recall", session_handle=handle, until="now", view="full")["events"]
            require([row["operation_id"] for row in rows] == ["old-1", "new-1"], f"recall: {rows}")
            # The old server kept the attributes as given and named no chronicle in a link.
            old_row = dict(first, content={"encoding": "utf8", "data": first["content"]}, actor=actor_of(identity))
            require(all(rows[0][name] == value for name, value in old_row.items()), f"recall: {rows[0]}")

            def searched(_):
                answer = search(new, kinds=["failure"], since=str(stamp), until=str(int(added["time"]) + 1))
                return answer if settled(answer) else None

            self.stack.sleep_until_sealed(int(added["time"]))
            answer = wait_for("a complete search past both records", CHUNK + LATE, searched, 0.5)
            require([row["id"] for row in answer["events"]] == [added], f"search found {answer['events']}")

    def pages(self):
        """Three programs write at once with a clock that moves in steps of 100 ms. A client gives its next event
        the clock's time or 1 ns more than its last, so the three give the same times."""
        source, library = self.stack.work / "coarse_clock.c", self.stack.work / "coarse_clock.so"
        source.write_text(COARSE_CLOCK)
        with self.stack.running(lambda: Command("cc", "-shared", "-fPIC", "-o", library, source, "-ldl")):
            pass  # it closes when it is done
        events = [[sent_by_program(b"%d of %d" % (n, writer), "other" if n % 5 == 0 else "page", f"writer-{writer}",
                                   {"n": str(n)}) for n in range(PAGE_EVENTS)] for writer in range(PAGE_WRITERS)]
        with contextlib.ExitStack() as writers:
            programs = [writers.enter_context(self.stack.program(f"page-writer-{n}", LD_PRELOAD=str(library)))
                        for n in range(PAGE_WRITERS)]
            for number, program in enumerate(programs):
                program.call("acquire", chronicle=PAGES, story=STORIES[number % 2])
            for number, program in enumerate(programs):
                program.begin("append", chronicle=PAGES, story=STORIES[number % 2], events=events[number])
            rows = []
            for number, program in enumerate(programs):
                for stamp, sent in zip(program.finish(), events[number]):
                    rows.append(record(PAGES, event_id(STORIES[number % 2], *stamp), kind=sent["kind"],
                                       actor=sent["actor"], attributes=sent["attributes"],
                                       data=base64.b64decode(sent["record"]).decode(), content_type="text/plain"))
            expected = [row for row in rows if row["kind"] == "page"]
            ties = collections.Counter(time_of(row) for row in expected)
            tied = sum(count for count in ties.values() if count > 1)
            say(f"pages: {len(expected)} matches of {len(rows)} events, {tied} of them share their time with another")
            require(tied >= len(expected) // 4, "too few events of the same time")
            self.read_pages(expected, ties)

    def read_pages(self, expected, ties):
        since, end = min(ties), max(ties) + 1
        with self.stack.agent("pager", "pager", PAGES) as server:
            self.stack.sleep_until_sealed(end - 1)
            wait_for("the pages to be final", CHUNK + LATE,
                     lambda _: settled(search(server, kinds=["none"], since=str(since), until=str(end))), 0.5)

            def read(until, limit=PAGE_BYTES):
                page = search(server, kinds=["page"], since=str(since), until=str(until), max_results=1000,
                              max_json_bytes=limit)
                require(page["json_bytes"] == wire_size(page) <= limit and "json_overrun" not in page and page["events"]
                        and page["not_covered"] == [], f"page until {until}: {page}")
                return page

            ends, pages = [end], [read(end)]
            while pages[-1]["has_more"]:
                ends.append(int(pages[-1]["searched_from"]))
                require(ends[-1] < ends[-2] and len(pages) < 100, f"page {len(pages)} did not move")
                pages.append(read(ends[-1]))
            require(whole(pages[-1]), f"the last page is not complete: {pages[-1]['verdict']}")
            seen = [row for page in pages for row in page["events"]]
            same(expected, seen, "pages")
            require(len(pages) >= 5, f"only {len(pages)} pages")

            # Where the limit falls in those pages is chance. Here one is read again with a limit inside the events of
            # one time that come next: any one of them would fit, but not all. So none may be added.
            for until, page, following in zip(ends, pages, pages[1:]):
                newest = time_of(following["events"][0])
                group = [1 + wire_size(row) for row in following["events"] if time_of(row) == newest]
                if len(group) > 1:
                    break
            require(len(group) == ties[newest] > 1, "no page is followed by events of one time")
            again = read(until, page["json_bytes"] + max(group))
            require(again["events"] == page["events"] and again["searched_from"] == page["searched_from"],
                    f"with room for one of the {len(group)} events of one time that come next, the page has "
                    f"{len(again['events'])} events and not {len(page['events'])}: {again['verdict']}")
            say(f"pages: {len(seen)} records in {len(pages)} pages, and a limit inside {len(group)} events of one time")


COARSE_CLOCK = """\
#define _GNU_SOURCE
#include <dlfcn.h>
#include <time.h>
int clock_gettime(clockid_t id, struct timespec* out)
{
    static int (*real)(clockid_t, struct timespec*);
    if(real == 0) real = (int (*)(clockid_t, struct timespec*))dlsym(RTLD_NEXT, "clock_gettime");
    int status = real(id, out);
    if(status == 0 && id == CLOCK_REALTIME) out->tv_nsec -= out->tv_nsec %% %d;
    return status;
}
""" % CLOCK_STEP


# --------------------------------------------------- the program without MCP ----


def admitted(call, refused):
    """A client has room for a few calls at a time. One that was refused for this was not sent."""
    deadline = time.monotonic() + 20
    while True:
        reply = call()
        if not refused(reply) or time.monotonic() >= deadline:
            return reply
        time.sleep(0.005)


def run_client(args):
    # The answers go to the first descriptor of stdout. What a library prints goes to stderr.
    answers = os.fdopen(os.dup(1), "w")
    os.dup2(2, 1)
    module, client = load_client(args.config)
    client_id, held = int(client.client_id()), {}

    def hold(chronicle, story):
        if (chronicle, story) not in held:
            names = types.SimpleNamespace(chronicle=chronicle, story=story)
            held[chronicle, story] = acquire(client, names, create=True)
        return held[chronicle, story]

    def append(chronicle, story, events):
        handle, stamps = hold(chronicle, story), []
        for sent in events:
            links = [module.EventLink(link[0], module.EventId(*link[1:])) for link in sent["links"]]
            result = admitted(lambda: handle.append_event(base64.b64decode(sent["record"]), sent["kind"], sent["actor"],
                                                          sent["attributes"], links),
                              lambda result: int(result.status) == CL_ERR_RPC_CAPACITY)
            require(int(result.status) == CL_SUCCESS and result.outcome.name == "Acknowledged",
                    f"append_event returned {int(result.status)}, {result.outcome.name}")
            stamps.append([int(result.timestamp), client_id, int(result.event_index)])
        return stamps

    def replay(chronicle, ranges):
        def read(one):
            reply = admitted(lambda: client.ReplayStoryInfo(chronicle, *one),
                             lambda reply: int(reply[0]) == CL_ERR_RPC_CAPACITY)
            return {"status": int(reply[0]), "events": [seen_row(event) for event in reply[1]]}

        for story, _start, _end in ranges:
            hold(chronicle, story)
        with concurrent.futures.ThreadPoolExecutor(len(ranges)) as threads:
            return list(threads.map(read, ranges))

    calls = {"acquire": lambda **names: hold(**names) and None, "append": append, "replay": replay}
    for line in sys.stdin:
        arguments = json.loads(line)
        try:
            answer = {"reply": calls[arguments.pop("call")](**arguments)}
        except Exception as error:
            traceback.print_exc()
            answer = {"error": f"{type(error).__name__}: {error}"}
        answers.write(json.dumps(answer) + "\n")
        answers.flush()
    for chronicle, story in held:
        require(int(client.ReleaseStory(chronicle, story)) == CL_SUCCESS, f"ReleaseStory {chronicle}/{story}")
    client.Disconnect()
    return 0


# -------------------------------------------------------------------- main ----


def old_server_environment(given, run, python):
    """Get the 3.10.0 source and sync its locked dependencies for the native client's Python."""
    prefix = Path("plugins/chrono-mcp")
    project = run / "3.10.0" / prefix
    files = [prefix / name for name in ("pyproject.toml", "uv.lock")]
    if given is None:
        files.append(prefix / "src")
    repository = Path(__file__).resolve().parents[2]
    done = subprocess.run(["git", "-C", repository, "archive", OLD_COMMIT, *files],
                          capture_output=True, timeout=30)
    if done.returncode == 0:
        with tarfile.open(fileobj=io.BytesIO(done.stdout)) as archive:
            archive.extractall(run / "3.10.0", filter="data")
    elif given is not None and all((given.parent / path.name).is_file() for path in files):
        project.mkdir(parents=True)
        for path in files:
            shutil.copyfile(given.parent / path.name, project / path.name)
    else:
        raise RuntimeError(f"no commit {OLD_COMMIT} (3.10.0) here; run "
                           f"'git fetch --no-tags --depth=1 origin {OLD_COMMIT}' or set OLD_MCP_SRC to the "
                           f"3.10.0 checkout's src directory beside its pyproject.toml and uv.lock: "
                           f"{done.stderr.decode()}")
    source = (given if given is not None else project / "src").resolve()
    require((source / "chronomcp/server.py").is_file() and not (source / "chronomcp/search.py").exists(),
            f"{source} does not hold the 3.10.0 server")
    message = "Could not install the 3.10.0 server's locked packages (mcp 1.26.0 and its dependencies)"
    uv = shutil.which("uv")
    if uv is None:
        fallback = Path.home() / ".local/bin/uv"
        if not fallback.is_file() or not os.access(fallback, os.X_OK):
            raise SystemExit(f"{message}: uv was not found on PATH or in {fallback.parent}.")
        uv = str(fallback)
    venv = run / "3.10.0" / "venv"
    try:
        subprocess.run([uv, "sync", "--project", project, "--frozen", "--no-dev", "--no-install-project",
                        "--no-managed-python", "--python", python],
                       env=dict(os.environ, UV_PROJECT_ENVIRONMENT=str(venv)),
                       stdout=subprocess.PIPE, stderr=subprocess.STDOUT, check=True, timeout=120)
    except (subprocess.TimeoutExpired, subprocess.CalledProcessError) as error:
        if isinstance(error, subprocess.TimeoutExpired):
            reason = f"uv timed out after {error.timeout} seconds. PyPI may be unreachable."
        else:
            reason = f"uv exited with status {error.returncode}."
        lines = (error.output or b"").decode(errors="replace").rstrip().splitlines()
        raise SystemExit("\n".join([f"{message}: {reason}", *lines[-10:]])) from None
    except OSError as error:
        raise SystemExit(f"{message}: could not run uv ({error.strerror}).") from None
    return source, venv / "bin/python"


def run_checks(args):
    install = args.install.resolve()
    require((install / "venv/.chronolog-mcp-complete").is_file(),
            f"no MCP server in {install}; install it with --with-mcp")
    require(hasattr(os, "pidfd_open") and hasattr(signal, "pidfd_send_signal"),
            "the probe needs a Linux Python with pidfd support")
    require(shutil.which("cc"), "cc not found")
    require(args.protocols.split(), "no protocol given")
    running = subprocess.run(["pgrep", "-af", "chrono-(visor|keeper|grapher|player) --config"],
                             capture_output=True, text=True, timeout=MARGIN)
    require(running.returncode == 1, f"daemon check exited {running.returncode}: {running.stdout}{running.stderr}")
    args.run_root.mkdir(parents=True, exist_ok=True)
    run = Path(tempfile.mkdtemp(prefix="mcp_search_test.", dir=args.run_root)).resolve()
    say(f"logs, configs, archive, WAL and recovery state in {run}")
    for sig in INTERRUPTS:
        signal.signal(sig, interrupt)
    old_source, old_python = old_server_environment(args.old_source, run, interpreter(install))
    started, passed, total = time.monotonic(), 0, 0
    for protocol in args.protocols.split():
        say(f"=== protocol {protocol}")
        began = time.monotonic()
        stack = SearchStack(install, run / re.sub(r"[^a-z0-9]", "_", protocol), protocol, old_source, old_python)
        scenario = Scenario(stack, CHECKS)
        with cleanup_on_exit(scenario.clean):
            try:
                scenario.run()
            except Exception as error:
                say(f"{protocol}: the time line stopped: {error}")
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
    say(f"{passed}/{total} passed ({total - passed} failed) in {time.monotonic() - started:.0f}s")
    return 0 if passed == total else 1


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(required=True)
    run = commands.add_parser("run")
    run.add_argument("--install", type=Path, required=True)
    run.add_argument("--run-root", type=Path, required=True)
    run.add_argument("--protocols", required=True)
    run.add_argument("--old-source", type=Path)
    run.add_argument("--keep", action="store_true")
    run.set_defaults(action=run_checks)
    client = commands.add_parser("client")
    client.add_argument("--config", required=True)
    client.set_defaults(action=run_client)
    args = parser.parse_args()
    return args.action(args)


if __name__ == "__main__":
    raise SystemExit(main())
