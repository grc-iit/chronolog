#!/usr/bin/env python3
"""Run the MCP tool checks over stdio against a private ChronoLog deployment."""

import argparse
import contextlib
from datetime import datetime, timezone
import fcntl
import json
import os
from pathlib import Path
import re
import select
import shutil
import signal
import subprocess
import sys
import tempfile
import time
import traceback


CHRONICLE = "McpTools"
DAEMONS = ("visor", "grapher", "player", "keeper")
INTERRUPTS = (signal.SIGTERM, signal.SIGINT, signal.SIGHUP)
# Not every Python names the Linux lease commands.
F_SETLEASE = getattr(fcntl, "F_SETLEASE", 1024)
F_GETLEASE = getattr(fcntl, "F_GETLEASE", 1025)
NS = 1_000_000_000
MARGIN = 5
POLL = 0.2


def say(message):
    try:
        print(f"[{time.strftime('%H:%M:%S')}] {message}", flush=True)
    except (OSError, ValueError):
        # A lost progress stream does not fail the checks. The shell runners
        # can exit successfully if their checks pass. Discard the failed buffer
        # so interpreter shutdown cannot retry it.
        with contextlib.suppress(OSError, ValueError):
            sys.stdout.close()


def require(condition, message):
    if not condition:
        raise AssertionError(message)


@contextlib.contextmanager
def cleanup_on_exit(cleanup):
    try:
        yield
    except BaseException:
        try:
            cleanup()
        except Exception as error:
            say(f"cleanup also failed: {error}")
            with contextlib.suppress(OSError, ValueError):
                traceback.print_exc(chain=False)
        raise
    else:
        cleanup()


def wait_for(label, seconds, probe, interval=POLL):
    started = time.monotonic()
    deadline = started + seconds
    say(f"waiting up to {seconds:g}s for {label}")
    while time.monotonic() < deadline:
        result = probe(deadline)
        if result:
            say(f"{label} after {time.monotonic() - started:.2f}s")
            return result
        time.sleep(max(0, min(interval, deadline - time.monotonic())))
    raise TimeoutError(f"{label}: exceeded {seconds:g}s")


def read_json(path):
    return json.loads(path.read_text())


def rfc3339(stamp):
    seconds, nanos = divmod(stamp, NS)
    return f"{datetime.fromtimestamp(seconds, timezone.utc):%Y-%m-%dT%H:%M:%S}.{nanos:09d}Z"


def stop_process(proc):
    # Deployment commands get their own process group. Their daemons start
    # new sessions and are handled separately by their private work paths.
    with contextlib.suppress(ProcessLookupError):
        os.killpg(proc.pid, signal.SIGKILL)
    proc.wait(timeout=MARGIN)


class Mcp:
    """One MCP server and its newline-delimited JSON-RPC transcript."""

    def __init__(self, command, env, work, label, timeout):
        self.label = label
        self.timeout = timeout
        self.number = 0
        self.buffer = b""
        self.trace = (work / f"{label}.rpc.jsonl").open("w", encoding="utf-8")
        with (work / f"{label}.stderr").open("wb") as errors:
            self.proc = subprocess.Popen(
                command, env=env, cwd=work, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                stderr=errors, start_new_session=True,
            )

    def send(self, method, params, *, notification=False):
        packet = {"jsonrpc": "2.0", "method": method, "params": params}
        if not notification:
            self.number += 1
            packet["id"] = self.number
        wire = json.dumps(packet)
        self.trace.write(wire + "\n")
        self.trace.flush()
        self.proc.stdin.write((wire + "\n").encode())
        self.proc.stdin.flush()
        return packet.get("id")

    def _reply(self, request_id, deadline, label):
        while time.monotonic() < deadline:
            if b"\n" not in self.buffer:
                if not select.select([self.proc.stdout], [], [], max(0, deadline - time.monotonic()))[0]:
                    break
                data = os.read(self.proc.stdout.fileno(), 65536)
                if not data:
                    raise EOFError(f"{self.label}: server exited during {label}")
                self.buffer += data
                continue
            line, self.buffer = self.buffer.split(b"\n", 1)
            self.trace.write(line.decode() + "\n")
            self.trace.flush()
            packet = json.loads(line)
            require(packet.get("jsonrpc") == "2.0", f"{self.label}: invalid JSON-RPC reply {packet}")
            if "id" not in packet:
                continue
            require(packet["id"] == request_id and "result" in packet, f"{self.label}: {label}: {packet}")
            return packet["result"]
        raise TimeoutError(f"{self.label}: {label} timed out (request {request_id})")

    def initialize(self):
        deadline = time.monotonic() + self.timeout
        request = self.send("initialize", {
            "protocolVersion": "2025-03-26", "capabilities": {},
            "clientInfo": {"name": "chronolog-mcp-tools-test", "version": "1"},
        })
        response = self._reply(request, deadline, "initialize")
        require("tools" in response["capabilities"], f"{self.label}: server did not advertise tools")
        self.send("notifications/initialized", {}, notification=True)

    def begin(self, tool, **arguments):
        return self.send("tools/call", {"name": tool, "arguments": arguments})

    def finish(self, request, tool, deadline):
        result = self._reply(request, deadline, tool)
        require(not result.get("isError"), f"{self.label}: {tool}: {result}")
        reply = json.loads(result["content"][0]["text"])
        require({"verdict", "answer_complete", "has_more", "next_cursor"} <= reply.keys(),
                f"{self.label}: missing result fields for {tool}: {reply}")
        return reply

    def call(self, tool, *, deadline=None, **arguments):
        expiry = time.monotonic() + self.timeout
        if deadline is not None:
            expiry = min(expiry, deadline)
        require(time.monotonic() < expiry, f"{self.label}: {tool} deadline expired before dispatch")
        return self.finish(self.begin(tool, **arguments), tool, expiry)

    def signal_exit(self, sig):
        require(self.proc.poll() is None, f"{self.label}: exited before {sig.name}")
        self.proc.send_signal(sig)
        say(f"sent {sig.name} to {self.label} (pid {self.proc.pid}); waiting up to {self.timeout:g}s")
        return self.proc.wait(timeout=self.timeout)

    def close(self):
        try:
            self.proc.stdin.close()
            if self.proc.poll() is None:
                say(f"waiting up to {self.timeout:g}s for {self.label} to exit on EOF")
                try:
                    self.proc.wait(timeout=self.timeout)
                except subprocess.TimeoutExpired:
                    stop_process(self.proc)
                    raise
        finally:
            self.proc.stdout.close()
            self.trace.close()


def proc_state(pid):
    return (Path("/proc") / str(pid) / "stat").read_text().rsplit(")", 1)[1].split()[0]


class Stack:
    """A deployment in a fresh directory, with private binaries and writable files."""

    def __init__(self, install, work, hold_lib):
        self.work = work
        self.install = install
        self.deploy = work / "tools/deploy/deploy_local.sh"
        self.hold = work / "hold-wal-sync"
        self.held = work / "wal-sync-held"
        self.client_conf = work / "conf/chrono-client-conf.json"
        self.template_client = work / "conf/default-chrono-client-conf.json"
        self.servers = []
        self.env = os.environ.copy()
        for key in ("CHRONOLOG_PORTAL", "CHRONOLOG_QUERY", "CHRONOLOG_DEPLOYMENT_GUARD",
                    "CHRONOLOG_DEPLOYMENT_ID", "CHRONOLOG_DEPLOYMENT_ROOT", "WAL_ENABLED", "LIVE_TAIL"):
            self.env.pop(key, None)
        self.env.update(FI_TCP_IFACE="lo", CHRONOLOG_HOME=str(work / "state"), PYTHONDONTWRITEBYTECODE="1")
        lib = str(install / "lib")
        self.env["LD_LIBRARY_PATH"] = os.pathsep.join(filter(None, (lib, self.env.get("LD_LIBRARY_PATH"))))
        self.deploy_env = self.env.copy()
        if hold_lib is not None:
            self.deploy_env.update(
                LD_PRELOAD=os.pathsep.join(filter(None, (str(hold_lib), self.env.get("LD_PRELOAD")))),
                CHRONOLOG_TEST_HOLD_WAL_SYNC=str(self.hold), CHRONOLOG_TEST_WAL_SYNC_HELD=str(self.held),
            )
        (work / "conf").mkdir(parents=True)
        (work / "bin").mkdir()
        for name in ("default-chrono-conf.json", "default-chrono-client-conf.json"):
            shutil.copyfile(install / "conf" / name, work / "conf" / name)
        for component in DAEMONS:
            shutil.copy2(install / "bin" / f"chrono-{component}", work / "bin")
        shutil.copytree(install / "tools/deploy", work / "tools/deploy")
        (work / "bin/chronolog-instance").symlink_to("../tools/deploy/chronolog_instance.py")
        (work / "lib").symlink_to(install / "lib", target_is_directory=True)
        config = read_json(work / "conf/default-chrono-conf.json")
        self.keeper = config["chrono_keeper"]["DataStoreInternals"]
        self.read_timing(self.keeper)
        self.attempt = config["chrono_player"]["RpcPolicy"]["attempt_ms"] / 1000
        self.tool = 2 * self.attempt
        self.call = self.seal + self.attempt
        self.stop_budget = self.keeper["shutdown_confirm_timeout_secs"] + 180
        self.reconcile_margin = self.keeper["ingest_early_bound_secs"] + 3 * self.attempt + 1
        # One visor, grapher, player and two keepers, each with its own startup timeout.
        self.start_budget = (sum(config[f"chrono_{c}"]["RpcPolicy"]["startup_ms"] for c in DAEMONS)
                             + config["chrono_keeper"]["RpcPolicy"]["startup_ms"]) / 1000 + MARGIN
        grapher = config["chrono_grapher"]["DataStoreInternals"]
        self.archive = (self.seal + grapher["story_chunk_duration_secs"] + grapher["acceptance_window_secs"]
                        + self.keeper["archive_visibility_delay_secs"])

    def read_timing(self, keeper):
        self.chunk = keeper["story_chunk_duration_secs"]
        self.late = keeper["ingest_late_bound_secs"]
        self.seal = self.chunk + self.late + MARGIN

    def command(self, label, seconds, *args):
        started = time.monotonic()
        log = self.work / f"{label}.log"
        say(f"waiting up to {seconds:g}s for deploy_local.sh {' '.join(args)}; log {log}")
        with log.open("wb") as out:
            proc = subprocess.Popen([self.deploy, "-w", self.work, *args], cwd=self.work, env=self.deploy_env,
                                    stdin=subprocess.DEVNULL, stdout=out, stderr=subprocess.STDOUT,
                                    start_new_session=True)
            try:
                rc = proc.wait(timeout=seconds)
            finally:
                if proc.poll() is None:
                    stop_process(proc)
        elapsed = time.monotonic() - started
        say(f"deploy_local.sh {' '.join(args)} exited {rc} after {elapsed:.2f}s")
        require(rc == 0, f"deploy_local.sh {' '.join(args)} exited {rc}; see {log}")
        return elapsed

    def start(self, label):
        self.command(label, self.start_budget, "-d", "-k", "2", "-r", "1", "--wal", "--live-tail")
        keepers = [read_json(self.work / f"conf/chrono-keeper-conf-{i}.json")["chrono_keeper"] for i in (1, 2)]
        for keeper in keepers:
            storage = keeper["DataStoreInternals"]
            require(keeper["WAL"]["enabled"] and storage["live_tail_read"] and storage["ingest_window_mode"] != "off",
                    f"keeper does not have WAL, live replay and a frontier: {keeper}")
            require(storage["story_chunk_duration_secs"] == self.chunk
                    and storage["ingest_late_bound_secs"] == self.late, f"keeper timing differs: {storage}")
        self.read_timing(keepers[0]["DataStoreInternals"])
        require(len(self.pids()) == 5, f"expected five private daemons, observed {self.pids()}")
        say(f"keeper chunk {self.chunk}s, late bound {self.late}s, seal margin {MARGIN}s, "
            f"RPC attempt {self.attempt:g}s, MCP tool {self.tool:g}s, wire {self.call:g}s, "
            f"archive budget {self.archive:g}s")

    def stop(self, label):
        elapsed = self.command(label, self.stop_budget + MARGIN, "-s")
        require(elapsed <= self.stop_budget, f"managed stop took {elapsed:.2f}s (budget {self.stop_budget:g}s)")
        require(not self.pids(), f"daemons remain after deploy_local.sh -s: {self.pids()}")

    def processes(self, *, helpers=False):
        """Match exact paths in this run's private tree, including detached instance commands."""
        binaries = {str(self.work / "bin" / f"chrono-{component}") for component in DAEMONS}
        scripts = {str(self.deploy), str(self.work / "bin/chronolog-instance")}
        scripts.update(str(self.deploy.parent / name) for name in ("deployment_lifecycle.py", "chronolog_instance.py"))
        owned = {}
        for entry in Path("/proc").iterdir():
            if not entry.name.isdecimal():
                continue
            try:
                args = (entry / "cmdline").read_bytes().rstrip(b"\0").decode(errors="replace").split("\0")
                if helpers:
                    if scripts.intersection(args[:2]) and str(self.work) in args[2:]:
                        owned[int(entry.name)] = args[1]
                elif (len(args) == 3 and args[0] in binaries and args[1] == "--config"
                      and Path(args[2]).parent == self.work / "conf" and os.readlink(entry / "exe") == args[0]):
                    owned[int(entry.name)] = args[2]
            except (FileNotFoundError, ProcessLookupError, PermissionError):
                continue
        return owned

    def pids(self):
        return self.processes()

    def signal_owned(self, pid, sig, *, helpers=False):
        # The pidfd binds the signal to this process even if the PID is reused.
        try:
            fd = os.pidfd_open(pid)
        except ProcessLookupError:
            return
        try:
            if pid in self.processes(helpers=helpers):
                with contextlib.suppress(ProcessLookupError):
                    signal.pidfd_send_signal(fd, sig)
        finally:
            os.close(fd)

    @contextlib.contextmanager
    def stopped_keeper(self):
        conf = self.work / "conf/chrono-keeper-conf-1.json"
        pid, = [pid for pid, path in self.pids().items() if Path(path) == conf]
        try:
            self.signal_owned(pid, signal.SIGSTOP)
            wait_for(f"keeper 1 (pid {pid}) to stop on SIGSTOP", MARGIN, lambda _: proc_state(pid) == "T")
            yield
        finally:
            say(f"sending SIGCONT to keeper 1 (pid {pid})")
            self.signal_owned(pid, signal.SIGCONT)

    @contextlib.contextmanager
    def held_sync(self):
        self.held.unlink(missing_ok=True)
        self.hold.touch()
        try:
            yield
        finally:
            self.hold.unlink(missing_ok=True)

    @contextlib.contextmanager
    def server(self, label, identity=None, *, startup=False):
        conf = self.template_client if startup else self.client_conf
        command = [self.install / "bin/chronolog-mcp", "--transport", "stdio", "--client-conf", conf,
                   "--work-dir", self.work, "--chronicle", CHRONICLE, "--identity", identity or label,
                   "--timeout", str(self.tool), "--reconcile-margin-s", str(self.reconcile_margin)]
        server = Mcp(command, self.env, self.work, label, self.call)
        self.servers.append(server)

        def close():
            server.close()
            self.servers.remove(server)

        with cleanup_on_exit(close):
            server.initialize()
            yield server

    def clean(self):
        first_error = None

        def attempt(action, *args, **kwargs):
            nonlocal first_error
            try:
                return action(*args, **kwargs)
            except Exception as error:
                if first_error is None:
                    first_error = error

        def retire_server(server):
            if server.proc.poll() is None:
                stop_process(server.proc)

        attempt(self.hold.unlink, missing_ok=True)
        for server in self.servers:
            attempt(retire_server, server)

        def retire_helpers(_):
            helpers = self.processes(helpers=True)
            for pid in helpers:
                attempt(self.signal_owned, pid, signal.SIGKILL, helpers=True)
            return not helpers

        def clean_helpers():
            if self.processes(helpers=True):
                wait_for("private instance and deploy helpers to exit", MARGIN, retire_helpers)

        def retire_daemons(_):
            pids = self.pids()
            for pid in pids:
                attempt(self.signal_owned, pid, signal.SIGKILL)
            return not pids

        def clean_daemons():
            pids = self.pids()
            if pids:
                say(f"cleanup: SIGKILL to private daemon PIDs {', '.join(map(str, pids))}")
                wait_for("private daemon PIDs to exit", MARGIN, retire_daemons)

        attempt(clean_helpers)
        attempt(clean_daemons)
        if first_error is not None:
            raise first_error


def opened(server, story, *, access="read_write", create=False):
    result = server.call("context_open", name=story, access=access, create=create)
    require(result["verdict"] == "open" and result["access"] == access, f"open {story}: {result}")
    return result


def durable(server, handle, op):
    result = server.call("context_remember", session_handle=handle, operation_id=op, content=op)
    require(result["stored"] == "durable" and result["receipt"], f"remember {op}: {result}")
    return int(result["receipt"]["time"])


def closed(server, handle):
    result = server.call("context_close", session_handle=handle)
    require(result["verdict"] == "closed", f"close: {result}")


def recall(server, handle, *, deadline=None, **arguments):
    return server.call("context_recall", deadline=deadline, session_handle=handle, view="full", **arguments)


def contents(events):
    return [row["content"]["data"] for row in events]


def ids(events):
    return [tuple(row["id"][key] for key in ("story", "time", "client_id", "index")) for row in events]


def ready_frontier(stack, server, handle):
    # A new WAL has no saved floor. The keepers answer reads at startup, but
    # the restart gate can still hold their frontier at zero.
    def ready(deadline):
        reply = recall(server, handle, deadline=deadline)
        return reply["answer_complete"] is True and int(reply.get("pinned_end", 0)) > 0

    wait_for(f"{server.label}'s frontier before writing", stack.seal, ready)


def follow_args(handle, position, *, max_events=50, seconds=2):
    return dict(subscriptions=[{"session_handle": handle, "from": position}],
                timeout_s=seconds, max_events=max_events, view="full")


def follow_page(result, handle):
    pages = result.get("pages", [])
    require(len(pages) == 1 and pages[0]["session_handle"] == handle
            and result["answer_complete"] is False, f"follow: {result}")
    events = pages[0].get("events")
    verdict = result["verdict"]
    require(isinstance(events, list) and (verdict == f"{len(events)} new events" if events
                                         else verdict.startswith("idle:")), f"follow: {result}")
    return pages[0]


def outcome(server, handle, op, deadline=None):
    result = server.call("context_reconcile", deadline=deadline, session_handle=handle, operation_ids=[op])
    rows = result["operations"]
    require(len(rows) == 1 and rows[0]["operation_id"] == op, f"reconcile {op}: {result}")
    return rows[0], result


def recent(stack):
    story = "Recent"
    expected = ["recent-1", "recent-2", "recent-3"]
    with stack.server("recent") as server:
        handle = opened(server, story, create=True)["session_handle"]
        ready_frontier(stack, server, handle)
        stamped = [durable(server, handle, op) for op in expected]
        require(stamped == sorted(stamped), f"write timestamps moved backward: {stamped}")

        def fresh(deadline):
            reply = recall(server, handle, deadline=deadline, until="now")
            return reply if len(reply.get("events", [])) >= len(expected) else None

        # Live replay reads the ingestion deque after the keeper collects it.
        # Three seconds is the open-chunk replay test's collection allowance.
        started = time.time_ns()
        reply = wait_for('all three memories in recall until="now"', 3, fresh, interval=0.1)
        require(contents(reply["events"]) == expected and reply["answer_complete"] is False
                and not reply["holding_back"], f"fresh recall: {reply}")
        last_seal = ((stamped[-1] // (stack.chunk * NS) + 1) * stack.chunk + stack.late) * NS
        require(started < last_seal and time.time_ns() < last_seal,
                "fresh recall arrived after the last chunk could seal")
        require([int(row["id"]["time"]) for row in reply["events"]] == stamped, f"receipt mismatch: {reply}")
        latest = server.call("context_latest", session_handle=handle, n=2, view="full")
        require(ids(latest["events"]) == ids(reply["events"][-2:]), f"latest 2: {latest}")
        closed(server, handle)


def implicit_end(stack):
    op = "implicit-1"
    with stack.server("implicit") as server:
        handle = opened(server, "ImplicitEnd", create=True)["session_handle"]
        ready_frontier(stack, server, handle)
        stamp = durable(server, handle, op)
        deadline = time.monotonic() + stack.seal
        first = recall(server, handle, deadline=deadline)
        require(first["answer_complete"] is True and int(first.get("pinned_end", 0)) > 0
                and int(first["pinned_end"]) <= stamp and first["events"] == [], f"initial recall: {first}")

        def final(expiry):
            reply = recall(server, handle, deadline=min(deadline, expiry))
            if not reply.get("events"):
                return None
            require(contents(reply["events"]) == [op] and reply["answer_complete"] is True
                    and int(reply["pinned_end"]) > stamp and not reply["has_more"], f"sealed recall: {reply}")
            return reply

        wait_for("implicit end to pass the write", max(0, deadline - time.monotonic()), final)


def two_identities(stack):
    story_a, story_b = "IdentityA", "IdentityB"
    with stack.server("identity-a") as a, stack.server("identity-b") as b:
        write_a = opened(a, story_a, create=True)["session_handle"]
        write_b = opened(b, story_b, create=True)["session_handle"]
        read_a = opened(b, story_a, access="read_only")["session_handle"]
        read_b = opened(a, story_b, access="read_only")["session_handle"]
        durable(a, write_a, "written-by-a")
        durable(b, write_b, "written-by-b")
        # Both follow calls are outstanding together against different stories.
        limit = min(60, stack.seal)
        say(f"waiting up to {limit:g}s plus {stack.attempt:g}s for both cross-identity follows")
        deadline = time.monotonic() + limit + stack.attempt
        request_a = a.begin("context_follow", **follow_args(read_b, "beginning", seconds=limit))
        request_b = b.begin("context_follow", **follow_args(read_a, "beginning", seconds=limit))
        for server, request, handle, expected in ((a, request_a, read_b, "written-by-b"),
                                                  (b, request_b, read_a, "written-by-a")):
            page = follow_page(server.finish(request, "context_follow", deadline), handle)
            require(contents(page["events"]) == [expected], f"{server.label} follow: {page}")


def same_identity(stack):
    with stack.server("lock-owner", "shared") as owner:
        handle = opened(owner, "IdentityLock", create=True)["session_handle"]
        stamp = durable(owner, handle, "owned")
        path = Path(owner.call("context_status", session_handle=handle)["state_path"])
        before = path.read_bytes()
        with stack.server("lock-reader", "shared") as reader:
            refused = reader.call("context_open", name="IdentityLock", access="read_write")
            require(f"identity lock held by pid {owner.proc.pid}" in refused["verdict"]
                    and not refused.get("session_handle"), f"identity lock: {refused}")
            handle = opened(reader, "IdentityLock", access="read_only")["session_handle"]
            blocked = reader.call("context_remember", session_handle=handle, operation_id="blocked", content="blocked")
            require(blocked["stored"] == "rejected" and "read_only" in blocked["verdict"],
                    f"read-only write: {blocked}")
            say(f"waiting up to {stack.seal:g}s plus {stack.attempt:g}s for the read-only follow")
            result = reader.call("context_follow", **follow_args(handle, "beginning", seconds=stack.seal),
                                 deadline=time.monotonic() + stack.seal + stack.attempt)
            page = follow_page(result, handle)
            require(contents(page["events"]) == ["owned"] and int(page["events"][0]["id"]["time"]) == stamp,
                    f"read-only follow: {page}")
        require(path.read_bytes() == before, "second server changed the owner's recovery state")


def interrupted_remember(stack):
    story, op = "KilledRemember", "interrupted"
    with stack.server("killed-writer", "recover-writer") as writer:
        handle = opened(writer, story, create=True)["session_handle"]
        with stack.held_sync():
            writer.begin("context_remember", session_handle=handle, operation_id=op, content=op)
            wait_for("interrupted write inside keeper fdatasync", stack.tool, lambda _: stack.held.exists(), 0.02)
            require(not select.select([writer.proc.stdout], [], [], 0)[0], "remember replied before the kill")
            require(writer.signal_exit(signal.SIGKILL) == -signal.SIGKILL, "writer did not die by SIGKILL")

    with stack.server("restarted-writer", "recover-writer") as writer:
        result = opened(writer, story)
        require(op in result["unresolved_operation_ids"], f"operation was not recovered as uncertain: {result}")
        handle = result["session_handle"]

        def settled(deadline):
            row, reply = outcome(writer, handle, op, deadline)
            require(row["outcome"] in ("UNKNOWN", "LANDED", "ABSENT"), f"unexpected outcome: {reply}")
            return row if row["outcome"] != "UNKNOWN" else None

        row = wait_for("reconcile to settle LANDED or ABSENT", stack.seal + stack.reconcile_margin, settled)
        say(f"interrupted operation reconciled {row['outcome']}")
        end = rfc3339(time.time_ns())

        def final(deadline):
            reply = recall(writer, handle, deadline=deadline, until=end)
            require("events" in reply, f"replay failed: {reply}")
            return reply if reply["answer_complete"] is True and not reply["has_more"] else None

        reply = wait_for("a complete replay of the interrupted operation's range", stack.seal, final)
        matches = [event for event in reply["events"] if event["operation_id"] == op]
        require(contents(matches) == ([op] if row["outcome"] == "LANDED" else []),
                f"expected one landed copy or no absent copy: {row}; {reply}")
        if matches:
            require(matches[0]["id"] == row["event_id"], f"reconcile and recall disagree on the event: {row}; {reply}")


def stalled_keeper(stack):
    op = "unconfirmed"
    with stack.server("stalled-keeper") as server:
        handle = opened(server, "StalledKeeper", create=True)["session_handle"]
        with stack.held_sync():
            deadline = time.monotonic() + stack.call
            request = server.begin("context_remember", session_handle=handle, operation_id=op, content=op)
            wait_for("write inside fdatasync before stopping keeper 1", stack.tool, lambda _: stack.held.exists(), 0.02)
            with stack.stopped_keeper():
                reply = server.finish(request, "context_remember", deadline)
                require(reply["stored"] == "unknown" and reply["receipt"] is None, f"pending write: {reply}")
                reply = recall(server, handle, until="now")
                require(reply["answer_complete"] is False
                        and any(hold["reason"] == "no_answer" for hold in reply.get("holding_back", [])),
                        f"recall did not report a missing keeper: {reply}")
                row, reply = outcome(server, handle, op)
                require(row["outcome"] == "UNKNOWN" and reply["answer_complete"] is False,
                        f"reconcile treated an unanswered keeper as final: {reply}")


def term_releases(stack):
    story = "TermReleases"
    config = read_json(stack.work / "conf/chrono-visor-conf.json")
    log_path = Path(config["chrono_visor"]["Monitoring"]["monitor"]["file"])

    with stack.server("term-writer") as writer:
        handle = opened(writer, story, create=True)["session_handle"]
        durable(writer, handle, "keep-state")
        state = Path(writer.call("context_status", session_handle=handle)["state_path"])
        before = state.read_bytes()
        require(writer.signal_exit(signal.SIGTERM) == 0, "MCP server did not shut down cleanly on SIGTERM")
        require(state.read_bytes() == before and json.loads(before), "SIGTERM changed or removed the state file")
    with stack.server("term-reader") as reader:
        # CreateChronicle on the existing chronicle logs a warning, flushing
        # the preceding acquisition and release with the shipped log settings.
        opened(reader, story, access="read_only", create=True)
    added = re.compile(rf"Acquirer ClientID=(\d+) is added to StoryName={story}\b")

    def released(_):
        log = log_path.read_text()
        match = added.search(log)
        if match:
            return f"Acquirer ClientID={match[1]} is removed from StoryName={story}" in log[match.end():]
        return False

    wait_for("visor release of the same acquisition after SIGTERM", stack.seal, released)


def restart_stack(stack):
    story, expected = "AcrossRestart", ["before-restart-1", "before-restart-2"]
    with stack.server("before-restart") as writer:
        handle = opened(writer, story, create=True)["session_handle"]
        stamps = [durable(writer, handle, op) for op in expected]
        closed(writer, handle)

    old_pids = stack.pids()
    stack.stop("restart-stop")
    stack.start("restart-start")
    require(not (old_pids.keys() & stack.pids().keys()), "restart reused an old daemon PID")
    with stack.server("after-restart") as reader:
        handle = opened(reader, story, access="read_only", create=False)["session_handle"]

        def complete(deadline):
            reply = recall(reader, handle, deadline=deadline, until=rfc3339(stamps[-1] + 1))
            require("events" in reply, f"read-only recall failed: {reply}")
            if reply["answer_complete"] is not True:
                return None
            require(contents(reply["events"]) == expected and not reply["has_more"]
                    and [int(event["id"]["time"]) for event in reply["events"]] == stamps,
                    f"complete recall after restart: {reply}")
            return reply

        wait_for("read-only recall to become complete after daemon restart", stack.seal, complete)


def archive_present(stack, story):
    output = stack.work / "output"
    return (any((output / CHRONICLE / story).glob("*.vlen.h5"))
            and any(story in path.read_text(errors="replace") for path in (output / "%manifest").glob("*.log")))


def now_ms():
    """Local time in the form of the daemons' log timestamps."""
    return datetime.now().strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]


@contextlib.contextmanager
def held_opens(paths):
    """Block every other process's open() of these files until release() or exit.

    Uses a Linux write lease, so the files must be this user's, on a file
    system with leases, and fs.leases-enable must be 1; a refused lease fails
    the check. The kernel lets a waiting opener in by itself after
    fs.lease-break-time seconds, and F_GETLEASE does not show that, so
    held_for() and release() require that the leases were held for less than
    half of it. They are dropped if this process dies.
    """
    limit = int(Path("/proc/sys/fs/lease-break-time").read_text()) / 2
    # The kernel announces a waiting opener with SIGIO, whose default kills.
    previous = signal.signal(signal.SIGIO, signal.SIG_IGN)
    held = []
    taken = None

    def waiting():
        return any(fcntl.fcntl(fd, F_GETLEASE) != fcntl.F_WRLCK for fd in held)

    def drop():
        if not held:
            return
        while held:
            os.close(held.pop())
        if taken is not None:
            say(f"released the file leases at {now_ms()}")

    def held_for():
        elapsed = time.monotonic() - taken
        require(elapsed < limit, f"file leases held for {elapsed:.1f}s, too close to fs.lease-break-time")
        return elapsed

    def release():
        held_for()
        drop()

    try:
        for path in paths:
            try:
                held.append(os.open(path, os.O_RDONLY))
                fcntl.fcntl(held[-1], F_SETLEASE, fcntl.F_WRLCK)
            except OSError as error:
                raise AssertionError(
                    f"no write lease on {path}: {error}. The #768 check holds the player's archive read with one: "
                    "it needs fs.leases-enable=1, a file system with leases, files owned by this user and no other "
                    "process holding them open") from error
        taken = time.monotonic()
        say(f"took write leases on {len(held)} archive file(s) at {now_ms()}")
        yield waiting, held_for, release
    finally:
        drop()
        signal.signal(signal.SIGIO, previous)


def kill_archive_reader(stack, story, label, marker, before_kill=lambda: None):
    """Kill a follower while the player still owes it its archive read and reply.

    The player's archive reader starts a read as soon as it is queued, so the
    read is held in open(): the story's files are leased from before the query
    until after the kill.
    """
    player_log = stack.work / "monitor/chrono-player-1.log"
    pattern = re.compile(rf"\[PlaybackService\] tail query_id (\d+) story_id \d+ after 0 max_events {marker} "
                         rf"keepers 2 .* archive \[(\d+), (\d+)\) needed 1$")
    files = sorted((stack.work / "output" / CHRONICLE / story).glob("*.vlen.h5"))
    require(files, f"no archive files for {story}")
    with stack.server(label) as victim, player_log.open() as log:
        handle = opened(victim, story, access="read_only")["session_handle"]
        with held_opens(files) as (reader_waiting, held_for, release):
            log.seek(0, os.SEEK_END)
            request = victim.begin("context_follow",
                                   **follow_args(handle, "beginning", max_events=marker, seconds=5))

            def planned(_):
                for line in log:
                    match = pattern.search(line)
                    if match:
                        say(f"{label} request {request}: {line.strip()}")
                        return match.groups()
                return None

            query, start, end = wait_for(f"{label}'s player query with an archive part (#768)",
                                         stack.attempt, planned, 0.005)
            wait_for(f"the player's archive reader to wait in open() for {label}'s read", stack.attempt,
                     lambda _: reader_waiting(), 0.005)
            say(f"the player ran into a lease for {label}'s read by {now_ms()}")
            pending = before_kill()
            require(not select.select([victim.proc.stdout], [], [], 0)[0],
                    f"{label} follow request {request} already replied before SIGKILL")
            require(victim.signal_exit(signal.SIGKILL) == -signal.SIGKILL, f"{label} did not die by SIGKILL")
            killed_at, killed = time.monotonic(), now_ms()
            # Within the break time, the open() that ran into a lease has not been let in.
            elapsed = held_for()
            say(f"{label} died at {killed}, {elapsed:.2f}s after the leases were taken, before the kernel "
                f"lets a blocked open() in; releasing the files")
            release()

        # The archive agent can open files whose events fall outside the
        # archive part of this query. That still exercises the archive read
        # and reply to a dead reader. Identify the read by its exact range.
        opening = f"[HDF5ArchiveReadingAgent] Opening file {stack.work / 'output' / CHRONICLE / story}/"
        completion = "[ReadingAgent] Read "
        read = re.compile(rf"{re.escape(completion)}\d+ StoryChunks for query {query} "
                          rf"Chronicle={re.escape(CHRONICLE)}, Story={re.escape(story)}, "
                          rf"TimeRange=\[{start}, {end}\) bounded 1 stop_point \d+$")
        file_line = None

        def read_archive(_):
            nonlocal file_line
            for line in log:
                if opening in line:
                    file_line = line
                if read.search(line):
                    require(file_line is not None, f"archive query did not open a file for {story}: {line.strip()}")
                    say(file_line.strip())
                    return line
                if completion in line:
                    file_line = None
            return None

        line = wait_for(f"player to read the archive for dead reader {label}", stack.attempt, read_archive, 0.02)
        say(line.strip())
        # The player replies once the read is done, so the reply follows too.
        require(line[1:24] >= killed, f"the archive read for {label} ended before its death at {killed}: {line}")
        return killed_at, pending


ARCHIVE_STORY = "DeadArchiveReader"
ARCHIVE_EVENTS = ("archived-1", "archived-2", "archived-3")


def prepare_archive(stack):
    # Let the grapher archive these writes while the other checks run.
    with stack.server("archive-writer") as writer:
        handle = opened(writer, ARCHIVE_STORY, create=True)["session_handle"]
        stamps = [durable(writer, handle, op) for op in ARCHIVE_EVENTS]
        closed(writer, handle)
        return stamps


def follow_after_reader_kill(stack, server, handle, killed_at, expected_ids):
    player = read_json(stack.work / "conf/chrono-player-conf-1.json")["chrono_player"]["RpcPolicy"]
    transfer = player["transfer_ms"] / 1000
    attempt = player["attempt_ms"] / 1000
    budget = transfer + attempt + MARGIN
    deadline = killed_at + budget
    follow_seconds = 2
    wire = follow_seconds + attempt
    say(f"#768 new reader retries capacity refusals for up to {budget:g}s after the second SIGKILL "
        f"(transfer {transfer:g}s + attempt {attempt:g}s + margin {MARGIN}s), "
        f"then makes a final follow if needed (up to {wire:g}s per reply)")
    while True:
        started = time.monotonic()
        result = server.call("context_follow", deadline=started + wire,
                             **follow_args(handle, "beginning", seconds=follow_seconds))
        elapsed = time.monotonic() - killed_at
        message = result.get("message") or ""
        status = f"{result['verdict']} {message}".rstrip()
        say(f"#768 new reader follow at {elapsed:.2f}s after the second SIGKILL: {status}")
        if result["verdict"] != "unavailable" or not message.startswith("CL_ERR_RPC_CAPACITY (-24):"):
            page = follow_page(result, handle)
            require(ids(page["events"]) == expected_ids, f"new reader missed or repeated events: {result}")
            return
        require(started < deadline, f"new reader still refused after {budget:g}s: {result}")
        time.sleep(max(0, min(POLL, deadline - time.monotonic())))


def dead_readers(stack, stamps):
    # #768: an in-flight archive reply to a dead reader used to stall other
    # readers and could also leave the player unable to stop.
    story = ARCHIVE_STORY
    expected = list(ARCHIVE_EVENTS)
    with cleanup_on_exit(lambda: stack.stop("archive-stop")):
        wait_for("the #768 story to reach the archive and manifest", stack.archive,
                 lambda _: archive_present(stack, story))
        with stack.server("archive-survivor") as survivor:
            handle = opened(survivor, story, access="read_only")["session_handle"]

            def start_page(server, handle, position, limit=50):
                say(f"waiting up to {stack.attempt:g}s for {server.label}'s follow (#768)")
                began = time.monotonic()
                request = server.begin("context_follow", **follow_args(handle, position, max_events=limit))
                return began, request

            def finish_page(server, handle, pending):
                started, request = pending
                result = server.finish(request, "context_follow", started + stack.attempt)
                say(f"{server.label}'s follow returned in {time.monotonic() - started:.2f}s")
                return follow_page(result, handle)

            def next_page(server, handle, position, limit=50):
                return finish_page(server, handle, start_page(server, handle, position, limit))

            def start_behind_victim():
                # A replay from the beginning always has an archive part; a
                # follow from a later token may be answered from hot events.
                queued = re.compile(r"\[PlaybackService\] tail query_id \d+ story_id \d+ after 0 max_events 1 "
                                    r"keepers 2 .* needed 1$")
                with (stack.work / "monitor/chrono-player-1.log").open() as log:
                    log.seek(0, os.SEEK_END)
                    pending = start_page(survivor, handle, "beginning", 1)
                    line = wait_for("the survivor's query to queue behind the victim's (#768)", stack.attempt,
                                    lambda _: next((line for line in log if queued.search(line.rstrip())), None),
                                    0.005)
                    say(line.strip())
                return pending

            first = next_page(survivor, handle, "beginning", 1)
            require(contents(first["events"]) == expected[:1], f"survivor's first page: {first}")
            _, pending = kill_archive_reader(
                stack, story, "archive-victim-1", 27,
                before_kill=start_behind_victim,
            )
            behind = finish_page(survivor, handle, pending)
            require(ids(behind["events"]) == ids(first["events"]), f"survivor's page behind the victim: {behind}")
            second = next_page(survivor, handle, first["next_follow_token"], 1)
            third = next_page(survivor, handle, second["next_follow_token"])
            delivered = first["events"] + second["events"] + third["events"]
            require(contents(delivered) == expected and len(set(ids(delivered))) == len(expected)
                    and [int(event["id"]["time"]) for event in delivered] == stamps,
                    f"survivor missed or repeated events: {delivered}")
            end = next_page(survivor, handle, third["next_follow_token"])
            require(end["events"] == [], f"survivor replayed events after its final token: {end}")

            killed_at, _ = kill_archive_reader(stack, story, "archive-victim-2", 28)
            with stack.server("archive-new-reader") as newcomer:
                handle = opened(newcomer, story, access="read_only")["session_handle"]
                follow_after_reader_kill(stack, newcomer, handle, killed_at, ids(delivered))


def instance_tools(stack):
    with stack.server("instance-owner", startup=True) as owner:
        missing = owner.call("context_list")
        require(missing["verdict"] == "unbound", f"server without a deployment: {missing}")
        say(f"waiting up to {stack.start_budget:g}s for instance_control up")
        up = owner.finish(owner.begin("instance_control", action="up", name="default", create=True,
                                      keepers=2, wal=True, live_tail=True), "instance_control",
                          time.monotonic() + stack.start_budget)
        require(up["verdict"] == "ready" and up["instance"]["connected"] and len(stack.pids()) == 5, f"up: {up}")
        handle = opened(owner, "InstanceTools", create=True)["session_handle"]
        durable(owner, handle, "started-by-mcp")

        with stack.server("instance-guest") as guest:
            opened(guest, "InstanceTools", access="read_only")
            refused = guest.call("instance_control", action="down")
            require(refused["verdict"] == "refused" and refused["changed"] is False
                    and any(holder["pid"] == owner.proc.pid for holder in refused.get("attached", [])),
                    f"down from the second server: {refused}")

        down = owner.call("instance_control", action="down")
        require(down["verdict"] == "stopping", f"owner down: {down}")
        # An admitted down closes admission immediately, while the separate
        # stop process is still draining the keepers and the player.
        unbound = owner.call("context_recall", session_handle=handle)
        require(unbound["verdict"] == "unbound" and "restart the MCP server" in unbound.get("message", ""),
                f"context call after own down: {unbound}")

        def stopped(deadline):
            result = owner.call("instance_list", deadline=deadline)
            require(result["verdict"] == "ok" and len(result["instances"]) == 1, f"instance_list: {result}")
            status = result["instances"][0]
            require(status["state"] in ("stopping", "stopped"), f"instance stop failed: {status}")
            return status if status["state"] == "stopped" else None

        wait_for("instance_control down to stop all daemons", stack.stop_budget + MARGIN, stopped, 0.5)
        require(not stack.pids(), f"daemons remain after instance down: {stack.pids()}")


CHECKS = (
    ("immediate recall and latest", recent),
    ("implicit end waits for the frontier", implicit_end),
    ("two identities follow each other", two_identities),
    ("same identity gets read-only access", same_identity),
    ("SIGKILL during durable remember and reconcile", interrupted_remember),
    ("incomplete recall and UNKNOWN with a stopped keeper", stalled_keeper),
    ("SIGTERM releases the story and keeps recovery state", term_releases),
    ("read-only recall after all daemons restart", restart_stack),
    ("reader killed in archive follow (#768)", dead_readers),
    ("instance startup, attach lease and shutdown", instance_tools),
)


def interrupt(signum, _):
    ignore_interrupts()
    raise KeyboardInterrupt(signal.Signals(signum).name)


def ignore_interrupts():
    for sig in INTERRUPTS:
        signal.signal(sig, signal.SIG_IGN)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--install", type=Path, required=True)
    parser.add_argument("--hold-lib", type=Path, required=True)
    parser.add_argument("--run-root", type=Path, required=True)
    args = parser.parse_args()
    install, hold_lib = args.install.resolve(), args.hold_lib.resolve()
    require(os.access(install / "bin/chronolog-mcp", os.X_OK), f"missing {install}/bin/chronolog-mcp")
    require(os.access(install / "bin/chronolog-instance", os.X_OK), f"missing {install}/bin/chronolog-instance")
    require(hold_lib.is_file(), f"missing WAL sync preload {hold_lib}")
    require(hasattr(os, "pidfd_open") and hasattr(signal, "pidfd_send_signal"),
            "the probe needs a Linux Python with pidfd support")
    running = subprocess.run(["pgrep", "-af", "chrono-(visor|keeper|grapher|player) --config"],
                             capture_output=True, text=True, timeout=MARGIN)
    require(running.returncode == 1, f"daemon check exited {running.returncode}: {running.stdout}{running.stderr}")

    args.run_root.mkdir(parents=True, exist_ok=True)
    run = Path(tempfile.mkdtemp(prefix="mcp_tools_test.", dir=args.run_root)).resolve()
    say(f"logs, configs, archive, WAL and recovery state in {run}")
    for sig in INTERRUPTS:
        signal.signal(sig, interrupt)
    started = time.monotonic()
    main_stack = Stack(install, run / "tools", hold_lib)
    instance_stack = Stack(install, run / "instance", None)
    passed = 0

    def clean():
        ignore_interrupts()
        with cleanup_on_exit(main_stack.clean):
            instance_stack.clean()
        say(f"{passed}/{len(CHECKS)} passed ({len(CHECKS) - passed} failed) in {time.monotonic() - started:.2f}s")

    with cleanup_on_exit(clean):
        main_stack.start("initial-start")
        archive_setup = None
        try:
            archive_stamps = prepare_archive(main_stack)
        except Exception as error:
            archive_setup = error
            say(f"archive preparation failed: {error}")
        for number, (name, check) in enumerate(CHECKS, 1):
            say(f"check {number}: {name}")
            began = time.monotonic()
            try:
                if check is instance_tools:
                    # If the explicit #768 stop failed, retire the private
                    # processes before starting the independent instance test.
                    main_stack.clean()
                    check(instance_stack)
                elif check is dead_readers:
                    if archive_setup is not None:
                        raise AssertionError("could not prepare the #768 archive story") from archive_setup
                    if not main_stack.pids():
                        main_stack.start("archive-start")
                    check(main_stack, archive_stamps)
                else:
                    check(main_stack)
            except Exception as error:
                say(f"FAIL {number}: {name} ({time.monotonic() - began:.2f}s): {error}")
                traceback.print_exc()
            else:
                passed += 1
                say(f"PASS {number}: {name} ({time.monotonic() - began:.2f}s)")
    return 0 if passed == len(CHECKS) else 1


if __name__ == "__main__":
    raise SystemExit(main())
