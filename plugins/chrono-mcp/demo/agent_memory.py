#!/usr/bin/env python3
"""Check durable MCP writes, bounded recall, and recovery on a local ChronoLog deployment."""

import argparse
import asyncio
from contextlib import asynccontextmanager
import fcntl
import json
import os
from pathlib import Path
import signal
import shutil
import subprocess
import sys
import tempfile
import time

if sys.version_info < (3, 11):
    # AnyIO uses this backport for MCP's stdio task group on Python 3.10.
    from exceptiongroup import BaseExceptionGroup
else:
    from builtins import BaseExceptionGroup


DECISIONS = [
    "Use durable acknowledgements for decisions.",
    "Keep one stable identity per writer.",
    "Check Completion before inferring absence.",
    "Place WAL on home NVMe and archive on root NVMe.",
    "Reuse operation IDs when retrying uncertain writes.",
]
DAEMON_PATTERN = r"chrono-(visor|keeper|grapher|player) --config"
POLL_S = 0.25
CALL_TIMEOUT_S = 30
DAEMON_LOCK_BUDGET_S = 7200
DAEMON_LOCK = Path("/tmp/chronolog-daemons.lock")
STATIC_INSTALL_DIRS = ("bin", "lib", "tools")
STATIC_CONF_FILES = ("default-chrono-conf.json", "default-chrono-client-conf.json")


class DemoFailure(RuntimeError):
    pass


def require(condition, reason):
    if not condition:
        raise DemoFailure(reason)


def show(step, **fields):
    print(json.dumps({"step": step, **fields}), flush=True)


def daemon_pids():
    result = subprocess.run(["pgrep", "-af", DAEMON_PATTERN], capture_output=True, text=True, timeout=5)
    require(result.returncode in (0, 1), f"pgrep failed: {result.stderr.strip()}")
    return [int(line.split(maxsplit=1)[0]) for line in result.stdout.splitlines()]


def kill_daemon(pid, conf_dir, config=None):
    # Pin the process before checking the config so PID reuse cannot redirect the signal.
    try:
        fd = os.pidfd_open(pid)
    except ProcessLookupError:
        return False
    try:
        argv = (Path("/proc") / str(pid) / "cmdline").read_bytes().split(b"\0")
        if len(argv) < 3 or argv[1] != b"--config":
            return False
        actual = Path(os.fsdecode(argv[2]))
        if actual.parent != conf_dir or (config is not None and actual != config):
            return False
        signal.pidfd_send_signal(fd, signal.SIGKILL)
        return True
    except (FileNotFoundError, ProcessLookupError):
        return False
    finally:
        os.close(fd)


class Deployment:
    def __init__(self, work_dir):
        self.work_dir = work_dir
        self.keeper_config = work_dir / "conf/chrono-keeper-conf-1.json"
        template = json.loads((work_dir / "conf/default-chrono-conf.json").read_text())
        self.stop_budget = template["chrono_keeper"]["DataStoreInternals"]["shutdown_confirm_timeout_secs"] + 185
        self.needs_cleanup = False

    def cli(self, *args, log=True):
        result = subprocess.run(
            ["chronolog-instance", "--work-dir", str(self.work_dir), *args],
            capture_output=True, text=True, timeout=70, start_new_session=True, check=False,
        )
        try:
            reply = json.loads(result.stdout)
        except json.JSONDecodeError as exc:
            detail = result.stderr.strip() or result.stdout
            raise DemoFailure(f"chronolog-instance {' '.join(args)}: {detail!r}") from exc
        if log or result.returncode:
            show(f"chronolog-instance {' '.join(args)}", reply=reply)
        require(result.returncode == 0 and reply.get("ok") is True,
                f"chronolog-instance {' '.join(args)}: {reply.get('message', reply.get('reason'))}")
        return reply

    def up(self):
        self.needs_cleanup = True
        started = time.monotonic()
        reply = self.cli("up", "-k", "1", "-r", "1", "--wal", "--live-tail")
        require(reply["state"] == "ready" and reply["changed"] is True and reply["wal"] and reply["live_tail"]
                and reply["keepers"] == 1 and reply["groups"] == 1, "deployment did not start with WAL and live tail")
        show("ready", seconds=round(time.monotonic() - started, 3))
        return reply

    def stop(self, label):
        started = time.monotonic()
        reply = self.cli("status", log=False)
        if reply["state"] != "stopping":
            reply = self.cli("down")
            require(reply["state"] in ("stopped", "stopping"), f"{label}: down did not stop the deployment")
        deadline = started + reply.get("stop_budget_s", self.stop_budget) + 5
        while True:
            reply = self.cli("status", log=False)
            last_stop = reply.get("last_stop") or {}
            require(last_stop.get("ok") is not False, f"{label}: {last_stop.get('reason')}")
            if reply["state"] == "stopped" and not daemon_pids():
                show(label, seconds=round(time.monotonic() - started, 3), reply=reply)
                self.needs_cleanup = False
                return
            require(time.monotonic() < deadline, f"{label}: did not reach stopped: {reply}")
            time.sleep(POLL_S)

    def force_cleanup(self):
        # A timed-out wrapper can leave a deploy helper holding instance.lock.
        # Wait for it before sweeping this work directory's daemon processes.
        lock = self.work_dir / "monitor/instance.lock"
        lock.parent.mkdir(parents=True, exist_ok=True)
        with lock.open("a") as fd:
            deadline = time.monotonic() + self.stop_budget
            while True:
                try:
                    fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                    break
                except BlockingIOError:
                    if time.monotonic() >= deadline:
                        show("cleanup lock timeout", lock=str(lock))
                        raise DemoFailure(f"gave up waiting for instance lock: {lock}")
                    time.sleep(POLL_S)
            while pids := daemon_pids():
                for pid in pids:
                    if kill_daemon(pid, self.work_dir / "conf"):
                        show("cleanup SIGKILL", pid=pid)
                require(time.monotonic() < deadline, f"daemons still running after cleanup: {pids}")
                time.sleep(POLL_S)


@asynccontextmanager
async def session(work_dir, client_conf, state_home):
    from mcp import ClientSession, StdioServerParameters
    from mcp.client.stdio import stdio_client

    env = dict(os.environ, CHRONOLOG_WORK_DIR=str(work_dir), CHRONOLOG_HOME=str(state_home),
               CHRONOLOG_CHRONICLE="demo1", CHRONOLOG_MCP_IDENTITY="demo1/planner")
    # Environment endpoint overrides take precedence over the supplied config.
    for name in ("CHRONOLOG_PORTAL", "CHRONOLOG_QUERY"):
        env.pop(name, None)
    params = StdioServerParameters(command="chronolog-mcp", args=["--client-conf", str(client_conf),
                                                                 "--transport", "stdio"], env=env)
    async with stdio_client(params) as (reader, writer):
        async with ClientSession(reader, writer) as client:
            await asyncio.wait_for(client.initialize(), CALL_TIMEOUT_S)
            tools = await asyncio.wait_for(client.list_tools(), CALL_TIMEOUT_S)
            names = [tool.name for tool in tools.tools]
            show("MCP tools", names=names)
            require(tools.next_cursor is None, "expected no nextCursor in the MCP tool list")
            missing = {"context_open", "context_close", "context_remember", "context_recall"}.difference(names)
            require(not missing, f"required MCP tools missing: {', '.join(sorted(missing))}")
            yield client


async def call(client, tool, timeout=CALL_TIMEOUT_S, **args):
    result = await asyncio.wait_for(client.call_tool(tool, args), timeout)
    require(not result.is_error, f"{tool}: {result.content}")
    return json.loads(result.content[0].text)


async def open_context(client, agent, *, create=False, access="read_write"):
    reply = await call(client, "context_open", name="decisions", agent=agent, create=create, access=access)
    show("context_open", agent=agent, reply=reply)
    require(reply["verdict"] == "open" and reply.get("session_handle"), f"{agent} could not open decisions")
    return reply["session_handle"]


async def close_context(client, handle):
    reply = await call(client, "context_close", session_handle=handle)
    show("context_close", reply=reply)
    require(reply["verdict"] == "closed", f"context_close: {reply['verdict']}")


async def remember(client):
    handle = await open_context(client, "planner", create=True)
    receipts = []
    for index, decision in enumerate(DECISIONS, start=1):
        op = f"decision-{index}"
        reply = await call(client, "context_remember", session_handle=handle, operation_id=op,
                           content=decision, durability="durable")
        show("context_remember", operation_id=op, reply=reply)
        receipt = reply.get("receipt")
        require(reply["stored"] == "durable" and receipt, f"{op}: no durable receipt")
        require(set(receipt) == {"story", "time", "client_id", "index"} and receipt["story"] == "decisions",
                f"{op}: invalid receipt")
        require(not receipts or int(receipts[-1]["time"]) < int(receipt["time"]),
                f"{op}: receipt times are not strictly increasing")
        receipts.append(receipt)
    await close_context(client, handle)
    return receipts


async def complete_recall(client, handle, until, budget, label):
    start = time.monotonic()
    deadline = start + budget
    attempts = 0
    last_holding_back = None
    try:
        while (remaining := deadline - time.monotonic()) > 0:
            attempts += 1
            try:
                page = await call(client, "context_recall", timeout=min(remaining, CALL_TIMEOUT_S),
                                  session_handle=handle, until=until)
            except asyncio.TimeoutError as exc:
                raise DemoFailure(f"{label}: recall timed out") from exc
            require("answer_complete" in page, f"{label}: missing field 'answer_complete'")
            if page["answer_complete"]:
                show(label, reply=page)
                require("events" in page, f"{label}: {page['verdict']}: {page.get('message', '')}")
                return page
            require("holding_back" in page, f"{label}: missing field 'holding_back'")
            if page["holding_back"] != last_holding_back:
                show(label, reply=page)
                last_holding_back = page["holding_back"]
            await asyncio.sleep(min(POLL_S, max(0, deadline - time.monotonic())))
        raise DemoFailure(f"{label}: recall stayed incomplete after {budget:g} seconds")
    finally:
        show(f"{label} wait", seconds=round(time.monotonic() - start, 3), budget_s=budget, attempts=attempts)


def complete_events(page, label):
    require(page["verdict"] == "ok" and page["answer_complete"] is True, f"{label}: incomplete recall")
    require(page["has_more"] is False and page["next_cursor"] is None, f"{label}: unexpected pagination")
    events = [(event["id"], event["content"]["data"]) for event in page["events"]]
    require(all(event_id["client_id"] is not None and event_id["index"] is not None for event_id, _ in events),
            f"{label}: incomplete event IDs")
    return events


async def exercise(deployment, client_conf, state_home):
    initial = deployment.up()
    keeper = json.loads(deployment.keeper_config.read_text())["chrono_keeper"]
    internals = keeper["DataStoreInternals"]
    budget = internals["story_chunk_duration_secs"] + internals["ingest_late_bound_secs"] + 5

    async with session(deployment.work_dir, client_conf, state_home) as client:
        receipts = await remember(client)
    until = str(int(receipts[-1]["time"]) + 1)

    async with session(deployment.work_dir, client_conf, state_home) as client:
        handle = await open_context(client, "observer", access="read_only")
        page = await complete_recall(client, handle, until, budget, "observer recall")
        expected = complete_events(page, "observer recall")
        require(len(expected) == len(receipts), "observer recall: wrong event count")
        for (event_id, text), receipt, decision in zip(expected, receipts, DECISIONS):
            require(event_id["story"] == receipt["story"] and event_id["time"] == receipt["time"] and text == decision
                    and all(receipt[key] in (None, event_id[key]) for key in ("client_id", "index")),
                    "observer recall: event does not match its receipt and text")
        show("decision event IDs", events=[event_id for event_id, _ in expected])

        window = await call(client, "context_recall", session_handle=handle,
                            since=receipts[1]["time"], until=receipts[4]["time"])
        show("observer window", reply=window)
        require(complete_events(window, "observer window") == expected[1:4], "observer window: mismatched events")
        await close_context(client, handle)

    deployment.stop("full restart stop")
    await asyncio.sleep(0)  # Deliver a signal received during the blocking stop before starting again.
    restarted = deployment.up()
    require(restarted["deployment_id"] != initial["deployment_id"], "full restart: deployment did not change")
    require(restarted["endpoints"] == initial["endpoints"], "full restart: endpoints changed")
    async with session(deployment.work_dir, client_conf, state_home) as client:
        handle = await open_context(client, "observer", access="read_only")
        page = await complete_recall(client, handle, until, budget, "full restart recall")
        observed = complete_events(page, "full restart recall")
        if len(observed) < len(expected) and observed == [event for event in expected if event in observed]:
            raise DemoFailure("known limit (keeper and grapher restarted together)")
        require(observed == expected, "full restart recall: mismatched events")
        await close_context(client, handle)

    async with session(deployment.work_dir, client_conf, state_home) as client:
        handle = await open_context(client, "observer", access="read_only")
        status = deployment.cli("status")
        pid, = [daemon["pid"] for daemon in status["daemons"]
                if daemon["config"] == str(deployment.keeper_config) and daemon["ready"]]
        started = time.monotonic()
        require(kill_daemon(pid, deployment.keeper_config.parent, deployment.keeper_config),
                f"keeper 1 PID {pid} did not match its generated config")
        show("keeper SIGKILL", pid=pid)
        page = await call(client, "context_recall", session_handle=handle, until=until)
        show("keeper crash recall", reply=page)
        require("answer_complete" in page, "keeper crash recall: missing field 'answer_complete'")
        if page["answer_complete"] is True:
            require(complete_events(page, "keeper crash recall") == expected, "keeper crash recall: mismatched events")
        else:
            require("holding_back" in page, "keeper crash recall: missing field 'holding_back'")
            rpc = keeper["KeeperRecordingService"]["rpc"]
            keeper_id = ("ServiceId{{{protocol_conf}:{service_ip}:{service_base_port}:{service_provider_id}}}"
                         .format(**rpc))
            require(any(item["keeper"] == keeper_id for item in page["holding_back"]),
                    "keeper crash recall: incomplete reply did not name keeper 1")

        reply = deployment.cli("restart-keeper", "1")
        require(reply["state"] == "ready" and reply["changed"] and any(
            daemon["config"] == str(deployment.keeper_config) and daemon["ready"] and daemon["pid"] != pid
            for daemon in reply["daemons"]
        ), "keeper 1 did not restart")
        page = await complete_recall(client, handle, until, budget, "keeper recovery recall")
        require(complete_events(page, "keeper recovery recall") == expected,
                "keeper recovery recall: mismatched events")
        show("keeper recovery", seconds=round(time.monotonic() - started, 3))
        await close_context(client, handle)


def failure_reason(error, interrupted=None):
    if isinstance(error, BaseExceptionGroup):
        reasons = (failure_reason(child, interrupted) for child in error.exceptions)
        return " / ".join(filter(None, reasons))
    reason = " ".join(str(error).split()) or type(error).__name__
    if interrupted and (isinstance(error, asyncio.CancelledError) or reason == interrupted):
        # The caller reports the signal once, even when cancellation is in a group.
        return ""
    return reason


def copy_install_files(source, destination):
    for name in STATIC_INSTALL_DIRS:
        path = source / name
        if path.is_dir():
            shutil.copytree(path, destination / name, symlinks=True)
    conf_dir = destination / "conf"
    conf_dir.mkdir()
    for name in STATIC_CONF_FILES:
        path = source / "conf" / name
        if path.is_file():
            shutil.copy2(path, conf_dir / name)
    # The venv is large and its interpreter paths are absolute, so the scratch
    # tree links to the source rather than copying it. rmtree unlinks that
    # symlink and leaves the source venv in place.
    venv = source / "venv"
    if venv.is_dir():
        os.symlink(venv.resolve(), destination / "venv", target_is_directory=True)


def acquire_daemon_lock(path, interrupted=None):
    fd = os.open(path, os.O_RDWR | os.O_CREAT, 0o644)
    deadline = time.monotonic() + DAEMON_LOCK_BUDGET_S
    try:
        while True:
            if interrupted is not None and (reason := interrupted()):
                raise DemoFailure(reason)
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                show("daemon lock", lock=str(path), held=True)
                return fd
            except BlockingIOError:
                if time.monotonic() >= deadline:
                    raise DemoFailure(f"daemon lock unavailable: {path}")
                time.sleep(POLL_S)
    except BaseException:
        os.close(fd)
        raise


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--work-dir", type=Path,
                        help="dedicated local installation to start and stop")
    parser.add_argument("--client-conf", type=Path,
                        help="client config (default: WORK_DIR/conf/chrono-client-conf.json from up)")
    parser.add_argument("--daemon-lock",
                        help="daemon lock path (default: /tmp/chronolog-daemons.lock; empty skips locking)")
    args = parser.parse_args()
    default_install = Path.home() / "chronolog-install/chronolog"
    scratch_work_dir = None
    os.environ["FI_TCP_IFACE"] = "lo"
    os.environ["PYTHONDONTWRITEBYTECODE"] = "1"
    interrupted = None
    task = None
    failure = None
    deployment = None
    daemon_lock_fd = None
    daemon_lock_path = None
    work_dir = None
    preserve_work_dir = False

    def interrupt(signum, _frame):
        nonlocal interrupted
        if interrupted is None:
            interrupted = signal.Signals(signum).name
            if task is not None and not task.done():
                task.get_loop().call_soon_threadsafe(task.cancel, interrupted)

    async def run(state_home):
        nonlocal task
        task = asyncio.current_task()
        require(interrupted is None, interrupted)
        await exercise(deployment, client_conf.resolve(), state_home)

    signal.signal(signal.SIGINT, interrupt)
    signal.signal(signal.SIGTERM, interrupt)
    try:
        if args.work_dir is None:
            require(default_install.is_dir(), f"default install is missing: {default_install}")
            scratch_parent = Path(os.environ.get("TMPDIR", default_install.parent))
            scratch_parent.mkdir(parents=True, exist_ok=True)
            scratch_work_dir = Path(tempfile.mkdtemp(prefix="agent-memory-", dir=scratch_parent))
            work_dir = scratch_work_dir
            copy_install_files(default_install, work_dir)
        else:
            work_dir = args.work_dir.resolve()
        show("work directory", work_dir=str(work_dir), default=args.work_dir is None)
        client_conf = args.client_conf or work_dir / "conf/chrono-client-conf.json"
        require(hasattr(os, "pidfd_open") and hasattr(signal, "pidfd_send_signal"),
                "use the installed Linux Python with pidfd support")
        lock_override = args.daemon_lock
        if lock_override is None:
            env_lock = os.environ.get("DAEMONS_LOCK")
            if env_lock is not None:
                lock_override = Path(env_lock) if env_lock else None
        if lock_override is not None:
            lock_text = str(lock_override)
            if lock_text:
                daemon_lock_path = lock_override
                daemon_lock_fd = acquire_daemon_lock(lock_override, lambda: interrupted)
        elif os.environ.get("DAEMONS_LOCK") is not None:
            pass
        else:
            daemon_lock_path = DAEMON_LOCK
            daemon_lock_fd = acquire_daemon_lock(DAEMON_LOCK, lambda: interrupted)
        pids = daemon_pids()
        require(not pids, f"ChronoLog daemons already running: {pids}")
        deployment = Deployment(work_dir)
        with tempfile.TemporaryDirectory(prefix="agent-memory-", dir=work_dir) as state_home:
            asyncio.run(run(state_home))
    except (Exception, asyncio.CancelledError, BaseExceptionGroup) as exc:
        signal_at_failure = interrupted
        reason = failure_reason(exc, signal_at_failure)
        failure = " / ".join(filter(None, (signal_at_failure, reason)))
    finally:
        # A signal of the run also goes before a cleanup error when the run raised nothing.
        signal_of_run = interrupted
        if deployment is not None and deployment.needs_cleanup:
            try:
                deployment.stop("final stop")
            except Exception as exc:
                show("cleanup", error=failure_reason(exc))
                failure = failure or " / ".join(filter(None, (signal_of_run, f"cleanup: {failure_reason(exc)}")))
                try:
                    deployment.force_cleanup()
                except Exception as cleanup:
                    failure = f"{failure}. Cleanup: {failure_reason(cleanup)}"
                    preserve_work_dir = True
                    show("work directory retained", work_dir=str(work_dir))
                    if daemon_lock_fd is not None:
                        show("daemon lock release after incomplete cleanup", lock=str(daemon_lock_path),
                             work_dir=str(work_dir))
        if daemon_lock_fd is not None:
            os.close(daemon_lock_fd)
    if scratch_work_dir is not None and not preserve_work_dir:
        try:
            shutil.rmtree(scratch_work_dir)
        except OSError as exc:
            error = f"work directory cleanup: {failure_reason(exc)}"
            failure = failure or " / ".join(filter(None, (signal_of_run, error)))
            show("work directory cleanup failed", work_dir=str(scratch_work_dir), error=failure_reason(exc))
    failure = failure or interrupted
    print(f"FAIL {failure}" if failure else "PASS agent-memory", flush=True)
    return 1 if failure else 0


if __name__ == "__main__":
    raise SystemExit(main())
