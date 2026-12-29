#!/usr/bin/python3
"""Run both arms of the failure memory demo against a private ChronoLog deployment.

Run this file with WORK_DIR set to a ChronoLog installation made with --with-mcp.
"""

import argparse
from collections import Counter
from contextlib import contextmanager, nullcontext, suppress
import fcntl
import json
import math
import os
from pathlib import Path
import shlex
import shutil
import signal
import socket
from statistics import median
import subprocess
import sys
import tempfile
import time
from urllib.error import URLError
from urllib.parse import urlsplit, urlunsplit
from urllib.request import urlopen
from uuid import uuid4

HERE = Path(__file__).resolve().parent
if __package__ in (None, ""):
    sys.dont_write_bytecode = True
    sys.path.insert(0, str(HERE.parent))

from failure_memory.background import DEFAULT_COUNT, DEFAULT_SEED


PROBES = HERE.parents[3] / "tests" / "integration"
LOCK = Path("/tmp/chronolog-daemons.lock")
INTERRUPTS = (signal.SIGINT, signal.SIGTERM, signal.SIGHUP)
ARMS = ("search", "no-search")
METRICS = (
    "known failures repeated", "submissions until success", "B and C jobs completed",
    "model input tokens", "model output tokens", "tool-result bytes", "cut replies",
    "wrong complete answers", "ended early",
)
CHILD_TAG = "CHRONOLOG_FAILURE_MEMORY_RUN"


TECHNICAL_ENDINGS = {
    "model_error", "model_timeout", "server_error", "tool_timeout", "scheduler_error", "between_error",
}
JOBS = json.loads((HERE / "jobs.json").read_text(encoding="utf-8"))
READER_JOBS = sum(len(JOBS[label]) for label in "BC")
_received_signal = None


def run_plan(runs, seed):
    for offset in range(runs):
        for arm in ARMS if offset % 2 == 0 else reversed(ARMS):
            yield arm, seed + offset, f"failure-memory-{uuid4().hex}"


def early_reasons(row, details):
    reasons = []
    for label in "ABC":
        agent = row["agents"].get(label)
        if agent is None:
            reasons.append(f"{label}=missing")
        elif agent["end_reason"] != "jobs_completed" or agent["last_job_completed_turn"] is None:
            reason = agent["end_reason"]
            detail = details.get(label)
            reasons.append(f"{label}={reason} ({detail})" if detail else f"{label}={reason}")
    if row["end_reason"] != "agents_ended":
        reason = row["end_reason"]
        detail = (row.get("between") or {}).get("error")
        reasons.append(f"{reason} ({detail[:300]})" if detail else reason)
    return reasons


def run_measures(row, reasons):
    agents = row["agents"].values()
    readers = [row["agents"][name] for name in "BC" if name in row["agents"]]
    return (
        sum(agent["known_failures_repeated"] for agent in readers),
        sum(count for agent in readers for count in agent["submissions_until_success"].values() if count is not None),
        sum(agent["jobs_completed"] for agent in readers),
        *(sum(agent[key] for agent in agents)
          for key in ("input_tokens", "output_tokens", "tool_result_bytes", "cut_replies")),
        row["wrong_complete_answers"],
        int(bool(reasons)),
    )


def compare_runs(rows, seeds):
    by_seed = {seed: {} for seed in seeds}
    for row in rows:
        by_seed.setdefault(row["seed"], {}).setdefault(row["arm"], []).append(row)
    exclusions = Counter()
    pairs = []
    for arms in by_seed.values():
        reasons = set()
        for arm in ARMS:
            runs = arms.get(arm, [])
            if len(runs) != 1:
                reasons.add(f"{arm} {'run missing' if not runs else 'run duplicated'}")
                continue
            row = runs[0]
            if set("ABC") - row["agents"].keys():
                reasons.add(f"{arm} agent missing")
            endings = {agent["end_reason"] for agent in row["agents"].values()} | {row["end_reason"]}
            reasons.update(f"{arm} {reason}" for reason in endings & TECHNICAL_ENDINGS)
        if reasons:
            exclusions.update(reasons)
        else:
            pairs.append(tuple(arms[arm][0] for arm in ARMS))
    return pairs, len(by_seed) - len(pairs), exclusions


def pass_rule(rows, seeds, planned):
    pairs, excluded, exclusions = compare_runs(rows, seeds)
    counted = len(pairs)
    text = [f"{excluded} pair{'s' if excluded != 1 else ''} left out: "
            + ", ".join(f"{reason} ({count})" for reason, count in sorted(exclusions.items()))] if excluded else []
    repeats, jobs = ([0, 0], [0, 0])
    for pair in pairs:
        for arm, row in enumerate(pair):
            failures, _, completed, *_ = run_measures(row, ())
            repeats[arm] += failures
            jobs[arm] += completed
    if not counted:
        comparison = "The comparison is not decided because no pair counts."
        verdict = "Not decided."
    elif excluded and counted < 5 <= planned:
        comparison = "The comparison is not decided because fewer than five planned pairs count."
        verdict = "Not decided."
    elif repeats[0] < repeats[1] and jobs[0] >= jobs[1] and jobs[0] > 0:
        comparison = "The comparison favors search."
        verdict = "Met."
    elif repeats[1] < repeats[0] and jobs[1] >= jobs[0] and jobs[1] > 0:
        comparison = "Recall alone did better than search."
        verdict = "Not met."
    elif repeats[0] == repeats[1] and jobs[0] == jobs[1] and jobs[0] > 0:
        comparison = "Recall alone did as well as search."
        verdict = "Not met."
    else:
        comparison = (f"The comparison is not decided because search had R={repeats[0]} and J={jobs[0]}, "
                      f"and recall had R={repeats[1]} and J={jobs[1]}.")
        verdict = "Not decided."

    wrong_rows = [row for row in rows if row["wrong_complete_answers"]]
    wrong = sum(row["wrong_complete_answers"] for row in wrong_rows)
    sample = f"{counted} counted pair{'s' if counted != 1 else ''}."
    if counted < 5:
        sample += " The rule asks for five pairs."
    if wrong:
        runs = ", ".join(f"{row['arm']}, seed {row['seed']} ({row['wrong_complete_answers']})" for row in wrong_rows)
        text.append(f"Not met. {wrong} wrong complete answer{'s' if wrong != 1 else ''} in {runs}. {sample}")
        text.append(comparison)
    elif verdict == "Met.":
        text.append(f"{verdict} {sample}")
    elif verdict == "Not decided.":
        text.append(f"{verdict} {sample} {comparison}")
    else:
        text.append(f"{verdict} {comparison} {sample}")
    return text


def format_table(lines, *, seeds=None, model=None, temperature=None, scripted=False, details=None):
    rows = [json.loads(line) for line in lines]
    seeds = tuple(sorted({row["seed"] for row in rows}) if seeds is None else seeds)
    details = details or {}
    aggregates = {arm: [] for arm in ARMS}
    early_counts = {arm: Counter() for arm in ARMS}
    run_rows = []
    for row in rows:
        arm = row["arm"]
        reasons = early_reasons(row, details.get((arm, row["seed"]), {}))
        values = run_measures(row, reasons)
        aggregates[arm].append(values)
        early_counts[arm].update(early_reasons(row, {}))
        run_rows.append((f"{arm}, seed {row['seed']}", *values, ", ".join(reasons)))

    def middle(values, index):
        value = median(values)
        midpoint = int(value) if value == int(value) else value
        label = f"{midpoint} of {READER_JOBS}" if index == 2 else str(midpoint)
        return f"{label} [{min(values)}–{max(values)}]"

    def table_row(values):
        def cell(value):
            return " ".join(str(value).splitlines()).replace("|", "\\|")

        return "| " + " | ".join(map(cell, values)) + " |"

    models = ", ".join(sorted({row["model"] for row in rows if "model" in row}))
    temperatures = {row["temperature"] for row in rows if "temperature" in row}
    settings = list(map(str, sorted(temperatures - {None})))
    if None in temperatures:
        settings.append("set by the program")
    setting = ", ".join(settings) or temperature
    finished = f"{len(rows)} finished run{'s' if len(rows) != 1 else ''}"
    output = [
        "Failure memory demo with a simulated scheduler and simulated records.",
        f"Model {models or model or 'unspecified'}, temperature {setting}. "
        f"{len(seeds)} planned runs per arm, {finished}.",
        "",
        "Per-run median [min–max] for each arm.",
        "",
        table_row(("Arm", *METRICS, "why runs ended early")),
        table_row(["---"] * (len(METRICS) + 2)),
    ]
    for arm, runs in aggregates.items():
        ranges = [middle(values, i) for i, values in enumerate(zip(*runs))] if runs else ["—"] * len(METRICS)
        reasons = ", ".join(f"{reason} ×{count}" for reason, count in sorted(early_counts[arm].items()))
        output.append(table_row((arm, *ranges, reasons)))
    output.append(table_row([""] * (len(METRICS) + 2)))
    for label, repeats, submissions, jobs, *rest in run_rows:
        output.append(table_row((label, repeats, submissions, f"{jobs} of {READER_JOBS}", *rest)))
    output.extend([
        "",
        "Repeated failures and submissions until success count B and C. Submissions count only jobs that succeeded.",
        "Model input tokens count the whole conversation again in every turn.",
    ])
    if scripted or (rows and all(row.get("model") == "scripted" for row in rows)):
        output.extend([
            "This checks the demo and gives no result about models.",
            "Without search the script reads only the three newest notes of each story.",
            "The scripted model estimates token counts from the byte length of its JSON.",
        ])
    output.append("Over five local pairs, R counts known failures repeated by B and C and J counts their "
                  "completed jobs. The pass rule requires zero wrong complete answers, lower R with search, "
                  "and positive J with search at least as high as J with recall.")
    output.extend(pass_rule(rows, seeds, len(seeds)))
    return "\n".join(output)


@contextmanager
def signal_handlers():
    global _received_signal
    previous = _received_signal

    def interrupt(number, _frame):
        global _received_signal
        if _received_signal is None:
            _received_signal = number

    _received_signal = None
    handlers = {number: signal.signal(number, interrupt) for number in INTERRUPTS
                if number != signal.SIGHUP or signal.getsignal(number) != signal.SIG_IGN}
    try:
        yield
    finally:
        for number, handler in handlers.items():
            signal.signal(number, handler)
        _received_signal = previous


class Stopped(KeyboardInterrupt):
    def __init__(self, signum):
        super().__init__(signal.Signals(signum).name)
        self.signum = signum


def check_interrupt():
    # Signal handlers only record the request. Cleanup never raises an interrupt.
    if _received_signal is not None:
        raise Stopped(_received_signal)


def wait_child(process, timeout):
    deadline = time.monotonic() + timeout
    while True:
        check_interrupt()
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise subprocess.TimeoutExpired(process.args, timeout)
        try:
            return process.wait(timeout=min(0.1, remaining))
        except subprocess.TimeoutExpired:
            pass


def stop_child(process, sig):
    try:
        os.killpg(process.pid, sig)
    except ProcessLookupError:
        process.wait()
        return

    deadline = time.monotonic() + 3
    while time.monotonic() < deadline:
        process.poll()
        try:
            os.killpg(process.pid, 0)
        except ProcessLookupError:
            break
        time.sleep(0.05)
    else:
        try:
            os.killpg(process.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
    process.wait(timeout=5)


@contextmanager
def child(command, *, stop=signal.SIGTERM, **options):
    check_interrupt()
    process = subprocess.Popen(command, start_new_session=True, **options)
    try:
        yield process
    finally:
        stop_child(process, stop)


def free_port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def await_model(process, url, timeout):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        check_interrupt()
        if process.poll() is not None:
            raise RuntimeError(f"model server exited {process.returncode} before it became ready")
        try:
            with urlopen(f"{url}/health", timeout=1) as reply:
                if reply.status == 200 and process.poll() is None:
                    return
        except (URLError, TimeoutError):
            pass
        time.sleep(0.2)
    raise TimeoutError(f"model server was not ready after {timeout:g} seconds")


@contextmanager
def model_server(binary, gguf, work, *, extra=(), timeout=600):
    port = str(free_port())
    url = f"http://127.0.0.1:{port}"
    command = [binary, "-m", gguf, "--host", "127.0.0.1", "--port", port, *extra]
    with (work / "model.log").open("wb") as log, child(command, stdout=log, stderr=log) as process:
        try:
            await_model(process, url, timeout)
        except (OSError, RuntimeError) as error:
            log.flush()
            tail = (work / "model.log").read_bytes()[-4096:].decode(errors="replace")
            raise RuntimeError(f"{error}\n{tail}") from error
        yield f"{url}/v1", process


@contextmanager
def scripted_model(work):
    address = work / "model-port"
    env = dict(os.environ, PYTHONPATH=str(HERE.parent), PYTHONDONTWRITEBYTECODE="1")
    with child([sys.executable, "-m", "failure_memory.scripted_model", address], env=env) as process:
        deadline = time.monotonic() + 10
        while not address.is_file():
            check_interrupt()
            if process.poll() is not None or time.monotonic() >= deadline:
                raise RuntimeError("scripted model failed to start")
            time.sleep(0.05)
        yield f"http://127.0.0.1:{address.read_text().strip()}/v1", process


@contextmanager
def daemon_lock():
    with LOCK.open("a") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as error:
            raise RuntimeError(f"ChronoLog daemon lock is held: {LOCK}") from error
        running = subprocess.run(
            ["pgrep", "-af", "chrono-(visor|keeper|grapher|player) --config"],
            capture_output=True, text=True, timeout=5,
        )
        if running.returncode != 1:
            raise RuntimeError(f"daemon check exited {running.returncode}: {running.stdout}{running.stderr}")
        yield


def retire_run_children(tag):
    """Stop detached children if the agent or the between loader was interrupted."""
    marker = f"{CHILD_TAG}={tag}".encode()
    deadline = time.monotonic() + 5
    while True:
        found = False
        for entry in Path("/proc").iterdir():
            if not entry.name.isdecimal():
                continue
            try:
                fd = os.pidfd_open(int(entry.name))
            except ProcessLookupError:
                continue
            try:
                if marker in (entry / "environ").read_bytes().split(b"\0"):
                    found = True
                    signal.pidfd_send_signal(fd, signal.SIGKILL)
            except (ProcessLookupError, FileNotFoundError, PermissionError):
                continue
            finally:
                os.close(fd)
        if not found:
            return
        if time.monotonic() >= deadline:
            raise RuntimeError("detached demo processes did not exit")
        time.sleep(0.05)


def run_command(command, env, label, timeout):
    with child(command, stop=signal.SIGINT, env=env, stdin=subprocess.DEVNULL) as process:
        status = wait_child(process, timeout)
        for signum in INTERRUPTS:
            if status in (-signum, 128 + signum):
                raise Stopped(signum)
        if status:
            raise RuntimeError(f"{label} exited {status}")


def runner_command(args, python, url, arm, seed, chronicle, server, loader, log, out):
    """The command of one run. loader is the loader's command up to its last argument, the phase."""
    cli = getattr(args, "agent_cli", None)
    source = ["--cli-program", cli] if cli else ["--model-url", url]
    return [
        str(python), "-m", "failure_memory.run", "--arm", arm, *source,
        "--model", name_of_model(args), "--seed", str(seed), "--temperature", str(args.temperature),
        "--model-timeout", str(args.model_timeout), "--token-limit", str(args.token_limit),
        "--max-tokens", str(args.max_tokens), "--chronicle", chronicle,
        "--server-command", shlex.join(server), "--loader-log", str(log), "--out", str(out),
        "--between", shlex.join([*loader, "2"]), "--between-timeout", "600",
    ]


def run_trial(args, stack, trial, url, arm, seed, chronicle):
    trial.mkdir()
    log, out = trial / "loader.jsonl", trial / "run.jsonl"
    env = dict(stack.env, CHRONOLOG_HOME=str(trial / "state"), **{CHILD_TAG: chronicle})
    pythonpath = (str(HERE.parent), str(PROBES), env.get("PYTHONPATH", ""))
    env["PYTHONPATH"] = os.pathsep.join(filter(None, pythonpath))
    loader_command = [
        sys.executable, "-m", "failure_memory.loader", "--install", str(stack.install), "--work", str(stack.work),
        "--chronicle", chronicle, "--log", str(log), "--seed", str(seed), "--count", str(DEFAULT_COUNT), "--phase",
    ]
    server = [
        str(stack.install / "bin/chronolog-mcp"), "--transport", "stdio", "--client-conf", str(stack.client_conf),
        "--work-dir", str(stack.work), "--chronicle", "{chronicle}", "--identity", "{identity}",
    ]
    command = runner_command(args, stack.install / "venv/bin/python", url, arm, seed, chronicle, server,
                             loader_command, log, out)
    print(f"{arm}, seed {seed}, chronicle {chronicle}", flush=True)
    try:
        run_command([*loader_command, "1"], env, "first loader phase", 600)
        run_command(command, env, f"{arm}, seed {seed}", args.trial_timeout)
    finally:
        retire_run_children(chronicle)
    line, = out.read_text(encoding="utf-8").splitlines()
    return line


class DaemonsLeft(RuntimeError):
    pass


@contextmanager
def private_directory(prefix="chronolog-failure-memory-"):
    work = Path(tempfile.mkdtemp(prefix=prefix, dir="/tmp"))
    keep = False
    try:
        yield work
    except DaemonsLeft:
        keep = True
        raise
    finally:
        if not keep:
            shutil.rmtree(work)


@contextmanager
def deployment(install, work):
    if not hasattr(os, "pidfd_open") or not hasattr(signal, "pidfd_send_signal"):
        raise RuntimeError("use a Linux Python with pidfd support, such as /usr/bin/python3")
    sys.path.insert(0, str(PROBES))
    from mcp_probe import Stack, require, say

    class InterruptibleStack(Stack):
        def command(self, label, seconds, *args):
            started = time.monotonic()
            log = self.work / f"{label}.log"
            action = f"deploy_local.sh {' '.join(args)}"
            say(f"waiting up to {seconds:g}s for {action}; log {log}")
            with log.open("wb") as out:
                command = [self.deploy, "-w", self.work, *args]
                with child(command, stop=signal.SIGKILL, cwd=self.work, env=self.deploy_env,
                           stdin=subprocess.DEVNULL, stdout=out, stderr=subprocess.STDOUT) as process:
                    status = wait_child(process, seconds)
            elapsed = time.monotonic() - started
            say(f"{action} exited {status} after {elapsed:.2f}s")
            require(status == 0, f"{action} exited {status}; see {log}")
            return elapsed

    stack = InterruptibleStack(install, work, None)
    try:
        check_interrupt()
        stack.start("start")
        check_interrupt()
        yield stack
    finally:
        try:
            stack.clean()
        finally:
            remaining = stack.pids()
            if remaining:
                pids = ", ".join(map(str, sorted(remaining)))
                raise DaemonsLeft(f"Daemons still running with PIDs {pids}. Kept {work.parent}. "
                                  "The lock is free again. A later start will refuse while these daemons live.")


def is_scripted(args):
    return not (args.serve or args.model_url or getattr(args, "agent_cli", None))


def name_of_model(args):
    if args.model:
        return args.model
    if args.serve:
        return Path(args.serve).name
    return "Qwen4-35B-A3B" if args.model_url else "scripted"


def check_model(url, model, timeout, max_tokens):
    parts = urlsplit(url)
    if parts.scheme not in ("http", "https") or not parts.hostname:
        raise ValueError("use an HTTP or HTTPS model URL")
    path = parts.path.rstrip("/")
    if not path.endswith("/chat/completions"):
        path += "/chat/completions"
    endpoint = urlunsplit(parts._replace(path=path))
    request = {
        "model": model, "temperature": 0, "max_tokens": max_tokens,
        "messages": [{"role": "user", "content": "Call demo_ready with ready set to true."}],
        "tools": [{"type": "function", "function": {
            "name": "demo_ready", "description": "Confirm that a tool call works.",
            "parameters": {"type": "object", "properties": {"ready": {"type": "boolean"}}, "required": ["ready"]},
        }}],
    }
    command = [sys.executable, str(HERE / "transport.py"), endpoint]
    with tempfile.TemporaryFile() as payload, tempfile.TemporaryFile() as reply, tempfile.TemporaryFile() as errors:
        payload.write(json.dumps(request).encode())
        payload.seek(0)
        with child(command, stdin=payload, stdout=reply, stderr=errors) as process:
            status = wait_child(process, timeout)
        if status:
            errors.seek(0)
            raise RuntimeError(f"Model preflight failed: {errors.read().decode(errors='replace').strip()}")
        reply.seek(0)
        text = reply.read().decode(errors="replace")
    cut = False
    cut_message = f"Model preflight reply was cut off at --max-tokens={max_tokens}."
    try:
        choice = json.loads(text)["choices"][0]
        cut = choice.get("finish_reason") == "length"
        message = choice["message"]
        call, = message["tool_calls"]
        arguments = json.loads(call["function"]["arguments"])
        if (message["role"] == "assistant" and call["type"] == "function"
                and isinstance(call["id"], str) and call["id"]
                and call["function"]["name"] == "demo_ready" and isinstance(arguments, dict)
                and arguments.keys() == {"ready"} and arguments["ready"] is True):
            if cut:
                report_error(cut_message)
            return
    except (AttributeError, KeyError, IndexError, TypeError, ValueError):
        pass
    reason = cut_message if cut else "Model preflight did not return the requested tool call."
    raise RuntimeError(f"{reason} Model answer: {text}")


@contextmanager
def started_model(args, work, keep):
    """Yield the URL of the model that the options name. A real model has answered with a tool call by then.

    Save the log of a model server in keep after it stopped, also when it failed to start. A log that cannot be saved
    does not hide the error that ended the runs.
    """
    if getattr(args, "agent_cli", None):
        yield None
        return
    if args.serve:
        model = model_server(args.llama_server, args.serve, work, extra=args.llama_args, timeout=args.load_timeout)
    elif args.model_url:
        model = nullcontext((args.model_url, None))
    else:
        model = scripted_model(work)
    log = work / "model.log"
    try:
        with model as (url, _):
            if not is_scripted(args):
                check_model(url, name_of_model(args), args.model_timeout, args.max_tokens)
            yield url
    finally:
        prior_error = sys.exc_info()[1]
        try:
            if keep and log.is_file():
                shutil.copyfile(log, keep / log.name)
        except OSError:
            if prior_error is None:
                raise


def save_trial(trial, keep):
    artifacts = sorted(trial.glob("run*.json")) + sorted(trial.glob("run*.jsonl"))
    if artifacts:
        destination = keep / trial.name
        destination.mkdir()
        for artifact in artifacts:
            shutil.copyfile(artifact, destination / artifact.name)


def transcript_details(trial, row):
    details = {}
    for label, agent in row["agents"].items():
        if agent["end_reason"] == "jobs_completed" or not agent.get("transcript"):
            continue
        with suppress(OSError, ValueError):
            text = json.loads((trial / agent["transcript"]).read_text(encoding="utf-8")).get("error")
            if isinstance(text, str) and text:
                details[label] = text[:300]
    return details


def finished_line(trial):
    with suppress(OSError, ValueError):
        text = (trial / "run.jsonl").read_text(encoding="utf-8")
        if text.endswith("\n"):
            line, = text.splitlines()
            json.loads(line)
            return line
    return None


def finished_runs(args, work, keep, lines, details, run):
    """Make the planned runs one after the other and yield each one when it is finished.

    run(trial, arm, seed, chronicle) returns the line of a run. The lines stay in the caller's list when a later run
    fails or is interrupted.
    """
    for index, (arm, seed, chronicle) in enumerate(run_plan(args.runs, args.seed), start=1):
        check_interrupt()
        trial = work / f"trial-{index}"
        line = None
        try:
            line = run(trial, arm, seed, chronicle)
        finally:
            # A runner can exit by signal after it wrote its complete line.
            line = line or finished_line(trial)
            if line:
                row = json.loads(line)
                lines.append(line)
                details[arm, seed] = transcript_details(trial, row)
            if keep:
                save_trial(trial, keep)
        if row["end_reason"] == "between_error":
            error = (row.get("between") or {}).get("error") or "unknown reason"
            raise RuntimeError(f"loader between A and B/C failed: {error}")
        yield trial, row, chronicle


def print_result(text):
    """Print the result of the finished runs. A lost output does not hide the error that ended the runs."""
    prior_error = sys.exc_info()[1]
    try:
        print(text, flush=True)
    except (OSError, ValueError):
        if prior_error is None:
            raise


def run_demo(args):
    install = Path(os.environ["WORK_DIR"]).resolve()
    for needed in ("bin/chronolog-mcp", "venv/bin/python"):
        if not os.access(install / needed, os.X_OK):
            raise RuntimeError(f"{install / needed} is missing or not executable. Install with --with-mcp.")

    lines, details = [], {}
    seeds = range(args.seed, args.seed + args.runs)
    try:
        with daemon_lock(), private_directory() as work:
            print(f"Private deployment in {work}", flush=True)
            keep = None
            if args.keep:
                args.keep.mkdir(parents=True, exist_ok=True)
                keep = args.keep / work.name
                keep.mkdir()
                print(f"Saving trial outputs in {keep}", flush=True)
            with started_model(args, work, keep) as url, deployment(install, work / "deployment") as stack:
                for _ in finished_runs(args, work, keep, lines, details,
                                       lambda trial, *run: run_trial(args, stack, trial, url, *run)):
                    pass
        check_interrupt()
    finally:
        if lines:
            print_result(format_table(lines, seeds=seeds, model=name_of_model(args), temperature=args.temperature,
                                      scripted=is_scripted(args), details=details))
    check_interrupt()
    pairs, _, _ = compare_runs([json.loads(line) for line in lines], seeds)
    return int(not pairs)


def positive_seconds(value):
    seconds = float(value)
    if seconds <= 0 or not math.isfinite(seconds):
        raise argparse.ArgumentTypeError("use a positive, finite number of seconds")
    return seconds


def report_error(message):
    with suppress(OSError, ValueError):
        print(message, file=sys.stderr, flush=True)


def add_run_options(parser):
    """Add the options of the model and of the runs. distributed.py takes them from here too."""
    parser.add_argument("--runs", type=int, default=5, help="number of runs per arm")
    parser.add_argument("--seed", type=int, default=DEFAULT_SEED)
    parser.add_argument("--temperature", type=float, default=0.6)
    parser.add_argument("--model")
    parser.add_argument("--token-limit", type=int, default=400000)
    parser.add_argument("--max-tokens", type=int, default=4096)
    parser.add_argument("--model-timeout", type=positive_seconds, default=300)
    parser.add_argument("--trial-timeout", type=positive_seconds, default=3600)
    parser.add_argument("--load-timeout", type=positive_seconds, default=600)
    model = parser.add_mutually_exclusive_group()
    model.add_argument("--serve", type=Path, metavar="GGUF")
    model.add_argument("--model-url")
    parser.add_argument("--llama-server", default=os.environ.get("LLAMA_SERVER", "llama-server"))
    parser.add_argument("--llama-args", type=shlex.split, default=[], help="additional llama-server arguments")
    return model


def check_run_options(parser, args):
    if any(flag.partition("=")[0] in ("--host", "--port") for flag in args.llama_args):
        parser.error("--llama-args cannot set the listen address or port")
    if min(args.runs, args.token_limit, args.max_tokens) <= 0:
        parser.error("--runs, --token-limit and --max-tokens must be positive")
    if not math.isfinite(args.temperature) or args.temperature < 0:
        parser.error("--temperature must be finite and non-negative")


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    model = add_run_options(parser)
    model.add_argument("--agent-cli", choices=("claude", "codex"), default=argparse.SUPPRESS)
    parser.add_argument("--keep", type=Path, metavar="DIR",
                        help="save run lines, transcripts and the model server's log in DIR")
    args = parser.parse_args(argv)
    check_run_options(parser, args)
    if getattr(args, "agent_cli", None) and not args.model:
        parser.error("--model is required with --agent-cli")
    if not os.environ.get("WORK_DIR"):
        parser.error("set WORK_DIR to a ChronoLog installation made with --with-mcp")
    try:
        with signal_handlers():
            return run_demo(args)
    except KeyboardInterrupt as error:
        report_error(f"Demo interrupted by {error or 'SIGINT'}.")
        return 128 + (error.signum if isinstance(error, Stopped) else signal.SIGINT)
    except (OSError, ValueError, AssertionError, RuntimeError, subprocess.SubprocessError) as error:
        report_error(f"Demo failed: {error}")
        return 1
    finally:
        for stream in (sys.stdout, sys.stderr):
            try:
                stream.flush()
            except (OSError, ValueError):
                with suppress(OSError, ValueError):
                    stream.close()


if __name__ == "__main__":
    sys.exit(main())
