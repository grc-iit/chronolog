#!/usr/bin/python3
"""Let three agents find the melting point of a copper model together, with ChronoLog as their shared memory.

Run this file with WORK_DIR set to a ChronoLog installation made with --with-mcp.
"""

import argparse
from contextlib import ExitStack, contextmanager, suppress
import json
import os
from pathlib import Path
import shlex
import shutil
import signal
import socket
import subprocess
import sys
import time
from uuid import uuid4

HERE = Path(__file__).resolve().parent
if __package__ in (None, ""):
    sys.dont_write_bytecode = True
    sys.path.insert(0, str(HERE.parent))

from failure_memory.demo import (
    CHILD_TAG, PROBES, Stopped, check_interrupt, check_model, child, daemon_lock, deployment, free_port,
    private_directory, retire_run_children, signal_handlers, wait_child,
)
from melting_point import clio
from melting_point.check import format_claim_error, lost_samples, measures, read_records, report
from melting_point.prompts import AGENT_CLAIM_PROMPT, AGENT_PROMPT, AGENTS, AUDIT_PROMPT
from melting_point.recorder import ANSWER_SECONDS, CLAIM_ANSWER_SECONDS, CLOSE_SECONDS
from melting_point.reference import load_reference
from melting_point.scripted import ScriptedSessions
from melting_point.simulation import energy_trend, find_lammps, outcome


BUDGET = 4
INTERRUPTED = "agent-b"
SAMPLES_BEFORE_INTERRUPTION = 3
AUDIT_SECONDS = 900
START_SECONDS = 60
STOP_SECONDS = ANSWER_SECONDS + CLAIM_ANSWER_SECONDS + CLOSE_SECONDS + 10
POLL_SECONDS = 1


@contextmanager
def server(name, command, address, env, log):
    """Run a server and wait until it accepts connections."""
    with log.open("ab") as out, child(command, env=env, stdin=subprocess.DEVNULL, stdout=out,
                                      stderr=subprocess.STDOUT) as process:
        deadline = time.monotonic() + START_SECONDS
        while True:
            check_interrupt()
            if process.poll() is not None:
                raise RuntimeError(f"{name} ended with status {process.returncode} when it started; see {log}:\n"
                                   + log.read_text(errors="replace")[-2000:])
            with suppress(OSError), socket.create_connection(address, 1):
                break
            if time.monotonic() >= deadline:
                raise RuntimeError(f"{name} did not listen on port {address[1]} in {START_SECONDS} s; see {log}")
            time.sleep(0.05)
        yield process


def stop(process):
    """End a server and give it time to write what it still has."""
    if process.poll() is None:
        process.terminate()
        wait_child(process, STOP_SECONDS)


class Host:
    """How the programs that use ChronoLog start when it runs on this host. distributed.py has the other way."""

    def __init__(self, stack):
        self.stack = stack
        self.env = stack.env
        self.python = stack.install / "venv/bin/python"  # for the programs that always run on this host

    def recorder(self, chronicle):
        library = str(self.stack.install / "lib")
        return ["env", f"PYTHONPATH={library}{os.pathsep}{HERE.parent}", f"LD_LIBRARY_PATH={library}",
                str(self.python), "-m", "melting_point.recorder", "--client-conf", str(self.stack.client_conf),
                "--chronicle", chronicle]

    def _memory(self, state, chronicle, *options):
        env = dict(self.env, CHRONOLOG_HOME=str(state))
        # Only --identity may let a server write; the auditor and the reader have none.
        env.pop("CHRONOLOG_MCP_IDENTITY", None)
        return ([self.stack.install / "bin/chronolog-mcp", *options, "--client-conf", self.stack.client_conf,
                 "--work-dir", self.stack.work, "--chronicle", chronicle], env)

    def memory(self, agent, chronicle, port, work):
        """The command and environment of an HTTP server, and the address where this host reaches it."""
        command, env = self._memory(work / "state" / agent, chronicle, "--transport", "http", "--host", "127.0.0.1",
                                    "--port", str(port))
        return command, env, "127.0.0.1"

    def reader(self, chronicle, work):
        return self._memory(work / "state/reader", chronicle, "--transport", "stdio")


class _Servers:
    """The servers of one campaign: a runner and a ChronoLog MCP server per agent."""

    def __init__(self, exits, stack, lammps, work):
        self.exits = exits
        self.stack = stack
        self.lammps = lammps
        self.work = work

    def _start(self, name, command, address, env, log):
        process = self.exits.enter_context(server(name, command, address, env, self.work / log))
        return process, f"http://{address[0]}:{address[1]}/mcp"

    def runner(self, agent, chronicle, seed, *, claims=False):
        port = free_port()
        command = [self.stack.python, "-m", "melting_point.runner", "--agent", agent, "--budget", str(BUDGET),
                   "--seed", str(seed), "--port", str(port), "--lammps-python", self.lammps,
                   "--directory", self.work / agent, "--recorder-command", shlex.join(self.stack.recorder(chronicle)),
                   *(["--claims"] if claims else [])]
        env = dict(self.stack.env, PYTHONPATH=str(HERE.parent), PYTHONDONTWRITEBYTECODE="1")
        return self._start(f"the runner of {agent}", command, ("127.0.0.1", port), env, f"{agent}-runner.log")

    def memory(self, agent, chronicle, *, identity=True):
        port = free_port()
        command, env, host = self.stack.memory(agent, chronicle, port, self.work)
        return self._start(f"chronolog-mcp of {agent}", [*command, *(["--identity", agent] if identity else [])],
                           (host, port), env, f"{agent}-mcp.log")


def _lines(path):
    """The complete JSON lines of a file that may still be growing."""
    try:
        text = path.read_text(encoding="utf-8")
    except FileNotFoundError:
        return []
    return [json.loads(line) for line in text.splitlines(keepends=True) if line.endswith("\n")]


def _in_its_first_run(work):
    """Whether the agent that gets interrupted is in the middle of its first run."""
    try:
        active = json.loads((work / INTERRUPTED / "active.json").read_text(encoding="utf-8"))
    except FileNotFoundError:
        return False
    # Finished runs are looked up last: the first one can end in between, and then it is one of them.
    return active["samples"] >= SAMPLES_BEFORE_INTERRUPTION and not _lines(work / INTERRUPTED / "runs.jsonl")


def run_campaign(sessions, stack, lammps, work, *, arm, seed, interrupt, audit, timeout=2400):
    """Run the three agents, and the auditor after them, and return everything the checks need."""
    # Separate agents must not find each other, so no name can be guessed from another one.
    names = [f"melting-{uuid4().hex[:12]}" for _ in AGENTS]
    shares = arm in ("shared", "claims", "agent-claims")
    chronicles = {agent: names[0] if shares else name for agent, name in zip(AGENTS, names)}
    campaign = {"arm": arm, "seed": seed, "chronicles": chronicles, "records": [], "runs": [], "calls": [],
                "answers": {}, "sessions": [], "interrupted": None, "technical": [], "unfinished": []}
    owners, current, runners, memories, shown = {}, {}, {}, {}, set()
    agent_prompt = AGENT_CLAIM_PROMPT if arm == "agent-claims" else AGENT_PROMPT

    def start(agent, servers, prompt):
        session = sessions.start(agent, servers, prompt)
        owners[session] = agent
        return session

    def wait(names, seconds, watch=lambda running: None):
        """Wait for sessions; names can change meanwhile. False when the time was not enough for all of them."""
        deadline = time.monotonic() + seconds
        while running := [session for session in names() if sessions.running(session)]:
            check_interrupt()
            if time.monotonic() >= deadline:
                for session in running:
                    sessions.end(session)
                    campaign["unfinished"].append(f"{session} did not finish in {seconds:g} s")
                return False
            watch(running)
            time.sleep(POLL_SECONDS)
        return True

    def watch(running):
        for agent in AGENTS:
            for run in _lines(work / agent / "runs.jsonl"):
                if run["run"] not in shown:
                    shown.add(run["run"])
                    print(f"  {run['run']}: {run['temperature_k']:g} K, {run['state']}", flush=True)
        session = current[INTERRUPTED]
        if interrupt and campaign["interrupted"] is None and session in running and _in_its_first_run(work):
            sessions.end(session)
            campaign["interrupted"] = {"agent": INTERRUPTED, "session": session, "at_ns": time.time_ns()}
            print(f"  {INTERRUPTED}: session ended during its first run; a new one goes on", flush=True)
            stop(memories[INTERRUPTED][0])
            memories[INTERRUPTED] = servers.memory(INTERRUPTED, chronicles[INTERRUPTED])
            current[INTERRUPTED] = start(INTERRUPTED, {"chronolog": memories[INTERRUPTED][1],
                                                       "lammps": runners[INTERRUPTED][1]}, agent_prompt)

    with ExitStack() as exits:
        servers = _Servers(exits, stack, lammps, work)
        for number, agent in enumerate(AGENTS):
            # The seed of a run is this number plus the run's number. Both arms of a comparison get the same.
            runners[agent] = servers.runner(agent, chronicles[agent], 1000 * seed + 100 * number,
                                            claims=(arm == "claims"))
            memories[agent] = servers.memory(agent, chronicles[agent])
        for agent in AGENTS:
            current[agent] = start(agent, {"chronolog": memories[agent][1], "lammps": runners[agent][1]}, agent_prompt)
        in_time = wait(current.values, timeout, watch)
        for process, _ in (*runners.values(), *memories.values()):
            stop(process)
        watch([])
        if audit and in_time:
            memory, url = servers.memory("auditor", chronicles[AGENTS[0]], identity=False)
            session = start("auditor", {"chronolog": url}, AUDIT_PROMPT)
            wait(lambda: [session], AUDIT_SECONDS)
            stop(memory)
    campaign["runs"] = sorted((run for agent in AGENTS for run in _lines(work / agent / "runs.jsonl")),
                              key=lambda run: run["started_at_ns"])
    # The agents are not to blame for what ChronoLog did not store.
    campaign["technical"] += [f"{refused['run']} was not started: {refused['error']}"
                              for agent in AGENTS for refused in _lines(work / agent / "refused.jsonl")]
    claim_err = [entry for agent in AGENTS for entry in _lines(work / agent / "claim_errors.jsonl")]
    if claim_err or arm == "claims":
        campaign["claim_errors"] = claim_err
    campaign["technical"] += [format_claim_error(entry) for entry in claim_err]
    campaign["technical"] += [f"ChronoLog did not store the {record['kind']} of {run['run']}: {record['error']}"
                              for run in campaign["runs"] for record in run["records"] if "error" in record]
    campaign["records"] = stored_records(stack, list(dict.fromkeys(chronicles.values())), work)
    campaign["technical"] += lost_samples(campaign)
    for session, agent in owners.items():
        campaign["calls"] += sessions.calls(session)
        campaign["answers"][session] = sessions.answer(session)
        campaign["sessions"].append({"session": session, "agent": agent, "tokens": sessions.tokens(session)})
        campaign["technical"] += sessions.technical(session)
    return campaign


def stored_records(stack, chronicles, work):
    """Every record of the campaign, read back through an MCP server of its own."""
    sys.path.insert(0, str(PROBES))
    from mcp_probe import Mcp

    class Reader(Mcp):
        def call(self, tool, **arguments):
            check_interrupt()
            return super().call(tool, **arguments)

    records = []
    for chronicle in chronicles:
        reader = Reader(*stack.reader(chronicle, work), work, f"reader-{chronicle}", 60)
        try:
            reader.initialize()
            records += read_records(reader, chronicle)
        finally:
            reader.close()
    return records


def make_sessions(args, stack, directory, reference, *, agent_claims=False):
    if args.agent == "clio":
        return clio.ClioSessions(args.clio_python, args.clio_home, directory, model_url=args.model_url,
                                 model=args.model, context_window=args.context_window, tag=stack.env[CHILD_TAG],
                                 thinking=args.thinking, agent_claims=agent_claims)
    return ScriptedSessions(stack.python, directory, reference["threshold"], stack.env, agent_claims=agent_claims)


def required_programs(install):
    for needed in ("bin/chronolog-mcp", "venv/bin/python"):
        if not os.access(install / needed, os.X_OK):
            raise RuntimeError(f"{install / needed} is missing or not executable. Install ChronoLog with --with-mcp.")


@contextmanager
def on_this_host(args):
    """A private deployment on this host, and a directory for the campaigns."""
    install = Path(os.environ["WORK_DIR"]).resolve()
    required_programs(install)
    with daemon_lock(), private_directory("chronolog-melting-point-") as work:
        print(f"Private deployment in {work}", flush=True)
        with deployment(install, work / "instance") as stack:
            try:
                yield Host(stack), work
            finally:
                # Leaving the deployment deletes the logs of its servers.
                logs = work / "instance" / "monitor"
                if args.keep and logs.is_dir():
                    shutil.copytree(logs, args.keep / work.name / "monitor")


def run_campaigns(args, plan, reference, place):
    """Run every campaign of a plan in one private deployment. Each is saved as soon as it is finished."""
    find_lammps(args.lammps_python)
    if args.keep:
        args.keep.mkdir(parents=True, exist_ok=True)
        if not os.access(args.keep, os.W_OK):
            raise RuntimeError(f"{args.keep} cannot be written")
    if args.agent == "clio":
        if not os.access(args.clio_python, os.X_OK):
            raise RuntimeError(f"{args.clio_python} is missing. Install CLIO, or name its Python with --clio-python.")
        check_model(args.model_url, args.model, 300, 2000)
    campaigns = []
    with place(args) as (stack, work):
        for number, settings in enumerate(plan, 1):
            name = f"{number:02}-{settings['arm']}-seed-{settings['seed']}"
            print(f"Campaign {number} of {len(plan)}: {settings['arm']}, seed {settings['seed']}", flush=True)
            directory = work / name
            directory.mkdir()
            # Every program of the campaign inherits this tag, so none can stay behind.
            stack.env[CHILD_TAG] = uuid4().hex
            sessions = None
            try:
                claiming = {"agent_claims": True} if settings["arm"] == "agent-claims" else {}
                sessions = make_sessions(args, stack, directory, reference, **claiming)
                campaign = run_campaign(sessions, stack, args.lammps_python, directory, **settings)
                (directory / "campaign.json").write_text(json.dumps(campaign), encoding="utf-8")
                campaigns.append(campaign)
            finally:
                try:
                    if sessions:
                        sessions.close()
                finally:
                    retire_run_children(stack.env[CHILD_TAG])
                    if args.keep:
                        target = args.keep / work.name / name
                        shutil.copytree(directory, target, ignore=shutil.ignore_patterns("state"))
                        print(f"Saved in {target}", flush=True)
    return campaigns


def print_campaign(campaign, reference):
    """Show the runs and the checks. Returns whether the campaign counts and every check holds."""
    print("\nrun          temperature  state      energy trend  shows")
    for run in campaign["runs"]:
        trend = energy_trend(run["samples"])
        shown = "" if trend is None else f"{trend:+.4f}"
        print(f"{run['run']:<12} {run['temperature_k']:>9g} K  {run['state']:<10} {shown:>12}  "
              f"{outcome(trend, reference['threshold'])}")
    print(f"\nThe reference runs put the melting point between {reference['low_k']} and {reference['high_k']} K.")
    for name, value in measures(campaign, reference).items():
        print(f"{name.replace('_', ' ')}: {value}")
    print()
    return report(campaign, reference)


def options(description):
    parser = argparse.ArgumentParser(description=description)
    parser.add_argument("--agent", choices=("scripted", "clio"), default="scripted",
                        help="fixed rules (default), or a model that CLIO runs")
    parser.add_argument("--lammps-python", type=Path, default=os.environ.get("LAMMPS_PYTHON"),
                        help="Python of the environment that has LAMMPS (default: $LAMMPS_PYTHON)")
    parser.add_argument("--seed", type=int, default=1)
    parser.add_argument("--keep", type=Path, metavar="DIR", help="save each finished campaign and its logs in DIR")
    parser.add_argument("--model-url", metavar="URL", help="base URL of an OpenAI-compatible server, for --agent clio")
    parser.add_argument("--model", help="the model's name on that server")
    parser.add_argument("--context-window", type=int, default=131072, help="tokens (default: %(default)s)")
    parser.add_argument("--thinking", metavar="LEVEL",
                        help="how much the model thinks, such as low or high (default: the model's own)")
    parser.add_argument("--clio-python", type=Path, default=clio.PYTHON, help="CLIO's own Python")
    parser.add_argument("--clio-home", type=Path, default=clio.HOME,
                        help="CLIO's data for the demo, about 3 GB, kept between runs (default: %(default)s)")
    return parser


def execute(args, plan, finish, place=on_this_host):
    """Run a plan and pass the campaigns to finish, which returns the exit code."""
    try:
        with signal_handlers():
            reference = load_reference()
            code = finish(run_campaigns(args, plan, reference, place), reference)
            check_interrupt()
            return code
    except KeyboardInterrupt as error:
        print(f"Demo interrupted by {error or 'SIGINT'}.", file=sys.stderr)
        return 128 + (error.signum if isinstance(error, Stopped) else signal.SIGINT)
    except (OSError, ValueError, AssertionError, RuntimeError, subprocess.SubprocessError) as error:
        print(f"Demo failed: {error}", file=sys.stderr)
        return 1


def check_options(parser, args):
    if not args.lammps_python:
        parser.error("--lammps-python or LAMMPS_PYTHON must name the Python that has LAMMPS")
    if args.agent == "clio" and not (args.model_url and args.model):
        parser.error("--agent clio needs --model-url and --model")
    if args.agent != "clio" and (args.model_url or args.model):
        parser.error("--model-url and --model need --agent clio")


def check_work_dir(parser):
    if not os.environ.get("WORK_DIR"):
        parser.error("set WORK_DIR to a ChronoLog installation made with --with-mcp")


def run(args, place=on_this_host):
    """Run one campaign with every part of the demo, show it, and return the exit code."""
    arm = ("claims" if getattr(args, "claims", False)
           else "agent-claims" if getattr(args, "agent_claims", False) else "shared")
    plan = [{"arm": arm, "seed": args.seed, "interrupt": True, "audit": True}]
    return execute(args, plan, lambda campaigns, reference: 0 if all(
        [print_campaign(campaign, reference) for campaign in campaigns]) else 1, place)


def main(argv=None):
    parser = options(__doc__)
    claiming = parser.add_mutually_exclusive_group()
    claiming.add_argument("--claims", action="store_true",
                          help="the runner claims each 5 K temperature step before it starts a run")
    claiming.add_argument("--agent-claims", action="store_true",
                          help="the agents claim each 5 K temperature step with the task tools, the runner does not")
    args = parser.parse_args(argv)
    check_options(parser, args)
    check_work_dir(parser)
    return run(args)


if __name__ == "__main__":
    sys.exit(main())
