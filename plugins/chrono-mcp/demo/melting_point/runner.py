"""Let one agent start LAMMPS runs through four MCP tools, and write every run to ChronoLog.

The driver starts one runner per agent. A run belongs to its runner, so it goes on when the agent's session ends.
"""

import argparse
import inspect
import json
import os
from pathlib import Path
import shlex
import signal
import sys
import threading
import time

from melting_point.recorder import RecordError, Recorder
from melting_point.simulation import SAMPLE_PS, Settings, Simulation, find_lammps


TEMPERATURE_K = (1000, 1700)
TIMESTEP_FS = (1, 20)
LONGEST_PS = 200
TASK_TYPE = "melt"
TEMPERATURE_STEP_K = 5
CLAIM_SECONDS = 1800
MAX_CLAIM_NUMBER = (1 << 64) - 1
PUBLIC = ("run", "story", "start_event", "temperature_k", "timestep_fs", "length_ps", "state", "simulated_ps", "error")


def _refusal_message(answer, task, claim, minutes_left, reason, *, recorder_gone=False):
    """At most four short sentences telling an agent why a task claim refused its run."""
    holder = claim.get("holder") or ""
    note = claim.get("note") or ""
    number = claim.get("number")
    result = claim.get("result") or {}
    where = result.get("story") or ""
    detail = f" ({note})" if note else ""
    from_record = note == "from an earlier record"
    if answer == "held":
        who = holder or "another agent"
        time_line = (f"About {minutes_left:g} minutes remain on claim {number}." if minutes_left > 0
                     else f"Claim {number} is still active.")
        return (f"The run was not started because {task} is held by {who}{detail}. "
                f"{time_line} Choose another temperature or check the shared records later.")
    if answer == "already_yours":
        time_line = (f"About {minutes_left:g} minutes remain on claim {number}." if minutes_left > 0
                     else f"Claim {number} is still active.")
        return (f"The run was not started because you already hold {task}{detail}. "
                f"{time_line} Check list_my_runs or choose another temperature.")
    if answer == "done":
        by = f" by {holder}" if holder and not from_record else ""
        result_line = f"Its result is in {where}." if where else f"Claim {number} recorded the result."
        next_line = (f"Read that result, or pass after={number} to run it again." if number
                     else "Read the shared records or choose another temperature.")
        return f"The run was not started because {task} is already done{by}{detail}. {result_line} {next_line}"
    if answer == "failed_before":
        by = f" for {holder}" if holder and not from_record else ""
        result_line = f"Its failure is in {where}." if where else f"Claim {number} recorded the failure."
        next_line = (f"Read that failure, or pass after={number} to try again." if number
                     else "Read the shared records or choose another temperature.")
        return f"The run was not started because {task} failed before{by}{detail}. {result_line} {next_line}"
    if answer == "unknown":
        why = (reason or "no answer from ChronoLog").rstrip(".")
        next_line = ("The recorder is gone, so this agent can start no more runs." if recorder_gone
                     else "Do not start duplicate work; try again later.")
        return (f"The run was not started because the task claim for {task} could not be checked. "
                f"Reason: {why}. {next_line}")
    why = (reason or answer).rstrip(".")
    return (f"The run was not started because the task claim for {task} was refused. "
            f"Reason: {why}. Choose another temperature or check the arguments.")


class Runs:
    """One agent's runs: at most budget of them, one at a time."""

    def __init__(self, agent, budget, seed, lammps, recorder, directory, *, simulate=Simulation, claims=False):
        self.agent = agent
        self.budget = budget
        self.seed = seed
        self.lammps = lammps
        self.recorder = recorder
        self.directory = Path(directory)
        self.claims = claims
        self._simulate = simulate
        self._runs = {}
        self._active = None
        self._number = 0
        self._closed = False
        self._lock = threading.RLock()

    def submit_run(self, temperature_k, timestep_fs=2, length_ps=100, after=0):
        reason = self._outside(temperature_k, timestep_fs, length_ps)
        if reason:
            return {"refused": reason}
        if self.claims and (isinstance(after, bool) or not isinstance(after, int) or not 0 <= after <= MAX_CLAIM_NUMBER):
            return {"refused": "after must be a non-negative 64-bit claim number"}
        with self._lock:
            if self._closed:
                return {"refused": "the runner is ending"}
            if self._active:
                return {"refused": f"{self._active.fields['run']} is still running; wait for it or stop it"}
            if len(self._runs) >= self.budget:
                return {"refused": f"your budget of {self.budget} runs is used up"}
            next_number = self._number + 1
            run_name = f"{self.agent}-{next_number}"
            task, claim_number = None, None
            if self.claims:
                claimed = self.recorder.start_task(
                    TASK_TYPE, {"temperature_k": temperature_k}, {"temperature_k": TEMPERATURE_STEP_K},
                    self.agent, CLAIM_SECONDS, note=run_name, after=after)
                if claimed.get("answer") != "start":
                    answer = claimed.get("answer", "unknown")
                    if answer in ("unknown", "refused"):
                        self.record_claim_error(run_name, temperature_k, "start", answer, claimed.get("reason", ""))
                    recorder_gone = bool(claimed.get("recorder_gone") or getattr(self.recorder, "broken", False))
                    return self._claim_refusal(claimed, temperature_k, recorder_gone=recorder_gone)
                task = claimed["task"]
                claim_number = claimed["claim"]["number"]
            # A start record that was refused may still be stored, so its number is not used again.
            self._number = next_number
            run = _Run(self, run_name, Settings(temperature_k, timestep_fs, length_ps, self.seed + self._number),
                       task=task, claim_number=claim_number, after=after if self.claims else 0)
            try:
                run.record_start()
            except RecordError as error:
                if claim_number is not None:
                    released = self.recorder.release_task(task, claim_number)
                    if "error" in released or released.get("status") != 0:
                        ans = "error" if "error" in released else f"status {released.get('status')}"
                        why = released.get("error") or released.get("reason") or f"status {released.get('status')}"
                        self.record_claim_error(run.fields["run"], temperature_k, "release", ans, why)
                self._save("refused.jsonl", {"run": run.fields["run"], "error": str(error)})
                return {"refused": f"the run was not started: {error}"}
            self._runs[run.fields["run"]] = self._active = run
            try:
                run.thread.start()
            except RuntimeError as error:
                run.finish("failed", "start_error", str(error))
            return run.public()

    @staticmethod
    def _claim_refusal(claimed, temperature_k, *, recorder_gone=False):
        answer = claimed.get("answer", "unknown")
        claim = claimed.get("claim") or {}
        now = claimed.get("now") or 0
        until = claim.get("until") or 0
        minutes_left = (round(max(0, until - now) / 60e9, 1)
                        if answer in ("held", "already_yours") and until > now else 0.0)
        task = claimed.get("task") or f"{TASK_TYPE}/temperature_k={temperature_k:g}"
        holder = (None if answer in ("done", "failed_before") and claim.get("note") == "from an earlier record"
                  else claim.get("holder"))
        return {
            "refused": _refusal_message(answer, task, claim, minutes_left, claimed.get("reason", ""),
                                        recorder_gone=recorder_gone),
            "reason": answer,
            "task": claimed.get("task"),
            "number": claim.get("number"),
            "holder": holder,
            "minutes_left": minutes_left,
            "note": claim.get("note"),
            "result": claim.get("result"),
        }

    @staticmethod
    def _outside(temperature_k, timestep_fs, length_ps):
        if not TEMPERATURE_K[0] <= temperature_k <= TEMPERATURE_K[1]:
            return "temperature_k must be {} to {} K".format(*TEMPERATURE_K)
        if not TIMESTEP_FS[0] <= timestep_fs <= TIMESTEP_FS[1]:
            return "timestep_fs must be {} to {} fs".format(*TIMESTEP_FS)
        if not SAMPLE_PS <= length_ps <= LONGEST_PS:
            return f"length_ps must be at least {SAMPLE_PS:g} and at most {LONGEST_PS} ps"
        return None

    def run_status(self, run):
        with self._lock:
            return self._runs[run].public() if run in self._runs else self._unknown(run)

    def stop_run(self, run):
        with self._lock:
            known = self._runs.get(run)
        if known is None:
            return self._unknown(run)
        known.stop()
        known.join()
        return known.public()

    @staticmethod
    def _unknown(run):
        return {"refused": f"{run} is not one of your runs"}

    def list_my_runs(self):
        with self._lock:
            return {"runs": [run.public() for run in self._runs.values()], "left": self.budget - len(self._runs)}

    def close(self):
        """Stop the active run and wait until its end is written."""
        with self._lock:
            self._closed = True
            runs = list(self._runs.values())
        for run in runs:
            run.stop()
            run.join()

    def show_active(self, run, samples):
        """Tell the driver, which may end an agent's session during a run."""
        new = self.directory / "active.json.new"
        new.write_text(json.dumps({"run": run, "samples": samples}), encoding="utf-8")
        new.replace(self.directory / "active.json")

    def finished(self, run, **fields):
        """Save a run and let the agent start the next one. It is shown as running until then."""
        with self._lock:
            run.fields.update(fields)
            (self.directory / "active.json").unlink(missing_ok=True)
            self._save("runs.jsonl", run.fields)
            self._active = None

    def record_claim_error(self, run_name, temperature_k, asked, answer, reason):
        with self._lock:
            self._save("claim_errors.jsonl", {
                "run": run_name, "temperature_k": temperature_k, "asked": asked, "answer": answer, "reason": reason})

    def _save(self, name, entry):
        with (self.directory / name).open("a", encoding="utf-8") as out:
            out.write(json.dumps(entry) + "\n")


class _Run:
    """One run, read and recorded by a thread of its own."""

    def __init__(self, runs, name, settings, *, task=None, claim_number=None, after=0):
        self.runs = runs
        self.settings = settings
        self.task = task
        self.claim_number = claim_number
        self.fields = {
            "run": name, "story": f"run-{name}", "start_event": None, "temperature_k": settings.temperature_k,
            "timestep_fs": settings.timestep_fs, "length_ps": settings.length_ps, "state": "running",
            "simulated_ps": 0, "error": "", "agent": runs.agent, "seed": settings.seed, "threads": settings.threads,
            "started_at_ns": time.time_ns(), "ended_at_ns": None, "samples": [], "records": [],
        }
        if claim_number is not None:
            self.fields["task"] = task
            self.fields["claim_number"] = claim_number
            if after:
                self.fields["after"] = after
        self.thread = threading.Thread(target=self._follow, name=name)
        self._simulation = None
        self._stopping = False
        self._lock = threading.Lock()

    def public(self):
        return {name: self.fields[name] for name in PUBLIC}

    def _append(self, kind, content, attributes, **options):
        record = {"kind": kind, "content": content, "attributes": {"run": self.fields["run"], **attributes}}
        self.fields["records"].append(record)
        try:
            record["event"] = self.runs.recorder.append(
                self.fields["story"], kind, content, record["attributes"], **options)
        except RecordError as error:
            record["error"] = str(error)
            raise
        return record["event"]

    def record_start(self):
        settings = self.settings
        content = {"temperature_k": settings.temperature_k, "timestep_fs": settings.timestep_fs,
                   "length_ps": settings.length_ps, "seed": settings.seed, "cells": list(settings.cells),
                   "threads": settings.threads}
        self.fields["start_event"] = self._append("run.start", content, {
            "temperature_k": format(settings.temperature_k, ".10g"),
            "timestep_fs": format(settings.timestep_fs, ".10g"), "requested_by": self.runs.agent}, durable=True)

    def _follow(self):
        state, error_type, error = "failed", "runner_error", "the runner did not finish this run"
        try:
            state, error_type, error = self._simulate()
        except RecordError as lost:
            error_type, error = "record_error", str(lost)
        except OSError as failure:
            error_type, error = "start_error", str(failure)
        finally:
            self.finish(state, error_type, error)

    def finish(self, state, error_type, error):
        """Write run.end, finish the task claim and save the run."""
        state, error_type, error, end_event = self._record_end(state, error_type, error)
        ended_at_ns = time.time_ns()
        if self.claim_number is not None:
            outcome = "failed" if state == "failed" else "done"
            finished = self.runs.recorder.finish_task(
                self.task, self.claim_number, outcome, result=end_event, text=self.fields["run"],
                error_type=error_type if outcome == "failed" else "")
            if finished.get("answer") not in ("done", "failed_before") or finished.get("status", 0) != 0:
                self.runs.record_claim_error(
                    self.fields["run"], self.settings.temperature_k, "finish",
                    finished.get("answer", "unknown"),
                    finished.get("reason") or f"status {finished.get('status')}")
            if finished.get("record_missing"):
                self.fields["record_missing"] = True
        self.runs.finished(self, state=state, error=f"{error_type}: {error}" if error_type else error,
                           ended_at_ns=ended_at_ns)

    def _simulate(self):
        directory = self.runs.directory / self.fields["run"]
        directory.mkdir(parents=True)
        with self._lock:
            simulation = self.runs._simulate(self.runs.lammps, self.settings, directory)
            self._simulation = simulation
            if self._stopping:
                simulation.stop()
        try:
            for sample in simulation.samples():
                self._append("run.sample", sample, {})
                self.fields["samples"].append(sample)
                self.fields["simulated_ps"] = sample["time_ps"]
                self.runs.show_active(self.fields["run"], len(self.fields["samples"]))
        finally:
            simulation.stop()
        return simulation.status, simulation.error_type, simulation.error

    def _record_end(self, state, error_type, error):
        attributes = {"status": state, **({"error.type": error_type} if error_type else {})}
        try:
            event = self._append("run.end", {"status": state, "simulated_ps": self.fields["simulated_ps"],
                                             "error": error}, attributes, durable=True, last=True)
        except RecordError as lost:
            return "failed", "record_error", str(lost), None
        return state, error_type, error, event

    def stop(self):
        with self._lock:
            self._stopping = True
            if self._simulation is not None:
                self._simulation.stop()

    def join(self):
        if self.thread.ident is not None:  # None: the thread could not start, and the run has ended
            self.thread.join()


def serve(runs, port):
    """Answer the agent's calls until SIGTERM or SIGINT."""
    from mcp.server.mcpserver import MCPServer
    import uvicorn

    server = MCPServer("lammps-runner")

    def submit_run(temperature_k: float, timestep_fs: float = 2, length_ps: float = 100) -> dict:
        """Start one LAMMPS run of a copper box that is half solid and half liquid, held at one temperature.

        Allowed: temperature_k 1000 to 1700, timestep_fs 1 to 20, length_ps 2 to 200. One of your runs can be active at
        a time, and your number of runs is limited (see list_my_runs). A run of 100 ps takes about two minutes.
        The run writes to the ChronoLog story named in the answer: run.start, a run.sample every 2 ps, and run.end.
        A sample holds step, time_ps, temperature_k, energy_ev (potential energy of the box), volume_a3 and solid (share
        of atoms in solid surroundings). start_event is the event id of run.start; records can link to it.
        """
        return runs.submit_run(temperature_k, timestep_fs, length_ps)

    if runs.claims:
        def submit_run_with_claims(temperature_k: float, timestep_fs: float = 2, length_ps: float = 100,
                                   after: int = 0) -> dict:
            return runs.submit_run(temperature_k, timestep_fs, length_ps, after)

        submit_run_with_claims.__name__ = "submit_run"
        submit_run_with_claims.__doc__ = (
            inspect.cleandoc(submit_run.__doc__)
            + "\n\nEach temperature is claimed in 5 K steps before a run starts. If another run holds or already "
            "finished that step,\nsubmit_run refuses the run without using your budget and returns the claim number, "
            "holder and result. To repeat a\nfinished or failed step on purpose, pass that claim number as after.\n"
        )
        server.tool()(submit_run_with_claims)
    else:
        server.tool()(submit_run)

    @server.tool()
    def run_status(run: str) -> dict:
        """State of one of your runs: running, completed, stopped or failed. Its samples are in its ChronoLog story."""
        return runs.run_status(run)

    @server.tool()
    def stop_run(run: str) -> dict:
        """Stop one of your runs early. Its samples up to then stay in ChronoLog."""
        return runs.stop_run(run)

    @server.tool()
    def list_my_runs() -> dict:
        """Your runs, and how many you have left."""
        return runs.list_my_runs()

    # uvicorn raises the signal again after it has shut down, for the handler that was there before it.
    signal.signal(signal.SIGTERM, signal.default_int_handler)
    try:
        # An agent may leave the runner alone for longer than the default limit of an idle session.
        uvicorn.run(server.streamable_http_app(session_idle_timeout=None), host="127.0.0.1", port=port,
                    log_level="warning", timeout_graceful_shutdown=2)
    except KeyboardInterrupt:
        pass


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--agent", required=True)
    parser.add_argument("--budget", type=int, default=4)
    parser.add_argument("--seed", type=int, required=True)
    parser.add_argument("--port", type=int, required=True)
    parser.add_argument("--lammps-python", type=Path, required=True)
    parser.add_argument("--directory", type=Path, required=True)
    parser.add_argument("--recorder-command", type=shlex.split, required=True)
    parser.add_argument("--claims", action="store_true")
    args = parser.parse_args(argv)
    args.directory.mkdir(parents=True, exist_ok=True)
    try:
        lammps = find_lammps(args.lammps_python)
        recorder = Recorder(args.recorder_command, dict(os.environ), args.directory / "recorder.log")
    except (OSError, RuntimeError) as error:
        print(f"The runner of {args.agent} did not start: {error}", file=sys.stderr)
        return 1
    runs = Runs(args.agent, args.budget, args.seed, lammps, recorder, args.directory, claims=args.claims)
    try:
        serve(runs, args.port)
    finally:
        for number in (signal.SIGTERM, signal.SIGINT):
            signal.signal(number, signal.SIG_IGN)
        runs.close()
        recorder.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
