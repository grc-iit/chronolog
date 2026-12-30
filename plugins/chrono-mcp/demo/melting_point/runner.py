"""Let one agent start LAMMPS runs through four MCP tools, and write every run to ChronoLog.

The driver starts one runner per agent. A run belongs to its runner, so it goes on when the agent's session ends.
"""

import argparse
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
PUBLIC = ("run", "story", "start_event", "temperature_k", "timestep_fs", "length_ps", "state", "simulated_ps", "error")


class Runs:
    """One agent's runs: at most budget of them, one at a time."""

    def __init__(self, agent, budget, seed, lammps, recorder, directory, *, simulate=Simulation):
        self.agent = agent
        self.budget = budget
        self.seed = seed
        self.lammps = lammps
        self.recorder = recorder
        self.directory = Path(directory)
        self._simulate = simulate
        self._runs = {}
        self._active = None
        self._number = 0
        self._closed = False
        self._lock = threading.RLock()

    def submit_run(self, temperature_k, timestep_fs=2, length_ps=100):
        reason = self._outside(temperature_k, timestep_fs, length_ps)
        if reason:
            return {"refused": reason}
        with self._lock:
            if self._closed:
                return {"refused": "the runner is ending"}
            if self._active:
                return {"refused": f"{self._active.fields['run']} is still running; wait for it or stop it"}
            if len(self._runs) >= self.budget:
                return {"refused": f"your budget of {self.budget} runs is used up"}
            # A start record that was refused may still be stored, so its number is not used again.
            self._number += 1
            run = _Run(self, f"{self.agent}-{self._number}",
                       Settings(temperature_k, timestep_fs, length_ps, self.seed + self._number))
            try:
                run.record_start()
            except RecordError as error:
                self._save("refused.jsonl", {"run": run.fields["run"], "error": str(error)})
                return {"refused": f"the run was not started: {error}"}
            self._runs[run.fields["run"]] = self._active = run
            run.thread.start()
            return run.public()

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
        known.thread.join()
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
            run.thread.join()

    def show_active(self, run, samples):
        """Tell the driver, which may end an agent's session during a run."""
        new = self.directory / "active.json.new"
        new.write_text(json.dumps({"run": run, "samples": samples}), encoding="utf-8")
        new.replace(self.directory / "active.json")

    def finished(self, run):
        """Save a run and let the agent start the next one."""
        with self._lock:
            (self.directory / "active.json").unlink(missing_ok=True)
            self._save("runs.jsonl", run.fields)
            self._active = None

    def _save(self, name, entry):
        with (self.directory / name).open("a", encoding="utf-8") as out:
            out.write(json.dumps(entry) + "\n")


class _Run:
    """One run, read and recorded by a thread of its own."""

    def __init__(self, runs, name, settings):
        self.runs = runs
        self.settings = settings
        self.fields = {
            "run": name, "story": f"run-{name}", "start_event": None, "temperature_k": settings.temperature_k,
            "timestep_fs": settings.timestep_fs, "length_ps": settings.length_ps, "state": "running",
            "simulated_ps": 0, "error": "", "agent": runs.agent, "seed": settings.seed, "threads": settings.threads,
            "started_at_ns": time.time_ns(), "ended_at_ns": None, "samples": [], "records": [],
        }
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
            state, error_type, error = self._record_end(state, error_type, error)
            self.fields.update(state=state, error=f"{error_type}: {error}" if error_type else error,
                               ended_at_ns=time.time_ns())
            self.runs.finished(self)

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
            self._append("run.end", {"status": state, "simulated_ps": self.fields["simulated_ps"], "error": error},
                         attributes, durable=True, last=True)
        except RecordError as lost:
            return "failed", "record_error", str(lost)
        return state, error_type, error

    def stop(self):
        with self._lock:
            self._stopping = True
            if self._simulation is not None:
                self._simulation.stop()


def serve(runs, port):
    """Answer the agent's calls until SIGTERM or SIGINT."""
    from mcp.server.mcpserver import MCPServer
    import uvicorn

    server = MCPServer("lammps-runner")

    @server.tool()
    def submit_run(temperature_k: float, timestep_fs: float = 2, length_ps: float = 100) -> dict:
        """Start one LAMMPS run of a copper box that is half solid and half liquid, held at one temperature.

        Allowed: temperature_k 1000 to 1700, timestep_fs 1 to 20, length_ps 2 to 200. One of your runs can be active at
        a time, and your number of runs is limited (see list_my_runs). A run of 100 ps takes about two minutes.
        The run writes to the ChronoLog story named in the answer: run.start, a run.sample every 2 ps, and run.end.
        A sample holds step, time_ps, temperature_k, energy_ev (potential energy of the box), volume_a3 and solid (share
        of atoms in solid surroundings). start_event is the event id of run.start; records can link to it.
        """
        return runs.submit_run(temperature_k, timestep_fs, length_ps)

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
    args = parser.parse_args(argv)
    args.directory.mkdir(parents=True, exist_ok=True)
    try:
        lammps = find_lammps(args.lammps_python)
        recorder = Recorder(args.recorder_command, dict(os.environ), args.directory / "recorder.log")
    except (OSError, RuntimeError) as error:
        print(f"The runner of {args.agent} did not start: {error}", file=sys.stderr)
        return 1
    runs = Runs(args.agent, args.budget, args.seed, lammps, recorder, args.directory)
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
