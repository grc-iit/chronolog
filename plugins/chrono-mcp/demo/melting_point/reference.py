#!/usr/bin/python3
"""Compute the melting range of the copper model that the demo's answers are checked against.

Fifteen runs, five temperatures with three seeds each, in a larger box than the agents use.
"""

import argparse
from concurrent.futures import ThreadPoolExecutor, as_completed
import json
import math
from pathlib import Path
import sys
import tempfile
import threading

HERE = Path(__file__).resolve().parent
if __package__ in (None, ""):
    sys.dont_write_bytecode = True
    sys.path.insert(0, str(HERE.parent))

from melting_point import simulation
from melting_point.simulation import Settings, Simulation, energy_trend, find_lammps


CELLS = (12, 12, 36)
TEMPERATURES = (1280, 1310, 1340, 1370, 1400)
SEEDS = (1, 2, 3)
LENGTH_PS = 100
TIMESTEP_FS = 2


def summarize(runs, cells=CELLS, demo_cells=simulation.CELLS):
    """Find the range between freezing and melting, and the smallest trend that decides a demo run.

    A trend counts when it is larger than twice the spread between seeds. A demo run has a smaller cross-section, so
    its trend per cell scatters more.
    """
    trends = {}
    for run in runs:
        trends.setdefault(run["temperature_k"], []).append(run["trend"])
    squares = sum((trend - sum(group) / len(group)) ** 2 for group in trends.values() for trend in group)
    limit = 2 * math.sqrt(squares / (len(runs) - len(trends)))
    low = high = None
    for temperature in sorted(trends):
        if max(trends[temperature]) >= -limit:
            break
        low = temperature
    for temperature in sorted(trends, reverse=True):
        if min(trends[temperature]) <= limit:
            break
        high = temperature
    if low is None:
        raise ValueError(f"no temperature froze in every run up to it; the lowest was {min(trends)} K")
    if high is None:
        raise ValueError(f"no temperature melted in every run from it on; the highest was {max(trends)} K")
    scale = math.sqrt(cells[0] * cells[1] / (demo_cells[0] * demo_cells[1]))
    return {"low_k": low, "high_k": high, "threshold": limit * scale, "cells": list(cells), "runs": list(runs)}


def make_runs(lammps, work, parallel, report=lambda run: None):
    """Run every temperature and seed. A run that does not complete ends the others and raises."""
    started, ending, lock = [], threading.Event(), threading.Lock()

    def one(temperature, seed):
        directory = work / f"{temperature}-{seed}"
        directory.mkdir()
        with lock:
            if ending.is_set():
                return None
            run = Simulation(lammps, Settings(temperature, TIMESTEP_FS, LENGTH_PS, seed, CELLS), directory)
            started.append(run)
        samples = list(run.samples())
        if run.status != "completed":
            raise RuntimeError(f"{temperature} K, seed {seed}: {run.status}: {run.error}")
        return {"temperature_k": temperature, "seed": seed, "trend": energy_trend(samples, CELLS)}

    with ThreadPoolExecutor(parallel) as pool:
        jobs = [pool.submit(one, temperature, seed) for temperature in TEMPERATURES for seed in SEEDS]
        try:
            for job in as_completed(jobs):
                report(job.result())
        except BaseException:
            with lock:
                ending.set()
                running = list(started)
            for run in running:
                run.stop()
            raise
    return [job.result() for job in jobs]


def load_reference(path=HERE / "reference.json"):
    return json.loads(Path(path).read_text(encoding="utf-8"))


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--lammps-python", type=Path, required=True, help="Python of the environment with LAMMPS")
    parser.add_argument("--work", type=Path, help="directory for the runs' logs (default: a new one under /tmp)")
    parser.add_argument("--parallel", type=int, default=6, help="runs at a time, four threads each")
    parser.add_argument("--out", type=Path, default=HERE / "reference.json")
    args = parser.parse_args(argv)
    try:
        lammps = find_lammps(args.lammps_python)
        work = args.work or Path(tempfile.mkdtemp(prefix="chronolog-melting-reference-", dir="/tmp"))
        work.mkdir(parents=True, exist_ok=True)
        print(f"Runs in {work}", flush=True)
        runs = make_runs(lammps, work, args.parallel, lambda run: print(
            f"{run['temperature_k']} K, seed {run['seed']}: {run['trend']:+.4f} eV/ps per cell", flush=True))
        result = summarize(runs)
    except KeyboardInterrupt:
        print("Interrupted; no reference was written.", file=sys.stderr)
        return 130
    except (OSError, RuntimeError, ValueError) as error:
        print(f"No reference was written: {error}", file=sys.stderr)
        return 1
    result.update(lammps=lammps.version, potential=lammps.potential.name, length_ps=LENGTH_PS,
                  timestep_fs=TIMESTEP_FS)
    args.out.write_text(json.dumps(result, indent=1) + "\n", encoding="utf-8")
    print(f"{result['low_k']} to {result['high_k']} K, threshold {result['threshold']:.4f} eV/ps per cell")
    return 0


if __name__ == "__main__":
    sys.exit(main())
