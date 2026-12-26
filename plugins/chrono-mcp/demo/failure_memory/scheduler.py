#!/usr/bin/env python3
"""Run simulated batch jobs and keep a log for the demo's measurements."""

import argparse
from datetime import datetime, timezone
import fcntl
import json
from pathlib import Path


APPLICATIONS = {"plankton", "tidemesh", "shelfcast"}
MPI_MODULES = {"mpich/4.1", "openmpi/4.1"}
PARTITION_LIMITS = {"standard": 120, "short": 30}
JOB_FIELDS = {"name", "app", "partition", "size", "memory_gb", "mpi_module", "time_minutes"}


def _result(outcome: str, started: bool, message: str) -> dict:
    return {"outcome": outcome, "started": started, "message": f"Simulated scheduler: {message}"}


def _invalid(message: str) -> tuple[dict, None]:
    return _result("invalid", False, message), None


def _evaluate(job: object) -> tuple[dict, str | None]:
    if not isinstance(job, dict):
        return _invalid("job must be a JSON object")
    unknown_fields = job.keys() - JOB_FIELDS
    if unknown_fields:
        return _invalid(f"unknown job field: {sorted(unknown_fields)[0]}")
    for field in ("name", "app", "partition", "mpi_module"):
        value = job.get(field)
        if not isinstance(value, str) or not value.strip():
            return _invalid(f"{field} must be a non-empty string")
    for field in ("size", "memory_gb", "time_minutes"):
        value = job.get(field)
        if type(value) is not int or value <= 0:
            return _invalid(f"{field} must be a positive integer")
    if job["app"] not in APPLICATIONS:
        return _invalid("unknown app")
    if job["partition"] not in PARTITION_LIMITS:
        return _invalid("unknown partition")
    if job["mpi_module"] not in MPI_MODULES:
        return _invalid(f"unknown MPI module: {job['mpi_module']}")

    if job["time_minutes"] > PARTITION_LIMITS[job["partition"]]:
        return _result(
            "rejected", False, "sbatch: error: Batch job submission failed: Requested time limit is invalid"
            " for this partition",
        ), "partition_limit"
    if job["app"] == "plankton" and job["memory_gb"] < 64:
        return _result(
            "failed", True, "slurmstepd: error: Detected 1 oom_kill event in the batch step."
            " The task was killed after running out of memory.",
        ), "out_of_memory"
    if job["app"] == "tidemesh" and job["mpi_module"] != "openmpi/4.1":
        return _result(
            "failed", True, "Job environment: loaded requested MPI module.\n"
            "tidemesh: error while loading shared libraries: libmpi.so.40:"
            " cannot open shared object file: No such file or directory",
        ), "wrong_module"
    return _result("completed", True, "Job completed successfully."), None


def submit(job: dict) -> dict:
    """Return the result shown to the agent without running a job or writing a log."""
    result, _ = _evaluate(job)
    return result


def main() -> None:
    parser = argparse.ArgumentParser(description="Submit jobs to the simulated scheduler.")
    commands = parser.add_subparsers(dest="command", required=True)
    command = commands.add_parser("submit", description="Submit one simulated job.")
    command.add_argument("--agent", required=True)
    command.add_argument("--log", required=True, type=Path)
    command.add_argument("--job", required=True)
    args = parser.parse_args()

    try:
        job = json.loads(args.job)
        json.dumps(job, allow_nan=False)
    except (ValueError, RecursionError):
        job = args.job
        result, error_class = _invalid("job must be valid JSON")
    else:
        result, error_class = _evaluate(job)

    try:
        with args.log.open("a", encoding="utf-8") as log:
            # Closing flushes the whole line before releasing the lock.
            fcntl.flock(log.fileno(), fcntl.LOCK_EX)
            entry = {
                "time": datetime.now(timezone.utc).isoformat(),
                "agent": args.agent,
                "job": job,
                "outcome": result["outcome"],
                "error_class": error_class,
            }
            log.write(json.dumps(entry) + "\n")
    except OSError as error:
        parser.exit(1, f"Simulated scheduler: cannot append to the submission log: {error}\n")
    print(json.dumps(result))


if __name__ == "__main__":
    main()
