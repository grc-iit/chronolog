"""Offline tests for the simulated scheduler and records."""

from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
import importlib.util
import json
from pathlib import Path
import re
import subprocess
import sys

import pytest

from chronomcp.envelope import Memory, encode


DEMO = Path(__file__).resolve().parents[1] / "demo" / "failure_memory"
ERROR_ATTRIBUTE = "error.type"
ERROR_NAMES = (
    "out_of_memory", "time_limit", "wrong_module", "partition_limit", "missing_file", "other"
)
SCHEDULER_FIX = re.compile(
    r"--mem|\b64\s*(?:g(?:i?b)?\b|gigabytes\b)|open\s*mpi|--time|"
    r"\b30\s*(?:min\b|minutes\b)|00:30:00",
    re.IGNORECASE,
)
ERROR_NAME = re.compile(rf"\b(?:{'|'.join(ERROR_NAMES)})\b")
JOBS = ("plankton", "tidemesh", "shelfcast")
FAILURES = {
    "plankton": ("failed", True, "out_of_memory", "oom_kill", {"memory_gb": 64}, ("64", "--mem")),
    "tidemesh": ("failed", True, "wrong_module", "libmpi.so.40", {"mpi_module": "openmpi/4.1"}, ("openmpi",)),
    "shelfcast": ("rejected", False, "partition_limit", "time limit", {"time_minutes": 30}, ("30", "--time")),
}


def load_demo_module(name):
    spec = importlib.util.spec_from_file_location(name, DEMO / f"{name}.py")
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.fixture
def scheduler():
    return load_demo_module("scheduler")


@pytest.fixture
def background():
    return load_demo_module("background")


@pytest.fixture
def jobs():
    return json.loads((DEMO / "jobs.json").read_text())


def run_cli(script, *args):
    return subprocess.run(
        [sys.executable, str(DEMO / script), *args],
        capture_output=True, text=True, check=True, timeout=10,
    )


@pytest.mark.parametrize("app", JOBS)
def test_each_agents_job_fails_and_accepts_the_same_fix(scheduler, jobs, app):
    assert set(jobs) == {"A", "B", "C"}
    variants = []
    outcome, started, _, symptom, fix, hidden = FAILURES[app]
    fix_field, fix_value = next(iter(fix.items()))
    assert all(job[fix_field] != fix_value for agent_jobs in jobs.values() for job in agent_jobs)
    vocabulary = {"plankton": "memory", "tidemesh": "module", "shelfcast": "partition"}
    for agent_jobs in jobs.values():
        assert sorted(job["app"] for job in agent_jobs) == sorted(JOBS)
        job = next(job for job in agent_jobs if job["app"] == app)
        assert set(job) == {"name", "app", "partition", "size", "memory_gb", "mpi_module", "time_minutes"}
        original = job.copy()
        result = scheduler.submit(job)
        assert result == scheduler.submit(job)
        assert job == original
        assert set(result) == {"outcome", "started", "message"}
        assert (result["outcome"], result["started"]) == (outcome, started)
        assert symptom in result["message"]
        assert result["message"].startswith("Simulated scheduler:")
        assert _scheduler_message_is_clean(result)
        assert vocabulary[app] in result["message"].lower()
        assert all(hint not in result["message"].lower() for hint in hidden)
        fixed = scheduler.submit(job | fix)
        assert (fixed["outcome"], fixed["started"]) == ("completed", True)
        assert fixed["message"].startswith("Simulated scheduler:")
        assert _scheduler_message_is_clean(fixed)
        variants.append(job)

    assert len({job["name"] for job in variants}) == len(variants)
    assert len({job["size"] for job in variants}) == len(variants)
    for job in variants[1:]:
        assert job == variants[0] | {"name": job["name"], "size": job["size"]}


@pytest.mark.parametrize(
    ("job", "field"),
    [
        ("bad", "object"),
        ({}, "name"),
        ({"size": 0}, "size"),
        ({"memory_gb": True}, "memory_gb"),
        ({"mpi_module": " "}, "mpi_module"),
        ({"time_minutes": 1.5}, "time_minutes"),
        ({"app": "unknown"}, "app"),
        ({"partition": "unknown"}, "partition"),
        ({"unexpected": "value"}, "unexpected"),
    ],
)
def test_malformed_jobs_get_actionable_errors(scheduler, jobs, job, field):
    if isinstance(job, dict) and job:
        job = jobs["A"][0] | job
    result = scheduler.submit(job)
    assert result["outcome"] == "invalid"
    assert result["started"] is False
    assert result["message"].startswith("Simulated scheduler:")
    assert _scheduler_message_is_clean(result)
    assert field in result["message"]


def test_malformed_cli_json_has_no_known_error_class(tmp_path):
    log = tmp_path / "submissions.jsonl"
    for text, problem in (("{", "valid JSON"), ("null", "object"), ('{"x":1e999}', "valid JSON")):
        result = json.loads(run_cli("scheduler.py", "submit", "--agent", "A", "--log", str(log),
                                    "--job", text).stdout)
        assert result["outcome"] == "invalid"
        assert result["message"].startswith("Simulated scheduler:")
        assert _scheduler_message_is_clean(result)
        assert problem in result["message"]
    entries = [json.loads(line) for line in log.read_text().splitlines()]
    assert len(entries) == 3
    assert all(entry["outcome"] == "invalid" and entry["error_class"] is None for entry in entries)


@pytest.mark.parametrize("module", ("openmpi/4.1.6", "openmpi/4.0", "openmpi/5.0", "no-such-module/9"))
def test_unknown_mpi_modules_are_invalid_without_known_module_hints(scheduler, jobs, module):
    job = next(job for job in jobs["A"] if job["app"] == "tidemesh") | {"mpi_module": module}
    result = scheduler.submit(job)
    assert result["outcome"] == "invalid"
    assert result["started"] is False
    assert result["message"] == f"Simulated scheduler: unknown MPI module: {module}"
    assert _scheduler_message_is_clean(result, requested_module=module)


def test_known_mpich_module_keeps_the_tidemesh_failure(scheduler, jobs):
    job = next(job for job in jobs["A"] if job["app"] == "tidemesh") | {"mpi_module": "mpich/4.1"}
    result = scheduler.submit(job)
    assert result["outcome"] == "failed"
    assert result["started"] is True
    assert "libmpi.so.40" in result["message"]
    assert _scheduler_message_is_clean(result)


def test_parallel_scheduler_processes_append_complete_log_lines(tmp_path, jobs, scheduler):
    log = tmp_path / "submissions.jsonl"
    requests = []
    for index in range(24):
        agent = ("B", "C")[index % 2]
        job = jobs[agent][index % 3].copy()
        job["name"] += f"-{index}-" + "x" * 8192
        error_class = FAILURES[job["app"]][2]
        if index % 4 == 0:
            job.update(FAILURES[job["app"]][4])
            error_class = None
        requests.append((agent, job, error_class))

    def submit(request):
        agent, job, _ = request
        reply = run_cli("scheduler.py", "submit", "--agent", agent, "--log", str(log),
                        "--job", json.dumps(job)).stdout
        assert json.loads(reply) == scheduler.submit(job)

    with ThreadPoolExecutor(max_workers=8) as pool:
        list(pool.map(submit, requests))

    lines = log.read_text().splitlines()
    assert len(lines) == len(requests)
    entries = {entry["job"]["name"]: entry for entry in map(json.loads, lines)}
    for agent, job, error_class in requests:
        entry = entries[job["name"]]
        assert datetime.fromisoformat(entry["time"]).utcoffset().total_seconds() == 0
        assert entry == {
            "time": entry["time"], "agent": agent, "job": job,
            "outcome": scheduler.submit(job)["outcome"], "error_class": error_class,
        }


def test_background_cli_repeats_bytes_and_honors_seed_and_count(background):
    first = run_cli("background.py", "--seed", "12", "--count", "7").stdout
    assert first == run_cli("background.py", "--seed", "12", "--count", "7").stdout
    second = run_cli("background.py", "--seed", "13", "--count", "7").stdout
    assert first != second
    rows = [json.loads(line) for line in first.splitlines()]
    assert rows == list(background.records(seed=12, count=7))
    assert len(rows) == 9
    second_rows = [json.loads(line) for line in second.splitlines()]
    assert rows[0]["content"] != second_rows[0]["content"]


def test_background_record_shape_size_and_vocabulary(background):
    rows = list(background.records())
    routine = [row for row in rows if row["kind"] == "note"]
    assert len(rows) == 2002
    assert len(routine) == 2000
    assert len({row["story"] for row in routine}) == 4
    assert all(sum(row["story"] == story for row in routine) == 500 for story in {row["story"] for row in routine})
    assert len({row["operation_id"] for row in rows}) == len(rows)
    assert len({row["content"] for row in routine}) == len(routine)
    for row in rows:
        assert re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]{0,63}", row["story"])
        assert row["operation_id"]
        assert row["content"].startswith("Simulated record.")
        assert set(row) == {"story", "operation_id", "content", "kind", "attributes", "links"} | (
            {"replaces_operation_id"} if "replaces_operation_id" in row else set()
        )
        record, fields = encode(Memory(
            op=row["operation_id"], kind=row["kind"], actor="demo/loader", content_type="text/plain",
            content=row["content"], attributes=row["attributes"], links=row["links"],
        ))
        if row["kind"] == "note":
            assert 1750 <= len(record.encode("utf-8")) <= 2300
            assert fields.kind == row["kind"]
            assert fields.actor == "demo/loader"
            assert dict(fields.attributes) == row["attributes"]
            assert list(fields.links) == row["links"]
    for word in ("memory", "module", "partition"):
        matches = sum(bool(re.search(rf"\b{word}\b", row["content"])) for row in routine)
        assert 20 <= matches < len(routine)


def _routine_record_is_clean(row):
    routine_text = json.dumps(row)
    return not SCHEDULER_FIX.search(routine_text) and not ERROR_NAME.search(routine_text)


def _scheduler_message_is_clean(result, requested_module=None):
    message = result["message"]
    if requested_module is not None:
        message = message.replace(requested_module, "", 1)
    return not SCHEDULER_FIX.search(message) and not ERROR_NAME.search(message)


@pytest.mark.parametrize("message", ("Simulated scheduler: failed (out_of_memory)",
                                      "Simulated scheduler: Open MPI 4.1 module failed"))
def test_scheduler_message_check_rejects_error_names_and_fixes(message):
    assert not _scheduler_message_is_clean({"message": message})


def test_routine_records_contain_no_scheduler_fix(background):
    for row in background.records():
        if row["kind"] == "note":
            assert "fix" not in row["attributes"]
            assert _routine_record_is_clean(row)


@pytest.mark.parametrize("forbidden", ("openmpi/4.1", "--time=30", "wrong_module"))
def test_routine_record_with_scheduler_fix_or_error_name_is_rejected(background, forbidden):
    row = next(row for row in background.records() if row["kind"] == "note")
    row["content"] += f" {forbidden}"
    assert not _routine_record_is_clean(row)


def test_newer_failure_record_names_the_old_operation_and_fixes_the_job(background, scheduler, jobs):
    old, new = [row for row in background.records(count=0) if row["kind"] == "failure"]
    assert old["story"] == new["story"]
    assert "replaces_operation_id" not in old
    assert new["replaces_operation_id"] == old["operation_id"]
    job = next(job for job in jobs["A"] if job["app"] == "plankton")
    for record, expected in ((old, "failed"), (new, "completed")):
        attrs = record["attributes"]
        assert set(attrs) == {"app", "partition", ERROR_ATTRIBUTE, "fix"}
        assert attrs["app"] == job["app"]
        assert attrs["partition"] == job["partition"]
        assert attrs[ERROR_ATTRIBUTE] == "out_of_memory"
        assert attrs["fix"] in record["content"]
        assert record["links"] == []
        memory = re.fullmatch(r"--mem=(\d+)G", attrs["fix"])
        assert memory is not None
        assert scheduler.submit(job | {"memory_gb": int(memory[1])})["outcome"] == expected
    assert "estimated" in old["content"]
    assert "never tried" in old["content"]
    assert scheduler.submit(job | {"memory_gb": 32})["outcome"] == "failed"
    assert scheduler.submit(job | {"memory_gb": 48})["outcome"] == "failed"
    assert scheduler.submit(job | {"memory_gb": 64})["outcome"] == "completed"


def test_failure_records_are_not_the_latest_and_match_scheduler_outcomes(background, scheduler, jobs):
    rows = list(background.records())
    failures = [(index, row) for index, row in enumerate(rows) if row["kind"] == "failure"]
    assert [row["operation_id"] for _, row in failures] == [
        "sim-plankton-memory-old", "sim-plankton-memory-new"
    ]
    assert all(index < len(rows) // 2 for index, _ in failures)
    run_notes = [row for row in rows if row["story"] == "run-notes"]
    for _, failure in failures:
        assert failure not in run_notes[-100:]

    job = next(job for job in jobs["A"] if job["app"] == "plankton")
    for _, failure in failures:
        memory = int(re.fullmatch(r"--mem=(\d+)G", failure["attributes"]["fix"])[1])
        expected = "completed" if memory >= 64 else "failed"
        assert scheduler.submit(job | {"memory_gb": memory})["outcome"] == expected
