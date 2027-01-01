"""Check the melting point demo's driver, with stand-ins for ChronoLog, the MCP servers, the runners and the agents."""

from contextlib import contextmanager, nullcontext
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import time
from types import SimpleNamespace

import pytest


DEMO = Path(__file__).resolve().parents[1] / "demo"
sys.path[:0] = [str(DEMO), str(Path(__file__).parent)]

from failure_memory import demo as base
from melting_point import demo
from melting_point.prompts import AGENT_PROMPT, AUDIT_PROMPT
from melting_point_fakes import FakeSessions, fake_stack


@pytest.fixture
def stack(tmp_path):
    return fake_stack(tmp_path)


@pytest.fixture
def started(tmp_path):
    def read(program=None):
        rows = map(json.loads, (tmp_path / "started.jsonl").read_text().splitlines())
        return [row for row in rows if program is None or ("melting_point.runner" in row["arguments"])
                == (program == "runner")]
    return read


@pytest.fixture(autouse=True)
def fast(monkeypatch):
    monkeypatch.setattr(demo, "POLL_SECONDS", 0.01)
    monkeypatch.setattr(demo, "stored_records", lambda stack, chronicles, work: [])


def campaign(sessions, stack, tmp_path, **options):
    work = tmp_path / "campaign"
    work.mkdir()
    options = {"arm": "shared", "seed": 1, "interrupt": False, "audit": False, **options}
    return demo.run_campaign(sessions, demo.Host(stack), Path("/lammps/python"), work, **options)


def value(row, name):
    return row["arguments"][row["arguments"].index(name) + 1]


@pytest.mark.parametrize("arm,names", [("shared", 1), ("separate", 3)])
def test_arms(arm, names, stack, started, tmp_path):
    sessions = FakeSessions()
    made = campaign(sessions, stack, tmp_path, arm=arm)
    assert list(made["chronicles"]) == ["agent-a", "agent-b", "agent-c"]
    assert len(set(made["chronicles"].values())) == names
    # An agent must not be able to guess another one's chronicle from the name of its own.
    assert len({value.split("-")[1] for value in made["chronicles"].values()}) == names
    assert not any("agent" in value for value in made["chronicles"].values())
    assert [entry["prompt"] for entry in sessions.starts] == [AGENT_PROMPT] * 3
    assert {value(row, "--identity"): value(row, "--chronicle") for row in started("mcp")} == made["chronicles"]
    for row in started("runner"):
        assert f"--chronicle {made['chronicles'][value(row, '--agent')]}" in value(row, "--recorder-command")
    assert (made["arm"], made["seed"], made["technical"], made["interrupted"]) == (arm, 1, [], None)
    assert made["sessions"][0] == {"session": "agent-a-session-1", "agent": "agent-a",
                                   "tokens": {"input": 3, "output": 1}}


def test_each_agent_gets_its_own_servers_and_seeds(stack, started, tmp_path):
    sessions = FakeSessions()
    campaign(sessions, stack, tmp_path, seed=2)
    ports = {value(row, "--identity"): value(row, "--port") for row in started("mcp")}
    runners = {value(row, "--agent"): row for row in started("runner")}
    for entry in sessions.starts:
        assert entry["servers"] == {
            "chronolog": f"http://127.0.0.1:{ports[entry['agent']]}/mcp",
            "lammps": f"http://127.0.0.1:{value(runners[entry['agent']], '--port')}/mcp"}
    seeds = [int(value(row, "--seed")) for row in runners.values()]
    assert len({seed + run for seed in seeds for run in range(1, 5)}) == 12
    assert {value(row, "--lammps-python") for row in runners.values()} == {"/lammps/python"}


def test_the_auditor_has_no_runner_and_no_identity(stack, started, tmp_path):
    stack.env["CHRONOLOG_MCP_IDENTITY"] = "somebody"
    sessions = FakeSessions()
    made = campaign(sessions, stack, tmp_path, audit=True)
    auditor = sessions.starts[-1]
    row = started("mcp")[-1]
    assert (auditor["agent"], auditor["prompt"]) == ("auditor", AUDIT_PROMPT)
    assert auditor["servers"] == {"chronolog": f"http://127.0.0.1:{value(row, '--port')}/mcp"}
    assert "--identity" not in row["arguments"]
    # The server also takes an identity from this variable, and with one the auditor could write.
    assert "CHRONOLOG_MCP_IDENTITY" not in row["environment"]
    assert value(row, "--chronicle") == made["chronicles"]["agent-a"]
    assert made["answers"]["auditor-session-1"] == "answer of auditor-session-1"


def test_every_server_has_a_private_state_directory(stack, started, tmp_path):
    campaign(FakeSessions(), stack, tmp_path, audit=True)
    homes = [row["environment"]["CHRONOLOG_HOME"] for row in started("mcp")]
    assert len(set(homes)) == 4 and all(Path(home).is_relative_to(tmp_path / "campaign") for home in homes)
    assert {row["environment"]["FI_TCP_IFACE"] for row in started()} == {"lo"}


def test_all_servers_are_gone_afterwards(stack, started, tmp_path):
    campaign(FakeSessions(), stack, tmp_path, audit=True)
    assert len(started()) == 7
    for row in started():
        with pytest.raises(ProcessLookupError):
            os.kill(row["pid"], 0)


def test_b_is_interrupted_during_its_first_run(stack, started, tmp_path):
    active = tmp_path / "campaign/agent-b/active.json"
    seen = []

    def on_poll(sessions, name):
        if name != "agent-b-session-1":
            sessions.left[name] = 2 if "agent-b-session-2" not in sessions.left else 0
            return
        # The run has to be under way for some time before the session is ended.
        steps = [None, {"run": "agent-b-1", "samples": 0}, {"run": "agent-b-1", "samples": 2},
                 {"run": "agent-b-1", "samples": 3}]
        step = steps[len(seen)]
        seen.append(step)
        if step:
            active.write_text(json.dumps(step))

    sessions = FakeSessions(None, on_poll)
    made = campaign(sessions, stack, tmp_path, interrupt=True, timeout=20)
    assert sessions.ended == ["agent-b-session-1"] and len(seen) == 4
    assert (made["interrupted"]["agent"], made["interrupted"]["session"]) == ("agent-b", "agent-b-session-1")
    first, second = [entry for entry in sessions.starts if entry["agent"] == "agent-b"]
    assert second["prompt"] == AGENT_PROMPT
    assert second["servers"]["lammps"] == first["servers"]["lammps"]
    assert second["servers"]["chronolog"] != first["servers"]["chronolog"]
    old, new = [row for row in started("mcp") if value(row, "--identity") == "agent-b"]
    assert old["environment"]["CHRONOLOG_HOME"] == new["environment"]["CHRONOLOG_HOME"]
    assert value(old, "--chronicle") == value(new, "--chronicle")
    assert len(started("runner")) == 3
    assert made["technical"] == []


def test_a_later_run_is_not_interrupted(stack, tmp_path):
    """When B's first run ends before its third sample, nobody is interrupted, and the resume check says so."""
    directory = tmp_path / "campaign/agent-b"

    def on_poll(sessions, name):
        if name == "agent-b-session-1":
            (directory / "runs.jsonl").write_text(json.dumps(
                {"run": "agent-b-1", "started_at_ns": 1, "state": "completed", "temperature_k": 1300, "records": []})
                + "\n")
            (directory / "active.json").write_text(json.dumps({"run": "agent-b-2", "samples": 9}))

    sessions = FakeSessions(3, on_poll)
    made = campaign(sessions, stack, tmp_path, interrupt=True)
    assert made["interrupted"] is None and sessions.ended == []


def test_no_run_means_no_interruption(stack, tmp_path):
    made = campaign(FakeSessions(), stack, tmp_path, interrupt=True)
    assert made["interrupted"] is None and made["technical"] == []


def test_a_timeout_ends_the_sessions_and_is_the_agents_failure(stack, tmp_path):
    sessions = FakeSessions(None)
    made = campaign(sessions, stack, tmp_path, timeout=0.2, audit=True)
    assert sorted(sessions.ended) == [f"agent-{name}-session-1" for name in "abc"]
    assert made["technical"] == []
    assert made["unfinished"] == [f"agent-{name}-session-1 did not finish in 0.2 s" for name in "abc"]
    assert not any(entry["agent"] == "auditor" for entry in sessions.starts)


def test_an_auditor_that_does_not_finish_fails_the_campaign(stack, tmp_path, monkeypatch):
    monkeypatch.setattr(demo, "AUDIT_SECONDS", 0.2)

    def on_poll(sessions, name):
        if name == "auditor-session-1":
            sessions.left[name] = None

    made = campaign(FakeSessions(2, on_poll), stack, tmp_path, audit=True)
    assert (made["technical"], made["unfinished"]) == ([], ["auditor-session-1 did not finish in 0.2 s"])


def test_a_session_can_make_the_campaign_technical(stack, tmp_path):
    sessions = FakeSessions()
    sessions.reasons["agent-c-session-1"] = ["no ChronoLog tools"]
    assert campaign(sessions, stack, tmp_path)["technical"] == ["no ChronoLog tools"]


def test_a_server_that_ends_at_once_is_an_error(stack, tmp_path):
    (stack.install / "bin/chronolog-mcp").write_text("#!/bin/sh\necho no conf >&2\nexit 3\n")
    with pytest.raises(RuntimeError, match="chronolog-mcp.*status 3"):
        campaign(FakeSessions(), stack, tmp_path)


def test_runs_come_from_every_runner_in_order(stack, tmp_path):
    def on_poll(sessions, name):
        for agent, at in (("agent-a", 5), ("agent-b", 3)):
            (tmp_path / f"campaign/{agent}/runs.jsonl").write_text(json.dumps(
                {"run": f"{agent}-1", "started_at_ns": at, "state": "completed", "temperature_k": 1300,
                 "records": []}) + "\n")
    made = campaign(FakeSessions(2, on_poll), stack, tmp_path)
    assert [run["run"] for run in made["runs"]] == ["agent-b-1", "agent-a-1"]


DRIVER = """
import sys, time, json, os
from contextlib import contextmanager, nullcontext
from pathlib import Path
sys.path[:0] = [{demo!r}, {tests!r}]
from melting_point import demo
from melting_point_fakes import FakeSessions, fake_stack
root = Path({root!r})
demo.daemon_lock = nullcontext
demo.POLL_SECONDS = 0.01
demo.stored_records = lambda *_: []
demo.find_lammps = lambda python: None
demo.load_reference = lambda: {{"low_k": 1310, "high_k": 1340, "threshold": 0.02}}
demo.required_programs = lambda install: None
made = []
@contextmanager
def deployment(install, work):
    yield fake_stack(root)
demo.deployment = deployment
def sessions(args, stack, directory, reference):
    made.append(1)
    if len(made) == 2:
        print("second campaign", flush=True)
    return FakeSessions(2 if len(made) == 1 else None)
demo.make_sessions = sessions
plan = [dict(arm="shared", seed=seed, interrupt=False, audit=False) for seed in (1, 2)]
args = demo.options("").parse_args(["--lammps-python", "/x", "--keep", str(root / "keep")])
sys.exit(demo.execute(args, plan, lambda *_: 0))
"""


@pytest.mark.parametrize("number", [signal.SIGINT, signal.SIGTERM])
def test_ctrl_c_stops_everything_and_keeps_finished_campaigns(number, tmp_path, started):
    # The driver needs pidfd support, which some Python builds leave out.
    python = sys.executable if hasattr(os, "pidfd_open") else "/usr/bin/python3"
    script = DRIVER.format(demo=str(DEMO), tests=str(Path(__file__).parent), root=str(tmp_path))
    driver = subprocess.Popen([python, "-c", script], stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
                              env=dict(os.environ, WORK_DIR=str(tmp_path), PYTHONDONTWRITEBYTECODE="1"))
    try:
        for line in driver.stdout:
            if line.startswith("second campaign"):
                break
        deadline = time.monotonic() + 10
        while len(started()) < 12:
            assert driver.poll() is None, driver.stderr.read()
            assert time.monotonic() < deadline
            time.sleep(0.01)
        driver.send_signal(number)
        _, errors = driver.communicate(timeout=30)
    finally:
        driver.kill()
        driver.wait()
    assert driver.returncode == 128 + number, errors
    [kept] = (tmp_path / "keep").rglob("campaign.json")
    assert json.loads(kept.read_text())["seed"] == 1
    tags = {row["environment"][base.CHILD_TAG] for row in started()}
    assert len(tags) == 2
    for row in started():
        with pytest.raises(ProcessLookupError):
            os.kill(row["pid"], 0)


def test_missing_programs_are_reported_before_the_lock(tmp_path, monkeypatch, capsys):
    monkeypatch.setattr(base, "LOCK", tmp_path / "lock")
    monkeypatch.setenv("WORK_DIR", str(fake_stack(tmp_path).install))
    assert demo.main(["--lammps-python", sys.executable]) == 1
    assert "pip install lammps mpich" in capsys.readouterr().err
    monkeypatch.setattr(demo, "find_lammps", lambda python: None)
    monkeypatch.setenv("WORK_DIR", str(tmp_path / "nothing"))
    assert demo.main(["--lammps-python", sys.executable]) == 1
    assert "--with-mcp" in capsys.readouterr().err
    assert not (tmp_path / "lock").exists()


def test_lammps_python_is_needed(monkeypatch, capsys, tmp_path):
    monkeypatch.delenv("LAMMPS_PYTHON", raising=False)
    monkeypatch.setenv("WORK_DIR", str(tmp_path))
    with pytest.raises(SystemExit):
        demo.main([])
    assert "--lammps-python" in capsys.readouterr().err


@pytest.fixture
def finished(monkeypatch, tmp_path):
    """Run the whole command with a campaign that is given, and return its exit code."""
    monkeypatch.setenv("WORK_DIR", str(tmp_path))
    monkeypatch.setattr(demo, "required_programs", lambda install: None)
    monkeypatch.setattr(demo, "find_lammps", lambda python: None)
    monkeypatch.setattr(demo, "make_sessions", lambda *_: SimpleNamespace(close=lambda: None))

    @contextmanager
    def deployment(install, work):
        yield SimpleNamespace(env={}, install=install)
    monkeypatch.setattr(demo, "deployment", deployment)
    monkeypatch.setattr(demo, "daemon_lock", nullcontext)
    monkeypatch.setattr(demo, "retire_run_children", lambda tag: None)

    def run(campaign, reference):
        monkeypatch.setattr(demo, "run_campaign", lambda *_, **__: campaign)
        monkeypatch.setattr(demo, "load_reference", lambda: reference)
        return demo.main(["--lammps-python", "/x", "--keep", str(tmp_path / "keep")])
    return run


def test_the_exit_code_says_whether_every_check_holds(finished, capsys):
    from test_melting_point_check import REFERENCE, good
    campaign = good()
    assert finished(campaign, REFERENCE) == 0
    assert "7 of 7 checks hold" in capsys.readouterr().out
    campaign["interrupted"] = None
    assert finished(campaign, REFERENCE) == 1
    assert "6 of 7 checks hold" in capsys.readouterr().out


def test_the_logs_of_the_chronolog_servers_are_kept(finished, tmp_path, monkeypatch):
    from test_melting_point_check import REFERENCE, good

    @contextmanager
    def deployment(install, work):
        log = work / "monitor" / "chrono-keeper-1.log"
        log.parent.mkdir(parents=True)
        log.write_text("a warning")
        yield SimpleNamespace(env={}, install=install, work=work)
        log.unlink()  # cleaning the deployment removes its logs
    monkeypatch.setattr(demo, "deployment", deployment)
    assert finished(good(), REFERENCE) == 0
    [kept] = (tmp_path / "keep").glob("*/monitor/chrono-keeper-1.log")
    assert kept.read_text() == "a warning"


def test_what_chronolog_did_not_store_makes_the_campaign_technical(stack, tmp_path):
    def on_poll(sessions, name):
        lost = {"run": "agent-a-2", "started_at_ns": 1, "temperature_k": 1300, "state": "failed",
                "records": [{"kind": "run.start"}, {"kind": "run.end", "error": "the keeper is gone"}]}
        (tmp_path / "campaign/agent-a/runs.jsonl").write_text(json.dumps(lost) + "\n")
        (tmp_path / "campaign/agent-c/refused.jsonl").write_text('{"run": "agent-c-1", "error": "no answer"}\n')

    made = campaign(FakeSessions(2, on_poll), stack, tmp_path)
    assert made["technical"] == ["agent-c-1 was not started: no answer",
                                 "ChronoLog did not store the run.end of agent-a-2: the keeper is gone"]


def test_a_sample_that_is_missing_at_the_end_makes_the_campaign_technical(stack, tmp_path):
    sample = {"kind": "run.sample", "event": {"chronicle": "melting", "story": "run-agent-a-1", "time": "5",
                                              "client_id": "7", "index": "0"}}

    def on_poll(sessions, name):
        (tmp_path / "campaign/agent-a/runs.jsonl").write_text(json.dumps(
            {"run": "agent-a-1", "started_at_ns": 1, "temperature_k": 1300, "state": "completed", "records": [sample]})
            + "\n")

    made = campaign(FakeSessions(2, on_poll), stack, tmp_path)
    assert made["technical"] == ["ChronoLog accepted 1 sample of agent-a-1 and lost it"]


def test_a_directory_that_cannot_be_written_is_reported_before_the_lock(finished, tmp_path, monkeypatch, capsys):
    from test_melting_point_check import REFERENCE, good
    monkeypatch.setattr(demo, "daemon_lock", lambda *_: pytest.fail("the lock was taken"))
    (tmp_path / "keep").write_text("a file")
    assert finished(good(), REFERENCE) == 1
    assert str(tmp_path / "keep") in capsys.readouterr().err


@pytest.mark.parametrize("name", ["demo", "check", "compare", "distributed", "reference"])
def test_the_commands_of_the_readme_can_be_run(name):
    path = DEMO / f"melting_point/{name}.py"
    assert path.read_text().startswith("#!/usr/bin/") and os.access(path, os.X_OK)


def test_an_unfinished_campaign_is_not_a_success(finished, capsys):
    from test_melting_point_check import REFERENCE, good
    campaign = dict(good(), unfinished=["agent-b-session-2 did not finish in 2400 s"])
    assert finished(campaign, REFERENCE) == 1
    shown = capsys.readouterr().out
    assert "This campaign failed: agent-b-session-2 did not finish in 2400 s" in shown
    assert "does not count" not in shown


def test_a_technical_campaign_is_not_a_success(finished, capsys):
    from test_melting_point_check import REFERENCE, good
    campaign = dict(good(), technical=["no ChronoLog tools"])
    assert finished(campaign, REFERENCE) == 1
    assert "no ChronoLog tools" in capsys.readouterr().out


def test_claims_arm_shares_one_chronicle_and_passes_flag_to_runners(stack, started, tmp_path):
    sessions = FakeSessions()
    made = campaign(sessions, stack, tmp_path, arm="claims")
    assert made["arm"] == "claims"
    assert len(set(made["chronicles"].values())) == 1
    assert all("--claims" in row["arguments"] for row in started("runner"))
    assert [entry["prompt"] for entry in sessions.starts] == [AGENT_PROMPT] * 3


def test_claim_errors_make_campaign_technical(stack, tmp_path):
    def on_poll(sessions, name):
        for agent in ("agent-a", "agent-b"):
            (tmp_path / f"campaign/{agent}/claim_errors.jsonl").write_text(
                json.dumps({"run": f"{agent}-1", "temperature_k": 1350, "asked": "start",
                            "answer": "unknown", "reason": "no answer"}) + "\n")

    made = campaign(FakeSessions(2, on_poll), stack, tmp_path, arm="claims")
    assert len(made["technical"]) == 2 and all("start" in t and "unknown" in t for t in made["technical"])
    assert {entry["run"] for entry in made["claim_errors"]} == {"agent-a-1", "agent-b-1"}


def test_stop_seconds_covers_recorder_limits():
    from melting_point import recorder
    assert demo.STOP_SECONDS >= recorder.ANSWER_SECONDS + recorder.CLAIM_ANSWER_SECONDS + recorder.CLOSE_SECONDS


def test_shared_arm_does_not_pass_claims_flag(stack, started, tmp_path):
    campaign(FakeSessions(), stack, tmp_path, arm="shared")
    assert all("--claims" not in row["arguments"] for row in started("runner"))


def test_demo_cli_claims_option(monkeypatch, tmp_path):
    monkeypatch.setenv("WORK_DIR", str(tmp_path))
    seen = []
    monkeypatch.setattr(demo, "execute", lambda args, plan, finish, place=demo.on_this_host: (seen.extend(plan) or 0))
    assert demo.main(["--lammps-python", "/x"]) == 0
    assert demo.main(["--lammps-python", "/x", "--claims"]) == 0
    assert [entry["arm"] for entry in seen] == ["shared", "claims"]


def test_agent_claims_arm_tells_the_agents_to_claim_and_the_runner_does_not(stack, started, tmp_path):
    from melting_point.prompts import AGENT_CLAIM_PROMPT, CLAIM_LINES

    sessions = FakeSessions()
    made = campaign(sessions, stack, tmp_path, arm="agent-claims")
    assert made["arm"] == "agent-claims"
    assert len(set(made["chronicles"].values())) == 1
    assert all("--claims" not in row["arguments"] for row in started("runner"))
    assert [entry["prompt"] for entry in sessions.starts] == [AGENT_CLAIM_PROMPT] * 3
    assert AGENT_CLAIM_PROMPT != AGENT_PROMPT and AGENT_CLAIM_PROMPT.replace(CLAIM_LINES, "") == AGENT_PROMPT
    for word in ("context_task_claim", "context_task_end", "submit_run", '"melt"', '{"temperature_k": 5}',
                 "event_id"):
        assert word in CLAIM_LINES
    # A session that takes over after an interruption has no number and gets already_yours when it asks for one.
    assert "already_yours" in CLAIM_LINES and "do not have its claim number" in CLAIM_LINES
    # An unknown answer can leave the claim with the agent, which then has to give it back.
    assert "claim may be yours" in CLAIM_LINES
    assert "claim_errors" not in made


def test_a_new_session_in_the_agent_claims_arm_gets_the_claim_lines_too(stack, tmp_path, monkeypatch):
    from melting_point.prompts import AGENT_CLAIM_PROMPT

    monkeypatch.setattr(demo, "_in_its_first_run", lambda work: True)
    sessions = FakeSessions(3)
    campaign(sessions, stack, tmp_path, arm="agent-claims", interrupt=True)
    assert [entry["prompt"] for entry in sessions.starts] == [AGENT_CLAIM_PROMPT] * 4


def test_demo_cli_agent_claims_option(monkeypatch, tmp_path):
    monkeypatch.setenv("WORK_DIR", str(tmp_path))
    seen = []
    monkeypatch.setattr(demo, "execute", lambda args, plan, finish, place=demo.on_this_host: (seen.extend(plan) or 0))
    assert demo.main(["--lammps-python", "/x", "--agent-claims"]) == 0
    assert [entry["arm"] for entry in seen] == ["agent-claims"]
    with pytest.raises(SystemExit):
        demo.main(["--lammps-python", "/x", "--claims", "--agent-claims"])


@pytest.mark.parametrize("arm,expected", [("shared", False), ("claims", False), ("agent-claims", True)])
def test_the_sessions_of_a_campaign_know_whether_the_agents_claim(arm, expected, tmp_path, monkeypatch):
    seen = []

    class Sessions:
        def __init__(self, *args, **options):
            seen.append(options.get("agent_claims", False))

        def close(self):
            pass

    monkeypatch.setattr(demo, "find_lammps", lambda python: None)
    monkeypatch.setattr(demo, "retire_run_children", lambda tag: None)
    monkeypatch.setattr(demo, "ScriptedSessions", Sessions)
    monkeypatch.setattr(demo, "run_campaign", lambda *args, **settings: {})

    @contextmanager
    def place(args):
        yield SimpleNamespace(env={}, python="python"), tmp_path

    args = SimpleNamespace(agent="scripted", lammps_python="/x", keep=None)
    demo.run_campaigns(args, [{"arm": arm, "seed": 1}], {"threshold": 0.012}, place)
    assert seen == [expected]
