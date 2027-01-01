import contextlib
import importlib.util
import io
import json
import os
from pathlib import Path
import shutil
import signal
import subprocess
import sys
import tempfile
import time
import types
import unittest
from unittest import mock

here = Path(__file__).resolve()
repo = here.parents[3]
module_spec = importlib.util.spec_from_file_location("claim_test", here.with_name("claim_test.py"))
claim = importlib.util.module_from_spec(module_spec)
module_spec.loader.exec_module(claim)


def reply(status, number, holder, own=False, claimed_at=100, until=700):
    return {"status": status, "number": number, "holder": holder, "own": own, "claimed_at": claimed_at,
            "until": until}


class Round(unittest.TestCase):
    def test_one_winner_and_refusals_that_name_it(self):
        replies = {"c2": reply(-33, 7, "c3"), "c3": reply(0, 7, "c3", True), "c4": reply(-33, 7, "c3")}
        self.assertEqual(claim.winner_of(replies), ("c3", 7))

    def test_two_winners_no_winner_and_a_wrong_name_fail(self):
        for replies in (
                {"c2": reply(0, 7, "c2"), "c3": reply(0, 8, "c3"), "c4": reply(-33, 7, "c2")},
                {"c2": reply(-33, 7, "c3"), "c3": reply(-33, 7, "c3"), "c4": reply(-33, 7, "c3")},
                {"c2": reply(0, 7, "c2"), "c3": reply(-33, 6, "c2"), "c4": reply(-33, 7, "c2")},
                {"c2": reply(0, 7, "c2"), "c3": reply(-33, 7, "c4"), "c4": reply(-33, 7, "c2")},
                {"c2": reply(0, 7, "c2"), "c3": reply(-23, 0, ""), "c4": reply(-33, 7, "c2")},
                {"c2": reply(0, 7, "c2"), "c3": reply(-33, 7, "c2", True), "c4": reply(-33, 7, "c2")}):
            with self.assertRaises(RuntimeError, msg=replies):
                claim.winner_of(replies)

    def test_a_round_without_an_answer_of_every_container_fails(self):
        with self.assertRaises(RuntimeError):
            claim.winner_of({"c2": reply(0, 7, "c2")})


class Visor:
    """A stand-in for the visor and the deployment. `broken` names what it does wrong."""

    def __init__(self, broken):
        self.broken = broken
        self.claims = {}
        self.last = 1000
        self.visor_pid = 10
        self.rounds = 0
        self.closed, self.stopped = [], False

    def claim(self, holder, task, request_id):
        held = self.claims.get(task)
        if held is None:
            self.last += 1
            number = 1 if self.broken == "every number is 1" else self.last
            held = self.claims[task] = {"task": task, "holder": holder, "request_id": request_id,
                                        "number": number, "claimed_at": 100, "until": 700, "state": "Held"}
            status = 0
        elif held["holder"] == holder and (held["request_id"] == request_id or
                                           self.broken == "ignores the request id"):
            if self.broken == "lengthens until":
                held["until"] += 1
            status = 0
            if self.broken == "gives another request id":
                return dict(held, status=status, own=True, request_id="other")
        else:
            status = -33
        return dict(held, status=status, own=held["holder"] == holder)

    def deploy(self, manifest, arguments):
        self.stopped = "-s" in arguments
        if "--restart-visor" in arguments:
            if self.broken == "forgets all claims":
                self.claims, self.last = {}, 1000
            if self.broken != "was not restarted":
                self.visor_pid += 1
        record = lambda component, pid: {"component": component, "host": "c1", "pid": pid,
                                         "start_ticks": pid, "boot_id": "b"}
        manifest.write_text(json.dumps({"state": "stopped" if "-s" in arguments else "running",
                                        "records": [record("visor", self.visor_pid), record("keeper", 2)]}))


def fake_claimer(visor):
    class Fake(claim.Claimer):
        def __init__(self, host, config, interface, lib_dir, log):
            self.host, self.answers_due = host, [{"status": 0}]

        def send(self, **command):
            if command["op"] == "claim":
                answer = visor.claim(self.host, command["task"], command["request_id"])
                if "at" in command:
                    visor.rounds += self.host == "c2"
                    start = command["at"]
                    serial = visor.broken == "serves one claim after another" or (
                        visor.broken == "serves the first rounds one after another" and visor.rounds <= 3)
                    if serial:
                        start += claim.CLAIMERS.index(self.host) * 1000
                    answer.update(start=start, end=start + 10)
            elif command["op"] == "list":
                answer = {"status": 0, "more": False, "claims": [dict(held) for held in visor.claims.values()]}
            else:
                answer = {"status": 0}
            self.answers_due.append(answer)

        def receive(self, timeout=30):
            return self.answers_due.pop(0)

        def close(self):
            visor.closed.append(self.host)
            if visor.broken == "a claimer cannot be closed" and self.host == "c2":
                raise OSError("no ssh")

    return Fake


class Stage(unittest.TestCase):
    def run_stage(self, broken=None, visor=None):
        visor = visor or Visor(broken)
        with tempfile.TemporaryDirectory() as directory:
            work = Path(directory)
            manifest = work / "monitor/lifecycle/deployment.json"
            manifest.parent.mkdir(parents=True)
            manifest.write_text(json.dumps({"state": "stopped", "records": []}))

            def deploy(command, **options):
                visor.deploy(manifest, command)

            output = io.StringIO()
            with mock.patch.object(claim, "Claimer", fake_claimer(visor)), \
                    mock.patch.object(claim.subprocess, "run", deploy), contextlib.redirect_stdout(output):
                claim.run(work, work, "eth0")
            return output.getvalue()

    def test_a_sound_visor_passes(self):
        output = self.run_stage()
        self.assertEqual(output.count("PASS:"), 4, output)
        self.assertIn("0 rounds did not count", output)

    def test_broken_visors_fail(self):
        for broken, reason in (("forgets all claims", "50 of 50 are missing"),
                               ("every number is 1", "Claim numbers repeat"),
                               ("ignores the request id", "not refused as its own claim"),
                               ("lengthens until", "did not get its claim"),
                               ("gives another request id", "did not get its claim"),
                               ("was not restarted", "The visor was not restarted")):
            with self.subTest(broken), self.assertRaisesRegex(RuntimeError, reason):
                self.run_stage(broken)

    def test_too_few_races_are_the_fault_of_the_host(self):
        with self.assertRaisesRegex(RuntimeError, "Only 0 of 50 rounds were a race: the host was too slow"):
            self.run_stage("serves one claim after another")

    def test_every_claimer_is_closed_and_the_deployment_stopped_if_one_close_fails(self):
        visor = Visor("a claimer cannot be closed")
        with self.assertRaisesRegex(RuntimeError, "c2: OSError"):
            self.run_stage(visor=visor)
        self.assertEqual(visor.closed, ["c2", "c3", "c4"])
        self.assertTrue(visor.stopped)

    def test_rounds_without_a_contest_are_repeated(self):
        self.assertIn("3 rounds did not count", self.run_stage("serves the first rounds one after another"))


# Runs the command as sshd does: in a session of its own, which outlives this process and loses its input with it.
SSH = """#!{python}
import os, subprocess, sys, threading
with open({calls!r}, "a") as calls:
    calls.write(sys.argv[-1] + "\\n")
remote = subprocess.Popen(["sh", "-c", sys.argv[-1]], stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                          stderr=subprocess.STDOUT, start_new_session=True)
def copy(source, sink):
    while data := os.read(source, 65536):
        os.write(sink, data)
def give_input():
    copy(0, remote.stdin.fileno())
    remote.stdin.close()
threading.Thread(target=give_input, daemon=True).start()
copy(remote.stdout.fileno(), 1)
os._exit(remote.wait())
"""

CLIENT = """
import os, signal, time
DIR = os.path.dirname(os.path.abspath(__file__))
MODE = open(os.path.join(DIR, "mode")).read()
def note(name, text):
    with open(os.path.join(DIR, name), "a") as out:
        out.write(text)
def hang(call):
    if MODE == "hangs in " + call:
        signal.signal(signal.SIGTERM, signal.SIG_IGN)
        note("hangs", call)
        time.sleep(600)
class ClientPortalServiceConf:
    def __init__(self, *args):
        pass
class Client:
    def __init__(self, conf):
        note("pid", str(os.getpid()))
    def Connect(self):
        hang("Connect")
        return 0
    def ClaimTask(self, *args, **named):
        hang("ClaimTask")
    def Disconnect(self):
        note("disconnected", "yes")
        return 0
"""


class Worker(unittest.TestCase):
    """The real worker behind a stand-in for ssh and one for the Python module."""

    LIMIT_SECS = 6

    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        (self.root / "bin").mkdir()
        ssh = self.root / "bin/ssh"
        ssh.write_text(SSH.format(python=sys.executable, calls=str(self.root / "calls")))
        ssh.chmod(0o755)
        (self.root / "py_chronolog_client.py").write_text(CLIENT)
        (self.root / "client.json").write_text(json.dumps({"chrono_client": {"VisorClientPortalService": {"rpc": {
            "protocol_conf": "ofi+tcp", "service_ip": "127.0.0.1", "service_base_port": 1,
            "service_provider_id": 1}}}}))
        for patch in (mock.patch.dict(os.environ, PATH=f"{self.root / 'bin'}:{os.environ['PATH']}"),
                      mock.patch.object(claim, "WORKER_SECS", self.LIMIT_SECS, create=True),
                      mock.patch.object(claim, "KILL_SECS", 1, create=True),
                      mock.patch.object(claim, "CLOSE_SECS", 1, create=True)):
            patch.start()
            self.addCleanup(patch.stop)

    def start(self, mode):
        (self.root / "mode").write_text(mode)
        claimer = claim.Claimer("c2", self.root / "client.json", "lo", self.root, self.root / "c2.out")
        self.addCleanup(self.kill_worker)
        self.wait_for(lambda: (self.root / "pid").exists() and (self.root / "pid").read_text(), 30, "no worker")
        return claimer

    def worker_lives(self):
        try:
            state = Path(f"/proc/{(self.root / 'pid').read_text()}/stat").read_text()
        except OSError:
            return False
        return state.rpartition(")")[2].split()[0] != "Z"

    def kill_worker(self):
        if self.worker_lives():
            os.kill(int((self.root / "pid").read_text()), signal.SIGKILL)

    def wait_for(self, predicate, seconds, message):
        deadline = time.monotonic() + seconds
        while not predicate():
            self.assertLess(time.monotonic(), deadline, message)
            time.sleep(0.05)

    def test_a_worker_that_hangs_ends_with_its_limit_and_nothing_else_runs_in_the_container(self):
        for call in ("Connect", "ClaimTask"):
            with self.subTest(call):
                self.kill_worker()
                for name in ("pid", "hangs", "calls"):
                    (self.root / name).unlink(missing_ok=True)
                claimer = self.start("hangs in " + call)
                if call == "ClaimTask":
                    self.assertEqual(claimer.receive()["status"], 0)
                    claimer.send(op="claim", chronicle="c", task="t", request_id="r")
                self.wait_for((self.root / "hangs").exists, 30, "the worker does not hang")
                started = time.monotonic()
                claimer.close()
                self.assertLess(time.monotonic() - started, 4, "close() waits for the worker")
                self.assertIsNotNone(claimer.process.poll())
                self.assertFalse(claimer.reader.is_alive())
                self.wait_for(lambda: not self.worker_lives(), self.LIMIT_SECS + 10, "the worker is left")
                self.assertEqual(len((self.root / "calls").read_text().splitlines()), 1)

    def test_a_worker_disconnects_and_ends_when_ssh_is_gone(self):
        claimer = self.start("sound")
        self.assertEqual(claimer.receive()["status"], 0)
        claimer.process.kill()
        self.wait_for(lambda: not self.worker_lives(), 3, "the worker is left")
        self.assertTrue((self.root / "disconnected").exists())
        claimer.close()

    def test_a_claim_starts_in_time_if_the_sleep_ends_4_ms_late(self):
        clock = [0]

        def sleep(seconds):
            clock[0] += int(seconds * 1e9) + 4_000_000

        def now():
            clock[0] += 1000
            return clock[0]

        module = types.ModuleType("py_chronolog_client")
        module.ClientPortalServiceConf = lambda *args: None
        module.Client = lambda conf: mock.Mock(**{
            "Connect.return_value": 0, "Disconnect.return_value": 0,
            "ClaimTask.return_value": types.SimpleNamespace(claim=None, status=-33, own=False)})
        at = 100_000_000
        output = io.StringIO()
        command = {"op": "claim", "chronicle": "c", "task": "t", "request_id": "r", "at": at}
        with mock.patch.dict(sys.modules, py_chronolog_client=module), \
                mock.patch.object(claim, "time", types.SimpleNamespace(sleep=sleep, monotonic_ns=now)), \
                mock.patch.object(sys, "stdin", io.StringIO(json.dumps(command) + "\n")), \
                contextlib.redirect_stdout(output):
            claim.work(self.root / "client.json", "c2")
        answers = [json.loads(line[len("ANSWER "):]) for line in output.getvalue().splitlines()
                   if line.startswith("ANSWER ")]
        self.assertLess(answers[1]["start"], at + 10_000)


class PipelineOptions(unittest.TestCase):
    """docker is a stand-in that logs its arguments and fails compose up."""

    def run_script(self, *arguments, stages_from_7=False):
        """With stages_from_7 the copy lacks stages 1-6, only says that it runs 7-11, and no command fails."""
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "bin").mkdir()
            (root / "repo/docker").mkdir(parents=True)
            script = root / "repo/docker/local_distributed_ci.sh"
            shutil.copy(repo / "docker/local_distributed_ci.sh", script)
            failing = '*" up -d"'
            if stages_from_7:
                text = script.read_text()
                # CLIENT_HOSTS is what the later stages take from the ones left out.
                text = (text[:text.index('stage "1. ')] + "CLIENT_HOSTS=3\n" +
                        text[text.index("# Stages 7-11 are skipped"):])
                start = text.index("; then\n", text.index("# Stages 7-11 are skipped")) + len("; then\n")
                end = text.index("fi # stages 7-11\n")
                self.assertEqual([part[:part.index(".")] for part in text[start:end].split('\nstage "')[1:]],
                                 ["7", "8", "9", "10", "11"])
                script.write_text(text[:start] + "echo STAGES 7-11\n" + text[end:])
                failing = "nothing"
            docker = root / "bin/docker"
            docker.write_text('#!/bin/sh\necho "$*" >> "%s/calls"\n'
                              'case "$*" in %s) exit 1 ;; esac\nexit 0\n' % (root, failing))
            docker.chmod(0o755)
            (root / "calls").write_text("")
            result = subprocess.run(
                [str(script), "-i", "test-image", *arguments],
                env=dict(os.environ, PATH=f"{root / 'bin'}:{os.environ['PATH']}", TMPDIR=str(root)),
                capture_output=True, text=True, timeout=60)
            return result.returncode, result.stdout + result.stderr, (root / "calls").read_text()

    def test_help_lists_both_options(self):
        _, output, _ = self.run_script("--help")
        self.assertIn("--task-claims ", output)
        self.assertIn("--task-claims-only", output)

    def test_fewer_than_three_claimers_is_refused_before_docker_is_used(self):
        for option in ("--task-claims", "--task-claims-only"):
            rc, output, calls = self.run_script(option, "-k", "1", "-g", "1", "-p", "0")
            self.assertEqual(rc, 2, output)
            self.assertIn("at least four containers", output)
            self.assertEqual(calls, "")

    def test_both_options_reach_stage_one_and_name_the_stage(self):
        for option in ("--task-claims", "--task-claims-only"):
            rc, output, calls = self.run_script(option)
            self.assertIn("stage 11e", output)
            self.assertIn("compose up failed", output)

    def test_four_containers_are_enough(self):
        rc, output, calls = self.run_script("--task-claims", "-k", "1", "-g", "1", "-p", "1")
        self.assertIn("compose up failed", output)

    def test_both_options_run_the_claim_test_and_one_skips_stages_7_to_11(self):
        for option in ("--task-claims", "--task-claims-only"):
            with self.subTest(option):
                rc, output, calls = self.run_script(option, stages_from_7=True)
                self.assertEqual(rc, 0, output)
                self.assertIn("tests/distributed/task-claims/claim_test.py", calls)
                self.assertEqual("STAGES 7-11" in output, option == "--task-claims", output)


if __name__ == "__main__":
    unittest.main()
