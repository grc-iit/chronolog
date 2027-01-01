"""task_claim_speed.py against a stand-in for py_chronolog_client."""

import json
import os
from pathlib import Path
import re
import signal
import subprocess
import sys
import tempfile
import time
import unittest

program = Path(__file__).resolve().with_name("task_claim_speed.py")

# Seconds for an error or a signal to end the program. The clients end together, not 10 s after each other.
LIMIT = 20

# The claims of the client processes meet in files below FAKE_DIR, one line per claim.
STAND_IN = '''
import enum
import multiprocessing
import os
import signal
import time

MODE = os.environ.get("FAKE_MODE", "")
DIR = os.environ["FAKE_DIR"]


class TaskClaimState(enum.Enum):
    Done = 2


class Reply:
    def __init__(self, status, claims=()):
        self.status, self.claims = status, list(claims)


def note(name, line):
    with open(os.path.join(DIR, name), "a") as out:
        out.write(line + "\\n")


def child():
    return multiprocessing.parent_process() is not None


def first(name):
    """True in one process only."""
    try:
        os.close(os.open(os.path.join(DIR, name), os.O_CREAT | os.O_EXCL))
        return True
    except FileExistsError:
        return False


def send_part(size, then):
    """The next message of this process stops after some bytes; size(n) says how many of its n."""
    whole = os.write

    def part(fd, data):
        whole(fd, bytes(data)[:size(len(data))])
        note("stage", "sending")
        then()

    os.write = part


def read_slowly():
    whole = os.read

    def slow(fd, size):
        time.sleep(0.01)
        return whole(fd, size)

    os.read = slow


if MODE == "the parent reads slowly" and not child():
    read_slowly()

# The length of a message takes 8 bytes.
STOPS = {"before the results": lambda n: 0, "in the length": lambda n: 3, "in the results": lambda n: n // 2}


class ClientPortalServiceConf:
    def __init__(self, *args):
        pass


class Client:
    def __init__(self, conf):
        pass

    def Connect(self):
        if not child():
            return 0
        if MODE == "clients ignore SIGTERM":
            signal.signal(signal.SIGTERM, signal.SIG_IGN)
        if MODE == "one fails, the others do not end":
            if first("refused"):
                while not os.path.exists(os.path.join(DIR, "stage")):
                    time.sleep(0.01)
                return -8
            signal.signal(signal.SIGTERM, lambda number, frame: note("stage", "terminated"))
            note("stage", "connecting")
            time.sleep(600)
        if MODE == "one client cannot connect" and first("refused"):
            return -8
        if MODE == "a client dies in Connect" and first("dead"):
            os._exit(7)
        if MODE == "no client connects" or (
                MODE in ("one client hangs in Connect", "clients ignore SIGTERM") and first("hangs")):
            note("stage", "connecting")
            time.sleep(600)
        note("stage", "connected")
        return 0

    def CreateChronicle(self, chronicle):
        if MODE == "the chronicle exists":
            return -6
        note("created", chronicle)
        return 0

    def DestroyChronicle(self, chronicle):
        note("stage", "destroying")
        if MODE == "destroying is slow":
            time.sleep(1)
        note("destroyed", chronicle)
        return 0

    def ClaimTask(self, chronicle, task, holder, seconds):
        time.sleep(0.001)
        if task.endswith("-0000000"):
            note("stage", "claiming")
        if MODE == "a client dies" and task.endswith("-00-0000003"):
            first("dead")
            os._exit(7)
        if MODE == "claims are refused":
            return Reply(-33)
        note("claims." + chronicle, task)
        return Reply(0)

    def ListTaskClaims(self, chronicle, states=None, limit=100):
        if states:
            return Reply(0)
        with open(os.path.join(DIR, "claims." + chronicle)) as claims:
            held = len(claims.readlines())
        return Reply(0, range(min(limit, held) - (MODE == "the list is short")))

    def AcquireStory(self, chronicle, story):
        time.sleep(0.001)
        if MODE == "acquire fails beside the claimers" and os.path.exists(os.path.join(DIR, "claims." + chronicle)):
            return -7, None
        if os.path.exists(os.path.join(DIR, "dead")):
            note("acquired_after_a_death", "yes")
        return 0, object()

    def ReleaseStory(self, chronicle, story):
        return 0

    def Disconnect(self):
        if MODE == "disconnect is slow" and child():
            time.sleep(3)
        if MODE == "a client dies in its results" and child() and first("dead"):
            send_part(lambda n: n // 2, lambda: os._exit(7))
        if MODE == "results do not end" and child():
            send_part(lambda n: n // 2, lambda: time.sleep(600))
        if MODE in STOPS and child() and first("hangs"):
            send_part(STOPS[MODE], lambda: time.sleep(600))
        return 0
'''


class Speed(unittest.TestCase):
    def run_program(self, *arguments, mode="", limit=40, stop=None, stage=None, settings=None):
        """Returns the exit code, the output and the files of the stand-in; fails if a process is left.

        `stop` is a signal, sent when the file "stage" holds as many lines of a kind as `stage` says. The limit
        starts then. `settings` replaces constants of the program.
        """
        command = [str(program)]
        if settings:
            command = ["-c", f"import sys; sys.path.insert(0, {str(program.parent)!r}); import task_claim_speed as speed; "
                             f"vars(speed).update({settings!r}); sys.exit(speed.main())"]
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "py_chronolog_client.py").write_text(STAND_IN)
            (root / "client.json").write_text(json.dumps({"chrono_client": {"VisorClientPortalService": {"rpc": {
                "protocol_conf": "ofi+tcp", "service_ip": "127.0.0.1", "service_base_port": 1,
                "service_provider_id": 1}}}}))
            with open(root / "out", "w") as out:
                process = subprocess.Popen(
                    [sys.executable, "-B", *command, "--config", str(root / "client.json"), *arguments],
                    env=dict(os.environ, PYTHONPATH=directory, FAKE_DIR=directory, FAKE_MODE=mode),
                    stdout=out, stderr=subprocess.STDOUT, start_new_session=True)
                try:
                    if stop:
                        self.wait_for_stage(process, root / "stage", *stage)
                        if stop == signal.SIGINT:
                            # Ctrl-C reaches the whole process group, and an impatient user sends it again.
                            os.killpg(process.pid, stop)
                            time.sleep(0.2)
                            os.killpg(process.pid, stop)
                        else:
                            process.send_signal(stop)
                    rc = process.wait(timeout=limit)
                    deadline = time.monotonic() + 5
                    while True:
                        try:
                            os.killpg(process.pid, 0)
                        except ProcessLookupError:
                            break
                        self.assertLess(time.monotonic(), deadline, f"a process is left: {mode}")
                        time.sleep(0.05)
                except subprocess.TimeoutExpired:
                    self.fail(f"the program hangs: {mode} {arguments}")
                finally:
                    try:
                        os.killpg(process.pid, signal.SIGKILL)
                    except ProcessLookupError:
                        pass
                    process.wait()
            files = {path.name: path.read_text().split() for path in root.iterdir()
                     if path.name in ("created", "destroyed", "acquired_after_a_death") or path.name.startswith("claims.")}
            return rc, (root / "out").read_text(), files

    def wait_for_stage(self, process, path, kind, count):
        deadline = time.monotonic() + 60
        while not path.exists() or path.read_text().split().count(kind) < count:
            self.assertIsNone(process.poll(), f"ended before {kind}")
            self.assertLess(time.monotonic(), deadline, f"never reached {kind}")
            time.sleep(0.05)

    def test_a_sound_run_ends_with_0_and_destroys_its_chronicles(self):
        rc, output, files = self.run_program("--seconds", "1", "--tasks", "150", "--repeats", "3")
        self.assertEqual(rc, 0, output)
        self.assertIn("returned 100", output)
        self.assertEqual(sorted(files["destroyed"]), sorted(files["created"]), output)
        self.assertEqual(len(files["destroyed"]), 3, output)

    def test_keep_leaves_the_chronicles(self):
        rc, output, files = self.run_program("--only", "list", "--tasks", "1", "--repeats", "1", "--keep")
        self.assertEqual(rc, 0, output)
        self.assertNotIn("destroyed", files)

    def test_fewer_than_32_tasks(self):
        rc, output, files = self.run_program("--only", "list", "--tasks", "5", "--repeats", "2")
        self.assertEqual(rc, 0, output)
        self.assertIn("filled 5 tasks", output)
        self.assertIn("returned 5", output)

    def test_arguments_below_1_are_refused(self):
        for arguments in (("--seconds", "0"), ("--seconds", "-1"), ("--tasks", "0"), ("--repeats", "0")):
            rc, output, files = self.run_program(*arguments)
            self.assertEqual(rc, 2, output)
            self.assertNotIn("created", files)

    def test_an_error_ends_the_program_with_1_and_destroys_its_chronicles(self):
        for mode, part in (("claims are refused", "claims"), ("claims are refused", "list"),
                           ("the list is short", "list"), ("one client cannot connect", "claims"),
                           ("a client dies", "claims"), ("acquire fails beside the claimers", "acquire")):
            with self.subTest(mode=mode, part=part):
                rc, output, files = self.run_program("--only", part, "--seconds", "1", "--tasks", "40",
                                                     "--repeats", "2", mode=mode)
                self.assertEqual(rc, 1, output)
                self.assertEqual(files["destroyed"], files["created"], output)

    def test_one_failed_client_of_32_ends_the_program_within_seconds(self):
        for mode in ("one client cannot connect", "a client dies in Connect", "a client dies in its results"):
            with self.subTest(mode=mode):
                rc, output, files = self.run_program("--only", "list", "--tasks", "40", "--repeats", "2", mode=mode,
                                                     limit=LIMIT)
                self.assertEqual(rc, 1, output)
                self.assertIn("a client process", output)
                self.assertEqual(files["destroyed"], files["created"], output)

    def test_a_chronicle_that_exists_is_not_used_and_not_destroyed(self):
        for part in ("claims", "acquire", "list"):
            with self.subTest(part=part):
                rc, output, files = self.run_program("--only", part, "--seconds", "1", "--tasks", "1",
                                                     mode="the chronicle exists", limit=LIMIT)
                self.assertEqual(rc, 1, output)
                self.assertIn("CreateChronicle failed: -6", output)
                self.assertEqual(files, {}, output)

    def test_results_that_stop_end_the_program_at_its_own_limit(self):
        for mode in ("before the results", "in the length", "in the results"):
            with self.subTest(mode=mode):
                rc, output, files = self.run_program("--only", "list", "--tasks", "40", "--repeats", "2", mode=mode,
                                                     limit=LIMIT, settings={"FILL_SECS": 2})
                self.assertEqual(rc, 1, output)
                self.assertIn("no done from 1 client processes within 2 s", output)
                self.assertEqual(files["destroyed"], files["created"], output)

    def test_messages_that_arrive_in_many_pieces(self):
        rc, output, files = self.run_program("--only", "claims", "--seconds", "1", settings={"READ_BYTES": 5})
        self.assertEqual(rc, 0, output)
        counted = sum(int(match) for match in re.findall(r"client\(s\): ([0-9]+) in", output))
        claimed = sum(len(lines) for name, lines in files.items() if name.startswith("claims."))
        self.assertEqual(counted, claimed, output)

    def test_a_message_that_goes_on_past_the_deadline_is_not_taken(self):
        # The pipes stay readable all the time, so only the clock can end the part.
        rc, output, files = self.run_program("--only", "list", "--tasks", "40", "--repeats", "2",
                                             mode="the parent reads slowly", limit=LIMIT,
                                             settings={"READ_BYTES": 5, "FILL_SECS": 1})
        self.assertEqual(rc, 1, output)
        self.assertRegex(output, "no done from [0-9]+ client processes within 1 s")
        self.assertEqual(files["destroyed"], files["created"], output)

    def test_a_client_that_dies_beside_the_acquires_ends_them(self):
        rc, output, files = self.run_program("--only", "acquire", "--seconds", "2", mode="a client dies", limit=LIMIT)
        self.assertEqual(rc, 1, output)
        self.assertIn("a client process died", output)
        self.assertEqual(files["destroyed"], files["created"], output)
        # Else they go on for 2 s, about 1 ms each.
        self.assertLess(len(files.get("acquired_after_a_death", [])), 50, output)

    def test_filling_the_list_stops_with_the_first_failed_claim(self):
        # Else a visor that is gone costs one deadline for each task.
        rc, output, files = self.run_program("--only", "list", "--tasks", "64000", mode="claims are refused",
                                             limit=LIMIT)
        self.assertEqual(rc, 1, output)
        self.assertIn("filled 0 tasks", output)
        self.assertIn("{-33: 32}", output)

    def test_a_signal_ends_the_program_at_every_stage(self):
        filling = ("--only", "list", "--tasks", "40")
        for mode, stage, arguments in (
                ("no client connects", ("connecting", 32), filling),
                ("one client hangs in Connect", ("connected", 31), filling),
                ("clients ignore SIGTERM", ("connected", 31), filling),
                ("", ("claiming", 32), ("--only", "list", "--tasks", "3200000")),
                ("one fails, the others do not end", ("terminated", 1), filling),
                ("results do not end", ("sending", 1), filling),
                ("destroying is slow", ("destroying", 1),
                 ("--only", "claims", "--only", "list", "--seconds", "1", "--tasks", "1", "--repeats", "1"))):
            for stop in (signal.SIGTERM, signal.SIGINT):
                with self.subTest(mode=mode, stage=stage, stop=stop):
                    rc, output, files = self.run_program(*arguments, mode=mode, limit=LIMIT, stop=stop, stage=stage)
                    self.assertEqual(rc, 128 + stop, output)
                    self.assertEqual(files["destroyed"], files["created"], output)

    def test_the_time_ends_with_the_last_claim_and_not_with_the_disconnect(self):
        rc, output, files = self.run_program("--only", "claims", "--seconds", "1", mode="disconnect is slow")
        self.assertEqual(rc, 0, output)
        times = [float(match) for match in re.findall(r" in ([0-9.]+) s = ", output)]
        self.assertEqual(len(times), 2, output)
        self.assertLess(max(times), 2.5, output)


if __name__ == "__main__":
    unittest.main()
