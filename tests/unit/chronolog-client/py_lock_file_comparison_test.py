# Bookkeeping of client/python/examples/lock_file_comparison.py: the two lock
# file ways on a directory in /tmp, the counting of who was told to start, and
# the task claim way against the fake visor of py_client_fake_keeper_host.
#
# Usage: py_lock_file_comparison_test.py <script> <py_client_fake_keeper_host>
import contextlib
import importlib.util
import json
import os
import shlex
import signal
import subprocess
import sys
import tempfile
import time
import unittest
from unittest import mock

from py_client_gil_test import FakeKeeperHost
from py_client_task_claim_test import wire, wire_text


def load_script():
    spec = importlib.util.spec_from_file_location("lock_file_comparison", SCRIPT)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


ENDED = "the --new-job command was ended; the deployment may be incomplete"


def has_ended(pid):
    try:
        with open(f"/proc/{pid}/stat") as file:
            return file.read().rsplit(")", 1)[1].split()[0] == "Z"
    except (FileNotFoundError, ProcessLookupError):
        return True


class RestartCommand:
    """For the tests of --new-job."""

    def restart_command(self, leader="", child="", after="wait"):
        """A command whose shell and whose child first run `leader` and `child`; and a function that waits for
        the process id of the child. In `after`, {record} is the file with that id."""
        directory = tempfile.TemporaryDirectory(prefix="lock-file-comparison-test-")
        self.addCleanup(directory.cleanup)
        record = os.path.join(directory.name, "pid")

        def child_pid():
            deadline = time.monotonic() + 60
            while not os.path.exists(record):
                self.assertLess(time.monotonic(), deadline, "the restart command did not run")
                time.sleep(0.01)
            with open(record) as file:
                return int(file.read())

        def end():
            if os.path.exists(record) and not has_ended(child_pid()):
                with contextlib.suppress(ProcessLookupError):
                    os.kill(child_pid(), signal.SIGKILL)

        self.addCleanup(end)  # before the directory goes
        script = f"{child} echo $$ > {record}.new; mv {record}.new {record}; exec sleep 120 >/dev/null 2>&1"
        return f"{leader} sh -c {shlex.quote(script)} & {after.format(record=record)}", child_pid


class LockFileWaysTest(RestartCommand, unittest.TestCase):
    def setUp(self):
        self.script = load_script()
        directory = tempfile.TemporaryDirectory(prefix="lock-file-comparison-test-")
        self.addCleanup(directory.cleanup)
        self.directory = directory.name

    def test_exclusive_file_has_no_end_time(self):
        a = self.script.LockFile(self.directory, "a")
        b = self.script.LockFile(self.directory, "b")
        self.assertTrue(a.claim("melt/t=1", 0.05)["start"])
        time.sleep(0.1)
        refused = b.claim("melt/t=1", 0.05)
        self.assertEqual((refused["start"], refused["left"], refused["result"]), (False, None, False))
        self.assertIsNone(a.left("melt/t=1"))
        a.finish("melt/t=1")
        done = b.claim("melt/t=1", 0.05)
        self.assertEqual((done["start"], done["result"]), (False, True))

    def test_end_time_file_is_replaced_once_when_it_is_over(self):
        a = self.script.TimedLockFile(self.directory, "a", margin=0.1)
        b = self.script.TimedLockFile(self.directory, "b", margin=0.1)
        c = self.script.TimedLockFile(self.directory, "c", margin=0.1)
        self.assertTrue(a.claim("melt/t=1", 0.3)["start"])
        self.assertFalse(b.claim("melt/t=1", 0.3)["start"])
        self.assertTrue(0 < a.left("melt/t=1") <= 0.3)
        time.sleep(0.32)
        self.assertFalse(b.claim("melt/t=1", 0.3)["start"], "taken over inside the clock margin")
        time.sleep(0.15)
        self.assertTrue(b.claim("melt/t=1", 5)["start"])
        self.assertFalse(c.claim("melt/t=1", 5)["start"])
        a.finish("melt/t=1")
        self.assertFalse(c.claim("melt/t=1", 5)["result"], "the replaced holder wrote over its successor")
        b.finish("melt/t=1")
        self.assertEqual(c.claim("melt/t=1", 5)["result"], True)

    def test_end_time_file_of_an_ended_claim_has_one_winner(self):
        a = self.script.TimedLockFile(self.directory, "a", margin=0)
        b = self.script.TimedLockFile(self.directory, "b", margin=0)
        c = self.script.TimedLockFile(self.directory, "c", margin=0)
        self.assertTrue(a.claim("t", 0.01)["start"])
        time.sleep(0.02)
        read = b.read("t")
        self.assertTrue(c.claim("t", 5)["start"])
        # b decided to replace the file before c did
        self.assertFalse(b.replace("t", read, 5))

    def takeover_during(self, method):
        """An ended holder finishes; another side claims right before its call of `method`."""
        a = self.script.TimedLockFile(self.directory, "a", margin=0)
        b = self.script.TimedLockFile(self.directory, "b", margin=0)
        self.assertTrue(a.claim("t", 0.01)["start"])
        time.sleep(0.02)
        original, replies = getattr(a, method), []

        def held_back(*args):
            value = original(*args) if method == "read" else None
            replies.append(b.claim("t", 5))
            return value if method == "read" else original(*args)

        setattr(a, method, held_back)
        return a.finish("t"), replies[0], b.read("t")

    def test_takeover_between_read_and_rename_of_a_finish(self):
        finished, successor, content = self.takeover_during("read")
        self.assertTrue(successor["start"])
        self.assertEqual((content["holder"], "result" in content), ("b", False), "the successor's file was replaced")
        self.assertFalse(finished)

    def test_finish_that_came_first_stops_a_takeover(self):
        finished, late, content = self.takeover_during("rename_over")
        self.assertFalse(late["start"])
        self.assertEqual((finished, content["holder"], "result" in content), (True, "a", True))

    def test_a_case_fails_if_its_holder_was_not_told_to_start(self):
        class Refused:
            def call(self, operation, *arguments):
                return {"start": False, "state": "held", "left": None, "result": False, "free_in": None}

            def kill(self):
                pass

        args = self.script.parse_args([])
        args.way = "lock"
        for case in ("killed", "expiry", "finished", "new_job", "left"):
            with self.subTest(case=case), self.assertRaisesRegex(RuntimeError, "not told to start"):
                self.script.CASES[case](args, lambda letters="ab": [Refused() for _ in letters], "t", print)

    def test_both_sides_ask_for_600_seconds_after_a_finish_and_the_time_of_the_answer_is_printed(self):
        asked = []

        class Recorder:
            def __init__(self, letter):
                self.letter = letter

            def call(self, operation, *arguments):
                if operation == "claim":
                    asked.append((self.letter, arguments[1]))
                    return {"start": self.letter == "a", "state": "held", "left": None, "result": True,
                            "free_in": None, "detail": "", "took": 1.25}
                return 0 if operation == "known" else True

            def close(self):
                pass

        args = self.script.parse_args(["--ttl", "3"])
        for way in ("lock", "timed", "claim"):
            for case, holder, asker in (("finished", "a", "b"), ("new_job", "a", "b")):
                with self.subTest(way=way, case=case):
                    args.way, args.new_job = way, "true"
                    asked.clear()
                    lines, started = [], []

                    def sides(letters="ab"):
                        started.extend(letters)
                        return [Recorder(letter) for letter in letters]

                    self.script.CASES[case](args, sides, "t", lines.append)
                    self.assertEqual(asked, [(holder, 600), (asker, 600)])
                    self.assertEqual(started, [holder, asker], "a side was started and not used")
                    self.assertIn("answered after 1.2500 s", lines[-1])

    def test_in_killed_the_holder_asks_for_the_ttl_and_the_other_side_for_600_seconds(self):
        asked = []

        class Recorder:
            def call(self, operation, *arguments):
                asked.append((operation, arguments[1]))
                return {"start": True, "after": 1.0}

            def kill(self):
                pass

        args = self.script.parse_args(["--ttl", "3"])
        self.script.CASES["killed"](args, lambda letters="ab": [Recorder() for _ in letters], "t", lambda line: None)
        self.assertEqual(asked, [("claim", 3.0), ("poll_until_free", 600)])

    def test_killed_says_that_the_last_answer_was_unknown_and_why(self):
        class Side:
            def call(self, operation, *arguments):
                return {"start": operation == "claim", "state": "Unknown", "detail": "status -18 no complete read",
                        "after": 30.0}

            def kill(self):
                pass

        lines = []
        args = self.script.parse_args([])
        self.script.CASES["killed"](args, lambda letters="ab": [Side() for _ in letters], "t", lines.append)
        self.assertNotIn("still not free", lines[-1])
        self.assertIn("unknown after 30.0 s", lines[-1])
        self.assertIn("status -18 no complete read", lines[-1])

    def test_the_wait_for_the_end_of_a_claim_stops_at_the_time_limit(self):
        claimed = []

        class Side:
            def call(self, operation, *arguments):
                claimed.append(operation)
                return {"start": True, "free_in": None}

        args = self.script.parse_args(["--ttl", "30"])
        began = time.monotonic()
        args.deadline = began + 0.5
        with self.assertRaises(self.script.TimeLimit):
            self.script.CASES["expiry"](args, lambda letters="ab": [Side() for _ in letters], "t", print)
        self.assertLess(time.monotonic() - began, 15)
        self.assertEqual(claimed, ["claim"])
        with self.assertRaises(self.script.TimeLimit):  # the moment is before the deadline, and both are over
            self.script.sleep_until(time.monotonic() - 2, time.monotonic() - 1)

    def test_the_restart_command_gets_only_the_time_that_is_left(self):
        class Side:
            def call(self, operation, *arguments):
                return {"start": True} if operation == "claim" else True

            def close(self):
                pass

        args = self.script.parse_args(["--case-limit", "10", "--new-job", "exec sleep 30"])
        began = time.monotonic()
        args.way, args.deadline = "claim", began + 0.5
        with mock.patch("builtins.print"), self.assertRaises(self.script.TimeLimit):
            self.script.CASES["new_job"](args, lambda letters="ab": [Side() for _ in letters], "t", print)
        self.assertLess(time.monotonic() - began, 5)

    def test_the_restart_command_does_not_start_after_the_time_limit_or_a_signal(self):
        class Signalled(Exception):
            pass

        def stop(number, frame):
            raise Signalled

        self.addCleanup(signal.signal, signal.SIGTERM, signal.signal(signal.SIGTERM, stop))
        install = signal.signal

        def signal_comes_first(number, handler):
            before = install(number, handler)
            if number == signal.SIGTERM and handler is not stop:
                signal.raise_signal(number)
            return before

        mark = os.path.join(self.directory, "started")
        for name, left, change, error in (("limit", -1, install, self.script.TimeLimit),
                                          ("signal", 60, signal_comes_first, Signalled)):
            with self.subTest(name), mock.patch.object(self.script.signal, "signal", change):
                with mock.patch("builtins.print") as printed, self.assertRaises(error):
                    self.script.run_new_job(f"touch {mark}; sleep 1", time.monotonic() + left)
                printed.assert_not_called()
                self.assertFalse(os.path.exists(mark), "the command was started")

    def test_the_whole_group_of_the_restart_command_ends_before_its_leader_is_reaped(self):
        ignore = "trap '' TERM;"
        killpg, self.script.GRACE = os.killpg, 3

        def traced(group, number):
            # Fails if the leader was reaped: its id could then belong to another group.
            try:
                os.waitid(os.P_PID, group, os.WEXITED | os.WNOHANG | os.WNOWAIT)
            except ChildProcessError:  # an OSError, which end_group would pass over
                self.fail("the leader was reaped before the last signal to its group")
            killpg(group, number)

        for leader, its_child, seconds in (("", "", 2.5), ("", ignore, 10), (ignore, "", 10)):
            with self.subTest(leader=leader, child=its_child):
                command, child = self.restart_command(leader, its_child)
                deadline = time.monotonic() + 3
                with mock.patch("builtins.print") as printed, mock.patch.object(self.script.os, "killpg", traced):
                    with self.assertRaises(self.script.TimeLimit):
                        self.script.run_new_job(command, deadline)
                self.assertLess(time.monotonic() - deadline, seconds)
                self.assertTrue(has_ended(child()), "a child of the command was left running")
                printed.assert_called_once_with(ENDED, flush=True)

    def test_a_signal_counts_also_when_the_shell_of_the_restart_command_ends_at_once(self):
        class Signalled(Exception):
            pass

        def stop(number, frame):
            raise Signalled

        self.addCleanup(signal.signal, signal.SIGTERM, signal.signal(signal.SIGTERM, stop))
        for code in (1, 0):
            with self.subTest(code=code):
                go = os.path.join(self.directory, f"go-{code}")
                command, child = self.restart_command(after=f"while [ ! -e {go} ]; do sleep 0.01; done; exit {code}")
                shells, pauses, popen, sleep = [], [], subprocess.Popen, time.sleep

                def start(*args, **kwargs):
                    shells.append(popen(*args, **kwargs))
                    self.addCleanup(shells[-1].wait)
                    self.addCleanup(shells[-1].kill)
                    return shells[-1]

                def pause(seconds):
                    """The first pause of the loop: the shell ends and the signal comes, both before it is over."""
                    pauses.append(seconds)
                    if len(pauses) > 1:
                        return sleep(seconds)
                    child()
                    open(go, "w").close()
                    limit = time.monotonic() + 30
                    while os.waitid(os.P_PID, shells[0].pid, os.WEXITED | os.WNOHANG | os.WNOWAIT) is None:
                        self.assertLess(time.monotonic(), limit, "the shell did not end")
                        sleep(0.01)
                    signal.raise_signal(signal.SIGTERM)

                with mock.patch("builtins.print") as printed, self.assertRaises(Signalled), \
                        mock.patch.object(self.script.subprocess, "Popen", start), \
                        mock.patch.object(self.script.time, "sleep", pause):
                    self.script.run_new_job(command, time.monotonic() + 120)
                if code == 0:  # the command is complete, and what it has started goes on
                    printed.assert_not_called()
                    self.assertFalse(has_ended(child()), "what the command had started was ended")
                else:
                    printed.assert_called_once_with(ENDED, flush=True)
                    self.assertTrue(has_ended(child()), "a child of the command was left running")

    def test_what_a_failed_restart_command_started_goes_on(self):
        command, child = self.restart_command(after="while [ ! -e {record} ]; do sleep 0.01; done; exit 3")
        with mock.patch("builtins.print") as printed, self.assertRaises(subprocess.CalledProcessError) as failed:
            self.script.run_new_job(command, time.monotonic() + 60)
        self.assertEqual(failed.exception.returncode, 3)
        printed.assert_not_called()
        self.assertFalse(has_ended(child()), "what the command had started was ended")

    def run_case_here(self, case, argv=()):
        """run_case in this process, with real sides; returns its result, its output and their processes."""
        argv = ["--dir", self.directory, "--ttl", "0.3", "--margin", "0.1", "--give-up", "2", *argv]
        args = self.script.parse_args(argv)
        args.argv, args.run = argv, "r"
        os.makedirs(os.path.join(self.directory, "r"), exist_ok=True)
        processes, popen = [], subprocess.Popen

        def recording(command, **kwargs):
            processes.append(popen(command, **kwargs))
            if command[0] == "/bin/false":  # it has ended before its arguments are written, without being reaped
                os.waitid(os.P_PID, processes[-1].pid, os.WEXITED | os.WNOWAIT)
            return processes[-1]

        with mock.patch.object(self.script.subprocess, "Popen", recording):
            with mock.patch("builtins.print") as printed:
                ok = self.script.run_case(args, case, "lock")
        return ok, "\n".join(str(call.args[0]) for call in printed.call_args_list), processes

    def test_a_side_that_cannot_start_leaves_no_side_behind(self):
        for prefix, message in (
            ("/bin/false", "side b stopped with exit code 1"),
            ("/nonexistent/program", "No such file or directory: '/nonexistent/program'"),
        ):
            with self.subTest(prefix=prefix):
                ok, output, processes = self.run_case_here("race", ["--side-b", prefix])
                self.assertFalse(ok)
                self.assertIn(message, output)
                self.assertTrue(processes)
                # None is a process that still runs or that nobody has reaped
                self.assertNotIn(None, [process.returncode for process in processes])

    def test_the_holder_of_the_killed_case_dies_of_sigkill(self):
        ok, output, (holder, other) = self.run_case_here("killed")
        self.assertTrue(ok, output)
        self.assertEqual((holder.returncode, other.returncode), (-signal.SIGKILL, 0))

    def start_side(self):
        """A lock file side as the script starts it, driven by hand."""
        os.makedirs(os.path.join(self.directory, "r"))
        side = subprocess.Popen([sys.executable, "-B", SCRIPT, self.script.ARGUMENTS_ON_STDIN],
                                stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True)
        self.addCleanup(side.wait)
        self.addCleanup(side.kill)
        self.addCleanup(side.stdout.close)
        self.addCleanup(side.stdin.close)
        arguments = ["--dir", self.directory, "--run", "r", "--worker", "lock", "holder-b"]
        print(json.dumps(arguments), file=side.stdin, flush=True)
        self.assertEqual(json.loads(side.stdout.readline()), "ready")
        return side

    def test_an_idle_side_ends_in_order_when_its_input_ends(self):
        side = self.start_side()
        side.stdin.close()
        self.assertEqual(side.wait(timeout=4), 0)

    def test_a_busy_side_ends_when_its_input_ends(self):
        side = self.start_side()
        self.assertTrue(self.script.LockFile(os.path.join(self.directory, "r"), "a").claim("t", 1)["start"])
        print(json.dumps(["poll_until_free", ["t", 1, 60]]), file=side.stdin, flush=True)
        side.stdin.close()
        self.assertEqual(side.wait(timeout=9), 1)  # Side.close() waits 10 s before it kills

    def test_a_side_ends_when_its_input_ends_while_it_is_still_connecting(self):
        config = os.path.join(self.directory, "config")
        os.mkfifo(config)  # nobody writes it, so the side stays where it connects
        side = subprocess.Popen([sys.executable, "-B", SCRIPT, self.script.ARGUMENTS_ON_STDIN],
                                stdin=subprocess.PIPE, text=True)
        self.addCleanup(side.wait)
        self.addCleanup(side.kill)
        arguments = ["--config", config, "--run", "r", "--worker", "claim", "holder-a"]
        print(json.dumps(arguments), file=side.stdin, flush=True)
        side.stdin.close()
        self.assertEqual(side.wait(timeout=9), 1)

    def test_tally_keeps_the_lines_of_two_starts(self):
        tally = self.script.Tally()
        yes = {"start": True, "state": "start", "left": None, "result": False}
        no = {"start": False, "state": "held", "left": 1.0, "result": False}
        tally.add(0, [yes, no])
        tally.add(1, [yes, yes])
        tally.add(2, [no, no])
        self.assertEqual(tally.starts, {0: 1, 1: 1, 2: 1})
        self.assertEqual(len(tally.kept), 1)
        self.assertIn("round 1", tally.kept[0])


class ScriptTest(RestartCommand, unittest.TestCase):
    def run_script(self, *args, code=0):
        directory = tempfile.TemporaryDirectory(prefix="lock-file-comparison-test-")
        self.addCleanup(directory.cleanup)
        done = subprocess.run(
            [sys.executable, "-B", SCRIPT, "--dir", directory.name, "--case-limit", "20", *args],
            capture_output=True, text=True, timeout=120, cwd=directory.name,
        )
        self.assertEqual(done.returncode, code, done.stdout + done.stderr)
        return done.stdout + done.stderr

    def test_every_case_with_both_lock_file_ways(self):
        out = self.run_script("--ways", "lock,timed", "--rounds", "3", "--ttl", "0.3", "--margin", "0.1",
                              "--give-up", "2")
        self.assertIn("race lock: rounds 3, told to start: none 0, one 3, two 0", out)
        self.assertIn("race timed: rounds 3, told to start: none 0, one 3, two 0", out)
        self.assertIn("expiry lock: rounds 3, told to start: none 3, one 0, two 0", out)
        self.assertIn("expiry timed: rounds 3, told to start: none 0, one 3, two 0", out)
        self.assertIn("killed lock: still not free", out)
        self.assertIn("killed timed: free after", out)
        for case in ("finished", "new_job"):
            for way in ("lock", "timed"):
                line = rf"{case} {way}: told to start: no, result found: yes, answered after \d+\.\d{{4}} s"
                self.assertRegex(out, line)
        self.assertIn("left lock: unknown", out)
        self.assertRegex(out, r"left timed: (60\.0|5[5-9]\.\d) s of 60 s")  # room for a slow machine

    def test_sides_start_behind_a_prefix_that_splits_words_again_like_ssh(self):
        directory = tempfile.TemporaryDirectory(prefix="lock-file-comparison-test-")
        self.addCleanup(directory.cleanup)
        # ssh joins the words of the command with spaces and hands them to a shell on the other host
        other_host = os.path.join(directory.name, "other_host")
        with open(other_host, "w") as file:
            file.write(f'#!/bin/sh\n: > {directory.name}/ran-on-$1\nshift\nexec sh -c "$*"\n')
        os.chmod(other_host, 0o755)
        output = self.run_script("--ways", "lock,timed", "--cases", "race,finished", "--rounds", "3",
                                 "--dir", os.path.join(directory.name, "locks"),
                                 "--side-a", f"{other_host} c2 env SIDE=1", "--side-b", f"{other_host} c3 env SIDE=1",
                                 "--new-job", "restart with several words")
        for host in ("c2", "c3"):
            self.assertTrue(os.path.exists(os.path.join(directory.name, f"ran-on-{host}")), f"no side ran on {host}")
        for way in ("lock", "timed"):
            self.assertIn(f"race {way}: rounds 3, told to start: none 0, one 3, two 0", output)
            self.assertIn(f"finished {way}: told to start: no, result found: yes", output)

    def test_sigterm_closes_the_sides(self):
        directory = tempfile.TemporaryDirectory(prefix="lock-file-comparison-test-")
        self.addCleanup(directory.cleanup)
        record = os.path.join(directory.name, "record")
        with open(record, "w") as file:
            file.write(f'#!/bin/sh\nsleep $2\necho $$ > {directory.name}/pid-$1\nshift 2\nexec "$@"\n')
        os.chmod(record, 0o755)
        script = subprocess.Popen(
            [sys.executable, "-B", SCRIPT, "--dir", directory.name, "--ways", "lock", "--cases", "killed",
             "--give-up", "60", "--side-a", f"{record} a 1", "--side-b", f"{record} b 0"],  # a starts last
            stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
        )
        self.addCleanup(script.wait)
        self.addCleanup(script.kill)
        self.addCleanup(script.stdout.close)

        def pid_of(letter):
            try:
                with open(os.path.join(directory.name, f"pid-{letter}")) as file:
                    return int(file.read() or 0)
            except FileNotFoundError:
                return 0

        def alive(pid):
            return os.path.exists(f"/proc/{pid}")

        deadline = time.monotonic() + 20
        while not (pid_of("a") and pid_of("b")) or alive(pid_of("a")):  # the holder is gone: the other side polls
            self.assertLess(time.monotonic(), deadline, "the killed case did not get to its poll")
            time.sleep(0.01)
        time.sleep(0.5)
        script.terminate()
        self.assertEqual(script.wait(timeout=20), 128 + signal.SIGTERM)
        self.assertFalse(alive(pid_of("b")), "the polling side was left running")

    def test_fewer_than_one_round_is_refused(self):
        for rounds in ("0", "-1"):
            with self.subTest(rounds=rounds):
                out = self.run_script("--ways", "lock", "--cases", "race,expiry", "--rounds", rounds, code=2)
                self.assertIn("--rounds must be at least 1", out)

    def test_relative_paths_are_refused_for_other_hosts(self):
        for option in ("--dir", "--config"):
            with self.subTest(option=option):
                out = self.run_script("--ways", "lock", "--side-a", "ssh c2", option, "relative", code=2)
                self.assertIn("absolute", out)

    def fake_visor(self):
        host = FakeKeeperHost(HOST_BINARY)
        self.addCleanup(host.proc.stdout.close)
        self.addCleanup(host.proc.stdin.close)
        self.addCleanup(host.close)  # runs first: it needs both pipes
        for command in ("replay_enabled 1", "replay_complete 1", "replay_events 0",
                        f"replay_complete_through {time.time_ns() + 3600 * 10**9}"):
            self.assertEqual(host.command(command), "OK")
        return host, ["--ways", "claim", "--rounds", "2", "--visor-port", str(host.port),
                      "--visor-provider", str(host.provider_id), "--query-port", "0"]

    def list_no_answer(self, host):
        """A listing that fails. The helper then takes its new claim as held, and does not ask again for a -2."""
        reply = wire("iQQ", -2, 0, 0) + b"\0"
        self.assertEqual(host.command(f"task_claim_reply ListTaskClaims {reply.hex()}"), "OK")

    def run_claim_cases(self, host, options, cases, new_job, restarted=True, before=None):
        """run_case of each case in this process, so that the fake visor can be told which task to list.

        It lists a task as held for the check that the helper makes after a claim, and for the count of
        claims after the restart command only if `restarted` is false.
        """
        script = load_script()
        directory = tempfile.TemporaryDirectory(prefix="lock-file-comparison-test-")
        self.addCleanup(directory.cleanup)
        argv = [*options, "--dir", directory.name, "--case-limit", "20", "--new-job", new_job]
        args = script.parse_args(argv)
        args.argv, args.run = argv, "r"
        send = script.Side.send

        def told_what_to_list(side, operation, *arguments):
            if operation in ("claim", "known"):
                held = operation == "claim" or not restarted
                claim = (wire_text(args.chronicle) + wire_text(arguments[0]) + wire_text("holder") + wire_text("")
                         + wire_text("request") + wire("QQQBB", 1, 1, 60 * 10**9, 1, 0))
                reply = wire("iQQ", 0, 1, held) + (claim if held else b"") + b"\0"
                self.assertEqual(host.command(f"task_claim_reply ListTaskClaims {reply.hex()}"), "OK")
            if before:
                before(operation)
            send(side, operation, *arguments)

        with mock.patch.object(script.Side, "send", told_what_to_list), mock.patch("builtins.print") as printed:
            results = [script.run_case(args, case, "claim") for case in cases]
        return results, "\n".join(str(call.args[0]) for call in printed.call_args_list)

    def refuse_claims(self, host):
        """From now on the visor answers every ClaimTask with CL_ERR_NOT_EXIST (-2)."""
        reply = wire("iBQ", -2, 0, 0) + wire_text("") + b"\0\0"
        self.assertEqual(host.command(f"task_claim_reply ClaimTask {reply.hex()}"), "OK")

    def test_a_chronicle_that_cannot_be_made_fails_the_case_with_the_status(self):
        host, options = self.fake_visor()
        out = self.run_script(*options, "--cases", "race", "--chronicle", "", code=1)
        self.assertRegex(out, r"race claim: no result\n  failed: CreateChronicle returned status -\d+")

    def test_a_chronicle_that_already_exists_is_used(self):
        script = load_script()
        for status, refused in ((0, False), (-6, False), (-2, True)):
            with self.subTest(status=status):
                module = mock.MagicMock()
                module.Client.return_value.Connect.return_value = 0
                module.Client.return_value.CreateChronicle.return_value = status
                with mock.patch.dict(sys.modules, {"py_chronolog_client": module}):
                    if refused:
                        with self.assertRaisesRegex(RuntimeError, "CreateChronicle returned status -2"):
                            script.TaskClaimWay(script.parse_args([]), "holder")
                    else:
                        script.TaskClaimWay(script.parse_args([]), "holder")

    def test_without_a_file_way_there_is_no_lock_file_folder(self):
        host, options = self.fake_visor()
        directory = tempfile.TemporaryDirectory(prefix="lock-file-comparison-test-")
        self.addCleanup(directory.cleanup)
        locks = os.path.join(directory.name, "locks")
        out = self.run_script(*options, "--cases", "race", "--dir", locks)
        self.assertIn("race claim: rounds 2", out)
        self.assertNotIn("lock files", out)
        self.assertFalse(os.path.exists(locks))

    def test_a_refused_claim_fails_the_race_and_gives_the_status(self):
        host, options = self.fake_visor()
        self.refuse_claims(host)
        out = self.run_script(*options, "--cases", "race", code=1)
        self.assertRegex(out, r"failed: the task claim was refused: status -2 ")

    def test_a_refused_claim_fails_the_case_after_the_holder_has_its_claim(self):
        for case, operation in (("killed", "poll_until_free"), ("finished", "finish")):
            with self.subTest(case=case):
                host, options = self.fake_visor()

                def refuse_at(sent):
                    if sent == operation:
                        self.refuse_claims(host)

                results, out = self.run_claim_cases(host, [*options, "--give-up", "1"], [case], "true",
                                                    before=refuse_at)
                self.assertEqual(results, [False], out)
                self.assertRegex(out, r"failed: the task claim was refused: status -2 ")

    def test_new_job_of_claims_fails_if_the_outcome_record_was_not_written(self):
        host, options = self.fake_visor()
        directory = tempfile.TemporaryDirectory(prefix="lock-file-comparison-test-")
        self.addCleanup(directory.cleanup)
        mark = os.path.join(directory.name, "restarted")

        def no_record(sent):
            if sent == "finish":
                for command in ("record_status -2", "durable_status -2"):
                    self.assertEqual(host.command(command), "OK")

        results, out = self.run_claim_cases(host, options, ["new_job"], f"touch {mark}", before=no_record)
        self.assertEqual(results, [False], out)
        self.assertTrue(os.path.exists(mark), "--new-job did not run")
        self.assertRegex(out, "new_job claim: told to start: .*; the outcome record was not written "
                              r"\(record_missing\)")

    def test_task_claim_way_against_the_fake_visor(self):
        host, options = self.fake_visor()
        directory = tempfile.TemporaryDirectory(prefix="lock-file-comparison-test-")
        self.addCleanup(directory.cleanup)
        mark = os.path.join(directory.name, "restarted")
        results, out = self.run_claim_cases(host, options, ("race", "new_job", "left"), f"touch {mark}")
        self.assertEqual(results, [True] * 3, out)
        self.assertTrue(os.path.exists(mark), "--new-job did not run")
        # the fake visor grants every claim, so both sides are told to start
        self.assertIn("race claim: rounds 2, told to start: none 0, one 0, two 2", out)
        self.assertIn("round 0", out)
        self.assertRegex(out, r"new_job claim: told to start: yes, result found: no, answered after \d+\.\d{4} s; "
                              "the new visor knew 0 claims")
        self.assertIn("left claim: ", out)

    def test_a_restart_command_past_the_time_limit_is_ended_with_its_children(self):
        host, options = self.fake_visor()
        self.list_no_answer(host)
        command, child = self.restart_command()
        out = self.run_script(*options, "--cases", "new_job", "--new-job", command, code=1)
        self.assertTrue(has_ended(child()), "a child of the command was left running")
        self.assertEqual(out.count(ENDED), 1, out)
        self.assertIn("stopped at the time limit of 20 s", out)

    def test_a_signal_ends_the_restart_command_with_its_children(self):
        host, options = self.fake_visor()
        self.list_no_answer(host)
        for number, code in ((signal.SIGTERM, 128 + signal.SIGTERM), (signal.SIGINT, -signal.SIGINT)):
            with self.subTest(signal=number.name), tempfile.TemporaryDirectory() as directory:
                command, child = self.restart_command()
                script = subprocess.Popen(
                    [sys.executable, "-B", SCRIPT, "--dir", directory, *options, "--cases", "new_job",
                     "--new-job", command],
                    stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
                    # a shell without job control starts its background jobs with SIGINT ignored
                    preexec_fn=lambda: signal.signal(signal.SIGINT, signal.default_int_handler))
                self.addCleanup(script.stdout.close)
                self.addCleanup(script.wait)
                self.addCleanup(script.kill)
                pid = child()
                script.send_signal(number)
                out, _ = script.communicate(timeout=30)
                self.assertEqual(script.returncode, code, out)
                self.assertTrue(has_ended(pid), "a child of the command was left running")
                self.assertEqual(out.count(ENDED), 1, out)

    def test_what_a_successful_restart_command_started_goes_on(self):
        host, options = self.fake_visor()
        command, child = self.restart_command(after="true")  # its child goes on
        results, out = self.run_claim_cases(host, options, ["new_job"], command)
        self.assertEqual(results, [True], out)
        self.assertIn("the new visor knew 0 claims", out)
        self.assertNotIn(ENDED, out)
        self.assertFalse(has_ended(child()))

    def test_new_job_of_claims_fails_without_a_command_or_with_the_old_catalog(self):
        host, options = self.fake_visor()
        out = self.run_script(*options, "--cases", "new_job", code=1)
        self.assertIn("new_job claim: not run", out)
        results, out = self.run_claim_cases(host, options, ["new_job"], "true", restarted=False)
        self.assertEqual(results, [False], out)
        self.assertIn("the visor still knew 1 claim", out)

    def test_a_failed_list_of_claims_fails_the_case_and_gives_the_status(self):
        host, options = self.fake_visor()
        reply = wire("iQQ", -7, 0, 0) + b"\0"
        self.assertEqual(host.command(f"task_claim_reply ListTaskClaims {reply.hex()}"), "OK")
        for case in ("new_job", "left"):
            with self.subTest(case=case):
                out = self.run_script(*options, "--cases", case, "--new-job", "true", code=1)
                self.assertIn("failed: ListTaskClaims returned status -7", out)


if __name__ == "__main__":
    SCRIPT, HOST_BINARY = os.path.abspath(sys.argv[1]), os.path.abspath(sys.argv[2])
    del sys.argv[1:3]
    unittest.main()
