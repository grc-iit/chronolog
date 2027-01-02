"""chronolog-claim run against the fake peer."""

import fcntl
import json
import os
import pty
import shlex
import signal
import socket
import subprocess
import sys
import tempfile
import termios
import time
import unittest
from pathlib import Path

import py_chronolog_client as m
import side_by_side
from py_client_gil_test import free_loopback_port
from py_client_task_claim_test import FakeKeeperHost, wire, wire_text
from side_by_side import full_pipe, state_of

CLI, HOST = sys.argv[1:3]
del sys.argv[1:3]

TASK = "melt/t=1350"
TARGET = wire_text("chron") + wire_text(TASK)
NUMBER = 1798765432
SECOND = 1_000_000_000
HELD, DONE, FAILED, RELEASED, EXPIRED = 1, 2, 3, 4, 6
NO_ANSWER = -23
MARKER = "CLAIM_RUN_TEST"
# Long enough for a busy host. Nothing waits this long when it works.
PATIENCE = 60
# A command that goes on until the test makes the file.
UNTIL_END = "while [ ! -e end ]; do sleep 0.02; done; exit 3"


def claim(state=HELD, left=3600, number=NUMBER, now=None):
    now = now or time.time_ns()
    return (
        TARGET + wire_text("worker") + wire_text("job 42") + wire_text("request")
        + wire("QQQB", number, now - SECOND, now + int(left * SECOND), state) + b"\0"
    )


def reply(status, current=b""):
    return wire("iBQ", status, False, time.time_ns()) + wire_text("") + wire("B", bool(current)) + current + b"\0"


def claims(*entries, status=0):
    return wire("iQQ", status, time.time_ns(), len(entries)) + b"".join(entries) + b"\0"


def cases(**named):
    """Makes one test of each case. Each then has its own visor and directory and can run beside the others."""
    def decorate(test):
        test.cases = named
        return test
    return decorate


def split_cases(test_class):
    for name, test in list(vars(test_class).items()):
        if named := getattr(test, "cases", None):
            delattr(test_class, name)
            for case, values in named.items():
                setattr(test_class, f"{name}_{case}", lambda self, test=test, values=values: test(self, *values))
    return test_class


# The answers to an extension that do not say who holds the task: an error or a refusal.
NO_HOLDER = {f"status_{-status}": (status,) for status in (-1, -2, -30, -9)}


@split_cases
class ClaimRunTest(unittest.TestCase):
    def setUp(self):
        self.work = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="claim-run-")))
        self.host = FakeKeeperHost(HOST)
        self.addCleanup(self.host.close)
        self.config = self.write_config("client.json", self.host.port)
        self.host_reply("ListTaskClaims", claims(claim()))
        self.addCleanup(self.end_processes)

    def write_config(self, name, port, control_ms=2000):
        client = {
            "VisorClientPortalService": {
                "rpc": {"service_ip": "127.0.0.1", "service_base_port": port,
                        "service_provider_id": self.host.provider_id},
            },
            "RpcPolicy": {"control_ms": control_ms, "attempt_ms": control_ms, "startup_ms": control_ms,
                          "shutdown_ms": 2000},
            "Monitoring": {"monitor": {"type": "console", "level": "debug", "flushlevel": "debug"}},
        }
        path = self.work / name
        path.write_text(json.dumps({"chrono_client": client}))
        return str(path)

    def survivors(self):
        """The live processes this test started, found by the environment they inherit."""
        mine = f"{MARKER}={self.work}".encode()
        found = []
        for entry in Path("/proc").iterdir():
            if not entry.name.isdigit():
                continue
            try:
                if mine in (entry / "environ").read_bytes().split(b"\0") and state_of(entry.name) not in "ZX":
                    found.append(int(entry.name))
            except OSError:
                pass
        return found

    def end_processes(self):
        end = time.monotonic() + PATIENCE
        while (pids := self.survivors()) and time.monotonic() < end:
            for pid in pids:
                try:
                    os.kill(pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
            time.sleep(0.02)

    def wait_for(self, condition, what):
        end = time.monotonic() + PATIENCE
        while not (value := condition()):
            if time.monotonic() >= end or (self.proc.poll() is not None and not condition()):
                self.fail(f"{what} did not happen; standard error:\n{self.errors()}")
            time.sleep(0.02)
        return value

    def wait_ended(self):
        end = time.monotonic() + PATIENCE
        while self.survivors():
            self.assertLess(time.monotonic(), end, "processes are left")
            time.sleep(0.02)

    def file(self, name):
        path = self.work / name
        return path.read_text() if path.exists() else ""

    def errors(self):
        return self.file("stderr")

    def host_command(self, line):
        self.assertEqual(self.host.command(line), "OK")

    def host_reply(self, rpc, data):
        self.host_command(f"task_claim_reply {rpc} {data.hex() if data else '-'}")

    def freeze_visor(self):
        """Stops the peer's process, so that no call gets an answer. Returns what lets it go on."""
        peer, = Path(f"/proc/{self.host.proc.pid}/task/{self.host.proc.pid}/children").read_text().split()
        os.kill(int(peer), signal.SIGSTOP)

        def thaw():
            os.kill(int(peer), signal.SIGCONT)

        self.addCleanup(thaw)
        return thaw

    def request(self, rpc):
        return bytes.fromhex(self.host.command(f"task_claim_request {rpc}"))[8:]

    def arguments(self, command, *options, until=None, seconds=3600, check_every=1):
        until = until or time.time_ns() + 3600 * SECOND
        return [CLI, "run", "--task", TASK, "--number", str(NUMBER), "--seconds", str(seconds), "--until", str(until),
                "--check-every", str(check_every), "--kill-after", "1", *options, "--", *command]

    def environment(self, config=None):
        env = dict(os.environ, CHRONOLOG_CLIENT_CONF=config or self.config, CHRONOLOG_CHRONICLE="chron")
        env[MARKER] = str(self.work)
        env.pop("LD_PRELOAD", None)
        return env

    def start(self, *command, options=(), until=None, config=None, check_every=1, **popen):
        errors = popen.pop("stderr", None)
        with open(self.work / "stdout", "wb") as out, open(self.work / "stderr", "wb") as err:
            proc = subprocess.Popen(
                self.arguments(command, *options, until=until, check_every=check_every),
                cwd=self.work, env=self.environment(config),
                stdin=popen.pop("stdin", subprocess.DEVNULL), stdout=out, stderr=err if errors is None else errors,
                start_new_session=True, **popen,
            )
        self.proc = proc
        self.addCleanup(proc.wait)
        self.addCleanup(self.end_processes)
        return proc

    def finish(self, proc, code):
        self.assertEqual(proc.wait(PATIENCE), code, self.errors())

    def children(self, proc):
        """The command, the process that writes the messages and, if there is one, a call to the visor."""
        return [int(pid) for pid in Path(f"/proc/{proc.pid}/task/{proc.pid}/children").read_text().split()]

    def stop_call(self, proc):
        """Stops the call to a frozen visor, so that it does not end by itself."""
        call = self.wait_for(lambda: self.children(proc)[2:], "the call")[0]
        os.kill(call, signal.SIGSTOP)
        return call

    def start_unconfirmed(self, script, check_every=1):
        """Starts the command with a frozen visor. Set what the visor is to say later before this."""
        thaw = self.freeze_visor()
        # The margin of 30 s and time for one try, which lasts 2 s here.
        self.until = time.time_ns() + int(34.8 * SECOND)
        proc = self.start("bash", "-c", "echo > ran; " + script, until=self.until, check_every=check_every)
        self.wait_for(lambda: (self.work / "ran").exists(), "the start of the command")
        thaw()
        return proc

    def run_shell(self, code, script, **kwargs):
        proc = self.start("bash", "-c", script, **kwargs)
        self.finish(proc, code)
        return proc

    def records(self):
        """The outcome records the peer holds, read back with playback."""
        self.host_command("playback_saved 1")
        count = int(self.host.command("counts").split()[-1])
        if not count:
            return []
        client = m.Client(m.ClientPortalServiceConf("ofi+tcp", "127.0.0.1", self.host.port, self.host.provider_id),
                          m.ClientQueryServiceConf("ofi+tcp", "127.0.0.1", free_loopback_port(), 75))
        self.assertEqual(client.Connect(), 0)
        try:
            status, handle = client.AcquireStory("chron", "task.outcomes")
            self.assertEqual(status, 0)
            events = m.EventList()
            self.assertEqual(handle.playback(count, events), 0)
            return list(events)
        finally:
            client.Disconnect()

    def check_outcome(self, error_type=None, text=None):
        record, = self.records()
        attributes = {"task.name": TASK, "task.claim_number": str(NUMBER)}
        if error_type:
            attributes["error.type"] = error_type
        self.assertEqual((record.kind(), record.actor(), record.attributes()),
                         ("task.failed" if error_type else "task.done", "worker", attributes))
        self.assertEqual(record.log_record(), text or ("failed" if error_type else "done"))
        result = (wire_text("chron") + wire_text("task.outcomes")
                  + wire("QQI", record.time(), record.client_id(), record.index()))
        self.assertEqual(self.request("FinishTaskClaim"),
                         TARGET + wire("QBB", NUMBER, FAILED if error_type else DONE, True) + result + b"\0")

    def check_no_outcome(self):
        self.assertEqual(self.request("FinishTaskClaim"), b"")
        self.assertEqual(self.host.command("counts"), "COUNTS 0 0 0")

    # The outcome and the exit code

    def test_success(self):
        proc = self.start("bash", "-c", "cat; echo to-stderr >&2", options=("--text", "out.dat"),
                          stdin=subprocess.PIPE)
        proc.stdin.write(b"through\n")
        proc.stdin.close()
        self.finish(proc, 0)
        self.assertEqual(self.file("stdout"), "through\n")
        self.assertIn("to-stderr\n", self.errors())
        self.assertEqual(self.request("ExtendTaskClaim"), TARGET + wire("QQB", NUMBER, 3600, False))
        self.check_outcome(text="out.dat")

    def test_exit_code(self):
        self.run_shell(3, "exit 3")
        self.check_outcome("exit:3")

    def test_signal(self):
        self.run_shell(128 + 9, "kill -KILL $$")
        self.check_outcome("signal:9")

    def test_command_missing(self):
        self.finish(self.start("./missing\n"), 127)
        self.assertIn("chronolog-claim run: Cannot start ./missing\\n:", self.errors())
        self.check_outcome("exit:127")

    def test_command_not_executable(self):
        (self.work / "plain").write_text("text")
        self.finish(self.start("./plain"), 126)
        self.check_outcome("exit:126")

    def test_outcome_does_not_wait_for_background_children(self):
        self.run_shell(0, "sleep 1000 & echo $! > child")
        self.assertIn(int(self.file("child")), self.survivors())
        self.check_outcome()

    def test_finish_is_repeated_with_the_same_record(self):
        self.host_reply("FinishTaskClaim", reply(NO_ANSWER))
        proc = self.start("bash", "-c", "exit 3")
        self.wait_for(lambda: "trying to save its outcome" in self.errors(), "the first finish")
        self.assertIsNone(proc.poll())
        self.host_reply("FinishTaskClaim", b"")
        self.finish(proc, 3)
        self.check_outcome("exit:3")

    def test_finish_refused_keeps_the_exit_code(self):
        self.host_reply("FinishTaskClaim", reply(-9))
        self.run_shell(3, "exit 3")
        self.assertIn("not saved", self.errors())

    # Losing the claim

    def lose(self, proc, code=118):
        self.host_reply("ListTaskClaims", claims(claim(number=NUMBER + 1)))
        self.finish(proc, code)
        self.assertEqual(self.survivors(), [])

    def test_lost_claim_ends_the_group(self):
        script = "(trap '' TERM; echo > child; while :; do sleep 0.1; done) & trap 'echo > got-term; exit 0' TERM; wait"
        proc = self.start("bash", "-c", script)
        self.wait_for(lambda: (self.work / "child").exists(), "the grandchild")
        self.lose(proc)
        self.assertTrue((self.work / "got-term").exists())
        self.check_no_outcome()

    def test_lost_claim_ends_a_stopped_command(self):
        proc = self.start("bash", "-c", "trap 'echo > got-term; exit 0' TERM; echo $$ > pid; kill -STOP $$; sleep 1000")
        self.wait_for(lambda: self.file("pid") and state_of(self.file("pid").strip()) == "T", "the stop")
        self.lose(proc)
        self.assertTrue((self.work / "got-term").exists())
        self.check_no_outcome()

    def test_released_claim_is_lost(self):
        proc = self.start("sleep", "1000")
        self.wait_for(lambda: self.request("ListTaskClaims"), "a check")
        self.host_reply("ListTaskClaims", claims(claim(RELEASED)))
        self.finish(proc, 118)
        self.check_no_outcome()

    # -3 with a task claim comes from a new catalog, in which someone else holds the task.
    @cases(replaced=(-36, None, False), replaced_after_a_record=(-36, None, True),
           held_by_another=(-3, NUMBER + 1, False), held_by_another_after_a_record=(-3, NUMBER + 1, True))
    def test_claim_lost_when_the_command_has_ended(self, status, holder, record_written):
        lost = reply(status, claim(number=holder) if holder else b"")
        self.host_reply("FinishTaskClaim", reply(NO_ANSWER) if record_written else lost)
        proc = self.start("bash", "-c", "(trap '' TERM; echo > child; while :; do sleep 0.1; done) & "
                                        "while [ ! -e child ]; do sleep 0.02; done; exit 3")
        if record_written:
            self.wait_for(lambda: "trying to save its outcome" in self.errors(), "the first finish")
            self.host_reply("FinishTaskClaim", lost)
        self.finish(proc, 3)
        self.assertEqual(self.survivors(), [])

    def test_finish_of_an_unknown_number_leaves_background_children(self):
        self.host_reply("FinishTaskClaim", reply(-3))
        self.run_shell(3, "sleep 1000 & echo $! > child; exit 3")
        self.assertIn("not saved", self.errors())
        self.assertIn(int(self.file("child")), self.survivors())

    def test_lost_claim_ends_a_child_with_a_newline_in_its_name(self):
        script = (
            "import ctypes, os, signal, time\n"
            "if os.fork():\n"
            "    signal.signal(signal.SIGTERM, lambda *_: os._exit(0))\n"
            "else:\n"
            "    signal.signal(signal.SIGTERM, signal.SIG_IGN)\n"
            "    ctypes.CDLL(None).prctl(15, b'a\\n) Z b', 0, 0, 0)\n"
            "    open('child', 'w').close()\n"
            "while True:\n"
            "    time.sleep(0.1)\n"
        )
        proc = self.start(sys.executable, "-c", script)
        self.wait_for(lambda: (self.work / "child").exists(), "the grandchild")
        self.lose(proc)

    def test_child_in_its_own_session_is_left(self):
        proc = self.start("bash", "-c", "setsid sleep 1000 & echo $! > child; sleep 1000")
        self.wait_for(lambda: self.file("child"), "the grandchild")
        child = int(self.file("child"))
        self.wait_for(lambda: os.getsid(child) == child, "the session")
        self.host_reply("ListTaskClaims", claims(claim(number=NUMBER + 1)))
        self.finish(proc, 118)
        self.assertEqual(self.survivors(), [child])

    # The visor does not answer, or does not know the claim

    def test_time_ends_without_an_answer(self):
        self.host_reply("ExtendTaskClaim", reply(0, claim(left=3)))
        self.host_reply("ListTaskClaims", claims(status=-22))
        started = time.monotonic()
        self.run_shell(119, "echo > ran; sleep 1000")
        self.assertGreaterEqual(time.monotonic() - started, 3)
        self.assertTrue((self.work / "ran").exists())
        self.check_no_outcome()

    def test_no_visor_until_the_time_ends(self):
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as unavailable:
            unavailable.bind(("127.0.0.1", 0))
            config = self.write_config("unavailable.json", unavailable.getsockname()[1])
            until = time.time_ns() + int(34.8 * SECOND)
            proc = self.start("bash", "-c", "echo > ran; sleep 1000", until=until, config=config)
            self.wait_for(lambda: (self.work / "ran").exists(), "the start of the command")
            self.finish(proc, 119)
            self.assertGreaterEqual(time.time_ns(), until)

    def test_visor_comes_back(self):
        thaw = self.freeze_visor()
        proc = self.start("bash", "-c", "echo > ran; while [ ! -e end ]; do sleep 0.02; done",
                          until=time.time_ns() + int(34.8 * SECOND))
        self.wait_for(lambda: (self.work / "ran").exists(), "the start of the command")
        self.assertEqual(self.request("ExtendTaskClaim"), b"")
        thaw()
        self.wait_for(lambda: self.request("ListTaskClaims"), "a check after the extension")
        self.assertEqual(self.request("ExtendTaskClaim"), TARGET + wire("QQB", NUMBER, 3600, False))
        (self.work / "end").touch()
        self.finish(proc, 0)
        self.check_outcome()

    @cases(replaced=(-36, None), held_by_another=(-3, NUMBER + 1))
    def test_unconfirmed_claim_turns_out_lost(self, status, holder):
        self.host_reply("ExtendTaskClaim", reply(status, claim(number=holder) if holder else b""))
        self.finish(self.start_unconfirmed("sleep 1000"), 118)
        self.check_no_outcome()
        # The answer to the extension says enough.
        self.assertEqual(self.request("ListTaskClaims"), b"")

    def test_unconfirmed_claim_turns_out_unknown(self):
        self.host_reply("ExtendTaskClaim", reply(-3))
        proc = self.start_unconfirmed("sleep 1000")
        self.wait_for(lambda: self.request("ExtendTaskClaim"), "a check")
        time.sleep(1.5)
        self.assertIsNone(proc.poll())
        self.assertEqual(self.request("ListTaskClaims"), b"")
        self.host_reply("ExtendTaskClaim", reply(-36))
        self.finish(proc, 118)

    # Its own number: the command goes on, and its outcome replaces the earlier one.

    def test_claim_finished_by_its_number_goes_on(self):
        self.host_reply("ListTaskClaims", claims(claim(DONE)))
        proc = self.start("bash", "-c", "while [ ! -e end ]; do sleep 0.02; done; exit 3")
        self.wait_for(lambda: self.request("ListTaskClaims"), "a check")
        time.sleep(1.5)
        (self.work / "end").touch()
        self.finish(proc, 3)
        self.check_outcome("exit:3")

    @cases(done=(-34, DONE), failed=(-35, FAILED))
    def test_unconfirmed_claim_finished_by_its_number_goes_on(self, status, state):
        self.host_reply("ExtendTaskClaim", reply(status, claim(state)))
        self.host_reply("ListTaskClaims", claims(claim(state)))
        proc = self.start_unconfirmed(UNTIL_END)
        # Saving the outcome asks the list too, so look before the command ends.
        self.wait_for(lambda: self.request("ListTaskClaims"), "a check after the extension")
        time.sleep(1.5)
        (self.work / "end").touch()
        self.finish(proc, 3)
        self.check_outcome("exit:3")

    # After a start without confirmation the visor can answer the extension
    # without saying who holds the task: an error (-1) or a refusal.

    @cases(**NO_HOLDER)
    def test_extension_without_a_holder_and_another_holder(self, status):
        self.host_reply("ExtendTaskClaim", reply(status))
        self.host_reply("ListTaskClaims", claims(claim(number=NUMBER + 1)))
        proc = self.start_unconfirmed("sleep 1000")
        started = time.monotonic()
        self.finish(proc, 118)
        # Not only when the time of the task claim is over, in 30 s.
        self.assertLess(time.monotonic() - started, 20)
        self.check_no_outcome()

    @cases(**NO_HOLDER)
    def test_extension_without_a_holder_and_the_own_claim_ran_out(self, status):
        self.host_reply("ExtendTaskClaim", reply(status))
        self.host_reply("ListTaskClaims", claims(claim(EXPIRED, left=-1)))
        proc = self.start_unconfirmed(UNTIL_END)
        self.wait_for(lambda: self.request("ListTaskClaims"), "a look at the list")
        time.sleep(1.5)
        (self.work / "end").touch()
        self.finish(proc, 3)
        self.check_outcome("exit:3")

    # A visor that is shutting down answers -27, which says nothing about the task.

    def test_visor_that_shuts_down_before_the_start(self):
        self.host_reply("ExtendTaskClaim", reply(-27))
        proc = self.start("bash", "-c", "echo > ran; exit 3")
        self.wait_for(lambda: self.request("ExtendTaskClaim"), "a try to confirm")
        time.sleep(1.5)
        self.assertIsNone(proc.poll())
        self.assertFalse((self.work / "ran").exists())
        self.host_reply("ExtendTaskClaim", b"")
        self.host_reply("ListTaskClaims", claims(claim()))
        self.finish(proc, 3)
        self.assertTrue((self.work / "ran").exists())
        self.check_outcome("exit:3")

    def test_visor_that_shuts_down_after_an_unconfirmed_start(self):
        self.host_reply("ExtendTaskClaim", reply(-27))
        self.host_reply("ListTaskClaims", claims(status=-27))
        proc = self.start_unconfirmed("sleep 1000")
        self.wait_for(lambda: self.request("ExtendTaskClaim"), "a check")
        time.sleep(1.5)
        self.assertIsNone(proc.poll())
        self.assertEqual(self.request("ListTaskClaims"), b"")
        # The restarted visor is asked for the extension again.
        self.host_reply("ExtendTaskClaim", reply(-36))
        self.finish(proc, 118)
        self.check_no_outcome()

    def test_list_is_asked_in_the_same_check(self):
        # The only check comes when --until is over. It must end with the answer of the list.
        self.host_reply("ExtendTaskClaim", reply(-2))
        self.host_reply("ListTaskClaims", claims(claim(EXPIRED, left=-1)))
        proc = self.start_unconfirmed(UNTIL_END, check_every=1000)
        self.wait_for(lambda: self.request("ListTaskClaims"), "a look at the list")
        self.assertGreaterEqual(time.time_ns(), self.until)
        time.sleep(1.5)
        (self.work / "end").touch()
        self.finish(proc, 3)
        self.check_outcome("exit:3")

    def test_extension_without_a_holder_and_no_list(self):
        self.host_reply("ExtendTaskClaim", reply(-2))
        self.host_reply("ListTaskClaims", claims(status=-22))
        proc = self.start_unconfirmed("sleep 1000")
        self.wait_for(lambda: self.request("ListTaskClaims"), "a look at the list")
        self.finish(proc, 119)
        self.assertGreaterEqual(time.time_ns(), self.until)
        self.check_no_outcome()

    @cases(status_1=(-1,), status_2=(-2,))
    def test_extension_without_a_holder_is_tried_again(self, status):
        self.host_reply("ExtendTaskClaim", reply(status))
        proc = self.start_unconfirmed("sleep 1000")
        self.wait_for(lambda: self.request("ListTaskClaims"), "a look at the list")
        # The list still shows the own task claim, so only an extension can find this.
        self.host_reply("ExtendTaskClaim", reply(-36))
        self.finish(proc, 118)

    def test_list_is_used_after_a_late_extension(self):
        self.host_reply("ExtendTaskClaim", reply(-1))
        self.host_reply("ListTaskClaims", claims(status=-22))
        proc = self.start_unconfirmed(UNTIL_END)
        self.wait_for(lambda: self.request("ListTaskClaims"), "a look at the list")
        self.assertNotIn("The command goes on until", self.errors())
        self.host_reply("ExtendTaskClaim", b"")
        # run says this when a check gets no answer after one that did. So the
        # extension succeeded, and the next check asked the list.
        self.wait_for(lambda: "The command goes on until" in self.errors(), "a check after the extension")
        self.host_reply("ExtendTaskClaim", reply(-36))
        self.host_reply("ListTaskClaims", claims(claim()))
        time.sleep(1.5)
        (self.work / "end").touch()
        self.finish(proc, 3)
        self.check_outcome("exit:3")

    # -3: the new catalog does not have the chronicle either.
    @cases(no_claim=(0,), no_chronicle=(-3,))
    def test_unknown_number_goes_on_until_the_time_ends(self, status):
        self.host_reply("ExtendTaskClaim", reply(0, claim(left=4)))
        self.host_reply("ListTaskClaims", claims(status=status))
        started = time.monotonic()
        self.run_shell(119, "sleep 1000")
        self.assertGreaterEqual(time.monotonic() - started, 4)
        self.assertIn("does not know the task claim", self.errors())

    def test_a_longer_time_counts(self):
        # The extension reaches beyond --until, and someone extends the task claim further.
        self.host_reply("ExtendTaskClaim", reply(0, claim(left=2)))
        self.host_reply("ListTaskClaims", claims(claim(left=5)))
        started = time.monotonic()
        proc = self.start("sleep", "1000", until=time.time_ns() + 1 * SECOND)
        self.wait_for(lambda: self.request("ListTaskClaims"), "a check")
        time.sleep(1.5)
        self.host_reply("ListTaskClaims", claims(status=-22))
        self.finish(proc, 119)
        self.assertGreaterEqual(time.monotonic() - started, 5)

    def test_unknown_number_and_another_holder(self):
        self.host_reply("ListTaskClaims", claims())
        proc = self.start("sleep", "1000")
        self.wait_for(lambda: self.request("ListTaskClaims"), "a check")
        self.assertIsNone(proc.poll())
        self.lose(proc)

    def test_goes_on_after_the_time_while_the_visor_answers(self):
        self.host_reply("ExtendTaskClaim", reply(0, claim(left=1)))
        self.host_reply("ListTaskClaims", claims(claim(EXPIRED, left=-1)))
        self.run_shell(0, "sleep 4")
        self.check_outcome()

    # Between two checks that lie far apart the time of the task claim can end.

    def test_time_ends_long_before_the_next_check(self):
        self.host_reply("ExtendTaskClaim", reply(0, claim(left=4)))
        started = time.monotonic()
        proc = self.start("bash", "-c", "echo > ran; sleep 1000", check_every=1000)
        self.wait_for(lambda: (self.work / "ran").exists(), "the start of the command")
        # The visor has confirmed the task claim and says nothing from now on.
        self.freeze_visor()
        self.finish(proc, 119)
        seconds = time.monotonic() - started
        self.assertGreaterEqual(seconds, 4)
        # The question at the end waits 2 s for an answer.
        self.assertLess(seconds, 20)
        self.assertEqual(self.survivors(), [])

    def test_goes_on_long_before_the_next_check_if_the_visor_answers(self):
        self.host_reply("ExtendTaskClaim", reply(0, claim(left=2)))
        self.host_reply("ListTaskClaims", claims(claim(EXPIRED, left=-1)))
        proc = self.start("bash", "-c", "echo > ran; " + UNTIL_END, check_every=1000)
        self.wait_for(lambda: (self.work / "ran").exists(), "the start of the command")
        self.wait_for(lambda: self.request("ListTaskClaims"), "a check at the end of the time")
        time.sleep(4)
        self.assertIsNone(proc.poll())
        self.assertEqual(self.host.command("task_claim_calls ListTaskClaims"), "1")
        (self.work / "end").touch()
        self.finish(proc, 3)
        self.check_outcome("exit:3")

    def test_a_slow_connect_does_not_shorten_the_claim(self):
        config = self.write_config("patient.json", self.host.port, control_ms=6000)
        for command in ("connect_delay_ms 3000", "delay_connect 1"):
            self.host_command(command)
        self.host_reply("ExtendTaskClaim", reply(0, claim(left=2.9)))
        proc = self.start("bash", "-c", "echo > ran; exit 3", config=config)
        self.finish(proc, 3)
        self.assertTrue((self.work / "ran").exists())

    # The command shares standard error with run and can fill it.

    def full_pipe(self):
        """The write end of a pipe that is full and that nobody reads."""
        reader, writer = full_pipe()
        self.addCleanup(os.close, reader)
        self.addCleanup(os.close, writer)
        return writer

    # Writes a file for SIGTERM and goes on. bash must not report the end of sleep to the full pipe.
    STUBBORN = "exec 2>/dev/null; trap 'echo > got-term' TERM; echo > ran; while :; do sleep 0.1; done"

    def test_full_standard_error_and_a_takeover(self):
        pipe = self.full_pipe()
        proc = self.start("bash", "-c", self.STUBBORN, stderr=pipe)
        self.wait_for(lambda: (self.work / "ran").exists(), "the start of the command")
        self.host_reply("ListTaskClaims", claims(claim(number=NUMBER + 1)))
        started = time.monotonic()
        self.finish(proc, 118)
        # A second until the next check and one of --kill-after, and time for a busy host.
        self.assertLess(time.monotonic() - started, 20)
        self.assertTrue((self.work / "got-term").exists())
        self.assertEqual(self.survivors(), [])
        # run has not changed how the command writes.
        self.assertTrue(os.get_blocking(pipe))
        self.check_no_outcome()

    def test_full_standard_error_and_a_claim_lost_at_the_end(self):
        self.host_reply("FinishTaskClaim", reply(-36))
        script = f"({self.STUBBORN}) & while [ ! -e ran ]; do sleep 0.02; done; exit 3"
        started = time.monotonic()
        self.finish(self.start("bash", "-c", script, stderr=self.full_pipe()), 3)
        self.assertLess(time.monotonic() - started, 20)
        self.assertTrue((self.work / "got-term").exists())
        self.assertEqual(self.survivors(), [])

    def test_full_standard_error_and_a_silent_visor(self):
        self.host_reply("ListTaskClaims", claims(status=-22))
        proc = self.start("bash", "-c", "echo > ran; " + UNTIL_END, stderr=self.full_pipe())
        self.wait_for(lambda: self.request("ListTaskClaims"), "a check")
        # run has something to say after this check. It must ask again all the same.
        time.sleep(1.5)
        self.host_reply("ListTaskClaims", claims(claim(number=NUMBER + 1)))
        self.finish(proc, 118)

    def test_full_standard_error_and_the_outcome(self):
        proc = self.start("bash", "-c", "exit 3", stderr=self.full_pipe())
        self.finish(proc, 3)
        self.check_outcome("exit:3")

    @cases(missing=("./missing", 127), not_executable=("./plain", 126))
    def test_full_standard_error_and_a_command_that_cannot_start(self, command, code):
        (self.work / "plain").write_text("text")
        self.finish(self.start(command, stderr=self.full_pipe()), code)
        self.check_outcome(f"exit:{code}")

    def test_command_with_a_long_name_and_little_space_in_standard_error(self):
        reader, writer = full_pipe()
        self.addCleanup(os.close, reader)
        self.addCleanup(os.close, writer)
        # Space for 4096 bytes. What the client library logs must not use it.
        os.read(reader, 4096)
        config = json.loads(Path(self.config).read_text())
        config["chrono_client"]["Monitoring"]["monitor"].update(level="critical", flushlevel="critical")
        (self.work / "quiet.json").write_text(json.dumps(config))
        proc = self.start("./" + "x" * 5000, stderr=writer, config=str(self.work / "quiet.json"))
        self.finish(proc, 126)
        self.check_outcome("exit:126")

    def test_command_missing_with_a_socket_as_standard_error(self):
        # Services of systemd have that.
        reader, writer = socket.socketpair()
        with reader:
            with writer:
                proc = self.start("./missing", stderr=writer)
            self.finish(proc, 127)
            with reader.makefile(errors="replace") as messages:
                self.assertIn("chronolog-claim run: Cannot start ./missing:", messages.read())

    # Not started

    def test_not_started(self):
        for status, code in ((-36, 116), (-34, 116), (-3, 116), (-2, 116), (-1, 117)):
            with self.subTest(status=status):
                # Before the start, a task that is finished refuses, whoever finished it.
                own = claim(DONE) if status == -34 else b""
                self.host_reply("ExtendTaskClaim", reply(status, own))
                self.run_shell(code, "echo > ran")
                self.assertFalse((self.work / "ran").exists())
                self.assertIn("chronolog-claim run:", self.errors())
        self.assertEqual(self.survivors(), [])
        self.check_no_outcome()

    def test_signal_before_the_start(self):
        self.freeze_visor()
        for number in (signal.SIGTERM, signal.SIGINT, signal.SIGUSR1):
            with self.subTest(signal=number):
                proc = self.start("bash", "-c", "echo > ran")
                waiting = self.wait_for(lambda: self.children(proc), "the fork")[0]
                # run ends the process that waits. It must not depend on that process going on.
                os.kill(waiting, signal.SIGSTOP)
                proc.send_signal(number)
                self.finish(proc, 128 + number)
                self.assertEqual(self.survivors(), [])
                self.assertFalse((self.work / "ran").exists())
        self.check_no_outcome()

    def test_wrong_use(self):
        good = self.arguments(["true"])
        number = ("--task", TASK, "--number", "1", "--until", "1", "--", "true")
        for field, args in (
            ("--json", [*good[:2], "--json", *good[2:]]),
            ("--number", [CLI, "run", "--task", TASK, "--until", "1", "--", "true"]),
            ("--until", [CLI, "run", "--task", TASK, "--number", "1", "--", "true"]),
            ("--check-every", [*good[:2], "--check-every=0", *number]),
            ("--kill-after", [*good[:2], "--kill-after=1x", *number]),
            ("needs a command", good[:-1]),
            ("needs a command", good[:-2]),
            ("--config", [*good[:2], "--config", "missing.json", *good[2:]]),
        ):
            with self.subTest(args=args):
                proc = subprocess.run(args, cwd=self.work, env=self.environment(), text=True, capture_output=True,
                                      timeout=PATIENCE)
                self.assertEqual((proc.returncode, proc.stdout), (115, ""), proc.stderr)
                self.assertIn("chronolog-claim run: ", proc.stderr)
                self.assertIn(field, proc.stderr)
        self.check_no_outcome()

    def test_options_of_the_command_are_its_own(self):
        self.finish(self.start("echo", "--help", "--json", "--"), 0)
        self.assertEqual(self.file("stdout"), "--help --json --\n")

    # Processes

    def test_descriptors_and_signals_of_the_command(self):
        script = (
            "import os, signal\n"
            "fds = map(int, os.listdir('/proc/self/fd'))\n"
            "print([fd for fd in fds if fd > 2 and os.path.exists(f'/proc/self/fd/{fd}')])\n"
            "print(sorted(signal.pthread_sigmask(signal.SIG_BLOCK, [])), os.getpgrp() == os.getpid())\n"
        )
        self.finish(self.start(sys.executable, "-c", script), 0)
        self.assertEqual(self.file("stdout"), "[]\n[] True\n")

    def test_scheduler_signal(self):
        proc = self.start("bash", "-c", "echo > ran; exec sleep 1000")
        self.wait_for(lambda: (self.work / "ran").exists(), "the start of the command")
        proc.send_signal(signal.SIGTERM)
        self.finish(proc, 128 + 15)
        self.check_outcome("signal:15")

    def test_signals_are_passed_on(self):
        names = ("TERM", "INT", "HUP", "QUIT", "USR1", "USR2")
        traps = "".join(f"trap 'echo {name} >> got' {name}; " for name in names)
        proc = self.start("bash", "-c", traps + "echo > ran; while [ ! -e end ]; do sleep 0.02; done; exit 4")
        self.wait_for(lambda: (self.work / "ran").exists(), "the start of the command")
        for name in names:
            proc.send_signal(getattr(signal, "SIG" + name))
            self.wait_for(lambda: name in self.file("got").split(), name)
        # run does not end a command that goes on after SIGTERM and SIGINT.
        self.assertIsNone(proc.poll())
        (self.work / "end").touch()
        self.finish(proc, 4)
        self.check_outcome("exit:4")

    def test_signal_during_a_check(self):
        proc = self.start("bash", "-c", "trap 'echo > got' USR1; echo > ran; while :; do sleep 0.02; done")
        self.wait_for(lambda: (self.work / "ran").exists(), "the start of the command")
        self.freeze_visor()
        call = self.stop_call(proc)
        proc.send_signal(signal.SIGUSR1)
        self.wait_for(lambda: (self.work / "got").exists(), "the signal")
        # The call would last 11 s.
        self.assertIn(call, self.children(proc))

    def test_signal_while_the_outcome_is_saved(self):
        self.host_reply("FinishTaskClaim", reply(NO_ANSWER))
        proc = self.start("bash", "-c", "exit 3")
        self.wait_for(lambda: "trying to save its outcome" in self.errors(), "the first finish")
        proc.send_signal(signal.SIGTERM)
        time.sleep(1.5)
        self.assertIsNone(proc.poll())
        self.host_reply("FinishTaskClaim", b"")
        self.finish(proc, 3)
        self.check_outcome("exit:3")

    def test_missing_command_with_a_closed_standard_error(self):
        reader, writer = os.pipe()
        os.close(reader)
        try:
            proc = subprocess.Popen(self.arguments(["./missing"]), cwd=self.work, env=self.environment(),
                                    stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=writer)
        finally:
            os.close(writer)
        self.addCleanup(self.end_processes)
        self.assertEqual(proc.wait(PATIENCE), 127)
        self.check_outcome("exit:127")

    def test_ignored_signal_stays_ignored(self):
        proc = self.start("bash", "-c", "echo > ran; while [ ! -e end ]; do sleep 0.02; done",
                          preexec_fn=lambda: signal.signal(signal.SIGHUP, signal.SIG_IGN))
        self.wait_for(lambda: (self.work / "ran").exists(), "the start of the command")
        proc.send_signal(signal.SIGHUP)
        (self.work / "end").touch()
        self.finish(proc, 0)

    def test_run_is_killed(self):
        proc = self.start("bash", "-c", "echo > ran; while [ ! -e end ]; do sleep 0.02; done; echo > ended")
        self.wait_for(lambda: (self.work / "ran").exists(), "the start of the command")
        proc.kill()
        self.finish(proc, -9)
        self.assertEqual(len(self.survivors()) > 0, True)
        (self.work / "end").touch()
        self.wait_ended()
        self.assertTrue((self.work / "ended").exists())
        # Nothing was released or finished, so the claim holds until its time.
        self.assertEqual(self.request("ReleaseTaskClaim"), b"")
        self.check_no_outcome()

    def test_not_started_if_every_call_breaks(self):
        self.freeze_visor()
        # 14 s are left until only an answer will do. There is a second call if the
        # first one takes less than 6.5 s. The second one lasts 6 s and ends 7 s
        # after the start, so a third one of that length would end too late.
        proc = self.start("bash", "-c", "echo > ran", until=time.time_ns() + 44 * SECOND)
        for seconds in (0, 6):
            call = self.stop_call(proc)
            time.sleep(seconds)
            os.kill(call, signal.SIGKILL)
            self.wait_for(lambda: proc.poll() is not None or call not in self.children(proc), "the end of the call")
        self.finish(proc, 117)
        self.assertFalse((self.work / "ran").exists())

    @cases(the_call=(False,), the_whole_group=(True,))
    def test_not_started_if_the_call_is_stopped(self, whole_group):
        self.host_reply("ExtendTaskClaim", reply(-36))
        # So that the call lasts until it is stopped. Then the visor would say "lost".
        thaw = self.freeze_visor()
        # Room for one try, which has 11 s here, and not for another.
        proc = self.start("bash", "-c", "echo > ran", until=time.time_ns() + 45 * SECOND)
        self.stop_call(proc)
        if whole_group:
            os.killpg(proc.pid, signal.SIGSTOP)
            thaw()
            time.sleep(11.5)
            os.killpg(proc.pid, signal.SIGCONT)
            # The call can still hand over the visor's answer before run looks.
            self.assertIn(proc.wait(PATIENCE), (116, 117), self.errors())
        else:
            thaw()
            self.finish(proc, 117)
        self.assertFalse((self.work / "ran").exists())

    def test_ignored_sigchld(self):
        script = "import signal; print(signal.getsignal(signal.SIGCHLD) == signal.SIG_IGN); exit(3)"
        proc = self.start(sys.executable, "-c", script,
                          preexec_fn=lambda: signal.signal(signal.SIGCHLD, signal.SIG_IGN))
        self.finish(proc, 3)
        self.assertEqual(self.file("stdout"), "True\n")
        self.check_outcome("exit:3")

    def test_run_is_killed_before_the_start(self):
        self.freeze_visor()
        proc = self.start("bash", "-c", "echo > ran")
        # It cannot end by itself.
        call = self.stop_call(proc)
        proc.kill()
        self.finish(proc, -9)
        self.wait_ended()
        self.assertIn(state_of(call), "ZX")
        self.assertFalse((self.work / "ran").exists())

    # In a terminal

    def terminal(self, command):
        master, slave = pty.openpty()
        self.addCleanup(os.close, master)

        def take_terminal():
            fcntl.ioctl(0, termios.TIOCSCTTY, 0)

        proc = subprocess.Popen(command, cwd=self.work, env=self.environment(), stdin=slave, stdout=slave,
                                stderr=slave, start_new_session=True, preexec_fn=take_terminal)
        os.close(slave)
        self.addCleanup(proc.wait)
        self.addCleanup(self.end_processes)
        os.set_blocking(master, False)
        self.screen = ""

        def shows(text):
            try:
                self.screen += os.read(master, 65536).decode(errors="replace")
            except (BlockingIOError, OSError):
                pass
            return text in self.screen

        def wait_screen(text):
            end = time.monotonic() + PATIENCE
            while not shows(text):
                self.assertLess(time.monotonic(), end, f"{text!r} is not on the screen:\n{self.screen}")
                time.sleep(0.02)
            self.screen = self.screen.partition(text)[2]

        self.master = master
        return proc, (lambda text: os.write(master, text.encode())), wait_screen

    def test_terminal_interrupt(self):
        proc, write, wait_screen = self.terminal(
            self.arguments(["bash", "-c", "read line; echo got-$line; exec sleep 1000"]))
        write("input\n")
        wait_screen("got-input")
        write("\x03")
        self.assertEqual(proc.wait(PATIENCE), 128 + 2)
        self.check_outcome("signal:2")

    def test_terminal_stop_without_a_shell(self):
        # Nobody could continue run here, so the stop key must not end the work.
        proc, write, wait_screen = self.terminal(
            self.arguments(["bash", "-c", "trap 'echo continued' CONT; echo up; "
                                          "while read line; do echo got-$line; done"]))
        wait_screen("up")
        write("\x1a")
        wait_screen("continued")
        write("more\n")
        wait_screen("got-more")
        write("\x04")
        self.assertEqual(proc.wait(PATIENCE), 0)

    def test_terminal_stop_while_the_command_is_ended(self):
        script = ("(trap '' TERM; echo $BASHPID > child; while :; do sleep 0.1; done) & "
                  "trap 'exit 0' TERM; echo $$ > pid; while [ ! -s child ]; do sleep 0.02; done; echo up; wait")
        arguments = self.arguments(["bash", "-c", script])
        arguments[arguments.index("--kill-after") + 1] = "5"
        self.proc, write, wait_screen = self.terminal(["bash", "--norc", "--noprofile", "-i"])
        write(" ".join(shlex.quote(word) for word in arguments) + "\n")
        wait_screen("\nup\r\n")
        child = self.file("child").strip()
        self.host_reply("ListTaskClaims", claims(claim(number=NUMBER + 1)))
        # The command itself ends at once, and run has the terminal while the child is left.
        self.wait_for(lambda: os.tcgetpgrp(self.master) != int(self.file("pid")), "the end of the command")
        self.assertNotIn(state_of(child), "ZX")
        started = time.monotonic()
        write("\x1a")
        self.wait_for(lambda: state_of(child) in "ZX", "SIGKILL")
        self.assertLess(time.monotonic() - started, 20)
        write("echo code-$?\n")
        wait_screen("code-118")
        write("exit\n")
        self.proc.wait(PATIENCE)
        self.check_no_outcome()

    def test_terminal_job_control(self):
        line = " ".join(f"'{word}'" for word in self.arguments(["bash", "-c", "echo $$ > pid; echo up; exec cat"]))
        proc, write, wait_screen = self.terminal(["bash", "--norc", "--noprofile", "-i"])
        write("PS1='ready> '\n")
        write(line + "\n")
        wait_screen("\nup\r\n")
        write("first\n")
        wait_screen("first\r\nfirst\r\n")
        write("\x1a")
        wait_screen("Stopped")
        write("echo shell-$((40 + 2))\n")
        wait_screen("shell-42")
        write("fg\n")
        # The shell can lose what is typed before the command has the terminal.
        end = time.monotonic() + PATIENCE
        while os.tcgetpgrp(self.master) != int(self.file("pid")):
            self.assertLess(time.monotonic(), end, "the command did not get the terminal back")
            time.sleep(0.02)
        write("second\n")
        wait_screen("second\r\nsecond\r\n")
        write("\x04")
        wait_screen("ready> ")
        write("echo code-$?\n")
        wait_screen("code-0")
        self.check_outcome()
        write("exit\n")
        proc.wait(PATIENCE)


if __name__ == "__main__":
    side_by_side.main(ClaimRunTest, [CLI, HOST])
