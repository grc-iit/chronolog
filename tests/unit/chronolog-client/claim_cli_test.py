import json
import os
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from pathlib import Path

import side_by_side
from py_client_task_claim_test import FakeKeeperHost, wire, wire_text
from side_by_side import full_pipe, state_of

CLI, HOST = sys.argv[1:3]
del sys.argv[1:3]

TASK = "melt/t=1350"
TARGET = wire_text("chron") + wire_text(TASK)
NUMBER = 9007199254740991
NOW = 1798765432123456789
UNTIL = NOW + 9_999_999_999
RESULT = wire_text("chron/other") + wire_text("results%/é") + wire("QQI", NOW, NOW - 1, 4294967295)
RESULT_ARG = f"chron%2Fother/results%25%2F%C3%A9/{NOW}/{NOW - 1}/4294967295"
RESULT_JSON = {
    "chronicle": "chron/other", "story": "results%/é", "time": str(NOW),
    "client_id": str(NOW - 1), "index": "4294967295",
}
REQUEST = "cli-test"


def claim(state, result=b"", note="job\t42\nline", number=NUMBER, until=UNTIL):
    return (
        TARGET + wire_text("worker\rname") + wire_text(note) + wire_text(REQUEST)
        + wire("QQQB", number, NOW, until, state)
        + wire("B", bool(result)) + result
    )


def reply(status, current=b"", previous=b"", own=False, now=NOW):
    return (
        wire("iBQ", status, own, now) + wire_text(REQUEST)
        + wire("B", bool(current)) + current + wire("B", bool(previous)) + previous
    )


class ClaimCliTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.work = cls.enterClassContext(tempfile.TemporaryDirectory(prefix="claim-cli-"))
        cls.host = FakeKeeperHost(HOST)
        cls.addClassCleanup(cls.host.close)
        cls.config = cls.write_config("client.json", cls.host.port, cls.host.provider_id)

    @classmethod
    def write_config(cls, name, port, provider, protocol=None):
        rpc = {"service_ip": "127.0.0.1", "service_base_port": port, "service_provider_id": provider}
        if protocol:
            rpc["protocol_conf"] = protocol
        client = {
            "VisorClientPortalService": {"rpc": rpc},
            "RpcPolicy": {"control_ms": 400, "attempt_ms": 150, "startup_ms": 500, "shutdown_ms": 500},
            "Monitoring": {"monitor": {"type": "console", "level": "debug", "flushlevel": "debug"}},
        }
        path = Path(cls.work) / name
        path.write_text(json.dumps({"chrono_client": client}))
        return str(path)

    def cli_env(self, config=None):
        # start and finish try to connect for so long, instead of 60 s.
        env = dict(os.environ, CHRONOLOG_CLIENT_CONF=config or self.config, CHRONOLOG_CHRONICLE="chron",
                   CHRONOLOG_TEST_CLAIM_CONNECT_MS="100")
        env.pop("LD_PRELOAD", None)
        return env

    def run_cli(self, *args, config=None, **kwargs):
        kwargs.setdefault("cwd", self.work)
        kwargs.setdefault("env", self.cli_env(config))
        kwargs.setdefault("text", True)
        kwargs.setdefault("capture_output", True)
        kwargs.setdefault("timeout", 15)
        return subprocess.run([CLI, *args], **kwargs)

    def answer(self, code, *args, config=None):
        proc = self.run_cli(*args, "--json", config=config)
        self.assertEqual(proc.returncode, code, (proc.args, proc.stdout, proc.stderr))
        self.assertEqual(proc.stdout.count("\n"), 1, (proc.stdout, proc.stderr))
        return json.loads(proc.stdout)

    def override(self, rpc, data):
        self.assertEqual(self.host.command(f"task_claim_reply {rpc} {data.hex()}"), "OK")
        self.addCleanup(self.host.command, f"task_claim_reply {rpc} -")

    def request(self, rpc):
        return bytes.fromhex(self.host.command(f"task_claim_request {rpc}"))[8:]

    def test_exit_codes(self):
        number = ("--number", str(NUMBER))
        for operation, rpc, options, already_or_lost in (
            ("start", "ClaimTask", ("--no-lookup", "--request-id", REQUEST), -33),
            ("confirm", "ExtendTaskClaim", (*number, "--until", str(UNTIL)), -3),
            ("extend", "ExtendTaskClaim", number, -34),
            ("finish", "FinishTaskClaim", (*number, "--outcome", "done"), -36),
            ("release", "ReleaseTaskClaim", number, -35),
            ("take-over", "TakeOverTaskClaim", (*number, "--request-id", REQUEST), -36),
            ("free", "TakeOverTaskClaim", (*number, "--request-id", REQUEST), -36),
            ("list", "ListTaskClaims", (), None),
        ):
            for status, expected in ((0, 0), (-2, 1), (already_or_lost, 3), (-1, 4)):
                if status is None:
                    continue
                with self.subTest(operation=operation, status=status):
                    if operation == "list":
                        data = wire("iQQB", status, NOW, 0, False)
                    else:
                        state = {"finish": 2, "release": 4}.get(operation, 1)
                        data = reply(status, claim(state) if status == 0 else b"")
                    self.override(rpc, data)
                    try:
                        answer = self.answer(expected, operation, "--task", TASK, *options)
                        if expected == 0:
                            starts = operation in ("start", "confirm", "take-over")
                            self.assertEqual(answer["answer"], "start" if starts else "ok")
                            # Only who has the task claim now gets a number to finish.
                            self.assertEqual(answer.get("number"), NUMBER if starts else None)
                            proc = self.run_cli(operation, "--task", TASK, *options)
                            if operation != "list":
                                self.assertEqual(proc.stdout.split()[0], answer["answer"])
                        else:
                            self.assertNotIn("number", answer)
                        if expected == 4:
                            self.assertEqual(answer["answer"], "unknown")
                            if operation in ("start", "confirm", "take-over"):
                                self.assertIn("work must not be started", answer["reason"])
                            else:
                                self.assertNotIn("work must not be started", answer["reason"])
                    finally:
                        self.assertEqual(self.host.command(f"task_claim_reply {rpc} -"), "OK")

    def test_exact_json(self):
        self.override("ClaimTask", reply(-33, claim(1), claim(3, RESULT), own=True))
        proc = self.run_cli("start", "--task", TASK, "--no-lookup", "--request-id", REQUEST, "--json")
        self.assertEqual(proc.returncode, 3, proc.stderr)
        output = json.loads(proc.stdout)
        self.assertEqual(output["answer"], "already_yours")
        self.assertNotIn("number", output)
        self.assertEqual(output["claim"]["number"], NUMBER)
        self.assertIs(type(output["claim"]["number"]), int)
        self.assertEqual(output["left_s"], 9)
        self.assertEqual(output["request_id"], REQUEST)
        self.assertEqual(output["claim"]["claimed_at_ns"], str(NOW))
        self.assertEqual(output["claim"]["until_ns"], str(UNTIL))
        self.assertEqual(output["previous"]["result"], RESULT_JSON)
        if jq := shutil.which("jq"):
            query = '.claim.claimed_at_ns, .claim.until_ns, .previous.result.time, .previous.result.client_id'
            checked = subprocess.run([jq, "-r", query], input=proc.stdout, capture_output=True, text=True, check=True)
            self.assertEqual(checked.stdout.splitlines(), [str(NOW), str(UNTIL), str(NOW), str(NOW - 1)])

    def test_finish_result(self):
        self.override("ListTaskClaims", wire("iQQ", 0, NOW, 1) + claim(1) + b"\0")
        before = int(self.host.command("counts").split()[-1])
        output = self.answer(
            0, "finish", "--task", TASK, "--number", str(NUMBER), "--outcome", "failed",
            "--result", RESULT_ARG, "--text", "output", "--error-type", "exit:3",
        )
        self.assertEqual(output["answer"], "ok")
        self.assertEqual(output["claim"]["result"], RESULT_JSON)
        self.assertFalse(output["record_missing"])
        self.assertEqual(int(self.host.command("counts").split()[-1]), before + 1)
        self.assertEqual(self.request("FinishTaskClaim"), TARGET + wire("QBB", NUMBER, 3, True) + RESULT + b"\0")

    def test_free(self):
        self.override("TakeOverTaskClaim", reply(0, claim(1, number=NUMBER + 1), claim(5)))
        args = ("free", "--task", TASK, "--number", str(NUMBER), "--holder", "person", "--request-id", REQUEST)
        output = self.answer(0, *args)
        self.assertEqual(output["claim"]["state"], "released")
        self.assertEqual(output["previous"]["state"], "replaced")
        self.assertEqual(self.request("TakeOverTaskClaim"),
                         TARGET + wire_text("person") + wire("Q", 60) + wire_text("") + wire_text(REQUEST)
                         + wire("Q", NUMBER))
        self.assertEqual(self.request("ReleaseTaskClaim"), TARGET + wire("Q", NUMBER + 1))
        self.override("ReleaseTaskClaim", reply(-23, now=0))
        output = self.answer(4, *args)
        self.assertEqual(output["request_id"], REQUEST)
        self.assertIn("task is free after a minute", output["reason"])
        self.assertEqual(output["left_s"], 9)

    def test_list_rows(self):
        note = "job\t42\nline\u0085next\u2028last"
        self.override("ListTaskClaims", wire("iQQ", 0, NOW, 1) + claim(1, note=note) + b"\1")
        proc = self.run_cli("list", "--prefix", "melt/", "--state", "held", "--limit", "1")
        self.assertEqual(proc.returncode, 0, proc.stderr)
        self.assertEqual(
            proc.stdout.splitlines(), [rf"{TASK} held {NUMBER} worker\rname 9s job\t42\nline\u0085next\u2028last"],
        )
        self.assertEqual(self.request("ListTaskClaims"),
                         wire_text("chron") + wire_text("melt/") + wire("BQB", 0, 1, 1)
                         + wire_text("") + wire("I", 1))
        output = self.answer(0, "list")
        self.assertTrue(output["more"])
        self.assertEqual(output["claims"][0]["task"], TASK)
        self.assertEqual(output["claims"][0]["left_s"], 9)

    def test_start_reads_outcomes_by_default(self):
        self.assertEqual(self.host.command("replay_enabled 1"), "OK")
        self.addCleanup(self.host.command, "replay_enabled 0")
        self.assertEqual(self.host.command(f"replay_complete_through {2**64 - 1}"), "OK")
        self.addCleanup(self.host.command, "replay_complete_through 0")
        self.override("ListTaskClaims", wire("iQQ", 0, NOW, 1) + claim(1, number=1) + b"\0")
        before = int(self.host.command("replay_predicate").split()[0])
        output = self.answer(0, "start", "--task", TASK)
        self.assertEqual(output["answer"], "start")
        self.assertEqual(int(self.host.command("replay_predicate").split()[0]), before + 1)

    def test_start_refusals(self):
        for status, code, expected in (
            (-33, 3, "held"), (-34, 3, "done"), (-35, 3, "failed_before"), (-36, 4, "unknown"),
        ):
            with self.subTest(status=status):
                self.override("ClaimTask", reply(status, claim(1)))
                answer = self.answer(code, "start", "--task", TASK, "--no-lookup")
                self.assertEqual(answer["answer"], expected)
                self.assertNotIn("number", answer)
                self.assertEqual(answer["claim"]["number"], NUMBER)

    @staticmethod
    def end_command(proc):
        proc.kill()
        proc.wait()
        proc.stdout.close()

    def hold(self, call, ms):
        """The peer answers each Connect or Disconnect only after that time."""
        for command in (f"{call}_delay_ms {ms}", f"delay_{call} 1"):
            self.assertEqual(self.host.command(command), "OK")
        self.addCleanup(self.host.command, f"delay_{call} 0")

    def test_claim_that_ends_during_disconnect(self):
        """An answer that comes after the time of the task claim must not be a success."""
        number = ("--number", str(NUMBER))
        config = self.patient_config(6000)
        self.hold("disconnect", 3000)
        for command, rpc, options in (
            ("start", "ClaimTask", ("--no-lookup", "--request-id", REQUEST)),
            ("confirm", "ExtendTaskClaim", (*number, "--until", str(time.time_ns() + 60_000_000_000))),
            ("take-over", "TakeOverTaskClaim", (*number, "--request-id", REQUEST)),
            ("extend", "ExtendTaskClaim", number),
        ):
            for left_ms, code in ((2900, 4), (60000, 0)):
                with self.subTest(command=command, left_ms=left_ms):
                    self.override(rpc, reply(0, claim(1, until=NOW + left_ms * 1_000_000)))
                    started = time.monotonic()
                    output = self.answer(code, command, "--task", TASK, *options, config=config)
                    self.assertGreater(time.monotonic() - started, 2.9)
                    if code == 0:
                        self.assertEqual(output["answer"], "ok" if command == "extend" else "start")
                        self.assertEqual(output["left_s"], 60)
                        continue
                    self.assertEqual((output["answer"], output["status"], output["left_s"]), ("unknown", -36, 0))
                    self.assertNotIn("number", output)
                    self.assertIn("was over before this answer", output["reason"])
                    self.assertEqual("work must not be started" in output["reason"], command != "extend")

    def claim_calls(self):
        return int(self.host.command("task_claim_calls ClaimTask"))

    def test_answer_that_is_read_after_the_claim_has_ended(self):
        self.override("ClaimTask", reply(0, claim(1, until=NOW + 2_900_000_000)))
        before = self.claim_calls()
        reader, writer = full_pipe()
        self.addCleanup(os.close, reader)
        try:
            proc = subprocess.Popen(
                [CLI, "start", "--task", TASK, "--no-lookup", "--request-id", REQUEST, "--json"], cwd=self.work,
                env=self.cli_env(), stdout=writer, stderr=subprocess.DEVNULL,
            )
        finally:
            os.close(writer)
        self.addCleanup(proc.wait)
        self.addCleanup(proc.kill)
        self.wait_for(lambda: self.claim_calls() > before, "the call")
        time.sleep(4)
        self.assertIsNone(proc.poll())
        printed = b""
        while data := os.read(reader, 65536):
            printed += data
        self.assertEqual(json.loads(printed.lstrip(b"x"))["answer"], "start")
        self.assertEqual(proc.wait(60), 4)

    def test_confirm_counts_the_time_from_after_connect(self):
        # Connect takes longer than the task claim lasts.
        config = self.patient_config(6000)
        self.hold("connect", 3000)
        self.override("ExtendTaskClaim", reply(0, claim(1, until=NOW + 2_900_000_000)))
        output = self.answer(0, "confirm", "--task", TASK, "--number", str(NUMBER),
                             "--until", str(time.time_ns() + 60_000_000_000), config=config)
        self.assertEqual(output["answer"], "start")

    def test_start_counts_the_time_from_the_call_that_was_answered(self):
        # The first call gets no answer for 2 s, and the second one comes a second later. The task claim lasts
        # less than these 3 s.
        config = self.patient_config()
        self.assertEqual(self.host.command("task_claim_delay ClaimTask 2500"), "OK")
        self.addCleanup(self.host.command, "task_claim_delay ClaimTask 0")
        self.override("ClaimTask", reply(0, claim(1, until=NOW + 2_800_000_000)))
        before = self.claim_calls()
        proc = subprocess.Popen(
            [CLI, "start", "--task", TASK, "--no-lookup", "--request-id", REQUEST, "--json"], text=True,
            cwd=self.work, env=self.cli_env(config), stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
        )
        self.addCleanup(self.end_command, proc)
        self.wait_for(lambda: self.claim_calls() > before, "the call")
        self.assertEqual(self.host.command("task_claim_delay ClaimTask 0"), "OK")
        output = json.loads(proc.stdout.readline())
        self.assertEqual((proc.wait(60), output["answer"]), (0, "start"), output)

    def test_name_cases(self):
        cases = json.loads(Path(__file__).with_name("task_name_cases.json").read_text())
        for i, case in enumerate(cases):
            with self.subTest(case=i):
                args = ["start", "--no-lookup", "--type", case["type"]]
                for name, value in case["parameters"]:
                    args.extend(("--param", f"{name}={value}"))
                for name, value in case["steps"].items():
                    args.extend(("--step", f"{name}={value}"))
                if any("\0" in arg for arg in args):
                    continue  # Unix cannot pass a NUL in argv.
                if "error_key" in case:
                    self.assertIn(case["error_key"], self.answer(1, *args)["reason"])
                else:
                    output = self.answer(0, *args)
                    self.assertEqual((output["task"], output["rounded"]), (case["name"], case["rounded"]))

    def test_wrong_use_and_help(self):
        for field, args in (
            ("--task", ("start", "--task", TASK, "--type", "melt")),
            ("--number", ("extend", "--task", TASK)),
            ("--number", ("release", "--task", TASK, "--number", "+1")),
            ("--number", ("release", "--task", TASK, "--number", "0")),
            ("--seconds", ("start", "--task", TASK, "--seconds", "1.5")),
            ("--after", ("start", "--task", TASK, "--after", str(2**64))),
            ("--until", ("confirm", "--task", TASK, "--number", "1", "--until", " 7")),
            ("--limit", ("list", "--limit", "1001")),
            ("--result", ("finish", "--task", TASK, "--number", "1", "--outcome", "done", "--result", "a/%ZZ/1/2/3")),
            ("--result", ("finish", "--task", TASK, "--number", "1", "--outcome", "done", "--result", "a/b/1/2/4294967296")),
            ("--bad", ("list", "--bad")),
            ("--prefix", ("list", "--prefix")),
        ):
            with self.subTest(args=args):
                self.assertIn(field, self.answer(1, *args)["reason"])
        proc = self.run_cli("start", "--task")
        self.assertEqual((proc.returncode, proc.stdout), (1, ""))
        self.assertEqual(len(proc.stderr.splitlines()), 1)
        self.assertIn("--help", proc.stderr)
        literal = self.answer(0, "start", "--task=--help", "--note=--json", "--no-lookup")
        self.assertEqual((literal["task"], literal["claim"]["note"]), ("--help", "--json"))
        proc = self.run_cli("--help")
        self.assertEqual((proc.returncode, proc.stderr), (0, ""))
        self.assertIn("task claim", proc.stdout)

    def test_no_visor(self):
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as unavailable:
            unavailable.bind(("127.0.0.1", 0))
            config = self.write_config("unavailable.json", unavailable.getsockname()[1], self.host.provider_id)
            output = self.answer(
                4, "start", "--task", TASK, "--no-lookup", "--request-id", REQUEST, config=config,
            )
            self.assertEqual(output["request_id"], REQUEST)
            self.assertIn("work must not be started", output["reason"])
            proc = self.run_cli("start", "--task", TASK, "--no-lookup", config=config)
            self.assertEqual(proc.returncode, 4, proc.stderr)
            self.assertIn("request id (none).", proc.stdout)
            self.assertIn("work must not be started", proc.stdout)
            self.assertEqual(len(proc.stdout.splitlines()), 1)
            no_id = self.answer(4, "start", "--task", TASK, "--no-lookup", config=config)
            self.assertEqual(no_id["request_id"], "")

    # start and finish wait for a visor that is not there yet. The visor is the
    # peer, stopped until it is to come.

    def start_without_visor(self, *args, connect_ms=60000, **kwargs):
        env = dict(self.cli_env(), CHRONOLOG_TEST_CLAIM_CONNECT_MS=str(connect_ms))
        proc = subprocess.Popen([CLI, *args, "--json"], cwd=self.work, env=env, text=True, stdin=subprocess.PIPE,
                                stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, **kwargs)

        def end():
            proc.kill()
            proc.wait()
            proc.stdin.close()
            proc.stdout.close()

        self.addCleanup(end)
        return proc

    def wait_for_tries(self, proc, count):
        """Waits for the children in which the first tries to connect ran."""
        seen = set()

        def enough():
            seen.update(self.children(proc.pid))
            return len(seen) >= count

        self.wait_for(enough, "try %d to connect" % count)

    def test_start_and_finish_wait_for_the_visor(self):
        self.override("ListTaskClaims", wire("iQQ", 0, NOW, 1) + claim(1) + b"\0")
        for args, rpc, answer in (
            (("start", "--task", TASK, "--no-lookup", "--request-id", REQUEST), "ClaimTask", "start"),
            (("finish", "--task", TASK, "--number", str(NUMBER), "--outcome", "done"), "FinishTaskClaim", "ok"),
        ):
            with self.subTest(command=args[0]):
                before = int(self.host.command("counts").split()[-1])
                thaw = self.freeze_visor()
                proc = self.start_without_visor(*args)
                self.wait_for_tries(proc, 3)
                self.assertIsNone(proc.poll())
                thaw()
                output = json.loads(proc.stdout.readline())
                self.assertEqual((proc.wait(60), output["answer"]), (0, answer), output)
                self.assertNotEqual(self.request(rpc), b"")
                # The work ran once: finish wrote one record.
                self.assertEqual(int(self.host.command("counts").split()[-1]), before + (rpc == "FinishTaskClaim"))

    def test_start_and_finish_give_up_without_a_visor(self):
        self.freeze_visor()
        for args in (("start", "--task", TASK, "--request-id", REQUEST),
                     ("finish", "--task", TASK, "--number", str(NUMBER), "--outcome", "done")):
            with self.subTest(command=args[0]):
                started = time.monotonic()
                proc = self.start_without_visor(*args, connect_ms=4000)
                self.wait_for_tries(proc, 2)
                output = json.loads(proc.stdout.readline())
                self.assertEqual((proc.wait(60), output["answer"]), (4, "unknown"), output)
                self.assertIn("Could not connect to the visor", output["reason"])
                if args[0] == "start":
                    self.assertEqual(output["request_id"], REQUEST)
                # The next try would have begun after the limit.
                self.assertGreater(time.monotonic() - started, 2.5)

    def test_connecting_and_asking_share_the_time(self):
        # Without an answer to the start itself. 10 s are gone before the visor lets the command connect.
        self.override("ClaimTask", reply(-23, now=0))
        thaw = self.freeze_visor()
        started = time.monotonic()
        proc = self.start_without_visor("start", "--task", TASK, "--no-lookup")
        time.sleep(10)
        thaw()
        output = json.loads(proc.stdout.readline())
        self.assertEqual((proc.wait(60), output["answer"]), (4, "unknown"), output)
        self.assertGreater(time.monotonic() - started, 50)
        self.assertLess(time.monotonic() - started, 65)

    def test_other_commands_connect_once(self):
        self.freeze_visor()
        for args in (("extend", "--task", TASK, "--number", str(NUMBER)), ("list",),
                     ("release", "--task", TASK, "--number", str(NUMBER))):
            with self.subTest(command=args[0]):
                proc = self.start_without_visor(*args)
                self.assertEqual(proc.wait(4), 4)

    def test_signal_while_start_waits_for_the_visor(self):
        self.freeze_visor()
        for number, group in ((signal.SIGTERM, False), (signal.SIGINT, True)):
            with self.subTest(signal=number.name):
                proc = self.start_without_visor("start", "--task", TASK, start_new_session=True)
                self.wait_for_tries(proc, 2)
                child = self.wait_for(lambda: self.children(proc.pid), "the next try")[0]
                (os.killpg if group else os.kill)(proc.pid, number)
                self.assertEqual(proc.wait(10), -number)
                self.assertEqual(proc.stdout.read(), "")
                self.wait_for(lambda: state_of(child) in "ZX", "the end of the child")

    def test_confirm_can_start_unconfirmed(self):
        # -27 comes from a visor that is shutting down.
        for status in (-8, -27):
            with self.subTest(status=status):
                self.override("ExtendTaskClaim", reply(status))
                until = time.time_ns() + 35_000_000_000
                output = self.answer(0, "confirm", "--task", TASK, "--number", str(NUMBER), "--until", str(until))
                self.assertEqual(output["answer"], "start_unconfirmed")

    def test_confirm_waits_for_a_visor_that_restarts(self):
        self.override("ExtendTaskClaim", reply(-27))
        proc = self.start_confirm(20)
        time.sleep(3)
        self.assertIsNone(proc.poll())
        self.lose_claim()
        self.assertEqual(self.confirm_answer(proc, 3), "lost")

    def test_confirm_can_start_with_a_frozen_visor(self):
        self.freeze_visor()
        proc = self.start_confirm(35, config=self.patient_config())
        self.assertEqual(self.confirm_answer(proc, 0), "start_unconfirmed")

    def test_help_and_double_dash(self):
        for args in (("--help",), ("-h",), ("start", "--help"), ("list", "-h")):
            with self.subTest(help_args=args):
                proc = self.run_cli(*args)
                self.assertEqual((proc.returncode, proc.stderr), (0, ""))
                self.assertIn("task claim", proc.stdout)

        for args in (("bogus", "--help"), ("start", "--task", TASK, "--help")):
            with self.subTest(bad_help=args):
                proc = self.run_cli(*args)
                self.assertEqual((proc.returncode, proc.stdout), (1, ""))
                self.assertIn("--help", proc.stderr)

        for args in (
            ("bogus", "--help", "--json"),
            ("start", "--task", TASK, "--help", "--json"),
            ("start", "--bad", "--json"),
            ("start", "--task", TASK, "--json", "--no-lookup", "--", "bar"),
        ):
            with self.subTest(json_err=args):
                output = self.answer(1, *args)
                self.assertEqual(output["answer"], "refused")

        for args in (("--json",), ("--json", "list")):
            with self.subTest(json_first=args):
                proc = self.run_cli(*args)
                self.assertEqual(proc.returncode, 1, proc.stderr)
                self.assertEqual(json.loads(proc.stdout or "{}").get("answer"), "refused")

        proc = self.run_cli("start", "--task", TASK, "--no-lookup", "--", "--json")
        self.assertEqual((proc.returncode, proc.stdout), (1, ""))
        self.assertIn("--help", proc.stderr)

        for args, expected_task, expected_note in (
            (("start", "--task", "-h", "--no-lookup"), "-h", ""),
            (("start", "--task", TASK, "--note", "-h", "--no-lookup"), TASK, "-h"),
            (("start", "--task", "-foo", "--no-lookup"), "-foo", ""),
        ):
            with self.subTest(dash_value=args):
                output = self.answer(0, *args)
                self.assertEqual((output["task"], output["claim"]["note"]), (expected_task, expected_note))

        for args in (
            ("start", "--task", TASK, "--note", "--help", "--no-lookup"),
            ("start", "--task", TASK, "--seconds", "-5", "--no-lookup"),
        ):
            with self.subTest(bad_dash=args):
                self.answer(1, *args)

    def test_json_utf8_and_escaping(self):
        for raw_args in (
            (b"\xff", b"--json"),
            (b"list", b"--\xff", b"--json"),
            (b"start", b"--type", b"melt", b"--param", b"\xff=1", b"--json"),
            (b"start", b"--task", b"a", b"--config", b"\xff", b"--json"),
        ):
            with self.subTest(raw_args=raw_args):
                proc = self.run_cli(*raw_args, text=False)
                self.assertEqual(proc.returncode, 1, proc.stderr)
                parsed = json.loads(proc.stdout.decode("utf-8"))
                self.assertIn("\ufffd", parsed["reason"])

        def wire_bytes(raw):
            return wire("Q", len(raw)) + raw

        bad_result = (
            wire_bytes(b"chr\xed\xa0\x80tail") + wire_text("story") + wire("QQI", NOW, NOW - 1, 7)
        )
        bad_claim = (
            wire_text("chron") + wire_bytes(b"task\xffname")
            + wire_bytes(b"hold\x80er")
            + wire_bytes(b"no\xfe\xffte")
            + wire_bytes(b"r\xc0\xafid")
            + wire("QQQB", NUMBER, NOW, UNTIL, 1)
            + wire("B", True) + bad_result
        )
        self.override("ListTaskClaims", wire("iQQ", 0, NOW, 1) + bad_claim + b"\0")
        proc = self.run_cli("list", "--json", text=False)
        self.assertEqual(proc.returncode, 0, proc.stderr)
        parsed = json.loads(proc.stdout.decode("utf-8"))
        item = parsed["claims"][0]
        for key in ("task", "holder", "note"):
            self.assertIn("\ufffd", item[key])
        self.assertIn("\ufffd", item["result"]["chronicle"])

        special_claim = (
            wire_text("chron") + wire_text('t"a\\b\0c')
            + wire_text('h"1\\2\0')
            + wire_text('n"3\\4\0')
            + wire_text(REQUEST)
            + wire("QQQB", NUMBER, NOW, UNTIL, 1)
            + wire("B", False)
        )
        self.override("ListTaskClaims", wire("iQQ", 0, NOW, 1) + special_claim + b"\0")
        parsed = self.answer(0, "list")
        item = parsed["claims"][0]
        self.assertEqual((item["task"], item["holder"], item["note"]), ('t"a\\b\0c', 'h"1\\2\0', 'n"3\\4\0'))

    def test_output_errors_and_closed_stderr(self):
        def cli_error_lines(stderr):
            return [line for line in stderr.splitlines() if line.startswith("chronolog-claim:")]

        with open("/dev/full", "wb") as full:
            proc = self.run_cli(
                "start", "--task", TASK, "--no-lookup", "--json",
                capture_output=False, stdout=full, stderr=subprocess.PIPE,
            )
            self.assertEqual(proc.returncode, 4, proc.stderr)
            self.assertEqual(len(cli_error_lines(proc.stderr)), 1, proc.stderr)

            help_full = self.run_cli("--help", capture_output=False, stdout=full, stderr=subprocess.PIPE)
            self.assertEqual(help_full.returncode, 4, help_full.stderr)
            self.assertEqual(len(help_full.stderr.splitlines()), 1, help_full.stderr)

        def close_stdout():
            os.close(1)

        proc = self.run_cli(
            "start", "--task", TASK, "--no-lookup", "--json",
            capture_output=False, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, preexec_fn=close_stdout,
        )
        self.assertEqual(proc.returncode, 4, proc.stderr)
        self.assertEqual(len(proc.stderr.splitlines()), 1, proc.stderr)

        help_closed = self.run_cli(
            "--help", capture_output=False, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, preexec_fn=close_stdout,
        )
        self.assertEqual(help_closed.returncode, 4, help_closed.stderr)
        self.assertEqual(len(help_closed.stderr.splitlines()), 1, help_closed.stderr)

        r_fd, w_fd = os.pipe()
        os.close(r_fd)
        try:
            def ignore_sigpipe():
                signal.signal(signal.SIGPIPE, signal.SIG_IGN)

            proc = self.run_cli(
                "start", "--task", TASK, "--no-lookup", "--json",
                capture_output=False, stdout=w_fd, stderr=subprocess.PIPE, preexec_fn=ignore_sigpipe,
            )
        finally:
            os.close(w_fd)
        self.assertEqual(proc.returncode, 4, proc.stderr)
        self.assertEqual(len(cli_error_lines(proc.stderr)), 1, proc.stderr)

        def close_stderr():
            os.close(2)

        proc = self.run_cli(
            "start", "--task", TASK, "--no-lookup", "--json",
            capture_output=False, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, preexec_fn=close_stderr,
        )
        self.assertEqual(proc.returncode, 0)
        self.assertEqual(json.loads(proc.stdout)["answer"], "start")

    def test_confirm_reconnects_after_connect_failure(self):
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as closed:
            closed.bind(("127.0.0.1", 0))
            port = closed.getsockname()[1]
        config = self.write_config("confirm-unavailable.json", port, self.host.provider_id)
        until_far = time.time_ns() + 35_000_000_000
        output = self.answer(
            0, "confirm", "--task", TASK, "--number", str(NUMBER), "--until", str(until_far), config=config,
        )
        self.assertEqual(output["answer"], "start_unconfirmed")

        # Now start confirm with <= 30 s left while the port is closed, then open a TCP
        # forwarder to the fake peer so a later child attempt connects and extends.
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as probe:
            probe.bind(("127.0.0.1", 0))
            proxy_port = probe.getsockname()[1]
        proxy_config = self.write_config("confirm-proxy.json", proxy_port, self.host.provider_id)
        stop = threading.Event()
        sockets = []

        def relay(src, dst):
            try:
                while not stop.is_set():
                    data = src.recv(65536)
                    if not data:
                        break
                    dst.sendall(data)
            except OSError:
                pass
            finally:
                for s in (src, dst):
                    try:
                        s.shutdown(socket.SHUT_RDWR)
                    except OSError:
                        pass

        # Until the forwarder listens, a bound socket refuses each connection.
        srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        srv.bind(("127.0.0.1", proxy_port))

        def start_forwarder():
            first = self.wait_for(lambda: self.children(confirm.pid), "the first try")
            self.wait_for(lambda: self.children(confirm.pid) not in ([], first), "the second try")
            srv.listen(8)
            srv.settimeout(0.2)
            sockets.append(srv)
            while not stop.is_set():
                try:
                    client_sock, _ = srv.accept()
                except socket.timeout:
                    continue
                except OSError:
                    break
                upstream = socket.create_connection(("127.0.0.1", self.host.port), timeout=5)
                sockets.extend((client_sock, upstream))
                threading.Thread(target=relay, args=(client_sock, upstream), daemon=True).start()
                threading.Thread(target=relay, args=(upstream, client_sock), daemon=True).start()

        confirm = self.start_confirm(15, config=proxy_config)
        thread = threading.Thread(target=start_forwarder, daemon=True)
        thread.start()
        try:
            self.assertEqual(self.confirm_answer(confirm, 0), "start")
        finally:
            stop.set()
            for s in sockets:
                try:
                    s.close()
                except OSError:
                    pass
            thread.join(timeout=5)

    # A try of confirm runs in a child. What goes wrong there must not look
    # like a visor that does not answer.

    def children(self, pid):
        try:
            return [int(child) for child in Path(f"/proc/{pid}/task/{pid}/children").read_text().split()]
        except OSError:
            return []

    def wait_for(self, condition, what):
        end = time.monotonic() + 60
        while not (value := condition()):
            self.assertLess(time.monotonic(), end, what)
            time.sleep(0.01)
        return value

    def freeze_visor(self):
        peer, = self.children(self.host.proc.pid)
        os.kill(peer, signal.SIGSTOP)

        def thaw():
            os.kill(peer, signal.SIGCONT)

        self.addCleanup(thaw)
        return thaw

    def patient_config(self, ms=2000):
        """With a frozen visor a try lasts so long, so that a test finds its child also on a busy host."""
        config = json.loads(Path(self.config).read_text())
        config["chrono_client"]["RpcPolicy"].update(control_ms=ms, attempt_ms=ms, startup_ms=ms)
        path = Path(self.work) / "patient.json"
        path.write_text(json.dumps(config))
        return str(path)

    def start_confirm(self, left_s, config=None, **kwargs):
        until = time.time_ns() + left_s * 1_000_000_000
        proc = subprocess.Popen(
            [CLI, "confirm", "--task", TASK, "--number", str(NUMBER), "--until", str(until), "--json"],
            cwd=self.work, env=self.cli_env(config), text=True, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
            **kwargs,
        )

        def end():
            for child in self.children(proc.pid):
                try:
                    os.kill(child, signal.SIGKILL)
                except ProcessLookupError:
                    pass
            proc.kill()
            proc.wait()
            proc.stdout.close()

        self.addCleanup(end)
        return proc

    def confirm_answer(self, proc, code):
        output = json.loads(proc.stdout.readline())
        self.assertEqual(proc.wait(60), code, output)
        return output["answer"]

    def lose_claim(self):
        self.override("ExtendTaskClaim", reply(-36, claim(1, number=NUMBER + 1)))

    def test_confirm_asks_again_after_a_broken_child(self):
        self.lose_claim()

        def pipes(pid, mode):
            found = {}
            for fd in Path(f"/proc/{pid}/fd").iterdir():
                try:
                    flags = Path(f"/proc/{pid}/fdinfo/{fd.name}").read_text().split("flags:")[1].split()[0]
                    target = os.readlink(fd)
                except FileNotFoundError:
                    continue  # The process has closed it since. It keeps the pipe for the answer.
                if int(flags, 8) & os.O_ACCMODE == mode and target.startswith("pipe:"):
                    found[target] = fd
            return found

        def write(child, data):
            # The pipe that this child writes and confirm reads.
            writes, reads = pipes(child, os.O_WRONLY), pipes(proc.pid, os.O_RDONLY)
            name, = writes.keys() & reads.keys()
            with open(writes[name], "wb", buffering=0) as out:
                out.write(data)

        # The bytes of an answer "start" that is complete, with a task claim that does not end.
        start = (wire("Bi", 1, 0) + wire_text(TASK) + wire_text("") * 2 + wire("QBBBB", NOW, 0, 0, 0, 0)
                 + wire("q", 2**63 - 1))
        for name, disturb in (
            ("killed", lambda child: os.kill(child, signal.SIGKILL)),
            ("crashed", lambda child: os.kill(child, signal.SIGSEGV)),
            ("frozen", lambda child: os.kill(child, signal.SIGSTOP)),
            ("damaged bytes", lambda child: write(child, b"\xff" * 40)),
            ("too many bytes", lambda child: write(child, start)),
        ):
            with self.subTest(name):
                thaw = self.freeze_visor()
                proc = self.start_confirm(90, config=self.patient_config())
                child = self.wait_for(lambda: self.children(proc.pid), "the first try")[0]
                self.wait_for(lambda: self.uses_client(child), "the call of the first try")
                disturb(child)
                thaw()
                self.assertEqual(self.confirm_answer(proc, 3), "lost")

    @staticmethod
    def uses_client(child):
        """The client library has started its threads, so the child has left the code of the fork."""
        return len(os.listdir(f"/proc/{child}/task")) > 1

    def test_confirm_is_unknown_if_every_child_breaks(self):
        self.lose_claim()
        self.freeze_visor()
        # 14 s are left until only an answer will do. There is a second try if the
        # first one takes less than 6.5 s. The second one lasts 6 s and ends 7 s
        # after the start, so a third one of that length would end too late.
        proc = self.start_confirm(44, config=self.patient_config())
        for seconds in (0, 6):
            child, = self.wait_for(lambda: self.children(proc.pid), "a try")
            os.kill(child, signal.SIGSTOP)
            time.sleep(seconds)
            os.kill(child, signal.SIGKILL)
            self.wait_for(lambda: child not in self.children(proc.pid), "the end of the try")
        self.assertEqual(self.confirm_answer(proc, 4), "unknown")

    def test_confirm_does_not_take_a_stopped_child_for_a_silent_visor(self):
        self.lose_claim()
        # The visor is frozen until each first try is stopped. Then it would say "lost".
        thaw = self.freeze_visor()
        procs = []
        for number in (signal.SIGSTOP, signal.SIGTSTP, None):
            # Room for one try, which has 11 s here, and not for another.
            # In a group of its own, because SIGTSTP does nothing in an orphaned one.
            proc = self.start_confirm(45, config=self.patient_config(), preexec_fn=os.setpgrp)
            child, = self.wait_for(lambda: self.children(proc.pid), "the first try")
            if number:
                os.kill(child, number)
            else:
                os.killpg(proc.pid, signal.SIGSTOP)
            procs.append(proc)
        thaw()
        time.sleep(11.5)
        os.killpg(procs[-1].pid, signal.SIGCONT)
        for name, proc in zip(("SIGSTOP", "SIGTSTP", "process group"), procs):
            with self.subTest(name):
                self.assertEqual(self.confirm_answer(proc, 4), "unknown")

    def test_confirm_with_ignored_sigchld(self):
        self.lose_claim()
        proc = self.start_confirm(60, preexec_fn=lambda: signal.signal(signal.SIGCHLD, signal.SIG_IGN))
        self.assertEqual(self.confirm_answer(proc, 3), "lost")

    def test_confirm_names_a_bad_log_file(self):
        self.lose_claim()
        config = json.loads(Path(self.config).read_text())
        config["chrono_client"]["Monitoring"]["monitor"] = {
            "type": "file", "file": "/proc/none/client.log", "level": "info", "name": "client",
            "filesize": 1048576, "filenum": 3, "flushlevel": "warning",
        }
        path = Path(self.work) / "bad-log.json"
        path.write_text(json.dumps(config))
        for left_s in (15, 60):
            output = self.answer(1, "confirm", "--task", TASK, "--number", str(NUMBER),
                                 "--until", str(time.time_ns() + left_s * 1_000_000_000), config=str(path))
            self.assertEqual(output["answer"], "refused")
            self.assertIn("client logging", output["reason"])

    def test_confirm_with_closed_descriptors(self):
        self.lose_claim()

        def close_streams():
            os.close(0)
            os.close(2)

        env = dict(self.cli_env(), MARGO_LOG_LEVEL="trace")
        proc = self.run_cli("confirm", "--task", TASK, "--number", str(NUMBER), "--until",
                            str(time.time_ns() + 60_000_000_000), "--json", env=env, capture_output=False,
                            stdout=subprocess.PIPE, preexec_fn=close_streams)
        self.assertEqual((proc.returncode, json.loads(proc.stdout)["answer"]), (3, "lost"))

    def test_confirm_takes_its_child_with_it(self):
        self.freeze_visor()
        proc = self.start_confirm(60, config=self.patient_config())
        child, = self.wait_for(lambda: self.children(proc.pid), "the first try")
        # A stopped child cannot end by itself.
        self.wait_for(lambda: self.uses_client(child), "the call of the first try")
        os.kill(child, signal.SIGSTOP)
        proc.terminate()
        proc.wait(60)
        try:
            self.wait_for(lambda: state_of(child) in "ZX", "the end of the child")
        finally:
            if state_of(child) not in "ZX":
                os.kill(child, signal.SIGKILL)

    def test_ofi_sockets_without_reader_config(self):
        env = dict(os.environ, FI_TCP_IFACE="lo")
        env.pop("LD_PRELOAD", None)
        proc = subprocess.Popen(
            [HOST, "ofi+sockets"], stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True, env=env,
        )
        try:
            ready = proc.stdout.readline().split()
            self.assertEqual(ready[0], "READY", ready)
            port, provider = int(ready[1]), int(ready[2])
            config = self.write_config("sockets.json", port, provider, protocol="ofi+sockets")

            out = self.answer(0, "start", "--task", TASK, "--no-lookup", config=config)
            self.assertEqual(out["answer"], "start")

            proc.stdin.write("replay_enabled 1\n")
            proc.stdin.flush()
            self.assertEqual(proc.stdout.readline().strip(), "OK")
            proc.stdin.write(f"replay_complete_through {2**64 - 1}\n")
            proc.stdin.flush()
            self.assertEqual(proc.stdout.readline().strip(), "OK")

            listed = wire("iQQ", 0, NOW, 1) + claim(1, number=1) + b"\0"
            proc.stdin.write(f"task_claim_reply ListTaskClaims {listed.hex()}\n")
            proc.stdin.flush()
            self.assertEqual(proc.stdout.readline().strip(), "OK")

            out = self.answer(0, "start", "--task", TASK, config=config)
            self.assertEqual(out["answer"], "start")
        finally:
            proc.stdin.close()
            proc.stdout.close()
            proc.wait(timeout=10)

    def test_only_a_lookup_opens_the_query_service(self):
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as taken:
            taken.bind(("127.0.0.1", 0))
            taken.listen(1)
            conf = json.loads(Path(self.config).read_text())
            conf["chrono_client"]["ClientQueryService"] = {"rpc": {
                "protocol_conf": "ofi+tcp", "service_ip": "127.0.0.1",
                "service_base_port": taken.getsockname()[1], "service_provider_id": 57,
            }}
            config = str(Path(self.work) / "query-port.json")
            Path(config).write_text(json.dumps(conf))
            self.override("ListTaskClaims", wire("iQQ", 0, NOW, 1) + claim(1) + b"\0")
            number = ("--number", str(NUMBER))
            until = ("--until", str(time.time_ns() + 60_000_000_000))
            for command, *options in (
                ("list",), ("start", "--no-lookup"), ("start", "--after", "1"), ("confirm", *number, *until),
                ("extend", *number), ("finish", *number, "--outcome", "done"), ("release", *number),
                ("take-over", *number), ("free", *number),
            ):
                with self.subTest(command=command, options=options):
                    self.answer(0, command, "--task", TASK, *options, config=config)
            with self.subTest(command="run"):
                proc = self.run_cli("run", "--task", TASK, *number, *until, "--", "echo", "ran", config=config,
                                    timeout=60)
                self.assertEqual((proc.returncode, proc.stdout), (0, "ran\n"), proc.stderr)
            with self.subTest(command="start with a lookup"):
                output = self.answer(4, "start", "--task", TASK, config=config)
                self.assertEqual(output["status"], -32)
                self.assertIn("CL_ERR_QUERY_SERVICE_UNAVAILABLE", output["reason"])

    def test_list_task_history_and_after(self):
        c1 = claim(2, note="second", number=NUMBER + 1)
        c2 = claim(1, note="", number=NUMBER)
        self.override("ListTaskClaims", wire("iQQ", 0, NOW, 2) + c1 + c2 + b"\1")
        out = self.answer(0, "list", "--task", TASK, "--state", "done", "--limit", "10")
        self.assertTrue(out["more"])
        self.assertEqual([c["number"] for c in out["claims"]], [NUMBER + 1, NUMBER])
        self.assertEqual(
            self.request("ListTaskClaims"),
            wire_text("chron") + wire_text(TASK) + wire("BQB", 1, 1, 2) + wire_text("") + wire("I", 10),
        )

        # Empty note in text output has no trailing space.
        proc = self.run_cli("list", "--task", TASK)
        self.assertEqual(proc.returncode, 0, proc.stderr)
        self.assertIn("chronolog-claim: There are more", proc.stderr)
        lines = proc.stdout.splitlines()
        self.assertEqual(len(lines), 2)
        self.assertFalse(lines[1].endswith(" "), repr(lines[1]))

        out = self.answer(0, "list", "--after", "melt/a", "--limit", "5")
        self.assertEqual(out["answer"], "ok")
        self.assertEqual(
            self.request("ListTaskClaims"),
            wire_text("chron") + wire_text("") + wire("BQ", 0, 0) + wire_text("melt/a") + wire("I", 5),
        )

        self.answer(1, "list", "--task", TASK, "--after", "melt/a")

    def test_duplicate_options_bad_config_and_takeover_free_usage(self):
        for args in (
            ("start", "--task", "a", "--task", "b", "--no-lookup"),
            ("start", "--type", "melt", "--param", "a=1", "--param", "a=2", "--no-lookup"),
            ("start", "--type", "melt", "--param", "a=1", "--step", "a=1", "--step", "a=2", "--no-lookup"),
            ("start", "--task", TASK, "--no-lookup", "--no-lookup"),
            ("start", "--task", TASK, "--no-lookup", "--json"),
            ("take-over", "--task", TASK),
            ("free", "--task", TASK),
            ("free", "--task", TASK, "--number", "1", "--seconds", "60"),
        ):
            with self.subTest(args=args):
                self.answer(1, *args)

        missing = Path(self.work) / "does-not-exist.json"
        output = self.answer(1, "start", "--task", TASK, "--no-lookup", "--config", str(missing))
        self.assertEqual(output["task"], TASK)


if __name__ == "__main__":
    side_by_side.main(ClaimCliTest, [CLI, HOST])
