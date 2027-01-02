import ctypes
from decimal import Decimal
from fractions import Fraction
import json
import re
import sys
import threading
import time
import unittest
import weakref
from pathlib import Path

import py_chronolog_client as m
from py_client_gil_test import FakeKeeperHost, free_loopback_port
from py_client_task_claim_test import CHRONICLE, HOLDER, REQUEST, TARGET, TASK, wire, wire_claim, wire_text

CL_ERR_INVALID_ARG = -2
CL_ERR_NO_CONNECTION = -8
CL_ERR_NOT_READER_MODE = -11
CL_ERR_DEADLINE_EXCEEDED = -22
CL_ERR_OUTCOME_UNCONFIRMED = -23
CL_ERR_RPC_CAPACITY = -24
CL_ERR_TASK_CLAIM_LOST = -36
CLAIM_NUMBER = 2**64 - 1
SECOND = 10**9


class Index:
    def __init__(self, value):
        self.value = value

    def __index__(self):
        return self.value


class FloatIndex(float):
    def __index__(self):
        return 99


class SubStr(str):
    def __str__(self):
        return "WRONG_STR"

    def __repr__(self):
        return "'WRONG_REPR'"


class DupKey(str):
    __hash__ = object.__hash__
    __eq__ = object.__eq__


class TaskNameTest(unittest.TestCase):
    def test_shared_cases(self):
        cases = json.loads(Path(__file__).with_name("task_name_cases.json").read_text(encoding="utf-8"))
        for index, case in enumerate(cases):
            with self.subTest(case=index):
                args = case["type"], dict(case["parameters"]), case["steps"]
                if "error_key" in case:
                    with self.assertRaisesRegex(ValueError, re.escape(case["error_key"])):
                        m.task_name(*args)
                else:
                    result = m.task_name(*args)
                    self.assertIsInstance(result, m.TaskName)
                    self.assertEqual(result.name, case["name"])
                    self.assertEqual(result.rounded, [(r["key"], r["asked"], r["used"]) for r in case["rounded"]])

    def test_python_values(self):
        for value in (1350, 1350.0, "1350.0", Index(1350)):
            with self.subTest(value=value):
                self.assertEqual(m.task_name("melt", {"t": value}).name, "melt/t=1350")
        self.assertEqual(m.task_name("melt").name, "melt")
        self.assertEqual(m.task_name("melt", {"restart": True, "repeat": False}).name, "melt/repeat=false,restart=true")
        integer = 123456789012345678901234567890123456789
        self.assertEqual(m.task_name("melt", {"t": Index(integer)}).name, m.task_name("melt", {"t": str(integer)}).name)
        for step in (5, "5", Index(5), 5.0):
            with self.subTest(step=step):
                self.assertEqual(m.task_name("melt", {"t": 1347.5}, {"t": step}).rounded, [("t", "1347.5", "1350")])

        self.assertEqual(m.task_name("melt", {"t": -0.0}).name, "melt/t=0")
        self.assertEqual(m.task_name("melt", {"t": 5e-324}).name, "melt/t=5e-324")
        self.assertEqual(m.task_name("melt", {"t": -5e-324}).name, "melt/t=-5e-324")
        self.assertEqual(m.task_name(SubStr("melt"), {SubStr("t"): SubStr("1350.0")}).name, "melt/t=1350")
        with self.subTest("float_before_index"):
            self.assertEqual(m.task_name("melt", {"t": FloatIndex(1.5)}).name, "melt/t=1.5")
            self.assertEqual(m.task_name("melt", {"t": 1.6}, {"t": FloatIndex(0.5)}).name, "melt/t=1.5")

        named = m.task_name("melt", {"t": 1347.5}, {"t": 5})
        with self.subTest("task_name_repr"):
            self.assertEqual(repr(named), "TaskName(name='melt/t=1350', rounded=[('t', '1347.5', '1350')])")
        for field in ("name", "rounded"):
            with self.subTest(readonly=field), self.assertRaises(AttributeError):
                setattr(named, field, getattr(named, field))

    def test_bad_values(self):
        for field in ("parameters", "steps"):
            for value, error in (
                (float("nan"), ValueError), (float("inf"), ValueError), (float("-inf"), ValueError),
                (None, TypeError), ([], TypeError), (b"1", TypeError), (Index("1"), TypeError),
                (Decimal("1.5"), TypeError), (Fraction(3, 2), TypeError),
                ("\ud800", ValueError),
            ):
                inputs = {"parameters": {"temperature": 1}}
                inputs[field] = {"temperature": value}
                with self.subTest(field=field, value=value), self.assertRaisesRegex(error, "temperature"):
                    m.task_name("melt", **inputs)
            with self.subTest(field=field), self.assertRaisesRegex(TypeError, field):
                m.task_name("melt", **{field: {1: 1}})
            with self.subTest(field=field), self.assertRaisesRegex(ValueError, field):
                m.task_name("melt", **{field: {"\ud800": 1}})
        with self.assertRaisesRegex(TypeError, "temperature"):
            m.task_name("melt", {"temperature": 1}, {"temperature": True})
        with self.assertRaisesRegex(ValueError, "type"):
            m.task_name("\ud800")

    def test_duplicate_keys(self):
        with self.assertRaisesRegex(ValueError, "temperature"):
            m.task_name("melt", {DupKey("temperature"): 1350, DupKey("temperature"): 1400})
        with self.assertRaisesRegex(ValueError, "temperature"):
            m.task_name("melt", {"temperature": 1347}, {DupKey("temperature"): 5, DupKey("temperature"): 10})

    @unittest.skipUnless(hasattr(sys, "set_int_max_str_digits"), "Python has no integer text limit")
    def test_integer_text_limit(self):
        previous = sys.get_int_max_str_digits()
        self.addCleanup(sys.set_int_max_str_digits, previous)
        sys.set_int_max_str_digits(sys.int_info.str_digits_check_threshold)
        with self.assertRaisesRegex(ValueError, "temperature"):
            m.task_name("melt", {"temperature": 10**sys.int_info.str_digits_check_threshold})


class TaskHelperTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.host = FakeKeeperHost(HOST_BINARY)
        cls.addClassCleanup(cls.host.close)

        cls.client = m.Client(m.ClientPortalServiceConf("ofi+tcp", "127.0.0.1", cls.host.port, cls.host.provider_id))
        if cls.client.Connect() != 0:
            raise RuntimeError("Connect failed")
        cls.addClassCleanup(cls.disconnect)

    @classmethod
    def disconnect(cls):
        if cls.client is not None:
            if cls.client.client_id():
                cls.client.Disconnect()
            cls.client = None

    def setUp(self):
        if self.client.client_id() == 0:
            self.assertEqual(self.client.Connect(), 0)

    def seed_claim(self):
        reply = wire("iQQ", 0, 1, 1) + wire_claim(1) + b"\0"
        self.assertEqual(self.host.command(f"task_claim_reply ListTaskClaims {reply.hex()}"), "OK")
        self.addCleanup(self.host.command, "task_claim_reply ListTaskClaims -")

    def test_calls_release_gil_and_return_task_result(self):
        client = self.client
        helper = m.TaskClaims(client, CHRONICLE, ask_for_ms=0, look_up_for_ms=0)
        self.assertEqual(self.host.command("gil_gate 8 2000"), "OK")
        stop = threading.Event()

        def beat():
            while not stop.is_set():
                self.host.command("gil_beat")
                time.sleep(0.001)

        thread = threading.Thread(target=beat)
        thread.start()
        try:
            started = helper.start(TASK, HOLDER, note="job 42", request_id="attempt one", look_up=False)
            self.assertIsInstance(started, m.TaskResult)
            self.assertEqual((started.status, started.answer, started.task), (0, m.TaskAnswer.Start, TASK))
            self.assertEqual((started.request_id, started.claim.note, started.previous), ("attempt one", "job 42", None))
            self.assertEqual(started.claim.until - started.now, 600 * 10**9)
            confirmed = helper.confirm(TASK, started.claim.number, 900, started.claim.until)
            self.assertEqual((confirmed.status, confirmed.answer), (0, m.TaskAnswer.Start))

            default_lookup = helper.start(TASK, HOLDER)
            self.assertEqual((default_lookup.status, default_lookup.answer),
                             (CL_ERR_NOT_READER_MODE, m.TaskAnswer.Unknown))
            self.assertEqual(default_lookup.claim.state, m.TaskClaimState.Released)

            self.seed_claim()
            result_id = m.EventId(CHRONICLE, "results", 200, 3, 4)
            finished = helper.finish(TASK, CLAIM_NUMBER, m.TaskClaimState.Failed,
                                     result=result_id, text="output.log", error_type="exit 1")
            self.assertEqual((finished.status, finished.answer), (0, m.TaskAnswer.FailedBefore))
            self.assertEqual(finished.claim.result, result_id)
            self.assertFalse(finished.record_missing)
            self.assertEqual(finished.outcome_record.story, "task.outcomes")
            self.assertEqual(client.ReleaseStory(CHRONICLE, "task.outcomes"), 0)
            finished_again = helper.finish(TASK, CLAIM_NUMBER, m.TaskClaimState.Done)
            self.assertEqual((finished_again.status, finished_again.answer), (0, m.TaskAnswer.Done))
            self.assertFalse(finished_again.record_missing)
        finally:
            stop.set()
            thread.join()
            self.host.command("gil_gate 0 0")

        self.assertIn(repr(TASK), repr(started))
        self.assertIn("outcome_record=EventId(", repr(finished))
        for field in ("answer", "status", "task", "request_id", "reason", "now", "claim", "previous",
                      "outcome_record", "record_missing"):
            with self.subTest(field=field), self.assertRaises(AttributeError):
                setattr(started, field, getattr(started, field))

    def test_argument_validation(self):
        helper = m.TaskClaims(self.client, CHRONICLE, ask_for_ms=0, look_up_for_ms=0)
        with self.assertRaises(TypeError):
            m.TaskClaims(None, CHRONICLE)
        for bad_ms in (True, 1.5, "1", -1, 2**63):
            with self.subTest(ask_for_ms=bad_ms), self.assertRaises(TypeError):
                m.TaskClaims(self.client, CHRONICLE, ask_for_ms=bad_ms)
            with self.subTest(look_up_for_ms=bad_ms), self.assertRaises(TypeError):
                m.TaskClaims(self.client, CHRONICLE, look_up_for_ms=bad_ms)
        with self.assertRaisesRegex(ValueError, "chronicle"):
            m.TaskClaims(self.client, "\ud800")

        for bad_u64 in (True, 1.5, "1", -1, 2**64):
            with self.subTest(seconds=bad_u64), self.assertRaises(TypeError):
                helper.start(TASK, HOLDER, seconds=bad_u64, look_up=False)
            with self.subTest(after=bad_u64), self.assertRaises(TypeError):
                helper.start(TASK, HOLDER, after=bad_u64, look_up=False)
            with self.subTest(confirm_number=bad_u64), self.assertRaises(TypeError):
                helper.confirm(TASK, bad_u64, 600, 0)
            with self.subTest(confirm_seconds=bad_u64), self.assertRaises(TypeError):
                helper.confirm(TASK, 1, bad_u64, 0)
            with self.subTest(confirm_valid_until=bad_u64), self.assertRaises(TypeError):
                helper.confirm(TASK, 1, 600, bad_u64)
            with self.subTest(finish_number=bad_u64), self.assertRaises(TypeError):
                helper.finish(TASK, bad_u64, m.TaskClaimState.Done)

        for bad_bool in (1, "yes"):
            with self.subTest(look_up=bad_bool), self.assertRaises(TypeError):
                helper.start(TASK, HOLDER, look_up=bad_bool)

        for bad_outcome in (1, "done"):
            with self.subTest(outcome=bad_outcome), self.assertRaises(TypeError):
                helper.finish(TASK, 1, bad_outcome)
        for bad_state in (m.TaskClaimState.Held, m.TaskClaimState.Released):
            with self.subTest(state=bad_state):
                refused = helper.finish(TASK, 1, bad_state)
                self.assertEqual((refused.answer, refused.status), (m.TaskAnswer.Refused, CL_ERR_INVALID_ARG))

        for label, call in (
            ("task", lambda: helper.start("\ud800", HOLDER, look_up=False)),
            ("holder", lambda: helper.start(TASK, "\ud800", look_up=False)),
            ("note", lambda: helper.start(TASK, HOLDER, note="\ud800", look_up=False)),
            ("request_id", lambda: helper.start(TASK, HOLDER, request_id="\ud800", look_up=False)),
            ("task", lambda: helper.confirm("\ud800", 1, 600, 0)),
            ("task", lambda: helper.finish("\ud800", 1, m.TaskClaimState.Done)),
            ("text", lambda: helper.finish(TASK, 1, m.TaskClaimState.Done, text="\ud800")),
            ("error_type", lambda: helper.finish(TASK, 1, m.TaskClaimState.Failed, error_type="\ud800")),
        ):
            with self.subTest(surrogate=label), self.assertRaisesRegex(ValueError, label):
                call()
        for label, event_id in (
            ("chronicle", lambda: m.EventId("\ud800", "results", 1, 1, 1)),
            ("story", lambda: m.EventId(CHRONICLE, "\ud800", 1, 1, 1)),
        ):
            with self.subTest(surrogate_event_id=label), self.assertRaises(ValueError):
                helper.finish(TASK, 1, m.TaskClaimState.Done, result=event_id())

    def test_concurrent_calls_on_one_helper(self):
        helper = m.TaskClaims(self.client, CHRONICLE, ask_for_ms=0, look_up_for_ms=0)
        self.seed_claim()
        self.assertEqual(self.host.command("durable_delay_ms 500"), "OK")
        self.addCleanup(self.host.command, "durable_delay_ms 0")

        def durable_calls():
            return int(self.host.command("counts").split()[2])

        before = durable_calls()
        results = {}

        def run_finish():
            results["finish"] = helper.finish(TASK, CLAIM_NUMBER, m.TaskClaimState.Done)

        def run_start():
            results["start"] = helper.start(TASK, HOLDER, look_up=False)

        def run_confirm():
            results["confirm"] = helper.confirm(TASK, CLAIM_NUMBER, 600, 0)

        finishing = threading.Thread(target=run_finish)
        starting = threading.Thread(target=run_start)
        confirming = threading.Thread(target=run_confirm)
        finishing.start()
        try:
            deadline = time.monotonic() + 2
            while durable_calls() == before and time.monotonic() < deadline:
                time.sleep(0.005)
            self.assertGreater(durable_calls(), before)
            starting.start()
            confirming.start()
            starting.join(5)
            confirming.join(5)
            self.assertFalse(starting.is_alive())
            self.assertFalse(confirming.is_alive())
        finally:
            finishing.join()

        self.assertEqual((results["start"].status, results["start"].answer), (0, m.TaskAnswer.Start))
        self.assertEqual((results["confirm"].status, results["confirm"].answer), (0, m.TaskAnswer.Start))
        self.assertEqual((results["finish"].status, results["finish"].answer), (0, m.TaskAnswer.Done))

    def test_long_start_does_not_block_release_or_disconnect(self):
        client = self.client
        status, _ = client.AcquireStory(CHRONICLE, "other.story")
        self.assertEqual(status, 0)

        busy = wire("iBQ", CL_ERR_RPC_CAPACITY, 0, 0) + wire_text("") + b"\0\0"
        self.assertEqual(self.host.command(f"task_claim_reply ClaimTask {busy.hex()}"), "OK")
        self.addCleanup(self.host.command, "task_claim_reply ClaimTask -")
        self.assertEqual(self.host.command(f"task_claim_reply ExtendTaskClaim {busy.hex()}"), "OK")
        self.addCleanup(self.host.command, "task_claim_reply ExtendTaskClaim -")

        helper = m.TaskClaims(client, CHRONICLE, ask_for_ms=8000)
        confirm_task = TASK + "/long-confirm"
        results = {}

        def run_start():
            results["start"] = helper.start(TASK, HOLDER, request_id="long-start", look_up=False)

        def run_confirm():
            results["confirm"] = helper.confirm(confirm_task, CLAIM_NUMBER, 600, time.time_ns() + 36_000_000_000)

        starting = threading.Thread(target=run_start)
        confirming = threading.Thread(target=run_confirm)
        starting.start()
        confirming.start()
        try:
            start_marker = b"long-start".hex()
            confirm_marker = confirm_task.encode().hex()
            deadline = time.monotonic() + 2
            while time.monotonic() < deadline:
                claim_req = self.host.command("task_claim_request ClaimTask")
                extend_req = self.host.command("task_claim_request ExtendTaskClaim")
                if start_marker in claim_req and confirm_marker in extend_req:
                    break
                time.sleep(0.01)
            self.assertIn(start_marker, self.host.command("task_claim_request ClaimTask"))
            self.assertIn(confirm_marker, self.host.command("task_claim_request ExtendTaskClaim"))

            t0 = time.monotonic()
            released = client.ReleaseStory(CHRONICLE, "other.story")
            rel_elapsed = time.monotonic() - t0
            self.assertEqual(released, 0)
            self.assertLess(rel_elapsed, 2.0)

            t1 = time.monotonic()
            disconnected = client.Disconnect()
            disc_elapsed = time.monotonic() - t1
            self.assertEqual(disconnected, 0)
            self.assertLess(disc_elapsed, 2.0)
            self.assertTrue(starting.is_alive())
            self.assertTrue(confirming.is_alive())
        finally:
            starting.join(12)
            confirming.join(12)

        self.assertFalse(starting.is_alive())
        self.assertFalse(confirming.is_alive())
        self.assertEqual(results["start"].answer, m.TaskAnswer.Unknown)
        self.assertEqual(results["start"].request_id, "long-start")
        self.assertEqual(results["confirm"].answer, m.TaskAnswer.StartUnconfirmed)

    def answer_claims(self, rpc, reply, delay_ms):
        """The peer answers each call of that kind with these bytes after delay_ms."""
        self.assertEqual(self.host.command(f"task_claim_delay {rpc} {delay_ms}"), "OK")
        self.addCleanup(self.host.command, f"task_claim_delay {rpc} 0")
        self.assertEqual(self.host.command(f"task_claim_reply {rpc} {reply.hex()}"), "OK")
        self.addCleanup(self.host.command, f"task_claim_reply {rpc} -")

    def held(self, left_s):
        """An answer with a held task claim that has left_s seconds left."""
        now = CLAIM_NUMBER - int(left_s * SECOND)
        return wire("iBQ", 0, 1, now) + wire_text(REQUEST) + b"\1" + wire_claim(1) + b"\0"

    def without_gil(self, hold_s, call):
        """Another thread takes the GIL when the call releases it, and keeps it for hold_s seconds."""
        interval = sys.getswitchinterval()
        usleep = ctypes.PyDLL(None).usleep  # keeps the GIL
        go, kept = threading.Event(), []

        def keep():
            go.wait()
            usleep(int(hold_s * 1_000_000))
            kept.append(True)

        thread = threading.Thread(target=keep)
        try:
            # Before the start, so that no wait of the thread for the GIL has the old interval: it gets the GIL
            # from the call, not before it.
            sys.setswitchinterval(60)
            thread.start()
            go.set()
            result = call()
            self.assertTrue(kept, "the call had the GIL back before the other thread took it")
        finally:
            sys.setswitchinterval(interval)
            go.set()
            thread.join()
        return result

    def check_ended(self, result):
        self.assertEqual((result.answer, result.status), (m.TaskAnswer.Unknown, CL_ERR_TASK_CLAIM_LOST))
        self.assertEqual(result.request_id, REQUEST)
        self.assertEqual(result.claim.number, CLAIM_NUMBER)
        self.assertEqual(result.now, result.claim.until)
        self.assertEqual(result.reason, "The time of the task claim was over before this answer.")

    def test_gil_held_until_the_claim_ended(self):
        helper = m.TaskClaims(self.client, CHRONICLE, ask_for_ms=0)
        for name, rpc, call in (
            ("start", "ClaimTask", lambda: helper.start(TASK, HOLDER, request_id=REQUEST, look_up=False)),
            ("confirm", "ExtendTaskClaim", lambda: helper.confirm(TASK, CLAIM_NUMBER, 1, 0)),
        ):
            with self.subTest(call=name):
                # The visor's answer comes after 0.5 s. That leaves 2.5 s for a busy host before the client itself
                # sees the end, and the other thread keeps the GIL for 2 s longer than the claim lasts.
                self.answer_claims(rpc, self.held(3), 500)
                self.check_ended(self.without_gil(5, call))
                self.answer_claims(rpc, self.held(60), 500)
                in_time = self.without_gil(1, call)
                self.assertEqual((in_time.answer, in_time.status, in_time.request_id, in_time.reason),
                                 (m.TaskAnswer.Start, 0, REQUEST, ""))
                self.assertEqual(in_time.claim.until - in_time.now, 60 * SECOND)

    def test_gil_held_until_an_unconfirmed_claim_has_too_little_time(self):
        helper = m.TaskClaims(self.client, CHRONICLE)
        silent = wire("iBQ", CL_ERR_OUTCOME_UNCONFIRMED, 0, 0) + wire_text("") + b"\0\0"
        # The question takes 2 s. 4.8 s are left until an unconfirmed claim is no longer enough, so there is no
        # time for a second question of 2 s after the pause of 1 s.
        self.answer_claims("ExtendTaskClaim", silent, 2000)
        for hold_s, answer, reason in (
            (6, m.TaskAnswer.Unknown, "Too little time was left on the task claim to start without an answer."),
            (2.3, m.TaskAnswer.StartUnconfirmed, "The visor did not confirm the task claim."),
        ):
            with self.subTest(hold_s=hold_s):
                valid_until = time.time_ns() + int(34.8 * SECOND)
                result = self.without_gil(hold_s, lambda: helper.confirm(TASK, CLAIM_NUMBER, 600, valid_until))
                self.assertEqual((result.answer, result.status, result.reason),
                                 (answer, CL_ERR_OUTCOME_UNCONFIRMED, reason))

    def test_start_counts_the_time_from_the_call_that_was_answered(self):
        """The claim lasts less than the whole start with its first call, which got no answer."""
        silent = wire("iBQ", CL_ERR_OUTCOME_UNCONFIRMED, 0, 0) + wire_text("") + b"\0\0"
        self.answer_claims("ClaimTask", silent, 1500)
        helper = m.TaskClaims(self.client, CHRONICLE)

        def calls():
            return int(self.host.command("task_claim_calls ClaimTask"))

        before = calls()
        results = {}

        def run_start():
            started = time.monotonic()
            results["start"] = helper.start(TASK, HOLDER, request_id=REQUEST, look_up=False)
            results["seconds"] = time.monotonic() - started

        starting = threading.Thread(target=run_start)
        starting.start()
        try:
            deadline = time.monotonic() + 30
            while calls() == before and time.monotonic() < deadline:
                time.sleep(0.01)
            # The first call has its answer already. The next one comes 1 s after it and also takes 1.5 s.
            self.answer_claims("ClaimTask", self.held(3.9), 1500)
        finally:
            starting.join()
        self.assertGreater(calls(), before + 1)
        self.assertGreater(results["seconds"], 3.9)
        self.assertEqual((results["start"].answer, results["start"].status), (m.TaskAnswer.Start, 0))

    def test_finish_while_story_handles_are_ended(self):
        """finish writes nothing if it cannot use a story handle within 5 s."""
        client = self.client
        helper = m.TaskClaims(client, CHRONICLE)
        records = self.host.command("counts")
        # While a story is destroyed, no story handle can be used. Each call gets its answer after 3 s, and one
        # waits for the other, so they take 9 s together.
        self.assertEqual(self.host.command("gil_gate 1000000 3000"), "OK")
        self.addCleanup(self.host.command, "gil_gate 0 0")

        def destroy(after_s):
            time.sleep(after_s)
            client.DestroyStory(CHRONICLE, "other.story")

        destroying = [threading.Thread(target=destroy, args=(after_s,)) for after_s in (0, 1, 3.5)]
        for thread in destroying:
            thread.start()
        try:
            time.sleep(1.5)
            finished = helper.finish(TASK, CLAIM_NUMBER, m.TaskClaimState.Done)
        finally:
            for thread in destroying:
                thread.join()
        self.assertEqual((finished.answer, finished.status, finished.record_missing),
                         (m.TaskAnswer.Unknown, CL_ERR_DEADLINE_EXCEEDED, True))
        self.assertIsNone(finished.outcome_record)
        self.assertEqual(self.host.command("counts"), records)

    def test_keep_alive_and_disconnect_waits_for_helper(self):
        client = self.client
        helper = m.TaskClaims(client, CHRONICLE, ask_for_ms=0)
        watcher = weakref.ref(client)
        del type(self).client
        del client
        client = watcher()
        type(self).client = client
        self.assertIsNotNone(client, "The helper released its Client")
        self.seed_claim()
        self.assertEqual(self.host.command("durable_delay_ms 1000"), "OK")
        self.addCleanup(self.host.command, "durable_delay_ms 0")

        def durable_calls():
            return int(self.host.command("counts").split()[2])

        before = durable_calls()
        results = {}
        disconnected = threading.Event()

        def finish():
            results["finish"] = helper.finish(TASK, CLAIM_NUMBER, m.TaskClaimState.Done)

        def disconnect():
            results["disconnect"] = client.Disconnect()
            disconnected.set()

        finishing = threading.Thread(target=finish)
        closing = threading.Thread(target=disconnect)
        finishing.start()
        try:
            deadline = time.monotonic() + 2
            while durable_calls() == before and time.monotonic() < deadline:
                time.sleep(0.005)
            self.assertGreater(durable_calls(), before, "The fake peer did not receive the outcome write")
            closing.start()
            self.assertFalse(disconnected.wait(0.25), "Disconnect returned while the outcome write was pending")
        finally:
            finishing.join()
            if closing.ident is not None:
                closing.join()

        finished = results["finish"]
        self.assertEqual((finished.status, finished.answer), (0, m.TaskAnswer.Done))
        self.assertFalse(finished.record_missing)
        self.assertEqual(finished.claim.result, finished.outcome_record)
        self.assertEqual(results["disconnect"], 0)
        started_after = helper.start(TASK, HOLDER, request_id="disconnected")
        self.assertEqual(
            (started_after.answer, started_after.status, started_after.task, started_after.request_id),
            (m.TaskAnswer.Unknown, CL_ERR_NO_CONNECTION, TASK, "disconnected"),
        )
        self.assertFalse(started_after.record_missing)
        finished_after = helper.finish(TASK, 1, m.TaskClaimState.Done)
        self.assertEqual(
            (finished_after.answer, finished_after.status, finished_after.task, finished_after.record_missing),
            (m.TaskAnswer.Unknown, CL_ERR_NO_CONNECTION, TASK, True),
        )
        confirmed_after = helper.confirm(TASK, 1, 600, time.time_ns() + 30_900_000_000)
        self.assertEqual(
            (confirmed_after.answer, confirmed_after.status, confirmed_after.task),
            (m.TaskAnswer.StartUnconfirmed, CL_ERR_NO_CONNECTION, TASK),
        )


class TaskHelperReaderTest(unittest.TestCase):
    def test_unconnected_then_reader_lookup_and_repr(self):
        host = FakeKeeperHost(HOST_BINARY)
        self.addCleanup(host.close)
        self.assertEqual(host.command("replay_enabled 1"), "OK")
        self.assertEqual(host.command("replay_complete 1"), "OK")
        self.assertEqual(host.command("replay_complete_through 1000"), "OK")
        self.assertEqual(host.command("replay_events 0"), "OK")

        current = (
            TARGET + wire_text(HOLDER) + wire_text("") + wire_text(REQUEST)
            + wire("QQQB", 2, 1000, 600_000_001_000, 1) + b"\0"
        )
        previous = (
            TARGET + wire_text(HOLDER) + wire_text("old") + wire_text("prev-req")
            + wire("QQQB", 1, 500, 600_000_000_500, 4) + b"\0"
        )
        claim_reply = wire("iBQ", 0, 0, 1000) + wire_text(REQUEST) + b"\1" + current + b"\1" + previous
        self.assertEqual(host.command(f"task_claim_reply ClaimTask {claim_reply.hex()}"), "OK")
        host.command("task_claim_reply ListTaskClaims " + (wire("iQQ", 0, 1000, 1) + current + b"\0").hex())

        portal = m.ClientPortalServiceConf("ofi+tcp", "127.0.0.1", host.port, host.provider_id)
        query = m.ClientQueryServiceConf("ofi+tcp", "127.0.0.1", free_loopback_port(), 75)
        reader = m.Client(portal, query)
        helper = m.TaskClaims(reader, CHRONICLE, look_up_for_ms=2000)

        with self.subTest("unconnected_start"):
            before = time.monotonic()
            started_before = helper.start(TASK, HOLDER, request_id="keep-me")
            self.assertLess(time.monotonic() - before, 2.0)
            self.assertEqual(
                (started_before.answer, started_before.status, started_before.task, started_before.request_id),
                (m.TaskAnswer.Unknown, CL_ERR_NO_CONNECTION, TASK, "keep-me"),
            )

        with self.subTest("unconnected_finish"):
            before = time.monotonic()
            finished_before = helper.finish(TASK, 1, m.TaskClaimState.Done)
            self.assertLess(time.monotonic() - before, 2.0)
            self.assertEqual((finished_before.answer, finished_before.status, finished_before.task,
                              finished_before.record_missing),
                             (m.TaskAnswer.Unknown, CL_ERR_NO_CONNECTION, TASK, True))

        with self.subTest("unconnected_confirm"):
            before = time.monotonic()
            confirmed_before = helper.confirm(TASK, 1, 600, time.time_ns() + 30_900_000_000)
            self.assertLess(time.monotonic() - before, 2.0)
            self.assertEqual((confirmed_before.answer, confirmed_before.status, confirmed_before.task),
                             (m.TaskAnswer.StartUnconfirmed, CL_ERR_NO_CONNECTION, TASK))

        self.assertEqual(reader.Connect(), 0)
        self.addCleanup(reader.Disconnect)

        started = helper.start(TASK, HOLDER, request_id=REQUEST)
        self.assertEqual((started.status, started.answer), (0, m.TaskAnswer.Start))
        self.assertIsNotNone(started.previous)
        self.assertEqual(started.previous.number, 1)
        self.assertIn("previous=TaskClaim(", repr(started))

    def test_disconnect_during_start_acquire(self):
        host = FakeKeeperHost(HOST_BINARY)
        self.addCleanup(host.close)
        self.assertEqual(host.command("replay_enabled 1"), "OK")
        self.assertEqual(host.command("replay_complete 1"), "OK")
        self.assertEqual(host.command("replay_complete_through 1000"), "OK")
        self.assertEqual(host.command("replay_events 0"), "OK")

        portal = m.ClientPortalServiceConf("ofi+tcp", "127.0.0.1", host.port, host.provider_id)
        query = m.ClientQueryServiceConf("ofi+tcp", "127.0.0.1", free_loopback_port(), 75)
        reader = m.Client(portal, query)
        self.assertEqual(reader.Connect(), 0)
        self.addCleanup(lambda: reader.Disconnect() if reader.client_id() else None)

        self.assertEqual(host.command("metadata_delay 1"), "OK")
        self.addCleanup(host.command, "metadata_delay 0")

        helper = m.TaskClaims(reader, CHRONICLE, ask_for_ms=0, look_up_for_ms=2000)
        before_acq = int(host.command("acquisitions").split()[1])
        results = {}

        def run_start():
            results["start"] = helper.start(TASK, HOLDER, request_id="acquire-race", look_up=True)

        starting = threading.Thread(target=run_start)
        starting.start()
        try:
            deadline = time.monotonic() + 2
            while int(host.command("acquisitions").split()[1]) == before_acq and time.monotonic() < deadline:
                time.sleep(0.01)
            self.assertGreater(int(host.command("acquisitions").split()[1]), before_acq)

            status = reader.Disconnect()
            self.assertIn(status, (0, CL_ERR_OUTCOME_UNCONFIRMED))
            if status == CL_ERR_OUTCOME_UNCONFIRMED:
                self.assertNotEqual(reader.client_id(), 0)
                retry_deadline = time.monotonic() + 3.0
                while status == CL_ERR_OUTCOME_UNCONFIRMED and time.monotonic() < retry_deadline:
                    time.sleep(0.05)
                    status = reader.Disconnect()
                self.assertEqual(status, 0)
        finally:
            starting.join(6)

        self.assertFalse(starting.is_alive())
        self.assertIn("start", results)


if __name__ == "__main__":
    HOST_BINARY = sys.argv.pop(1)
    unittest.main()
