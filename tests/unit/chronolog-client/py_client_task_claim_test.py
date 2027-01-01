import ctypes
import os
import struct
import sys
import threading
import unittest

import py_chronolog_client as m
from py_client_gil_test import FakeKeeperHost

UINT64_MAX = 2**64 - 1
CHRONICLE = "chron"
TASK = "melt/é\0right"
HOLDER = "worker"
REQUEST = "request id"
NOTE = "job 42"


# The native peer captures cereal binary tuples, starting with the client ID.
def wire(fmt, *values):
    return struct.pack("=" + fmt, *values)


def wire_text(text):
    raw = text.encode()
    return wire("Q", len(raw)) + raw


TARGET = wire_text(CHRONICLE) + wire_text(TASK)
EVENT = wire_text(CHRONICLE) + wire_text("results") + wire("QQI", UINT64_MAX, UINT64_MAX, 7)


def wire_claim(state, result=b"", note=None):
    return (
        TARGET + wire_text(HOLDER) + (wire_text(NOTE) if note is None else note) + wire_text(REQUEST)
        + wire("QQQB", UINT64_MAX, UINT64_MAX - 10, UINT64_MAX, state)
        + wire("B", bool(result)) + result
    )


class TaskClaimTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.host = FakeKeeperHost(HOST_BINARY)
        cls.addClassCleanup(cls.host.close)
        cls.client = m.Client(m.ClientPortalServiceConf("ofi+tcp", "127.0.0.1", cls.host.port, cls.host.provider_id))
        if cls.client.Connect() != 0:
            raise RuntimeError("Connect failed")
        cls.addClassCleanup(cls.client.Disconnect)

    def request(self, method):
        return bytes.fromhex(self.host.command("task_claim_request " + method))

    def override(self, method, reply):
        self.assertEqual(self.host.command(f"task_claim_reply {method} {reply.hex()}"), "OK")
        self.addCleanup(self.host.command, f"task_claim_reply {method} -")

    def call(self, method, expected, *args, **kwargs):
        fn = getattr(self.client, method)
        self.assertEqual(self.host.command("gil_gate 8 2000"), "OK")
        stop = threading.Event()

        def beat():
            while not stop.is_set():
                self.host.command("gil_beat")

        thread = threading.Thread(target=beat)
        thread.start()
        try:
            reply = fn(*args, **kwargs)
        finally:
            stop.set()
            thread.join()
            self.assertEqual(self.host.command("gil_gate 0 0"), "OK")
        self.assertEqual(reply.status, 0, f"{method} failed or held the GIL")
        self.assertEqual(self.request(method), wire("Q", self.client.client_id()) + expected)
        return reply

    def check_claim(self, claim, state, result):
        self.assertIsInstance(claim, m.TaskClaim)
        self.assertEqual(
            (claim.chronicle, claim.task, claim.holder, claim.note, claim.request_id,
             claim.number, claim.claimed_at, claim.until, claim.state, claim.result),
            (CHRONICLE, TASK, HOLDER, NOTE, REQUEST,
             UINT64_MAX, UINT64_MAX - 10, UINT64_MAX, state, result),
        )
        self.assertIn(repr(TASK), repr(claim))

    def test_claim_and_take_over(self):
        for method in ("ClaimTask", "TakeOverTaskClaim"):
            with self.subTest(method=method):
                expected = (
                    TARGET + wire_text(HOLDER) + wire("Q", UINT64_MAX)
                    + wire_text(NOTE) + wire_text(REQUEST) + wire("Q", UINT64_MAX)
                )
                if method == "TakeOverTaskClaim":
                    reply = self.call(
                        method, expected, CHRONICLE, TASK, HOLDER, UINT64_MAX, UINT64_MAX, NOTE, REQUEST,
                    )
                else:
                    reply = self.call(
                        method, expected, CHRONICLE, TASK, HOLDER, UINT64_MAX, note=NOTE,
                        request_id=REQUEST, after=UINT64_MAX,
                    )
                self.assertIsInstance(reply, m.TaskClaimReply)
                self.assertEqual((reply.own, reply.request_id, reply.previous), (True, REQUEST, None))
                self.assertEqual(
                    (reply.claim.chronicle, reply.claim.task, reply.claim.holder), (CHRONICLE, TASK, HOLDER),
                )
                self.assertEqual(
                    (reply.claim.note, reply.claim.request_id, reply.claim.state, reply.claim.result),
                    (NOTE, REQUEST, m.TaskClaimState.Held, None),
                )
                self.assertEqual(reply.claim.claimed_at, reply.now)
                self.assertEqual(reply.left(), reply.claim.until - reply.now)
                self.assertIn("status=0", repr(reply))

    def test_defaults(self):
        reply = self.client.ClaimTask(CHRONICLE, TASK, HOLDER, 60)
        self.assertEqual(reply.status, 0)
        self.assertTrue(reply.request_id)
        self.assertEqual((reply.claim.number, reply.claim.note, reply.claim.request_id), (1, "", reply.request_id))
        with self.assertRaisesRegex(TypeError, "after"):
            self.client.TakeOverTaskClaim(CHRONICLE, TASK, HOLDER, 1)

        finished = self.client.FinishTaskClaim(CHRONICLE, TASK, 1, m.TaskClaimState.Failed)
        self.assertEqual(finished.status, 0)
        self.assertIsNone(finished.claim.result)
        self.assertEqual(self.request("FinishTaskClaim"),
                         wire("Q", self.client.client_id()) + TARGET + wire("QBBB", 1, 3, 0, 0))

        page = self.client.ListTaskClaims(CHRONICLE, after=TASK)
        self.assertEqual((page.status, page.claims, page.more), (0, [], False))
        self.assertEqual(self.request("ListTaskClaims"),
                         wire("Q", self.client.client_id()) + wire_text(CHRONICLE) + wire_text("")
                         + wire("BQ", 0, 0) + wire_text(TASK) + wire("I", 100))

    def test_extend(self):
        for note, payload in ((None, b"\0"), ("", b"\1" + wire_text(""))):
            with self.subTest(note=note):
                reply = self.call(
                    "ExtendTaskClaim", TARGET + wire("QQ", UINT64_MAX, 10) + payload,
                    CHRONICLE, TASK, UINT64_MAX, 10, note=note,
                )
                self.assertEqual((reply.claim.number, reply.claim.state, reply.left()),
                                 (UINT64_MAX, m.TaskClaimState.Held, 10**10))

    def test_finish(self):
        result = m.EventId(CHRONICLE, "results", UINT64_MAX, UINT64_MAX, 7)
        for note, payload in ((None, b"\0"), ("", b"\1" + wire_text(""))):
            with self.subTest(note=note):
                reply = self.call(
                    "FinishTaskClaim", TARGET + wire("QB", UINT64_MAX, 2) + b"\1" + EVENT + payload,
                    CHRONICLE, TASK, UINT64_MAX, m.TaskClaimState.Done, result=result, note=note,
                )
                self.assertIsInstance(reply.claim.result, m.EventId)
                self.assertEqual(reply.claim.result, result)
                self.assertEqual((reply.claim.state, reply.left()), (m.TaskClaimState.Done, 0))

    def test_release(self):
        reply = self.call(
            "ReleaseTaskClaim", TARGET + wire("Q", UINT64_MAX), CHRONICLE, TASK, UINT64_MAX,
        )
        self.assertEqual((reply.claim.number, reply.claim.state, reply.left()),
                         (UINT64_MAX, m.TaskClaimState.Released, 0))

    def test_list(self):
        self.assertTrue(hasattr(self.client, "ListTaskClaims"))
        self.override("ListTaskClaims", wire("iQQ", 0, UINT64_MAX - 1, 1) + wire_claim(3, EVENT) + b"\1")
        result = m.EventId(CHRONICLE, "results", UINT64_MAX, UINT64_MAX, 7)
        reply = self.call(
            "ListTaskClaims", TARGET + wire("BQB", 1, 1, 3) + wire_text("") + wire("I", 1000),
            CHRONICLE, prefix=TASK, exact=True, states=[m.TaskClaimState.Failed], limit=1000,
        )
        self.assertIsInstance(reply, m.TaskClaimList)
        self.assertEqual((reply.now, reply.more, len(reply.claims)), (UINT64_MAX - 1, True, 1))
        self.check_claim(reply.claims[0], m.TaskClaimState.Failed, result)
        self.assertIn("more=True", repr(reply))

    def held(self, left):
        """The answer to a call that holds the task for `left` more nanoseconds."""
        return wire("iBQ", 0, 1, UINT64_MAX - left) + wire_text(REQUEST) + b"\1" + wire_claim(1) + b"\0"

    def calls_that_hold(self, delay_ms):
        """The calls whose success says that the caller holds the task, each answered after delay_ms."""
        calls = {
            "ClaimTask": lambda: self.client.ClaimTask(CHRONICLE, TASK, HOLDER, 1, request_id=REQUEST),
            "TakeOverTaskClaim": lambda: self.client.TakeOverTaskClaim(
                CHRONICLE, TASK, HOLDER, 1, after=1, request_id=REQUEST),
            "ExtendTaskClaim": lambda: self.client.ExtendTaskClaim(CHRONICLE, TASK, UINT64_MAX, 1),
        }
        for method in calls:
            self.assertEqual(self.host.command(f"task_claim_delay {method} {delay_ms}"), "OK")
            self.addCleanup(self.host.command, f"task_claim_delay {method} 0")
        return calls.items()

    def check_late(self, method, late):
        self.assertEqual((late.status, late.left()), (-23, 0))
        self.assertIsNone(late.claim)
        if method != "ExtendTaskClaim":
            self.assertEqual(late.request_id, REQUEST)

    def test_gil_held_until_the_claim_ended(self):
        interval = sys.getswitchinterval()
        self.addCleanup(sys.setswitchinterval, interval)
        usleep = ctypes.PyDLL(None).usleep  # keeps the GIL

        def call_without_gil(call):
            """Another thread takes the GIL when the call releases it, and keeps it for 2 s."""
            go, kept = threading.Event(), []

            def keep():
                go.wait()
                usleep(2000000)
                kept.append(True)

            thread = threading.Thread(target=keep)
            try:
                # Before the start, so that no wait of the thread for the GIL has the old interval: it gets the
                # GIL from the call, not before it.
                sys.setswitchinterval(60)
                thread.start()
                go.set()
                reply = call()
                self.assertTrue(kept, "the call had the GIL back before the other thread took it")
            finally:
                sys.setswitchinterval(interval)
                thread.join()
            return reply

        # The answer waits long enough for the other thread to take the GIL.
        for method, call in self.calls_that_hold(delay_ms=300):
            with self.subTest(method=method):
                self.override(method, self.held(10**9))
                self.check_late(method, call_without_gil(call))
                self.override(method, self.held(60 * 10**9))
                in_time = call_without_gil(call)
                self.assertEqual((in_time.status, in_time.left()), (0, 60 * 10**9))

    def test_answer_after_the_claim_ended(self):
        for method, call in self.calls_that_hold(delay_ms=100):
            with self.subTest(method=method):
                # 90 ms are left when the visor reads its clock, and the answer takes 100 ms.
                self.override(method, self.held(90 * 10**6))
                self.check_late(method, call())
                self.override(method, self.held(60 * 10**9))
                in_time = call()
                self.assertEqual((in_time.status, in_time.left()), (0, 60 * 10**9))

    def test_refusals_and_optional_claims(self):
        self.assertTrue(hasattr(self.client, "ClaimTask"))
        for name, code in (
            ("CL_ERR_TASK_CLAIM_HELD", -33), ("CL_ERR_TASK_DONE", -34),
            ("CL_ERR_TASK_FAILED_BEFORE", -35), ("CL_ERR_TASK_CLAIM_LOST", -36),
        ):
            with self.subTest(name=name):
                self.assertEqual(getattr(m, name), code)
        self.override(
            "ClaimTask",
            wire("iBQ", -33, 1, UINT64_MAX - 1) + wire_text(REQUEST)
            + b"\1" + wire_claim(1) + b"\1" + wire_claim(5, EVENT),
        )
        reply = self.client.ClaimTask(CHRONICLE, TASK, HOLDER, 10, request_id=REQUEST)
        self.assertEqual((reply.status, reply.own, reply.left()), (-33, True, 1))
        self.check_claim(reply.claim, m.TaskClaimState.Held, None)
        self.check_claim(reply.previous, m.TaskClaimState.Replaced,
                         m.EventId(CHRONICLE, "results", UINT64_MAX, UINT64_MAX, 7))
        self.assertIn("previous=TaskClaim(", repr(reply))
        self.override("ReleaseTaskClaim", wire("iBQ", -3, 0, 0) + wire_text("") + b"\0\0")
        reply = self.client.ReleaseTaskClaim(CHRONICLE, TASK, 1)
        self.assertEqual((reply.status, reply.claim, reply.previous, reply.left()), (-3, None, None, 0))
        self.assertIn("claim=None", repr(reply))

    def test_repr_with_malformed_text(self):
        bad_note = wire("Q", 1) + b"\xff"
        bad_event = bad_note + wire_text("results") + wire("QQI", 1, 2, 3)
        reply = wire("iQQ", 0, 1, 1) + wire_claim(6, bad_event, note=bad_note) + b"\0"
        self.override("ListTaskClaims", reply)
        page = self.client.ListTaskClaims(CHRONICLE)
        self.assertEqual(page.claims[0].state, m.TaskClaimState.Expired)
        self.assertIn(r"\xff", repr(page))
        self.assertIn("state=expired", repr(page))
        self.assertIn("result=EventId(", repr(page))

    def test_integer_arguments(self):
        for method, args, kwargs, fields in (
            ("ClaimTask", (CHRONICLE, TASK, HOLDER), {"seconds": 10}, ("seconds", "after")),
            ("TakeOverTaskClaim", (CHRONICLE, TASK, HOLDER), {"seconds": 10, "after": 1}, ("seconds", "after")),
            ("ExtendTaskClaim", (CHRONICLE, TASK), {"number": 1, "seconds": 10}, ("number", "seconds")),
            ("FinishTaskClaim", (CHRONICLE, TASK), {"number": 1}, ("number",)),
            ("ReleaseTaskClaim", (CHRONICLE, TASK), {}, ("number",)),
            ("ListTaskClaims", (CHRONICLE,), {}, ("limit",)),
        ):
            with self.subTest(method=method):
                fn = getattr(self.client, method)
                if method == "FinishTaskClaim":
                    kwargs["outcome"] = m.TaskClaimState.Done
                for field in fields:
                    for value in (-1, 1.0, True, False, UINT64_MAX + 1):
                        with self.subTest(field=field, value=value), self.assertRaisesRegex(TypeError, field):
                            fn(*args, **(kwargs | {field: value}))
        for limit in (0, 1001, 2**32 + 1, UINT64_MAX):
            with self.subTest(limit=limit):
                self.assertEqual(self.client.ListTaskClaims(CHRONICLE, limit=limit).status, -2)

    def text_arguments(self):
        target = dict(chronicle=CHRONICLE, task=TASK)
        start = dict(target, holder=HOLDER, seconds=60, note=NOTE, request_id=REQUEST)
        return (
            ("ClaimTask", start, ("chronicle", "task", "holder", "note", "request_id")),
            ("TakeOverTaskClaim", dict(start, after=1), ("chronicle", "task", "holder", "note", "request_id")),
            ("ExtendTaskClaim", dict(target, number=1, seconds=60, note=NOTE), ("chronicle", "task", "note")),
            ("FinishTaskClaim", dict(target, number=1, outcome=m.TaskClaimState.Done, note=NOTE),
             ("chronicle", "task", "note")),
            ("ReleaseTaskClaim", dict(target, number=1), ("chronicle", "task")),
            ("ListTaskClaims", dict(chronicle=CHRONICLE, prefix=TASK, after="a"), ("chronicle", "prefix", "after")),
        )

    def test_surrogates_are_rejected_before_rpc(self):
        invalid = "\ud800"
        for method, args, fields in self.text_arguments():
            fn = getattr(self.client, method)
            # Seed the snapshot with a different chronicle so a request for
            # the tested chronicle cannot match it.
            self.assertEqual(fn(**(args | {"chronicle": "snapshot"})).status, 0)
            previous = self.request(method)
            for field in fields:
                with self.subTest(method=method, field=field):
                    with self.assertRaises(UnicodeEncodeError):
                        fn(**(args | {field: invalid}))
                    self.assertEqual(self.request(method), previous)

            if method == "FinishTaskClaim":
                for chronicle, story in ((invalid, "story"), (CHRONICLE, invalid)):
                    result = m.EventId(chronicle, story, 1, 2, 3)
                    with self.subTest(chronicle=chronicle, story=story):
                        with self.assertRaises(UnicodeEncodeError):
                            fn(**args, result=result)
                        self.assertEqual(self.request(method), previous)

        previous_list = self.request("ListTaskClaims")
        with self.assertRaises(UnicodeEncodeError):
            self.client.ListTaskClaims(CHRONICLE, prefix=invalid, limit=1001)
        self.assertEqual(self.request("ListTaskClaims"), previous_list)

    def test_read_only_members(self):
        reply = self.client.ClaimTask(CHRONICLE, TASK, HOLDER, 60, request_id=REQUEST)
        page = self.client.ListTaskClaims(CHRONICLE)
        for obj, fields in (
            (reply.claim, ("chronicle", "task", "holder", "note", "request_id", "number",
                           "claimed_at", "until", "state", "result")),
            (reply, ("status", "own", "now", "request_id", "claim", "previous")),
            (page, ("status", "now", "claims", "more")),
        ):
            for field in fields:
                with self.subTest(type=type(obj).__name__, field=field), self.assertRaises(AttributeError):
                    setattr(obj, field, getattr(obj, field))

    def test_string_and_state_types(self):
        for method, args, fields in self.text_arguments():
            fn = getattr(self.client, method)
            for field in fields:
                with self.subTest(method=method, field=field), self.assertRaisesRegex(TypeError, field):
                    fn(**(args | {field: b"bytes"}))
        for states in (1, (m.TaskClaimState.Held,), [1], ["held"]):
            with self.subTest(states=states), self.assertRaisesRegex(TypeError, "states"):
                self.client.ListTaskClaims(CHRONICLE, states=states)


if __name__ == "__main__":
    HOST_BINARY = sys.argv.pop(1)
    os.environ.setdefault("FI_TCP_IFACE", "lo")
    unittest.main()
