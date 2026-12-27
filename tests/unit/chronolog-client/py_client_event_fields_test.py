import ctypes
from decimal import Decimal
from fractions import Fraction
import sys
import threading
import time
import unittest

import py_chronolog_client as m

from py_client_gil_test import FakeKeeperHost, free_loopback_port

CL_SUCCESS = 0
CL_ERR_INVALID_ARG = -2
CL_ERR_PARTIAL_RESULT = -18
CL_ERR_DEADLINE_EXCEEDED = -22


class LegacyHandle(m.StoryHandle):
    def __init__(self):
        super().__init__()
        self.records = []

    def log_event(self, record):
        self.records.append((record, ctypes.pythonapi.PyGILState_Check()))
        return 1234


class EventFieldsTest(unittest.TestCase):
    def test_value_classes(self):
        target = m.EventId(chronicle="chron", story="other", time=1_700_000_000_000_000_123, client_id=7, index=3)
        self.assertEqual((target.chronicle, target.story, target.client_id, target.index), ("chron", "other", 7, 3))
        self.assertIs(type(target.time), int)
        self.assertEqual(target.time, 1_700_000_000_000_000_123)
        self.assertEqual(target, m.EventId("chron", "other", target.time, 7, 3))
        self.assertNotEqual(target, m.EventId("chron", "other", target.time, 7, 4))
        self.assertIn(str(target.time), repr(target))
        link = m.EventLink(type="replaces", target=target)
        self.assertEqual((link.type, link.target), ("replaces", target))
        self.assertEqual(link, m.EventLink("replaces", m.EventId("chron", "other", target.time, 7, 3)))
        self.assertNotEqual(link, m.EventLink("other", target))
        self.assertIn(repr(target), repr(link))

    def test_plain_event_fields(self):
        event = m.Event(1, 2, 3, "plain")
        self.assertEqual((event.kind(), event.actor(), event.attributes(), event.links()), ("", "", {}, []))

    def test_event_id_requires_integer_components(self):
        class Indexable:
            def __index__(self):
                return 7

        for name, bits in (("time", 64), ("client_id", 64), ("index", 32)):
            parts = dict(chronicle="chron", story="story", time=1, client_id=2, index=3)
            for value in (1.0, Decimal("1.9"), Fraction(19, 10), -1, 1 << bits):
                with self.subTest(name=name, value=value), self.assertRaises(TypeError):
                    m.EventId(**(parts | {name: value}))
            with self.subTest(name=name):
                self.assertEqual(getattr(m.EventId(**(parts | {name: Indexable()})), name), 7)

    def test_legacy_subclass(self):
        handle = LegacyHandle()
        result = handle.append_event("legacy")
        self.assertIsInstance(result, m.AppendResult)
        self.assertEqual(
            (result.status, result.outcome, result.timestamp, result.event_index),
            (CL_SUCCESS, m.AppendOutcome.Acknowledged, 1234, 0),
        )
        durable = m.LogEventOptions()
        durable.durability = m.Durability.Durable
        for record, fields in (("legacy", {"kind": "failure"}), ("legacy", {"options": durable}), ("", {})):
            with self.subTest(record=record, fields=fields):
                result = handle.append_event(record, **fields)
                self.assertEqual(
                    (result.status, result.outcome, result.timestamp, result.event_index),
                    (CL_ERR_INVALID_ARG, m.AppendOutcome.NotSubmitted, 0, 0),
                )
        with self.assertRaises(UnicodeDecodeError):
            handle.append_event(b"\xff")
        self.assertEqual(handle.records, [("legacy", 1)])

    def test_argument_types(self):
        handle = LegacyHandle()
        for record in (None, 123, bytearray(b"record")):
            with self.subTest(record=record), self.assertRaisesRegex(TypeError, "record.*str.*bytes"):
                handle.append_event(record)
        link = m.EventLink("replaces", m.EventId("c", "s", 1, 7, 3))
        cases = (
            ({"attributes": [("k", "v")]}, "attributes.*dict.*list"),
            ({"attributes": {137: "value"}}, "137.*str"),
            ({"attributes": {"exit_code": 137}}, "attribute 'exit_code' must be a str, not int"),
            ({"links": 137}, "links.*iterable"),
            ({"links": iter([link, "bad"])}, r"links\[1\].*EventLink"),
        )
        for kwargs, message in cases:
            with self.subTest(kwargs=kwargs), self.assertRaisesRegex(TypeError, message):
                handle.append_event("record", **kwargs)
        self.assertEqual(handle.records, [])


class KeeperPlaybackTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.host = FakeKeeperHost(HOST_BINARY)
        cls.addClassCleanup(cls.host.close)
        portal = m.ClientPortalServiceConf("ofi+tcp", "127.0.0.1", cls.host.port, cls.host.provider_id)
        query = m.ClientQueryServiceConf("ofi+tcp", "127.0.0.1", free_loopback_port(), 75)
        cls.client = m.Client(portal, query)
        cls.addClassCleanup(cls.client.Disconnect)
        status = cls.client.Connect()
        if status != CL_SUCCESS:
            raise RuntimeError(f"Connect returned {status}")

    def setUp(self):
        status, self.handle = self.client.AcquireStory("chron", "story")
        self.assertEqual(status, CL_SUCCESS)
        self.addCleanup(self.client.ReleaseStory, "chron", "story")

    def assert_acknowledged(self, result):
        self.assertEqual(result.status, CL_SUCCESS)
        self.assertEqual(result.outcome, m.AppendOutcome.Acknowledged)
        self.assertGreater(result.timestamp, 0)

    def test_round_trip(self):
        plain = self.handle.append_event("café")
        self.assert_acknowledged(plain)
        target = m.EventId("chron", "story", plain.timestamp, self.client.client_id(), plain.event_index)
        link = m.EventLink("replaces", target)
        self.assertEqual(self.host.command("playback_saved 1"), "OK")
        events = m.EventList()

        durable = m.LogEventOptions()
        durable.durability = m.Durability.Durable
        attributes = {"exit_code": "137", "reason": "mémoire"}
        raw = b"a\x00\xffb"
        rich = self.handle.append_event(raw, kind="failure", actor="worker", attributes=attributes,
                                        links=iter([link]), options=durable)
        self.assert_acknowledged(rich)
        self.assertEqual(self.handle.playback(2, events), CL_SUCCESS)
        self.assertEqual(len(events), 2)
        self.assertEqual(events[0].log_record(), "café")
        self.assertEqual((events[0].kind(), events[0].actor(), events[0].attributes(), events[0].links()),
                         ("", "", {}, []))
        self.assertEqual((events[1].time(), events[1].index()), (rich.timestamp, rich.event_index))
        self.assertEqual(events[1].log_record_bytes(), raw)
        self.assertEqual((events[1].kind(), events[1].actor(), events[1].attributes(), events[1].links()),
                         ("failure", "worker", attributes, [link]))
        first = events[0]
        self.assertEqual(events[1].links()[0].target,
                         m.EventId("chron", "story", first.time(), first.client_id(), first.index()))

    def test_invalid_fields_are_not_sent(self):
        before = self.host.command("counts")
        target = m.EventId("chron", "\ud800", 42, 1, 0)
        self.assertEqual(target.story, "\ud800")
        link = m.EventLink("\ud800", m.EventId("chron", "story", 42, 1, 0))
        self.assertEqual(link.type, "\ud800")
        for fields in (
            {"kind": "é" * 33},
            {"attributes": {"key": "\ud800"}},
            {"links": [m.EventLink("replaces", target)]},
            {"links": [link]},
        ):
            with self.subTest(fields=fields):
                result = self.handle.append_event("record", **fields)
                self.assertEqual(
                    (result.status, result.outcome, result.timestamp, result.event_index),
                    (CL_ERR_INVALID_ARG, m.AppendOutcome.NotSubmitted, 0, 0),
                )
        self.assertEqual(self.host.command("counts"), before)

    def test_links_are_read_only_up_to_the_limit(self):
        link = m.EventLink("replaces", m.EventId("chron", "story", 42, 1, 0))
        before = self.host.command("counts")
        read = []

        # Finite, so that a binding that reads everything fails the count below
        # instead of filling the memory.
        def many_links():
            for number in range(1000):
                read.append(number)
                yield link

        result = self.handle.append_event("record", links=many_links())
        self.assertEqual(
            (result.status, result.outcome, result.timestamp, result.event_index),
            (CL_ERR_INVALID_ARG, m.AppendOutcome.NotSubmitted, 0, 0),
        )
        self.assertEqual(len(read), 17)
        self.assertEqual(self.host.command("counts"), before)
        self.assert_acknowledged(self.handle.append_event("record", links=[link] * 16))

    def test_attribute_keys_with_the_same_text_are_not_sent(self):
        # A str subclass can compare by identity, so one dict can hold both keys.
        class Key(str):
            __hash__ = object.__hash__

            def __eq__(self, other):
                return self is other

            def __repr__(self):
                raise RuntimeError("not for the message")

        attributes = {Key("exit_code"): "137", Key("exit_code"): "0"}
        self.assertEqual(len(attributes), 2)
        before = self.host.command("counts")
        with self.assertRaisesRegex(ValueError, "attribute 'exit_code' is given more than once"):
            self.handle.append_event("record", attributes=attributes)
        self.assertEqual(self.host.command("counts"), before)

    def test_unencodable_record_is_not_sent(self):
        before = self.host.command("counts")
        with self.assertRaises(UnicodeEncodeError):
            self.handle.append_event("out: \udcff")
        self.assertEqual(self.host.command("counts"), before)

    def test_durable_append_times_out_behind_release(self):
        records, durable_calls = self.host.command("counts").split()[1:3]
        self.assertEqual(self.host.command("record_delay_ms 1500"), "OK")
        written = []
        released = []
        release_started = threading.Event()

        def release_story():
            release_started.set()
            released.append(self.client.ReleaseStory("chron", "story"))

        writer = threading.Thread(target=lambda: written.append(self.handle.log_event("held")))
        releaser = threading.Thread(target=release_story)
        writer.start()
        try:
            # Wait for the keeper to receive the write before queuing ReleaseStory.
            deadline = time.monotonic() + 2
            while self.host.command("counts").split()[1] == records:
                self.assertLess(time.monotonic(), deadline, "held write did not reach the keeper")
                time.sleep(0.005)
            releaser.start()
            self.assertTrue(release_started.wait(1))
            # Give ReleaseStory time to queue behind the held write.
            time.sleep(0.1)
            self.assertTrue(writer.is_alive())
            self.assertTrue(releaser.is_alive())

            options = m.LogEventOptions()
            options.durability = m.Durability.Durable
            options.timeout_ms = 100
            options.attempts = 2
            start = time.monotonic()
            result = self.handle.append_event("late", kind="failure", options=options)
            elapsed = time.monotonic() - start
            self.assertEqual(
                (result.status, result.outcome, result.timestamp, result.event_index),
                (CL_ERR_DEADLINE_EXCEEDED, m.AppendOutcome.NotSubmitted, 0, 0),
            )
            self.assertTrue(0.18 <= elapsed <= 0.8, f"durable append took {elapsed:.3f}s")
            self.assertTrue(releaser.is_alive())
            # Arguments that are never valid are reported as such, not as a timeout.
            options.timeout_ms = 20
            for record, fields in (("late", {"kind": "chronolog.reserved"}), ("", {})):
                with self.subTest(record=record, fields=fields):
                    result = self.handle.append_event(record, **fields, options=options)
                    self.assertEqual(
                        (result.status, result.outcome, result.timestamp, result.event_index),
                        (CL_ERR_INVALID_ARG, m.AppendOutcome.NotSubmitted, 0, 0),
                    )
            self.assertTrue(releaser.is_alive())
            self.assertEqual(self.host.command("counts").split()[2], durable_calls)
        finally:
            writer.join(timeout=6)
            if releaser.ident is not None:
                releaser.join(timeout=6)
            self.assertEqual(self.host.command("record_delay_ms 0"), "OK")
        self.assertEqual(len(written), 1)
        self.assertGreater(written[0], 0)
        self.assertEqual(released, [CL_SUCCESS])

    def test_released_handle(self):
        self.assertEqual(self.client.ReleaseStory("chron", "story"), CL_SUCCESS)
        with self.assertRaises(m.StoryReleasedError):
            self.handle.append_event("late", kind="failure")

    def test_playback_rejects_truncated_fixture_data(self):
        self.assertEqual(self.host.command("playback_saved 1"), "OK")
        for record, fields in (("r" * 128, {}), ("record", {"attributes": {"key": "v" * 256}})):
            with self.subTest(fields=fields):
                self.assert_acknowledged(self.handle.append_event(record, **fields))
                events = m.EventList()
                self.assertEqual(self.handle.playback(1, events), CL_ERR_PARTIAL_RESULT)
                self.assertEqual(len(events), 0)

    def test_gil_released(self):
        # The keeper requires eight beats after receiving the write before it acknowledges.
        self.assertEqual(self.host.command("gil_gate 8 3000"), "OK")
        stop = threading.Event()
        started = threading.Event()

        def beat():
            while not stop.is_set():
                if self.host.command("gil_beat") == "OK":
                    started.set()
                stop.wait(0.001)

        thread = threading.Thread(target=beat)
        thread.start()
        try:
            self.assertTrue(started.wait(2))
            self.assert_acknowledged(self.handle.append_event("gated", kind="failure"))
        finally:
            stop.set()
            thread.join(timeout=5)
            self.assertEqual(self.host.command("gil_gate 0 0"), "OK")
        self.assertEqual(self.host.command("playback_saved 1"), "OK")
        events = m.EventList()
        self.assertEqual(self.handle.playback(1, events), CL_SUCCESS)
        self.assertEqual(len(events), 1)
        self.assertEqual(events[0].kind(), "failure")


if __name__ == "__main__":
    HOST_BINARY = sys.argv.pop(1)
    unittest.main()
