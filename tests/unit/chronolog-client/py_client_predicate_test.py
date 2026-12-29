import itertools
import struct
import sys
import time
import unittest

import py_chronolog_client as m

from py_client_gil_test import FakeKeeperHost, advances_during, failures, free_loopback_port
from py_client_tail_test import set_tail

CL_SUCCESS = 0
CL_ERR_INVALID_ARG = -2
CL_ERR_RPC_CAPACITY = -24

START = m.TailPosition.FromTime(100)
TARGET = m.EventId("chron", "other", 120, 5, 2)
LINK = m.EventLink("replaces", TARGET)


def pack_text(value):
    encoded = value.encode("utf-8")
    return struct.pack("=Q", len(encoded)) + encoded


def pack_target(target):
    return (pack_text(target.chronicle) + pack_text(target.story)
            + struct.pack("=QQI", target.time, target.client_id, target.index))


def pack_predicate(kinds=(), actors=(), attributes=(), links=(), event_ids=()):
    # cereal writes vector sizes before their elements.
    return b"".join(struct.pack("=Q", len(terms)) + b"".join(terms) for terms in (
        [pack_text(kind) for kind in kinds],
        [pack_text(actor) for actor in actors],
        [pack_text(key) + pack_text(value) for key, value in attributes],
        [pack_text(kind) + (b"\x00" if target is None else b"\x01" + pack_target(target))
         for kind, target in links],
        [struct.pack("=QQI", time, client_id, index) for time, client_id, index in event_ids],
    )).hex()


def read_when_admitted(read, *args):
    deadline = time.monotonic() + 5.0
    while True:
        result = read(*args)
        if result[0] != CL_ERR_RPC_CAPACITY:
            return result
        if time.monotonic() >= deadline:
            raise AssertionError("timed out waiting for read RPC capacity")
        time.sleep(0.005)


class PredicateTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.host = FakeKeeperHost(HOST_BINARY)
        cls.addClassCleanup(cls.host.close)
        portal = m.ClientPortalServiceConf("ofi+tcp", "127.0.0.1", cls.host.port, cls.host.provider_id)
        query = m.ClientQueryServiceConf("ofi+tcp", "127.0.0.1", free_loopback_port(), 75)
        cls.client = m.Client(portal, query)
        cls.addClassCleanup(cls.client.Disconnect)
        if cls.client.Connect() != CL_SUCCESS:
            raise RuntimeError("Connect failed")
        if cls.host.command("replay_enabled 1") != "OK":
            raise RuntimeError("Could not enable replay")
        status, cls.handle = cls.client.AcquireStory("chron", "a")
        if status != CL_SUCCESS:
            raise RuntimeError(f"AcquireStory returned {status}")
        cls.addClassCleanup(cls.client.ReleaseStory, "chron", "a")

    def setUp(self):
        self.assertEqual(self.host.command("replay_events 1"), "OK")
        self.assertEqual(self.host.command("replay_complete_through 200"), "OK")
        set_tail(self.host, 1, CL_SUCCESS, 200, m.TailPosition.After(m.Event(150, 1, 0, "ev-0")), ())
        self.assertEqual(self.host.command("capture_predicates"), "OK")

    def replay(self, predicate):
        events = m.EventList()
        events.append(m.Event(1, 1, 0, "keep"))
        status = self.client.ReplayStory("chron", "a", 100, 200, events, predicate=predicate)
        return status, events

    def replay_info(self, predicate):
        return self.client.ReplayStoryInfo("chron", "a", 100, 200, predicate=predicate)

    def tail(self, predicate):
        return self.client.TailStory("chron", "a", START, 7, predicate=predicate)

    def story_tail(self, predicate):
        return m.StoryTail(self.client, "chron", "a", START, 7, 25, predicate=predicate)

    def reads(self):
        return ((self.replay, "replay"), (self.replay_info, "replay"), (self.tail, "tail"),
                (lambda predicate: self.story_tail(predicate).next(0), "tail"))

    def assert_predicate(self, channel, expected, previous_count=None):
        count, seen = self.host.command(f"{channel}_predicate").split()
        if previous_count is None:
            self.assertGreater(int(count), 0)
        else:
            self.assertEqual(int(count), previous_count + 1)
        self.assertEqual(seen, expected)

    def test_all_keys_reach_the_player(self):
        expected = pack_predicate(
            kinds=("failure", "retry"), actors=("worker",), attributes=(("reason", "mémoire"),),
            links=(("replaces", TARGET), ("", TARGET), ("references", None)), event_ids=((150, 1, 0), (151, 2, 3)),
        )

        def predicate():
            # The binding consumes these iterators before it asks for RPC capacity.
            return {
                "kinds": iter(["failure", "retry"]),
                "actors": "worker",
                "attributes": {"reason": "mémoire"},
                "link_to": iter([LINK, TARGET, "references"]),
                "event_ids": iter([(150, 1, 0), (151, 2, 3)]),
            }

        for read, channel in self.reads():
            with self.subTest(read=read):
                before, _ = self.host.command(f"{channel}_predicate").split()
                result = read_when_admitted(lambda read=read: read(predicate()))
                self.assertEqual((result[0], len(result[1])), (CL_SUCCESS, 1))
                self.assert_predicate(channel, expected, int(before))

    def test_event_link_requires_type(self):
        for read, channel in self.reads():
            with self.subTest(read=read):
                before = self.host.command(f"{channel}_predicate")
                self.assertEqual(read({"link_to": [m.EventLink("", TARGET)]})[0], CL_ERR_INVALID_ARG)
                self.assertEqual(self.host.command(f"{channel}_predicate"), before)

        for item, link_type in ((TARGET, ""), (m.EventLink("t", TARGET), "t")):
            with self.subTest(item=item):
                self.assertEqual(read_when_admitted(self.replay_info, {"link_to": [item]})[0], CL_SUCCESS)
                self.assert_predicate("replay", pack_predicate(links=((link_type, TARGET),)))

    def test_empty_predicates(self):
        for predicate in (None, {}, dict(kinds=[], actors=[], attributes={}, link_to=[], event_ids=[])):
            for read, channel in self.reads():
                with self.subTest(read=read, predicate=predicate):
                    before, _ = self.host.command(f"{channel}_predicate").split()
                    result = read_when_admitted(read, predicate)
                    self.assertEqual((result[0], len(result[1])), (CL_SUCCESS, 1))
                    self.assert_predicate(channel, pack_predicate(), int(before))
        result = read_when_admitted(lambda: self.replay_info({"actors": iter(["a", "b"])}))
        self.assertEqual(result[0], CL_SUCCESS)
        self.assert_predicate("replay", pack_predicate(actors=("a", "b")))

    def test_story_tail_copies_the_predicate(self):
        predicate = {"attributes": {"job": "first"}}
        tail = self.story_tail(predicate)
        predicate["attributes"]["job"] = "second"
        predicate["actors"] = "new"
        self.assertEqual(read_when_admitted(tail.next, 0)[0], CL_SUCCESS)
        self.assert_predicate("tail", pack_predicate(attributes=(("job", "first"),)))

    def test_generator_can_clear_its_predicate(self):
        predicate = {}

        def kinds():
            predicate.clear()
            yield "failure"

        def read():
            predicate.update(kinds=kinds(), actors="worker")
            return self.replay_info(predicate)

        self.assertEqual(read_when_admitted(read)[0], CL_SUCCESS)
        self.assertEqual(predicate, {})
        self.assert_predicate("replay", pack_predicate(kinds=("failure",), actors=("worker",)))

    def test_generator_exception_reaches_the_caller(self):
        error = ValueError("generator failed")

        def kinds():
            yield "failure"
            raise error

        before = self.host.command("replay_predicate")
        with self.assertRaises(ValueError) as raised:
            self.replay_info({"kinds": kinds()})
        self.assertIs(raised.exception, error)
        self.assertEqual(self.host.command("replay_predicate"), before)

    def test_type_errors_keep_the_cause(self):
        cause = TypeError("caller error")

        class NotIterable:
            def __iter__(self):
                raise cause

        class NotIndexable:
            def __index__(self):
                raise cause

        before = self.host.command("replay_predicate")
        for key, value in (("kinds", NotIterable()), ("event_ids", [(NotIndexable(), 1, 0)])):
            with self.subTest(key=key):
                with self.assertRaisesRegex(TypeError, key) as raised:
                    self.replay_info({key: value})
                self.assertIs(raised.exception.__cause__, cause)
        self.assertEqual(self.host.command("replay_predicate"), before)

    def test_single_values_explain_the_iterable_required(self):
        cases = (("kinds", "failure", "str"), ("link_to", "replaces", "str"),
                 ("link_to", TARGET, "EventId"), ("link_to", LINK, "EventLink"),
                 ("event_ids", (150, 1, 0), "tuple"))
        for key, value, type_name in cases:
            with self.subTest(key=key, value=value):
                with self.assertRaisesRegex(TypeError, f"{key}.*an iterable of .*, not a single {type_name}"):
                    self.replay_info({key: value})
        with self.assertRaisesRegex(TypeError, "targets.*an iterable of EventId, not a single EventId"):
            self.client.FindLinksTo("chron", "a", TARGET, "replaces", 100, 200)
        ids = ((150, 1, 0), (151, 1, 1), (152, 1, 2))
        self.assertEqual(read_when_admitted(self.replay_info, {"event_ids": ids})[0], CL_SUCCESS)
        self.assert_predicate("replay", pack_predicate(event_ids=ids))

    def test_argument_errors_send_nothing(self):
        cases = (
            ([], TypeError, "predicate"), ({"unknown": []}, ValueError, "unknown"), ({17: []}, ValueError, "17"),
            ({"kinds": "failure"}, TypeError, "kinds"), ({"kinds": [1]}, TypeError, "kinds"),
            ({"actors": 1}, TypeError, "actors"), ({"actors": [b"worker"]}, TypeError, "actors"),
            ({"attributes": [("key", "value")]}, TypeError, "attributes"),
            ({"attributes": {1: "value"}}, TypeError, "attributes"),
            ({"attributes": {"key": 1}}, TypeError, "attributes"),
            *[({"link_to": value}, TypeError, "link_to") for value in ("replaces", LINK, TARGET, 1, [1])],
            *[({"event_ids": value}, TypeError, "event_ids")
              for value in ((150, 1, 0), [(150, 1)], [[150, 1, 0]], [(150, 1, 1.5)], 1)],
            *[({"event_ids": [value]}, TypeError, "event_ids")
              for value in ((-1, 1, 0), (1 << 64, 1, 0), (150, -1, 0), (150, 1 << 64, 0),
                            (150, 1, -1), (150, 1, 1 << 32))],
        )
        for read, channel in self.reads():
            before = self.host.command(f"{channel}_predicate")
            for predicate, error, name in cases:
                with self.subTest(read=read, predicate=predicate), self.assertRaisesRegex(error, name):
                    read(predicate)
            self.assertEqual(self.host.command(f"{channel}_predicate"), before)

    def test_native_validation_sends_nothing(self):
        predicates = (
            {"kinds": ["a" * 65]}, {"kinds": ["a"] * 257}, {"actors": "\ud800"},
            {"attributes": {"k": "v" * 65536}}, {"link_to": [m.EventId("chron", "\ud800", 120, 5, 2)]},
            {"event_ids": [(0, 1, 0)]},
        )
        for read, channel in self.reads():
            before = self.host.command(f"{channel}_predicate")
            for predicate in predicates:
                with self.subTest(read=read, predicate=predicate):
                    result = read(predicate)
                    self.assertEqual(result[0], CL_ERR_INVALID_ARG)
                    if read == self.replay:
                        self.assertEqual([event.log_record() for event in result[1]], ["keep"])
                    else:
                        self.assertEqual(len(result[1]), 0)
                    if read == self.replay_info:
                        self.assertEqual(result[2:], (0, []))
                    if read == self.tail:
                        info = result[2]
                        self.assertEqual((info.status, info.next, info.frontier, info.holding_back),
                                         (CL_ERR_INVALID_ARG, START, 0, []))
            self.assertEqual(self.host.command(f"{channel}_predicate"), before)

    def assert_generator_stops(self, key, item, allowed, **earlier):
        items_read = 0

        def values():
            nonlocal items_read
            for _ in itertools.count():
                items_read += 1
                self.assertLessEqual(items_read, allowed)
                yield item

        self.assertEqual(self.replay_info({**earlier, key: values()})[0], CL_ERR_INVALID_ARG)
        self.assertEqual(items_read, allowed)

    def test_oversized_iterables_stop(self):
        cases = (("kinds", "failure"), ("actors", "worker"), ("link_to", LINK), ("event_ids", (150, 1, 0)))
        for key, item in cases:
            with self.subTest(key=key):
                self.assert_generator_stops(key, item, 257)

    def test_value_limit_is_shared(self):
        self.assert_generator_stops("actors", "worker", 57, kinds=["failure"] * 200)
        attributes = {f"key{i}": "value" for i in range(255)}
        self.assert_generator_stops("kinds", "failure", 1, attributes=attributes, actors="worker")

    def test_generator_with_exactly_256_values_is_accepted(self):
        before, _ = self.host.command("replay_predicate").split()
        result = read_when_admitted(lambda: self.replay_info({"kinds": (f"kind{i}" for i in range(256))}))
        self.assertEqual(result[0], CL_SUCCESS)
        after, _ = self.host.command("replay_predicate").split()
        self.assertEqual(int(after), int(before) + 1)

    def test_items_after_value_limit_are_not_read(self):
        def kinds():
            yield from itertools.repeat("failure", 257)
            raise RuntimeError("read past the value limit")

        before = self.host.command("replay_predicate")
        attributes = {f"key{i}": "value" for i in range(257)}
        attributes["unread"] = None
        cases = ({"kinds": kinds(), "actors": [None]}, {"attributes": attributes},
                 {"kinds": ["failure"] * 256, "actors": "worker", "link_to": [None]})
        for i, predicate in enumerate(cases):
            with self.subTest(case=i):
                self.assertEqual(self.replay_info(predicate)[0], CL_ERR_INVALID_ARG)
        self.assertEqual(self.host.command("replay_predicate"), before)
        with self.assertRaisesRegex(TypeError, "kinds"):
            self.replay_info({"kinds": ["failure"] * 256 + [None]})

    def test_find_links_to(self):
        self.assertEqual(self.host.command(f"holding_back {int(m.HoldingBackReason.CLAIM)} keeper"), "OK")
        self.addCleanup(self.host.command, "holding_back_clear")
        result = read_when_admitted(
            lambda: self.client.FindLinksTo("chron", "a", iter([TARGET]), "replaces", 100, 200),
        )
        self.assertEqual(result, (CL_SUCCESS, [], 200, [("keeper", m.HoldingBackReason.CLAIM)]))
        self.assert_predicate("replay", pack_predicate(links=(("replaces", TARGET),)))
        before = self.host.command("replay_predicate")
        for targets in (TARGET, "target", None, [LINK], [1]):
            with self.subTest(targets=targets), self.assertRaisesRegex(TypeError, "targets"):
                self.client.FindLinksTo("chron", "a", targets, "replaces", 100, 200)
        self.assertEqual(self.host.command("replay_predicate"), before)

    def test_find_links_to_returns_read_only_values_in_order(self):
        self.assertEqual(self.host.command("replay_links 1"), "OK")
        self.addCleanup(self.host.command, "replay_links 0")
        self.assertEqual(self.host.command(f"holding_back {int(m.HoldingBackReason.CLAIM)} keeper"), "OK")
        self.addCleanup(self.host.command, "holding_back_clear")
        first = m.EventId("chron", "old", 10, 3, 1)
        second = m.EventId("other", "old", 20, 4, 2)
        source0 = m.EventId("chron", "a", 150, 1, 0)
        source1 = m.EventId("chron", "a", 151, 1, 1)

        def find(link_type):
            result = read_when_admitted(self.client.FindLinksTo, "chron", "a", (first, second), link_type, 100, 200)
            self.assertEqual(result[0], CL_SUCCESS)
            return result

        status, links, through, holding = find("replaces")
        self.assertIsInstance(links, list)
        self.assertTrue(all(isinstance(link, m.FoundLink) for link in links))
        self.assertEqual((status, [(link.source, link.type, link.target) for link in links], through, holding), (
            CL_SUCCESS, [(source0, "replaces", second), (source0, "replaces", first), (source1, "replaces", first)],
            200, [("keeper", m.HoldingBackReason.CLAIM)],
        ))
        self.assertTrue(links == find("replaces")[1], "the same links from separate reads must compare equal")
        self.assertNotEqual(links[0], links[1])  # Different targets.
        self.assertNotEqual(links[1], links[2])  # Different sources.
        reference, = find("references")[1]
        self.assertEqual((reference.source, reference.type, reference.target), (source0, "references", first))
        self.assertNotEqual(links[1], reference)  # Different types.
        self.assertEqual(repr(links[1]), f"FoundLink(source={source0!r}, type='replaces', target={first!r})")
        for name, value in (("source", source1), ("type", "references"), ("target", second)):
            with self.subTest(name=name), self.assertRaises(AttributeError):
                setattr(links[1], name, value)

    def assert_gil_released(self, label, read, *args):
        def attempt():
            failures.clear()
            result = advances_during(self.host, label, lambda: read(*args))
            if result is None:
                self.fail(failures)
            return result

        result = read_when_admitted(attempt)
        self.assertEqual(failures, [])
        self.assertEqual(result[0], CL_SUCCESS)

    def test_gil_released_for_filtered_reads(self):
        self.addCleanup(self.host.command, "tail_delay_ms 0")
        self.addCleanup(self.host.command, "gil_gate 0 0")
        self.assertEqual(self.host.command("gil_gate 4 500"), "OK")
        self.assertEqual(self.host.command("tail_delay_ms 250"), "OK")
        for read, _ in self.reads():
            with self.subTest(read=read):
                self.assert_gil_released(str(read), read, {"kinds": ["failure"]})
        self.assert_gil_released("FindLinksTo", self.client.FindLinksTo, "chron", "a", [TARGET], "replaces", 100, 200)


if __name__ == "__main__":
    HOST_BINARY = sys.argv.pop(1)
    unittest.main()
