"""ChronologBackend over a stand-in for py_chronolog_client, and endpoint loading.

The stand-in has the binding's Python surface (client/python/py_chronolog_client.cpp): the call shapes,
TailPosition fields, EventList, Event accessors, StoryReleasedError and HoldingBackReason enum values.
A run against the real module is a separate smoke test.
"""

import asyncio
import enum
import json
import os
import socket
import sys
import time
import types
from typing import NamedTuple

import pytest

from chronomcp.backend import (
    CL_ERR_DEADLINE_EXCEEDED,
    CL_ERR_DURABILITY_UNKNOWN,
    CL_ERR_NOT_ACQUIRED,
    CL_ERR_NOT_EXIST,
    CL_ERR_OUTCOME_UNCONFIRMED,
    CL_ERR_RPC_CAPACITY,
    CL_SUCCESS,
    DEFAULT_QUERY,
    BackendUnbound,
    ChronologBackend,
    ConfigError,
    Endpoints,
    Event,
    EventKey,
    TaskStart,
    Fields,
    Link,
    Position,
    ServiceEndpoint,
    StoryState,
    WriteResult,
    load_endpoints,
    parse_endpoint,
)
from tests.fake_backend import FakeBackend, FakeCluster

REPO = os.path.dirname(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))


def run(coro):
    return asyncio.run(coro)


class _Reason(enum.Enum):
    NONE = 0
    NO_ANSWER = 1
    NO_ROSTER = 4
    CLAIM = 6


class _EventId(NamedTuple):
    chronicle: str
    story: str
    time: int
    client_id: int
    index: int


class _EventLink(NamedTuple):
    type: str
    target: _EventId


class _FoundLink(NamedTuple):
    source: _EventId
    type: str
    target: _EventId


def _to_native_link(link):
    return _EventLink(link.type, _EventId(*link.target))


def _from_native_link(link):
    assert isinstance(link, _EventLink) and isinstance(link.target, _EventId)
    return Link(link.type, EventKey(*link.target))


def _from_native_predicate(predicate):
    if not isinstance(predicate, dict) or isinstance(predicate.get("link_to"), (str, bytes)):
        return predicate
    try:
        items = iter(predicate.get("link_to"))
    except TypeError:
        return predicate
    terms = []
    for item in items:
        if isinstance(item, _EventLink):
            terms.append(_from_native_link(item))
        elif isinstance(item, _EventId):
            terms.append(Link("", EventKey(*item)))
        elif isinstance(item, str):
            terms.append(Link(item, None))
        else:
            raise TypeError("link_to requires EventLink, EventId or str")
    return {**predicate, "link_to": terms}


class _NativeEvent:
    def __init__(self, time, client_id, index, record, fields=None):
        self._values = (time, client_id, index, record)
        self._fields = Fields() if fields is None else fields

    def time(self):
        return self._values[0]

    def client_id(self):
        return self._values[1]

    def index(self):
        return self._values[2]

    def log_record_bytes(self):
        return self._values[3]

    def kind(self):
        return self._fields.kind

    def actor(self):
        return self._fields.actor

    def attributes(self):
        return dict(self._fields.attributes)

    def links(self):
        return [_to_native_link(link) for link in self._fields.links]


class _TailPosition:
    def __init__(self):
        self.time, self.has_id, self.client_id, self.index = 0, False, 0, 0


class _Options:
    def __init__(self):
        self.durability, self.timeout_ms, self.attempts = "accepted", 10000, 3


def _module(calls, *, connect_status=CL_SUCCESS, cluster=None):
    module = types.ModuleType("stand_in_py_chronolog_client")
    module.Durability = types.SimpleNamespace(Accepted="accepted", Durable="durable")
    module.LogEventOptions = _Options
    module.TailPosition = _TailPosition
    module.EventList = list
    module.HoldingBackReason = _Reason
    module.EventId = _EventId
    module.EventLink = _EventLink
    module.FoundLink = _FoundLink
    process = FakeBackend(cluster) if cluster is not None else None

    class StoryReleasedError(RuntimeError):
        pass

    module.StoryReleasedError = StoryReleasedError

    def conf(kind):
        def make(protocol, host, port, provider):
            calls.append((kind, protocol, host, port, provider))
            return (kind, protocol, host, port, provider)
        return make

    module.ClientPortalServiceConf = conf("portal")
    module.ClientQueryServiceConf = conf("query")

    class Handle:
        released = False

        def __init__(self, chronicle, story):
            self.chronicle = chronicle
            self.story = story

        def append_event(self, record, kind="", actor="", attributes=None, links=None, options=None):
            if Handle.released:
                raise StoryReleasedError("ended")
            calls.append(("append_event", record, options.durability, options.timeout_ms, options.attempts))
            if cluster is None:
                status, timestamp, index = CL_ERR_DURABILITY_UNKNOWN, 77, 4
            else:
                data = record.encode("utf-8") if isinstance(record, str) else record
                fields = Fields(kind, actor, attributes, tuple(_from_native_link(link) for link in links or ()))
                status, timestamp, _, index = cluster.write(process, self.chronicle, self.story, data,
                                                            options.durability, fields)
            return types.SimpleNamespace(status=status, outcome=None, timestamp=timestamp, event_index=index)

        def playback(self, n, events):
            if Handle.released:
                raise StoryReleasedError("ended")
            events.append(_NativeEvent(5, 6, 7, b"\xff\x00"))
            return CL_SUCCESS

    module.Handle = Handle

    class Client:
        def __init__(self, portal, query):
            calls.append(("Client", portal, query))

        def Connect(self):
            calls.append(("Connect",))
            if cluster is not None:
                status, process.client_id = cluster.connect()
                return status
            return connect_status

        def client_id(self):
            return process.client_id if cluster is not None else 12

        def Disconnect(self):
            calls.append(("Disconnect",))
            if cluster is not None:
                return cluster.disconnect(process.client_id)
            return CL_SUCCESS

        def CreateChronicle(self, chronicle):
            if cluster is not None:
                return cluster.create_chronicle(chronicle)
            return CL_SUCCESS

        def ShowStories(self, chronicle):
            return (CL_SUCCESS, ["b", "a"])

        def AcquireStory(self, chronicle, story):
            calls.append(("AcquireStory", chronicle, story))
            status = cluster.acquire(chronicle, story, process.client_id) if cluster is not None else CL_SUCCESS
            return status, Handle(chronicle, story) if status == CL_SUCCESS else None

        def AcquireExistingStory(self, chronicle, story):
            calls.append(("AcquireExistingStory", chronicle, story))
            status = cluster.acquire(chronicle, story, process.client_id, False) if cluster is not None else CL_SUCCESS
            return status, Handle(chronicle, story) if status == CL_SUCCESS else None

        def ReleaseStory(self, chronicle, story):
            calls.append(("ReleaseStory", chronicle, story))
            if cluster is not None:
                return cluster.release(chronicle, story, process.client_id)
            return CL_SUCCESS

        def ReplayStoryInfo(self, chronicle, story, start, end, predicate=None):
            calls.append(("ReplayStoryInfo", chronicle, story, start, end))
            if cluster is not None:
                status, events, through, holding = cluster.replay(
                    process.client_id, chronicle, story, start, end, _from_native_predicate(predicate))
                return status, [_NativeEvent(*event) for event in events], through, holding
            return (CL_SUCCESS, [_NativeEvent(10, 2, 3, b"r")], 9, [("svc", _Reason.CLAIM), ("", _Reason.NO_ROSTER)])

        def TailStory(self, chronicle, story, position, max_events, predicate=None):
            calls.append(("TailStory", position.time, position.has_id, position.client_id, position.index,
                          max_events))
            following = _TailPosition()
            if cluster is not None:
                after = Position(position.time, position.has_id, position.client_id, position.index)
                status, events, next_pos, frontier, holding = cluster.tail(
                    process.client_id, chronicle, story, after, max_events, _from_native_predicate(predicate))
                following.time, following.has_id, following.client_id, following.index = next_pos
                info = types.SimpleNamespace(status=status, next=following, frontier=frontier, holding_back=holding)
                return status, [_NativeEvent(*event) for event in events], info
            following.time, following.has_id, following.client_id, following.index = 11, True, 2, 4
            info = types.SimpleNamespace(status=CL_SUCCESS, next=following, frontier=20,
                                         holding_back=[("svc", _Reason.NO_ANSWER)])
            return (CL_SUCCESS, [_NativeEvent(11, 2, 4, b"t")], info)

        def FindLinksTo(self, chronicle, story, targets, type, start, end):
            calls.append(("FindLinksTo", chronicle, story, targets, type, start, end))
            assert all(isinstance(target, _EventId) for target in targets)
            status, links, through, holding = cluster.find_links_to(
                process.client_id, chronicle, story, tuple(EventKey(*target) for target in targets), type, start, end)
            return status, [_FoundLink(_EventId(*link.source), link.type, _EventId(*link.target))
                            for link in links], through, holding

    module.Client = Client
    return module


@pytest.fixture
def portal():
    """A listening TCP socket standing in for the visor's portal port."""
    listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    listener.bind(("127.0.0.1", 0))
    listener.listen(8)
    yield listener.getsockname()[1]
    listener.close()


def _closed_port():
    probe = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    probe.bind(("127.0.0.1", 0))
    port = probe.getsockname()[1]
    probe.close()
    return port


def _endpoints(port):
    return Endpoints(ServiceEndpoint("ofi+tcp", "127.0.0.1", port, 55), DEFAULT_QUERY, "test")


def test_connects_with_both_service_confs_after_the_portal_accepts(portal):
    calls = []
    backend = ChronologBackend(_endpoints(portal), module=_module(calls))
    run(backend.connect())
    assert calls[:3] == [
        ("portal", "ofi+tcp", "127.0.0.1", portal, 55),
        ("query", "ofi+tcp", "127.0.0.1", 0, 57),
        ("Client", ("portal", "ofi+tcp", "127.0.0.1", portal, 55), ("query", "ofi+tcp", "127.0.0.1", 0, 57)),
    ]
    assert calls[3] == ("Connect",)
    assert backend.state == "connected"


def test_closed_portal_makes_no_client():
    calls = []
    backend = ChronologBackend(_endpoints(_closed_port()), module=_module(calls), probe_timeout_s=0.5)
    with pytest.raises(BackendUnbound) as info:
        run(backend.connect())
    assert not info.value.permanent
    assert "does not accept connections" in str(info.value)
    assert calls == []


def test_one_client_for_every_connect_attempt(portal):
    calls = []
    module = _module(calls, connect_status=-13)
    backend = ChronologBackend(_endpoints(portal), module=module)
    for _ in range(2):
        with pytest.raises(BackendUnbound):
            run(backend.connect())
    assert [c[0] for c in calls].count("Client") == 1
    assert [c[0] for c in calls].count("Connect") == 2


def test_unconfirmed_connect_is_permanent(portal):
    calls = []
    backend = ChronologBackend(_endpoints(portal), module=_module(calls, connect_status=CL_ERR_OUTCOME_UNCONFIRMED))
    with pytest.raises(BackendUnbound) as info:
        run(backend.connect())
    assert info.value.permanent
    with pytest.raises(BackendUnbound):
        run(backend.connect())
    assert [c[0] for c in calls].count("Connect") == 1


def test_missing_module_is_a_permanent_unbound(portal, monkeypatch):
    monkeypatch.setitem(sys.modules, "py_chronolog_client", None)
    backend = ChronologBackend(_endpoints(portal))
    with pytest.raises(BackendUnbound) as info:
        run(backend.connect())
    assert info.value.permanent
    assert "PYTHONPATH" in str(info.value)


def test_calls_and_conversions(portal):
    calls = []
    module = _module(calls)
    backend = ChronologBackend(_endpoints(portal), module=module)

    async def scenario():
        assert await backend.ensure_story("c", "s") == CL_SUCCESS
        assert await backend.list_stories("c") == (CL_SUCCESS, ["a", "b"])
        assert await backend.acquire("c", "s") == CL_SUCCESS
        written = await backend.write("c", "s", "rec", durability="durable", timeout_ms=500, attempts=2)
        accepted = await backend.write("c", "s", b"raw", durability="accepted")
        replay = await backend.replay("c", "s", 1, 100)
        tail = await backend.tail("c", "s", Position(9, True, 2, 3), 64)
        playback = await backend.playback("c", "s", 4)
        return written, accepted, replay, tail, playback

    written, accepted, replay, tail, playback = run(scenario())
    assert written == accepted == WriteResult(CL_ERR_DURABILITY_UNKNOWN, 77, 12, 4)
    assert ("append_event", "rec", "durable", 500, 2) in calls
    assert ("append_event", b"raw", "accepted", 10000, 3) in calls
    assert replay == (CL_SUCCESS, [Event(10, 2, 3, b"r")], 9, [("svc", "claim"), ("", "no_roster")])
    assert ("ReplayStoryInfo", "c", "s", 1, 100) in calls
    assert ("TailStory", 9, True, 2, 3, 64) in calls
    assert tail == (CL_SUCCESS, [Event(11, 2, 4, b"t")], Position(11, True, 2, 4), 20, [("svc", "no_answer")])
    assert playback == (CL_SUCCESS, [Event(5, 6, 7, b"\xff\x00")])


def test_acquire_hold_without_create_uses_acquire_existing_story(portal):
    calls = []
    cluster = FakeCluster()
    backend = ChronologBackend(_endpoints(portal), module=_module(calls, cluster=cluster))

    async def scenario():
        assert (await backend.acquire_hold("c", "s", create=False)) == (CL_ERR_NOT_EXIST, 0)
        assert await backend.ensure_story("c", "s") == CL_SUCCESS
        assert (await backend.acquire_hold("c", "s", create=False)) == (CL_ERR_NOT_EXIST, 0)
        assert backend.story_state("c", "s") is StoryState.NONE
        assert cluster.show_stories("c") == (CL_SUCCESS, [])
        created = await backend.acquire_hold("c", "s")
        shared = await backend.acquire_hold("c", "s", create=False)  # held here: no native call
        assert created.status == shared.status == CL_SUCCESS
        for hold in (created, shared):
            assert await backend.release_hold("c", "s", hold.token) == CL_SUCCESS
        again = await backend.acquire_hold("c", "s", create=False)
        assert again.status == CL_SUCCESS

    run(scenario())
    assert [call[0] for call in calls if call[0].startswith("Acquire")] == [
        "AcquireExistingStory", "AcquireExistingStory", "AcquireStory", "AcquireExistingStory"]


def test_released_handle_reads_as_not_acquired(portal):
    calls = []
    module = _module(calls)
    backend = ChronologBackend(_endpoints(portal), module=module)
    run(backend.acquire("c", "s"))
    module.Handle.released = True
    assert run(backend.write("c", "s", "x")) == WriteResult(CL_ERR_NOT_ACQUIRED, 0)
    assert run(backend.playback("c", "s", 1)) == (CL_ERR_NOT_ACQUIRED, [])


def test_close_disconnects_once(portal):
    calls = []
    backend = ChronologBackend(_endpoints(portal), module=_module(calls))
    run(backend.acquire("c", "s"))
    assert run(backend.close()) == CL_SUCCESS
    assert run(backend.close()) == CL_SUCCESS
    assert [c[0] for c in calls].count("Disconnect") == 1
    with pytest.raises(BackendUnbound):
        run(backend.write("c", "s", "x"))


def test_unconfirmed_connect_retains_connection_until_disconnect_confirms(portal):
    """Round 5 finding 2 against a native-shaped binding double: Connect returns -23 while the
    native client may still retain the connection; close() calls Disconnect until it succeeds."""
    calls = []
    module = _module(calls, connect_status=CL_ERR_OUTCOME_UNCONFIRMED)
    disconnect_replies = [CL_ERR_DEADLINE_EXCEEDED, CL_SUCCESS]
    orig_client = module.Client

    class UnconfirmedClient(orig_client):
        def Disconnect(self):
            calls.append(("Disconnect",))
            return disconnect_replies.pop(0)

    module.Client = UnconfirmedClient
    backend = ChronologBackend(_endpoints(portal), module=module)
    with pytest.raises(BackendUnbound) as info:
        run(backend.connect())
    assert info.value.permanent
    assert not backend.teardown_settled
    assert run(backend.close()) == CL_ERR_DEADLINE_EXCEEDED
    assert not backend.teardown_settled
    assert run(backend.close()) == CL_SUCCESS
    assert backend.teardown_settled
    assert run(backend.close()) == CL_SUCCESS
    assert [c[0] for c in calls].count("Disconnect") == 2


def test_native_write_and_playback_retries_stay_tied_to_original_handle(portal):
    """Round 5 blocker against a native-shaped binding double with distinct handles per acquire:
    releasing and re-acquiring during a retry pause must never invoke the replacement handle."""
    calls = []
    module = _module(calls)
    handles = []
    orig_client = module.Client

    class PerAcquireHandle:
        def __init__(self, hid):
            self.hid = hid
            self.released = False
            self.writes = 0
            self.playbacks = 0

        def append_event(self, record, kind="", actor="", attributes=None, links=None, options=None):
            self.writes += 1
            if self.released:
                raise module.StoryReleasedError("ended")
            if self.hid == 1 and self.writes == 1:
                return types.SimpleNamespace(status=CL_ERR_RPC_CAPACITY, outcome=None, timestamp=0, event_index=0)
            return types.SimpleNamespace(status=CL_SUCCESS, outcome=None, timestamp=100 + self.hid, event_index=1)

        def playback(self, n, events):
            self.playbacks += 1
            if self.released:
                raise module.StoryReleasedError("ended")
            if self.hid == 2 and self.playbacks == 1:
                return CL_ERR_RPC_CAPACITY
            events.append(_NativeEvent(5, 6, 7, b"ok"))
            return CL_SUCCESS

    class TrackingClient(orig_client):
        def AcquireStory(self, chronicle, story):
            calls.append(("AcquireStory", chronicle, story))
            handle = PerAcquireHandle(len(handles) + 1)
            handles.append(handle)
            return (CL_SUCCESS, handle)

        def ReleaseStory(self, chronicle, story):
            calls.append(("ReleaseStory", chronicle, story))
            for handle in handles:
                handle.released = True
            return CL_SUCCESS

    module.Client = TrackingClient
    now = [100.0]
    backend_box = []

    async def replace_during_pause(seconds):
        now[0] += seconds
        assert await backend_box[0].release("c", "s") == CL_SUCCESS
        assert await backend_box[0].acquire("c", "s") == CL_SUCCESS

    backend = ChronologBackend(_endpoints(portal), module=module, sleep=replace_during_pause,
                               monotonic=lambda: now[0])
    backend_box.append(backend)

    async def scenario():
        assert await backend.acquire("c", "s") == CL_SUCCESS  # handle 1
        assert await backend.write("c", "s", "x", deadline=now[0] + 5) == WriteResult(CL_ERR_NOT_ACQUIRED, 0)
        assert handles[1].writes == 0  # replacement handle 2 was never written to
        assert await backend.playback("c", "s", 1, deadline=now[0] + 5) == (CL_ERR_NOT_ACQUIRED, [])
        assert handles[2].playbacks == 0  # replacement handle 3 was never played back

    run(scenario())


# Endpoints


def test_endpoints_from_the_client_config_template(tmp_path):
    template = os.path.join(REPO, "conf", "default_client_conf.json.in")
    conf = tmp_path / "client.json"
    conf.write_text(open(template, encoding="utf-8").read(), encoding="utf-8")
    endpoints = load_endpoints(str(conf), environ={})
    assert endpoints.portal == ServiceEndpoint("ofi+tcp", "127.0.0.1", 5555, 55)
    assert endpoints.query.provider_id == 57
    assert endpoints.query.port == json.loads(conf.read_text())["chrono_client"]["ClientQueryService"]["rpc"][
        "service_base_port"]
    assert endpoints.source == str(conf)


def test_environment_selects_the_file_and_overrides_it(tmp_path):
    conf = tmp_path / "client.json"
    conf.write_text(json.dumps({"chrono_client": {"VisorClientPortalService": {"rpc": {
        "protocol_conf": "ofi+sockets", "service_ip": "10.0.0.1", "service_base_port": 6000,
        "service_provider_id": 60}}}}))
    endpoints = load_endpoints(environ={"CHRONOLOG_CLIENT_CONF": str(conf)})
    assert endpoints.portal == ServiceEndpoint("ofi+sockets", "10.0.0.1", 6000, 60)
    assert endpoints.query == DEFAULT_QUERY
    endpoints = load_endpoints(str(conf), environ={"CHRONOLOG_PORTAL": "10.0.0.2",
                                                   "CHRONOLOG_QUERY": "127.0.0.1:7000/70"})
    assert endpoints.portal == ServiceEndpoint("ofi+sockets", "10.0.0.2", 6000, 60)
    assert endpoints.query == ServiceEndpoint("ofi+tcp", "127.0.0.1", 7000, 70)
    assert endpoints.source == f"{conf} + CHRONOLOG_PORTAL + CHRONOLOG_QUERY"


def test_defaults_without_file_or_environment():
    endpoints = load_endpoints(environ={})
    assert endpoints.portal == ServiceEndpoint("ofi+tcp", "127.0.0.1", 5555, 55)
    assert endpoints.query == ServiceEndpoint("ofi+tcp", "127.0.0.1", 0, 57)
    assert endpoints.source == "defaults"


@pytest.mark.parametrize(
    "text, expected",
    [
        ("ofi+tcp://192.168.1.5:5555/55", ServiceEndpoint("ofi+tcp", "192.168.1.5", 5555, 55)),
        ("host.example", ServiceEndpoint("ofi+tcp", "host.example", 5555, 55)),
        ("host:6000", ServiceEndpoint("ofi+tcp", "host", 6000, 55)),
        ("na+sm://host/9", ServiceEndpoint("na+sm", "host", 5555, 9)),
        ("[::1]:6000", ServiceEndpoint("ofi+tcp", "::1", 6000, 55)),
    ],
)
def test_parse_endpoint(text, expected):
    assert parse_endpoint(text, ServiceEndpoint("ofi+tcp", "127.0.0.1", 5555, 55), "X") == expected


@pytest.mark.parametrize("text", ["", "host:port", "host:70000", "://host", "host/x", "[::1"])
def test_parse_endpoint_refuses(text):
    with pytest.raises(ConfigError):
        parse_endpoint(text, DEFAULT_QUERY, "CHRONOLOG_QUERY")


@pytest.mark.parametrize(
    "content",
    ["not json", "[]", json.dumps({"chrono_client": {"ClientQueryService": {"rpc": {"service_base_port": "x"}}}}),
     json.dumps({"chrono_client": {"ClientQueryService": {"rpc": {"service_base_port": 70000}}}}),
     json.dumps({"chrono_client": {"ClientQueryService": 5}})],
)
def test_bad_client_config_is_refused(tmp_path, content):
    conf = tmp_path / "client.json"
    conf.write_text(content)
    with pytest.raises(ConfigError):
        load_endpoints(str(conf), environ={})


def test_missing_client_config_is_refused(tmp_path):
    with pytest.raises(ConfigError) as info:
        load_endpoints(str(tmp_path / "absent.json"), environ={})
    assert "absent.json" in str(info.value)


@pytest.mark.parametrize("field", ["service_base_port", "service_provider_id", "service_ip", "protocol_conf"])
def test_null_field_in_client_config_is_refused(tmp_path, field):
    conf = tmp_path / "client.json"
    conf.write_text(json.dumps({"chrono_client": {"ClientQueryService": {"rpc": {field: None}}}}))
    with pytest.raises(ConfigError):
        load_endpoints(str(conf), environ={})


@pytest.mark.parametrize("text", ["host:\u00b2", "host:\u0665", "host/\u00b3"])
def test_non_ascii_digits_are_refused(text):
    with pytest.raises(ConfigError):
        parse_endpoint(text, DEFAULT_QUERY, "CHRONOLOG_QUERY")


def test_native_write_keeps_client_id_when_append_clears_it(portal, monkeypatch):
    module = _module([])
    client_id = 123

    def append(*args, **kwargs):
        nonlocal client_id
        client_id = 0
        return types.SimpleNamespace(status=CL_ERR_DURABILITY_UNKNOWN, outcome="unconfirmed",
                                     timestamp=99, event_index=7)

    monkeypatch.setattr(module.Handle, "append_event", append)
    monkeypatch.setattr(module.Client, "client_id", lambda self: client_id)
    backend = ChronologBackend(_endpoints(portal), module=module)
    assert run(backend.acquire("c", "s")) == CL_SUCCESS
    assert run(backend.write("c", "s", "x")) == WriteResult(CL_ERR_DURABILITY_UNKNOWN, 99, 123, 7)


@pytest.mark.parametrize("status", [CL_ERR_RPC_CAPACITY, CL_ERR_OUTCOME_UNCONFIRMED])
def test_native_write_hides_identity_for_other_statuses(portal, monkeypatch, status):
    module = _module([])

    def append(*args, **kwargs):
        return types.SimpleNamespace(status=status, outcome=None, timestamp=99, event_index=7)

    monkeypatch.setattr(module.Handle, "append_event", append)
    backend = ChronologBackend(_endpoints(portal), module=module)
    assert run(backend.acquire("c", "s")) == CL_SUCCESS
    assert run(backend.write("c", "s", "x")) == WriteResult(status, 0)


@pytest.mark.parametrize("error", [ValueError("unknown predicate key"), TypeError("attributes must be a dict")])
def test_native_read_preserves_predicate_errors(portal, monkeypatch, error):
    module = _module([])

    def refuse(*args, **kwargs):
        raise error

    monkeypatch.setattr(module.Client, "ReplayStoryInfo", refuse)
    monkeypatch.setattr(module.Client, "TailStory", refuse)
    backend = ChronologBackend(_endpoints(portal), module=module)
    assert run(backend.acquire("c", "s")) == CL_SUCCESS
    predicate = {"attributes": 1}
    for read in (backend.replay("c", "s", 0, 100, predicate=predicate),
                 backend.tail("c", "s", Position.from_start(), 1, predicate=predicate)):
        with pytest.raises(type(error)) as raised:
            run(read)
        assert raised.value is error


# Task claims

_TaskState = enum.Enum("TaskClaimState", ["Held", "Done", "Failed", "Released", "Replaced", "Expired"])
_TaskAnswer = enum.Enum("TaskAnswer", ["Start", "StartUnconfirmed", "AlreadyYours", "Held", "Done", "FailedBefore",
                                       "Lost", "Unknown", "Refused"])


def _add_task_claims(module, calls):
    """The task claim surface of the binding, which records its arguments and gives one fixed claim."""
    module.TaskClaimState, module.TaskAnswer = _TaskState, _TaskAnswer
    module.task_name = lambda type, parameters, steps: types.SimpleNamespace(
        name=f"{type}/t=1350", rounded=[("t", "1348", "1350")])

    def reply(state=_TaskState.Held, **extra):
        claim = types.SimpleNamespace(
            chronicle="c", task="melt", number=7, holder="me", note="n", request_id="r", state=state, claimed_at=100,
            until=900, result=_EventId("c", "runs", 1, 2, 3) if state is _TaskState.Done else None)
        return types.SimpleNamespace(status=CL_SUCCESS, claim=claim, previous=None, now=200, **extra)

    class TaskClaims:
        def __init__(self, client, chronicle, ask_for_ms=60000, look_up_for_ms=30000):
            assert isinstance(client, module.Client)
            calls.append(("TaskClaims", chronicle, ask_for_ms, look_up_for_ms))

        def start(self, task, holder, seconds=600, note="", request_id="", after=0, look_up=True):
            calls.append(("start", task, holder, seconds, note, request_id, after, look_up))
            return reply(answer=_TaskAnswer.AlreadyYours if after else _TaskAnswer.Start, reason="why.",
                         outcome_record=None, record_missing=False, request_id=request_id or "made")

        def finish(self, task, number, outcome, result=None, text="", error_type=""):
            calls.append(("finish", task, number, outcome, result, text, error_type))
            return reply(_TaskState.Done, answer=_TaskAnswer.Done, reason="",
                         outcome_record=_EventId("c", "task.outcomes", 4, 5, 6), record_missing=False, request_id="")

    def extend(self, chronicle, task, number, seconds, note=None):
        calls.append(("ExtendTaskClaim", chronicle, task, number, seconds, note))
        return reply()

    def release(self, chronicle, task, number):
        calls.append(("ReleaseTaskClaim", chronicle, task, number))
        return reply(_TaskState.Released)

    def listed(self, chronicle, prefix="", exact=False, states=None, after="", limit=100):
        calls.append(("ListTaskClaims", chronicle, prefix, exact, states, after, limit))
        return types.SimpleNamespace(status=CL_SUCCESS, now=200, more=True, claims=[reply(_TaskState.Expired).claim])

    module.TaskClaims = TaskClaims
    module.Client.ExtendTaskClaim, module.Client.ReleaseTaskClaim = extend, release
    module.Client.ListTaskClaims = listed


def test_task_calls_use_the_binding_of_the_client(portal):
    calls = []
    module = _module(calls)
    _add_task_claims(module, calls)
    backend = ChronologBackend(_endpoints(portal), module=module)

    async def scenario():
        assert await backend.tasks_supported()
        assert await backend.task_name("melt", {"t": 1348}, {"t": 5}) == ("melt/t=1350", [("t", "1348", "1350")])
        assert ("Connect",) not in calls
        deadline = time.monotonic() + 10
        started = await TaskStart(backend, "c", "melt", "me", 600, "n").claim(after=3, deadline=deadline)
        start = TaskStart(backend, "c", "melt", "me", 600, "n")
        assert (await start.claim(deadline=deadline)).answer == "claimed"
        await start.look_up()
        finished = await backend.finish_task("c", "melt", 7, "done", result=EventKey("c", "runs", 1, 2, 3),
                                             text="out", deadline=deadline)
        await backend.finish_task("c", "melt", 7, "failed", error_type="oom", deadline=deadline)
        extended = await backend.extend_task("c", "melt", 7, 60, deadline=deadline)
        released = await backend.release_task("c", "melt", 7, deadline=deadline)
        listed = await backend.list_tasks("c", "me", states=["held", "expired"], after="mel", limit=5,
                                          deadline=deadline)
        return started, finished, extended, released, listed

    started, finished, extended, released, listed = run(scenario())
    assert (started.answer, started.claim, started.reason, started.now) == (
        "already_yours", ("melt", 7, "me", "n", "held", 100, 900, None), "why.", 200)
    assert (finished.answer, finished.outcome_record) == ("done", EventKey("c", "task.outcomes", 4, 5, 6))
    assert finished.claim.result == EventKey("c", "runs", 1, 2, 3)
    assert (extended.claim.state, released.claim.state) == ("held", "released")
    assert (listed.more, listed.now, [claim.state for claim in listed.claims]) == (True, 200, ["expired"])
    asking, asking_again, looking_up = [call for call in calls if call[0] == "TaskClaims"][:3]
    assert 3500 < asking[2] <= 4000 and 3500 < asking_again[2] <= 4000
    assert looking_up[3] == 30000
    # The helper makes the request id, a new one for every claim. The lookup names its claim with it.
    assert [call for call in calls if call[0] == "start"] == [
        ("start", "melt", "me", 600, "n", "", 3, False), ("start", "melt", "me", 600, "n", "", 0, False),
        ("start", "melt", "me", 600, "n", "made", 0, True)]
    assert ("finish", "melt", 7, _TaskState.Done, _EventId("c", "runs", 1, 2, 3), "out", "") in calls
    assert ("finish", "melt", 7, _TaskState.Failed, None, "", "oom") in calls
    assert ("ExtendTaskClaim", "c", "melt", 7, 60, None) in calls
    assert ("ListTaskClaims", "c", "me", False, [_TaskState.Held, _TaskState.Expired], "mel", 5) in calls


def test_a_client_library_without_task_claims_is_not_supported(portal):
    calls = []
    assert run(ChronologBackend(_endpoints(portal), module=_module(calls)).tasks_supported()) is False
    assert calls == []
