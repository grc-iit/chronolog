"""The event fields contract over the fake and the native binding stand-in."""

import pytest

from chronomcp import backend as api
from chronomcp import envelope
from tests.fake_backend import FakeBackend, FakeCluster, NS
from tests.test_backend_native import _endpoints, _module, run

END = (1 << 64) - 1
TARGET = api.EventKey("c", "old", 20, 2, 3)
BAD_PREDICATES = [
    ({"kind": ["failure"]}, ValueError),
    ({"kinds": "a failure of x"}, TypeError),
    ({"link_to": [api.Link("", None)]}, api.CL_ERR_INVALID_ARG),
    ({"event_ids": [(i + 1, 1, 1) for i in range(300)]}, api.CL_ERR_INVALID_ARG),
    ({"kinds": [""]}, api.CL_ERR_INVALID_ARG),
    ({"kinds": ["chronolog.x"]}, api.CL_ERR_INVALID_ARG),
    ({"event_ids": [(0, 1, 1)]}, api.CL_ERR_INVALID_ARG),
    ({"attributes": {"exit_code": 137}}, TypeError),
    ({"event_ids": [TARGET]}, TypeError),
    ({"actors": ["é" * 129]}, api.CL_ERR_INVALID_ARG),
    ({"attributes": {"k": "v" * 65536}}, api.CL_ERR_INVALID_ARG),
    ({"link_to": [api.Link("a", TARGET._replace(time=0))]}, api.CL_ERR_INVALID_ARG),
    ({"event_ids": [(1, -1, 1)]}, TypeError),
]
BAD_FIELDS = [
    (api.Fields(kind="x" * 65), api.CL_ERR_INVALID_ARG),
    (api.Fields(links=(api.Link("chronolog.replaces", TARGET),)), api.CL_ERR_INVALID_ARG),
    (api.Fields(links=(api.Link("a", TARGET._replace(time=0)),)), api.CL_ERR_INVALID_ARG),
    (api.Fields(attributes={"exit_code": 137}), TypeError),
    (api.Fields(links=(api.Link("a", None),)), TypeError),
    (api.Fields(kind="\ud800"), api.CL_ERR_INVALID_ARG),
    (api.Fields(attributes={str(i): "" for i in range(65)}), api.CL_ERR_INVALID_ARG),
    (api.Fields(links=(api.Link("a", TARGET),) * 17), api.CL_ERR_INVALID_ARG),
    (api.Fields(attributes={"k": "v" * 65523}), api.CL_ERR_INVALID_ARG),
]


@pytest.fixture(params=["fake", "native"])
def opened(request, monkeypatch):
    cluster = FakeCluster()
    calls = []
    if request.param == "fake":
        backend = FakeBackend(cluster)
    else:
        backend = api.ChronologBackend(_endpoints(0), module=_module(calls, cluster=cluster))
        monkeypatch.setattr(backend, "_portal_accepts", lambda: True)
    assert run(backend.ensure_story("c", "s")) == api.CL_SUCCESS
    hold = run(backend.acquire_hold("c", "s"))
    assert hold.status == api.CL_SUCCESS
    return cluster, backend, hold.token, calls


@pytest.mark.parametrize("status", [api.CL_SUCCESS, api.CL_ERR_DURABILITY_UNKNOWN, api.CL_ERR_RPC_CAPACITY])
def test_receipt_identity(opened, status):
    cluster, backend, _, _ = opened
    run(backend.write("c", "s", "first", durability="accepted"))
    cluster.script_write(status)
    receipt = run(backend.write("c", "s", b"\xff"))
    assert receipt.status == status
    if status == api.CL_ERR_RPC_CAPACITY:
        assert receipt[1:] == (0, 0, 0)
    else:
        event = cluster.stored("c", "s")[-1]
        assert (receipt.event_time, receipt.client_id, receipt.index) == (event.time, event.client_id, event.index)
        assert receipt.event_time > 0 and receipt.client_id > 0 and receipt.index > 0


def test_empty_predicate_uses_one_read(opened):
    cluster, backend, _, _ = opened
    run(backend.write("c", "s", "plain"))
    for name, read in (
        ("replay", lambda predicate: backend.replay("c", "s", 0, END, predicate=predicate)),
        ("tail", lambda predicate: backend.tail("c", "s", api.Position.from_start(), 10, predicate=predicate)),
    ):
        cluster.clock.advance(cluster.lag_s + 1)
        before = cluster.read_calls[name]
        unfiltered = run(read(None))
        assert run(read({})) == unfiltered
        assert [e.record for e in unfiltered.events] == [b"plain"]
        assert cluster.read_calls[name] == before + 2


@pytest.fixture
def records(opened):
    cluster, backend, token, calls = opened
    first = api.EventKey("old", "s", 10, 1, 2)
    second = api.EventKey("c", "old", 20, 2, 3)
    fields = api.Fields("failure", "worker", {"exit_code": "137", "app": "mpi"},
                        (api.Link("replaces", first), api.Link("related", second)))
    run(backend.write("c", "s", "plain"))
    run(backend.write("c", "s", "other", fields=api.Fields(kind="notice")))
    receipt = run(backend.write("c", "s", "rich", fields=fields))
    source = api.EventKey("c", "s", receipt.event_time, receipt.client_id, receipt.index)
    cluster.clock.advance(cluster.lag_s + 1)
    return cluster, backend, token, calls, fields, source, first, second


@pytest.mark.parametrize("read_name", ["replay", "tail"])
def test_fields_and_predicate_terms(records, read_name):
    _, backend, _, _, fields, source, first, second = records

    def read(predicate):
        if read_name == "replay":
            return backend.replay("c", "s", 0, END, predicate=predicate)
        return backend.tail("c", "s", api.Position.from_start(), 10, predicate=predicate)

    plain = run(read(None))
    assert plain.events[-1] == api.Event(source.time, source.client_id, source.index, b"rich", fields)
    assert plain.events[0].fields == api.Fields()
    cases = [
        ({"kinds": ["notice", "failure"]}, [b"other", b"rich"]),
        ({"kinds": ["notice", "failure"], "actors": ["worker"], "attributes": fields.attributes,
          "event_ids": [source[2:]], "link_to": [api.Link("replaces", None), api.Link("", second)]}, [b"rich"]),
        ({"attributes": {"exit_code": "137", "missing": ""}}, []),
        ({"actors": ["unknown"]}, []),
        ({"link_to": [api.Link("replaces", first), api.Link("related", second)]}, [b"rich"]),
        ({"link_to": (api.Link("replaces", None),)}, [b"rich"]),
        ({"link_to": [api.Link("replaces", second)]}, []),
        ({"link_to": [api.Link("replaces", first), api.Link("missing", None)]}, []),
        ({"event_ids": [(source.time, source.client_id, source.index + 1)]}, []),
    ]
    for predicate, expected in cases:
        filtered = run(read(predicate))
        assert [e.record for e in filtered.events] == expected
        assert filtered._replace(events=plain.events) == plain


def test_predicate_runs_before_the_caps(records):
    cluster, backend, _, _, _, _, _, _ = records
    predicate = {"kinds": ["failure"]}
    cluster.replay_max_events = 1
    replay = run(backend.replay("c", "s", 0, END, predicate=predicate))
    assert replay.status == api.CL_SUCCESS
    assert [e.record for e in replay.events] == [b"rich"]
    assert replay.complete_through > replay.events[0].time
    cluster.truncate_next_replay(keep=1)
    truncated = run(backend.replay("c", "s", 0, END, predicate=predicate))
    assert truncated.status == api.CL_ERR_PARTIAL_RESULT
    assert truncated.events == replay.events
    assert truncated.complete_through == replay.events[0].time
    tail = run(backend.tail("c", "s", api.Position.from_start(), 1, predicate=predicate))
    assert [e.record for e in tail.events] == [b"rich"]
    assert tail.next == api.Position.from_time(tail.frontier)


def test_filtered_archive_tail_can_move_past_an_empty_page(opened):
    cluster, backend, _, _ = opened
    start = cluster.clock.now_ns()
    run(backend.write("c", "s", "plain"))
    cluster.clock.advance(10)
    rich = run(backend.write("c", "s", "rich", fields=api.Fields(kind="failure")))
    cluster.clock.advance(40)
    cluster.archive("c", "s", start + 20 * NS)
    cluster.archive_scan_limit = 1
    unfiltered = run(backend.tail("c", "s", api.Position.from_start(), 10))
    assert [e.record for e in unfiltered.events] == [b"plain", b"rich"]

    def tail(after):
        return run(backend.tail("c", "s", after, 10, predicate={"kinds": ["failure"]}))

    first = tail(api.Position.from_start())
    assert first.events == []
    assert first.next == api.Position.from_time(rich.event_time)
    second = tail(first.next)
    assert [e.record for e in second.events] == [b"rich"]
    assert second.next.time > first.next.time
    assert second.frontier == first.frontier


def test_find_links_to_reads_once_per_attempt_and_checks_hold(records):
    cluster, backend, token, calls, _, source, first, second = records
    start = source.time
    end = start + 1
    cluster.read_statuses["replay"].append(api.CL_ERR_RPC_CAPACITY)
    before = cluster.read_calls["replay"]

    def find(*, hold=token, deadline=None):
        return run(backend.find_links_to("c", "s", [first, second, first], "replaces", start, end,
                                         hold_token=hold, deadline=deadline))

    result = find(deadline=backend._monotonic() + 2)
    replay = run(backend.replay("c", "s", start, end))
    assert result == api.LinksResult(api.CL_SUCCESS, [api.FoundLink(source, "replaces", first)],
                                     replay.complete_through, replay.holding_back)
    assert cluster.read_calls["replay"] == before + 3
    if calls:
        assert [call[0] for call in calls].count("FindLinksTo") == 2
    assert find(hold=token + 100) == api.LinksResult(api.CL_ERR_NOT_ACQUIRED, [], 0, [])
    assert find(deadline=backend._monotonic()) == api.LinksResult(api.CL_ERR_DEADLINE_EXCEEDED, [], 0, [])
    assert cluster.read_calls["replay"] == before + 3


def test_find_links_to_keeps_links_on_a_partial_result(records):
    cluster, backend, token, _, fields, source, first, _ = records
    later = run(backend.write("c", "s", "later", fields=fields))
    cluster.truncate_next_replay(keep=1)
    result = run(backend.find_links_to("c", "s", [first], "replaces", 0, later.event_time + 1,
                                      hold_token=token))
    assert result == api.LinksResult(api.CL_ERR_PARTIAL_RESULT, [api.FoundLink(source, "replaces", first)],
                                     source.time, [("keeper-1", "truncated")])


@pytest.mark.parametrize("read_name", ["replay", "tail"])
def test_link_generator_is_consumed_once_across_retries(records, read_name):
    cluster, backend, _, _, _, _, _, _ = records
    seen = []

    def links():
        seen.append("link")
        yield api.Link("replaces", None)

    kwargs = {"predicate": {"link_to": links()}, "deadline": backend._monotonic() + 2}
    cluster.read_statuses[read_name].append(api.CL_ERR_RPC_CAPACITY)
    if read_name == "replay":
        result = run(backend.replay("c", "s", 0, END, **kwargs))
    else:
        result = run(backend.tail("c", "s", api.Position.from_start(), 10, **kwargs))
    assert result.status == api.CL_SUCCESS
    assert [e.record for e in result.events] == [b"rich"]
    assert seen == ["link"]


@pytest.mark.parametrize("predicate, expected", BAD_PREDICATES, ids=[
    "unknown-key", "kinds-str", "empty-link", "too-many-ids", "empty-kind", "reserved-kind", "zero-id-time",
    "attribute-int", "event-key-in-ids", "actor-bytes", "predicate-text-bytes", "zero-target-time", "negative-id",
])
@pytest.mark.parametrize("read_name", ["replay", "tail"])
def test_bad_predicate_is_refused_before_dispatch(opened, predicate, expected, read_name):
    cluster, backend, _, _ = opened
    queue = cluster.read_statuses[read_name]
    queue.append(api.CL_ERR_RPC_CAPACITY)
    after = api.Position.from_time(1)
    if read_name == "replay":
        call = backend.replay("c", "s", 0, END, predicate=predicate)
        invalid = api.ReplayResult(api.CL_ERR_INVALID_ARG, [], 0, [])
    else:
        call = backend.tail("c", "s", after, 10, predicate=predicate)
        invalid = api.TailResult(api.CL_ERR_INVALID_ARG, [], after, 0, [])
    if isinstance(expected, int):
        assert run(call) == invalid
    else:
        with pytest.raises(expected):
            run(call)
    assert list(queue) == [api.CL_ERR_RPC_CAPACITY]
    assert cluster.read_calls[read_name] == 0


@pytest.mark.parametrize("fields, expected", BAD_FIELDS, ids=[
    "kind-bytes", "reserved-link", "zero-target-time", "attribute-int", "no-target", "invalid-utf8",
    "too-many-attributes", "too-many-links", "block-bytes",
])
def test_bad_fields_are_refused_before_dispatch(opened, fields, expected):
    cluster, backend, _, _ = opened
    cluster.script_write(api.CL_ERR_RPC_CAPACITY)
    call = backend.write("c", "s", "bad", fields=fields)
    if isinstance(expected, int):
        assert run(call) == api.WriteResult(expected, 0)
    else:
        with pytest.raises(expected):
            run(call)
    assert cluster.stored("c", "s") == []
    assert run(backend.write("c", "s", "scripted")).status == api.CL_ERR_RPC_CAPACITY
    written = run(backend.write("c", "s", "plain"))
    assert (written.status, written.event_time, written.index) == (api.CL_SUCCESS, cluster.clock.now_ns(), 0)


@pytest.mark.parametrize("value, expected", [
    ("café", "café"), (137, "137"), (True, "true"), (None, "null"), ([1, 2], "[1,2]"),
    ({"b": 1, "a": 2}, '{"a":2,"b":1}'),
])
def test_attribute_text(value, expected):
    assert envelope.attribute_text(value) == expected


@pytest.mark.parametrize("value", [float("nan"), [float("inf")], {"x": float("-inf")}])
def test_attribute_text_refuses_nonfinite_json(value):
    with pytest.raises(envelope.EnvelopeError):
        envelope.attribute_text(value)
