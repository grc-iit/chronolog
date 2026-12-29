import base64
import copy
import hashlib
import json
import random
from dataclasses import replace

import pytest

from chronomcp import envelope
from chronomcp.backend import Event, EventKey, Fields, Link
from chronomcp.envelope import (
    AttributeMismatch,
    Decoded,
    EnvelopeError,
    Memory,
    attribute_text,
    decode,
    digest,
    digest_v1,
    encode,
    event_key,
    stored_memory,
)
from chronomcp.results import COMPACT_OMITTED, format_event
from tests import data_3_10_0 as old
from tests.fake_backend import _checked_fields

STATE_OPERATIONS = {
    item["op"]: item for item in json.loads(old.STATE)["contexts"]["self"]["chronolog/notes"]["operations"]
}


def _event(record, fields=None):
    return Event(1, 2, 3, record.encode() if isinstance(record, str) else record, fields)


def _read(memory):
    """What a read decodes after ``memory`` was written."""
    return decode(_event(*encode(memory)))


def _v1_record(**changes):
    """A record of 3.10.0, with fields replaced."""
    return {**json.loads(old.RECORDS[1][2]), **changes}


@pytest.fixture
def memory():
    return Memory(
        op="turn-1",
        kind="observation",
        actor='agent-context/v1:["team/planner","self"]',
        content_type="text/plain",
        content="café\nnotes",
        attributes={"status": "new", "details": {"level": 2}},
        links=[{"type": "refers_to", "event_id": {"story": "1", "time": "2", "client_id": "3", "index": "4"}}],
        trace_id="trace",
        span_id="span",
        chronicle="chronolog",
    )


@pytest.mark.parametrize(
    ("content", "encoding", "data"),
    [
        ("café\nnotes", "utf8", "café\nnotes"),
        ("café".encode(), "utf8", "café"),
        (b"\xff\x80", "base64", "/4A="),
        (b"a\x00b", "base64", "YQBi"),
        ("a\x00b", "base64", "YQBi"),
        ("\udcc3\udca9", "base64", "w6k="),
        ("", "utf8", ""),
        (b"", "utf8", ""),
    ],
)
def test_round_trip(memory, content, encoding, data):
    record, fields = encode(replace(memory, content=content))
    assert "\n" not in record
    assert "\x00" not in record
    assert decode(_event(record, fields)) == Decoded(
        version=2,
        op=memory.op,
        kind=memory.kind,
        actor=memory.actor,
        content_type=memory.content_type,
        encoding=encoding,
        data=data,
        attributes={"status": "new", "details": '{"level":2}', "trace_id": "trace", "span_id": "span"},
        links=[{"type": "refers_to", "event_id": {
            "chronicle": "chronolog", "story": "1", "time": "2", "client_id": "3", "index": "4"}}],
        trace_id=memory.trace_id,
        span_id=memory.span_id,
        opaque=False,
    )


def test_the_stored_form(memory):
    """The envelope keeps the content. The other values are event fields, trace and span as attributes."""
    record, fields = encode(memory)
    assert record == '{"body":"café\\nnotes","chronolog_mcp":2,"ct":"text/plain","enc":"utf8","op":"turn-1"}'
    assert fields == Fields(
        "observation", 'agent-context/v1:["team/planner","self"]',
        {"status": "new", "details": '{"level":2}', "trace_id": "trace", "span_id": "span"},
        (Link("refers_to", EventKey("chronolog", "1", 2, 3, 4)),))


def test_attributes_are_stored_as_text(memory):
    values = {"exit_code": 137, "ok": True, "none": None, "list": [1, 2], "object": {"b": 1, "a": "ß"}, "text": "137"}
    fields = encode(replace(memory, attributes=values, trace_id="", span_id=""))[1]
    assert fields.attributes == {
        "exit_code": "137", "ok": "true", "none": "null", "list": "[1,2]", "object": '{"a":"ß","b":1}', "text": "137",
    }


def test_a_link_without_a_chronicle_gets_the_sessions(memory):
    event_id = memory.links[0]["event_id"]
    links = [{"type": "a", "event_id": event_id}, {"type": "b", "event_id": {"chronicle": "other", **event_id}}]
    fields = encode(replace(memory, links=links))[1]
    assert [link.target.chronicle for link in fields.links] == ["chronolog", "other"]
    with pytest.raises(EnvelopeError, match=r"links\[0\] event_id chronicle must be a non-empty string"):
        encode(replace(memory, links=links, chronicle=""))


def test_kind_and_actor_read_as_none_when_empty(memory):
    record, fields = encode(replace(memory, kind=None, actor=""))
    assert (fields.kind, fields.actor) == ("", "")
    decoded = decode(_event(record, fields))
    assert (decoded.kind, decoded.actor) == (None, None)


def test_a_record_exactly_at_the_limit_is_accepted(memory, monkeypatch):
    """Acceptance is the encoded size equaling the limit. The 256 MiB allocation stays slow."""
    # Type byte, event header, extension count, then the tag, length and largest block of the fields.
    assert envelope.MAX_RECORD_BYTES == (256 << 20) - 1 - 33 - 2 - (2 + 4 + 65536)
    overhead = len(encode(replace(memory, content=""))[0].encode())
    payload = "a" * 8
    monkeypatch.setattr(envelope, "MAX_RECORD_BYTES", overhead + len(payload.encode()))
    record, fields = encode(replace(memory, content=payload))
    assert len(record.encode()) == envelope.MAX_RECORD_BYTES
    assert decode(_event(record, fields)).data == payload


@pytest.mark.slow
def test_largest_record(memory):
    overhead = len(encode(replace(memory, content=""))[0].encode())
    content = "a" * (envelope.MAX_RECORD_BYTES - overhead)
    record, fields = encode(replace(memory, content=content))
    assert len(record) == envelope.MAX_RECORD_BYTES
    assert decode(_event(record, fields)).data == content


@pytest.mark.parametrize("content", ["é", b"\xff", "\n"])
def test_refuses_oversize_encoded_record(memory, monkeypatch, content):
    memory = replace(memory, content=content)
    record_bytes = len(encode(memory)[0].encode())
    monkeypatch.setattr(envelope, "MAX_RECORD_BYTES", record_bytes - 1)
    with pytest.raises(EnvelopeError, match=rf"record is {record_bytes} bytes, over the limit of {record_bytes - 1}"):
        encode(memory)


def _link(**changes):
    link_type = changes.pop("type", "refers_to")
    return {"type": link_type, "event_id": {"story": "s", "time": "1", "client_id": "2", "index": "3", **changes}}


def _nested(depth):
    value = []
    for _ in range(depth):
        value = [value]
    return value


_IN_ITSELF = []
_IN_ITSELF.append(_IN_ITSELF)

# Messages show the first 64 characters of a key. These are the same up to there.
_LONG_KEYS = ["k" * 64 + "1", "k" * 64 + "2"]

# One value past each limit of EventFields.h, and what the message has to name.
REFUSED = {
    "kind size": ({"kind": "é" * 32 + "a"}, "kind must be at most 64 bytes"),
    "kind prefix": ({"kind": "chronolog.internal"}, "kind uses the reserved chronolog. prefix"),
    "kind utf-8": ({"kind": "\udcff"}, "kind must be valid UTF-8"),
    "kind type": ({"kind": 7}, "kind must be a string"),
    "actor size": ({"actor": "é" * 128 + "a"},
                   "actor (the server's identity and the session's agent) must be at most 256 bytes"),
    "actor utf-8": ({"actor": "\udcff"}, "actor (the server's identity and the session's agent) must be valid UTF-8"),
    "attributes type": ({"attributes": ["k"]}, "attributes must be an object"),
    "attributes count": ({"attributes": {str(i): "" for i in range(65)}}, "at most 64 attributes"),
    "attribute key empty": ({"attributes": {"ok": "", "": "x"}}, "attributes key '' must be 1 to 256 bytes"),
    "attribute key size": ({"attributes": {"ok": "", "ü" * 128 + "a": "x"}},
                           "attributes key '" + "ü" * 64 + "'... must be 1 to 256 bytes"),
    "attribute key utf-8": ({"attributes": {"\udcff": "x"}}, "attributes key '\\udcff' must be valid UTF-8"),
    "attribute key type": ({"attributes": {1: "x"}}, "attributes keys must be strings"),
    "attribute nested key type": ({"attributes": {"ok": "", "deep": [{1: "x"}]}},
                                  "attributes value for 'deep': attributes keys must be strings"),
    "attribute value utf-8": ({"attributes": {"ok": "", "bad": "\ud800"}},
                              "attributes value for 'bad' must be valid UTF-8"),
    "attribute nested utf-8": ({"attributes": {"ok": "", "bad": ["\ud800"]}},
                               "attributes value for 'bad' must be valid UTF-8"),
    "attribute not finite": ({"attributes": {"ok": 1.5, "bad": [float("nan")]}},
                             "attributes value for 'bad': attributes must contain only finite numbers"),
    "attribute value size": ({"attributes": {"ok": "x" * 9, "log": "é" * 32768}},
                             "over the limit of 65536; the largest is attributes value for 'log'"),
    "attribute too deep": ({"attributes": {"ok": "", "deep": _nested(5000)}}, "attributes value for 'deep': "),
    "attribute in itself": ({"attributes": {"ok": "", "loop": _IN_ITSELF}}, "attributes value for 'loop': "),
    "long keys, both values large": (
        {"attributes": dict(zip(_LONG_KEYS, ["x" * 40000, "y" * 40000]))},
        "over the limit of 65536; the largest is attributes value for '" + "k" * 64 + "'... with 40071 bytes"),
    "long keys, first value large": (
        {"attributes": dict(zip(_LONG_KEYS, ["x" * 65500, ""]))},
        "over the limit of 65536; the largest is attributes value for '" + "k" * 64 + "'... with 65571 bytes"),
    "links type": ({"links": {}}, "links must be a list"),
    "links count": ({"links": [_link()] * 17}, "at most 16 links"),
    "link shape": ({"links": [_link(), {"type": "refers_to"}]}, "links[1] must have exactly a type and an event_id"),
    "link type type": ({"links": [_link(), _link(type=3)]}, "links[1] type must be a string"),
    "link type empty": ({"links": [_link(), _link(type="")]}, "links[1] type must be 1 to 64 bytes"),
    "link type size": ({"links": [_link(), _link(type="é" * 32 + "a")]}, "links[1] type must be 1 to 64 bytes"),
    "link type prefix": ({"links": [_link(), _link(type="chronolog.x")]},
                         "links[1] type uses the reserved chronolog. prefix"),
    "link type utf-8": ({"links": [_link(), _link(type="\udcff")]}, "links[1] type must be valid UTF-8"),
    "link id shape": ({"links": [_link(), {"type": "a", "event_id": {"time": "2"}}]},
                      "links[1] event_id must contain story, time, client_id and index"),
    "link story empty": ({"links": [_link(), _link(story="")]}, "links[1] event_id story must be a non-empty string"),
    "link story size": ({"links": [_link(), _link(story="é" * 32768)]},
                        "links[1] event_id story must be 1 to 65535 bytes"),
    "link story utf-8": ({"links": [_link(), _link(story="\udcff")]}, "links[1] event_id story must be valid UTF-8"),
    "link chronicle empty": ({"links": [_link(), _link(chronicle="")]},
                             "links[1] event_id chronicle must be a non-empty string"),
    "link chronicle size": ({"links": [_link(), _link(chronicle="é" * 32768)]},
                            "links[1] event_id chronicle must be 1 to 65535 bytes"),
    "link time zero": ({"links": [_link(), _link(time="000")]}, "links[1] event_id time must be greater than zero"),
    "links total": ({"links": [_link(), _link(story="s" * 40000), _link(story="s" * 30000)]},
                    "over the limit of 65536; the largest is links[1]"),
    "session chronicle size": ({"chronicle": "c" * 65536, "links": [_link()]},
                               "links[0] event_id chronicle must be 1 to 65535 bytes"),
    "op": ({"op": "\ud800"}, "operation_id must be valid UTF-8"),
    "content type": ({"content_type": "\ud800"}, "content_type must be valid UTF-8"),
    "trace": ({"trace_id": "\ud800"}, "trace_id must be valid UTF-8"),
    "span": ({"span_id": "\ud800"}, "span_id must be valid UTF-8"),
    "trace and span count": ({"attributes": {str(i): "" for i in range(63)}, "trace_id": "t", "span_id": "s"},
                             "at most 64 attributes are allowed, trace_id and span_id included"),
    "trace total": ({"trace_id": "t" * 65536}, "over the limit of 65536; the largest is trace_id"),
}


@pytest.mark.parametrize("serialize", [encode, digest])
@pytest.mark.parametrize(("changes", "message"), REFUSED.values(), ids=REFUSED)
def test_a_value_over_a_limit_is_refused_by_name(memory, changes, message, serialize):
    with pytest.raises(EnvelopeError) as refused:
        serialize(replace(memory, **changes))
    assert message in str(refused.value)
    str(refused.value).encode("utf-8")


@pytest.mark.parametrize("changes", [
    {"kind": "é" * 32},
    {"kind": None},
    {"actor": "é" * 128},
    {"attributes": {str(i): "" for i in range(64)}},
    {"attributes": {"ü" * 128: ""}},
    {"links": [_link()] * 16},
    {"links": [_link(type="é" * 32)]},
    {"links": [_link(time=str((1 << 64) - 1), client_id="0", index=str((1 << 32) - 1))]},
])
def test_a_value_at_a_limit_is_stored_and_read(memory, changes):
    memory = replace(memory, **{"trace_id": "", "span_id": "", **changes})
    decoded = _read(memory)
    assert decoded.kind == memory.kind and decoded.actor == memory.actor
    assert decoded.attributes == {key: attribute_text(value) for key, value in memory.attributes.items()}
    assert [event_key(link["event_id"], "x") for link in decoded.links] == [
        event_key(link["event_id"], "chronolog") for link in memory.links]


def test_the_fields_block_is_counted_whole(memory):
    """65536 bytes: 7, the kind and actor, 6 per attribute with its key and value, 25 per link with its texts."""
    size = 7 + 1 + 1 + (6 + 1) + (25 + 1 + 1 + 1)
    memory = replace(memory, kind="k", actor="a", chronicle="c", links=[_link(type="t", story="s")],
                     trace_id="", span_id="")
    room = 65536 - size
    assert len(encode(replace(memory, attributes={"v": "x" * room}))[1].attributes["v"]) == room
    with pytest.raises(EnvelopeError, match="take 65537 bytes, over the limit of 65536"):
        encode(replace(memory, attributes={"v": "x" * (room + 1)}))


def test_long_keys_with_the_same_beginning_are_counted_each(memory):
    size = 7 + 1 + 1 + 2 * (6 + 65)
    memory = replace(memory, kind="k", actor="a", links=[], trace_id="", span_id="")
    values = ["x" * 30000, "x" * (65536 - size - 30000)]
    assert list(encode(replace(memory, attributes=dict(zip(_LONG_KEYS, values))))[1].attributes) == _LONG_KEYS
    with pytest.raises(EnvelopeError, match="take 65537 bytes, over the limit of 65536"):
        encode(replace(memory, attributes=dict(zip(_LONG_KEYS, [values[0], values[1] + "x"]))))


def _text(rng, size):
    """A text of ``size`` bytes, of characters with one to four bytes."""
    out = []
    while size:
        char = rng.choice([c for c in "aé漢🙂" if len(c.encode()) <= size])
        out.append(char)
        size -= len(char.encode())
    return "".join(out)


def _random_memory(rng):
    """A memory with most values inside the limits of EventFields.h and up to two at or past one."""
    def size(limit, *, low=0):
        return rng.randint(low, min(limit, 9))

    def link(**changes):
        ids = {"story": _text(rng, size(9, low=1)), "time": str(rng.choice([1, 17, (1 << 64) - 1])),
               "client_id": str(rng.choice([0, 7, (1 << 64) - 1])), "index": str(rng.choice([0, 7, (1 << 32) - 1]))}
        if rng.random() < 0.5:
            ids["chronicle"] = _text(rng, size(9, low=1))
        out = {"type": _text(rng, size(64, low=1)), "event_id": ids}
        for key, value in changes.items():
            (out if key == "type" else ids)[key] = value
        return out

    # Longer than what a message shows of a key. Half of the keys differ only after it.
    beginning = "aé漢🙂" * 16 + "-"

    def key():
        return beginning + _text(rng, size(9, low=1)) if rng.random() < 0.5 else _text(rng, size(256, low=1))

    values = [lambda: _text(rng, size(9)), lambda: rng.randint(-9, 9), lambda: None, lambda: [1, _text(rng, 3)]]
    memory = Memory(
        op="op", kind=rng.choice([None, "", _text(rng, size(64))]), actor=_text(rng, size(256)), content_type="t",
        content="body",
        attributes={key(): rng.choice(values)() for _ in range(rng.randint(0, 4))},
        links=[link() for _ in range(rng.randint(0, 3))], chronicle=_text(rng, size(9, low=1)))

    def around(limit, *, low=0):
        return _text(rng, rng.choice([low, limit - 1, limit, limit + 1]))

    def fill():
        # Bring the whole block to one byte below, at, or above its limit, with two values of any size.
        keys = [beginning + "1", beginning + "2"]
        try:
            used = 7 + len((memory.kind or "").encode()) + len(memory.actor.encode()) + sum(
                6 + len(k.encode()) for k in keys) + sum(
                6 + len(k.encode()) + len(attribute_text(v).encode()) for k, v in memory.attributes.items()) + sum(
                25 + len((item["type"] + item["event_id"].get("chronicle", memory.chronicle)
                          + item["event_id"]["story"]).encode()) for item in memory.links)
        except UnicodeEncodeError:
            return
        room = max(0, rng.choice([65535, 65536, 65537]) - used)
        first = rng.randint(0, room)
        memory.attributes.update(zip(keys, [_text(rng, first), _text(rng, room - first)]))

    stresses = [
        lambda: setattr(memory, "kind", around(64)),
        lambda: setattr(memory, "kind", "chronolog." + _text(rng, 1)),
        lambda: setattr(memory, "kind", "chronolog"),
        lambda: setattr(memory, "actor", around(256)),
        lambda: setattr(memory, "attributes", {str(i): i for i in range(rng.choice([63, 64, 65]))}),
        lambda: memory.attributes.update({around(256): "v"}),
        lambda: memory.attributes.update({"bad": rng.choice(["\ud800", ["\ud800"], "\x00"])}),
        lambda: setattr(memory, "links", [link() for _ in range(rng.choice([15, 16, 17]))]),
        lambda: memory.links.append(link(type=around(64))),
        lambda: memory.links.append(link(type="chronolog." + _text(rng, 1))),
        lambda: memory.links.append(link(story=around(65535))),
        lambda: memory.links.append(link(chronicle=around(65535))),
        lambda: memory.links.append(link(time="0")),
        fill,
    ]
    for stress in rng.sample(stresses, rng.randint(0, 2)):
        stress()
    return memory


def _client_accepts(memory):
    """The fields the client would get, checked by the model of EventFields.h. None when it refuses them."""
    links = tuple(
        Link(item["type"], EventKey(item["event_id"].get("chronicle", memory.chronicle), item["event_id"]["story"],
                                    *(int(item["event_id"][name]) for name in ("time", "client_id", "index"))))
        for item in memory.links)
    return _checked_fields(Fields(memory.kind or "", memory.actor,
                                  {key: attribute_text(value) for key, value in memory.attributes.items()}, links))


def test_encode_accepts_what_the_client_accepts():
    rng = random.Random(20261225)
    accepted = refused = 0
    for _ in range(1000):
        memory = _random_memory(rng)
        expected = _client_accepts(memory)
        try:
            fields = encode(memory)[1]
        except EnvelopeError:
            fields = None
        assert fields == expected, memory
        accepted += expected is not None
        refused += expected is None
    assert accepted > 250 and refused > 250


def _old_memory(op, **arguments):
    """The memory of a context_remember call to 3.10.0 or to this server."""
    return Memory(op=op, kind=arguments.get("kind"), actor='agent-context/v1:["team/planner","self"]',
                  content_type=arguments.get("content_type", "text/plain; charset=utf-8"),
                  content=arguments["content"], attributes=arguments.get("attributes", {}),
                  links=arguments.get("links", []), trace_id=arguments.get("trace_id", ""),
                  span_id=arguments.get("span_id", ""), chronicle="chronolog")


OLD_ARGUMENTS = {
    "plain": {"content": "alpha"},
    "mixed": {
        "content": "café 漢字 🙂\nline two", "kind": "é", "content_type": "text/markdown",
        "attributes": {"ratio": 0.5, "ok": True, "nested": {"b": 1, "a": [1, "2"]}, "none": None, "größe": "ß",
                       "exit_code": 137},
        "links": [old.LINK, {"type": "", "event_id": {"story": "", "time": "0", "client_id": "007", "index": "0"}}],
        "trace_id": "trace-1", "span_id": "span-1",
    },
    "binary": {"content": b"\xff\x00a", "kind": "", "content_type": "application/octet-stream"},
    "op-durable": old.FAILURE,
    "old-durable": old.REFUSED_TODAY,
}


@pytest.mark.parametrize("op", OLD_ARGUMENTS)
def test_digest_v1_is_the_digest_3_10_0_recorded(op):
    assert digest_v1(_old_memory(op, **OLD_ARGUMENTS[op])) == STATE_OPERATIONS[op]["digest"]


def test_digest_v1_is_over_the_arguments_as_given():
    number, text = ({**old.FAILURE, "attributes": {"exit_code": value}} for value in (137, "137"))
    assert digest_v1(_old_memory("op", **number)) != digest_v1(_old_memory("op", **text))


@pytest.mark.parametrize("changes", [
    {"kind": "k" * 65},
    {"kind": "chronolog.x"},
    {"kind": 7},
    {"links": [old.LINK] * 17},
    {"links": [{"type": "a", "event_id": {**old.LINK["event_id"], "chronicle": "chronolog"}}]},
    {"links": [{"type": "a", "event_id": {**old.LINK["event_id"], "time": str(1 << 64)}}]},
    {"attributes": {"a": float("inf")}},
    {"attributes": {"a": [{1: "x"}]}},
    {"attributes": {"a": "\ud800"}},
    {"attributes": {"a": _nested(5000)}},
    {"attributes": {"a": _IN_ITSELF}},
    {"op": "\ud800"},
], ids=lambda changes: next(iter(changes)))
def test_digest_v1_is_none_for_what_3_10_0_refused(memory, changes):
    assert digest_v1(replace(memory, **changes)) is None


def test_digest_v1_keeps_the_record_limit_of_3_10_0(memory, monkeypatch):
    """3.10.0 had 65542 bytes more for the record. The limit counts the operation id, which is not hashed."""
    assert envelope._V1_MAX_RECORD_BYTES == (256 << 20) - 36
    record = json.dumps({
        "chronolog_mcp": 1, "op": memory.op, "kind": memory.kind, "actor": memory.actor, "ct": memory.content_type,
        "attrs": memory.attributes, "links": memory.links, "trace": memory.trace_id, "span": memory.span_id,
        "enc": "utf8", "body": memory.content}, ensure_ascii=False, separators=(",", ":"))
    monkeypatch.setattr(envelope, "_V1_MAX_RECORD_BYTES", len(record.encode()))
    monkeypatch.setattr(envelope, "MAX_RECORD_BYTES", 10)
    assert digest_v1(memory) is not None
    monkeypatch.setattr(envelope, "_V1_MAX_RECORD_BYTES", len(record.encode()) - 1)
    assert digest_v1(memory) is None


@pytest.mark.parametrize(
    ("operation_id", "content", "record", "recorded"), old.BASE64, ids=[item[0] for item in old.BASE64])
def test_a_stored_event_has_the_digest_of_its_memory(operation_id, content, record, recorded):
    """The stored encoding and body are hashed. The bytes of "\\udcc3\\udca9" encoded again would be text."""
    sent = _old_memory(operation_id, content=base64.b64decode(content["data"]) if operation_id == "bytes" else content,
                       content_type=json.loads(record)["ct"])
    version_1 = stored_memory(decode(_event(record)), "chronolog")
    assert digest_v1(version_1) == digest_v1(sent) == recorded
    # An event of 3.10.0 can land after this server has sent its operation again.
    assert digest(version_1) == digest(stored_memory(_read(sent), "chronolog")) == digest(sent)


def test_digest_is_over_the_stored_form_without_op(memory):
    record, fields = encode(memory)
    stored = json.loads(record)
    del stored["op"]
    assert fields.attributes["trace_id"] == "trace"
    stored.update(kind=fields.kind, actor=fields.actor, attrs=fields.attributes, links=fields.links)
    canonical = json.dumps(stored, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode()
    expected = hashlib.sha256(canonical).hexdigest()
    assert digest(memory) == expected
    reordered = dict(reversed(list(memory.attributes.items())))
    assert digest(replace(memory, op="other-op", attributes=reordered)) == expected


def test_digest_is_equal_for_arguments_stored_the_same(memory):
    event_id = memory.links[0]["event_id"]
    same = replace(
        memory, attributes={"status": "new", "details": '{"level":2}'}, content=memory.content.encode(),
        links=[{"type": "refers_to", "event_id": {"chronicle": "chronolog", **event_id, "time": "002"}}])
    assert digest(same) == digest(memory)
    assert digest(replace(memory, kind=None)) == digest(replace(memory, kind=""))


@pytest.mark.parametrize("changes", [
    {"content": "different"}, {"content": b"\xff"}, {"content_type": "text/html"}, {"kind": "action"},
    {"actor": "someone"}, {"attributes": {"status": "new"}}, {"attributes": {"status": "new", "details": "{}"}},
    {"links": []}, {"links": [_link(type="b")]}, {"chronicle": "other"}, {"trace_id": "t"}, {"span_id": "s"},
])
def test_digest_covers_every_stored_value(memory, changes):
    assert digest(replace(memory, **changes)) != digest(memory)


def test_digest_is_equal_for_a_trace_given_as_argument_attribute_or_both(memory):
    as_attributes = {**memory.attributes, "trace_id": "trace", "span_id": "span"}
    both = replace(memory, attributes=as_attributes)
    alone = replace(both, trace_id="", span_id="")
    assert encode(both) == encode(alone) == encode(memory)
    assert digest(both) == digest(alone) == digest(memory)
    # The arguments stay as given: digest_v1 covers them.
    assert memory.attributes == {"status": "new", "details": {"level": 2}}


@pytest.mark.parametrize("name", ["trace_id", "span_id"])
@pytest.mark.parametrize("value", ["other", "", 137])
def test_a_trace_argument_that_differs_from_its_attribute_is_refused(memory, name, value):
    memory = replace(memory, attributes={name: value})
    for serialize in (encode, digest):
        with pytest.raises(AttributeMismatch, match=rf"{name} and attributes\['{name}'\] differ"):
            serialize(memory)


@pytest.mark.parametrize("name", ["trace_id", "span_id"])
def test_a_trace_attribute_with_invalid_utf8_is_reported(memory, name):
    memory = replace(memory, attributes={name: "\ud800"}, **{name: "t"})
    for serialize in (encode, digest):
        with pytest.raises(EnvelopeError, match=rf"^attributes value for '{name}' must be valid UTF-8$"):
            serialize(memory)


# Every other limit, but those of the trace itself and those that leave no attributes to compare.
BROKEN_BESIDE = {
    name: changes for name, (changes, _message) in REFUSED.items()
    if isinstance(changes.get("attributes", {}), dict) and not {"trace_id", "span_id"} & set(changes)
}


@pytest.mark.parametrize("name", ["trace_id", "span_id"])
@pytest.mark.parametrize("changes", BROKEN_BESIDE.values(), ids=BROKEN_BESIDE)
def test_a_mismatch_is_named_when_another_limit_is_broken_too(memory, changes, name):
    attributes = {**changes.get("attributes", {}), name: "other"}
    with pytest.raises(AttributeMismatch, match=rf"{name} and attributes\['{name}'\] differ"):
        encode(replace(memory, **{**changes, "attributes": attributes}))


def test_a_trace_attribute_that_is_not_text_is_compared_as_stored(memory):
    fields = encode(replace(memory, attributes={"trace_id": 137}, trace_id="137", span_id=""))[1]
    assert fields.attributes == {"trace_id": "137"}


def test_digest_covers_the_order_of_links(memory):
    links = [_link(type="a"), _link(type="b")]
    assert digest(replace(memory, links=links)) != digest(replace(memory, links=links[::-1]))


def test_digest_canonicalizes_nested_attributes_and_utf8_content(memory):
    attributes = {"nested": [{"a": 1, "b": 2}]}
    reversed_attributes = {"nested": [{"b": 2, "a": 1}]}
    assert digest(replace(memory, attributes=attributes)) == digest(
        replace(memory, attributes=reversed_attributes, content=memory.content.encode())
    )


def test_digest_distinguishes_text_from_base64(memory):
    assert digest(replace(memory, content="YQBi")) != digest(replace(memory, content=b"a\x00b"))


PLAIN_FIELDS = Fields("failure", "slurm", {"error": "out_of_memory"}, (Link("replaces", EventKey("c", "s", 1, 2, 3)),))
V2_RECORD = {"chronolog_mcp": 2, "op": "o", "ct": "t", "enc": "utf8", "body": "b"}


@pytest.mark.parametrize("fields", [None, PLAIN_FIELDS], ids=["no fields", "fields"])
@pytest.mark.parametrize(
    ("record", "version"),
    [("plain 3.x record", None), ('{"chronolog_mcp":1}', None), ('{"chronolog_mcp":2,"op":"private"}', None),
     ('{"chronolog_mcp":3,"op":"private"}', 3), ("[1]", None)],
)
def test_a_foreign_record_is_kept_next_to_the_fields_of_its_event(record, version, fields):
    assert decode(_event(record, fields)) == Decoded(
        version=version,
        op=None,
        kind="failure" if fields else None,
        actor="slurm" if fields else None,
        content_type="text/plain",
        encoding="utf8",
        data=record,
        attributes={"error": "out_of_memory"} if fields else {},
        links=[{"type": "replaces", "event_id": {
            "chronicle": "c", "story": "s", "time": "1", "client_id": "2", "index": "3"}}] if fields else [],
        trace_id="",
        span_id="",
        opaque=True,
    )


@pytest.mark.parametrize("fields", [None, PLAIN_FIELDS], ids=["no fields", "fields"])
def test_a_foreign_record_that_is_not_utf8(fields):
    record = b"\xff\x00"
    decoded = decode(_event(record, fields))
    assert decoded.opaque
    assert decoded.content_type == "application/octet-stream"
    assert decoded.encoding == "base64"
    assert base64.b64decode(decoded.data) == record
    assert decoded.kind == ("failure" if fields else None)
    assert decoded.attributes == ({"error": "out_of_memory"} if fields else {})


def test_a_version_2_event_without_fields(memory):
    decoded = decode(_event(encode(memory)[0]))
    assert (decoded.trace_id, decoded.span_id) == ("", "")
    assert (decoded.version, decoded.op, decoded.opaque) == (2, "turn-1", False)
    assert (decoded.kind, decoded.actor, decoded.attributes, decoded.links) == (None, None, {}, [])


@pytest.mark.parametrize("fields", [None, PLAIN_FIELDS], ids=["no fields", "ignored fields"])
def test_records_of_3_10_0_read_as_before(fields):
    """Both views, field by field, against what 3.10.0 returned. The event's own fields are not used."""
    omitted = set(COMPACT_OMITTED)
    for (time, index, record), full in zip(old.RECORDS, old.RECALLED):
        decoded = decode(Event(time, old.CLIENT_ID, index, record.encode(), fields))
        assert (decoded.version, decoded.opaque) == (1, False)
        for view, expected in (("full", full), ("compact", {k: v for k, v in full.items() if k not in omitted})):
            shown = format_event("notes", time, old.CLIENT_ID, index, decoded, view, token_story="chronolog/notes")
            assert json.dumps(shown) == json.dumps(expected)


def test_a_link_of_3_10_0_keeps_what_event_key_refuses():
    links = decode(_event(old.RECORDS[1][2])).links
    assert links[1] == {"type": "", "event_id": {"story": "", "time": "0", "client_id": "007", "index": "0"}}
    with pytest.raises(EnvelopeError):
        event_key(links[1]["event_id"], "chronolog")


def test_a_shown_link_id_can_be_passed_back(memory):
    links = [_link(story="é", chronicle="other"), _link(time=str((1 << 64) - 1))]
    fields = encode(replace(memory, links=links))[1]
    shown = format_event("notes", 1, 2, 3, _read(replace(memory, links=links)))["links"]
    assert [item["event_id"]["chronicle"] for item in shown] == ["other", "chronolog"]
    assert [event_key(item["event_id"], "a third") for item in shown] == [link.target for link in fields.links]
    assert encode(replace(memory, links=shown, chronicle="a third"))[1].links == fields.links


@pytest.mark.parametrize("ensure_ascii", [True, False], ids=["escaped", "raw"])
@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("op", "\udcff"),
        ("actor", "\udcff"),
        ("ct", "\udcff"),
        ("kind", "\udcff"),
        ("trace", "\udcff"),
        ("span", "\udcff"),
        ("body", "\udcff"),
        ("attrs", {"nested": [{"\udcff": "value"}]}),
        ("attrs", {"nested": [{"key": "\udcff"}]}),
        ("links", [{"type": "\udcff", "event_id": {"story": "1", "time": "2", "client_id": "3", "index": "4"}}]),
        (
            "links",
            [{"type": "refers_to", "event_id": {"story": "\udcff", "time": "2", "client_id": "3", "index": "4"}}],
        ),
    ],
)
def test_surrogates_make_v1_opaque(field, value, ensure_ascii):
    record = json.dumps(_v1_record(**{field: value}), ensure_ascii=ensure_ascii).encode("utf-8", "surrogateescape")
    decoded = decode(_event(record))
    assert decoded.opaque
    if ensure_ascii:
        assert decoded.content_type == "text/plain"
        assert decoded.data == record.decode()
    else:
        assert decoded.content_type == "application/octet-stream"
        assert base64.b64decode(decoded.data) == record


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("story", 1),
        ("time", 2),
        ("time", "-1"),
        ("time", "٢"),
        ("time", ""),
        ("time", str(1 << 64)),
        ("client_id", str(1 << 64)),
        ("index", str(1 << 32)),
        ("index", True),
    ],
)
def test_invalid_link_ids_are_refused(memory, field, value):
    links = copy.deepcopy(memory.links)
    links[0]["event_id"][field] = value
    assert decode(_event(json.dumps(_v1_record(links=links)))).opaque
    with pytest.raises(EnvelopeError, match=rf"links\[0\] event_id {field}"):
        encode(replace(memory, links=links))
    with pytest.raises(EnvelopeError, match=rf"links\[0\] event_id {field}"):
        digest(replace(memory, links=links))


@pytest.mark.parametrize(
    "changes",
    [
        {"body": "a\x00b"},
        {"body": 1},
        {"enc": "base64", "body": "%%%"},
        {"enc": "ascii"},
        {"op": None},
        {"attrs": {"value": float("nan")}},
        {"chronolog_mcp": True},
        {"chronolog_mcp": 0},
        {"chronolog_mcp": -1},
    ],
)
def test_malformed_v1_is_opaque(changes):
    record = json.dumps(_v1_record(**changes))
    decoded = decode(_event(record))
    assert decoded.opaque
    assert decoded.version is None
    assert decoded.data == record


@pytest.mark.parametrize("changes", [
    {"body": "a\x00b"},
    {"body": 1},
    {"body": "\ud800"},
    {"enc": "base64", "body": "%%%"},
    {"enc": "ascii"},
    {"op": None},
    {"ct": 5},
    {"chronolog_mcp": 2.0},
])
def test_malformed_v2_is_a_foreign_event(changes):
    assert not decode(_event(json.dumps(V2_RECORD), PLAIN_FIELDS)).opaque
    record = json.dumps({**V2_RECORD, **changes})
    decoded = decode(_event(record, PLAIN_FIELDS))
    assert decoded.opaque
    assert (decoded.version, decoded.op, decoded.data) == (None, None, record)
    assert (decoded.kind, decoded.actor) == ("failure", "slurm")


@pytest.mark.parametrize("missing", sorted(set(V2_RECORD) - {"chronolog_mcp"}))
def test_v2_without_one_of_its_values_is_a_foreign_event(missing):
    record = json.dumps({key: value for key, value in V2_RECORD.items() if key != missing})
    assert decode(_event(record)).opaque


@pytest.mark.parametrize("version", [1, 2])
@pytest.mark.parametrize("value", ["NaN", "Infinity", "-Infinity", "9" * 5000], ids=["nan", "inf", "-inf", "int"])
def test_a_number_that_is_not_json_makes_a_record_foreign(version, value):
    """Python reads NaN and the infinities, and refuses an integer of 5000 digits with a ValueError."""
    envelope = json.dumps(V2_RECORD if version == 2 else _v1_record())
    assert not decode(_event(envelope[:-1] + ',"extra":1}')).opaque
    record = envelope[:-1] + f',"extra":{value}}}'
    decoded = decode(_event(record))
    assert (decoded.opaque, decoded.version, decoded.data) == (True, None, record)


@pytest.mark.parametrize(("version", "depth"), [(1, 3000), (1, 100000), (2, 100000)])
def test_a_record_nested_too_deep_is_foreign(version, depth):
    """The checks of version 1 walk the attributes and reach the recursion limit before the JSON reader does."""
    envelope = json.dumps(V2_RECORD if version == 2 else {k: v for k, v in _v1_record().items() if k != "attrs"})
    record = envelope[:-1] + ',"attrs":{"deep":' + "[" * depth + "]" * depth + "}}"
    decoded = decode(_event(record))
    assert (decoded.opaque, decoded.version, decoded.data) == (True, None, record)
