import base64
import hashlib
import json
from dataclasses import replace

import pytest

from chronomcp import envelope
from chronomcp.envelope import Decoded, EnvelopeError, Memory, decode, digest, encode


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
    record = encode(replace(memory, content=content))
    assert "\n" not in record
    assert "\x00" not in record
    assert decode(record) == Decoded(
        version=1,
        op=memory.op,
        kind=memory.kind,
        actor=memory.actor,
        content_type=memory.content_type,
        encoding=encoding,
        data=data,
        attributes=memory.attributes,
        links=memory.links,
        trace_id=memory.trace_id,
        span_id=memory.span_id,
        opaque=False,
    )


def test_a_record_exactly_at_the_limit_is_accepted(memory, monkeypatch):
    """Acceptance is the encoded size equaling the limit. The 256 MiB allocation stays slow."""
    assert envelope.MAX_RECORD_BYTES == (256 << 20) - 36
    overhead = len(encode(replace(memory, content="")).encode())
    payload = "a" * 8
    monkeypatch.setattr(envelope, "MAX_RECORD_BYTES", overhead + len(payload.encode()))
    record = encode(replace(memory, content=payload))
    assert len(record.encode()) == envelope.MAX_RECORD_BYTES
    assert decode(record).data == payload


@pytest.mark.slow
def test_largest_record(memory):
    overhead = len(encode(replace(memory, content="")).encode())
    content = "a" * (envelope.MAX_RECORD_BYTES - overhead)
    record = encode(replace(memory, content=content))
    assert len(record) == envelope.MAX_RECORD_BYTES
    assert decode(record).data == content


@pytest.mark.parametrize("content", ["é", b"\xff", "\n"])
def test_refuses_oversize_encoded_record(memory, monkeypatch, content):
    memory = replace(memory, content=content)
    record_bytes = len(encode(memory).encode())
    monkeypatch.setattr(envelope, "MAX_RECORD_BYTES", record_bytes - 1)
    with pytest.raises(EnvelopeError, match="record.*bytes"):
        encode(memory)


def test_kind_byte_limit(memory):
    assert decode(encode(replace(memory, kind="é" * 32))).kind == "é" * 32
    assert decode(encode(replace(memory, kind=None))).kind is None
    with pytest.raises(EnvelopeError, match="kind.*64 bytes"):
        encode(replace(memory, kind="é" * 32 + "a"))


def test_refuses_reserved_kind(memory):
    with pytest.raises(EnvelopeError, match="chronolog\\."):
        encode(replace(memory, kind="chronolog.internal"))


def test_link_limit_and_shape(memory):
    assert len(decode(encode(replace(memory, links=memory.links * 16))).links) == 16
    with pytest.raises(EnvelopeError, match="16 links"):
        encode(replace(memory, links=memory.links * 17))
    with pytest.raises(EnvelopeError, match="event_id"):
        encode(replace(memory, links=[{"type": "refers_to", "event_id": {"time": "2"}}]))


def test_digest_uses_sorted_compact_json_without_op(memory):
    record = json.loads(encode(memory))
    del record["op"]
    canonical = json.dumps(record, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode()
    expected = hashlib.sha256(canonical).hexdigest()
    assert digest(memory) == expected
    reordered = dict(reversed(list(memory.attributes.items())))
    assert digest(replace(memory, op="other-op", attributes=reordered)) == expected
    assert digest(replace(memory, content="different")) != expected


def test_digest_canonicalizes_nested_attributes_and_utf8_content(memory):
    attributes = {"nested": [{"a": 1, "b": 2}]}
    reversed_attributes = {"nested": [{"b": 2, "a": 1}]}
    assert digest(replace(memory, attributes=attributes)) == digest(
        replace(memory, attributes=reversed_attributes, content=memory.content.encode())
    )


def test_digest_distinguishes_text_from_base64(memory):
    assert digest(replace(memory, content="YQBi")) != digest(replace(memory, content=b"a\x00b"))


@pytest.mark.parametrize(
    ("record", "version"),
    [("plain 3.x record", None), ('{"chronolog_mcp":1}', None), ('{"chronolog_mcp":2,"op":"private"}', 2)],
)
def test_opaque_text_keeps_original_record(record, version):
    assert decode(record) == Decoded(
        version=version,
        op=None,
        kind=None,
        actor=None,
        content_type="text/plain",
        encoding="utf8",
        data=record,
        attributes={},
        links=[],
        trace_id="",
        span_id="",
        opaque=True,
    )


def test_opaque_non_utf8():
    record = b"\xff\x00"
    decoded = decode(record.decode(errors="surrogateescape"))
    assert decoded.opaque
    assert decoded.content_type == "application/octet-stream"
    assert decoded.encoding == "base64"
    assert base64.b64decode(decoded.data) == record


def test_decode_utf8_bytes(memory):
    record = encode(memory)
    assert decode(record.encode()) == decode(record)


def test_decode_non_utf8_bytes():
    record = b"\xff\x00"
    decoded = decode(record)
    assert decoded.opaque
    assert decoded.content_type == "application/octet-stream"
    assert decoded.encoding == "base64"
    assert base64.b64decode(decoded.data) == record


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
def test_surrogates_make_v1_opaque(memory, field, value, ensure_ascii):
    fields = json.loads(encode(memory))
    fields[field] = value
    record = json.dumps(fields, ensure_ascii=ensure_ascii)
    decoded = decode(record)
    assert decoded.opaque
    if ensure_ascii:
        assert decoded.content_type == "text/plain"
        assert decoded.data == record
    else:
        assert decoded.content_type == "application/octet-stream"
        assert base64.b64decode(decoded.data) == record.encode("utf-8", errors="surrogateescape")


@pytest.mark.parametrize("serialize", [encode, digest])
@pytest.mark.parametrize(
    "changes",
    [
        {"op": "\ud800"},
        {"actor": "\udcff"},
        {"attributes": {"nested": [{"\ud800": "value"}]}},
        {"attributes": {"nested": [{"key": "\ud800"}]}},
        {"attributes": {"nested": [{1: "value"}]}},
        {"attributes": {1: "value"}},
        {"attributes": {"nested": [float("nan")]}},
        {"attributes": {"nested": [float("inf")]}},
    ],
)
def test_invalid_metadata_is_refused(memory, serialize, changes):
    with pytest.raises(EnvelopeError):
        serialize(replace(memory, **changes))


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
    fields = json.loads(encode(memory))
    fields["links"][0]["event_id"][field] = value
    assert decode(json.dumps(fields)).opaque
    memory.links[0]["event_id"][field] = value
    with pytest.raises(EnvelopeError, match=f"event_id.*{field}"):
        encode(memory)
    with pytest.raises(EnvelopeError, match=f"event_id.*{field}"):
        digest(memory)


def test_link_id_maxima_survive_round_trip(memory):
    memory.links[0]["event_id"].update(time=str((1 << 64) - 1), client_id="0", index=str((1 << 32) - 1))
    assert decode(encode(memory)).links == memory.links


@pytest.mark.parametrize(
    "changes",
    [
        {"body": "a\x00b"},
        {"enc": "base64", "body": "%%%"},
        {"enc": "ascii"},
        {"attrs": {"value": float("nan")}},
        {"chronolog_mcp": True},
        {"chronolog_mcp": 0},
        {"chronolog_mcp": -1},
    ],
)
def test_malformed_v1_is_opaque(memory, changes):
    fields = json.loads(encode(memory))
    fields.update(changes)
    record = json.dumps(fields)
    decoded = decode(record)
    assert decoded.opaque
    assert decoded.version is None
    assert decoded.data == record
