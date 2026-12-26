"""Encode and decode memory records stored by ChronoLog MCP.

A memory is written as version 2: kind, actor, attributes and links are the fields of the event, with the
trace and span id as the attributes ``trace_id`` and ``span_id``, and the record is a JSON envelope with
the operation id, content type, encoding and body.
Servers up to 3.10.0 wrote version 1, with every value in the envelope. Its records are still read, and
``digest_v1`` still identifies the operations those servers recorded.
"""

import base64
import hashlib
import json
import math
from dataclasses import dataclass, replace

from .backend import Event, EventKey, Fields, Link

# The rules of EventFields.h. A value it refuses is refused here first, by name: the client answers only -2,
# and an error after the operation is recorded leaves its outcome unknown.
_MAX_KIND_BYTES = 64
_MAX_ACTOR_BYTES = 256
_MAX_ATTRIBUTES = 64
_MAX_KEY_BYTES = 256
_MAX_LINKS = 16
_MAX_LINK_TYPE_BYTES = 64
_MAX_NAME_BYTES = 65535
_MAX_FIELDS_BYTES = 65536
_RESERVED_PREFIX = "chronolog."

# A WAL record body holds at most 256 MiB (WalFormat.h): a 1-byte type, a 33-byte event header, the record, a
# 2-byte extension count (LogEventCodec.cpp), and for the fields a 2-byte tag, a 4-byte length and their block.
# That leaves 256 MiB - (1 + 33 + 2 + 2 + 4 + 65536) for the record next to the largest block.
MAX_RECORD_BYTES = (256 << 20) - 42 - _MAX_FIELDS_BYTES
_VERSION = 2
# Version 1 had no fields block next to the record.
_V1_MAX_RECORD_BYTES = (256 << 20) - 36
_V1_TEXT_FIELDS = ("op", "actor", "ct", "trace", "span")
# Text values of the version 2 envelope and the context_remember argument each comes from.
_ENVELOPE_TEXT = {"op": "operation_id", "ct": "content_type"}
# The arguments of context_remember that are stored as the attributes of these names.
_TRACE_ATTRIBUTES = ("trace_id", "span_id")
_NUMERIC_ID_LIMITS = {"time": (1 << 64) - 1, "client_id": (1 << 64) - 1, "index": (1 << 32) - 1}
_EVENT_ID_FIELDS = {"story", *_NUMERIC_ID_LIMITS}


class EnvelopeError(ValueError):
    """A memory cannot be encoded as a ChronoLog MCP record."""


class AttributeMismatch(EnvelopeError):
    """trace_id or span_id is given as an argument and as an attribute, and the two differ."""


@dataclass
class Memory:
    op: str
    kind: str | None
    actor: str
    content_type: str
    # Or the encoding and body of a stored event, see stored_memory.
    content: bytes | str | tuple[str, str]
    attributes: dict
    links: list
    trace_id: str = ""
    span_id: str = ""
    # The chronicle of a link that names none.
    chronicle: str = ""


@dataclass
class Decoded:
    version: int | None
    op: str | None
    kind: str | None
    actor: str | None
    content_type: str
    encoding: str
    data: str
    attributes: dict
    links: list
    trace_id: str
    span_id: str
    opaque: bool


def _utf8_size(text: str) -> int:
    return len(text) if text.isascii() else len(text.encode("utf-8"))


def _validate_attributes(value: object) -> None:
    if isinstance(value, dict):
        for key, child in value.items():
            if not isinstance(key, str):
                raise EnvelopeError("attributes keys must be strings")
            _utf8_size(key)
            _validate_attributes(child)
    elif isinstance(value, (list, tuple)):
        for child in value:
            _validate_attributes(child)
    elif isinstance(value, str):
        _utf8_size(value)
    elif isinstance(value, float) and not math.isfinite(value):
        raise EnvelopeError("attributes must contain only finite numbers")


def _validate_event_id(event_id: object, *, label: str = "link event_id") -> None:
    if not isinstance(event_id, dict) or set(event_id) != _EVENT_ID_FIELDS:
        entry = f"each {label}" if label == "link event_id" else label
        raise EnvelopeError(f"{entry} must contain story, time, client_id and index")
    if not isinstance(event_id["story"], str):
        raise EnvelopeError(f"{label} story must be a string")
    _utf8_size(event_id["story"])
    for name, limit in _NUMERIC_ID_LIMITS.items():
        value = event_id[name]
        if not isinstance(value, str) or not value.isascii() or not value.isdecimal():
            raise EnvelopeError(f"{label} {name} must be a decimal digit string")
        digits = value.lstrip("0") or "0"
        if len(digits) > len(str(limit)) or int(digits) > limit:
            raise EnvelopeError(f"{label} {name} must be at most {limit}")


def event_key(value: object, default_chronicle: str) -> EventKey:
    """Read a JSON event id, filling in its chronicle when omitted."""
    if not isinstance(value, dict):
        raise EnvelopeError("event_id must be an object")
    chronicle = value.get("chronicle", default_chronicle)
    if not isinstance(chronicle, str) or not chronicle:
        raise EnvelopeError("event_id chronicle must be a non-empty string")
    try:
        _utf8_size(chronicle)
    except UnicodeEncodeError as error:
        raise EnvelopeError("event_id chronicle must be valid UTF-8") from error

    event_id = {name: part for name, part in value.items() if name != "chronicle"}
    try:
        _validate_event_id(event_id, label="event_id")
    except UnicodeEncodeError as error:
        raise EnvelopeError("event_id story must be valid UTF-8") from error
    if not event_id["story"]:
        raise EnvelopeError("event_id story must be a non-empty string")
    # Strip leading zeros before int() applies its digit limit.
    time, client_id, index = (int(event_id[name].lstrip("0") or "0") for name in ("time", "client_id", "index"))
    if time == 0:
        raise EnvelopeError("event_id time must be greater than zero")
    return EventKey(chronicle, event_id["story"], time, client_id, index)


def _validate_v1(fields: dict) -> None:
    """The checks of 3.10.0. Do not change them: they decide which stored records and digests are its own."""
    for key in _V1_TEXT_FIELDS:
        value = fields[key]
        if not isinstance(value, str):
            raise EnvelopeError(f"{key} must be a string")
        _utf8_size(value)

    kind = fields["kind"]
    if kind is not None:
        if not isinstance(kind, str):
            raise EnvelopeError("kind must be a string or null")
        if kind.startswith("chronolog."):
            raise EnvelopeError("kind uses the reserved chronolog. prefix")
        if _utf8_size(kind) > 64:
            raise EnvelopeError("kind must be at most 64 bytes in UTF-8")

    if not isinstance(fields["attrs"], dict):
        raise EnvelopeError("attributes must be an object")
    _validate_attributes(fields["attrs"])

    links = fields["links"]
    if not isinstance(links, list):
        raise EnvelopeError("links must be a list")
    if len(links) > 16:
        raise EnvelopeError("at most 16 links are allowed")
    for link in links:
        if not isinstance(link, dict) or set(link) != {"type", "event_id"} or not isinstance(link["type"], str):
            raise EnvelopeError("each link must have a string type and an event_id object")
        _utf8_size(link["type"])
        _validate_event_id(link["event_id"])


def _bytes_from_non_utf8(text: str) -> bytes:
    try:
        return text.encode("utf-8", errors="surrogateescape")
    except UnicodeEncodeError:
        return text.encode("utf-8", errors="surrogatepass")


def _content_fields(content: bytes | str | tuple[str, str]) -> tuple[str, str]:
    if isinstance(content, tuple):
        return content
    if isinstance(content, str):
        try:
            if "\x00" not in content:
                _utf8_size(content)
                return "utf8", content
            raw = content.encode("utf-8")
        except UnicodeEncodeError:
            raw = _bytes_from_non_utf8(content)
    elif isinstance(content, bytes):
        raw = content
        if b"\x00" not in raw:
            try:
                return "utf8", raw.decode("utf-8")
            except UnicodeDecodeError:
                pass
    else:
        raise EnvelopeError("content must be bytes or a string")
    return "base64", base64.b64encode(raw).decode("ascii")


def attribute_text(value: object) -> str:
    """Return an attribute's text or encode it as compact JSON."""
    if isinstance(value, str):
        return value
    try:
        return json.dumps(value, ensure_ascii=False, allow_nan=False, sort_keys=True, separators=(",", ":"))
    except (TypeError, ValueError, RecursionError) as error:
        raise EnvelopeError(f"attribute value must be valid JSON: {error}") from error


def _check_text(value: object, name: str, limit: int | None = None, *, required: bool = False,
                reserved: bool = False) -> int:
    """The size of a text in UTF-8. A value that breaks a rule raises an EnvelopeError naming it."""
    if not isinstance(value, str):
        raise EnvelopeError(f"{name} must be a string")
    try:
        size = _utf8_size(value)
    except UnicodeEncodeError as error:
        raise EnvelopeError(f"{name} must be valid UTF-8") from error
    if limit is not None and (size > limit or (required and size == 0)):
        raise EnvelopeError(f"{name} must be {'1 to' if required else 'at most'} {limit} bytes in UTF-8")
    if reserved and value.startswith(_RESERVED_PREFIX):
        raise EnvelopeError(f"{name} uses the reserved {_RESERVED_PREFIX} prefix")
    return size


def _shown_key(key: str) -> str:
    return repr(key) if len(key) <= 64 else f"{key[:64]!r}..."


def _trace(memory: Memory) -> dict:
    """The trace_id and span_id arguments that are given; an empty one is not.

    One that differs from the attribute of its name raises AttributeMismatch. This is checked before any
    limit, so that a call which also breaks one is still told about the two values."""
    trace = {name: value for name in _TRACE_ATTRIBUTES if (value := getattr(memory, name)) != ""}
    attributes = memory.attributes if isinstance(memory.attributes, dict) else {}
    for name, value in trace.items():
        if name not in attributes:
            continue
        try:
            text = attribute_text(attributes[name])
            _utf8_size(text)
        except (EnvelopeError, UnicodeEncodeError):
            # Attribute validation reports values that cannot be stored as text.
            continue
        if text != value:
            raise AttributeMismatch(f"{name} and attributes['{name}'] differ; give one of them, or the same value")
    return trace


def _event_fields(memory: Memory) -> Fields:
    """The event fields of a memory, or an EnvelopeError for a value the client would refuse."""
    trace = _trace(memory)
    kind = "" if memory.kind is None else memory.kind
    # (bytes, name) of each value in the block. The other 7 bytes are its version, lengths and counts.
    # Two values can have one name, because a name shows only the beginning of a long key.
    sizes = [(_check_text(kind, "kind", _MAX_KIND_BYTES, reserved=True), "kind")]
    # context_remember builds the actor from both, so a caller can shorten either.
    sizes.append((_check_text(memory.actor, "actor (the server's identity and the session's agent)",
                              _MAX_ACTOR_BYTES), "actor"))

    if not isinstance(memory.attributes, dict):
        raise EnvelopeError("attributes must be an object")
    for name, value in trace.items():
        _check_text(value, name)
    if len(memory.attributes.keys() | trace.keys()) > _MAX_ATTRIBUTES:
        included = ", trace_id and span_id included" if trace else ""
        raise EnvelopeError(f"at most {_MAX_ATTRIBUTES} attributes are allowed{included}")
    attributes = {}
    for key, value in memory.attributes.items():
        if not isinstance(key, str):
            raise EnvelopeError("attributes keys must be strings")
        key_size = _check_text(key, f"attributes key {_shown_key(key)}", _MAX_KEY_BYTES, required=True)
        name = f"attributes value for {_shown_key(key)}"
        try:
            _validate_attributes(value)
            attributes[key] = attribute_text(value)
        except UnicodeEncodeError as error:
            raise EnvelopeError(f"{name} must be valid UTF-8") from error
        except (EnvelopeError, RecursionError) as error:
            raise EnvelopeError(f"{name}: {error}") from error
        sizes.append((6 + key_size + _check_text(attributes[key], name), name))
    for key, value in trace.items():
        if key not in attributes:
            attributes[key] = value
            sizes.append((6 + len(key) + _utf8_size(value), key))

    if not isinstance(memory.links, list):
        raise EnvelopeError("links must be a list")
    if len(memory.links) > _MAX_LINKS:
        raise EnvelopeError(f"at most {_MAX_LINKS} links are allowed")
    links = []
    for position, link in enumerate(memory.links):
        name = f"links[{position}]"
        if not isinstance(link, dict) or set(link) != {"type", "event_id"}:
            raise EnvelopeError(f"{name} must have exactly a type and an event_id")
        size = _check_text(link["type"], f"{name} type", _MAX_LINK_TYPE_BYTES, required=True, reserved=True)
        try:
            target = event_key(link["event_id"], memory.chronicle)
        except EnvelopeError as error:
            raise EnvelopeError(f"{name} {error}") from error
        for part, text in (("chronicle", target.chronicle), ("story", target.story)):
            size += _check_text(text, f"{name} event_id {part}", _MAX_NAME_BYTES, required=True)
        sizes.append((25 + size, name))
        links.append(Link(link["type"], target))

    total = 7 + sum(size for size, _ in sizes)
    if total > _MAX_FIELDS_BYTES:
        size, largest = max(sizes, key=lambda item: item[0])
        raise EnvelopeError(f"kind, actor, attributes and links take {total} bytes, over the limit of "
                            f"{_MAX_FIELDS_BYTES}; the largest is {largest} with {size} bytes")
    return Fields(kind, memory.actor, attributes, tuple(links))


def _envelope(memory: Memory) -> dict:
    """The values a version 2 record holds itself."""
    envelope = {
        "chronolog_mcp": _VERSION,
        "op": memory.op,
        "ct": memory.content_type,
    }
    for key, name in _ENVELOPE_TEXT.items():
        _check_text(envelope[key], name)
    envelope["enc"], envelope["body"] = _content_fields(memory.content)
    return envelope


def _dump(value: dict) -> str:
    return json.dumps(value, ensure_ascii=False, allow_nan=False, sort_keys=True, separators=(",", ":"))


def encode(memory: Memory) -> tuple[str, Fields]:
    """Return a NUL-free, single-line JSON record and the event's fields, or raise EnvelopeError.

    The client and the keeper accept every record and fields returned here."""
    fields = _event_fields(memory)
    record = _dump(_envelope(memory))
    size = _utf8_size(record)
    if size > MAX_RECORD_BYTES:
        raise EnvelopeError(f"encoded record is {size} bytes, over the limit of {MAX_RECORD_BYTES} bytes")
    return record, fields


def stored_memory(decoded: Decoded, chronicle: str) -> Memory:
    """The memory in an event of version 1 or 2, for its digests.

    Its content is the stored encoding and body, which the recorded digest covers. Content decoded and
    encoded again can differ: "\\udcc3\\udca9" is stored as base64, and the bytes of that are the text "é"."""
    return Memory(
        op=decoded.op or "",
        kind=decoded.kind,
        actor=decoded.actor or "",
        content_type=decoded.content_type,
        content=(decoded.encoding, decoded.data),
        attributes=decoded.attributes,
        links=decoded.links,
        trace_id=decoded.trace_id,
        span_id=decoded.span_id,
        chronicle=chronicle,
    )


def digest(memory: Memory) -> str:
    """Hash a memory as it is stored, without its operation id. New operations record this digest."""
    fields = _event_fields(memory)
    stored = _envelope(memory)
    del stored["op"]
    stored.update(kind=fields.kind, actor=fields.actor, attrs=fields.attributes, links=fields.links)
    return hashlib.sha256(_dump(stored).encode("utf-8")).hexdigest()


def digest_v1(memory: Memory) -> str | None:
    """The digest 3.10.0 recorded for these arguments, or None when it would have refused them.

    State files hold these digests, so the result may never change. It covers the arguments as given:
    ``137`` and ``"137"`` differ."""
    envelope = {
        "chronolog_mcp": 1,
        "op": memory.op,
        "kind": memory.kind,
        "actor": memory.actor,
        "ct": memory.content_type,
        "attrs": memory.attributes,
        "links": memory.links,
        "trace": memory.trace_id,
        "span": memory.span_id,
    }
    try:
        _validate_v1(envelope)
        envelope["enc"], envelope["body"] = _content_fields(memory.content)
        # The limit was on the record with its operation id. The digest leaves the id out.
        if _utf8_size(_dump(envelope)) > _V1_MAX_RECORD_BYTES:
            return None
        del envelope["op"]
        return hashlib.sha256(_dump(envelope).encode("utf-8")).hexdigest()
    except (TypeError, ValueError, RecursionError):
        return None


def _opaque(record: str, version: int | None = None) -> Decoded:
    try:
        _utf8_size(record)
    except UnicodeEncodeError:
        return _opaque_binary(_bytes_from_non_utf8(record), version)
    return Decoded(version, None, None, None, "text/plain", "utf8", record, {}, [], "", "", True)


def _opaque_binary(record: bytes, version: int | None = None) -> Decoded:
    data = base64.b64encode(record).decode("ascii")
    return Decoded(version, None, None, None, "application/octet-stream", "base64", data, {}, [], "", "", True)


def _reject_constant(value: str) -> None:
    raise ValueError(f"invalid JSON constant {value}")


def _decode_record(record: str | bytes) -> Decoded:
    """Read an envelope or return the original record as opaque content."""
    if isinstance(record, bytes):
        try:
            record = record.decode("utf-8")
        except UnicodeDecodeError:
            return _opaque_binary(record)
    try:
        envelope = json.loads(record, parse_constant=_reject_constant)
        if not isinstance(envelope, dict) or type(envelope.get("chronolog_mcp")) is not int:
            return _opaque(record)
        version = envelope["chronolog_mcp"]
        if version > _VERSION:
            return _opaque(record, version)
        if version == 1:
            _validate_v1(envelope)
        elif version == _VERSION:
            for key, name in _ENVELOPE_TEXT.items():
                _check_text(envelope[key], name)
        else:
            return _opaque(record)
        encoding, data = envelope["enc"], envelope["body"]
        if not isinstance(data, str):
            return _opaque(record)
        if encoding == "utf8":
            if "\x00" in data:
                return _opaque(record)
            _utf8_size(data)
        elif encoding == "base64":
            base64.b64decode(data, validate=True)
        else:
            return _opaque(record)
    except (ValueError, KeyError, RecursionError):
        return _opaque(record)

    return Decoded(
        version=version,
        op=envelope["op"],
        kind=envelope["kind"] if version == 1 else None,
        actor=envelope["actor"] if version == 1 else None,
        content_type=envelope["ct"],
        encoding=encoding,
        data=data,
        attributes=envelope["attrs"] if version == 1 else {},
        links=envelope["links"] if version == 1 else [],
        trace_id=envelope["trace"] if version == 1 else "",
        span_id=envelope["span"] if version == 1 else "",
        opaque=False,
    )


def _link_dict(link: Link) -> dict:
    chronicle, story, time, client_id, index = link.target
    return {"type": link.type, "event_id": {
        "chronicle": chronicle, "story": story, "time": str(time), "client_id": str(client_id), "index": str(index)}}


def decode(event: Event) -> Decoded:
    """Read an event: a memory of version 1 or 2, or another writer's event as opaque content.

    A version 1 memory has everything in its record, and fields on its event are ignored. For any other
    event kind, actor, attributes and links are the event's own, with None for an empty kind or actor. A
    version 2 memory's trace and span are read from these attributes."""
    decoded = _decode_record(event.record)
    if decoded.version == 1:
        return decoded
    fields = event.fields
    if decoded.version == _VERSION and not decoded.opaque:
        decoded = replace(decoded, **{name: fields.attributes.get(name, "") for name in _TRACE_ATTRIBUTES})
    return replace(decoded, kind=fields.kind or None, actor=fields.actor or None, attributes=dict(fields.attributes),
                   links=[_link_dict(link) for link in fields.links])
