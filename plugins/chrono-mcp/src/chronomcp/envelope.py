"""Encode and decode memory records stored by ChronoLog MCP."""

import base64
import hashlib
import json
import math
from dataclasses import dataclass

from .backend import EventKey

# The WAL's 256 MiB body includes a 1-byte tag, a 33-byte LogEvent header,
# and a 2-byte extension count (WalFormat.cpp and LogEventCodec.cpp).
MAX_RECORD_BYTES = (256 << 20) - 36
_VERSION = 1
_TEXT_FIELDS = ("op", "actor", "ct", "trace", "span")
_NUMERIC_ID_LIMITS = {"time": (1 << 64) - 1, "client_id": (1 << 64) - 1, "index": (1 << 32) - 1}
_EVENT_ID_FIELDS = {"story", *_NUMERIC_ID_LIMITS}


class EnvelopeError(ValueError):
    """A memory cannot be encoded as a ChronoLog MCP record."""


@dataclass
class Memory:
    op: str
    kind: str | None
    actor: str
    content_type: str
    content: bytes | str
    attributes: dict
    links: list
    trace_id: str = ""
    span_id: str = ""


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


def _validate_fields(fields: dict) -> None:
    for key in _TEXT_FIELDS:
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


def _content_fields(content: bytes | str) -> tuple[str, str]:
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


def _serialize(memory: Memory, *, include_op: bool) -> str:
    fields = {
        "chronolog_mcp": _VERSION,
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
        _validate_fields(fields)
        fields["enc"], fields["body"] = _content_fields(memory.content)
        if not include_op:
            del fields["op"]
        record = json.dumps(fields, ensure_ascii=False, allow_nan=False, sort_keys=True, separators=(",", ":"))
        size = _utf8_size(record)
    except EnvelopeError:
        raise
    except (TypeError, ValueError, RecursionError) as error:
        raise EnvelopeError(f"memory fields must be valid UTF-8 JSON: {error}") from error
    if size > MAX_RECORD_BYTES:
        raise EnvelopeError(f"encoded record is {size} bytes, over the limit of {MAX_RECORD_BYTES} bytes")
    return record


def encode(memory: Memory) -> str:
    """Return a NUL-free, single-line JSON record or raise EnvelopeError."""
    return _serialize(memory, include_op=True)


def digest(memory: Memory) -> str:
    """Hash the canonical envelope with its operation ID removed."""
    return hashlib.sha256(_serialize(memory, include_op=False).encode("utf-8")).hexdigest()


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


def decode(record: str | bytes) -> Decoded:
    """Read a v1 envelope or return the original record as opaque content."""
    if isinstance(record, bytes):
        try:
            record = record.decode("utf-8")
        except UnicodeDecodeError:
            return _opaque_binary(record)
    try:
        fields = json.loads(record, parse_constant=_reject_constant)
        if not isinstance(fields, dict) or type(fields.get("chronolog_mcp")) is not int:
            return _opaque(record)
        version = fields["chronolog_mcp"]
        if version != _VERSION:
            return _opaque(record, version if version > _VERSION else None)
        _validate_fields(fields)
        encoding, data = fields["enc"], fields["body"]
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
        op=fields["op"],
        kind=fields["kind"],
        actor=fields["actor"],
        content_type=fields["ct"],
        encoding=encoding,
        data=data,
        attributes=fields["attrs"],
        links=fields["links"],
        trace_id=fields["trace"],
        span_id=fields["span"],
        opaque=False,
    )
