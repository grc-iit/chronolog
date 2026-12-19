"""Opaque MCP tokens (r1, a1, c1, f1, k1) and compact JSON encoding."""
from __future__ import annotations

import base64
from dataclasses import dataclass
import json
import re
from typing import Any

TOKEN_KINDS = frozenset({"r1", "a1", "c1", "f1", "k1"})
RECALL_MODES = frozenset({"frontier", "now", "bounded"})
_B64_BODY = re.compile(r"^[A-Za-z0-9_-]+$")
_U32_MAX = (1 << 32) - 1
_U64_MAX = (1 << 64) - 1


@dataclass(frozen=True)
class StoryRef:
    chronicle: str
    story: str


@dataclass(frozen=True)
class EventPosition:
    story: str
    time: int
    client_id: int
    index: int


@dataclass(frozen=True)
class FollowPosition:
    story: str
    time: int
    has_id: bool = False
    client_id: int = 0
    index: int = 0


@dataclass(frozen=True)
class RecallCursor:
    story: str
    time: int
    has_id: bool = False
    client_id: int = 0
    index: int = 0
    end: int | None = None
    mode: str = "frontier"


@dataclass(frozen=True)
class CheckpointToken:
    story: str
    key: str


def compact(value: Any) -> str:
    """Serialize a JSON value compactly without ASCII escaping."""
    return json.dumps(value, separators=(",", ":"), ensure_ascii=False)


def _check_kind(kind: str) -> None:
    if kind not in TOKEN_KINDS:
        raise ValueError(f"unknown token kind {kind!r}")


def _require_nonempty_str(value: Any, name: str) -> str:
    if not isinstance(value, str) or not value:
        raise ValueError(f"{name} must be a non-empty string")
    return value


def _require_uint(value: Any, max_value: int, name: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or not 0 <= value <= max_value:
        raise ValueError(f"{name} must be an integer between 0 and {max_value}")
    return value


def _require_u32(value: Any, name: str) -> int:
    return _require_uint(value, _U32_MAX, name)


def _require_u64(value: Any, name: str) -> int:
    return _require_uint(value, _U64_MAX, name)


def _parse_uint_str(value: Any, max_value: int, kind: str, name: str) -> int:
    if not isinstance(value, str) or not value.isascii() or not value.isdigit():
        raise ValueError(f"malformed {kind} token: invalid {name}")
    parsed = int(value)
    if parsed > max_value:
        raise ValueError(f"malformed {kind} token: {name} out of range")
    return parsed


def _parse_u32_str(value: Any, kind: str, name: str) -> int:
    return _parse_uint_str(value, _U32_MAX, kind, name)


def _parse_u64_str(value: Any, kind: str, name: str) -> int:
    return _parse_uint_str(value, _U64_MAX, kind, name)


def _check_story(story: str, expected_story: str | None, kind: str) -> None:
    if expected_story is not None and story != expected_story:
        raise ValueError(f"{kind} token belongs to another context")


def token(kind: str, values: list[Any]) -> str:
    """Encode a JSON array into an opaque '<kind>.<urlsafe-b64>' token."""
    _check_kind(kind)
    if not isinstance(values, list):
        raise ValueError("token payload must be a list")
    encoded = base64.urlsafe_b64encode(compact(values).encode("utf-8")).decode("ascii").rstrip("=")
    return f"{kind}.{encoded}"


def untoken(kind: str, text: Any) -> list[Any]:
    """Decode and validate an opaque '<kind>.<urlsafe-b64>' token."""
    _check_kind(kind)
    if not isinstance(text, str) or not text.startswith(kind + "."):
        raise ValueError(f"not a {kind} token")
    body = text[len(kind) + 1:]
    if not body or _B64_BODY.fullmatch(body) is None:
        raise ValueError(f"malformed {kind} token")
    try:
        raw = base64.urlsafe_b64decode(body + "=" * (-len(body) % 4))
        parsed = json.loads(raw.decode("utf-8"))
    except ValueError as error:
        raise ValueError(f"malformed {kind} token") from error
    if not isinstance(parsed, list):
        raise ValueError(f"malformed {kind} token")
    return parsed


def encode_ref(chronicle: str, story: str) -> str:
    """Encode an r1 story reference token."""
    return token("r1", [_require_nonempty_str(chronicle, "chronicle"), _require_nonempty_str(story, "story")])


def decode_ref(
    text: Any,
    *,
    expected_chronicle: str | None = None,
    expected_story: str | None = None,
) -> StoryRef:
    """Decode an r1 story reference token, checking both chronicle and story when expected."""
    if (expected_chronicle is None) != (expected_story is None):
        raise ValueError("expected_chronicle and expected_story must both be provided")
    values = untoken("r1", text)
    if len(values) != 2 or not all(isinstance(v, str) and v for v in values):
        raise ValueError("malformed r1 token")
    ref = StoryRef(chronicle=values[0], story=values[1])
    if expected_chronicle is not None and ref.chronicle != expected_chronicle:
        raise ValueError("r1 token belongs to another context")
    _check_story(ref.story, expected_story, "r1")
    return ref


def encode_at(story: str, time: int, client_id: int, index: int) -> str:
    """Encode an a1 event position token."""
    return token(
        "a1",
        [
            _require_nonempty_str(story, "story"),
            str(_require_u64(time, "time")),
            str(_require_u64(client_id, "client_id")),
            str(_require_u32(index, "index")),
        ],
    )


def decode_at(text: Any, *, expected_story: str | None = None) -> EventPosition:
    """Decode an a1 event position token."""
    values = untoken("a1", text)
    if len(values) != 4 or not isinstance(values[0], str) or not values[0]:
        raise ValueError("malformed a1 token")
    pos = EventPosition(
        story=values[0],
        time=_parse_u64_str(values[1], "a1", "time"),
        client_id=_parse_u64_str(values[2], "a1", "client_id"),
        index=_parse_u32_str(values[3], "a1", "index"),
    )
    _check_story(pos.story, expected_story, "a1")
    return pos


def encode_follow(
    story: str,
    time: int,
    has_id: bool = False,
    client_id: int = 0,
    index: int = 0,
) -> str:
    """Encode an f1 follow position token."""
    if not isinstance(has_id, bool):
        raise ValueError("has_id must be a bool")
    return token(
        "f1",
        [
            _require_nonempty_str(story, "story"),
            str(_require_u64(time, "time")),
            has_id,
            str(_require_u64(client_id, "client_id")),
            str(_require_u32(index, "index")),
        ],
    )


def decode_follow(text: Any, *, expected_story: str | None = None) -> FollowPosition:
    """Decode an f1 follow position token."""
    values = untoken("f1", text)
    if len(values) != 5 or not isinstance(values[0], str) or not values[0] or not isinstance(values[2], bool):
        raise ValueError("malformed f1 token")
    pos = FollowPosition(
        story=values[0],
        time=_parse_u64_str(values[1], "f1", "time"),
        has_id=values[2],
        client_id=_parse_u64_str(values[3], "f1", "client_id"),
        index=_parse_u32_str(values[4], "f1", "index"),
    )
    _check_story(pos.story, expected_story, "f1")
    return pos


def encode_cursor(
    story: str,
    time: int,
    has_id: bool = False,
    client_id: int = 0,
    index: int = 0,
    end: int | None = None,
    mode: str = "frontier",
) -> str:
    """Encode a c1 recall cursor token with its recall mode."""
    if not isinstance(has_id, bool):
        raise ValueError("has_id must be a bool")
    if not isinstance(mode, str) or mode not in RECALL_MODES:
        raise ValueError(f"unknown recall mode {mode!r}")
    end_str = None if end is None else str(_require_u64(end, "end"))
    return token(
        "c1",
        [
            _require_nonempty_str(story, "story"),
            str(_require_u64(time, "time")),
            has_id,
            str(_require_u64(client_id, "client_id")),
            str(_require_u32(index, "index")),
            end_str,
            mode,
        ],
    )


def decode_cursor(text: Any, *, expected_story: str | None = None) -> RecallCursor:
    """Decode a c1 recall cursor token."""
    values = untoken("c1", text)
    if len(values) != 7 or not isinstance(values[0], str) or not values[0] or not isinstance(values[2], bool):
        raise ValueError("malformed c1 token")
    mode = values[6]
    if not isinstance(mode, str) or mode not in RECALL_MODES:
        raise ValueError("malformed c1 token: invalid mode")
    end = None if values[5] is None else _parse_u64_str(values[5], "c1", "end")
    cursor = RecallCursor(
        story=values[0],
        time=_parse_u64_str(values[1], "c1", "time"),
        has_id=values[2],
        client_id=_parse_u64_str(values[3], "c1", "client_id"),
        index=_parse_u32_str(values[4], "c1", "index"),
        end=end,
        mode=mode,
    )
    _check_story(cursor.story, expected_story, "c1")
    return cursor


def encode_checkpoint(story: str, key: str) -> str:
    """Encode a k1 checkpoint id token."""
    return token("k1", [_require_nonempty_str(story, "story"), _require_nonempty_str(key, "key")])


def decode_checkpoint(text: Any, *, expected_story: str | None = None) -> CheckpointToken:
    """Decode a k1 checkpoint id token."""
    values = untoken("k1", text)
    if len(values) != 2 or not all(isinstance(v, str) and v for v in values):
        raise ValueError("malformed k1 token")
    cp = CheckpointToken(story=values[0], key=values[1])
    _check_story(cp.story, expected_story, "k1")
    return cp
