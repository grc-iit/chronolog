"""Tests for opaque MCP tokens (r1, a1, c1, f1, k1) and compact JSON encoding."""
from __future__ import annotations

import base64
import json

import pytest

from chronomcp.tokens import (
    CheckpointToken,
    EventPosition,
    FollowPosition,
    RecallCursor,
    RECALL_MODES,
    StoryRef,
    TOKEN_KINDS,
    compact,
    decode_at,
    decode_checkpoint,
    decode_cursor,
    decode_follow,
    decode_ref,
    encode_at,
    encode_checkpoint,
    encode_cursor,
    encode_follow,
    encode_ref,
    token,
    untoken,
)

BIG_U64 = (1 << 63) + 123456789
BIG_TIME = (1 << 54) + 987654321


def test_compact_encoding_strips_spaces_and_keeps_utf8():
    assert compact({"a": 1, "b": "héllo"}) == '{"a":1,"b":"héllo"}'


def test_generic_token_and_untoken_round_trip():
    for kind in sorted(TOKEN_KINDS):
        encoded = token(kind, ["story-1", "42"])
        assert encoded.startswith(kind + ".")
        assert "=" not in encoded
        assert untoken(kind, encoded) == ["story-1", "42"]


def test_generic_token_rejects_unknown_kind():
    with pytest.raises(ValueError, match="unknown token kind"):
        token("z1", ["a"])
    with pytest.raises(ValueError, match="unknown token kind"):
        untoken("z1", "z1.W10")


@pytest.mark.parametrize("bad", [
    None,
    123,
    "",
    "a1",
    "a1.",
    "r1.W10",
    "a1.!!!",
    "a1.W10=",
    "a1." + base64.urlsafe_b64encode(b'{"not":"a list"}').decode().rstrip("="),
    "a1." + base64.urlsafe_b64encode(b"not-json").decode().rstrip("="),
])
def test_untoken_rejects_malformed_and_wrong_kind(bad):
    with pytest.raises(ValueError):
        untoken("a1", bad)


def test_ref_token_round_trip_and_story_check():
    tok = encode_ref("chron-1", "notes")
    assert tok.startswith("r1.")
    ref = decode_ref(tok)
    assert ref == StoryRef(chronicle="chron-1", story="notes")
    assert decode_ref(tok, expected_chronicle="chron-1", expected_story="notes") == ref

    # Wrong story or wrong chronicle must both be refused.
    with pytest.raises(ValueError, match="another context"):
        decode_ref(tok, expected_chronicle="chron-1", expected_story="other")
    with pytest.raises(ValueError, match="another context"):
        decode_ref(tok, expected_chronicle="archive", expected_story="notes")
    # Passing only half of the expected context is refused.
    with pytest.raises(ValueError):
        decode_ref(tok, expected_story="notes")
    with pytest.raises(ValueError):
        decode_ref(tok, expected_chronicle="chron-1")
    with pytest.raises(ValueError, match="not a a1 token"):
        decode_at(tok)


def test_at_token_round_trip_large_ints_and_story_check():
    tok = encode_at("notes", BIG_TIME, BIG_U64, 7)
    assert tok.startswith("a1.")
    raw = untoken("a1", tok)
    assert raw == ["notes", str(BIG_TIME), str(BIG_U64), "7"]

    pos = decode_at(tok, expected_story="notes")
    assert pos == EventPosition(story="notes", time=BIG_TIME, client_id=BIG_U64, index=7)

    with pytest.raises(ValueError, match="another context"):
        decode_at(tok, expected_story="other")
    with pytest.raises(ValueError, match="not a f1 token"):
        decode_follow(tok)


def test_follow_token_round_trip_with_and_without_id():
    tok_time = encode_follow("feed", BIG_TIME)
    assert tok_time.startswith("f1.")
    assert decode_follow(tok_time, expected_story="feed") == FollowPosition(
        story="feed", time=BIG_TIME, has_id=False, client_id=0, index=0
    )

    tok_after = encode_follow("feed", BIG_TIME, has_id=True, client_id=BIG_U64, index=42)
    raw = untoken("f1", tok_after)
    assert raw == ["feed", str(BIG_TIME), True, str(BIG_U64), "42"]
    assert decode_follow(tok_after, expected_story="feed") == FollowPosition(
        story="feed", time=BIG_TIME, has_id=True, client_id=BIG_U64, index=42
    )

    with pytest.raises(ValueError, match="another context"):
        decode_follow(tok_after, expected_story="other")
    with pytest.raises(ValueError, match="not a c1 token"):
        decode_cursor(tok_after)


def test_cursor_token_round_trip_with_and_without_end():
    assert RECALL_MODES == frozenset({"frontier", "now", "bounded", "replay"})
    tok_frontier = encode_cursor(
        "notes", BIG_TIME, has_id=True, client_id=BIG_U64, index=3, end=BIG_TIME + 1000, mode="frontier"
    )
    tok_now = encode_cursor(
        "notes", BIG_TIME, has_id=True, client_id=BIG_U64, index=3, end=BIG_TIME + 1000, mode="now"
    )
    tok_bounded = encode_cursor(
        "notes", BIG_TIME, has_id=True, client_id=BIG_U64, index=3, end=BIG_TIME + 1000, mode="bounded"
    )
    assert tok_frontier.startswith("c1.")
    assert len({tok_frontier, tok_now, tok_bounded}) == 3

    raw = untoken("c1", tok_now)
    assert raw == ["notes", str(BIG_TIME), True, str(BIG_U64), "3", str(BIG_TIME + 1000), "now"]
    assert decode_cursor(tok_now, expected_story="notes") == RecallCursor(
        story="notes", time=BIG_TIME, has_id=True, client_id=BIG_U64, index=3, end=BIG_TIME + 1000, mode="now"
    )
    assert decode_cursor(tok_frontier, expected_story="notes").mode == "frontier"
    assert decode_cursor(tok_bounded, expected_story="notes").mode == "bounded"

    tok_open = encode_cursor("notes", 0, has_id=False, client_id=0, index=0, end=None, mode="frontier")
    assert decode_cursor(tok_open, expected_story="notes") == RecallCursor(
        story="notes", time=0, has_id=False, client_id=0, index=0, end=None, mode="frontier"
    )

    # Missing or unknown mode must be refused.
    with pytest.raises(ValueError):
        encode_cursor("notes", 0, mode="invalid")
    missing_mode = token("c1", ["notes", "0", False, "0", "0", None])
    with pytest.raises(ValueError):
        decode_cursor(missing_mode)
    unknown_mode = token("c1", ["notes", "0", False, "0", "0", None, "bogus"])
    with pytest.raises(ValueError):
        decode_cursor(unknown_mode)

    with pytest.raises(ValueError, match="another context"):
        decode_cursor(tok_bounded, expected_story="other")
    with pytest.raises(ValueError, match="not a k1 token"):
        decode_checkpoint(tok_bounded)


def test_checkpoint_token_round_trip_and_story_check():
    tok = encode_checkpoint("notes", "cp-001")
    assert tok.startswith("k1.")
    assert decode_checkpoint(tok, expected_story="notes") == CheckpointToken(story="notes", key="cp-001")

    with pytest.raises(ValueError, match="another context"):
        decode_checkpoint(tok, expected_story="other")
    with pytest.raises(ValueError, match="not a r1 token"):
        decode_ref(tok)


def test_all_token_kinds_reject_cross_kind_decoding():
    tokens_by_kind = {
        "r1": encode_ref("c", "s"),
        "a1": encode_at("s", 1, 2, 3),
        "c1": encode_cursor("s", 1, False, 0, 0, 10),
        "f1": encode_follow("s", 1, True, 2, 3),
        "k1": encode_checkpoint("s", "k"),
    }
    decoders = {
        "r1": decode_ref,
        "a1": decode_at,
        "c1": decode_cursor,
        "f1": decode_follow,
        "k1": decode_checkpoint,
    }
    for kind, tok in tokens_by_kind.items():
        for other_kind, decoder in decoders.items():
            if kind == other_kind:
                decoder(tok)
            else:
                with pytest.raises(ValueError):
                    decoder(tok)


def test_tampered_payload_shapes_are_refused():
    # Wrong arity or bad field types inside a valid base64 JSON array.
    bad_a1 = token("a1", ["notes", "not-an-int", "1", "2"])
    with pytest.raises(ValueError):
        decode_at(bad_a1)

    bad_a1_neg = token("a1", ["notes", "-1", "1", "2"])
    with pytest.raises(ValueError):
        decode_at(bad_a1_neg)

    bad_f1_bool = token("f1", ["notes", "1", "yes", "0", "0"])
    with pytest.raises(ValueError):
        decode_follow(bad_f1_bool)

    bad_c1_arity = token("c1", ["notes", "1"])
    with pytest.raises(ValueError):
        decode_cursor(bad_c1_arity)

    bad_r1_empty = token("r1", ["", "notes"])
    with pytest.raises(ValueError):
        decode_ref(bad_r1_empty)

    bad_k1_empty = token("k1", ["notes", ""])
    with pytest.raises(ValueError):
        decode_checkpoint(bad_k1_empty)

    # Non-JSON UTF-8 bytes
    raw_bad = "r1." + base64.urlsafe_b64encode(json.dumps({"x": 1}).encode()).decode().rstrip("=")
    with pytest.raises(ValueError):
        decode_ref(raw_bad)


def test_encoders_reject_invalid_arguments():
    with pytest.raises(ValueError):
        encode_ref("", "notes")
    with pytest.raises(ValueError):
        encode_ref("chron", "")
    with pytest.raises(ValueError):
        encode_at("notes", True, 0, 0)
    with pytest.raises(ValueError):
        encode_at("notes", -1, 0, 0)
    with pytest.raises(ValueError):
        encode_at("notes", 1 << 64, 0, 0)
    with pytest.raises(ValueError):
        encode_follow("notes", 1, has_id="yes")  # type: ignore[arg-type]
    with pytest.raises(ValueError):
        encode_cursor("notes", 1, end=-5)
    with pytest.raises(ValueError):
        encode_checkpoint("", "cp-1")
    with pytest.raises(ValueError):
        encode_checkpoint("notes", "")


def test_index_is_bounded_to_uint32_in_all_codecs():
    max_u32 = (1 << 32) - 1
    over_u32 = 1 << 32

    # Maximum uint32 succeeds.
    assert decode_at(encode_at("s", BIG_TIME, BIG_U64, max_u32)).index == max_u32
    assert decode_follow(encode_follow("s", BIG_TIME, True, BIG_U64, max_u32)).index == max_u32
    assert decode_cursor(encode_cursor("s", BIG_TIME, True, BIG_U64, max_u32, mode="frontier")).index == max_u32

    # Encoders refuse index >= 2^32.
    with pytest.raises(ValueError):
        encode_at("s", 1, 1, over_u32)
    with pytest.raises(ValueError):
        encode_follow("s", 1, True, 1, over_u32)
    with pytest.raises(ValueError):
        encode_cursor("s", 1, True, 1, over_u32, mode="frontier")

    # Decoders refuse forged tokens with index >= 2^32.
    with pytest.raises(ValueError):
        decode_at(token("a1", ["s", "1", "1", str(over_u32)]))
    with pytest.raises(ValueError):
        decode_follow(token("f1", ["s", "1", True, "1", str(over_u32)]))
    with pytest.raises(ValueError):
        decode_cursor(token("c1", ["s", "1", True, "1", str(over_u32), None, "frontier"]))
