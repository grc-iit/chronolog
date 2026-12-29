"""Tests for MCP result shaping, event JSON views, time bounds, and JSON budgets."""
from __future__ import annotations

from dataclasses import dataclass, field
import json

import pytest

from chronomcp import results as results_module
from chronomcp.results import (
    COMPACT_OMITTED,
    DEFAULT_MAX_EVENTS,
    DEFAULT_MAX_JSON_BYTES,
    bound,
    finalize_result,
    fit,
    format_event,
    format_holding_back,
    json_size,
    result,
    time_bound,
)
from chronomcp.tokens import decode_at, decode_cursor, decode_follow, encode_cursor, encode_follow

BIG_TIME = (1 << 54) + 123456789
BIG_CLIENT = (1 << 63) + 42


@dataclass
class FakeDecoded:
    """Stand-in matching the envelope.decode contract."""

    version: int | None = 1
    op: str | None = "op-1"
    kind: str | None = "observation"
    actor: str | None = 'agent-context/v1:["team/planner","self"]'
    content_type: str = "text/plain; charset=utf-8"
    encoding: str = "utf8"
    data: str = "hello"
    attributes: dict[str, str] = field(default_factory=dict)
    links: list[dict] = field(default_factory=list)
    trace_id: str = ""
    span_id: str = ""
    opaque: bool = False


def test_result_starts_with_standard_four_keys():
    out = result("ok", True, has_more=False, next_cursor=None, events=[], extra=1)
    assert list(out)[:4] == ["verdict", "answer_complete", "has_more", "next_cursor"]
    assert out["verdict"] == "ok"
    assert out["answer_complete"] is True
    assert out["has_more"] is False
    assert out["next_cursor"] is None
    assert out["events"] == []
    assert out["extra"] == 1


def test_defaults_match_design():
    assert DEFAULT_MAX_EVENTS == 50
    assert DEFAULT_MAX_JSON_BYTES == 24 * 1024
    assert set(COMPACT_OMITTED) == {"attributes", "trace_id", "span_id", "operation_id", "follow_token"}


def test_bound_accepts_integers_and_rejects_bools_and_out_of_range():
    assert bound(1, 1, 10, "n") == 1
    assert bound(10, 1, 10, "n") == 10
    for bad in (True, False, 0, 11, 1.5, "5", None):
        with pytest.raises(ValueError, match="n must be an integer"):
            bound(bad, 1, 10, "n")


def test_time_bound_accepts_int64_and_rfc3339_and_clamps_pre_epoch():
    assert time_bound(0, "since") == 0
    assert time_bound(2**53, "since") == 2**53
    assert time_bound(-(2**53), "since") == 0
    assert time_bound(str(BIG_TIME), "since") == BIG_TIME
    assert time_bound(str((1 << 63) - 1), "until") == (1 << 63) - 1

    # Pre-epoch signed int64 and RFC 3339 clamp to 0 (eventTime is uint64).
    assert time_bound(-1, "since") == 0
    assert time_bound(str(-(1 << 63)), "since") == 0
    assert time_bound("1969-12-31T23:59:59Z", "since") == 0
    assert time_bound("1969-12-31T23:59:59.5Z", "since") == 0
    assert time_bound("1900-01-01T00:00:00Z", "since") == 0

    assert time_bound("1970-01-01T00:00:00Z", "since") == 0
    assert time_bound("1970-01-01t00:00:01.5z", "since") == 1_500_000_000
    assert time_bound("1970-01-01T00:00:01.123456789Z", "since") == 1_123_456_789
    assert time_bound("1970-01-01T01:00:00+01:00", "since") == 0
    assert time_bound("1970-01-01T00:00:00-00:30", "since") == 1800 * 1_000_000_000


@pytest.mark.parametrize("bad", [
    True,
    False,
    -(1 << 63) - 1,
    1 << 63,
    1.5,
    None,
    "now",
    "2026-01-01",
    "2026-01-01T00:00:00",
    "2026-01-01T00:00:00.1234567890Z",
    "2026-01-01T00:00:00+25:00",
    "2026-01-01T00:00:00+00:60",
    "2026-02-30T00:00:00Z",
    "0001-01-01T00:00:00+01:00",
    "9999-12-31T23:59:59-01:00",
    "1600-01-01T00:00:00Z",
    "2300-01-01T00:00:00Z",
])
def test_time_bound_rejects_invalid_values(bad):
    with pytest.raises(ValueError):
        time_bound(bad, "since")


_TIME_FORMS = "a decimal string of int64 nanoseconds or RFC 3339"


def test_time_bound_accepts_decimal_strings_with_the_int64_mapping():
    """A receipt's time is a decimal string and must parse as the same nanoseconds as the int."""
    assert time_bound("0", "since") == 0
    assert time_bound(str(BIG_TIME), "since") == BIG_TIME
    assert time_bound("-1", "since") == time_bound(-1, "since") == 0
    assert time_bound(str(-(1 << 63)), "since") == 0
    assert time_bound(str((1 << 63) - 1), "until") == (1 << 63) - 1


def test_time_bound_rejects_out_of_range_decimal_strings():
    for bad in (1 << 63, -(1 << 63) - 1):
        with pytest.raises(ValueError, match="must be an integer between"):
            time_bound(str(bad), "until")


def test_time_bound_refuses_an_integer_a_json_double_cannot_hold():
    """A JSON client may have rounded an integer above 2^53, so the bound must be a decimal string."""
    assert time_bound(2**53, "until") == 2**53
    assert time_bound(-(2**53), "since") == 0
    nineteen = 1_797_653_203_030_199_400
    for name, value in (("until", 2**53 + 1), ("since", -(2**53) - 1), ("until", nineteen),
                        ("since", BIG_TIME), ("until", (1 << 63) - 1)):
        with pytest.raises(ValueError) as caught:
            time_bound(value, name)
        message = str(caught.value)
        assert message.startswith(name + " "), message
        assert "decimal string" in message, message
        assert "rounded" in message, message
    assert time_bound(str(nineteen), "until") == nineteen
    assert time_bound(str(2**53 + 1), "since") == 2**53 + 1


def test_time_bound_names_the_field_for_a_digit_string_past_the_int_limit():
    """A digit string Python will not convert still raises the field's int64 range message."""
    huge = "9" * 4301
    for name, text in (("until", huge), ("since", "-" + huge)):
        with pytest.raises(ValueError, match="must be an integer between") as caught:
            time_bound(text, name)
        assert str(caught.value).startswith(name + " ")
        assert "integer string conversion" not in str(caught.value)


@pytest.mark.parametrize("bad", ["now", "abc"])
def test_time_bound_names_the_plain_forms_for_now_and_abc(bad):
    """A bad since string names the forms without the published 'pass as a string' prefix."""
    expected = (
        "since must be a decimal string of int64 nanoseconds or RFC 3339 "
        "with a timezone and at most 9 fractional digits"
    )
    with pytest.raises(ValueError) as caught:
        time_bound(bad, "since")
    assert str(caught.value) == expected


@pytest.mark.parametrize("bad", ["1e9", " 5", "+5", "5_0", "٥", "", " ", "-", "5.0"])
def test_time_bound_rejects_non_decimal_strings(bad):
    with pytest.raises(ValueError, match=_TIME_FORMS):
        time_bound(bad, "since")


@pytest.mark.parametrize("bad", [True, False, 1.5, None])
def test_time_bound_rejects_non_strings_naming_all_three_forms(bad):
    with pytest.raises(ValueError, match=_TIME_FORMS):
        time_bound(bad, "until")


def test_format_event_compact_and_full_views():
    decoded = FakeDecoded(
        op="turn-7",
        kind="action",
        actor='agent-context/v1:["team/planner","self"]',
        content_type="application/json",
        encoding="utf8",
        data='{"ok":true}',
        attributes={"tool": "recall"},
        links=[{
            "type": "caused_by",
            "event_id": {"story": "notes", "time": BIG_TIME - 1, "client_id": BIG_CLIENT, "index": 0},
        }],
        trace_id="0123456789abcdef",
        span_id="fedcba98",
    )

    compact_ev = format_event("notes", BIG_TIME, BIG_CLIENT, 5, decoded, view="compact")
    assert set(compact_ev) == {"id", "at", "content_type", "content", "kind", "actor", "links"}
    assert compact_ev["id"] == {
        "story": "notes",
        "time": str(BIG_TIME),
        "client_id": str(BIG_CLIENT),
        "index": "5",
    }
    assert compact_ev["content"] == {"encoding": "utf8", "data": '{"ok":true}'}
    assert compact_ev["links"] == [
        {
            "type": "caused_by",
            "event_id": {
                "story": "notes",
                "time": str(BIG_TIME - 1),
                "client_id": str(BIG_CLIENT),
                "index": "0",
            },
        }
    ]
    pos = decode_at(compact_ev["at"], expected_story="notes")
    assert (pos.story, pos.time, pos.client_id, pos.index) == ("notes", BIG_TIME, BIG_CLIENT, 5)
    for omitted in COMPACT_OMITTED:
        assert omitted not in compact_ev

    full_ev = format_event("notes", BIG_TIME, BIG_CLIENT, 5, decoded, view="full")
    assert set(full_ev) == set(compact_ev) | set(COMPACT_OMITTED)
    assert full_ev["attributes"] == {"tool": "recall"}
    assert full_ev["trace_id"] == "0123456789abcdef"
    assert full_ev["span_id"] == "fedcba98"
    assert full_ev["operation_id"] == "turn-7"
    fpos = decode_follow(full_ev["follow_token"], expected_story="notes")
    assert (fpos.story, fpos.time, fpos.has_id, fpos.client_id, fpos.index) == (
        "notes",
        BIG_TIME,
        True,
        BIG_CLIENT,
        5,
    )


def test_format_event_shows_the_chronicle_of_a_link_that_has_one():
    event_id = {"story": "notes", "time": "1", "client_id": "2", "index": "3"}
    links = [{"type": "a", "event_id": {"chronicle": "other", **event_id}}, {"type": "b", "event_id": event_id}]
    for view in ("compact", "full"):
        assert format_event("notes", 9, 1, 0, FakeDecoded(links=links), view=view)["links"] == links


def test_format_event_opaque_and_invalid_view():
    opaque = FakeDecoded(
        version=None,
        op=None,
        kind=None,
        actor=None,
        content_type="application/octet-stream",
        encoding="base64",
        data="/wA=",
        attributes={},
        links=[],
        trace_id="",
        span_id="",
        opaque=True,
    )
    ev = format_event("raw", 100, 1, 0, opaque, view="full")
    assert ev["content_type"] == "application/octet-stream"
    assert ev["content"] == {"encoding": "base64", "data": "/wA="}
    assert ev["kind"] is None
    assert ev["operation_id"] is None
    assert "opaque" not in ev

    with pytest.raises(ValueError, match="view must be compact or full"):
        format_event("raw", 100, 1, 0, opaque, view="summary")


def test_fit_prefix_suffix_and_oversize_overrun():
    items = [
        format_event("s", i, 1, i, FakeDecoded(data=f"item-{i}-" + "x" * 40))
        for i in range(5)
    ]
    one_size = json_size(items[0]) + 1

    # Prefix: budget fits exactly 2 items; 1 byte less fits only 1.
    kept, used, overrun = fit(items, budget=one_size * 2, keep_first=True)
    assert kept == items[:2]
    assert used <= one_size * 2
    assert overrun is False

    kept_one, _, overrun_one = fit(items, budget=one_size * 2 - 1, keep_first=True)
    assert kept_one == items[:1]
    assert overrun_one is False

    # UTF-8 multi-byte characters count as UTF-8 bytes, not codepoints.
    utf8_item = {"data": "é" * 50}
    assert json_size(utf8_item) == len('{"data":""}') + 100
    kept_utf8, used_utf8, overrun_utf8 = fit([utf8_item], budget=80, keep_first=True)
    assert kept_utf8 == [utf8_item]
    assert used_utf8 > 80
    assert overrun_utf8 is True

    # Suffix: budget fits exactly 2 items, returned oldest-first.
    kept_suffix, used_suffix, overrun_suffix = fit(items, budget=one_size * 2, keep_first=False)
    assert kept_suffix == items[-2:]
    assert used_suffix <= one_size * 2
    assert overrun_suffix is False

    # Oversize single event admitted when allow_empty=False, flagged as overrun.
    kept_over, used_over, overrun_over = fit(items, budget=10, keep_first=True, allow_empty=False)
    assert kept_over == [items[0]]
    assert used_over > 10
    assert overrun_over is True

    # Suffix oversize admits last event.
    kept_over_end, _, overrun_end = fit(items, budget=10, keep_first=False, allow_empty=False)
    assert kept_over_end == [items[-1]]
    assert overrun_end is True

    # With allow_empty=True, oversize event is not admitted.
    kept_empty, used_empty, overrun_empty = fit(items, budget=10, keep_first=True, allow_empty=True)
    assert kept_empty == []
    assert used_empty == 0
    assert overrun_empty is False

    # Empty input.
    assert fit([], budget=100) == ([], 0, False)


def test_finalize_result_sets_json_bytes_and_json_overrun():
    small_payload = result("1 event", True, events=[{"x": "a"}])
    text = finalize_result(small_payload, max_json_bytes=1024)
    parsed = json.loads(text)
    assert "json_overrun" not in parsed
    assert parsed["json_bytes"] == len(text.encode("utf-8"))
    assert parsed["json_bytes"] <= 1024

    # Single oversize event gets the single-event message and exact wire byte count.
    big_payload = result("1 event", True, events=[{"x": "a" * 2000}])
    over_text = finalize_result(big_payload, max_json_bytes=1024)
    over_parsed = json.loads(over_text)
    assert over_parsed["json_overrun"] == "single event exceeds max_json_bytes"
    assert over_parsed["json_bytes"] == len(over_text.encode("utf-8"))
    assert over_parsed["json_bytes"] > 1024

    # Metadata-only result over budget reports metadata overrun, not single-event overrun.
    meta_only = result("metadata " + "m" * 1100, True, events=[])
    meta_wire = finalize_result(meta_only, max_json_bytes=1024)
    meta_parsed = json.loads(meta_wire)
    assert meta_parsed["json_bytes"] == len(meta_wire.encode("utf-8"))
    assert meta_parsed["json_bytes"] > 1024
    assert meta_parsed["json_overrun"] == "metadata exceeds max_json_bytes"


def test_overrun_message_for_follow_page_event():
    event = {"data": "z" * 2000}
    payload = result("follow", False, pages=[{"session_handle": "h", "events": [event]}])
    text = finalize_result(payload, max_json_bytes=1024)
    parsed = json.loads(text)
    assert parsed["pages"][0]["events"] == [event]
    assert parsed["json_overrun"] == "single event exceeds max_json_bytes"
    assert parsed["json_bytes"] == len(text.encode("utf-8"))
    assert parsed["json_bytes"] > 1024


def test_overrun_message_for_recall_metadata_with_small_event():
    small = {"data": "123456789"}
    assert len(small["data"]) == 9
    payload = result("m" * 2000, True, events=[small])
    meta_only = json.loads(finalize_result(result("m" * 2000, True, events=[]), max_json_bytes=1024))
    assert meta_only["json_bytes"] > 1024
    text = finalize_result(payload, max_json_bytes=1024)
    parsed = json.loads(text)
    assert parsed["events"] == [small]
    assert parsed["json_overrun"] == "metadata exceeds max_json_bytes"
    assert parsed["json_bytes"] == len(text.encode("utf-8"))
    assert parsed["json_bytes"] > 1024


def test_format_holding_back_handles_pybind_enum_strings_and_empty_keeper():
    class PybindHoldingBackReason:
        """Mimics pybind11::enum_<HoldingBackReason>, which does not inherit from enum.Enum."""

        def __init__(self, name: str, value: int):
            self.name = name
            self.value = value

        def __int__(self) -> int:
            return self.value

        def __str__(self) -> str:
            return f"HoldingBackReason.{self.name}"

    expected = [
        ("k0", PybindHoldingBackReason("NONE", 0), "k0", "none"),
        ("ofi+tcp://127.0.0.1:5555", PybindHoldingBackReason("NO_ANSWER", 1), "ofi+tcp://127.0.0.1:5555", "no_answer"),
        ("k2", PybindHoldingBackReason("MODE_OFF", 2), "k2", "mode_off"),
        ("k3", PybindHoldingBackReason("RESTART_GATE", 3), "k3", "restart_gate"),
        ("", PybindHoldingBackReason("NO_ROSTER", 4), None, "no_roster"),
        ("", PybindHoldingBackReason("ARCHIVE_UNREADABLE", 5), None, "archive_unreadable"),
        ("k6", PybindHoldingBackReason("CLAIM", 6), "k6", "claim"),
        ("k7", PybindHoldingBackReason("TRUNCATED", 7), "k7", "truncated"),
        ("k8", PybindHoldingBackReason("???", 99), "k8", "unknown"),
        (None, "archive_unreadable", None, "archive_unreadable"),
    ]
    formatted = format_holding_back([(k, r) for k, r, _, _ in expected])
    assert formatted == [{"keeper": exp_k, "reason": exp_r} for _, _, exp_k, exp_r in expected]


# Budget fitting with continuation fields computed from the kept events. The helpers are looked up on the
# module inside each test so that a missing helper fails only the tests that use it.

STORY = "notes"


def make_events(count: int, data_len: int = 80, start: int = 1) -> list[dict]:
    return [
        format_event(STORY, 1000 + i, 7, i, FakeDecoded(data=f"e{i}-" + "x" * data_len))
        for i in range(start, start + count)
    ]


def recall_finalize(more_after_candidates: bool = False, end: int = 5000):
    """Recall page metadata for exactly the kept events: a trimmed page continues after its last kept event."""

    def finalize(kept: list[dict], trimmed: bool) -> dict:
        complete = not trimmed and not more_after_candidates
        cursor = None
        if not complete and kept:
            last = kept[-1]["id"]
            cursor = encode_cursor(
                STORY, int(last["time"]), True, int(last["client_id"]), int(last["index"]), end, "bounded"
            )
        return result(f"{len(kept)} events", complete, has_more=not complete, next_cursor=cursor)

    return finalize


def latest_finalize(kept: list[dict], trimmed: bool) -> dict:
    return result(f"{len(kept)} latest events", not trimmed, has_more=False, selection_complete=not trimmed)


def wire(text: str) -> dict:
    parsed = json.loads(text)
    assert parsed["json_bytes"] == len(text.encode("utf-8"))
    return parsed


def cursor_index(parsed: dict) -> int:
    return decode_cursor(parsed["next_cursor"], expected_story=STORY).index


def test_fit_result_recall_one_byte_short_continues_after_last_kept_event():
    fit_result = results_module.fit_result
    events = make_events(4)
    full = wire(fit_result(events, None, recall_finalize()))
    assert full["events"] == events
    assert full["answer_complete"] is True and full["has_more"] is False and full["next_cursor"] is None
    size = full["json_bytes"]

    exact = wire(fit_result(events, size, recall_finalize()))
    assert exact["events"] == events
    assert exact["answer_complete"] is True and exact["next_cursor"] is None
    assert "json_overrun" not in exact

    short = wire(fit_result(events, size - 1, recall_finalize()))
    assert short["events"] == events[:3]
    assert short["answer_complete"] is False
    assert short["has_more"] is True
    assert cursor_index(short) == 3
    assert short["json_bytes"] <= size - 1
    assert "json_overrun" not in short


def test_fit_result_latest_one_byte_short_keeps_newest_events():
    fit_result = results_module.fit_result
    events = make_events(4)
    full = wire(fit_result(events, None, latest_finalize, keep="suffix"))
    assert full["events"] == events and full["selection_complete"] is True
    size = full["json_bytes"]

    exact = wire(fit_result(events, size, latest_finalize, keep="suffix"))
    assert exact["events"] == events and exact["selection_complete"] is True

    short = wire(fit_result(events, size - 1, latest_finalize, keep="suffix"))
    assert short["events"] == events[1:]
    assert short["selection_complete"] is False
    assert short["answer_complete"] is False
    assert short["json_bytes"] <= size - 1
    assert "json_overrun" not in short


@pytest.mark.parametrize("keep", ["prefix", "suffix"])
@pytest.mark.parametrize("k", [1, 2, 3, 4])
def test_fit_result_boundary_at_size_and_size_minus_one(keep, k):
    fit_result = results_module.fit_result
    events = make_events(4)
    finalize = recall_finalize() if keep == "prefix" else latest_finalize
    kept_k = events[:k] if keep == "prefix" else events[4 - k:]
    # The size of the result holding exactly k events, with its metadata finalized for those k.
    size_k = wire(fit_result(kept_k, None, lambda kept, _trimmed: finalize(kept, k < 4)))["json_bytes"]

    at = wire(fit_result(events, size_k, finalize, keep=keep))
    assert at["events"] == kept_k
    assert at["json_bytes"] == size_k
    assert "json_overrun" not in at

    below = wire(fit_result(events, size_k - 1, finalize, keep=keep))
    if k == 1:
        # Nothing fits: exactly one event is delivered whole and flagged.
        assert below["events"] == kept_k
        assert below["json_overrun"] == "single event exceeds max_json_bytes"
        assert below["json_bytes"] > size_k - 1
    else:
        expected = events[:k - 1] if keep == "prefix" else events[5 - k:]
        assert below["events"] == expected
        assert below["json_bytes"] <= size_k - 1
        assert "json_overrun" not in below
    if keep == "prefix":
        assert below["answer_complete"] is False
        assert cursor_index(below) == int(below["events"][-1]["id"]["index"])
    else:
        assert below["selection_complete"] is False


def test_fit_result_oversize_event_delivered_whole_with_trimmed_metadata():
    fit_result = results_module.fit_result
    events = make_events(3, data_len=3000)
    calls: list[tuple[int, bool]] = []

    def finalize(kept, trimmed):
        calls.append((len(kept), trimmed))
        return recall_finalize()(kept, trimmed)

    first = wire(fit_result(events, 1024, finalize))
    assert first["events"] == events[:1]
    assert first["json_overrun"] == "single event exceeds max_json_bytes"
    assert first["has_more"] is True and first["answer_complete"] is False
    assert cursor_index(first) == 1
    assert calls[-1] == (1, True)

    last = wire(fit_result(events, 1024, latest_finalize, keep="suffix"))
    assert last["events"] == events[-1:]
    assert last["json_overrun"] == "single event exceeds max_json_bytes"
    assert last["selection_complete"] is False

    # One oversize candidate is the whole answer: not trimmed.
    only = wire(fit_result(events[:1], 1024, recall_finalize()))
    assert only["events"] == events[:1]
    assert only["answer_complete"] is True and only["next_cursor"] is None
    assert only["json_overrun"] == "single event exceeds max_json_bytes"


def test_fit_result_metadata_over_budget():
    fit_result = results_module.fit_result
    events = make_events(2, data_len=5)

    def heavy(kept, trimmed):
        out = recall_finalize()(kept, trimmed)
        out["verdict"] = "m" * 2000
        return out

    with_events = wire(fit_result(events, 1024, heavy))
    assert with_events["events"] == events[:1]
    assert with_events["json_overrun"] == "metadata exceeds max_json_bytes"
    assert cursor_index(with_events) == 1

    empty = wire(fit_result([], 1024, heavy))
    assert empty["events"] == []
    assert empty["json_overrun"] == "metadata exceeds max_json_bytes"

    empty_fits = wire(fit_result([], 1024, recall_finalize()))
    assert empty_fits["events"] == [] and "json_overrun" not in empty_fits
    assert empty_fits["answer_complete"] is True


def test_fit_result_more_after_candidates_and_bad_keep():
    fit_result = results_module.fit_result
    events = make_events(2)
    out = wire(fit_result(events, None, recall_finalize(more_after_candidates=True)))
    assert out["events"] == events and out["has_more"] is True and cursor_index(out) == 2
    with pytest.raises(ValueError, match="keep"):
        fit_result(events, None, latest_finalize, keep="middle")


def follow_case(origins: list[str]):
    """finalize_page/finalize pair for follow: a page's token is its last kept event, else its origin."""

    def finalize_page(i: int, kept: list[dict], trimmed: bool) -> dict:
        if kept:
            last = kept[-1]["id"]
            token = encode_follow(STORY, int(last["time"]), True, int(last["client_id"]), int(last["index"]))
        else:
            token = origins[i]
        return {"session_handle": f"h{i}", "next_follow_token": token, "limited": "BYTES" if trimmed else "NONE"}

    def finalize(pages: list[dict]) -> dict:
        delivered = sum(len(page["events"]) for page in pages)
        return result(f"{delivered} new events", False, idle=delivered == 0)

    return finalize_page, finalize


def follow_index(page: dict) -> int:
    return decode_follow(page["next_follow_token"], expected_story=STORY).index


def test_fit_follow_trimmed_page_keeps_its_own_token():
    fit_follow = results_module.fit_follow
    page_a = make_events(3, start=1)
    page_b = make_events(3, start=11)
    origins = [encode_follow(STORY, 900, True, 7, 0), encode_follow(STORY, 905, True, 7, 10)]
    finalize_page, finalize = follow_case(origins)

    full = wire(fit_follow([page_a, page_b], None, finalize_page, finalize))
    assert [follow_index(p) for p in full["pages"]] == [3, 13]
    size = full["json_bytes"]

    short = wire(fit_follow([page_a, page_b], size - 1, finalize_page, finalize))
    assert short["pages"][0]["events"] == page_a
    assert short["pages"][1]["events"] == page_b[:2]
    assert [follow_index(p) for p in short["pages"]] == [3, 12]
    assert short["pages"][1]["limited"] == "BYTES" and short["pages"][0]["limited"] == "NONE"
    assert short["verdict"] == "5 new events"
    assert short["json_bytes"] <= size - 1
    assert "json_overrun" not in short

    # A budget that holds page A only: page B delivers nothing and keeps its origin token.
    only_a_size = wire(fit_follow([page_a, []], None, finalize_page, finalize))["json_bytes"]
    only_a = wire(fit_follow([page_a, page_b], only_a_size + 60, finalize_page, finalize))
    assert only_a["pages"][0]["events"] == page_a
    assert only_a["pages"][1]["events"] == []
    assert only_a["pages"][1]["next_follow_token"] == origins[1]
    assert only_a["pages"][1]["limited"] == "BYTES"


def test_fit_follow_later_page_uses_room_left_by_skipped_page():
    fit_follow = results_module.fit_follow
    small = make_events(2, data_len=5, start=1)
    big = make_events(1, data_len=600, start=11)
    tiny = make_events(1, data_len=5, start=21)
    origins = [encode_follow(STORY, 900, True, 7, n) for n in (0, 10, 20)]
    finalize_page, finalize = follow_case(origins)
    # The budget holds pages 0 and 2 but not page 1's event; page 2 still gets the room page 1 left.
    # Page 1 is trimmed in the real call, so its "limited" grows from NONE to BYTES.
    budget = wire(fit_follow([small, [], tiny], None, finalize_page, finalize))["json_bytes"]
    budget += len("BYTES") - len("NONE")
    out = wire(fit_follow([small, big, tiny], budget, finalize_page, finalize))
    assert out["pages"][0]["events"] == small
    assert out["pages"][1]["events"] == []
    assert out["pages"][1]["next_follow_token"] == origins[1]
    assert out["pages"][2]["events"] == tiny
    assert follow_index(out["pages"][2]) == 21
    assert out["json_bytes"] <= budget
    assert "json_overrun" not in out


def test_fit_follow_first_delivering_page_may_overrun_with_one_event():
    fit_follow = results_module.fit_follow
    big = make_events(2, data_len=3000, start=1)
    small = make_events(2, data_len=5, start=11)
    origins = [encode_follow(STORY, 900, True, 7, n) for n in (0, 10, 20)]
    finalize_page, finalize = follow_case(origins)

    out = wire(fit_follow([[], big, small], 1024, finalize_page, finalize))
    assert out["pages"][0]["events"] == []
    assert out["pages"][1]["events"] == big[:1]
    assert follow_index(out["pages"][1]) == 1
    assert out["pages"][2]["events"] == []
    assert out["json_overrun"] == "single event exceeds max_json_bytes"


def test_finalize_result_refuses_to_trim_multiple_events():
    events = make_events(4)
    payload = result("4 events", True, events=events)
    with pytest.raises(ValueError, match="fit_result"):
        finalize_result(payload, max_json_bytes=1024)
    # Within budget it serializes unchanged.
    fits = wire(finalize_result(payload, max_json_bytes=1 << 20))
    assert fits["events"] == events
