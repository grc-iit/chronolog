"""MCP result shaping, event JSON formatting, writer-time bounds, and JSON budgets."""
from __future__ import annotations

from collections.abc import Callable, Iterable, Sequence
from datetime import datetime, timezone
import re
from typing import Any

from .tokens import compact, encode_at, encode_follow

DEFAULT_MAX_EVENTS = 50
DEFAULT_MAX_JSON_BYTES = 24 << 10
MIN_JSON_BYTES = 1024
MAX_JSON_BYTES = 1 << 20
COMPACT_OMITTED = ("attributes", "trace_id", "span_id", "operation_id", "follow_token")

_RFC3339 = re.compile(
    r"(\d{4}-\d{2}-\d{2})[Tt](\d{2}:\d{2}:\d{2})(?:\.(\d{1,9}))?([Zz]|[+-]\d{2}:\d{2})"
)
_DECIMAL_NS = re.compile(r"-?[0-9]+")
TIME_BOUND_FORMS = "a decimal string of int64 nanoseconds or RFC 3339"
# Largest integer a JSON double holds exactly. A larger JSON integer may already have been rounded.
_JSON_INT_MAX = 2**53
_EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)
_I64_MIN = -(1 << 63)
_I64_MAX = (1 << 63) - 1
_HOLDING_BACK_BY_VALUE: dict[int, str] = {
    0: "none",
    1: "no_answer",
    2: "mode_off",
    3: "restart_gate",
    4: "no_roster",
    5: "archive_unreadable",
    6: "claim",
    7: "truncated",
}
_HOLDING_BACK_NAMES = frozenset(_HOLDING_BACK_BY_VALUE.values())


def bound(value: Any, low: int, high: int, name: str) -> int:
    """Validate that value is an int (not bool) in [low, high]."""
    if isinstance(value, bool) or not isinstance(value, int) or not low <= value <= high:
        raise ValueError(f"{name} must be an integer between {low} and {high}")
    return value


def time_bound(value: Any, name: str) -> int:
    """Parse a writer-time bound into uint64 nanoseconds.

    Accepts a decimal string of int64 nanoseconds (an optional ASCII '-' and digits, the form
    receipts return as ``time``), RFC 3339, or a JSON integer whose magnitude is at most 2^53.
    A larger integer is refused: a JSON client may have rounded it. Valid pre-epoch timestamps
    clamp to 0 because ChronoLog 3.x eventTime is unsigned.
    """
    if isinstance(value, int) and not isinstance(value, bool):
        if abs(value) > _JSON_INT_MAX:
            raise ValueError(
                f"{name} is an integer a JSON client may have rounded; pass the time as a decimal string"
            )
        ns = value
    elif isinstance(value, str) and _DECIMAL_NS.fullmatch(value):
        digits = value[1:] if value.startswith("-") else value
        # int() refuses a string past its digit limit without naming the field.
        ns = int(value) if len(digits) <= 20 else _I64_MAX + 1
    elif isinstance(value, str):
        match = _RFC3339.fullmatch(value)
        if match is None:
            raise ValueError(
                f"{name} must be {TIME_BOUND_FORMS} with a timezone and at most 9 fractional digits"
            )
        date, clock, fraction, offset = match.groups()
        if offset.lower() != "z" and (int(offset[1:3]) > 23 or int(offset[4:]) > 59):
            raise ValueError(f"{name} has an invalid timezone offset")
        try:
            instant = datetime.fromisoformat(f"{date}T{clock}{'+00:00' if offset.lower() == 'z' else offset}")
            delta = instant.astimezone(timezone.utc) - _EPOCH
        except (ValueError, OverflowError) as error:
            raise ValueError(f"{name} must be {TIME_BOUND_FORMS} within int64 range") from error
        ns = (delta.days * 86400 + delta.seconds) * 1_000_000_000 + int((fraction or "").ljust(9, "0"))
    else:
        raise ValueError(f"{name} must be {TIME_BOUND_FORMS}")
    bound(ns, _I64_MIN, _I64_MAX, name)
    return max(0, ns)


def result(
    verdict: str,
    answer_complete: bool,
    has_more: bool = False,
    next_cursor: str | None = None,
    **rest: Any,
) -> dict[str, Any]:
    """Build a standard MCP tool result dict starting with the four required header fields."""
    return {
        "verdict": verdict,
        "answer_complete": answer_complete,
        "has_more": has_more,
        "next_cursor": next_cursor,
        **rest,
    }


def json_size(value: Any) -> int:
    """Return the UTF-8 byte length of compact JSON for value."""
    return len(compact(value).encode("utf-8"))


def event_id_json(story: str, time: int, client_id: int, index: int) -> dict[str, str]:
    """Format an event identity with numeric fields as decimal strings."""
    return {
        "story": str(story),
        "time": str(time),
        "client_id": str(client_id),
        "index": str(index),
    }


def _link_json(link: dict[str, Any]) -> dict[str, Any]:
    """Format a link. Its event_id has a chronicle unless a record of 3.10.0 stored it without one."""
    eid = link["event_id"]
    chronicle = {"chronicle": eid["chronicle"]} if "chronicle" in eid else {}
    return {
        "type": link["type"],
        "event_id": {**chronicle, **event_id_json(eid["story"], eid["time"], eid["client_id"], eid["index"])},
    }


def format_event(
    story: str,
    time: int,
    client_id: int,
    index: int,
    decoded: Any,
    view: str = "compact",
    *,
    token_story: str | None = None,
) -> dict[str, Any]:
    """Format a decoded event as compact or full event JSON.

    `decoded` is duck-typed to `envelope.decode` output:
    version, op, kind, actor, content_type, encoding, data, attributes,
    links, trace_id, span_id, opaque.
    """
    if view not in ("compact", "full"):
        raise ValueError("view must be compact or full")
    bound = story if token_story is None else token_story
    out: dict[str, Any] = {
        "id": event_id_json(story, time, client_id, index),
        "at": encode_at(bound, time, client_id, index),
        "content_type": decoded.content_type,
        "content": {"encoding": decoded.encoding, "data": decoded.data},
        "kind": decoded.kind,
        "actor": decoded.actor,
        "links": [_link_json(link) for link in decoded.links],
    }
    if view == "full":
        out.update({
            "attributes": decoded.attributes,
            "trace_id": decoded.trace_id,
            "span_id": decoded.span_id,
            "operation_id": decoded.op,
            "follow_token": encode_follow(bound, time, has_id=True, client_id=client_id, index=index),
        })
    return out


def fit(
    items: Sequence[dict[str, Any]],
    budget: int,
    keep_first: bool = True,
    allow_empty: bool = False,
) -> tuple[list[dict[str, Any]], int, bool]:
    """Keep the longest prefix (or suffix when keep_first is False) of items within budget bytes.

    Unless allow_empty is True, a single oversize item is still admitted and flagged as overrun.
    Returns (kept_items_in_original_order, used_bytes, overrun).
    """
    total = 0
    count = 0
    for item in items if keep_first else reversed(items):
        size = json_size(item) + 1
        if (count or allow_empty) and total + size > budget:
            break
        total += size
        count += 1
    if count == 0:
        return [], 0, False
    kept = list(items[:count]) if keep_first else list(items[len(items) - count:])
    overrun = total > budget
    return kept, total, overrun


def _measure_with_json_bytes(out: dict[str, Any]) -> int:
    """Compute the exact UTF-8 byte length of compact(out) including its json_bytes field."""
    out["json_bytes"] = 0
    size = json_size(out)
    while True:
        out["json_bytes"] = size
        actual = json_size(out)
        if actual == size:
            return actual
        size = actual


def _isolated_result(payload: dict[str, Any]) -> dict[str, Any]:
    """Shallow-copy a result and its event lists so trimming does not mutate the caller."""
    out = dict(payload)
    events = out.get("events")
    if isinstance(events, list):
        out["events"] = list(events)
    pages = out.get("pages")
    if isinstance(pages, list):
        copied_pages: list[Any] = []
        for page in pages:
            if isinstance(page, dict) and isinstance(page.get("events"), list):
                page = dict(page)
                page["events"] = list(page["events"])
            copied_pages.append(page)
        out["pages"] = copied_pages
    return out


def _event_count(out: dict[str, Any]) -> int:
    """Count events on the result and on each follow page."""
    count = 0
    events = out.get("events")
    if isinstance(events, list):
        count += len(events)
    pages = out.get("pages")
    if isinstance(pages, list):
        for page in pages:
            if isinstance(page, dict) and isinstance(page.get("events"), list):
                count += len(page["events"])
    return count


def _without_events(out: dict[str, Any]) -> dict[str, Any]:
    """Copy out with every event list emptied and budget fields removed."""
    meta = _isolated_result(out)
    meta.pop("json_bytes", None)
    meta.pop("json_overrun", None)
    if isinstance(meta.get("events"), list):
        meta["events"] = []
    pages = meta.get("pages")
    if isinstance(pages, list):
        for page in pages:
            if isinstance(page, dict) and isinstance(page.get("events"), list):
                page["events"] = []
    return meta


def _wire_size(body_size: int) -> int:
    """Exact wire size of a result whose compact JSON with json_bytes set to 0 is body_size bytes."""
    digits = 1
    while True:
        total = body_size - 1 + digits
        if len(str(total)) == digits:
            return total
        digits = len(str(total))


def _clean(meta: dict[str, Any]) -> dict[str, Any]:
    out = dict(meta)
    out.pop("json_bytes", None)
    out.pop("json_overrun", None)
    return out


def finalize_result(payload: dict[str, Any], max_json_bytes: int | None = None, *, one_time: bool = False) -> str:
    """Serialize payload with an exact json_bytes, flagging a result that exceeds max_json_bytes.

    This does not trim events: trimming after the caller computed cursor, has_more, completion or
    follow tokens would leave them pointing past events the caller never receives. Use fit_result
    or fit_follow to choose the events. A result over budget with one event (top level or under
    pages[i].events) or none is flagged json_overrun; with two or more events it raises ValueError.

    one_time is for a result whose cut keeps the events of one time together: it may also exceed the
    budget with several top-level events, but only when all of them have the same time.
    """
    out = _clean(_isolated_result(payload))
    size = _measure_with_json_bytes(out)
    if max_json_bytes is None or size <= max_json_bytes:
        return compact(out)
    count = _event_count(out)
    group = one_time and count >= 2 and len({event["id"]["time"] for event in out.get("events", [])}) == 1
    if count >= 2 and not group:
        raise ValueError(f"{count} events exceed max_json_bytes; select them with fit_result or fit_follow")
    if count == 0 or _measure_with_json_bytes(_without_events(out)) > max_json_bytes:
        out["json_overrun"] = "metadata exceeds max_json_bytes"
    elif group:
        out["json_overrun"] = "events of one time exceed max_json_bytes"
    else:
        out["json_overrun"] = "single event exceeds max_json_bytes"
    _measure_with_json_bytes(out)
    return compact(out)


def _list_bytes(events: Sequence[dict[str, Any]]) -> list[int]:
    """Bytes a JSON list of the first k events adds over an empty list, for k = 0..len(events)."""
    out = [0]
    for event in events:
        out.append(out[-1] + json_size(event) + (1 if len(out) > 1 else 0))
    return out


def fit_result(
    events: Sequence[dict[str, Any]],
    max_json_bytes: int | None,
    finalize: Callable[[list[dict[str, Any]], bool], dict[str, Any]],
    keep: str = "prefix",
) -> str:
    """Serialize the largest run of events whose finished result fits max_json_bytes.

    keep="prefix" keeps the first events (recall pages), keep="suffix" the last (latest).
    finalize(kept, trimmed) returns the result metadata for exactly the kept events; trimmed is
    True when fewer than all candidates are kept, so a recall page then continues after its last
    kept event and a latest result is not selection_complete. The result's "events" field is set
    to the kept events. The size counted is the whole wire, json_bytes included. When no event
    fits, exactly one (the first for prefix, the last for suffix) is delivered whole and flagged
    json_overrun; metadata that alone exceeds the budget is flagged as metadata.
    """
    if keep not in ("prefix", "suffix"):
        raise ValueError("keep must be prefix or suffix")
    candidates = list(events)
    n = len(candidates)

    def build(k: int) -> dict[str, Any]:
        kept = candidates[:k] if keep == "prefix" else candidates[n - k:]
        out = _clean(finalize(list(kept), k < n))
        out["events"] = list(kept)
        return out

    if max_json_bytes is None:
        return finalize_result(build(n))
    added = _list_bytes(candidates if keep == "prefix" else candidates[::-1])
    k = n
    while k > 0 and added[k] > max_json_bytes:
        k -= 1
    for k in range(k, 0, -1):
        meta = build(k)
        meta["events"] = []
        meta["json_bytes"] = 0
        if _wire_size(json_size(meta) + added[k]) <= max_json_bytes:
            return finalize_result(build(k), max_json_bytes)
    # Nothing fits: one event goes whole and finalize_result flags the cause.
    return finalize_result(build(min(n, 1)), max_json_bytes)


def fit_groups(
    events: Sequence[dict[str, Any]],
    max_json_bytes: int,
    finalize: Callable[[int], dict[str, Any]],
) -> str:
    """Serialize the newest whole time groups that fit max_json_bytes.

    events are the candidates, in any order. finalize(k) returns the whole result, events included,
    for the newest k, where k always ends a time group. When not even the newest group fits, it is
    delivered whole and flagged json_overrun.
    """
    if not events:
        return finalize_result(finalize(0), max_json_bytes)
    newest = sorted(events, key=lambda event: int(event["id"]["time"]), reverse=True)
    added = _list_bytes(newest)
    borders = [k for k in range(1, len(newest) + 1)
               if k == len(newest) or newest[k]["id"]["time"] != newest[k - 1]["id"]["time"]]
    for k in reversed(borders):
        # The events alone are a lower bound, so most borders need no result built.
        if added[k] > max_json_bytes:
            continue
        meta = finalize(k)
        meta["events"] = []
        meta["json_bytes"] = 0
        if _wire_size(json_size(meta) + added[k]) <= max_json_bytes:
            return finalize_result(finalize(k), max_json_bytes)
    return finalize_result(finalize(borders[0]), max_json_bytes, one_time=True)


def fit_follow(
    pages: Sequence[Sequence[dict[str, Any]]],
    max_json_bytes: int | None,
    finalize_page: Callable[[int, list[dict[str, Any]], bool], dict[str, Any]],
    finalize: Callable[[list[dict[str, Any]]], dict[str, Any]],
) -> str:
    """Serialize a follow result whose subscription pages share one max_json_bytes budget.

    pages holds each subscription's candidate events in subscription order. finalize_page(i,
    kept, trimmed) returns page i's metadata (its next_follow_token from its last kept event, or
    its original position when it keeps none); the page's "events" field is set to the kept
    events. finalize(page_dicts) returns the top-level metadata; its "pages" field is set to the
    page dicts. As in the sprint's context_follow, pages take their longest fitting prefix in
    order, each from what earlier pages left, and a page that cannot fit its next event keeps
    fewer while later pages still use the room left. The first page that would deliver an event
    may exceed the budget with that one event when nothing else was delivered; it is flagged
    json_overrun and later pages deliver nothing. The whole wire, json_bytes included, is counted.
    """
    candidates = [list(page) for page in pages]
    counts = [len(page) for page in candidates]

    def build(chosen: list[int]) -> dict[str, Any]:
        page_dicts = []
        for i, (page, k) in enumerate(zip(candidates, chosen)):
            page_meta = _clean(finalize_page(i, page[:k], k < len(page)))
            page_meta["events"] = page[:k]
            page_dicts.append(page_meta)
        out = _clean(finalize(page_dicts))
        out["pages"] = page_dicts
        return out

    if max_json_bytes is None:
        return finalize_result(build(counts))
    added = [_list_bytes(page) for page in candidates]

    def fits(chosen: list[int]) -> bool:
        meta = _without_events(build(chosen))
        meta["json_bytes"] = 0
        events_bytes = sum(page_added[k] for page_added, k in zip(added, chosen))
        return _wire_size(json_size(meta) + events_bytes) <= max_json_bytes

    chosen = [0] * len(candidates)
    for i, page in enumerate(candidates):
        if not page:
            continue
        taken = sum(page_added[k] for page_added, k in zip(added, chosen))
        top = len(page)
        while top > 0 and taken + added[i][top] > max_json_bytes:
            top -= 1
        for k in range(top, 0, -1):
            chosen[i] = k
            if fits(chosen):
                break
        else:
            chosen[i] = 0
        if chosen[i] == 0 and not any(chosen):
            # Nothing delivered yet: this page's first event goes whole and is flagged.
            chosen[i] = 1
            break
    return finalize_result(build(chosen), max_json_bytes)


def _holding_back_reason_name(reason: Any) -> str:
    if isinstance(reason, str):
        return reason.lower()
    name = getattr(reason, "name", None)
    if isinstance(name, str):
        lowered = name.lower()
        if lowered in _HOLDING_BACK_NAMES:
            return lowered
    value = getattr(reason, "value", None)
    if isinstance(value, int) and not isinstance(value, bool):
        return _HOLDING_BACK_BY_VALUE.get(value, "unknown")
    if isinstance(reason, int) and not isinstance(reason, bool):
        return _HOLDING_BACK_BY_VALUE.get(reason, "unknown")
    return "unknown"


def format_holding_back(items: Iterable[tuple[str | None, Any]]) -> list[dict[str, str | None]]:
    """Format (keeper, reason) pairs: empty keeper becomes None, reason matches HoldingBack.h."""
    return [
        {"keeper": keeper or None, "reason": _holding_back_reason_name(reason)}
        for keeper, reason in items
    ]
