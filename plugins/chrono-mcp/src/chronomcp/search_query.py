"""Validate context_search arguments and build replay predicates."""
from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from .backend import EventKey, Link
from .envelope import (MAX_ACTOR_BYTES, MAX_KEY_BYTES, MAX_KIND_BYTES, MAX_LINK_TYPE_BYTES, MAX_NAME_BYTES,
                       RESERVED_PREFIX, EnvelopeError, attribute_text, event_key)
from .results import MAX_JSON_BYTES, MIN_JSON_BYTES, bound, time_bound

_MAX_FILTER_VALUES = 256
_MAX_CONDITION_TEXT_BYTES = 65536
_MAX_RESULTS = 1000


@dataclass(frozen=True)
class SearchQuery:
    chronicle: str
    stories: tuple[str, ...] | None
    kinds: tuple[str, ...] | None
    actors: tuple[str, ...] | None
    attributes: tuple[tuple[str, str], ...] | None
    link_to: tuple[Link, ...] | None
    event_ids: tuple[EventKey, ...] | None
    since: int | None
    until: int | None
    max_results: int
    max_json_bytes: int | None
    view: str

    def predicate_for(self, story: str) -> dict | None:
        """Build a replay predicate, or return None if no requested ID is in this story."""
        predicate = {}
        if self.event_ids is not None:
            ids = [(key.time, key.client_id, key.index) for key in self.event_ids if key.story == story]
            if not ids:
                return None
            predicate["event_ids"] = ids
        if self.kinds is not None:
            predicate["kinds"] = list(self.kinds)
        if self.actors is not None:
            predicate["actors"] = list(self.actors)
        if self.attributes is not None:
            predicate["attributes"] = dict(self.attributes)
        if self.link_to is not None:
            predicate["link_to"] = list(self.link_to)
        return predicate


def _text_size(value: object, name: str) -> int:
    if not isinstance(value, str):
        raise ValueError(f"{name} must be a string")
    try:
        return len(value.encode("utf-8"))
    except UnicodeEncodeError as error:
        raise ValueError(f"{name} must be valid UTF-8") from error


def _check_text(value: Any, name: str, limit: int | None = None, *, reserved: bool = False) -> None:
    size = _text_size(value, name)
    if limit is not None and not 1 <= size <= limit:
        raise ValueError(f"{name} must be 1 to {limit} bytes in UTF-8")
    if size == 0:
        raise ValueError(f"{name} must be a non-empty string")
    if reserved and value.startswith(RESERVED_PREFIX):
        raise ValueError(f"{name} uses the reserved {RESERVED_PREFIX} prefix")


def _check_list(value: object, name: str, limit: int | None = _MAX_FILTER_VALUES) -> None:
    if not isinstance(value, list) or not value or (limit is not None and len(value) > limit):
        if limit is None:
            raise ValueError(f"{name} must be a non-empty list")
        raise ValueError(f"{name} must be a list with 1 to {limit} entries")


def _string_list(
    value: Any, name: str, limit: int | None = None, *, reserved: bool = False,
    entries: int | None = _MAX_FILTER_VALUES
) -> tuple[str, ...] | None:
    if value is None:
        return None
    _check_list(value, name, entries)
    for item in value:
        _check_text(item, name, limit, reserved=reserved)
    return tuple(value)


def _stories(value: Any) -> tuple[str, ...] | None:
    if value is None:
        return None
    _check_list(value, "stories", None)
    for item in value:
        _check_text(item, "stories")
    return tuple(dict.fromkeys(value))


def short_repr(key: str) -> str:
    """A name as a message shows it when it may be long: at most 64 characters of it."""
    if len(key) <= 64:
        return repr(key)
    return f"{key[:64]!r}..."


def _attributes(value: Any) -> tuple[tuple[str, str], ...] | None:
    if value is None:
        return None
    if not isinstance(value, dict) or not 1 <= len(value) <= _MAX_FILTER_VALUES:
        raise ValueError(f"attributes must be an object with 1 to {_MAX_FILTER_VALUES} entries")
    attributes = []
    for key, item in value.items():
        _check_text(key, "attributes key", MAX_KEY_BYTES)
        try:
            text = attribute_text(item)
        except EnvelopeError as error:
            detail = str(error).removeprefix("attribute value must be valid JSON: ")
            raise ValueError(f"attributes value for {short_repr(key)} is invalid: {detail}") from error
        try:
            _text_size(text, "attributes value")
        except ValueError as error:
            raise ValueError(f"attributes value for {short_repr(key)} must be valid UTF-8") from error
        attributes.append((key, text))
    return tuple(attributes)


def _parse_event_key(value: object, chronicle: str, name: str) -> EventKey:
    try:
        return event_key(value, chronicle)
    except EnvelopeError as error:
        raise ValueError(f"{name}: {error}") from error


def _parse_links(value: Any, chronicle: str) -> tuple[Link, ...] | None:
    if value is None:
        return None
    _check_list(value, "link_to")
    links = []
    for term in value:
        if not isinstance(term, dict) or not term or set(term) - {"type", "event_id"}:
            raise ValueError("link_to entries must contain type, event_id or both")
        link_type = term.get("type", "")
        if "type" in term:
            _check_text(link_type, "link_to.type", MAX_LINK_TYPE_BYTES, reserved=True)
        target = None
        if "event_id" in term:
            target = _parse_event_key(term["event_id"], chronicle, "link_to")
            _check_text(target.chronicle, "link_to.event_id chronicle", MAX_NAME_BYTES)
            _check_text(target.story, "link_to.event_id story", MAX_NAME_BYTES)
        links.append(Link(link_type, target))
    return tuple(links)


def _parse_event_ids(
    value: Any, chronicle: str, stories: tuple[str, ...] | None
) -> tuple[EventKey, ...] | None:
    if value is None:
        return None
    _check_list(value, "event_ids")
    ids = tuple(_parse_event_key(item, chronicle, "event_ids") for item in value)
    for key in ids:
        if key.chronicle != chronicle:
            raise ValueError("event_ids chronicle must match the searched chronicle")
        if stories is not None and key.story not in stories:
            raise ValueError("event_ids story must be listed in stories")
    return ids


def _check_condition_text(attributes: tuple[tuple[str, str], ...] | None, links: tuple[Link, ...] | None) -> None:
    size = sum(len(key.encode("utf-8")) + len(value.encode("utf-8")) for key, value in attributes or ())
    for link in links or ():
        size += len(link.type.encode("utf-8"))
        if link.target is not None:
            size += len(link.target.chronicle.encode("utf-8")) + len(link.target.story.encode("utf-8"))
    if size > _MAX_CONDITION_TEXT_BYTES:
        raise ValueError(f"attributes and link_to text must total at most {_MAX_CONDITION_TEXT_BYTES} UTF-8 bytes")


def parse_search(
    chronicle: Any,
    stories: Any,
    kinds: Any,
    actors: Any,
    attributes: Any,
    link_to: Any,
    event_ids: Any,
    since: Any,
    until: Any,
    max_results: Any = 20,
    max_json_bytes: Any = None,
    view: Any = "compact",
    *,
    default_chronicle: str | None,
    now_ns: int,
) -> SearchQuery:
    """Parse the context_search arguments into an immutable search."""
    if chronicle is None:
        if default_chronicle is None:
            raise ValueError("chronicle is required: this server has no default chronicle")
        chronicle = default_chronicle
    _check_text(chronicle, "chronicle")
    story_values = _stories(stories)
    kind_values = _string_list(kinds, "kinds", MAX_KIND_BYTES, reserved=True)
    actor_values = _string_list(actors, "actors", MAX_ACTOR_BYTES)
    attribute_values = _attributes(attributes)
    link_values = _parse_links(link_to, chronicle)
    id_values = _parse_event_ids(event_ids, chronicle, story_values)

    filters = dict(kinds=kind_values, actors=actor_values, attributes=attribute_values,
                   link_to=link_values, event_ids=id_values)
    if all(value is None for value in filters.values()):
        raise ValueError("at least one of kinds, actors, attributes, link_to or event_ids is required")
    if sum(len(value) for value in filters.values() if value is not None) > _MAX_FILTER_VALUES:
        names = ", ".join(name for name, value in filters.items() if value is not None)
        raise ValueError(f"{names} must total at most {_MAX_FILTER_VALUES} filter values")
    _check_condition_text(attribute_values, link_values)

    start = None if since is None else time_bound(since, "since")
    now_until = until == "now"
    end = now_ns if now_until else None if until is None else time_bound(until, "until")
    if end is not None and end <= 0:
        raise ValueError("until must be after the epoch")
    if start is not None and start >= now_ns and (until is None or now_until):
        raise ValueError("since must be before now")
    if start is not None and end is not None and start >= end:
        raise ValueError("since must be before until")
    limit = bound(max_results, 1, _MAX_RESULTS, "max_results")
    budget = None if max_json_bytes is None else bound(max_json_bytes, MIN_JSON_BYTES, MAX_JSON_BYTES, "max_json_bytes")
    if view not in ("compact", "full"):
        raise ValueError("view must be compact or full")

    return SearchQuery(
        chronicle=chronicle,
        stories=story_values,
        kinds=kind_values,
        actors=actor_values,
        attributes=attribute_values,
        link_to=link_values,
        event_ids=id_values,
        since=start,
        until=end,
        max_results=limit,
        max_json_bytes=budget,
        view=view,
    )
