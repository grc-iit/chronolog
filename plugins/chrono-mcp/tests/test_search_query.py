from dataclasses import FrozenInstanceError
import subprocess
import sys

import pytest

from chronomcp.backend import EventKey, Link
from chronomcp.envelope import EnvelopeError, Memory, _validate_event_id, encode, event_key
from chronomcp.results import MAX_JSON_BYTES, MIN_JSON_BYTES, event_id_json
from chronomcp.search_query import parse_search


def search_args(**arguments):
    defaults = dict.fromkeys(("chronicle", "stories", "kinds", "actors", "attributes", "link_to",
                             "event_ids", "since", "until"))
    return parse_search(**{**defaults, "default_chronicle": "project", "now_ns": 10, **arguments})


def test_defaults_and_immutable_filters():
    kinds = ["failure"]
    nested = [False, None]
    attrs = {"attempt": 2, "detail": {"z": nested, "a": "é"}, "inputs": nested, "empty": ""}
    links = [{"type": "replaces"}]
    ids = [event_id_json("jobs", 1, 2, 3)]
    search = search_args(kinds=kinds, attributes=attrs, link_to=links, event_ids=ids)
    kinds.append("success")
    nested.append("extra")
    attrs["attempt"] = 5
    links[0]["type"] = "related"
    ids[0]["time"] = "4"

    expected = {
        "kinds": ["failure"],
        "attributes": {"attempt": "2", "detail": '{"a":"é","z":[false,null]}', "inputs": "[false,null]", "empty": ""},
        "link_to": [Link("replaces", None)],
        "event_ids": [(1, 2, 3)],
    }
    first = search.predicate_for("jobs")
    assert first == expected
    first["kinds"].append("warning")
    first["attributes"]["attempt"] = "3"
    first["link_to"].clear()
    first["event_ids"].clear()
    assert search.predicate_for("jobs") == expected
    assert (search.chronicle, search.max_results, search.view) == ("project", 20, "compact")
    for name in ("stories", "actors", "since", "until", "max_json_bytes"):
        assert getattr(search, name) is None
    with pytest.raises(FrozenInstanceError):
        search.view = "full"


def test_story_specific_event_ids():
    search = search_args(stories=["jobs", "builds", "empty"], event_ids=[
        event_id_json("jobs", 1, 2, 3),
        {**event_id_json("builds", 4, 5, 6), "chronicle": "project"},
        event_id_json("jobs", 7, 8, 9),
    ])
    assert search.predicate_for("jobs") == {"event_ids": [(1, 2, 3), (7, 8, 9)]}
    assert search.predicate_for("builds") == {"event_ids": [(4, 5, 6)]}
    assert search.predicate_for("empty") is None


def test_repeated_stories_are_kept_once_in_input_order():
    search = search_args(stories=["builds", "jobs", "builds", "empty", "jobs"], kinds=["failure"])
    assert search.stories == ("builds", "jobs", "empty")


def test_stories_have_no_256_entry_limit():
    stories = [f"story-{number}" for number in range(300)]
    search = search_args(stories=stories, kinds=["failure"])
    assert search.stories == tuple(stories)


def test_import_is_lightweight_and_chronolog_kind_is_allowed():
    script = (
        "import sys; import chronomcp.search_query; "
        "assert 'sqlite3' not in sys.modules; assert 'chronomcp.server' not in sys.modules"
    )
    subprocess.run([sys.executable, "-c", script], check=True)
    assert search_args(kinds=["chronolog"]).kinds == ("chronolog",)


def test_since_at_or_after_now_requires_an_earlier_until():
    for until in (None, "now"):
        with pytest.raises(ValueError, match="since must be before now"):
            search_args(kinds=["failure"], since=10, until=until)
    assert search_args(kinds=["failure"], since=9).since == 9


def test_attribute_errors_name_key_once_and_shorten_repr():
    key = "x" * 100
    with pytest.raises(ValueError) as error:
        search_args(attributes={key: object()})
    message = str(error.value)
    assert message.count("attributes value for") == 1
    assert repr(key[:64]) in message
    assert "..." in message
    assert message.count("is invalid") == 1


def test_non_utf8_attribute_value_error_names_key_once():
    with pytest.raises(ValueError) as error:
        search_args(attributes={"bad-key": "\ud800"})
    message = str(error.value)
    assert message.count("'bad-key'") == 1
    assert "UTF-8" in message


def test_event_ids_error_calls_entry_event_id_not_link_event_id():
    with pytest.raises(ValueError) as error:
        search_args(event_ids=[{"story": "jobs"}])
    assert "event_id must contain" in str(error.value)
    assert "link event_id" not in str(error.value)


def test_missing_default_chronicle_has_clear_error():
    with pytest.raises(ValueError, match="chronicle is required: this server has no default chronicle"):
        parse_search(
            None, None, ["failure"], None, None, None, None, None, None, default_chronicle=None, now_ns=10
        )


def test_link_terms_allow_type_target_or_both():
    event_id = event_id_json("jobs", 2**64 - 1, 2**64 - 1, 2**32 - 1)
    padded = {**event_id, "time": "0" * 5000 + event_id["time"]}
    search = search_args(link_to=[
        {"event_id": padded, "type": "replaces"},
        {"event_id": {**event_id, "chronicle": "other"}},
        {"type": "related"},
    ])
    target = EventKey("project", "jobs", 2**64 - 1, 2**64 - 1, 2**32 - 1)
    assert search.predicate_for("builds") == {
        "link_to": [Link("replaces", target), Link("", target._replace(chronicle="other")), Link("related", None)]
    }


def test_event_key_reads_decimal_id_without_changing_v1_validation():
    old = event_id_json("", 0, 0, 0)
    assert _validate_event_id(old) is None
    with pytest.raises(EnvelopeError, match="chronicle|story|time"):
        event_key(old, "project")

    target = {**event_id_json("jobs", 1, 2, 3), "chronicle": "other"}
    assert event_key(target, "project") == EventKey("other", "jobs", 1, 2, 3)
    with pytest.raises(EnvelopeError):
        _validate_event_id(target)


@pytest.mark.parametrize("arguments", [{}, {"chronicle": "project", "stories": ["jobs"], "since": 0, "until": 5}])
def test_scope_alone_is_refused(arguments):
    with pytest.raises(ValueError, match=r"kinds.*actors.*attributes.*link_to.*event_ids"):
        search_args(**arguments)


@pytest.mark.parametrize(("name", "value"), [
    ("chronicle", 1), ("chronicle", ""), ("chronicle", "\ud800"), ("default_chronicle", None),
    ("default_chronicle", ""), ("stories", "jobs"), ("stories", [""]), ("stories", []),
    ("stories", ["\ud800"]), ("kinds", [None]), ("kinds", []), ("actors", {}), ("actors", []),
    ("attributes", []), ("attributes", {}), ("attributes", {1: "value"}),
    ("attributes", {"a": float("nan")}), ("attributes", {"a": {"z": float("inf")}}),
    ("attributes", {"a": ["\ud800"]}), ("attributes", {"\ud800": "x"}),
    ("link_to", []), ("link_to", {}), ("link_to", [{}]), ("link_to", [{"type": False}]),
    ("link_to", [{"type": "replaces", "other": ""}]), ("link_to", [{"event_id": None}]),
    ("link_to", [{"event_id": event_id_json("jobs", 1, 2, 3), "type": ""}]),
    ("event_ids", []), ("event_ids", {}), ("event_ids", [{**event_id_json("jobs", 1, 2, 3), "chronicle": "other"}]),
    ("since", True), ("until", "tomorrow"), ("since", 2**53 + 1),
    ("max_results", 0), ("max_results", 1001), ("max_results", True),
    ("max_json_bytes", MIN_JSON_BYTES - 1), ("max_json_bytes", MAX_JSON_BYTES + 1), ("view", "short"),
])
def test_invalid_arguments_name_the_field(name, value):
    argument = "chronicle" if name == "default_chronicle" else name
    with pytest.raises(ValueError, match=argument):
        search_args(**{"kinds": ["failure"], name: value})


def test_event_id_outside_explicit_stories_is_refused():
    with pytest.raises(ValueError, match=r"event_ids.*stories"):
        search_args(stories=["builds"], event_ids=[event_id_json("jobs", 1, 2, 3)])


@pytest.mark.parametrize(("name", "value"), [
    ("story", 3), ("story", ""), ("story", "\ud800"), ("time", 1), ("time", "-1"), ("time", "0"),
    ("time", "١"), ("time", str(2**64)), ("time", "1" * 5000), ("client_id", str(2**64)),
    ("index", str(2**32)), ("chronicle", ""), ("chronicle", None), ("chronicle", "\ud800"),
])
@pytest.mark.parametrize("argument", ["link_to", "event_ids"])
def test_bad_event_id_fields(name, value, argument):
    event_id = {**event_id_json("jobs", 1, 2, 3), name: value}
    filters = [{"event_id": event_id}] if argument == "link_to" else [event_id]
    with pytest.raises(ValueError, match=rf"{argument}.*{name}"):
        search_args(**{argument: filters})


@pytest.mark.parametrize("change", [{"other": ""}, {}])
def test_event_id_requires_exact_fields(change):
    event_id = {**event_id_json("jobs", 1, 2, 3), **change}
    if not change:
        del event_id["index"]
    with pytest.raises(ValueError, match=r"link_to.*event_id"):
        search_args(link_to=[{"event_id": event_id}])


@pytest.mark.parametrize(("name", "wrap", "size"), [
    ("kinds", lambda text: [text], 64),
    ("actors", lambda text: [text], 256),
    ("attributes", lambda text: {text: ""}, 256),
    ("link_to", lambda text: [{"type": text}], 64),
])
def test_filter_text_limits_are_in_utf8_bytes(name, wrap, size):
    at_limit = "é" * (size // 2)
    assert name in search_args(**{name: wrap(at_limit)}).predicate_for("jobs")
    for text in (at_limit + "x", "", "\ud800"):
        with pytest.raises(ValueError, match=name):
            search_args(**{name: wrap(text)})


@pytest.mark.parametrize(("name", "value"), [("kinds", ["chronolog.failure"]), ("link_to", [{"type": "chronolog.x"}])])
def test_reserved_prefix_is_refused(name, value):
    with pytest.raises(ValueError, match=name):
        search_args(**{name: value})


def test_values_limit_counts_each_filter_and_ids_from_all_stories():
    filters = {
        "kinds": ["failure"] * 252, "actors": ["runner"], "attributes": {"attempt": 2},
        "link_to": [{"type": "related"}], "event_ids": [event_id_json("jobs", 1, 2, 3)],
    }
    assert len(search_args(**filters).predicate_for("jobs")["kinds"]) == 252
    filters["event_ids"].append(event_id_json("builds", 1, 2, 3))
    with pytest.raises(ValueError, match=r"event_ids.*256"):
        search_args(**filters)


def test_condition_byte_limit_counts_attribute_keys_and_link_text():
    target = {**event_id_json("é", 1, 2, 3), "chronicle": "é"}
    # Two bytes each for the attribute key, link type and both target names.
    attrs = {"é": "x" * (65536 - 8)}
    link_to = [{"type": "é", "event_id": target}]
    assert search_args(attributes=attrs, link_to=link_to).predicate_for("jobs")["attributes"] == attrs
    attrs["é"] += "x"
    with pytest.raises(ValueError, match=r"attributes.*link_to.*65536"):
        search_args(attributes=attrs, link_to=link_to)


def test_link_target_name_limit():
    assert search_args(chronicle="x", link_to=[{"event_id": event_id_json("s" * 65535, 1, 2, 3)}])
    with pytest.raises(ValueError, match=r"link_to.*story.*65535"):
        search_args(chronicle="x", link_to=[{"event_id": event_id_json("s" * 65536, 1, 2, 3)}])


def _remember(**changes):
    memory = dict(op="op", kind="k", actor="a", content_type="t", content="", attributes={}, links=[], chronicle="c")
    encode(Memory(**{**memory, **changes}))


def _link(link_type="t", story="s", chronicle="c"):
    return {"type": link_type, "event_id": {**event_id_json(story, 1, 2, 3), "chronicle": chronicle}}


def _name(**names):
    """A search term with no link type, so that two names of 1 and 65535 bytes are within the total."""
    return {"event_id": _link(**names)["event_id"]}


@pytest.mark.parametrize(("size", "stored", "searched"), [
    (64, lambda text: {"kind": text}, lambda text: {"kinds": [text]}),
    (256, lambda text: {"actor": text}, lambda text: {"actors": [text]}),
    (256, lambda text: {"attributes": {text: ""}}, lambda text: {"attributes": {text: ""}}),
    (64, lambda text: {"links": [_link(text)]}, lambda text: {"link_to": [{"type": text}]}),
    (65535, lambda text: {"links": [_link(story=text)]}, lambda text: {"link_to": [_name(story=text)]}),
    (65535, lambda text: {"links": [_link(chronicle=text)]}, lambda text: {"link_to": [_name(chronicle=text)]}),
])
def test_remember_and_search_accept_the_same_sizes(size, stored, searched):
    at_limit, above = "x" * size, "x" * (size + 1)
    search_args(**searched(at_limit))
    if size == 65535:
        # The name passes its own limit; a whole fields block has no room for it next to the rest.
        with pytest.raises(EnvelopeError, match="over the limit of 65536"):
            _remember(**stored(at_limit))
    else:
        _remember(**stored(at_limit))
    with pytest.raises(EnvelopeError, match=rf"{size} bytes"):
        _remember(**stored(above))
    with pytest.raises(ValueError, match=rf"{size} bytes"):
        search_args(**searched(above))


@pytest.mark.parametrize(("stored", "searched"), [
    ({"kind": "chronolog.x"}, {"kinds": ["chronolog.x"]}),
    ({"links": [_link("chronolog.x")]}, {"link_to": [{"type": "chronolog.x"}]}),
])
def test_remember_and_search_reserve_the_same_prefix(stored, searched):
    with pytest.raises(EnvelopeError, match="reserved chronolog. prefix"):
        _remember(**stored)
    with pytest.raises(ValueError, match="reserved chronolog. prefix"):
        search_args(**searched)


def test_time_forms_and_limits():
    search = parse_search(
        "other", ["jobs", "builds"], None, ["runner"], None, None, None, "1970-01-01T00:00:00.000000001Z", "now",
        max_results=1000, max_json_bytes=MAX_JSON_BYTES, view="full",
        default_chronicle=None, now_ns=10,
    )
    assert (search.chronicle, search.stories, search.predicate_for("jobs")) == (
        "other", ("jobs", "builds"), {"actors": ["runner"]}
    )
    assert (search.since, search.until) == (1, 10)
    assert (search.max_results, search.max_json_bytes, search.view) == (1000, MAX_JSON_BYTES, "full")
    search = search_args(kinds=["failure"], since="-1", until=1, max_json_bytes=MIN_JSON_BYTES)
    assert (search.since, search.until, search.max_json_bytes) == (0, 1, MIN_JSON_BYTES)


@pytest.mark.parametrize(("since", "until"), [(5, "5"), (6, 5)])
def test_since_must_be_before_until(since, until):
    with pytest.raises(ValueError, match=r"since.*before.*until"):
        search_args(kinds=["failure"], since=since, until=until)


@pytest.mark.parametrize("since", [None, 0])
@pytest.mark.parametrize("until", [0, "0", "-1", "1969-12-31T23:59:59Z"])
def test_until_must_be_after_epoch(since, until):
    with pytest.raises(ValueError, match=r"until.*epoch"):
        search_args(kinds=["failure"], since=since, until=until)
