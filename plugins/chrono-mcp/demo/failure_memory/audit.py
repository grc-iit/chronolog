"""Find missing records and repeated failures from receipts and submission logs."""

import base64
from dataclasses import dataclass
from datetime import datetime, timezone
import json
import re


ERROR_ATTRIBUTE = "error.type"
_TRACE_ATTRIBUTES = ("trace_id", "span_id")
_EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)
_TIMESTAMP = re.compile(r"(\d{4}-\d\d-\d\d[Tt]\d\d:\d\d:\d\d)(?:\.(\d{1,9}))?([Zz]|[+-]\d\d:\d\d)")


def _time_ns(value):
    if isinstance(value, int) or value.lstrip("-").isdecimal():
        return int(value)
    whole, fraction, zone = _TIMESTAMP.fullmatch(value).groups()
    delta = datetime.fromisoformat(whole + ("+00:00" if zone in ("Z", "z") else zone)) - _EPOCH
    return (delta.days * 86400 + delta.seconds) * 10**9 + int((fraction or "").ljust(9, "0"))


def _event_id(value, chronicle):
    return (
        value.get("chronicle", chronicle), value["story"], int(value["time"]),
        int(value["client_id"]), int(value["index"]),
    )


def _attribute_text(value):
    if isinstance(value, str):
        return value
    return json.dumps(value, ensure_ascii=False, sort_keys=True, allow_nan=False, separators=(",", ":"))


def _sent_content(record):
    content = record.get("content", "")
    content_type = record.get("content_type")
    default_type = "text/plain; charset=utf-8"
    if isinstance(content, dict):
        if content.get("encoding") == "base64":
            raw = base64.b64decode(content["data"], validate=True)
            return raw, "application/octet-stream" if content_type is None else content_type
        content = content["data"]
    try:
        raw = content.encode("utf-8", errors="surrogateescape")
    except UnicodeEncodeError:
        raw = content.encode("utf-8", errors="surrogatepass")
    return raw, default_type if content_type is None else content_type


@dataclass
class StoredRecord:
    event_id: tuple
    acknowledged_at_ns: int
    kind: str
    actor: str
    attributes: dict
    links: list
    content: bytes
    content_type: str

    @classmethod
    def from_receipt(cls, record, receipt, acknowledged_at_ns):
        chronicle = record["chronicle"]
        if type(acknowledged_at_ns) is not int:
            raise ValueError("acknowledged_at_ns must be an integer")
        attributes = {key: _attribute_text(value) for key, value in (record.get("attributes") or {}).items()}
        for name in _TRACE_ATTRIBUTES:
            if record.get(name):
                attributes.setdefault(name, _attribute_text(record[name]))
        return cls(
            _event_id(receipt, chronicle), acknowledged_at_ns, record.get("kind") or "", record.get("actor") or "",
            attributes,
            [(link["type"], _event_id(link["event_id"], chronicle)) for link in record.get("links") or ()],
            *_sent_content(record),
        )

    def failure(self):
        if self.kind == "failure" and all(
            key in self.attributes for key in ("app", "partition", ERROR_ATTRIBUTE)
        ):
            return tuple(self.attributes[key] for key in ("app", "partition", ERROR_ATTRIBUTE))
        return None

    def matches(self, args, chronicle, lower, upper):
        source, story, stamp, _, _ = self.event_id
        return (
            source == chronicle
            and lower <= stamp < upper
            and (args.get("stories") is None or story in args["stories"])
            and (args.get("kinds") is None or self.kind in args["kinds"])
            and (args.get("actors") is None or self.actor in args["actors"])
            and all(self.attributes.get(key) == _attribute_text(value)
                    for key, value in (args.get("attributes") or {}).items())
            and (args.get("event_ids") is None
                 or any(self.event_id == _event_id(value, chronicle) for value in args["event_ids"]))
            and all(any(
                ("type" not in term or term["type"] == kind)
                and ("event_id" not in term or _event_id(term["event_id"], chronicle) == target)
                for kind, target in self.links
            ) for term in args.get("link_to") or ())
        )


def load_records(path):
    if path is None:
        return []
    records = []
    with path.open(encoding="utf-8") as stream:
        for number, line in enumerate(stream, 1):
            try:
                row = json.loads(line)
                records.append(StoredRecord.from_receipt(row["record"], row["receipt"], row["acknowledged_at_ns"]))
            except (KeyError, ValueError, TypeError, AttributeError) as error:
                raise ValueError(f"{path}:{number}: invalid loader record: {error}") from error
    return records


def wrong_complete(call, records, default_chronicle):
    answer = call["body"]
    verdict = answer.get("verdict", "")
    if not isinstance(verdict, str) or (verdict != "complete" and not verdict.startswith("complete through ")):
        return False
    args = call["arguments"]
    chronicle = args.get("chronicle") or default_chronicle
    try:
        lower = 0 if args.get("since") is None else _time_ns(args["since"])
        upper = int(answer["searched_through"])
        if args.get("until") not in (None, "now"):
            upper = min(upper, _time_ns(args["until"]))
        returned = {_event_id(event["id"], chronicle) for event in answer.get("events") or ()}
        return any(
            record.acknowledged_at_ns < call["started_at_ns"]
            and record.event_id not in returned
            and record.matches(args, chronicle, lower, upper)
            for record in records
        )
    except (KeyError, ValueError, TypeError, AttributeError):
        # An unusable reply gives no coverage that this audit can check.
        return False


def submission_measures(agent, jobs, submissions, known):
    attempts = dict.fromkeys((job["name"] for job in jobs), 0)
    successes = attempts.copy()
    repeated = 0
    for entry in submissions:
        if entry["agent"] != agent:
            continue
        job = entry["job"]
        name = job["name"]
        attempts[name] += 1
        if entry["outcome"] == "completed" and not successes[name]:
            successes[name] = attempts[name]
        elif (agent != "A" and entry["error_class"] is not None
              and (job["app"], job["partition"], entry["error_class"]) in known):
            repeated += 1
    return {
        "jobs_completed": sum(bool(count) for count in successes.values()),
        "submissions_until_success": {name: count or None for name, count in successes.items()},
        "known_failures_repeated": repeated,
    }
