# ChronoLog client and checker for event_fields_test.sh.
#
# write appends events, half of them with fields, and appends one JSON line per
# call to a ledger: what was written and what append_event returned. resolve
# adds the writer's client id to each line. read reads the story back and
# compares every event with the ledgers.
#
# resolve takes the writer's client id from the keepers' WAL, where the write
# path stored it, and not from Client.client_id() (the 3.10.0 module has none)
# or from a read, so that a read that returns another client id is found.
#
# write-old and resolve-old run with the 3.10.0 module, whose handle has no
# append_event and returns no index. resolve adds the index too, and
# resolve-old takes both from a replay by 3.10.0 itself, for events that are in
# no WAL.
#
# Run with the install tree's module:
#   PYTHONPATH=$WORK_DIR/lib LD_LIBRARY_PATH=$WORK_DIR/lib python3 this_file

import argparse
import base64
import collections
import glob
import json
import os
import re
import sys
import time

CL_SUCCESS = 0
CL_ERR_CHRONICLE_EXISTS = -6
CL_ERR_PARTIAL_RESULT = -18
NS = 10**9

FIELDS = ("record", "kind", "actor", "attributes", "links")


def load_client(path):
    import py_chronolog_client as module

    with open(path) as handle:
        conf = json.load(handle)["chrono_client"]

    def rpc(block):
        remote = block["rpc"]
        return (remote["protocol_conf"], remote["service_ip"], int(remote["service_base_port"]),
                int(remote["service_provider_id"]))

    client = module.Client(module.ClientPortalServiceConf(*rpc(conf["VisorClientPortalService"])),
                           module.ClientQueryServiceConf(*rpc(conf["ClientQueryService"])))
    status = int(client.Connect())
    if status != CL_SUCCESS:
        raise RuntimeError("Connect returned %d" % status)
    return module, client


def acquire(client, args, create):
    if create:
        status = int(client.CreateChronicle(args.chronicle))
        if status not in (CL_SUCCESS, CL_ERR_CHRONICLE_EXISTS):
            raise RuntimeError("CreateChronicle returned %d" % status)
    status, handle = client.AcquireStory(args.chronicle, args.story)
    if int(status) != CL_SUCCESS or handle is None:
        raise RuntimeError("AcquireStory returned %d" % int(status))
    return handle


def leave(client, args):
    status = int(client.ReleaseStory(args.chronicle, args.story))
    if status != CL_SUCCESS:
        raise RuntimeError("ReleaseStory returned %d" % status)
    client.Disconnect()


# ---------------------------------------------------------------- ledger ----


def load_ledgers(paths):
    rows = []
    for path in paths:
        with open(path) as handle:
            rows += [json.loads(line) for line in handle if line.strip()]
    return rows


def save_ledger(path, rows):
    with open(path + ".tmp", "w") as handle:
        for row in rows:
            handle.write(json.dumps(row) + "\n")
    os.replace(path + ".tmp", path)


def identity(row):
    return (row["time"], row["client_id"], row["index"])


def has_fields(row):
    return bool(row["kind"] or row["actor"] or row["attributes"] or row["links"])


def make_fields(args, i):
    """Fields of every shape: one alone, all four, empty and non-ASCII values, a NUL inside a value, and
    a block near the 65536 byte limit."""
    link = ["replaces", args.chronicle, args.story, 1_700_000_000_000_000_000 + i, 2**63 + i, 2**32 - 1 - i]
    shape = i // 4 % 6  # the accepted and the durable event of one round of four share a shape
    if shape == 0:
        return {"kind": "failure", "actor": "agent-%s" % args.writer,
                "attributes": {"app": "app-%d" % i, "error": "out_of_memory", "empty": ""},
                "links": [link, ["caused_by", "Ünïcode/chronicle", "other.story", 1, 0, 0]]}
    if shape == 1:
        return {"kind": "k\u00e9\u4e8b\U0001f680", "actor": "", "attributes": {}, "links": []}
    if shape == 2:
        return {"kind": "", "actor": "a" * 256, "attributes": {}, "links": []}
    if shape == 3:
        return {"kind": "", "actor": "", "attributes": {"nul": "a\0b", "k" * 256: "v%d" % i}, "links": []}
    if shape == 4:
        return {"kind": "", "actor": "", "attributes": {}, "links": [link] * 16}
    large = 900 if i // 24 % 3 == 0 else 10
    return {"kind": "x" * 64, "actor": "large-%d" % i,
            "attributes": {"key-%02d" % n: str(n % 10) * large for n in range(64)}, "links": [link]}


def report_writes(args, failed):
    print("%d of %d acknowledged%s" % (args.count - sum(failed.values()), args.count,
                                       "; not: %s" % dict(failed) if failed else ""))
    return 1 if failed else 0


def run_write(args):
    module, client = load_client(args.config)
    handle = acquire(client, args, create=True)
    options = {}
    for name in ("Accepted", "Durable"):
        options[name] = module.LogEventOptions()
        options[name].durability = getattr(module.Durability, name)
    while time.time_ns() < args.start_ns:
        time.sleep(0.005)
    failed = collections.Counter()
    with open(args.ledger, "a") as ledger:
        for i in range(args.count):
            row = {"writer": args.writer, "n": i, "kind": "", "actor": "", "attributes": {}, "links": []}
            # every four: accepted with fields, accepted plain, durable with fields, durable plain
            if i % 2 == 0:
                row.update(make_fields(args, i))
            row["durability"] = "Durable" if args.durable or i % 4 >= 2 else "Accepted"
            # not UTF-8, so that a record is compared as the bytes it is
            record = ("%s %s %d " % (args.story, args.writer, i)).encode() + b"\xff\0\xfe"
            row["record"] = base64.b64encode(record).decode()
            links = [module.EventLink(link[0], module.EventId(*link[1:])) for link in row["links"]]
            if has_fields(row):
                result = handle.append_event(record, row["kind"], row["actor"], row["attributes"], links,
                                             options[row["durability"]])
            else:
                result = handle.append_event(record, options=options[row["durability"]])
            row.update(status=int(result.status), outcome=result.outcome.name, time=int(result.timestamp),
                       index=int(result.event_index), ack_ns=time.time_ns())
            if row["status"] != CL_SUCCESS or row["outcome"] != "Acknowledged" or not row["time"]:
                failed["%s %d" % (row["outcome"], row["status"])] += 1
            ledger.write(json.dumps(row) + "\n")
            ledger.flush()
    leave(client, args)
    return report_writes(args, failed)


def run_write_old(args):
    module, client = load_client(args.config)
    handle = acquire(client, args, create=True)
    options = module.LogEventOptions()
    options.durability = module.Durability.Durable if args.durable else module.Durability.Accepted
    failed = collections.Counter()
    with open(args.ledger, "a") as ledger:
        for i in range(args.count):
            record = "%s %s %d" % (args.story, args.writer, i)
            status, event_time = handle.log_event(record, options)
            if int(status) != CL_SUCCESS or not event_time:
                failed["status %d" % int(status)] += 1
            ledger.write(json.dumps({
                "writer": args.writer, "n": i, "kind": "", "actor": "", "attributes": {}, "links": [],
                "durability": options.durability.name, "record": base64.b64encode(record.encode()).decode(),
                "status": int(status), "time": int(event_time), "ack_ns": time.time_ns()}) + "\n")
            ledger.flush()
    leave(client, args)
    return report_writes(args, failed)


def run_resolve_old(args):
    rows = load_ledgers([args.ledger])
    _module, client = load_client(args.config)
    acquire(client, args, create=False)
    status, events, _complete_through, _holding = client.ReplayStoryInfo(args.chronicle, args.story, 1, 2**62)
    leave(client, args)
    got = {(int(event.time()), base64.b64encode(event.log_record_bytes()).decode()): event for event in events}
    good = int(status) == CL_SUCCESS and len(events) == len(got) == len(rows)
    for row in rows:
        event = got.get((row["time"], row["record"]))
        good = good and event is not None
        if event is not None:
            row.update(client_id=int(event.client_id()), index=int(event.index()))
    if good:
        save_ledger(args.ledger, rows)
    print("3.10.0 replays %d events with status %d for %d written" % (len(events), int(status), len(rows)))
    return 0 if good else 1


def run_resolve(args):
    """A writer's client id is the one under which the keepers' WALs hold all its durable events. Two writers can
    stamp the same time and index, so one event does not tell it. Each of the events is in the WAL of exactly one
    keeper, once, and no two writers share a client id."""
    rows = load_ledgers([args.ledger])
    stored = collections.defaultdict(list)
    for number, path in enumerate(args.wal):
        with open(path) as handle:
            for line in handle:
                _story, event_time, client_id, index = (int(word) for word in line.split())
                stored[event_time].append((client_id, index, number))
    kinds = [collections.Counter() for _path in args.wal]
    clients, problems = {}, []
    for writer in sorted({row["writer"] for row in rows}):
        durable = [row for row in rows if row["writer"] == writer and row["durability"] == "Durable"]
        found = [[entry for entry in stored[row["time"]] if row.get("index", entry[1]) == entry[1]] for row in durable]
        ids = set.intersection(*({entry[0] for entry in entries} for entries in found)) if found else set()
        if len(ids) != 1:
            problems.append("writer %s: %d client ids have all its durable events" % (writer, len(ids)))
            continue
        clients[writer] = ids.pop()
        for row, entries in zip(durable, found):
            mine = [entry for entry in entries if entry[0] == clients[writer]]
            if len(mine) != 1:
                problems.append("event %s %d is %d times in the WAL" % (writer, row["n"], len(mine)))
            row["index"] = mine[0][1]
            kinds[mine[0][2]]["with fields" if has_fields(row) else "plain"] += 1
    if len(set(clients.values())) != len(clients):
        problems.append("two writers share a client id")
    for number, counts in enumerate(kinds):
        problems += ["keeper %d has no durable event %s" % (number + 1, kind)
                     for kind in args.each_keeper if not counts[kind]]
    if not problems:
        for row in rows:
            row["client_id"] = clients[row["writer"]]
        save_ledger(args.ledger, rows)
    counted = ["keeper %d: %s" % (number + 1, ", ".join("%d %s" % (counts[kind], kind) for kind in sorted(counts)))
               for number, counts in enumerate(kinds)]
    print("; ".join(["durable events in the WAL of " + ", ".join(counted)] + problems[:3]))
    return 1 if problems else 0


# ------------------------------------------------------------- comparison ----


def seen_row(event):
    """An event as a reader got it, in the form of a ledger line."""
    return {"time": int(event.time()), "client_id": int(event.client_id()), "index": int(event.index()),
            "record": base64.b64encode(event.log_record_bytes()).decode(),
            "kind": event.kind(), "actor": event.actor(), "attributes": event.attributes(),
            "links": [[link.type, link.target.chronicle, link.target.story, link.target.time,
                       link.target.client_id, link.target.index] for link in event.links()]}


def compare(expected, got):
    """Every expected event once, with its record and fields, nothing else, in event order."""
    want = {identity(row): row for row in expected}
    out = {"expected": len(want), "events": len(got), "missing": 0, "repeated": 0, "unexpected": 0, "changed": 0,
           "disorder": 0}
    out["same_ids"] = len(expected) - len(want)
    counts = collections.Counter(identity(row) for row in got)
    out["missing_ids"] = sorted(set(want) - set(counts))
    out["missing"] = len(out["missing_ids"])
    out["repeated"] = sum(count - 1 for count in counts.values())
    out["unexpected"] = len(set(counts) - set(want))
    out["changed_fields"] = []
    for row in got:
        wanted = want.get(identity(row))
        if wanted is None:
            continue
        differ = [name for name in FIELDS if row[name] != wanted[name]]
        if differ:
            out["changed"] += 1
            out["changed_fields"] = sorted(set(out["changed_fields"]) | set(differ))
    order = [identity(row) for row in got]
    out["disorder"] = sum(1 for a, b in zip(order, order[1:]) if a > b)
    return out


def wrong(result):
    """No reply may contain these, a partial one included."""
    return any(result[key] for key in ("repeated", "unexpected", "changed", "disorder", "same_ids"))


def describe(result):
    text = "%d of %d events" % (result["expected"] - result["missing"], result["expected"])
    bad = ["%d %s" % (result[key], key) for key in ("missing", "repeated", "unexpected", "changed", "disorder",
                                                     "same_ids") if result[key]]
    if result["changed_fields"]:
        bad.append("changed: " + ", ".join(result["changed_fields"]))
    return text + (" (" + "; ".join(bad) + ")" if bad else "")


# ------------------------------------------------------------------ reads ----


LOG_WAIT = 3  # seconds a reader waits for the player's log lines


def player_lines(pattern):
    """The lines of the player's log files. The logger may rename or delete a file between the glob and the open.
    Such a file is skipped: the caller looks again, or reports that a line is missing."""
    for path in glob.glob(pattern):
        try:
            with open(path, errors="replace") as handle:
                yield from handle
        except FileNotFoundError:
            continue


def served_by(pattern, start, end):
    """How many events the player took from keepers for the replay of [start, end), from its log. Each replay
    has an end of its own, so the line is that replay's."""
    line_of = re.compile(r"range %d-%d .*hot_events (\d+) " % (start, end))
    deadline = time.monotonic() + LOG_WAIT
    while time.monotonic() < deadline:
        for line in player_lines(pattern):
            match = line_of.search(line)
            if match:
                return int(match.group(1))
        time.sleep(0.1)
    return None


TAIL_LINE = re.compile(r" tail query_id (\d+) .*hot_events (\d+) ")


def tail_lines(pattern):
    """The lines the player logged for TailStory calls."""
    return {line for line in player_lines(pattern) if TAIL_LINE.search(line)}


def tail_sources(pattern, before, calls):
    """For each of a client's calls, how many events the player took from keepers, from the lines that are not in
    before. The client numbers its calls from 1. A call it sent twice has two lines, which are added up. A call
    without a line is None after LOG_WAIT seconds."""
    deadline = time.monotonic() + LOG_WAIT
    while True:
        found = collections.Counter()
        for line in tail_lines(pattern) - before:
            number, events = TAIL_LINE.search(line).groups()
            found[int(number)] += int(events)
        sources = [found[number] if number in found else None for number in range(1, calls + 1)]
        if None not in sources or time.monotonic() >= deadline:
            return sources
        time.sleep(0.1)


def manifest_events(root, chronicle, story):
    """How many events the graphers have recorded for the story in the archive manifest, and the files."""
    total, files = 0, []
    for path in glob.glob(os.path.join(root, "%manifest", "*.log")):
        with open(path, errors="replace") as handle:
            for line in handle:
                try:
                    entry = json.loads(line)
                except ValueError:
                    continue
                if entry.get("op") == "publish" and (entry.get("chronicle"), entry.get("story")) == (chronicle, story):
                    total += int(entry["events"])
                    files.append(entry["file"])
    return total, files


def replay(client, args, sequence):
    start, end = 1, 2**62 + time.time_ns() % NS * 1000 + sequence
    status, events, complete_through, holding = client.ReplayStoryInfo(args.chronicle, args.story, start, end)
    return {"status": int(status), "events": [seen_row(event) for event in events], "wall_ns": time.time_ns(),
            "complete_through": int(complete_through), "start": start, "end": end,
            "holding": [(keeper, reason.name) for keeper, reason in holding]}


def tail(module, client, args, expected):
    """TailStory from the start of the story, page by page, until every expected event came or time ran out. After
    the last expected event, one more call must return none. Gives the events, how many each call returned, and what
    was wrong with a call."""
    position, got, served = module.TailPosition.FromStart(), [], []
    deadline = time.monotonic() + args.wait
    while True:
        complete = len(got) >= len(expected)
        if not complete and time.monotonic() >= deadline:
            return got, served, None  # the comparison tells which events are missing
        status, events, info = client.TailStory(args.chronicle, args.story, position, args.page)
        served.append(len(events))
        got += [seen_row(event) for event in events]
        if int(status) != CL_SUCCESS:
            return got, served, "call %d returned %d" % (len(served), int(status))
        if len(events) > args.page:
            return got, served, "call %d returned %d events" % (len(served), len(events))
        if complete:
            return got, served, "the call after the last event returned %d" % len(events) if events else None
        if info.next == position:
            time.sleep(0.25)
        position = info.next


def expect_events(args):
    rows = load_ledgers(args.ledger)
    unresolved = [row for row in rows if "client_id" not in row or row["status"] != CL_SUCCESS]
    if not rows or unresolved:
        raise RuntimeError("%d of %d ledger lines have no full identity" % (len(unresolved), len(rows)))
    return rows


def run_read(args):
    """Replays until the reply is complete and comes from the wanted source, or --wait seconds have passed. A
    reply on the way fails at once when it repeats, changes, invents or misorders an event, or lacks one that is
    below its complete_through. A read of open chunks also fails as soon as the first chunk may be closed."""
    expected = expect_events(args)
    last = max(row["time"] for row in expected)
    first = min(row["time"] for row in expected)
    # A chunk [start, end) seals once the keeper's clock is past end + late bound.
    sealed = first - first % (args.chunk * NS) + (args.chunk + args.late) * NS if args.source == "open" else 0
    module, client = load_client(args.config)
    acquire(client, args, create=False)
    deadline = time.monotonic() + args.wait
    sequence, problem, note = 0, "no replay", ""
    while True:
        sequence += 1
        reply = replay(client, args, sequence)
        result = compare(expected, reply["events"])
        note = "status %d, %s, replay %d" % (reply["status"], describe(result), sequence)
        if reply["status"] not in (CL_SUCCESS, CL_ERR_PARTIAL_RESULT) or wrong(result):
            problem = "wrong reply"
            break
        below = [key for key in result["missing_ids"] if key[0] < reply["complete_through"]]
        if below:
            problem = "%d events below complete_through are missing" % len(below)
            break
        problem = None
        archived, files = manifest_events(args.archive, args.chronicle, args.story)
        if args.source == "open":
            note += ", %.1f s before the first chunk could seal" % ((sealed - reply["wall_ns"]) / NS)
            # complete_through is at most the start of an open chunk. None of these can get better.
            if reply["wall_ns"] >= sealed:
                problem = "too late: the first chunk could have sealed"
            elif reply["complete_through"] > first:
                problem = "a chunk sealed early: complete_through is past the first event"
            elif archived:
                problem = "%d events are archived" % archived
            if problem:
                break
        if reply["status"] != CL_SUCCESS or result["missing"]:
            problem = "incomplete"
        else:
            hot = served_by(args.player_log, reply["start"], reply["end"])
            note += ", %s of them from keepers, %d in %d archive files" % (hot, archived, len(files))
            if hot is None:
                problem = "no line for this replay in the player's log"
                break
            if args.max_from_keepers is not None and hot > args.max_from_keepers:
                problem = "more than %d events from keepers" % args.max_from_keepers
                break
            if args.source == "open":
                if hot != len(expected):
                    problem = "not read from open chunks"
            elif args.source == "sealed":
                if reply["complete_through"] <= last:
                    problem = "not sealed on every keeper"
                elif hot != len(expected) or archived:
                    problem = "not read from sealed keeper memory"
                    break
            elif args.source == "archive":
                # More are recorded when a restarted keeper sent events again that were archived already.
                if hot or archived < len(expected):
                    problem = "not read from the archive"
            elif reply["complete_through"] <= last:
                problem = "complete_through is not past the last event"
        if problem is None or time.monotonic() >= deadline:
            break
        time.sleep(0.25)
    leave(client, args)
    print(note + ("; " + problem if problem else ""))
    return 1 if problem else 0


def run_read_dead(args):
    """Replays while a keeper is dead. Every reply must be partial, name that keeper, and hold none of the ledger's
    events in --wal, that keeper's WAL. The live keeper moves the events it took to where a replay finds them once a
    second, so its events are waited for, --wait seconds at most."""
    expected = expect_events(args)
    with open(args.wal) as handle:
        stored = {tuple(int(word) for word in line.split()[1:]) for line in handle if line.strip()}
    lost = {identity(row) for row in expected} & stored
    lost_fields = sum(1 for row in expected if identity(row) in stored and has_fields(row))
    _module, client = load_client(args.config)
    acquire(client, args, create=False)
    deadline = time.monotonic() + args.wait
    sequence = 0
    while True:
        sequence += 1
        reply = replay(client, args, sequence)
        result = compare(expected, reply["events"])
        missing = set(result["missing_ids"])
        problem = None
        if reply["status"] != CL_ERR_PARTIAL_RESULT or wrong(result):
            problem = "wrong reply"
        elif lost - missing:
            problem = "%d events of the dead keeper were returned" % len(lost - missing)
        elif not any(args.keeper in keeper and reason == "NO_ANSWER" for keeper, reason in reply["holding"]):
            problem = "the dead keeper is not named"
        elif not lost_fields:
            problem = "the dead keeper has no event with fields"
        elif missing - lost and time.monotonic() < deadline:
            time.sleep(0.25)
            continue
        elif missing - lost:
            problem = "%d events of the live keeper are missing" % len(missing - lost)
        break
    leave(client, args)
    print("status %d, %s, replay %d, %d events (%d with fields) are only in the dead keeper's WAL, holding back %s%s" %
          (reply["status"], describe(result), sequence, len(lost), lost_fields, reply["holding"],
           "; " + problem if problem else ""))
    return 1 if problem else 0


def run_playback(args):
    """playback(n) for every event, then for the last few: the newest n in event order. n is never above the
    number of events, because playback has no status for a keeper that holds fewer. An accepted event reaches the
    timeline playback reads within a second, so a call is repeated while events are missing, and for nothing else."""
    expected = sorted(expect_events(args), key=identity)
    module, client = load_client(args.config)
    handle = acquire(client, args, create=False)
    notes, good = [], True
    for n in (len(expected), args.page):
        deadline = time.monotonic() + args.wait
        while True:
            events = module.EventList()
            status = int(handle.playback(n, events))
            result = compare(expected[-n:], [seen_row(event) for event in events])
            failed = status != CL_SUCCESS or wrong(result)
            if failed or not result["missing"] or time.monotonic() >= deadline:
                break
            time.sleep(0.25)
        good = good and not failed and not result["missing"]
        notes.append("playback(%d) %s" % (n, describe(result) if status == CL_SUCCESS else "status %d" % status))
    leave(client, args)
    print(", ".join(notes))
    return 0 if good else 1


def run_tail(args):
    """Tails the whole story and proves where the events came from. archive: no call got an event from a keeper, and
    the manifest records them all. sealed: each page came from keepers, and the manifest records none."""
    expected = expect_events(args)
    module, client = load_client(args.config)
    acquire(client, args, create=False)
    before = tail_lines(args.player_log)
    got, served, problem = tail(module, client, args, expected)
    archived, _files = manifest_events(args.archive, args.chronicle, args.story)
    leave(client, args)
    sources = tail_sources(args.player_log, before, len(served))
    result = compare(expected, got)
    if problem is None:
        if None in sources:
            problem = "the player's log has no line for %d calls" % sources.count(None)
        elif args.source == "archive" and (any(sources) or archived < len(expected)):
            problem = "not read from the archive"
        elif args.source == "sealed" and (archived or any(hot < events for hot, events in zip(sources, served))):
            problem = "not read from keeper memory"
    print("TailStory %s in %d pages of at most %d, %d of %d calls got events from keepers, %d events archived%s" %
          (describe(result), sum(1 for events in served if events), args.page, sum(1 for hot in sources if hot),
           len(served), archived, "; " + problem if problem else ""))
    return 1 if problem or wrong(result) or result["missing"] else 0


def run_hold(args):
    """Holds the story until the file --until exists. The replay tells the player which keepers have the story,
    so that it still asks one that is killed later."""
    _module, client = load_client(args.config)
    acquire(client, args, create=True)
    status = replay(client, args, 1)["status"]
    print("HELD" if status == CL_SUCCESS else "the first replay returned %d" % status, flush=True)
    while status == CL_SUCCESS and not os.path.exists(args.until):
        time.sleep(0.1)
    leave(client, args)
    return 0 if status == CL_SUCCESS else 1


def run_archived(args):
    """Waits until the manifest records --count events for the story."""
    deadline = time.monotonic() + args.wait
    while True:
        total, files = manifest_events(args.archive, args.chronicle, args.story)
        if total >= args.count or time.monotonic() >= deadline:
            break
        time.sleep(0.25)
    print("%d events in %d archive files" % (total, len(files)))
    return 0 if total == args.count else 1


def parse_args():
    parser = argparse.ArgumentParser(description="Write events with fields and compare what reads return")
    sub = parser.add_subparsers(dest="command", required=True)

    def command(name, run, client=True):
        added = sub.add_parser(name)
        added.set_defaults(run=run)
        if client:
            added.add_argument("--config", required=True)
        added.add_argument("--chronicle", required=True)
        added.add_argument("--story", required=True)
        return added

    for name, run in (("write", run_write), ("write-old", run_write_old)):
        write = command(name, run)
        write.add_argument("--ledger", required=True)
        write.add_argument("--writer", required=True)
        write.add_argument("--count", type=int, required=True)
        write.add_argument("--start-ns", type=int, default=0)
        write.add_argument("--durable", action="store_true",
                           help="every event Durable, not half of them (write) or none (write-old)")

    command("resolve-old", run_resolve_old).add_argument("--ledger", required=True)
    resolve = sub.add_parser("resolve")
    resolve.set_defaults(run=run_resolve)
    resolve.add_argument("--ledger", required=True)
    resolve.add_argument("--wal", action="append", required=True, help="wal-fixture --list-events of one keeper")
    resolve.add_argument("--each-keeper", action="append", default=[], choices=("with fields", "plain"))

    read = command("read", run_read)
    read.add_argument("--source", choices=("open", "sealed", "archive", "any"), required=True)
    read.add_argument("--chunk", type=int, default=0)
    read.add_argument("--late", type=int, default=0)
    read.add_argument("--max-from-keepers", type=int, help="fail when the player took more events from keepers")
    dead = command("read-dead", run_read_dead)
    dead.add_argument("--wal", required=True)
    dead.add_argument("--keeper", required=True, help="address of the dead keeper as holding_back names it")
    playback = command("playback", run_playback)
    playback.add_argument("--page", type=int, required=True)
    tail_command = command("tail", run_tail)
    tail_command.add_argument("--page", type=int, required=True)
    tail_command.add_argument("--source", choices=("sealed", "archive"), required=True)
    for added in (read, tail_command):
        added.add_argument("--player-log", required=True, help="glob of the player's log files")
        added.add_argument("--archive", required=True, help="root of the archive")
    for added in (read, dead, playback, tail_command):
        added.add_argument("--ledger", action="append", required=True)
        added.add_argument("--wait", type=float, default=0, help="seconds")

    hold = command("hold", run_hold)
    hold.add_argument("--until", required=True, help="file")

    archived = command("archived", run_archived, client=False)
    archived.add_argument("--archive", required=True)
    archived.add_argument("--count", type=int, required=True)
    archived.add_argument("--wait", type=float, default=0, help="seconds")
    return parser.parse_args()


if __name__ == "__main__":
    arguments = parse_args()
    try:
        sys.exit(arguments.run(arguments))
    except (OSError, RuntimeError, ValueError, KeyError) as error:
        print("%s: %s" % (type(error).__name__, error))
        sys.exit(1)
