# ChronoLog clients and checker for event_filter_test.sh.
#
# Every check compares what a filtered read returned with what a plain matcher
# in this file, matches(), keeps of the unfiltered read. matches() follows the
# documented rules for a filter (EventPredicate in the client API docs) and
# uses nothing of ChronoLog, so an error in the servers' matcher is not
# repeated here. The unfiltered read itself is compared with the writers' ledgers.
#
# The events and the filters come from --seed alone. Only the times and client
# ids that the filters on event ids name differ from run to run.
#
# A command ends with 0 when its checks pass, 1 when one fails, and 2 when it
# could not do its work.
#
# The script drives several of these commands at once. They take their
# start from files that it writes: --go holds the start of the time line in
# seconds, and the other files only have to exist.
#
# Run with the install tree's module:
#   PYTHONPATH=$WORK_DIR/lib LD_LIBRARY_PATH=$WORK_DIR/lib python3 this_file

import argparse
import base64
import collections
import datetime
import glob
import itertools
import json
import os
import random
import re
import sys
import threading
import time

from event_fields_probe import (CL_ERR_PARTIAL_RESULT, CL_SUCCESS, NS, acquire, compare, describe, identity, leave,
                                load_client, load_ledgers, player_lines, save_ledger, seen_row, wrong)

CL_ERR_RPC_CAPACITY = -24
SCAN_LIMIT = 262144  # events a filtered tail call looks at in the archive before it may stop
READERS = 2  # reads at a time; the player runs no more than two

# ---------------------------------------------------------------- filters ----
# A filter is a dict with the keys of the Python client. A condition of link_to
# is [type, target], one of them None when it is not given, and a target is
# [chronicle, story, time, client id, index].


def matches(predicate, row):
    """Every condition given must hold. An empty list or dict gives none. A field the event lacks matches nothing."""
    if predicate.get("kinds") and (not row["kind"] or row["kind"] not in predicate["kinds"]):
        return False
    if predicate.get("actors") and (not row["actor"] or row["actor"] not in predicate["actors"]):
        return False
    for key, value in predicate.get("attributes", {}).items():
        if key not in row["attributes"] or row["attributes"][key] != value:
            return False
    for link_type, target in predicate.get("link_to", []):
        # type and target must hold on the same link
        if not any((link_type is None or link[0] == link_type) and (target is None or link[1:] == target)
                   for link in row["links"]):
            return False
    if predicate.get("event_ids") and identity(row) not in predicate["event_ids"]:
        return False
    return True


def keep(predicate, rows):
    return [row for row in rows if matches(predicate, row)]


def show(predicate):
    """A filter for a message, in at most 200 characters."""
    if predicate is None:
        return "no filter"
    ids = predicate.get("event_ids", ())
    text = json.dumps(dict(predicate, event_ids="%d ids" % len(ids)) if ids else predicate, ensure_ascii=False)
    return text if len(text) <= 200 else text[:197] + "..."


def native(module, predicate):
    """The filter as the Python client takes it."""
    out = dict(predicate)
    if "actors" in out and len(out["actors"]) == 1:
        out["actors"] = out["actors"][0]  # one actor may be given as a str
    if "link_to" in out:
        out["link_to"] = [link_type if target is None else
                          module.EventId(*target) if link_type is None else
                          module.EventLink(link_type, module.EventId(*target))
                          for link_type, target in out["link_to"]]
    return out


# ---------------------------------------------------------- random events ----
# Values that differ in little: matching is byte for byte, without folding or
# normalization, and an attribute with an empty value is not a missing one.

KINDS = ["failure", "Failure", "failure ", "job", "note", "\u00e9chec", "e\u0301chec"]
ACTORS = ["agent-1", "agent-10", "agent-2", "Agent-1", "sched\u00fcler", "a" * 256]
ATTRIBUTES = {
    "error": ["out_of_memory", "time_limit", "oom", ""],
    "app": ["ior", "IOR", "lammps", "vasp", "wrf"],
    "exit_code": ["0", "00", "137"],
    "partition": ["cpu", "gpu", "gpu "],
    "\u952e": ["\u503c", "\0", "x" * 300],
}
TYPES = ["replaces", "caused_by", "related"]
# Targets that differ from the first one in one component each, and two others.
TARGETS = [["Runs", "main", 1_700_000_000_000_000_000, 7, 3], ["runs", "main", 1_700_000_000_000_000_000, 7, 3],
           ["Runs", "main2", 1_700_000_000_000_000_000, 7, 3], ["Runs", "main", 1_700_000_000_000_000_001, 7, 3],
           ["Runs", "main", 1_700_000_000_000_000_000, 2**63 + 7, 3], ["Runs", "main", 1_700_000_000_000_000_000, 7, 4],
           ["Runs", "a/b.c", 1, 0, 0], ["\u00dcn", "\u00ef", 2**64 - 1, 2**64 - 1, 2**32 - 1]]


def pair_conditions(phase):
    """Two link conditions of a phase. The first writer sends one event that meets both and two that meet one each."""
    return [["related", ["Pair", phase, 1, 1, 1]], ["related", ["Pair", phase, 1, 1, 2]]]


def random_fields(rng):
    fields = {"kind": "", "actor": "", "attributes": {}, "links": []}
    if rng.random() < 0.12:
        return fields
    if rng.random() < 0.85:
        fields["kind"] = rng.choice(KINDS)
    if rng.random() < 0.8:
        fields["actor"] = rng.choice(ACTORS)
    fields["attributes"] = {key: rng.choice(values) for key, values in ATTRIBUTES.items() if rng.random() < 0.5}
    for _ in range(rng.choice([0, 0, 1, 2, 3])):
        fields["links"].append([rng.choice(TYPES)] + rng.choice(TARGETS))
    return fields


def phase_events(seed, writer, phase, count):
    """The fields and records a writer sends in one phase."""
    rng = random.Random("%s %s %s" % (seed, writer, phase))
    out = []
    for n in range(count):
        fields = random_fields(rng)
        if writer == "a" and n < 3:
            first, second = ([link_type] + target for link_type, target in pair_conditions(phase))
            fields["links"] = [[first, second], [first], [second]][n]
        # not UTF-8, so that a record is compared as the bytes it is
        record = ("%s %s %d " % (writer, phase, n)).encode() + b"\xff\0" + rng.randbytes(rng.randint(0, 200))
        out.append((record, fields))
    return out


# --------------------------------------------------------- random filters ----


def with_fields(rng, rows, usable):
    """A random event that has the fields a filter is about to take from it."""
    while True:
        row = rng.choice(rows)
        if usable(row):
            return row


def one_kind(rng, rows):
    return {"kinds": [with_fields(rng, rows, lambda row: row["kind"])["kind"]]}


def some_kinds(rng, rows):
    return {"kinds": rng.sample(KINDS, rng.randint(2, 4))}


def one_actor(rng, rows):
    return {"actors": [with_fields(rng, rows, lambda row: row["actor"])["actor"]]}


def some_actors(rng, rows):
    return {"actors": rng.sample(ACTORS, rng.randint(2, 4))}


def attributes(count):
    def make(rng, rows):
        row = with_fields(rng, rows, lambda row: len(row["attributes"]) >= count)
        return {"attributes": {key: row["attributes"][key] for key in rng.sample(sorted(row["attributes"]), count)}}
    return make


def wrong_value(rng, rows):
    """Keys that events have, one of them with a value no event has under it."""
    predicate = attributes(2)(rng, rows)
    key = rng.choice(sorted(predicate["attributes"]))
    predicate["attributes"][key] = rng.choice(["missing", ATTRIBUTES[key][0] + " ", ATTRIBUTES[key][0][:-1]])
    return predicate


def link_condition(rng, rows, parts):
    link = rng.choice(with_fields(rng, rows, lambda row: row["links"])["links"])
    return [link[0] if "type" in parts else None, link[1:] if "target" in parts else None]


def link(*parts):
    return lambda rng, rows: {"link_to": [link_condition(rng, rows, parts)]}


def two_links(rng, rows):
    """Two conditions of different shapes that some event meets with two of its links."""
    row = with_fields(rng, rows, lambda row: len(row["links"]) >= 2)
    first, second = rng.sample(row["links"], 2)
    return {"link_to": rng.choice([[[first[0], first[1:]], [second[0], second[1:]]],
                                   [[first[0], None], [None, second[1:]]]])}


def planted_pair(phase):
    return lambda rng, rows: {"link_to": pair_conditions(phase)}


def event_ids(rng, rows):
    """Ids of events, and as many that differ from one of them in one component."""
    ids = [identity(row) for row in rng.sample(rows, rng.randint(1, 100))]
    near = [(event_time + (part == 0), client ^ (part == 1), index + (part == 2))
            for (event_time, client, index), part in ((one, rng.randrange(3)) for one in ids)]
    return {"event_ids": ids + near}


def ids_and_kinds(rng, rows):
    return {"event_ids": [identity(row) for row in rng.sample(rows, 200)], "kinds": rng.sample(KINDS, 3)}


def together(*makers):
    def make(rng, rows):
        predicate = {}
        for maker in makers:
            predicate.update(maker(rng, rows))
        return predicate
    return make


def all_five(rng, rows):
    """Conditions of every key, taken from one event."""
    row = with_fields(rng, rows, lambda row: row["kind"] and row["actor"] and row["attributes"] and row["links"])
    key = rng.choice(sorted(row["attributes"]))
    others = [identity(other) for other in rng.sample(rows, 50)]
    return {"kinds": sorted({row["kind"], rng.choice(KINDS)}), "actors": [row["actor"]],
            "attributes": {key: row["attributes"][key]}, "link_to": [[row["links"][0][0], None]],
            "event_ids": others + [identity(row)]}


def no_condition(rng, rows):
    return {"kinds": [], "attributes": {}, "link_to": []}


RECIPES = [(one_kind, 5), (some_kinds, 5), (one_actor, 4), (some_actors, 4), (attributes(1), 5), (attributes(2), 4),
           (wrong_value, 2), (link("type"), 2), (link("target"), 4), (link("type", "target"), 5), (two_links, 3),
           (planted_pair("archive"), 1), (planted_pair("retained"), 1), (planted_pair("open"), 1), (event_ids, 3),
           (ids_and_kinds, 2), (together(some_kinds, some_actors), 3), (together(some_kinds, attributes(1)), 2),
           (together(some_actors, link("type")), 2), (all_five, 1), (no_condition, 1)]


def random_filters(seed, rows):
    """The filters, in a random order. rows is sorted by writer and number, so that a seed gives the same ones."""
    rng = random.Random("%s filters" % seed)
    filters = [maker(rng, rows) for maker, count in RECIPES for _ in range(count)]
    rng.shuffle(filters)
    return filters


def filter_problems(filters, rows, least_some):
    """What the filters lack to find an error in a matcher, and how many match none, some and all events."""
    found = [len(keep(predicate, rows)) for predicate in filters]
    spread = {"none": sum(1 for count in found if count == 0), "all": sum(1 for count in found if count == len(rows))}
    spread["some"] = len(filters) - spread["none"] - spread["all"]
    given = [{key for key, value in predicate.items() if value} for predicate in filters]
    problems = []
    if spread["some"] < least_some:
        problems.append("only %d filters match some events and not all" % spread["some"])
    for key in ("kinds", "actors", "attributes", "link_to", "event_ids"):
        if not any(keys == {key} for keys in given):
            problems.append("no filter has %s alone" % key)
        if not any(len(predicate.get(key, ())) > 1 for predicate in filters):
            problems.append("no filter has several values under %s" % key)
    for least in (2, 3):
        if not any(len(keys) >= least for keys in given):
            problems.append("no filter has %d keys together" % least)
    pairs, apart_on_links, value_only_wrong = 0, 0, 0
    for predicate in filters:
        conditions = predicate.get("link_to", [])
        if len(conditions) == 2:
            held = [[bool(keep({"link_to": [condition]}, [row])) for condition in conditions] for row in rows]
            pairs += held.count([True, True]) == 1 and held.count([True, False]) >= 1 and held.count([False, True]) >= 1
        for link_type, target in conditions:
            if link_type is not None and target is not None:
                apart_on_links += any(matches({"link_to": [[link_type, None], [None, target]]}, row) and
                                      not matches({"link_to": [[link_type, target]]}, row) for row in rows)
        if predicate.get("attributes") and not keep(predicate, rows):
            value_only_wrong += any(all(key in row["attributes"] for key in predicate["attributes"]) for row in rows)
    if not pairs:
        problems.append("no two link conditions that one event meets together and two events apart")
    if not apart_on_links:
        problems.append("no link condition whose type and target an event has on two links")
    if not value_only_wrong:
        problems.append("no attribute condition with a key that events have and a value they do not")
    return problems, spread


# ------------------------------------------------------------------ files ----


def wait_for(path, seconds):
    """What the script wrote to a file, once it is there."""
    deadline = time.monotonic() + seconds
    while not os.path.exists(path):
        if time.monotonic() >= deadline:
            raise RuntimeError("%s did not appear in %d s" % (os.path.basename(path), seconds))
        time.sleep(0.02)
    with open(path) as handle:
        return handle.read()


def sleep_until(wall_ns):
    while time.time_ns() < wall_ns:
        time.sleep(min(0.02, max(0, wall_ns - time.time_ns()) / NS))


def stopped(pid):
    """Whether every thread of a process is stopped (state T). A process that is gone is not."""
    states = set()
    for path in glob.glob("/proc/%d/task/*/status" % pid):
        try:
            with open(path) as handle:
                states.update(line.split()[1] for line in handle if line.startswith("State:"))
        except OSError:
            continue  # this thread has ended
    return states == {"T"}


def load_phases(paths, phases, seconds):
    """The ledger lines of these phases, once every writer has saved them, sorted by writer and number."""
    deadline = time.monotonic() + seconds
    while True:
        rows = load_ledgers([path for path in paths if os.path.exists(path)])
        saved = collections.Counter(phase for phase, _writer in {(row["phase"], row["writer"]) for row in rows})
        if all(saved[phase] == len(paths) for phase in phases):
            rows = [row for row in rows if row["phase"] in phases]
            return sorted(rows, key=lambda row: (row["writer"], phases.index(row["phase"]), row["n"]))
        if time.monotonic() >= deadline:
            raise RuntimeError("the writers did not finish %s" % ", ".join(phases))
        time.sleep(0.05)


def archived_ranges(root, chronicle, story):
    """How many events the manifest records for each start time of the story's archive files."""
    out = collections.Counter()
    for path in glob.glob(os.path.join(root, "%manifest", "*.log")):
        with open(path, errors="replace") as handle:
            for line in handle:
                try:
                    entry = json.loads(line)
                except ValueError:
                    continue
                if entry.get("op") == "publish" and (entry["chronicle"], entry["story"]) == (chronicle, story):
                    out[int(entry["start"])] += int(entry["events"])
    return sorted(out.items())


REPLAY_LINE = re.compile(r"^\[([^]]+)\] .*\] query_id \d+ .* range (\d+)-(\d+) keepers (\d+) hot_boundary (\d+) "
                         r"hot_events (\d+) ")
Served = collections.namedtuple("Served", "keepers boundary hot made")


def served(pattern, ranges, seconds=3):
    """What the player logged for the replays of these ranges. Each replay has an end of its own, so a line is that
    replay's. boundary is where the archive ends and the keepers begin, and hot is how many events came from keepers.
    made is the time of the line: the keepers have answered by then, and the archive has not been read yet."""
    deadline = time.monotonic() + seconds
    while True:
        found = {}
        for line in player_lines(pattern):
            match = REPLAY_LINE.search(line) if "hot_boundary" in line else None
            if match:
                numbers = [int(number) for number in match.groups()[1:]]
                logged = datetime.datetime.strptime(match.group(1), "%Y-%m-%d %H:%M:%S.%f").timestamp()
                # the end of the logged millisecond
                found[tuple(numbers[:2])] = Served(*numbers[2:], (round(logged * 1000) + 1) * 10**6)
        missing = [one for one in ranges if one not in found]
        if not missing:
            return found
        if time.monotonic() >= deadline:
            raise RuntimeError("the player's log has no line for %d of %d replays" % (len(missing), len(ranges)))
        time.sleep(0.1)


# ----------------------------------------------------------------- writes ----


def append(module, handle, record, fields):
    """Appends one event and gives its ledger line. A client with many threads has no room for a call at times. Such an
    event was not sent, and is tried again."""
    links = [module.EventLink(one[0], module.EventId(*one[1:])) for one in fields["links"]]
    deadline = time.monotonic() + 10
    while True:
        result = handle.append_event(record, fields["kind"], fields["actor"], fields["attributes"], links)
        if (int(result.status), result.outcome.name) != (CL_ERR_RPC_CAPACITY, "NotSubmitted"):
            break
        if time.monotonic() >= deadline:
            break
        time.sleep(0.001)
    if int(result.status) != CL_SUCCESS or result.outcome.name != "Acknowledged" or not result.timestamp:
        raise RuntimeError("append_event returned %d, %s" % (int(result.status), result.outcome.name))
    return dict(fields, record=base64.b64encode(record).decode(), time=int(result.timestamp),
                index=int(result.event_index), ack_ns=time.time_ns())


def run_write(args):
    """Writes each phase at its offset from the start of the time line, and saves the ledger after each."""
    module, client = load_client(args.config)
    handle = acquire(client, args, create=True)
    client_id = int(client.client_id())
    phases = [(name, int(offset), int(count)) for name, offset, count in (one.split(":") for one in args.phase)]
    events = {name: phase_events(args.seed, args.writer, name, count) for name, _offset, count in phases}
    start = int(wait_for(args.go, args.wait)) * NS
    rows, late = [], []
    for name, offset, _count in phases:
        sleep_until(start + offset * NS + NS // 5)
        for n, (record, fields) in enumerate(events[name]):
            row = append(module, handle, record, fields)
            row.update(writer=args.writer, phase=name, n=n, client_id=client_id)
            rows.append(row)
        if rows[-1]["time"] >= start + (offset + args.chunk) * NS:
            late.append(name)
        save_ledger(args.ledger, rows)
    leave(client, args)
    print("%d events acknowledged%s" % (len(rows), "; past the end of their chunk: " + ", ".join(late) if late else ""))
    return 1 if late else 0


def run_bulk(args):
    """Several threads write --count events as fast as they can, then --last more in the first chunk of the time
    line, so that these are in archive files of a later start time. The ledger has only the few of another kind."""
    module, client = load_client(args.config)
    handle = acquire(client, args, create=True)
    client_id = int(client.client_id())
    plain = {"kind": "bulk", "actor": "bulk-" + args.writer, "attributes": {"part": args.writer}, "links": []}
    marked, errors, lock = [], [], threading.Lock()

    def write(thread, name, count):
        try:
            for n in range(count):
                mark = thread == 0 and n in (0, count - 1)
                row = append(module, handle, b"b" * 100, dict(plain, kind="marked") if mark else plain)
                if mark:
                    with lock:
                        marked.append(dict(row, client_id=client_id, writer=args.writer, phase=name, n=n))
        except RuntimeError as error:
            errors.append(str(error))

    def burst(name, count):
        started = time.monotonic()
        threads = [threading.Thread(target=write, args=(thread, name, count // args.threads))
                   for thread in range(args.threads)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        if errors:
            raise RuntimeError(errors[0])
        return time.monotonic() - started

    seconds = burst("burst", args.count)
    print("BURST %d events in %.1f s" % (args.count, seconds), flush=True)
    start = int(wait_for(args.go, args.wait)) * NS
    sleep_until(start + NS // 5)
    burst("last", args.last)
    save_ledger(args.ledger, marked)
    leave(client, args)
    print("%d events acknowledged, the first %d in %.1f s" % (args.count + args.last, args.count, seconds))
    return 0


def run_write_live(args):
    """Writes --count events evenly over --seconds."""
    module, client = load_client(args.config)
    handle = acquire(client, args, create=True)
    client_id = int(client.client_id())
    start, rows = time.time_ns(), []
    for n, (record, fields) in enumerate(phase_events(args.seed, args.writer, "live", args.count)):
        sleep_until(start + n * args.seconds * NS // args.count)
        rows.append(dict(append(module, handle, record, fields), client_id=client_id, writer=args.writer, n=n))
    save_ledger(args.ledger, rows)
    leave(client, args)
    print("%d events acknowledged in %.1f s" % (len(rows), (rows[-1]["ack_ns"] - start) / NS))
    return 0


# ------------------------------------------------------------------ reads ----


def admitted(call, seconds=30):
    """A read's reply. The client and the player each refuse a read above their two at a time at once, also while
    an ended one is not cleaned up yet, so such a read is sent again."""
    deadline = time.monotonic() + seconds
    while True:
        reply = call()
        if int(reply[0]) != CL_ERR_RPC_CAPACITY or time.monotonic() >= deadline:
            return reply
        time.sleep(0.002)


class Story:
    """A client that holds one story."""

    def __init__(self, args):
        self.args = args
        self.module, self.client = load_client(args.config)
        acquire(self.client, args, create=True)

    def replay(self, start, end, predicate=None):
        given = None if predicate is None else native(self.module, predicate)
        begun = 0

        def send():
            nonlocal begun
            begun = time.time_ns()  # of the last try, the one that got the reply
            return self.client.ReplayStoryInfo(self.args.chronicle, self.args.story, start, end, given)

        status, events, complete_through, holding = admitted(send)
        return {"status": int(status), "events": events, "start": start, "end": end, "begun": begun,
                "complete_through": int(complete_through), "holding": named(holding)}

    def tail_page(self, position, page, predicate):
        return admitted(lambda: self.client.TailStory(self.args.chronicle, self.args.story, position, page,
                                                      native(self.module, predicate)))

    def leave(self):
        """The release of a story's last holder needs the grapher, so --release says when that one runs again. How long
        that takes is up to the other checks. The script ends a probe that waits for too long."""
        if self.args.release:
            wait_for(self.args.release, float("inf"))
        leave(self.client, self.args)


def side_by_side(jobs):
    """The results of these calls, in their order, READERS at a time."""
    results, errors, lock, left = [None] * len(jobs), [], threading.Lock(), iter(enumerate(jobs))

    def work():
        while not errors:
            with lock:
                number, job = next(left, (None, None))
            if job is None:
                return
            try:
                results[number] = job()
            except Exception as error:  # raised again below, in the caller's thread
                errors.append(error)

    threads = [threading.Thread(target=work) for _ in range(READERS)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    if errors:
        raise errors[0]
    return results


def rows_of(events):
    return [seen_row(event) for event in events]


def named(holding):
    """holding_back as (keeper, name of the reason)."""
    return [(keeper, reason.name) for keeper, reason in holding]


def only_claims(holding, addresses):
    """Whether holding_back names one or more of the story's keepers, each once, and all for what they claim. Then no
    keeper failed to answer or sent only a part."""
    known = [address for keeper, reason in holding for address in addresses if address in keeper and reason == "CLAIM"]
    return 0 < len(known) == len(set(known)) == len(holding)


def tail_problem(reply, position, page, wanted, least, args):
    """What is wrong with the size, status, frontier or holding_back of a tail call from this position, or None. wanted
    has all events that match, and the keepers have sealed every chunk before least.

    So the frontier is least or later. It is the end of a sealed chunk, and no chunk is sealed before --late seconds
    after its end. A keeper that has more matches after the position than fit in a page sends one page of them. Then the
    last of these is the frontier, and the keeper is named as truncated."""
    now = time.time_ns()
    status, events, info = reply
    holding = named(info.holding_back)
    after = (position.time, position.client_id, position.index) if position.has_id else (position.time, -1, -1)
    sent = [row["time"] for row in wanted if after < identity(row) and row["time"] <= info.frontier]
    if any(reason == "TRUNCATED" for _keeper, reason in holding):
        reached = len(sent) >= page and max(sent) == info.frontier
        holding = [(keeper, "CLAIM" if reason == "TRUNCATED" else reason) for keeper, reason in holding]
    else:
        reached = info.frontier >= least and info.frontier % (args.chunk * NS) == 0
    if (int(status) == CL_SUCCESS and len(events) <= page and reached and only_claims(holding, args.keeper) and
            info.next.time <= info.frontier <= now - args.late * NS):
        return None
    return "status %d, %d events in a page of %d, next %d, frontier %d with %d matches before it, held back by %s" % (
        int(status), len(events), page, info.next.time, info.frontier, len(sent), named(info.holding_back))


def coverage(reply):
    """Status, complete_through and holding_back. Each replay has an end of its own, so its end is called that."""
    through = "end" if reply["complete_through"] == reply["end"] else reply["complete_through"]
    return reply["status"], through, reply["holding"]


def exact(expected, events):
    """What differs between the wanted events and a reply, or None: identity, record and fields, each event once."""
    result = compare(expected, rows_of(events))
    return describe(result) if wrong(result) or result["missing"] else None


def verdict(check, problems, text):
    print("check %d: %s: %s" % (check, "FAIL" if problems else "PASS", "; ".join(problems[:4] + [text])), flush=True)
    return bool(problems)


# --------------------------------------------------------- checks 1 and 2 ----


class Compared:
    """The filtered reads of one story and the unfiltered one they are compared with."""

    def __init__(self, args):
        self.args = args
        self.story = Story(args)
        self.start = int(wait_for(args.go, args.wait)) * NS
        # The time line has nothing after this. The range is closed: its end does not move with the clock.
        self.end = self.start + args.end * NS
        self.sequence = itertools.count(1)
        self.claims = []  # what holding_back may be: both keepers, or one of them
        self.problems = {1: [], 2: []}

    def replay(self, predicate=None, start=None, end=None):
        """Each replay gets an end of its own, a few ns later, by which its line in the player's log is found."""
        return self.story.replay(start or self.start, (end or self.end) + next(self.sequence), predicate)

    def log_of(self, reply):
        key = (reply["start"], reply["end"])
        return served(self.args.player_log, [key])[key]

    def settle(self):
        """Waits until the archive phase is recorded in the manifest, the watermark is past it, and the keeper with
        the short visibility delay no longer returns it. The other keeper goes on doing so."""
        rows = load_phases(self.args.ledger, ["archive", "retained"], self.args.wait)
        count = collections.Counter(row["phase"] for row in rows)
        end = max(row["time"] for row in rows) + 1  # the last phase may have begun
        deadline = self.start + self.args.settle_by * NS
        while True:
            archived = sum(events for _start, events in archived_ranges(self.args.archive, self.args.chronicle,
                                                                         self.args.story))
            line = self.log_of(self.replay(end=end))
            both = line.hot - count["retained"]
            text = "%d of %d events archived, %d of them also from a keeper" % (archived, count["archive"], both)
            if archived == count["archive"] and 0 < both < archived:
                print("SETTLED " + text, flush=True)
                return
            if time.time_ns() >= deadline:
                raise RuntimeError("not settled in time: " + text)
            time.sleep(0.2)

    def state(self, reply):
        """Where the story's events are, from an unfiltered replay and the manifest. The filtered reads between two
        replays that agree on it found the events in the same places: with the grapher stopped nothing is archived
        and the watermark does not move. complete_through is past the second phase, so that one is sealed."""
        line = self.log_of(reply)
        archived = sum(events for _start, events in archived_ranges(self.args.archive, self.args.chronicle,
                                                                     self.args.story))
        by_phase = {phase: [row["time"] for row in self.rows if row["phase"] == phase] for phase in self.args.phases}
        both = line.hot - len(by_phase["retained"]) - len(by_phase["open"])
        good = (archived == len(by_phase["archive"]) and max(by_phase["archive"]) < line.boundary and
                line.boundary <= min(by_phase["retained"]) and 0 < both < archived and
                max(by_phase["retained"]) < reply["complete_through"] and line.keepers == len(self.args.keeper))
        return good, (archived, line.boundary, both)

    def baseline(self):
        """The unfiltered replay, as soon as it has every event, compared with the ledgers."""
        deadline = time.monotonic() + 10
        while True:
            reply = self.replay()
            result = compare(self.rows, rows_of(reply["events"]))
            if reply["status"] != CL_SUCCESS or wrong(result):
                raise RuntimeError("wrong unfiltered replay: status %d, %s" % (reply["status"], describe(result)))
            if not result["missing"]:
                break
            if time.monotonic() >= deadline:
                raise RuntimeError("incomplete unfiltered replay: " + describe(result))
            time.sleep(0.05)
        phase_of = {identity(row): row["phase"] for row in self.rows}
        # From here on the events are the ones that were read.
        self.rows_read = [dict(row, phase=phase_of[identity(row)]) for row in rows_of(reply["events"])]
        good, self.places = self.state(reply)
        if not good:
            raise RuntimeError("the events are not where they should be: %d archived, boundary %d, %d in both, "
                               "complete through %d" % (self.places + (reply["complete_through"],)))
        return reply

    def check_replays(self, filters, first):
        """Check 1 for replays, and check 2. An unfiltered replay goes before every ten filtered ones, and one after
        all of them."""
        predicates = []
        for begin in range(0, len(filters), 10):
            predicates += [None] + filters[begin:begin + 10]
        replies = [first] + side_by_side([lambda predicate=predicate: self.replay(predicate)
                                          for predicate in predicates[1:]]) + [self.replay()]
        predicates.append(None)
        found = served(self.args.player_log, [(reply["start"], reply["end"]) for reply in replies])
        lines = [found[(reply["start"], reply["end"])] for reply in replies]
        open_from = min(row["time"] for row in self.rows if row["phase"] == "open")
        seen = collections.Counter()
        for predicate, reply, line in zip(predicates, replies, lines):
            wanted = keep(predicate or {}, self.rows_read)
            difference = exact(wanted, reply["events"])
            if difference or reply["status"] != CL_SUCCESS:
                self.problems[1].append("replay with %s: status %d, %s" % (show(predicate), reply["status"],
                                                                         difference or "all events"))
            if predicate is None:
                good, places = self.state(reply)
                if not good or places != self.places:
                    self.problems[1].append("the events moved during the replays")
                continue
            by_phase = collections.Counter(row["phase"] for row in wanted)
            # Keepers must send matches only. Some of the archived ones come from a keeper too.
            both = line.hot - by_phase["retained"] - by_phase["open"]
            if not 0 <= both <= by_phase["archive"]:
                self.problems[1].append("replay with %s: %d events from keepers for %s" % (
                    show(predicate), line.hot, dict(by_phase)))
            # The keepers' floor and watermark come from all events, not from the matches.
            if line.boundary != self.places[1]:
                self.problems[2].append("replay with %s: the keepers begin at %d, not at %d as without a filter" % (
                    show(predicate), line.boundary, self.places[1]))
            seen["filtered"] += 1
            seen["both"] += both > 0
            if reply["complete_through"] <= open_from:
                seen["open"] += 1
                seen["everywhere"] += len(by_phase) == len(self.args.phases)
        self.check_coverage(predicates, replies, lines, seen)
        if seen["open"] < self.args.least_open:
            self.problems[1].append("only %d replays were made while the last chunk was open" % seen["open"])
        for key in ("everywhere", "both"):
            if not seen[key]:
                self.problems[1].append("no replay has matches %s" % (
                    "in all three places" if key == "everywhere" else "both from a keeper and from the archive"))
        return seen

    def claim(self, reply, made):
        """How far the keepers had sealed the story when they answered this reply, as a pair that only grows, and
        whether its coverage can be that of the time when it was made.

        A keeper claims everything up to the end of the last chunk it has sealed. It seals a chunk --late seconds
        after the chunk's end, or up to a second later, because it looks once a second. complete_through is the lower
        claim of the two keepers, cut at the end of the replay, and holding_back names the keepers that have it: both,
        or, while only the other one has sealed the next chunk, one."""
        through, chunk = reply["complete_through"], self.args.chunk * NS
        sealed = -(-through // chunk) * chunk
        one = len(reply["holding"]) == 1
        good = (reply["status"] == CL_SUCCESS and reply["holding"] in self.claims and
                through in (sealed, reply["end"]) and sealed + one * chunk + self.args.late * NS <= made)
        # Past its end a replay does not show how often the keepers went from one to both.
        return (sealed, one and through != reply["end"]), good

    def check_coverage(self, predicates, replies, lines, seen):
        """Check 2 for replays of the whole range, with and without a filter. Each has the coverage of the time when
        it was made, by the rule of claim(), and none is behind one that was made before it was asked for. So between
        two unfiltered replays that agree a filtered one has their coverage. Between two that do not, it has that of
        one of them, or the lower complete_through and only the keeper that has yet to seal the chunk."""
        self.know_keepers(reply for predicate, reply in zip(predicates, replies) if predicate is None)
        states = [self.claim(reply, line.made) for reply, line in zip(replies, lines)]
        for n, (state, good) in enumerate(states):
            if not good:
                self.problems[2].append("replay with %s: %s, %.1f s after the start" % (
                    show(predicates[n]), self.show_coverage(replies[n]), (lines[n].made - self.start) / NS))
            before = [m for m, (other, possible) in enumerate(states)
                      if possible and other > state and lines[m].made < replies[n]["begun"]]
            if before:
                self.problems[2].append("replay with %s: %s, but %s earlier, with %s" % (
                    show(predicates[n]), self.show_coverage(replies[n]), self.show_coverage(replies[before[0]]),
                    show(predicates[before[0]])))
        seen["steps"] = len({state[0] for state, _good in states}) - 1
        seen["one"] = sum(predicate is not None and state[1] for predicate, (state, _good) in zip(predicates, states))

    def know_keepers(self, replies):
        """What holding_back may be, from unfiltered replies: most of them name both keepers, in the player's order."""
        both = max((reply["holding"] for reply in replies), key=len)
        if len(both) != len(self.args.keeper) or not only_claims(both, self.args.keeper):
            raise RuntimeError("no unfiltered replay is held back by the claims of all keepers, but by %s" % both)
        self.claims = [both] + [[one] for one in both]

    def show_coverage(self, reply):
        status, through, holding = coverage(reply)
        return "status %d, complete through %s, held back by %s" % (
            status, through if through == "end" else "T%+.1f s" % ((through - self.start) / NS), holding)

    def check_parts(self, parts, tries=3):
        """Check 2 for parts of the range that end before the first open chunk. The filtered and the unfiltered replay
        of a part are sent side by side. Both are complete, and they may differ only in this: one of them names a
        single keeper, because the other keeper has just sealed a later chunk. Such a pair is sent again at once."""
        agree = 0
        for predicate, start, end in parts:
            rows = [row for row in self.rows_read if start <= row["time"] < end]
            for _ in range(tries):
                pair = side_by_side([lambda: self.story.replay(start, end, predicate),
                                     lambda: self.story.replay(start, end)])
                difference = exact(keep(predicate, rows), pair[0]["events"]) or exact(rows, pair[1]["events"])
                if difference:
                    self.problems[1].append("replay of a part with %s: %s" % (show(predicate), difference))
                good = all(reply["status"] == CL_SUCCESS and reply["complete_through"] == end and
                           reply["holding"] in self.claims for reply in pair)
                if not good or pair[0]["holding"] == pair[1]["holding"]:
                    break
            if good and pair[0]["holding"] == pair[1]["holding"]:
                agree += 1
            else:
                self.problems[2].append("replay of a part with %s: %s; without a filter: %s" % (
                    show(predicate), self.show_coverage(pair[0]), self.show_coverage(pair[1])))
        return agree

    def wait_until_sealed(self, seconds):
        """Until the keepers have sealed every chunk of the time line, so that a tail gets past them."""
        deadline = max(time.time_ns(), self.end + self.args.late * NS) + seconds * NS
        while self.replay()["complete_through"] < self.end:
            if time.time_ns() >= deadline:
                raise RuntimeError("the last chunk is not sealed %d s after it could be" % seconds)
            time.sleep(0.2)

    def tail(self, predicate, wanted, archive_page, keeper_page):
        """Read a filtered tail from the start of the story past its last event. Stop early if the tail
        returns more events than the expected matches in wanted."""
        position, got, calls = self.story.module.TailPosition.FromStart(), [], 0
        deadline = time.monotonic() + 60
        while position.time < self.end and len(got) <= len(wanted):
            if time.monotonic() >= deadline:
                return got, calls, "it is at %r after 60 s" % position
            page = archive_page if position.time < self.places[1] else keeper_page
            _status, events, info = reply = self.story.tail_page(position, page, predicate)
            calls += 1
            got += rows_of(events)
            problem = tail_problem(reply, position, page, wanted, self.end, self.args)
            if problem:
                return got, calls, "call %d: %s" % (calls, problem)
            if info.next == position:
                time.sleep(0.1)
            position = info.next
        return got, calls, None

    def check_tails(self, filters):
        """Check 1 for tails. Use one archive page for most filters and aim for three for every tenth
        filter to exercise archive pagination. Use smaller pages once the tail reaches the keepers."""
        rng = random.Random("%s pages" % self.args.seed)
        jobs = []
        for number, predicate in enumerate(filters):
            wanted = keep(predicate, self.rows_read)
            archived = sum(1 for row in wanted if row["phase"] == "archive")
            page = max(1, archived // 3) if number % 10 == 0 else max(500, archived)
            jobs.append(lambda predicate=predicate, wanted=wanted, page=page, small=rng.choice([25, 100, 400]):
                        self.tail(predicate, wanted, page, small))
        calls = 0
        for predicate, (got, pages, problem) in zip(filters, side_by_side(jobs)):
            calls += pages
            result = compare(keep(predicate, self.rows_read), got)
            if problem or wrong(result) or result["missing"]:
                self.problems[1].append("tail with %s: %s" % (show(predicate), "; ".join(
                    [describe(result)] + ([problem] if problem else []))))
        return calls


def run_compare(args):
    """Checks 1 and 2."""
    args.phases = ["archive", "retained", "open"]
    reads = Compared(args)
    reads.settle()
    grapher = int(wait_for(args.frozen, args.wait))
    if not stopped(grapher):
        raise RuntimeError("the grapher is not stopped")
    # Before the first replay, because the last chunk does not stay open for long.
    rows = reads.rows = load_phases(args.ledger, args.phases, args.wait)
    filters = random_filters(args.seed, rows)
    reads.problems[1], spread = filter_problems(filters, rows, args.least_some)
    first = reads.baseline()
    seen = reads.check_replays(filters, first)
    replays_done = time.time_ns()
    times = sorted(row["time"] for row in rows if row["phase"] != "open")
    rng = random.Random("%s parts" % args.seed)
    parts = []
    for predicate in rng.sample(filters, args.parts):
        parts.append((predicate, rng.choice(times[:len(times) // 3]), rng.choice(times[len(times) * 2 // 3:])))
    agree = reads.check_parts(parts)
    reads.wait_until_sealed(15)
    calls = reads.check_tails(filters)
    good, places = reads.state(reads.replay())
    if not good or places != reads.places:
        reads.problems[1].append("the events moved during the tails")
    if not stopped(grapher):
        for check in reads.problems:
            reads.problems[check].append("the grapher did not stay stopped")
    total = collections.Counter(row["phase"] for row in rows)
    print("seed %s: of %d filters, %d match none of the %d events, %d some and %d all" % (
        args.seed, len(filters), spread["none"], len(rows), spread["some"], spread["all"]))
    failed = verdict(1, reads.problems[1], "%d events (%d archived, %d of them also from a keeper; %d retained; %d "
                     "open); %d replays, %d of them with open chunks, %d with matches in all three places, %d with "
                     "matches from both a keeper and the archive; %d tails in %d calls" % (
                         len(rows), total["archive"], places[2], total["retained"], total["open"], seen["filtered"],
                         seen["open"], seen["everywhere"], seen["both"], len(filters), calls))
    failed |= verdict(2, reads.problems[2], "coverage of %d filtered replays among unfiltered ones while %d chunks "
                      "sealed, %d of them between the seals of the two keepers, and of %d parts of %d" % (
                          seen["filtered"], seen["steps"], seen["one"], agree, len(parts)))
    print("replays done %.1f s after the start" % ((replays_done - reads.start) / NS))
    reads.story.leave()
    return 1 if failed else 0


# ---------------------------------------------------------------- check 3 ----


def run_frozen(args):
    """Replays with a filter while a keeper is stopped, and after it goes on."""
    story = Story(args)
    start = int(wait_for(args.go, args.wait)) * NS
    end = start + args.end * NS
    predicate = {"kinds": KINDS[:4]}
    wait_for(args.frozen, args.wait)
    expected = keep(predicate, load_phases(args.ledger, ["archive", "retained", "open"], 1))
    problems = []
    # One after the other: the player fetches from two keepers at a time, for all its replays together, so a replay
    # beside one that waits for the stopped keeper gets nothing from the other keeper either.
    filtered, unfiltered = story.replay(start, end, predicate), story.replay(start, end)
    result = compare(expected, rows_of(filtered["events"]))
    missing = result["missing_ids"]
    if filtered["status"] != CL_ERR_PARTIAL_RESULT or wrong(result):
        problems.append("wrong reply with the keeper stopped")
    # The other keeper and the archive have the same events for both.
    kept = keep(predicate, rows_of(unfiltered["events"]))
    difference = exact(kept, filtered["events"])
    if difference or not kept:
        problems.append("of the matches in the unfiltered reply it has %s" % (difference or "none, as there are none"))
    if not missing:
        problems.append("nothing is missing, so the stopped keeper had no match of its own")
    elif filtered["complete_through"] > missing[0][0]:
        problems.append("complete_through is past a missing event")
    if not any(args.keeper[0] in keeper and reason == "NO_ANSWER" for keeper, reason in filtered["holding"]):
        problems.append("the stopped keeper is not named")
    if coverage(filtered) != coverage(unfiltered):
        problems.append("without a filter: %s" % (coverage(unfiltered),))
    stopped = "stopped: status %d, %s, held back by %s" % (filtered["status"], describe(result), filtered["holding"])
    print("FROZEN " + stopped, flush=True)
    wait_for(args.resumed, args.wait)
    deadline, tries = time.monotonic() + 15, 0
    while True:
        tries += 1
        reply = story.replay(start, end + tries, predicate)
        result = compare(expected, rows_of(reply["events"]))
        if wrong(result) or any(one[0] < reply["complete_through"] for one in result["missing_ids"]):
            problems.append("wrong reply after the keeper went on")
            break
        if reply["status"] == CL_SUCCESS and not result["missing"] and coverage(reply)[1] == "end":
            break
        if time.monotonic() >= deadline:
            problems.append("no complete reply after the keeper went on")
            break
        time.sleep(0.2)
    failed = verdict(3, problems, "%s; running again: status %d, %s, replay %d" % (stopped, reply["status"],
                                                                                 describe(result), tries))
    story.leave()
    return 1 if failed else 0


# ---------------------------------------------------------------- check 4 ----


def limit_stops(ranges):
    """The start times at which a filtered tail must stop when it finds nothing: it goes on to the next start time
    until it has looked at SCAN_LIMIT events."""
    stops, looked = [], 0
    for start, events in ranges:
        if looked >= SCAN_LIMIT:
            stops.append(start)
            looked = 0
        looked += events
    return stops


def scan(story, predicate, wanted, page, last):
    """Tails from the start of the story to its frontier, which is past the last event's time, or until there are more
    events than the wanted ones. Gives the events and, for each call, the time where it left the position."""
    position, got, calls = story.module.TailPosition.FromStart(), [], []
    deadline = time.monotonic() + 60
    while True:
        _status, events, info = reply = story.tail_page(position, page, predicate)
        got += rows_of(events)
        calls.append(int(info.next.time))
        problem = tail_problem(reply, position, page, wanted, last + 1, story.args)
        if problem:
            return got, calls, "call %d: %s" % (len(calls), problem)
        if info.next.time >= info.frontier or len(got) > len(wanted):
            return got, calls, None
        if info.next == position:
            return got, calls, "call %d did not move" % len(calls)
        if time.monotonic() >= deadline:
            return got, calls, "the frontier is not reached after %d calls" % len(calls)
        position = info.next


def run_scan(args):
    """Tails of the bulk story, one with a filter that matches nothing and one that matches the few marked events."""
    story = Story(args)
    # Only once the other checks are done: the archive reads of these tails would hold up theirs.
    wait_for(args.go, args.wait)
    # The grapher was stopped until now, and may have some of the last events still to write.
    deadline = time.monotonic() + 45
    while True:
        ranges = archived_ranges(args.archive, args.chronicle, args.story)
        archived, stops = sum(events for _start, events in ranges), limit_stops(ranges)
        if archived == args.count or time.monotonic() >= deadline:
            break
        time.sleep(0.2)
    text = "%d events in the archive at %d start times" % (archived, len(ranges))
    if archived != args.count or not stops:
        verdict(4, ["not the archive this check needs, which has %d events" % args.count], text)
        story.leave()
        return 1
    marked = load_ledgers(args.ledger)
    last = max(row["time"] for row in marked)
    # Every bulk event has the kind and the key.
    nothing = {"kinds": ["bulk"], "attributes": {"part": "none"}}
    (none, calls, problem), (few, _calls, other) = side_by_side([
        lambda: scan(story, nothing, [], 1000, last),
        lambda: scan(story, {"kinds": ["marked"]}, marked, 1000, last)])
    problems = [one for one in (problem, other) if one]
    if none:
        problems.append("%d events returned for a filter that matches nothing" % len(none))
    if calls[:len(stops)] != stops or len(calls) <= len(stops):
        problems.append("the calls stopped at %s, not first at %s" % (calls[:len(stops) + 1], stops))
    if calls[-1] <= last:
        problems.append("the tail ended before the last event")
    result = compare(marked, few)
    if wrong(result) or result["missing"]:
        problems.append("tail for the marked events: " + describe(result))
    failed = verdict(4, problems, "%s; a filter that matches nothing takes %d calls, %d of them stopped by the scan "
                     "limit; a filter for %d marked events finds %d" % (text, len(calls), len(stops), len(marked),
                                                                      len(few)))
    story.leave()
    return 1 if failed else 0


# ---------------------------------------------------------------- check 5 ----


def run_follow(args):
    """A StoryTail with a filter, from before the first event until it is past the last."""
    story = Story(args)
    rng = random.Random("%s follow" % args.seed)
    predicate = {"kinds": rng.sample(KINDS, 3)}
    page = 64
    follower = story.module.StoryTail(story.client, args.chronicle, args.story, max_events=page, poll_interval_ms=20,
                                      predicate=native(story.module, predicate))
    got, batches, rows, problems = [], [], None, []
    deadline = time.monotonic() + args.wait
    while True:
        status, events = follower.next(500)
        if len(events):
            got += rows_of(events)
            batches.append((time.time_ns(), len(events)))
        # The player has no room while two other reads run. The call is made again.
        if int(status) not in (CL_SUCCESS, CL_ERR_RPC_CAPACITY) or len(events) > page:
            problems.append("next returned %d with %d events in a page of %d" % (int(status), len(events), page))
            break
        if rows is None and os.path.exists(args.ledger[0]):
            rows = load_ledgers(args.ledger)
        if rows is not None and follower.position().time > rows[-1]["time"]:
            break
        if time.monotonic() >= deadline:
            problems.append("the tail did not pass the last event")
            break
    rows = rows or []
    expected = keep(predicate, rows)
    result = compare(expected, got)
    if wrong(result) or result["missing"]:
        problems.append(describe(result))
    during = sum(events for received, events in batches if rows and received < rows[-1]["ack_ns"])
    if not during:
        problems.append("no event was returned while the writer was writing")
    if not 0 < len(expected) < len(rows):
        problems.append("the filter matches %d of %d events" % (len(expected), len(rows)))
    failed = verdict(5, problems, "%d of %d events match, %d returned in %d batches, %d of them while the writer was "
                     "writing" % (len(expected), len(rows), len(got), len(batches), during))
    story.leave()
    return 1 if failed else 0


# ------------------------------------------------------------------- main ----


def parse_args():
    parser = argparse.ArgumentParser(description="Compare filtered reads with unfiltered ones filtered here")
    sub = parser.add_subparsers(dest="command", required=True)

    def command(name, run):
        added = sub.add_parser(name)
        added.set_defaults(run=run)
        added.add_argument("--config", required=True)
        added.add_argument("--chronicle", required=True)
        added.add_argument("--story", required=True)
        added.add_argument("--seed", default="1")
        added.add_argument("--wait", type=float, default=60, help="seconds to wait for a file or for events")
        added.add_argument("--release", help="file to wait for before the story is released")
        return added

    write = command("write", run_write)
    write.add_argument("--phase", action="append", required=True, help="name:offset in seconds:events")
    bulk = command("bulk", run_bulk)
    bulk.add_argument("--threads", type=int, required=True)
    bulk.add_argument("--last", type=int, required=True)
    live = command("write-live", run_write_live)
    live.add_argument("--seconds", type=int, required=True)
    for added in (bulk, live):
        added.add_argument("--count", type=int, required=True)
    for added in (write, bulk, live):
        added.add_argument("--writer", required=True)
        added.add_argument("--ledger", required=True)

    compared = command("compare", run_compare)
    compared.add_argument("--player-log", required=True, help="glob of the player's log files")
    compared.add_argument("--settle-by", type=int, required=True, help="seconds after the start of the time line")
    compared.add_argument("--least-some", type=int, required=True, help="filters that match some events, not all")
    compared.add_argument("--least-open", type=int, required=True, help="replays while the last chunk is open")
    compared.add_argument("--parts", type=int, required=True, help="replays of a part of the range")
    frozen = command("frozen", run_frozen)
    frozen.add_argument("--resumed", required=True, help="file that says that the keeper runs again")
    for added in (compared, frozen):
        added.add_argument("--end", type=int, required=True, help="end of the time line, seconds after its start")
        added.add_argument("--frozen", required=True,
                           help="file that says that the process is stopped; for compare it has the grapher's pid")
    scanned = command("scan", run_scan)
    scanned.add_argument("--count", type=int, required=True)
    for added in (compared, scanned):
        added.add_argument("--archive", required=True, help="root of the archive")
        added.add_argument("--late", type=int, required=True, help="the keepers' late bound in seconds")
    for added in (write, compared, scanned):
        added.add_argument("--chunk", type=int, required=True, help="length of a keeper's chunk in seconds")
    for added in (compared, frozen, scanned):
        added.add_argument("--keeper", action="append", required=True,
                           help="address of a keeper as holding_back names it: every keeper, or the stopped one")
    for added in (write, bulk, compared, frozen, scanned):
        added.add_argument("--go", required=True, help="file with the start of the time line")
    follow = command("follow", run_follow)
    for added in (compared, frozen, scanned, follow):
        added.add_argument("--ledger", action="append", required=True)
    return parser.parse_args()


if __name__ == "__main__":
    arguments = parse_args()
    try:
        sys.exit(arguments.run(arguments))
    except (OSError, RuntimeError, ValueError, KeyError) as error:
        print("%s: %s" % (type(error).__name__, error))
        sys.exit(2)
