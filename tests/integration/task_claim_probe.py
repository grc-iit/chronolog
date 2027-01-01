# ChronoLog clients and checker for task_claim_test.sh, which lists the checks.
#
# "check" runs the checks. It loads no ChronoLog code. Every client is a process
# of its own, started from this file with "client", which takes one call per line
# as JSON and answers with one line. The two times of a call are CLOCK_MONOTONIC,
# which all processes of a host share.
#
# Daemons are stopped, killed and started by the script only. "check" asks for
# that with a line "STEP <n> <action>" and waits for the file step.<n>, which
# holds the answer as JSON.
#
# "check" ends with 0 when all its checks pass, 1 when one fails.
#
# Run with the install tree's module:
#   PYTHONPATH=$WORK_DIR/lib LD_LIBRARY_PATH=$WORK_DIR/lib python3 this_file

import argparse
import collections
import contextlib
import json
import os
import queue
import sqlite3
import statistics
import subprocess
import sys
import threading
import time

NS = 10**9
CL_SUCCESS = 0
CL_ERR_NOT_EXIST = -3
CL_ERR_CHRONICLE_EXISTS = -6
CL_ERR_NO_KEEPERS = -7
CL_ERR_NO_CONNECTION = -8
CL_ERR_DEADLINE_EXCEEDED = -22
CL_ERR_OUTCOME_UNCONFIRMED = -23
CL_ERR_TASK_CLAIM_HELD = -33
CL_ERR_TASK_CLAIM_LOST = -36
UNANSWERED = (CL_ERR_NO_CONNECTION, CL_ERR_DEADLINE_EXCEEDED, CL_ERR_OUTCOME_UNCONFIRMED)

RACERS = 32
ROUNDS = 50
LEAD_NS = 50_000_000  # between the last word to a racer and the common start
LEAST_CONTENDERS = 2  # racers that began before any answer; fewer is no race
KILLS = 5
KILL_ATTEMPTS = 12
EXPIRY_ATTEMPTS = 3
CLAIMS = 100
CLAIM_LIMIT_NS = NS
CLAIMS_SECONDS = 200  # for these claims: more than CLAIMS * CLAIM_LIMIT_NS, less than PROBE_SECS of the script
CONNECT_SECONDS = 20  # after this time no new process of a racer tries to connect
CALL_SECONDS = 30  # more than the 5 s that a client call may take
STEP_SECONDS = 90
HELD_STATE = 1  # TaskClaimState::Held as the catalog stores it


# ----------------------------------------------------------------- client ----


def claim_dict(claim):
    if claim is None:
        return None
    out = {name: getattr(claim, name) for name in
           ("chronicle", "task", "holder", "note", "request_id", "number", "claimed_at", "until")}
    out["state"] = claim.state.name
    result = claim.result
    out["result"] = result and [result.chronicle, result.story, result.time, result.client_id, result.index]
    return out


def reply_dict(call, reply):
    if call == "ListTaskClaims":
        return {"status": int(reply.status), "claims": [claim_dict(claim) for claim in reply.claims],
                "more": reply.more}
    if call.endswith("TaskClaim") or call == "ClaimTask":
        return {"status": int(reply.status), "own": reply.own, "now": reply.now, "request_id": reply.request_id,
                "claim": claim_dict(reply.claim), "previous": claim_dict(reply.previous)}
    return {"status": int(reply[0] if isinstance(reply, tuple) else reply)}


def run_client(args):
    import py_chronolog_client as module

    with open(args.config) as handle:
        rpc = json.load(handle)["chrono_client"]["VisorClientPortalService"]["rpc"]
    # Without a query service: no call here reads events.
    client = module.Client(module.ClientPortalServiceConf(rpc["protocol_conf"], rpc["service_ip"],
                                                          int(rpc["service_base_port"]),
                                                          int(rpc["service_provider_id"])))
    print("@" + json.dumps({"status": int(client.Connect())}), flush=True)
    for line in sys.stdin:
        job = json.loads(line)
        given = job["args"]
        if "outcome" in given:
            given["outcome"] = getattr(module.TaskClaimState, given["outcome"])
        if "result" in given:
            given["result"] = module.EventId(*given["result"])
        call = getattr(client, job["call"])
        if job["at"]:
            # Sleeps for most of the time and spins for the last millisecond.
            time.sleep(max(0, job["at"] - time.monotonic_ns() - 1_000_000) / NS)
            while time.monotonic_ns() < job["at"]:
                pass
        start = time.monotonic_ns()
        try:
            # These calls name their arguments differently from the claim calls.
            named = job["call"] not in ("CreateChronicle", "DestroyChronicle", "AcquireStory", "ReleaseStory")
            reply = call(**given) if named else call(*given.values())
            answer = reply_dict(job["call"], reply)
        except Exception as error:  # reported by the check that made the call
            answer = {"error": repr(error)}
        end = time.monotonic_ns()
        print("@" + json.dumps(dict(answer, start=start, end=end)), flush=True)
    client.Disconnect()
    sys.stdout.flush()
    # The answers are out. Nothing here tests how the runtime is torn down.
    os._exit(0)


# ----------------------------------------------------------- check helpers ----


class Problem(Exception):
    """The check cannot go on."""


class Client:
    """A client process. With "again" a new one is started when its Connect gets no answer."""

    def __init__(self, args, name, again):
        self.name = name
        self.again = again
        self.restarts = 0
        self.command = [sys.executable, os.path.abspath(__file__), "client", "--config", args.config]
        self.log = open(os.path.join(args.dir, "client_%s.err" % name), "ab")
        self.start()

    def start(self):
        self.answers = queue.SimpleQueue()
        self.process = subprocess.Popen(self.command, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=self.log,
                                        text=True)
        self.reader = threading.Thread(target=self.read, args=(self.process.stdout, self.answers), daemon=True)
        self.reader.start()

    @staticmethod
    def read(lines, answers):
        for line in lines:
            if line.startswith("@"):
                answers.put(json.loads(line[1:]))
        answers.put(None)

    def connected(self):
        deadline = time.monotonic() + CONNECT_SECONDS
        while (status := self.receive()["status"]) != CL_SUCCESS:
            if not self.again or status not in UNANSWERED or time.monotonic() > deadline:
                raise Problem("client %s: Connect returned %d" % (self.name, status))
            # A process whose first Connect got no answer cannot connect any more.
            print("    client %s: Connect returned %d, trying again in a new process" % (self.name, status), flush=True)
            self.process.kill()
            self.process.wait()
            self.reader.join()
            self.close()
            self.process.stdout.close()
            time.sleep(0.2)
            self.restarts += 1
            self.start()
        return self

    def send(self, call, at=0, **given):
        self.process.stdin.write(json.dumps({"call": call, "args": given, "at": at}) + "\n")
        self.process.stdin.flush()

    def receive(self, seconds=CALL_SECONDS):
        try:
            answer = self.answers.get(timeout=seconds)
        except queue.Empty:
            raise Problem("client %s: no answer in %s s" % (self.name, seconds)) from None
        if answer is None:
            raise Problem("client %s ended with %s" % (self.name, self.process.wait()))
        if "error" in answer:
            raise Problem("client %s: %s" % (self.name, answer["error"]))
        return answer

    def answered(self):
        return not self.answers.empty()

    def call(self, call, **given):
        self.send(call, **given)
        return self.receive()

    def settle(self, call, **given):
        """Repeats a call that got no answer. A claim must have a request id, so that the repeat is the same request."""
        deadline = time.monotonic() + CALL_SECONDS
        while True:
            answer = self.call(call, **given)
            if answer["status"] not in UNANSWERED or time.monotonic() > deadline:
                return answer
            time.sleep(0.2)

    def close(self):
        with contextlib.suppress(OSError):
            self.process.stdin.close()

    def end(self):
        try:
            self.process.wait(10)
        except subprocess.TimeoutExpired:
            self.process.kill()
            self.process.wait()
        self.log.close()


@contextlib.contextmanager
def clients(args, *names, again=False):
    started = []
    try:
        for name in names:
            started.append(Client(args, name, again))
        yield [client.connected() for client in started]
    finally:
        for client in started:
            client.close()
        for client in started:
            client.end()


class Steps:
    """What the script does for the checks."""

    def __init__(self, directory):
        self.directory = directory
        self.count = 0

    def __call__(self, action):
        self.count += 1
        print("STEP %d %s" % (self.count, action), flush=True)
        path = os.path.join(self.directory, "step.%d" % self.count)
        deadline = time.monotonic() + STEP_SECONDS
        while not os.path.exists(path):
            if time.monotonic() > deadline:
                raise Problem("no answer to the step %s" % action)
            time.sleep(0.005)
        with open(path) as handle:
            answer = json.load(handle)
        if answer.get("error"):
            raise Problem("%s: %s" % (action, answer["error"]))
        return answer


class Check:
    def __init__(self, args, step):
        self.args = args
        self.step = step
        self.errors = []
        self.counts = []

    def expect(self, condition, text):
        if not condition:
            self.errors.append(text)
        return bool(condition)

    def count(self, text):
        self.counts.append(text)

    def create(self, client, chronicle):
        status = client.call("CreateChronicle", name=chronicle)["status"]
        if status != CL_SUCCESS:
            raise Problem("CreateChronicle of %s returned %d" % (chronicle, status))

    def claims(self, client, chronicle, task):
        """All claims of a task, the newest first."""
        listed = client.settle("ListTaskClaims", chronicle=chronicle, prefix=task, exact=True)
        if listed["status"] != CL_SUCCESS:
            raise Problem("ListTaskClaims returned %d" % listed["status"])
        return listed["claims"]


def ms(ns):
    return "%.1f ms" % (ns / 1e6)


def brief(answer):
    claim = answer.get("claim")
    return "status %s, claim %s" % (answer["status"], claim and "%s %s of %s" % (
        claim["number"], claim["state"], claim["holder"]))


# ---------------------------------------------------------- check 1: races ----


def race_round(check, referee, racers, kind, n):
    """One round. Returns the spread of the start times and the racers that began before any answer."""
    chronicle, task = "Race", "%s/%d" % (kind, n)
    old = 0
    old_state = None
    if kind != "claim":
        first = referee.call("ClaimTask", chronicle=chronicle, task=task, holder="first", seconds=600)
        if first["status"] != CL_SUCCESS:
            raise Problem("%s: the first claim: %s" % (task, brief(first)))
        old, old_state = first["claim"]["number"], "Replaced"
    if kind == "redo":
        old_state = ("Done", "Failed")[n % 2]
        ended = referee.call("FinishTaskClaim", chronicle=chronicle, task=task, number=old, outcome=old_state)
        if ended["status"] != CL_SUCCESS:
            raise Problem("%s: the finish: %s" % (task, brief(ended)))

    call = "TakeOverTaskClaim" if kind == "takeover" else "ClaimTask"
    # Every racer has answered its last call, so it waits for this line.
    at = time.monotonic_ns() + LEAD_NS
    for racer in racers:
        racer.send(call, at=at, chronicle=chronicle, task=task, holder=racer.name, seconds=600, after=old)
    answers = {racer.name: racer.receive() for racer in racers}

    winners = {name: answer for name, answer in answers.items() if answer["status"] == CL_SUCCESS}
    if check.expect(len(winners) == 1, "%s: %d racers were told to start: %s" % (task, len(winners), sorted(winners))):
        name, winner = next(iter(winners.items()))
        claim, previous = winner["claim"], winner["previous"]
        check.expect(claim["holder"] == name and claim["state"] == "Held" and claim["number"] > old and
                     claim["request_id"] == winner["request_id"], "%s: the winner's claim is %s" % (task, claim))
        check.expect((previous and (previous["number"], previous["state"])) == ((old, old_state) if old else None),
                     "%s: the previous claim is %s, not %d %s" % (task, previous, old, old_state))
        refusal = CL_ERR_TASK_CLAIM_LOST if kind == "takeover" else CL_ERR_TASK_CLAIM_HELD
        for loser, answer in answers.items():
            seen = answer["claim"] or {}
            if loser != name:
                check.expect((answer["status"], seen.get("number"), seen.get("holder"), seen.get("state"),
                              answer["own"]) == (refusal, claim["number"], name, "Held", False),
                             "%s: %s was not refused with claim %d of %s: %s" % (task, loser, claim["number"], name,
                                                                                 brief(answer)))
        stored = [(row["number"], row["state"]) for row in check.claims(referee, chronicle, task)]
        check.expect(stored == [(claim["number"], "Held")] + ([(old, old_state)] if old else []),
                     "%s: the visor lists %s" % (task, stored))
    starts = [answer["start"] for answer in answers.values()]
    first_answer = min(answer["end"] for answer in answers.values())
    return max(starts) - min(starts), sum(start < first_answer for start in starts)


def check_race(check):
    # On a loaded host the visor may answer some of 32 clients too late, so only the
    # racers may try again. Anywhere else a Connect without an answer is a fault.
    names = ["racer-%d" % n for n in range(RACERS)]
    with clients(check.args, "referee") as (referee,), clients(check.args, *names, again=True) as racers:
        check.create(referee, "Race")
        for kind in ("claim", "takeover", "redo"):
            spreads, contenders, n = [], [], 0
            while len(spreads) < ROUNDS and n < 2 * ROUNDS:
                before = len(check.errors)
                spread, contending = race_round(check, referee, racers, kind, n)
                n += 1
                # A round in which nobody met another claim shows nothing, unless it went wrong.
                if contending >= LEAST_CONTENDERS or len(check.errors) > before:
                    spreads.append(spread)
                    contenders.append(contending)
            check.expect(len(spreads) == ROUNDS, "%s: only %d of %d rounds were races" % (kind, len(spreads), n))
            if spreads:
                check.count("%s: %d rounds of %d processes, start times spread over %s (median) and %s (most), "
                            "%d (median) and %d (least) began before the first answer, %d more rounds did not count"
                            % (kind, len(spreads), RACERS, ms(statistics.median(spreads)), ms(max(spreads)),
                               statistics.median(contenders), min(contenders), n - len(spreads)))
        check.count("%d new processes for racers whose Connect got no answer" % sum(racer.restarts for racer in racers))


# ----------------------------------------------- check 2: kill after commit ----


def catalog_rows(path, task):
    """The claims of a task in a copy of the catalog and its WAL, made while no visor ran."""
    with contextlib.closing(sqlite3.connect(path)) as catalog:
        return catalog.execute("SELECT number, request_id, state, claimed_at, until FROM task_claims WHERE name = ?",
                               (task,)).fetchall()


def kill_round(check, holder, other, n):
    """One round. Returns why it does not count, or None."""
    given = {"chronicle": "Outage", "task": "kill/%d" % n, "holder": "holder", "seconds": 600, "note": "job %d" % n}
    task = given["task"]
    check.step("arm")
    holder.send("ClaimTask", **given)
    held = check.step("kill_held")
    first = holder.receive()
    if first["status"] not in UNANSWERED or first["claim"]:
        # An answer while the sync has not returned, or a commit without a sync.
        raise Problem("%s was answered before its commit was synced: %s, marker '%s'" % (task, brief(first),
                                                                                         held["marker"]))
    if not held["marker"]:
        raise Problem("%s: no sync of the catalog and no answer: %s" % (task, brief(first)))
    pid, sync, size = held["marker"].split()
    rows = catalog_rows(held["catalog"], task)
    started = check.step("start_visor")
    if int(pid) != held["pid"] or int(size) != held["wal_bytes"]:
        return "the marker '%s' is not of visor %d with a WAL of %d bytes" % (held["marker"], held["pid"],
                                                                             held["wal_bytes"])
    if not rows:
        return "the visor was in the sync of another commit"
    check.expect(started["pid"] != held["pid"], "%s: the visor was not restarted" % task)

    # The request reached the visor, so its outcome is unknown to the client.
    check.expect(first["status"] == CL_ERR_OUTCOME_UNCONFIRMED, "%s: the killed claim got %s" % (task, brief(first)))
    request = first["request_id"]
    number, _, _, claimed_at, until = rows[0]
    check.expect([row[:3] for row in rows] == [(number, request, HELD_STATE)],
                 "%s: the catalog of the killed visor holds %s, not one held claim of request %s" % (task, rows, request))
    # The other request comes first: it would get a task whose claim was lost.
    refused = other.settle("ClaimTask", **dict(given, holder="other", request_id="other-%d" % n))
    check.expect(refused["status"] == CL_ERR_TASK_CLAIM_HELD and refused["claim"]["number"] == number and
                 not refused["own"], "%s: another request got %s" % (task, brief(refused)))
    again = holder.settle("ClaimTask", **dict(given, request_id=request))
    check.expect(again["status"] == CL_SUCCESS and again["claim"]["number"] == number,
                 "%s: the same request got %s, not number %d" % (task, brief(again), number))
    listed = check.claims(other, "Outage", task)
    if check.expect(len(listed) == 1, "%s: the visor lists %d claims" % (task, len(listed))) and again["claim"]:
        times = {(claim["number"], claim["claimed_at"], claim["until"]) for claim in (listed[0], again["claim"])}
        check.expect(times == {(number, claimed_at, until)} and until == claimed_at + 600 * NS,
                     "%s: number, start and end are %s after the restart, %s before" % (task, sorted(times),
                                                                                       (number, claimed_at, until)))
    print("    %s: visor %d killed after %s, WAL %s bytes, no answer (%d); claim %d there after the restart as %d, "
          "until %d" % (task, held["pid"], sync, size, first["status"], number, started["pid"], until), flush=True)
    return None


def check_kill(check):
    with clients(check.args, "holder", "other") as (holder, other):
        check.create(holder, "Outage")
        counted, skipped = 0, []
        while counted < KILLS and counted + len(skipped) < KILL_ATTEMPTS and not check.errors:
            reason = kill_round(check, holder, other, counted + len(skipped))
            if reason:
                skipped.append(reason)
                print("    not counted: " + reason, flush=True)
            else:
                counted += 1
        check.expect(counted == KILLS, "%d of %d kills came between the sync and the answer" % (counted, KILLS))
        check.count("%d kills between the sync of a claim and its answer: %d times the same number and end for the same "
                    "request, and another request refused; %d kills at another moment" % (counted, counted,
                                                                                        len(skipped)))


# ------------------------------------------ check 3: time over in an outage ----


def check_expiry(check):
    with clients(check.args, "early", "late") as (early, late):
        status = early.call("CreateChronicle", name="Outage")["status"]
        if status not in (CL_SUCCESS, CL_ERR_CHRONICLE_EXISTS):
            raise Problem("CreateChronicle returned %d" % status)
        for n in range(EXPIRY_ATTEMPTS):
            task = "expiry/%d" % n
            first = early.settle("ClaimTask", chronicle="Outage", task=task, holder="early", seconds=5,
                                 request_id="early-%d" % n)
            if first["status"] != CL_SUCCESS:
                raise Problem("%s: the first claim: %s" % (task, brief(first)))
            number, until = first["claim"]["number"], first["claim"]["until"]
            gone = check.step("kill_visor")["gone_ns"]
            time.sleep(max(0, until - time.time_ns()) / NS + 0.5)
            start = check.step("start_visor")["launch_ns"]
            if gone < until < start:
                break
            print("    not counted: the visor was gone from %d to %d, the claim ended at %d" % (gone, start, until),
                  flush=True)
        else:
            raise Problem("no claim ended while the visor was down")
        listed = [(row["number"], row["state"], row["until"]) for row in check.claims(late, "Outage", task)]
        check.expect(listed == [(number, "Expired", until)], "the visor lists %s, not %s expired at %d"
                     % (listed, number, until))
        second = late.settle("ClaimTask", chronicle="Outage", task=task, holder="late", seconds=60,
                             request_id="late-%d" % n)
        previous = second["previous"] or {}
        check.expect(second["status"] == CL_SUCCESS and second["claim"]["number"] > number,
                     "the claim after the restart: %s, the first number was %d" % (brief(second), number))
        check.expect((previous.get("number"), previous.get("state")) == (number, "Expired"),
                     "the previous claim is %s" % previous)
        lost = early.settle("ExtendTaskClaim", chronicle="Outage", task=task, number=number, seconds=60)
        check.expect(lost["status"] == CL_ERR_TASK_CLAIM_LOST, "the first holder's extend: %s" % brief(lost))
        check.count("claim %d ended %.1f s after the visor was gone and %.1f s before it was started again; the next "
                    "claim got number %s" % (number, (until - gone) / NS, (start - until) / NS,
                                             second["claim"] and second["claim"]["number"]))


# ------------------------------------------------- check 4: the visor alone ----


def check_alone(check):
    # The visor is started again after the others are gone, so it never knew one.
    check.step("kill_others")
    check.step("kill_visor")
    check.step("start_visor")
    before = check.step("daemons")["daemons"]
    if before != "visor":
        raise Problem("these daemons run: %s" % before)
    calls = []

    def call(client, name, **given):
        answer = client.call(name, chronicle="Alone", **given)
        calls.append((name, answer["end"] - answer["start"]))
        return answer

    with clients(check.args, "first", "second") as (first, second):
        check.create(first, "Alone")
        claim = call(first, "ClaimTask", task="a", holder="first", seconds=60)
        if claim["status"] != CL_SUCCESS:
            raise Problem("ClaimTask: %s" % brief(claim))
        number = claim["claim"]["number"]
        extended = call(first, "ExtendTaskClaim", task="a", number=number, seconds=600, note="longer")
        check.expect(extended["status"] == CL_SUCCESS and extended["claim"]["until"] > claim["claim"]["until"] and
                     extended["claim"]["note"] == "longer", "ExtendTaskClaim: %s" % extended)
        taken = call(second, "TakeOverTaskClaim", task="a", holder="second", seconds=60, after=number)
        if taken["status"] != CL_SUCCESS:
            raise Problem("TakeOverTaskClaim: %s" % brief(taken))
        second_number = taken["claim"]["number"]
        check.expect(second_number > number and taken["previous"]["number"] == number, "TakeOverTaskClaim: %s" % taken)
        result = ["Runs", "main", 1_700_000_000_000_000_000, 7, 3]
        done = call(second, "FinishTaskClaim", task="a", number=second_number, outcome="Done", result=result)
        check.expect(done["status"] == CL_SUCCESS and done["claim"]["result"] == result, "FinishTaskClaim: %s" % done)
        other = call(first, "ClaimTask", task="b", holder="first", seconds=60)
        if other["status"] != CL_SUCCESS:
            raise Problem("ClaimTask: %s" % brief(other))
        released = call(first, "ReleaseTaskClaim", task="b", number=other["claim"]["number"])
        check.expect(released["status"] == CL_SUCCESS, "ReleaseTaskClaim: %s" % brief(released))
        listed = call(second, "ListTaskClaims")
        rows = [(row["task"], row["number"], row["state"], row["result"]) for row in listed["claims"]]
        check.expect(listed["status"] == CL_SUCCESS and rows == [
            ("a", second_number, "Done", result), ("b", other["claim"]["number"], "Released", None)],
            "ListTaskClaims: status %d, %s" % (listed["status"], rows))
    after = check.step("daemons")["daemons"]
    check.expect(after == "visor", "these daemons ran at the end: %s" % after)
    check.count("%d calls of %d kinds answered with only the visor running, the slowest in %s"
                % (len(calls), len({name for name, _ in calls}), ms(max(took for _, took in calls))))


# --------------------------------------- check 5: beside a waiting acquire ----


def acquire_round(acquirer, creator, claimer, n, wanted, deadline):
    """Claims until one AcquireStory is answered, or until "wanted" were made. Returns the answers."""
    acquirer.send("AcquireStory", chronicle="Waiting", story="wait-%d" % n)
    time.sleep(0.2)
    # This call needs the lock that the acquire holds in the visor. Its time shows
    # whether the acquire had the lock, and it fills the visor's second handler
    # stream.
    creator.send("CreateChronicle", name="Waiting-%d" % n)
    time.sleep(0.05)
    taken = []
    while len(taken) < wanted and not acquirer.answered() and time.monotonic() < deadline:
        claim = claimer.call("ClaimTask", chronicle="Waiting", task="beside/%d/%d" % (n, len(taken)), holder="claimer",
                             seconds=600)
        taken.append(claim)
        if claim["status"] != CL_SUCCESS or claim["end"] - claim["start"] >= CLAIM_LIMIT_NS:
            break  # the check has failed
    return taken


def check_waiting_acquire(check):
    acquires, waits, taken = [], [], []
    inside = skipped = 0
    with clients(check.args, "acquirer", "creator", "claimer") as (acquirer, creator, claimer):
        check.create(creator, "Waiting")
        # The keeper registers a moment after its start.
        deadline = time.monotonic() + CALL_SECONDS
        while True:
            usual = acquirer.call("AcquireStory", chronicle="Waiting", story="usual")
            if usual["status"] != CL_ERR_NO_KEEPERS or time.monotonic() > deadline:
                break
            time.sleep(0.2)
        if usual["status"] != CL_SUCCESS:
            raise Problem("AcquireStory with a running keeper returned %d" % usual["status"])

        frozen = check.step("freeze_keeper")
        try:
            deadline = time.monotonic() + CLAIMS_SECONDS
            while inside < CLAIMS and not check.errors and time.monotonic() < deadline:
                made = acquire_round(acquirer, creator, claimer, len(acquires) + skipped, CLAIMS - inside,
                                     deadline)
                acquire, created = acquirer.receive(), creator.receive()
                taken += made
                wrong = collections.Counter(claim["status"] for claim in made if claim["status"] != CL_SUCCESS)
                check.expect(not wrong, "claims that failed, by status: %s" % dict(wrong))
                slow = [claim["end"] - claim["start"] for claim in made
                        if claim["end"] - claim["start"] >= CLAIM_LIMIT_NS]
                check.expect(not slow, "%d of %d claims took 1 s or more, the slowest %s"
                             % (len(slow), len(taken), ms(max(slow, default=0))))
                waited = created["end"] - created["start"]
                if waited < CLAIM_LIMIT_NS:
                    # CreateChronicle came before the acquire, or near its end.
                    skipped += 1
                    print("    not counted: CreateChronicle beside an acquire of %s (status %d) returned %d after %s"
                          % (ms(acquire["end"] - acquire["start"]), acquire["status"], created["status"], ms(waited)),
                          flush=True)
                    continue
                acquires.append(acquire)
                waits.append(waited)
                # From the clients' own times: the claims that lie wholly inside the acquire.
                inside += sum(acquire["start"] < claim["start"] and claim["end"] < acquire["end"] for claim in made)
            states = check.step("keeper_state")["states"]
        finally:
            thawed = check.step("thaw_keeper")

    check.expect(frozen["states"] == states == "T", "the keeper's threads were in state '%s' before the claims and '%s' "
                 "after them" % (frozen["states"], states))
    check.expect(thawed["states"] and "T" not in thawed["states"], "the keeper did not go on: '%s'" % thawed["states"])
    check.expect(inside >= CLAIMS, "only %d of %d claims were made while an acquire held the visor's lock; %d acquires "
                 "counted, %d did not" % (inside, len(taken), len(acquires), skipped))
    if acquires and taken:
        times = [claim["end"] - claim["start"] for claim in taken]
        check.count("%d claims while AcquireStory waited (%s for status %s; %s with a running keeper), median %s, "
                    "slowest %s; CreateChronicle waited %s; %d more acquires did not count" % (
                        inside, ", ".join(ms(acquire["end"] - acquire["start"]) for acquire in acquires),
                        ", ".join(str(acquire["status"]) for acquire in acquires), ms(usual["end"] - usual["start"]),
                        ms(statistics.median(times)), ms(max(times)), ", ".join(ms(waited) for waited in waits),
                        skipped))


# ----------------------------------------------- check 6: a destroyed chronicle ----


def check_destroy(check):
    with clients(check.args, "owner", "visitor") as (owner, visitor):
        check.create(owner, "Destroyed")
        claim = owner.call("ClaimTask", chronicle="Destroyed", task="held", holder="owner", seconds=600)
        if claim["status"] != CL_SUCCESS:
            raise Problem("ClaimTask: %s" % brief(claim))
        number = claim["claim"]["number"]
        before = [(row["number"], row["state"]) for row in check.claims(visitor, "Destroyed", "held")]
        check.expect(before == [(number, "Held")], "before the destroy the visor lists %s" % before)
        destroyed = visitor.call("DestroyChronicle", name="Destroyed")["status"]
        check.expect(destroyed == CL_SUCCESS, "DestroyChronicle returned %d" % destroyed)
        gone = visitor.call("ListTaskClaims", chronicle="Destroyed")
        check.expect((gone["status"], gone["claims"]) == (CL_ERR_NOT_EXIST, []), "after the destroy: %s" % gone)
        check.create(visitor, "Destroyed")
        again = visitor.call("ListTaskClaims", chronicle="Destroyed")
        check.expect((again["status"], again["claims"], again["more"]) == (CL_SUCCESS, [], False),
                     "the chronicle created again has claims: %s" % again)
        old = owner.call("ExtendTaskClaim", chronicle="Destroyed", task="held", number=number, seconds=60)
        check.expect(old["status"] == CL_ERR_NOT_EXIST, "the old number: %s" % brief(old))
        new = visitor.call("ClaimTask", chronicle="Destroyed", task="held", holder="visitor", seconds=60)
        check.expect(new["status"] == CL_SUCCESS and new["claim"]["number"] > number and not new["previous"],
                     "the task in the new chronicle: %s, previous %s" % (brief(new), new["previous"]))
        check.count("destroyed with %d held claim (number %d), created again with %d; the task is free and got number %s"
                    % (len(before), number, len(again["claims"]), new["claim"] and new["claim"]["number"]))


# ------------------------------------------------------------------- main ----

# Check 4 kills the keeper, the grapher and the player, so it is the last one.
CHECKS = [(1, check_race), (6, check_destroy), (5, check_waiting_acquire), (2, check_kill), (3, check_expiry),
          (4, check_alone)]


def run_checks(args):
    step = Steps(args.dir)
    failed = 0
    for number, function in CHECKS:
        check = Check(args, step)
        start = time.monotonic()
        try:
            # A check that failed may have left no visor.
            if "visor" not in step("daemons")["daemons"].split():
                step("start_visor")
            function(check)
        except (Problem, OSError, sqlite3.Error, KeyError, TypeError, ValueError) as error:
            check.errors.append("%s: %s" % (type(error).__name__, error))
        for error in check.errors:
            print("    check %d: %s" % (number, error), flush=True)
        failed += bool(check.errors)
        text = "%d errors, first: %s" % (len(check.errors), check.errors[0]) if check.errors else "; ".join(check.counts)
        print("check %d: %s: %s (%.0f s)" % (number, "FAIL" if check.errors else "PASS", text,
                                             time.monotonic() - start), flush=True)
    return 1 if failed else 0


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("command", choices=("check", "client"))
    parser.add_argument("--config", required=True)
    parser.add_argument("--dir", help="where the steps' answers and the clients' messages go")
    args = parser.parse_args()
    return run_client(args) if args.command == "client" else run_checks(args)


if __name__ == "__main__":
    sys.exit(main())
