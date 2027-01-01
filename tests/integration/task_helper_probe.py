# ChronoLog clients, batch jobs and checker for task_helper_test.sh, which lists
# the checks.
#
# "check" runs the checks. It loads no ChronoLog code. Every client is a process
# of its own, started from this file with "client", which takes one call per line
# as JSON and answers with one line. The helper process classes and the way to
# ask the script for a step are those of task_claim_probe.py.
#
# Daemons are stopped, killed and started by the script only. This file stops
# and kills only clients and jobs that it started.
#
# "check" ends with 0 when all its checks pass, 1 when one fails.
#
# Run with the install tree's module:
#   PYTHONPATH=$WORK_DIR/lib LD_LIBRARY_PATH=$WORK_DIR/lib python3 this_file

import argparse
import contextlib
import glob
import json
import os
import re
import signal
import subprocess
import sys
import threading
import time

import task_claim_probe as base
from event_filter_probe import archived_ranges
from task_claim_probe import CL_ERR_CHRONICLE_EXISTS, CL_SUCCESS, NS, Check, Problem, Steps, claim_dict, ms

CHRONICLE = "MeltingPoint"
OUTCOMES = "task.outcomes"
KILLS = 3
KILL_ATTEMPTS = 9
CHUNK_SECONDS = 10  # of a merged grapher chunk, as the script sets it
ARCHIVE_SECONDS = 120  # for the records to reach the archive: 10 s chunks in the keeper and the grapher, 25 s more
START_LIMIT_NS = 10 * NS  # a new keeper needs about 4 s until its reads are complete, and a retry takes 1 s
STOP_LIMIT_SECONDS = 90  # a check each 60 s and 30 s until SIGKILL
HELPER_SECONDS = 150  # more than any call of the helper takes here
SHORT_LOOKUP_MS = 10000  # where the lookup must fail
JOB_SECONDS = 60
SHUTDOWNS = 3  # restarts of a running visor with a start and four finishes
RESTARTS = 5  # tries to meet a certain moment of a visor restart
CL_ERR_NOT_ACQUIRED = -5
CL_ERR_SHUTDOWN_INCOMPLETE = -27


# ----------------------------------------------------------------- client ----


def event_id_list(event):
    return event and [event.chronicle, event.story, event.time, event.client_id, event.index]


def result_dict(result):
    return {"answer": result.answer.name, "status": int(result.status), "reason": result.reason, "now": result.now,
            "claim": claim_dict(result.claim), "previous": claim_dict(result.previous),
            "outcome_record": event_id_list(result.outcome_record), "record_missing": result.record_missing}


def outcome_records(client, chronicle, task):
    """The outcome records of a task, and the time up to which the read is complete."""
    status, _handle = client.AcquireStory(chronicle, OUTCOMES)
    if status != CL_SUCCESS:
        return {"status": int(status)}
    status, events, complete_through, _holding_back = client.ReplayStoryInfo(
        chronicle, OUTCOMES, 0, 2**64 - 1, predicate={"attributes": {"task.name": task}})
    return {"status": int(status), "complete_through": complete_through, "records": [
        {"kind": event.kind(), "actor": event.actor(), "attributes": event.attributes(), "text": event.log_record(),
         "links": [[link.type, event_id_list(link.target)] for link in event.links()],
         "id": [chronicle, OUTCOMES, event.time(), event.client_id(), event.index()]} for event in events]}


def write_result(client, chronicle, story, text):
    """A record that shows a result, and its id."""
    status, handle = client.AcquireStory(chronicle, story)
    if status != CL_SUCCESS:
        return {"status": int(status)}
    done = handle.append_event(text, kind="run.end")
    return {"status": int(done.status), "id": [chronicle, story, done.timestamp, client.client_id(), done.event_index]}


def run_client(args):
    import py_chronolog_client as module

    with open(args.config) as handle:
        rpc = json.load(handle)["chrono_client"]["VisorClientPortalService"]["rpc"]
    # Port 0: every client gets a free one for the answers of the player.
    client = module.Client(module.ClientPortalServiceConf(rpc["protocol_conf"], rpc["service_ip"],
                                                          int(rpc["service_base_port"]),
                                                          int(rpc["service_provider_id"])),
                           module.ClientQueryServiceConf(rpc["protocol_conf"], "127.0.0.1", 0, 57))
    print("@" + json.dumps({"status": int(client.Connect())}), flush=True)
    for line in sys.stdin:
        job = json.loads(line)
        call, given = job["call"], job["args"]
        start = time.monotonic_ns()
        try:
            if call in ("start", "finish", "confirm"):
                helper = module.TaskClaims(client, given.pop("chronicle"),
                                           look_up_for_ms=given.pop("look_up_for_ms", 30000))
                if "outcome" in given:
                    given["outcome"] = getattr(module.TaskClaimState, given["outcome"])
                if given.get("result"):
                    given["result"] = module.EventId(*given["result"])
                answer = result_dict(getattr(helper, call)(**given))
            elif call == "records":
                answer = outcome_records(client, **given)
            elif call == "write_result":
                answer = write_result(client, **given)
            elif call == "CreateChronicle":
                answer = {"status": int(client.CreateChronicle(given["name"]))}
            else:
                answer = base.reply_dict(call, getattr(client, call)(**given))
        except Exception as error:  # reported by the check that made the call
            answer = {"error": repr(error)}
        end = time.monotonic_ns()
        print("@" + json.dumps(dict(answer, start=start, end=end)), flush=True)
    client.Disconnect()
    sys.stdout.flush()
    # The answers are out. Nothing here tests how the runtime is torn down.
    os._exit(0)


# ----------------------------------------------------------- check helpers ----


class Client(base.Client):
    """A client process that can use the task helper."""

    def start(self):
        self.command[1] = os.path.abspath(__file__)
        super().start()

    def helper(self, call, **given):
        self.send(call, chronicle=CHRONICLE, **given)
        return self.receive(HELPER_SECONDS)

    def started(self, task, **given):
        """The number of a claim that must be given."""
        answer = self.helper("start", task=task, holder=self.name, **given)
        if answer["answer"] != "Start":
            raise Problem("the start of %s: %s" % (task, brief(answer)))
        return answer["claim"]["number"]


@contextlib.contextmanager
def clients(args, *names):
    started = []
    try:
        for name in names:
            started.append(Client(args, name, again=False))
        yield [client.connected() for client in started]
    finally:
        for client in started:
            client.close()
        for client in started:
            client.end()


def brief(answer):
    claim = answer.get("claim")
    return "%s (%s, %s), claim %s" % (answer["answer"], answer["status"], answer["reason"], claim and "%s %s of %s" % (
        claim["number"], claim["state"], claim["holder"]))


def create_chronicle(client):
    status = client.call("CreateChronicle", name=CHRONICLE)["status"]
    if status not in (CL_SUCCESS, CL_ERR_CHRONICLE_EXISTS):
        raise Problem("CreateChronicle returned %d" % status)


def wait_until(condition, seconds, what):
    deadline = time.monotonic() + seconds
    while True:
        value = condition()
        if value:
            return value
        if time.monotonic() > deadline:
            raise Problem("%s did not happen in %s s" % (what, seconds))
        time.sleep(0.02)


def claims_of(check, client, task):
    return check.claims(client, CHRONICLE, task)


def records_of(client, task, after=0):
    """The outcome records of a task, from a read that is complete to the time after."""
    def read():
        client.send("records", chronicle=CHRONICLE, task=task)
        answer = client.receive(HELPER_SECONDS)
        return answer if answer["status"] == CL_SUCCESS and answer["complete_through"] >= after else None

    return wait_until(read, 60, "a complete read of the outcome records")["records"]


def read_file(path):
    with contextlib.suppress(OSError), open(path, errors="replace") as handle:
        return handle.read()
    return ""


def process_state(pid):
    """The state letter of a process, and nothing when it is gone."""
    return read_file("/proc/%d/stat" % pid).rpartition(") ")[2][:1]


def runs(pid):
    return process_state(pid) not in ("", "Z", "X")


def thread_states(pid):
    return "".join(sorted({(re.search(r"^State:\s*(\S)", read_file(path), re.M) or [None, ""])[1]
                           for path in glob.glob("/proc/%d/task/*/status" % pid)}))


# -------------------------- check 1: a new catalog with the old archive ----


def finish_two_tasks(check, state):
    """The first half: what is to be found again."""
    with clients(check.args, "before") as (client,):
        create_chronicle(client)
        good, bad = client.started("old/good"), client.started("old/bad")
        client.send("write_result", chronicle=CHRONICLE, story="runs", text="melted")
        result = client.receive()
        if result["status"] != CL_SUCCESS:
            raise Problem("the result record: status %d" % result["status"])
        done = client.helper("finish", task="old/good", number=good, outcome="Done", result=result["id"])
        failed = client.helper("finish", task="old/bad", number=bad, outcome="Failed", error_type="exit:9")
        for answer, expected in ((done, "Done"), (failed, "FailedBefore")):
            if answer["answer"] != expected or answer["record_missing"] or not answer["outcome_record"]:
                raise Problem("finish: %s, record missing: %s" % (brief(answer), answer["record_missing"]))
        check.expect(done["claim"]["result"] == result["id"], "the done claim's result is %s" % done["claim"]["result"])
        check.expect(failed["claim"]["result"] == failed["outcome_record"], "the failed claim's result is %s" %
                     failed["claim"]["result"])
        state.update(good=done, bad=failed)


def check_new_catalog(check, state):
    """The second half. Every claim in the new catalog comes after it."""
    if "bad" not in state:
        raise Problem("the first half failed")
    # The manifest names the start of each chunk of the story in the archive.
    root = os.path.join(check.args.dir, "archive")
    written = [state[name]["outcome_record"][2] for name in ("good", "bad")]

    def archived():
        ranges = archived_ranges(root, CHRONICLE, OUTCOMES)
        found = all(any(start <= when < start + CHUNK_SECONDS * NS for start, _ in ranges) for when in written)
        return ranges if found else None

    before = wait_until(archived, ARCHIVE_SECONDS, "the archiving of the outcome records")
    check.step("new_catalog")
    with clients(check.args, "after") as (client,):
        early = client.helper("start", task="old/good", holder="after")
        check.expect(early["answer"] == "Refused", "without the chronicle: %s" % brief(early))
        create_chronicle(client)
        listed = client.settle("ListTaskClaims", chronicle=CHRONICLE)
        check.expect((listed["status"], listed["claims"]) == (CL_SUCCESS, []), "the new catalog has claims: %s" % listed)

        new = client.helper("start", task="new/task", holder="after")
        took = new["end"] - new["start"]
        check.expect(new["answer"] == "Start" and took < START_LIMIT_NS, "a task that nobody did: %s after %s" %
                     (brief(new), ms(took)))
        found_in = []
        for name, answer, ended in (("good", "Done", "Done"), ("bad", "FailedBefore", "Failed")):
            old = state[name]
            again = client.helper("start", task="old/" + name, holder="after")
            found_in.append(again["end"] - again["start"])
            claim = again["claim"] or {}
            check.expect(again["answer"] == answer and claim.get("state") == ended and
                         claim.get("note") == "from an earlier record", "old/%s: %s" % (name, brief(again)))
            check.expect(again["outcome_record"] == old["outcome_record"] and
                         claim.get("result") == old["claim"]["result"], "old/%s: result %s from record %s, before %s from %s"
                         % (name, claim.get("result"), again["outcome_record"], old["claim"]["result"],
                            old["outcome_record"]))
            if name == "good" and claim:
                redo = client.helper("start", task="old/good", holder="after", after=claim["number"])
                check.expect(redo["answer"] == "Start" and redo["claim"]["number"] > claim["number"],
                             "old/good with after=%d: %s" % (claim["number"], brief(redo)))
    check.count("2 of 2 outcomes found in the archive (%d outcome records in %d chunks) with their results, by a visor "
                "without claims; Start for the redo. The first start after the restart, of a task that nobody did, "
                "took %s with its lookup, and the two others %s"
                % (sum(events for _, events in before), len(before), ms(took), " and ".join(map(ms, found_in))))


# ------------------------- check 2: killed between the record and the finish ----


def in_wal(check, text):
    """Whether a keeper's WAL holds the text."""
    for path in glob.glob(os.path.join(check.args.dir, "deploy_*", "wal", "keeper-*", "*.wal")):
        with open(path, "rb") as handle:
            if text.encode() in handle.read():
                return True
    return False


def release_sync(check):
    with contextlib.suppress(FileNotFoundError):
        os.unlink(os.path.join(check.args.dir, "hold_sync"))


def crash_round(check, watcher, name, seconds=5, keep_held=False):
    """One round. Returns the task and the number of its claim, or why the round does not count. With keep_held the
    keeper still holds the sync of the record afterwards, so that no read can find it, until release_sync."""
    task = "kill/%s" % name
    hold, held = (os.path.join(check.args.dir, file) for file in ("hold_sync", "sync_held"))
    with clients(check.args, "holder-%s" % name) as (holder,):
        pid = holder.process.pid
        number = holder.started(task, seconds=seconds)
        with contextlib.suppress(FileNotFoundError):
            os.unlink(held)
        try:
            open(hold, "w").close()
            holder.send("finish", chronicle=CHRONICLE, task=task, number=number, outcome="Done", text=task + " is done")
            deadline = time.monotonic() + 4
            while not os.path.exists(held) and not holder.answered() and time.monotonic() < deadline:
                time.sleep(0.002)
            os.kill(pid, signal.SIGSTOP)
            wait_until(lambda: thread_states(pid) == "T", 5, "the stop of the holder")
            marker, answered, written = os.path.exists(held), holder.answered(), in_wal(check, task + " is done")
        finally:
            # The keeper goes on in any case, and the holder cannot see that.
            if not keep_held:
                release_sync(check)
            os.kill(pid, signal.SIGKILL)
        status = holder.process.wait(10)
    claim = claims_of(check, watcher, task)[0]
    if not marker or answered or not written:
        return None, "%s: sync held: %s, answered: %s, record in the WAL: %s" % (task, marker, answered, written)
    if (claim["number"], claim["result"]) != (number, None) or claim["state"] not in ("Held", "Expired"):
        return None, "%s: the claim is %s %s" % (task, claim["number"], claim["state"])
    if status != -signal.SIGKILL:
        return None, "%s: the holder ended with %d" % (task, status)
    print("    %s: holder %d killed with its record in the WAL and the claim %s" % (task, pid, claim["state"]), flush=True)
    return (task, number, claim["until"]), None


def expect_found(check, watcher, kill, answer, before):
    """A start that must find the record of a killed holder. before is the state of the claim before it."""
    task, number, _until = kill
    claim, previous = answer["claim"] or {}, answer["previous"] or {}
    records = records_of(watcher, task, answer["now"])
    if not check.expect(len(records) == 1 and records[0]["kind"] == "task.done" and
                        records[0]["attributes"].get("task.claim_number") == str(number) and
                        records[0]["actor"].startswith("holder-"), "%s: the records are %s" % (task, records)):
        return
    check.expect(answer["answer"] == "Done" and answer["outcome_record"] == records[0]["id"] == claim.get("result")
                 and claim["state"] == "Done" and claim["number"] > number,
                 "%s: %s, result %s, record %s" % (task, brief(answer), claim.get("result"), records[0]["id"]))
    check.expect((previous.get("state"), previous.get("result")) == (before, None) and
                 (before == "Released" or previous["number"] == number), "%s: the claim before is %s" % (task, previous))


def start_after_release(check, watcher, asker, own):
    """A start after a released claim, while the record of the killed holder is on its way. With own the holder comes
    back and releases its claim. Otherwise the claim runs out, and the one after it is released because its time is too
    short for the lookup. Returns the time of the start."""
    try:
        for n in range(KILL_ATTEMPTS):
            name = "%s-%d" % ("own" if own else "short", n)
            kill, reason = crash_round(check, watcher, name, 60 if own else 3, keep_held=True)
            if kill:
                break
            release_sync(check)
            print("    not counted: " + reason, flush=True)
        else:
            raise Problem("no kill came between the record and the finish")
        task, number, until = kill
        if own:
            back = asker.helper("start", task=task, holder="holder-" + name)
            check.expect(back["answer"] == "AlreadyYours", "%s: the holder is back: %s" % (task, brief(back)))
            released = asker.call("ReleaseTaskClaim", chronicle=CHRONICLE, task=task, number=number)
            check.expect(released["status"] == CL_SUCCESS, "%s: the release returned %d" % (task, released["status"]))
        else:
            time.sleep(max(0, until - time.time_ns()) / NS + 0.2)
            short = asker.helper("start", task=task, holder="asker", seconds=1)
            check.expect(short["answer"] == "Unknown" and short["claim"]["state"] == "Released" and
                         "longer task claim" in short["reason"], "%s: a claim of 1 s: %s" % (task, brief(short)))
        asker.send("start", chronicle=CHRONICLE, task=task, holder="asker", seconds=60)
        time.sleep(1)
    finally:
        release_sync(check)
    answer = asker.receive(HELPER_SECONDS)
    expect_found(check, watcher, kill, answer, "Released")
    return answer["end"] - answer["start"]


def check_crash(check):
    with clients(check.args, "watcher", "next") as (watcher, successor):
        create_chronicle(watcher)
        watcher.started("kill/warm-up")
        counted, skipped = [], []
        while len(counted) < KILLS and len(counted) + len(skipped) < KILL_ATTEMPTS:
            kill, reason = crash_round(check, watcher, len(counted) + len(skipped))
            if kill:
                counted.append(kill)
            else:
                skipped.append(reason)
                print("    not counted: " + reason, flush=True)
        check.expect(len(counted) == KILLS, "%d of %d kills came between the record and the finish" % (len(counted), KILLS))
        slowest = 0
        for task, number, until in counted:
            time.sleep(max(0, until - time.time_ns()) / NS + 0.2)
            answer = successor.helper("start", task=task, holder="next")
            slowest = max(slowest, answer["end"] - answer["start"])
            expect_found(check, watcher, (task, number, until), answer, "Expired")
        released = [start_after_release(check, watcher, successor, own) for own in (False, True)]
        check.count("%d holders killed between their record and their finish, %d kills at another moment; the next start "
                    "answered Done with that record, the slowest after %s; after a claim of 1 s that was released and after the "
                    "holder had released its own claim, a start also answered Done, after %s" %
                    (len(counted), len(skipped), ms(slowest), " and ".join(map(ms, released))))


# ------------------------------------------------- check 3: stopped servers ----


def expect_unknown(check, client, task, what):
    """A start whose lookup cannot work. Returns the time it took."""
    answer = client.helper("start", task=task, holder="asker", look_up_for_ms=SHORT_LOOKUP_MS)
    check.expect(answer["answer"] == "Unknown" and answer["reason"], "%s: %s" % (what, brief(answer)))
    stored = [claim["state"] for claim in claims_of(check, client, task)]
    check.expect(stored == ["Released"], "%s: the visor lists %s" % (what, stored))
    return answer["end"] - answer["start"]


def expect_missing(check, client, task, number, what):
    """A finish that cannot write its record. Returns the time it took."""
    answer = client.helper("finish", task=task, number=number, outcome="Done")
    check.expect(answer["answer"] == "Done" and answer["record_missing"] and not answer["outcome_record"] and
                 "record may be missing" in answer["reason"], "%s: %s, record missing: %s" %
                 (what, brief(answer), answer["record_missing"]))
    claim = claims_of(check, client, task)[0]
    check.expect((claim["number"], claim["state"], claim["result"]) == (number, "Done", None),
                 "%s: the visor lists %s" % (what, claim))
    return answer["end"] - answer["start"]


def check_stopped(check):
    with clients(check.args, "asker", "holder") as (asker, holder):
        create_chronicle(asker)
        first, second = holder.started("stopped/finish-1"), holder.started("stopped/finish-2")
        frozen = check.step("freeze_player")["states"]
        times = [expect_unknown(check, asker, "stopped/player", "player stopped")]
        still = check.step("player_state")["states"]
        check.step("thaw_player")
        check.expect(frozen == still == "T", "the player's threads were in state '%s', then '%s'" % (frozen, still))
        again = asker.helper("start", task="stopped/player", holder="asker")
        check.expect(again["answer"] == "Start", "with the player back: %s" % brief(again))

        frozen = check.step("freeze_keeper")["states"]
        times.append(expect_unknown(check, asker, "stopped/keeper", "keeper stopped"))
        finishes = [expect_missing(check, holder, "stopped/finish-1", first, "finish with the keeper stopped")]
        still = check.step("keeper_state")["states"]
        check.expect(frozen == still == "T", "the keeper's threads were in state '%s', then '%s'" % (frozen, still))
        check.step("kill_keeper")
        times.append(expect_unknown(check, asker, "stopped/killed", "keeper killed"))
        finishes.append(expect_missing(check, holder, "stopped/finish-2", second, "finish with the keeper killed"))
        check.count("%d starts Unknown and released (%s); %d finishes without a record (%s)" % (
            len(times), ", ".join(map(ms, times)), len(finishes), ", ".join(map(ms, finishes))))


# ------------------------------------------- check 4: the docs' batch job ----

# Starts the job on this host at once, as "sbatch --parsable SCRIPT ARGUMENT..."
SBATCH = """#!/bin/bash
[ "$1" = --parsable ] || exit 64
shift
id=$(($(cat jobs 2> /dev/null || echo 100) + 1))
echo $id > jobs
(SLURM_JOB_ID=$id bash "$@" > "slurm-$id.out" 2>&1; echo $? > "exit-$id.new"; mv "exit-$id.new" "exit-$id") \\
    > /dev/null 2>&1 < /dev/null &
echo $id
"""
# Above 1400 it works for long, and so does a child of it.
MELT = """#!/bin/bash
echo "melting at $1" > "$2"
if [ "$1" -gt 1400 ]; then
    sleep 600 &
    echo "$$ $!" > pids.new && mv pids.new pids
    wait
fi
sleep 3
"""
# With 1100 someone else takes the task over before the work.
PREPARE = """#!/bin/bash
[ "$1" -lt 1000 ] && exit 5
[ "$1" -ne 1100 ] || chronolog-claim take-over --task "$(cat stolen.task)" --number "$(cat stolen.number)"
"""


class Shell:
    """A directory with the scripts of the docs page, and the environment that the page sets."""

    def __init__(self, args, name):
        self.directory = os.path.join(args.dir, name)
        os.mkdir(self.directory)
        with open(args.docs) as page:
            scripts = dict(re.findall(r'^```bash title="([^"]+)"\n(.*?)^```$', page.read(), re.S | re.M))
        missing = {"submit.sh", "job.sh", "steps.sh"} - set(scripts)
        if missing:
            raise Problem("the docs page has no %s" % ", ".join(sorted(missing)))
        scripts.update({"sbatch": SBATCH, "melt.sh": MELT, "prepare.sh": PREPARE})
        for script, text in scripts.items():
            path = self.path(script)
            with open(path, "w") as handle:
                handle.write(text)
            os.chmod(path, 0o755)
        self.environment = dict(os.environ, CHRONOLOG_CLIENT_CONF=args.config, CHRONOLOG_CHRONICLE=CHRONICLE,
                                PATH=os.pathsep.join((self.directory, args.cli, os.environ["PATH"])))
        self.jobs = []

    def path(self, name):
        return os.path.join(self.directory, name)

    def file(self, name):
        return read_file(self.path(name))

    def popen(self, *command):
        return subprocess.Popen(command, cwd=self.directory, env=self.environment, stdin=subprocess.DEVNULL, text=True,
                                stdout=subprocess.PIPE, stderr=subprocess.PIPE)

    def run(self, *command):
        return subprocess.run(command, cwd=self.directory, env=self.environment, stdin=subprocess.DEVNULL, text=True,
                              capture_output=True, timeout=HELPER_SECONDS)

    def claim(self, *command):
        """An answer of chronolog-claim that must be a success."""
        done = self.run("chronolog-claim", *command, "--json")
        if done.returncode != 0:
            raise Problem("chronolog-claim %s ended with %d: %s" % (" ".join(command), done.returncode, done.stdout))
        return json.loads(done.stdout)

    def start(self, name, *command):
        """A command in the background. Its messages go to files."""
        with open(self.path(name + ".out"), "wb") as out, open(self.path(name + ".err"), "wb") as err:
            job = subprocess.Popen(command, cwd=self.directory, env=self.environment, stdin=subprocess.DEVNULL,
                                   stdout=out, stderr=err)
        self.jobs.append(job)
        return job

    def processes(self):
        """The live processes that were started here, found by the PATH they inherited."""
        mine, found = b"PATH=" + os.fsencode(self.directory) + b":", []
        for entry in filter(str.isdigit, os.listdir("/proc")):
            with contextlib.suppress(OSError), open("/proc/%s/environ" % entry, "rb") as handle:
                if any(part.startswith(mine) for part in handle.read().split(b"\0")) and runs(int(entry)):
                    found.append(int(entry))
        return found

    def end(self):
        """Kills what is left, after a failure or a signal."""
        for _ in range(100):
            left = self.processes()
            for pid in left:
                with contextlib.suppress(ProcessLookupError):
                    os.kill(pid, signal.SIGKILL)
            for job in self.jobs:
                job.poll()
            if not left:
                return
            time.sleep(0.05)


@contextlib.contextmanager
def shell(args, name):
    one = Shell(args, name)
    try:
        yield one
    finally:
        one.end()


def check_batch_job(check):
    with clients(check.args, "watcher") as (watcher,), shell(check.args, "batch") as batch:
        create_chronicle(watcher)
        # A job that runs to its end.
        done = batch.run("./submit.sh", "1348")
        if not check.expect(done.returncode == 0, "submit.sh 1348 ended with %d: %s" % (done.returncode, done.stdout)):
            return
        code = wait_until(lambda: batch.file("exit-101"), JOB_SECONDS, "the end of the first job").strip()
        claim = claims_of(check, watcher, "melt/temperature_k=1350")[0]
        log = batch.path("melt-%d.log" % claim["number"])
        records = records_of(watcher, "melt/temperature_k=1350", time.time_ns())
        check.expect(code == "0" and claim["state"] == "Done" and read_file(log) == "melting at 1348\n",
                     "the first job ended with %s, claim %s, log '%s'" % (code, claim["state"], read_file(log)))
        check.expect([(row["kind"], row["text"], row["id"]) for row in records] == [("task.done", log, claim["result"])],
                     "the outcome records of the first job: %s, the claim's result is %s" % (records, claim["result"]))
        # A value of the same step.
        refused = batch.run("./submit.sh", "1350")
        check.expect(refused.returncode == 3 and "is done" in refused.stdout and batch.file("jobs").strip() == "101",
                     "submit.sh 1350 ended with %d: %s; last job %s" % (refused.returncode, refused.stdout,
                                                                       batch.file("jobs").strip()))
        # A job that someone else takes over.
        task = "melt/temperature_k=1500"
        slow = batch.run("./submit.sh", "1500")
        if not check.expect(slow.returncode == 0, "submit.sh 1500 ended with %d: %s" % (slow.returncode, slow.stdout)):
            return
        pids = [int(pid) for pid in wait_until(lambda: batch.file("pids"), JOB_SECONDS, "the start of the command").split()]
        old = claims_of(check, watcher, task)[0]
        check.expect(old["state"] == "Held" and old["note"] == "slurm 102" and
                     old["until"] > old["claimed_at"] + 27 * 3600 * NS, "the claim of the running job: %s" % old)
        check.expect(all(map(runs, pids)), "the command does not run")
        taken = batch.claim("take-over", "--task", task, "--number", str(old["number"]), "--holder", "someone else")
        since = time.monotonic()
        while any(map(runs, pids)) and time.monotonic() < since + STOP_LIMIT_SECONDS + 10:
            time.sleep(0.05)
        stopped = time.monotonic() - since
        check.expect(stopped <= STOP_LIMIT_SECONDS, "the command or its child ran %.0f s after the takeover" % stopped)
        code = wait_until(lambda: batch.file("exit-102"), JOB_SECONDS, "the end of the job that was taken over").strip()
        check.expect(code == "118", "the job that was taken over ended with %s: %s" % (code, batch.file("slurm-102.out")))
        listed = [(row["number"], row["state"], row["holder"]) for row in claims_of(check, watcher, task)]
        check.expect(listed == [(taken["number"], "Held", "someone else"), (old["number"], "Replaced", old["holder"])],
                     "after the takeover the visor lists %s" % listed)
        # The scripts are done, so a record written by now is in a read that is complete to now.
        ended = time.time_ns()
        records = records_of(watcher, task, ended)
        check.expect(not records, "outcome records of the job that was taken over: %s" % records)
        # The script with several steps. The third one does its work, but its claim is lost by then.
        for temperature, ends, state, kind, error in (("1200", 0, "Done", "task.done", None),
                                                      ("900", 5, "Failed", "task.failed", "exit:5"),
                                                      ("1100", 3, "Held", "task.done", None)):
            first = batch.claim("start", "--type", "steps", "--param", "temperature_k=" + temperature)
            for name, value in (("task", first["task"]), ("number", first["number"])):
                with open(batch.path("stolen." + name), "w") as handle:
                    handle.write(str(value))
            steps = batch.run("./steps.sh", temperature, first["task"], str(first["number"]), first["claim"]["until_ns"])
            claim = claims_of(check, watcher, first["task"])[0]
            check.expect(steps.returncode == ends and claim["state"] == state, "steps.sh %s ended with %d, claim %s: %s" %
                         (temperature, steps.returncode, claim["state"], steps.stdout))
            check.expect(("Run this again: chronolog-claim finish" in steps.stderr.replace("'", "")) == (ends == 3),
                         "steps.sh %s said: %s" % (temperature, steps.stderr[-500:]))
            rows = [(row["kind"], row["attributes"].get("error.type"))
                    for row in records_of(watcher, first["task"], time.time_ns())]
            check.expect(rows == [(kind, error)], "steps.sh %s: the outcome records are %s" % (temperature, rows))
        check.count("1 job done, 1 request for the same step refused, 1 job stopped %.1f s after a takeover with code %s and "
                    "%d outcome records, 3 scripts with several steps" % (stopped, code, len(records)))


# ------------------------------------------ check 5: a visor restart in a job ----


def visor_log(args):
    """The log of the visor that runs last."""
    paths = glob.glob(os.path.join(args.dir, "deploy_*", "monitor", "chrono-visor-1.log"))
    return read_file(max(paths, key=lambda path: int(re.search(r"/deploy_(\d+)/", path)[1])))


def player_came_late(answer, log):
    """Whether a start fell between the registration of the keeper and that of the player. The visor then starts the
    story without a player, and every read of it fails until its last user has released it."""
    keeper, player = log.find("New Keeper Registered"), log.find("Register Player")
    return answer["answer"].lower() == "unknown" and answer["status"] == CL_ERR_NOT_ACQUIRED and \
        0 <= keeper and (player < 0 or keeper < player)


class EarlyStart(threading.Thread):
    """Starts a task as soon as the restarted visor answers, which is before it knows the keeper again."""

    def __init__(self, args, work, task):
        super().__init__(daemon=True)
        self.args, self.work, self.task = args, work, task
        self.answer, self.took = {"answer": "none", "status": None, "reason": "no visor log shows a restart"}, 0
        self.offset = len(visor_log(args))
        self.stopping, self.lock, self.process = threading.Event(), threading.Lock(), None

    def log(self):
        """What the restarted visor has written."""
        return visor_log(self.args)[self.offset:]

    def ask(self):
        """The output of one chronolog-claim, which stop can kill at any time."""
        with self.lock:
            if self.stopping.is_set():
                return "", ""
            self.process = self.work.popen("chronolog-claim", "start", "--task", self.task, "--json")
        return self.process.communicate()

    def run(self):
        deadline = time.monotonic() + JOB_SECONDS
        while "] Loaded " not in self.log():
            if time.monotonic() > deadline or self.stopping.wait(0.02):
                return
        # A process whose Connect gets no answer cannot connect again, so each try is a new one.
        while time.monotonic() < deadline and not self.stopping.is_set():
            began = time.monotonic()
            out, err = self.ask()
            self.took = time.monotonic() - began
            try:
                self.answer = json.loads(out)
            except ValueError:
                self.answer = {"answer": "none", "status": self.process and self.process.returncode, "reason": err[-300:]}
                return
            # Without a claim the visor was not reached, and nothing was looked up.
            if self.answer["answer"] != "unknown" or self.answer["claim"]:
                return

    def before_keeper(self):
        """Whether the visor took the claim before the keeper registered."""
        log = self.log()
        claim = re.search(r'ClaimTask accepted: .*task="%s"' % re.escape(self.task), log)
        return claim is not None and claim.start() < log.find("New Keeper Registered")

    def stop(self):
        with self.lock:
            self.stopping.set()
            if self.process:
                with contextlib.suppress(ProcessLookupError):
                    self.process.kill()
        self.join()

    def __enter__(self):
        self.start()
        return self

    def __exit__(self, kind, *_):
        try:
            if kind is None:
                self.join(HELPER_SECONDS)
        finally:
            self.stop()


def restart_until_met(what, one_round):
    """Repeats a round until one counts. one_round gets the number of the try and returns why it does not count."""
    for n in range(RESTARTS):
        reason = one_round(n)
        if not reason:
            return
        print("    not counted: restart %d: %s" % (n + 1, reason), flush=True)
    raise Problem("none of %d restarts met %s, the last one: %s" % (RESTARTS, what, reason))


def restart_running_visor(check, watcher, n):
    """A finish and a start while a visor shuts down, and one more finish 1, 2 and 3 s after that. Returns why the
    round does not count, or the time of the start and those of the finishes."""
    ending, starting = "restart/ending-%d" % n, "restart/starting-%d" % n
    tasks = [ending] + ["%s-%d" % (ending, seconds) for seconds in (1, 2, 3)]
    with clients(check.args, "poller", "starter", *("ender-%d" % k for k in range(4))) as (poller, starter, *enders):
        numbers = [ender.started(task) for ender, task in zip(enders, tasks)]
        offset = len(visor_log(check.args))
        errors = []

        def restart():
            try:
                check.step("restart_visor")
            except (Problem, OSError, ValueError) as error:
                errors.append(error)

        step = threading.Thread(target=restart, daemon=True)
        step.start()
        # The visor says itself when it is shutting down. After that it answers nothing else for up to 3 s.
        status = CL_SUCCESS
        while status == CL_SUCCESS and step.is_alive():
            status = poller.call("ListTaskClaims", chronicle=CHRONICLE, prefix=ending, exact=True)["status"]
            time.sleep(0.005)
        if status == CL_ERR_SHUTDOWN_INCOMPLETE:
            stopped = time.monotonic()
            starter.send("start", chronicle=CHRONICLE, task=starting, holder="starter")
            for seconds, (ender, task, number) in enumerate(zip(enders, tasks, numbers)):
                time.sleep(max(0, stopped + seconds - time.monotonic()))
                ender.send("finish", chronicle=CHRONICLE, task=task, number=number, outcome="Done", text="in the restart")
        step.join()
        if errors:
            raise errors[0]
        if status != CL_ERR_SHUTDOWN_INCOMPLETE:
            return "the visor answered %d and not that it was shutting down" % status, None
        new, ends = starter.receive(HELPER_SECONDS), [ender.receive(HELPER_SECONDS) for ender in enders]
    if player_came_late(new, visor_log(check.args)[offset:]):
        return "the start came after the keeper and before the player", None
    check.expect(new["answer"] == "Start", "a start while the visor shut down: %s" % brief(new))
    for seconds, (task, done) in enumerate(zip(tasks, ends)):
        what = "a finish %d s after the visor began to shut down" % seconds
        check.expect(done["answer"] == "Done" and not done["record_missing"], "%s: %s, record missing: %s" %
                     (what, brief(done), done["record_missing"]))
        claim = claims_of(check, watcher, task)[0]
        records = [(row["kind"], row["text"], row["id"]) for row in records_of(watcher, task, time.time_ns())]
        check.expect(claim["state"] == "Done" and records == [("task.done", "in the restart", claim["result"])],
                     "%s: the claim is %s with result %s, the outcome records are %s" %
                     (what, claim["state"], claim["result"], records))
    return None, (new["end"] - new["start"], [done["end"] - done["start"] for done in ends])


def check_restart(check):
    waits = 'echo $$ > %s.pid; until [ -e %s.go ]; do sleep 0.05; done; echo %s ended'
    with clients(check.args, "watcher") as (watcher,), shell(check.args, "restart") as work:
        create_chronicle(watcher)
        jobs = {}
        for name in ("through", "within"):
            first = work.claim("start", "--task", "restart/" + name, "--seconds", "600")
            jobs[name] = first["number"], work.start(
                name, "chronolog-claim", "run", "--task", "restart/" + name, "--number", str(first["number"]), "--until",
                first["claim"]["until_ns"], "--check-every", "2", "--text", name, "--", "bash", "-c", waits % ((name,) * 3))
        for name in jobs:
            wait_until(lambda: work.file(name + ".pid"), JOB_SECONDS, "the start of the command " + name)

        def go(name):
            open(work.path(name + ".go"), "w").close()

        single = work.claim("start", "--task", "restart/single-finish", "--seconds", "600")["number"]
        check.step("kill_visor")
        since = time.monotonic()
        # Without the lookup: this is about the connection, and a late player would make the lookup fail.
        waiting = {
            "single-start": work.start("single-start", "chronolog-claim", "start", "--task", "restart/single-start",
                                       "--no-lookup", "--json"),
            "single-finish": work.start("single-finish", "chronolog-claim", "finish", "--task", "restart/single-finish",
                                        "--number", str(single), "--outcome", "done", "--text", "single", "--json")}
        for name in jobs:
            wait_until(lambda: "The command goes on until" in work.file(name + ".err"), JOB_SECONDS,
                       "a check of %s without an answer" % name)
        go("within")
        wait_until(lambda: "trying to save its outcome" in work.file("within.err"), JOB_SECONDS,
                   "a try to save the outcome without a visor")
        check.expect(jobs["within"][1].poll() is None and "visor" not in check.step("daemons")["daemons"],
                     "the job did not wait for the visor")
        # The first try of the two single commands to connect ends after 5 s.
        time.sleep(max(0, since + 7 - time.monotonic()))
        check.expect(all(job.poll() is None for job in waiting.values()),
                     "chronolog-claim start and finish did not wait for the visor: %s, %s" %
                     (work.file("single-start.out"), work.file("single-finish.out")))
        outages, took = [], []

        def early_round(n):
            if n:
                check.step("kill_visor")
            with EarlyStart(check.args, work, "restart/new-%d" % n) as early:
                check.step("start_visor")
                outages.append(time.monotonic() - since)
            answer = early.answer
            if player_came_late(answer, early.log()):
                return "the start came after the keeper and before the player"
            check.expect(answer["answer"] == "start", "a start directly after the restart: %s (%s), %s" %
                         (answer["answer"], answer["status"], answer["reason"]))
            if answer["answer"] == "start" and not early.before_keeper():
                return "the start came after the keeper had registered"
            took.append(early.took)
            return None

        restart_until_met("the time before the keeper registers", early_round)
        for name, job in waiting.items():
            try:
                code = job.wait(JOB_SECONDS)
            except subprocess.TimeoutExpired:
                raise Problem("chronolog-claim of %s did not end" % name) from None
            check.expect(code == 0, "%s ended with %d: %s" % (name, code, work.file(name + ".out")))
        claim = claims_of(check, watcher, "restart/single-finish")[0]
        records = [(row["kind"], row["text"], row["id"])
                   for row in records_of(watcher, "restart/single-finish", time.time_ns())]
        check.expect(claim["state"] == "Done" and records == [("task.done", "single", claim["result"])],
                     "a finish that began without a visor: the claim is %s with result %s, the outcome records are %s" %
                     (claim["state"], claim["result"], records))
        # Two checks with the new visor.
        time.sleep(5)
        check.expect(runs(int(work.file("through.pid"))) and jobs["through"][1].poll() is None,
                     "the command did not go on: %s" % work.file("through.err"))
        go("through")
        for name, (number, job) in jobs.items():
            try:
                code = job.wait(JOB_SECONDS)
            except subprocess.TimeoutExpired:
                raise Problem("the job %s did not end: %s" % (name, work.file(name + ".err"))) from None
            claim = claims_of(check, watcher, "restart/" + name)[0]
            records = [(row["kind"], row["text"], row["attributes"].get("task.claim_number"), row["id"])
                       for row in records_of(watcher, "restart/" + name, time.time_ns())]
            check.expect(code == 0 and work.file(name + ".out") == name + " ended\n" and
                         (claim["number"], claim["state"]) == (number, "Done"),
                         "%s ended with %d, claim %s: %s" % (name, code, claim, work.file(name + ".err")))
            check.expect(records == [("task.done", name, str(number), claim["result"])],
                         "%s: the outcome records are %s, the claim's result is %s" % (name, records, claim["result"]))
        times = []

        tries = []

        def stopping_round(_):
            tries.append(None)
            reason, found = restart_running_visor(check, watcher, len(tries))
            if not reason:
                times.append(found)
            return reason

        for _ in range(SHUTDOWNS):
            restart_until_met("a visor that shuts down", stopping_round)
        check.count("the visor was gone for %.1f s; 1 command ended during the outage and 1 after it, 2 of 2 outcomes "
                    "recorded; a start and a finish that began without a visor succeeded; a start before the keeper "
                    "had registered again said start after %.1f s (restart %d); in %d "
                    "restarts of a running visor (%d tries), a start in the shutdown took %s, and all %d finishes that began "
                    "0 to 3 s after its begin left 1 record each, the slowest after 0, 1, 2 and 3 s: %s" %
                    (outages[0], took[0], len(outages), len(times), len(tries), ", ".join(ms(start) for start, _ in times),
                     sum(len(ends) for _, ends in times), ", ".join(ms(max(ends)) for ends in zip(*(e for _, e in times)))))


# ------------------------------------------------------------------- main ----


def guarded(check, function, *given):
    """Runs a check, or a part of one. Its end by an error is an error of the check."""
    start = time.monotonic()
    try:
        function(check, *given)
    except (Problem, OSError, subprocess.SubprocessError, LookupError, TypeError, ValueError) as error:
        check.errors.append("%s: %s" % (type(error).__name__, error))
    return time.monotonic() - start


def run_checks(args):
    step = Steps(os.path.join(args.dir, "steps"))
    failed = 0
    state = {}
    first = Check(args, step)
    # The records of check 1 are archived while checks 4 and 2 run. Check 3
    # kills the keeper, so it is the last one.
    took = {1: guarded(first, finish_two_tasks, state)}
    for number, function, given in ((4, check_batch_job, ()), (2, check_crash, ()), (1, check_new_catalog, (state,)),
                                    (5, check_restart, ()), (3, check_stopped, ())):
        check = first if number == 1 else Check(args, step)
        took[number] = took.get(number, 0) + guarded(check, function, *given)
        for error in check.errors:
            print("    check %d: %s" % (number, error.replace("\n", " | ")), flush=True)
        failed += bool(check.errors)
        text = "; ".join(check.counts)
        if check.errors:
            text = "%d errors, first: %s" % (len(check.errors), check.errors[0].replace("\n", " | "))
        print("check %d: %s: %s (%.0f s)" % (number, "FAIL" if check.errors else "PASS", text, took[number]), flush=True)
    return 1 if failed else 0


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("command", choices=("check", "client"))
    parser.add_argument("--config", required=True)
    parser.add_argument("--dir", help="the run directory of one protocol")
    parser.add_argument("--cli", help="the directory of chronolog-claim")
    parser.add_argument("--docs", help="the docs page with the scripts of check 4")
    args = parser.parse_args()
    if args.command == "client":
        return run_client(args)
    # The script ends this process with SIGTERM. Jobs and clients must go too.
    # A second signal must not end their cleanup.
    def on_sigterm(*_):
        signal.signal(signal.SIGTERM, signal.SIG_IGN)
        sys.exit(143)

    signal.signal(signal.SIGTERM, on_sigterm)
    return run_checks(args)


if __name__ == "__main__":
    sys.exit(main())
