#!/usr/bin/env python3
"""Run the same cases with task claims and with lock files, and print who was told to start.

Three ways:
  claim  a ChronoLog task claim, through py_chronolog_client.TaskClaims
  lock   a lock file made with O_CREAT|O_EXCL; the result is written into it
  timed  a lock file that also holds an end time and is replaced when that is over

Cases: two sides claim at once (race), the holder is killed (killed), two sides claim
when its time ends (expiry), a finished task (finished), a new batch job (new_job),
the holder asks how long it still has (left).

Each side is a process of its own. The sides wait for one line from this script before
they claim, so both start together. One host, two processes:

  lock_file_comparison.py --ways lock,timed --dir /tmp/lock-files

Two containers or hosts: give absolute paths on the shared file system for the script,
--config, --dir and --python (an interpreter that exists on both), because the sides start
in another directory. The claim way also needs the variables below there:

  /mnt/shared/lock_file_comparison.py --dir /mnt/shared/locks --config /mnt/shared/client.json \\
      --python /usr/bin/python3 \\
      --side-a 'ssh c2 env PYTHONPATH=/opt/cl/lib LD_LIBRARY_PATH=/opt/cl/lib FI_TCP_IFACE=eth0' \\
      --side-b 'ssh c3 env PYTHONPATH=/opt/cl/lib LD_LIBRARY_PATH=/opt/cl/lib FI_TCP_IFACE=eth0' \\
      --new-job /mnt/shared/restart_chronolog_with_an_empty_catalog.sh
"""

import argparse
import json
import math
import os
import queue
import shlex
import signal
import subprocess
import sys
import threading
import time
import urllib.parse
import uuid

# A side starts claiming this long before the end of the holder's time, and goes on this long after it.
LEAD, TAIL = 0.05, 0.2
# A busy side ends this long after its input has ended. Less than the 10 s that Side.close() waits.
LEFT_BEHIND = 5
# The --new-job command gets this long to end after SIGTERM, before SIGKILL.
GRACE = 5
# What a side asks for in place of --ttl where its time plays no part in the case: both sides in finished
# and new_job, and the side that asks for the task of the killed holder. It is a launcher's time, the task
# claim helper's default. The time asked for also limits the claim's lookup of earlier outcomes, and on a
# new deployment, right after a restart or after an earlier claim ended that lookup takes up to about 10 s,
# so a very short claim is answered Unknown.
ASK = 600
# What finish returns if the claim is finished but its outcome record was not written
RECORD_MISSING = "record_missing"
# CL_ERR_CHRONICLE_EXISTS
CHRONICLE_EXISTS = -6
# The only argument of a side's process; see Side.
ARGUMENTS_ON_STDIN = "--arguments-on-stdin"


def answer(start, state, left=None, result=False, free_in=None, detail=""):
    """What one side learnt from one request. free_in: when the others can take the task over."""
    return {"start": start, "state": state, "left": left, "result": result, "free_in": free_in, "detail": detail}


# ---------------------------------------------------------------- the ways


class LockFile:
    """Whoever creates the file holds the task. It has no end time."""

    setup = (
        "A directory that every side can reach, and about 60 lines of code. No server. There is no end time, "
        "so a crashed holder's file stays until a person deletes it."
    )

    def __init__(self, directory, holder):
        self.directory, self.holder = directory, holder

    def path(self, task):
        return os.path.join(self.directory, urllib.parse.quote(task, safe="") + ".lock")

    def create(self, path, data):
        """Make the file only if it does not exist yet."""
        try:
            fd = os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o644)
        except FileExistsError:
            return False
        self.write(fd, data)
        return True

    def write(self, fd, data):
        try:
            rest = json.dumps(data).encode()
            while rest:  # a write may be short
                rest = rest[os.write(fd, rest) :]
            os.fsync(fd)
        finally:
            os.close(fd)
        directory = os.open(self.directory, os.O_RDONLY)
        try:
            os.fsync(directory)
        finally:
            os.close(directory)

    def rename_over(self, path, data):
        """A reader sees the old content or the new one, never a part."""
        temporary = f"{path}.{uuid.uuid4().hex}"
        self.write(os.open(temporary, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o644), data)
        os.rename(temporary, path)

    def read(self, task):
        """None while the creator has not written the content yet."""
        try:
            with open(self.path(task)) as handle:
                return json.load(handle)
        except (FileNotFoundError, ValueError):
            return None

    def claim(self, task, seconds):
        if self.create(self.path(task), {"holder": self.holder}):
            return answer(True, "start")
        data = self.read(task) or {}
        done = "result" in data
        return answer(False, "done" if done else "held", result=done, detail=data.get("holder", ""))

    def finish(self, task):
        self.rename_over(self.path(task), {"holder": self.holder, "result": "result of " + task})
        return True

    def left(self, task):
        return None


class TimedLockFile(LockFile):
    """A lock file with an end time on the writer's clock.

    Another side takes it over only a margin after that time, because it compares with its own
    clock. Renaming alone would let two sides replace the same ended file, so before a takeover or
    a finish a side creates a second file named after that end time; only one side can.
    """

    setup = (
        "A directory that every side can reach, about 110 lines of code, hosts whose clocks agree within the "
        "margin, and one small extra file per takeover or finish. A side killed between the extra file and the rename "
        "leaves the task stuck until a person deletes it. Containers on one host share a clock, so a run "
        "there does not test a difference."
    )

    def __init__(self, directory, holder, margin):
        super().__init__(directory, holder)
        self.margin = margin

    def new_content(self, seconds):
        return {"holder": self.holder, "until": time.time() + seconds}

    def started(self, seconds):
        return answer(True, "start", left=seconds, free_in=seconds + self.margin)

    def claim(self, task, seconds):
        if self.create(self.path(task), self.new_content(seconds)):
            return self.started(seconds)
        data = self.read(task)
        if data is None:
            return answer(False, "held")
        if "result" in data:
            return answer(False, "done", result=True, detail=data["holder"])
        left = data["until"] - time.time()
        if left + self.margin > 0 or not self.replace(task, data, seconds):
            return answer(False, "held", left=max(left, 0), detail=data["holder"])
        return self.started(seconds)

    def replace(self, task, old, seconds):
        """Take over the ended content `old`. False if another side did, or its holder finished."""
        if not self.reserve(task, old) or self.read(task) != old:
            return False
        self.rename_over(self.path(task), self.new_content(seconds))
        return True

    def reserve(self, task, old):
        """The right to rename over the content `old`, which one side gets."""
        return self.create(f"{self.path(task)}.over-{old['until']!r}", {"holder": self.holder})

    def finish(self, task):
        """False, and nothing written, if another side has taken the task over."""
        data = self.read(task)
        if not data or data["holder"] != self.holder or not self.reserve(task, data):
            return False
        self.rename_over(self.path(task), dict(data, result="result of " + task))
        return True

    def left(self, task):
        data = self.read(task)
        return max(data["until"] - time.time(), 0) if data else None


class TaskClaimWay:
    """ChronoLog keeps the claim. Times are on the visor's clock."""

    setup = (
        "A running ChronoLog deployment (visor, keepers, graphers, players), a chronicle, and a client with "
        "a query service. A new job needs the archive of the earlier one to know what was finished."
    )

    def __init__(self, args, holder):
        import py_chronolog_client as m

        self.m, self.holder, self.chronicle, self.numbers = m, holder, args.chronicle, {}
        visor = [args.protocol, args.visor_ip, args.visor_port, args.visor_provider]
        query = [args.protocol, args.query_ip, args.query_port, args.query_provider]
        if args.config:
            with open(args.config) as handle:
                conf = json.load(handle)["chrono_client"]
            for target, block in ((visor, "VisorClientPortalService"), (query, "ClientQueryService")):
                rpc = conf[block]["rpc"]
                for i, key in enumerate(("protocol_conf", "service_ip", "service_base_port", "service_provider_id")):
                    target[i] = type(target[i])(rpc.get(key, target[i]))
            # both sides may run on one host, so the query service takes any free port
            query[2] = args.query_port
        self.client = m.Client(m.ClientPortalServiceConf(*visor), m.ClientQueryServiceConf(*query))
        status = self.client.Connect()
        if status != 0:
            raise RuntimeError(f"Connect returned {status}")
        status = self.client.CreateChronicle(self.chronicle)
        if status not in (0, CHRONICLE_EXISTS):
            raise RuntimeError(f"CreateChronicle returned status {status}")
        self.tasks = m.TaskClaims(self.client, self.chronicle)

    def claim(self, task, seconds):
        began = time.monotonic()
        reply = self.tasks.start(task, self.holder, seconds=max(1, math.ceil(seconds)))
        claim = reply.claim
        left = None
        if claim is not None and claim.state == self.m.TaskClaimState.Held:
            # reply.now is the visor's time of the claim; the lookup after it has taken some more
            left = max((claim.until - reply.now) / 1e9 - (time.monotonic() - began), 0)
        started = reply.answer == self.m.TaskAnswer.Start
        if started:
            self.numbers[task] = claim.number
        return answer(
            started,
            reply.answer.name,
            left=left,
            result=claim is not None and claim.result is not None,
            free_in=left if started else None,
            detail=f"status {reply.status} {reply.reason}".strip(),
        )

    def finish(self, task):
        result = self.m.EventId(self.chronicle, "results", time.time_ns(), 0, 0)
        reply = self.tasks.finish(task, self.numbers[task], self.m.TaskClaimState.Done, result=result)
        if reply.answer != self.m.TaskAnswer.Done:
            raise RuntimeError(f"finish returned {reply.status} {reply.reason}")
        return RECORD_MISSING if reply.record_missing else True

    def claims_of(self, task):
        reply = self.client.ListTaskClaims(self.chronicle, prefix=task, exact=True)
        if reply.status != 0:
            raise RuntimeError(f"ListTaskClaims returned status {reply.status}")
        return reply

    def known(self, task):
        """How many claims of the task the visor knows."""
        return len(self.claims_of(task).claims)

    def left(self, task):
        reply = self.claims_of(task)
        if not reply.claims:
            return None
        return max(reply.claims[0].until - reply.now, 0) / 1e9

    def close(self):
        self.client.Disconnect()


def make_way(args, name, holder):
    if name == "claim":
        return TaskClaimWay(args, holder)
    directory = os.path.join(args.dir, args.run)
    if name == "lock":
        return LockFile(directory, holder)
    return TimedLockFile(directory, holder, args.margin)


# ---------------------------------------------------------------- the two sides


def race_at_end(way, task, seconds, window):
    """Claim again and again until told to start or the window is over."""
    deadline = time.monotonic() + window
    while True:
        reply = way.claim(task, seconds)
        if reply["start"] or time.monotonic() >= deadline:
            return reply
        time.sleep(0.005)


def poll_until_free(way, task, seconds, window):
    began = time.monotonic()
    while True:
        reply = way.claim(task, seconds)
        reply["after"] = time.monotonic() - began
        if reply["start"] or reply["after"] >= window:
            return reply
        time.sleep(0.05)


def requests():
    """The lines of standard input. If it ends while the side is busy, the side ends a little later."""
    lines = queue.Queue()

    def read():
        for line in sys.stdin:
            lines.put(line)
        lines.put(None)
        # The script is gone or has given up; behind ssh nothing else would end this side.
        time.sleep(LEFT_BEHIND)
        os._exit(1)

    threading.Thread(target=read, daemon=True).start()
    return iter(lines.get, None)


def serve(args):
    """One side: answer the requests of the main process, one JSON line each."""
    name, holder = args.worker
    # the client library may print; keep standard output for the answers
    replies = os.fdopen(os.dup(1), "w")
    os.dup2(2, 1)
    lines = requests()  # before make_way: the input may end during a slow connect
    try:
        way = make_way(args, name, holder)
    except RuntimeError as error:
        print(json.dumps({"error": str(error)}), file=replies, flush=True)
        return
    operations = {
        "claim": way.claim,
        "finish": way.finish,
        "left": way.left,
        "known": lambda *a: way.known(*a),
        "race_at_end": lambda *a: race_at_end(way, *a),
        "poll_until_free": lambda *a: poll_until_free(way, *a),
    }
    print(json.dumps("ready"), file=replies, flush=True)
    for line in lines:
        operation, arguments = json.loads(line)
        if operation == "die":
            os.kill(os.getpid(), signal.SIGKILL)
        began = time.monotonic()
        try:
            reply = operations[operation](*arguments)
        except RuntimeError as error:
            reply = {"error": str(error)}
        else:
            if operation == "claim":
                reply["took"] = time.monotonic() - began
        print(json.dumps(reply), file=replies, flush=True)
    if name == "claim":
        way.close()


class TimeLimit(Exception):
    pass


class Side:
    """A process of its own, on this host or behind the command prefix of --side-a or --side-b."""

    def __init__(self, args, way, letter, deadline):
        prefix = shlex.split(args.side_a if letter == "a" else args.side_b)
        # The side reads its arguments from standard input: ssh would split any that holds a space.
        command = prefix + [args.python, "-B", os.path.abspath(__file__), ARGUMENTS_ON_STDIN]
        arguments = [*args.argv, "--run", args.run, "--worker", way, "holder-" + letter]
        self.letter, self.deadline = letter, deadline
        self.process = subprocess.Popen(command, stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True)
        self.lines = queue.Queue()
        self.reader = threading.Thread(target=self.read, daemon=True)
        self.reader.start()
        self.write(arguments)

    def read(self):
        for line in self.process.stdout:
            self.lines.put(line)
        self.lines.put(None)

    def write(self, value):
        try:
            self.process.stdin.write(json.dumps(value) + "\n")
            self.process.stdin.flush()
        except BrokenPipeError:
            pass  # the side has ended; receive() says with which code

    def send(self, operation, *arguments):
        self.write([operation, arguments])

    def receive(self):
        try:
            line = self.lines.get(timeout=max(self.deadline - time.monotonic(), 0))
        except queue.Empty:
            raise TimeLimit
        if line is None:
            raise RuntimeError(f"side {self.letter} stopped with exit code {self.process.wait()}")
        reply = json.loads(line)
        if isinstance(reply, dict) and "error" in reply:
            raise RuntimeError(reply["error"])
        return reply

    def call(self, operation, *arguments):
        self.send(operation, *arguments)
        return self.receive()

    def kill(self):
        """SIGKILL, sent by the side to itself so that it also reaches a remote one."""
        self.send("die")
        self.process.wait(timeout=10)

    def close(self):
        """End of input ends the side; kill it if it does not end."""
        try:
            self.process.stdin.close()
            self.process.wait(timeout=10)
        except (OSError, subprocess.TimeoutExpired):
            self.process.kill()
            self.process.wait()
        self.reader.join(timeout=5)
        self.process.stdout.close()


class Tally:
    """How many sides were told to start in each round. Rounds with two keep their lines."""

    def __init__(self):
        self.starts, self.unknown, self.kept = {0: 0, 1: 0, 2: 0}, 0, []

    def add(self, number, replies):
        started = sum(reply["start"] for reply in replies)
        self.starts[started] += 1
        self.unknown += sum(reply["state"] == "Unknown" for reply in replies)
        if started == 2:
            self.kept.append(f"round {number}: a={json.dumps(replies[0])} b={json.dumps(replies[1])}")

    def __str__(self):
        text = "rounds {}, told to start: none {}, one {}, two {}".format(
            sum(self.starts.values()), self.starts[0], self.starts[1], self.starts[2]
        )
        if self.unknown:
            text += f", unknown answers {self.unknown}"
        return "\n".join([text] + ["  " + line for line in self.kept])


# ---------------------------------------------------------------- the cases
# Each gets the arguments, a function that starts sides (a and b unless told
# otherwise), a task name, and `report`, which takes the lines to print (the last
# call wins, so that a case stopped by its time limit still shows its finished
# rounds). A case that returns False has failed.


def not_refused(reply):
    """A refused claim, such as one in a chronicle that is being destroyed, is no result of a case."""
    if reply.get("state") == "Refused":
        raise RuntimeError(f"the task claim was refused: {reply['detail']}")
    return reply


def both(a, b, operation, *arguments):
    """Both sides are waiting for their line, so this is the barrier they start at."""
    a.send(operation, *arguments)
    b.send(operation, *arguments)
    return [not_refused(a.receive()), not_refused(b.receive())]


def sleep_until(moment, deadline):
    time.sleep(max(min(moment, deadline) - time.monotonic(), 0))
    if moment > deadline or time.monotonic() >= deadline:
        raise TimeLimit


def has_living_members(group):
    for name in filter(str.isdigit, os.listdir("/proc")):
        try:
            with open(f"/proc/{name}/stat", encoding="utf-8", errors="replace") as file:
                state, _, its_group = file.read().rsplit(")", 1)[1].split()[:3]
        except OSError:
            continue  # it has ended meanwhile
        if int(its_group) == group and state not in "ZX":
            return True
    return False


def end_group(process):
    """End every process of the group that `process` leads.

    The leader is reaped last. Until then the group keeps its id, so no signal can reach another group.
    """
    try:
        for number in (signal.SIGTERM, signal.SIGKILL):
            os.killpg(process.pid, number)
            end = time.monotonic() + GRACE
            while has_living_members(process.pid) and time.monotonic() < end:
                time.sleep(0.05)
    except OSError:
        pass  # none that this user may signal
    process.poll()


def exit_of(process):
    """How the process has ended, or None while it runs. It is not reaped, so its group keeps its id."""
    return os.waitid(os.P_PID, process.pid, os.WEXITED | os.WNOHANG | os.WNOWAIT)


def run_new_job(command, deadline):
    """Run the restart command in a process group of its own, which ends at the time limit, SIGTERM or Ctrl-C.

    What a command that ended by itself has started goes on: the new daemons. When a signal has come, only a command
    that ended with 0 counts as complete. Nothing is started when the time is over or a signal has come before.
    """
    # A signal is only noted until the group is gone, so none can come between the start and the clean-up.
    caught, before, process, ended = [], {}, None, False
    for number in (signal.SIGTERM, signal.SIGINT):
        if signal.getsignal(number) is not signal.SIG_IGN:
            before[number] = signal.signal(number, lambda received, frame: caught.append(received))
    try:
        if not caught and time.monotonic() < deadline:
            process = subprocess.Popen(command, shell=True, start_new_session=True)
            while exit_of(process) is None and not caught and time.monotonic() < deadline:
                time.sleep(0.05)
            left = exit_of(process)
            complete = left is not None and (left.si_code, left.si_status) == (os.CLD_EXITED, 0)
            ended = left is None or (bool(caught) and not complete)
            if not ended:
                process.wait()
        if ended:
            end_group(process)
            print("the --new-job command was ended; the deployment may be incomplete", flush=True)
    finally:
        for number, handler in before.items():
            signal.signal(number, handler)
    if caught:
        signal.raise_signal(caught[0])
    if ended or process is None:
        raise TimeLimit
    if process.returncode != 0:
        raise subprocess.CalledProcessError(process.returncode, command)


def start_holder(side, task, seconds):
    """Every case but the races needs a holder; without one it would measure nothing."""
    held = side.call("claim", task, seconds)
    if not held["start"]:
        raise RuntimeError(f"the holder was not told to start: {held}")
    return held


def hold_and_finish(side, task, seconds):
    """The holder's finish, as its way answers it."""
    start_holder(side, task, seconds)
    finished = side.call("finish", task)
    if not finished:
        raise RuntimeError("the holder's finish was refused")
    return finished


def case_race(args, sides, task, report):
    a, b = sides()
    tally = Tally()
    for number in range(args.rounds):
        tally.add(number, both(a, b, "claim", f"{task}/{number}", 60))
        report(str(tally))


def case_expiry(args, sides, task, report):
    a, b, holder = sides("abh")
    tally = Tally()
    for number in range(args.rounds):
        name = f"{task}/{number}"
        held = start_holder(holder, name, args.ttl)
        # a lock file has no end, so its sides claim when the others' time would be over
        free_in = held["free_in"]
        sleep_until(time.monotonic() + (args.ttl if free_in is None else free_in) - LEAD, args.deadline)
        # the sides ask for a long time, so the second one cannot start merely because the first one's ran out
        tally.add(number, both(a, b, "race_at_end", name, 60, LEAD + TAIL))
        report(str(tally) + ("\n  the holder's claim has no end time" if free_in is None else ""))


def case_killed(args, sides, task, report):
    holder, other = sides()
    start_holder(holder, task, args.ttl)
    holder.kill()
    reply = not_refused(other.call("poll_until_free", task, ASK, args.give_up))
    if reply["start"]:
        report(f"free after {reply['after']:.1f} s (the holder asked for {args.ttl:g} s)")
    elif reply["state"] == "Unknown":
        report(
            f"unknown after {reply['after']:.1f} s whether the task is free: {reply['detail']} "
            f"(the holder asked for {args.ttl:g} s)"
        )
    else:
        report(f"still not free after {reply['after']:.1f} s (the holder asked for {args.ttl:g} s)")


def told(reply):
    return "told to start: {}, result found: {}, answered after {:.4f} s".format(
        "yes" if reply["start"] else "no", "yes" if reply["result"] else "no", reply["took"]
    ) + (f" ({reply['state']} {reply['detail']})" if reply["state"] == "Unknown" else "")


def case_finished(args, sides, task, report):
    a, b = sides()
    hold_and_finish(a, task, ASK)
    report(told(not_refused(b.call("claim", task, ASK))))


def case_new_job(args, sides, task, report):
    if args.way == "claim" and not args.new_job:
        report("not run: it needs --new-job, a command that gives ChronoLog an empty catalog")
        return False
    (a,) = sides("a")
    # A new visor finds what was finished only in the outcome record, so without one the case fails. It goes on
    # to show what the new visor answers then.
    missing = ""
    if hold_and_finish(a, task, ASK) == RECORD_MISSING:
        missing = f"the outcome record was not written ({RECORD_MISSING})"
        report(missing)
    a.close()
    if args.way == "claim":
        run_new_job(args.new_job, args.deadline)
    (later,) = sides("b")
    catalog = ""
    if args.way == "claim":
        known = later.call("known", task)
        if known != 0:
            report(f"not a new job: the visor still knew {known} claim(s) of the task")
            return False
        catalog = "; the new visor knew 0 claims of the task"
    line = told(not_refused(later.call("claim", task, ASK))) + catalog
    report(f"{line}; {missing}" if missing else line)
    return not missing


def case_left(args, sides, task, report):
    (a,) = sides("a")
    start_holder(a, task, 60)
    left = a.call("left", task)
    report("unknown" if left is None else f"{left:.1f} s of 60 s")


CASES = {
    "race": case_race,
    "killed": case_killed,
    "expiry": case_expiry,
    "finished": case_finished,
    "new_job": case_new_job,
    "left": case_left,
}


def run_case(args, case, way):
    deadline = time.monotonic() + args.case_limit
    started, lines = [], ["no result"]

    def sides(letters="ab"):
        pair = []
        for letter in letters:
            pair.append(Side(args, way, letter, deadline))
            started.append(pair[-1])  # at once: the next one may fail to start
        for side in pair:
            side.receive()  # ready
        return pair

    def report(text):
        lines[0] = text

    args.way, args.deadline = way, deadline
    ok = True
    try:
        ok = CASES[case](args, sides, f"{args.run}/{case}/{way}", report) is not False
    except TimeLimit:
        lines[0] += f"\n  stopped at the time limit of {args.case_limit:g} s"
        ok = False
    except (RuntimeError, OSError, subprocess.SubprocessError) as error:
        lines[0] += f"\n  failed: {error}"
        ok = False
    finally:
        # only the processes this script started
        for side in started:
            side.close()
    print(f"{case} {way}: {lines[0]}", flush=True)
    return ok


def parse_args(argv):
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--ways", default="claim,lock,timed", help="comma list of claim, lock, timed")
    parser.add_argument("--cases", default=",".join(CASES), help="comma list of " + ", ".join(CASES))
    parser.add_argument("--dir", default="/tmp/lock_file_comparison", help="directory of the lock files")
    parser.add_argument("--rounds", type=int, default=200, help="rounds of race and expiry")
    ttl_help = (
        f"seconds a holder asks for (claims: whole seconds); {ASK} replaces it for both sides in finished and "
        "new_job, and for the other side in killed"
    )
    parser.add_argument("--ttl", type=float, default=1.0, help=ttl_help)
    parser.add_argument("--margin", type=float, default=1.0, help="timed: wait this long after the end time")
    parser.add_argument("--give-up", type=float, default=30.0, help="killed: seconds to wait for the task")
    parser.add_argument("--case-limit", type=float, default=900.0, help="seconds one case may take for one way")
    parser.add_argument("--side-a", default="", help="command put before side a, such as 'ssh c2'")
    parser.add_argument("--side-b", default="", help="command put before side b")
    parser.add_argument("--python", default=sys.executable, help="Python interpreter of the sides")
    parser.add_argument("--new-job", help="new_job: command that restarts ChronoLog with an empty catalog")
    parser.add_argument("--chronicle", default="lock_file_comparison")
    parser.add_argument("--config", help="ChronoLog client config JSON; replaces the --visor-* and --query-ip values")
    parser.add_argument("--protocol", default="ofi+tcp")
    parser.add_argument("--visor-ip", default="127.0.0.1")
    parser.add_argument("--visor-port", type=int, default=5555)
    parser.add_argument("--visor-provider", type=int, default=55)
    parser.add_argument("--query-ip", default="127.0.0.1", help="address the client's query service listens on")
    parser.add_argument("--query-port", type=int, default=0, help="0 takes a free port")
    parser.add_argument("--query-provider", type=int, default=57)
    parser.add_argument("--run", help=argparse.SUPPRESS)
    parser.add_argument("--worker", nargs=2, help=argparse.SUPPRESS)
    parser.set_defaults(deadline=math.inf)  # run_case sets the time at which the case has to end
    args = parser.parse_args(argv)
    if args.rounds < 1:
        parser.error("--rounds must be at least 1")
    for option, chosen, known in (("--ways", args.ways, ("claim", "lock", "timed")), ("--cases", args.cases, CASES)):
        if set(chosen.split(",")) - set(known):
            parser.error(f"{option} takes {', '.join(known)}")
    if (args.side_a or args.side_b) and not all(os.path.isabs(p) for p in (args.dir, args.config) if p):
        parser.error("--dir and --config must be absolute paths with --side-a or --side-b")
    return args


def main():
    argv = sys.argv[1:]
    if argv == [ARGUMENTS_ON_STDIN]:
        argv = json.loads(sys.stdin.readline())
    args = parse_args(argv)
    if args.worker:
        serve(args)
        return 0
    # end through run_case's clean-up; a second SIGTERM does not interrupt it
    def stop(number, frame):
        signal.signal(number, signal.SIG_IGN)
        sys.exit(128 + number)

    signal.signal(signal.SIGTERM, stop)
    args.argv = argv
    args.run = time.strftime("%Y%m%d-%H%M%S-") + uuid.uuid4().hex[:6]
    ways = args.ways.split(",")
    if {"lock", "timed"} & set(ways):
        os.makedirs(os.path.join(args.dir, args.run), exist_ok=True)
        print(f"lock files: {os.path.join(args.dir, args.run)}; holder time {args.ttl:g} s, margin {args.margin:g} s")
    ok = True
    for case in args.cases.split(","):
        for way in ways:
            ok = run_case(args, case, way) and ok
    print("\nWhat each way costs to set up")
    for way, kind in (("claim", TaskClaimWay), ("lock", LockFile), ("timed", TimedLockFile)):
        if way in ways:
            print(f"  {way}: {kind.setup}")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
