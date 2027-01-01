#!/usr/bin/env python3
"""Speed of task claims against a running deployment. It reports and sets no target.

  claims   claims per second and the slowest 1% with 1 and 32 clients, each on its own tasks
  list     a list of 100 among --tasks tasks, and one filtered for a state no task is in
  acquire  acquire and release of a story alone and beside 32 claiming clients

Use a Release build with the visor's catalog on a local disk. PYTHONPATH must hold py_chronolog_client.
The chronicles this run creates are destroyed at the end with their claims, which holds the catalog;
--keep leaves them. It ends with 1 when a call fails, a claim is refused or a list has the wrong length.
SIGTERM and Ctrl-C end the client processes and destroy the chronicles too.
"""

import argparse
import contextlib
import json
import multiprocessing
import multiprocessing.connection
import os
import pickle
import signal
import struct
import sys
import time

CLIENTS = (1, 32)
CLAIM_SECS = 600
LIST_LIMIT = 100
FILLERS = 32
CONNECT_SECS = 120
FILL_SECS = 3600
RESULT_SECS = 60  # from the end of a timed part to the last result: a call, a disconnect, sending
GRACE_SECS = 10  # for all client processes together to end by themselves
END_SECS = 5  # the same after SIGTERM, before SIGKILL
PARENT_CHECK = 64  # claims between two looks at the parent, which take time from the claims
LENGTH = struct.Struct("!Q")  # in front of each message of a client process
READ_BYTES = 1 << 20
SUCCESS = 0


class Signals:
    """The first SIGTERM or Ctrl-C raises SystemExit, so that every cleanup runs; in a held block it waits.

    It holds a flag and not the signal mask: the client library's threads could still take the signal.
    """

    def __init__(self):
        self.number, self.holds, self.raised = None, 0, False

    def install(self):
        for number in (signal.SIGTERM, signal.SIGINT):
            signal.signal(number, self._receive)

    def _receive(self, number, frame):
        self.number = self.number or number
        self._raise_once()

    def _raise_once(self):
        if self.number and not self.holds and not self.raised:
            self.raised = True
            for number in (signal.SIGTERM, signal.SIGINT):
                # Python gives a signal with a handler back its default action before the process has ended.
                signal.signal(number, signal.SIG_IGN)
            sys.exit(128 + self.number)

    @contextlib.contextmanager
    def held(self):
        self.holds += 1
        try:
            yield
        finally:
            self.holds -= 1
            self._raise_once()


signals = Signals()


def connect(config):
    import py_chronolog_client

    with open(config) as conf_file:
        rpc = json.load(conf_file)["chrono_client"]["VisorClientPortalService"]["rpc"]
    client = py_chronolog_client.Client(py_chronolog_client.ClientPortalServiceConf(
        rpc["protocol_conf"], rpc["service_ip"], int(rpc["service_base_port"]), int(rpc["service_provider_id"])))
    status = client.Connect()
    if status != SUCCESS:
        raise RuntimeError(f"Connect failed: {status}")
    return client, py_chronolog_client


def create_chronicle(client, chronicle, chronicles):
    with signals.held():  # else it could exist and not be destroyed
        status = client.CreateChronicle(chronicle)
        if status != SUCCESS:  # one that exists belongs to someone else and must not be destroyed
            raise RuntimeError(f"CreateChronicle failed: {status}")
        chronicles.append(chronicle)
    return chronicle


def milliseconds(latencies):
    """Median, the latency only 1% are slower than, and the slowest."""
    ordered = sorted(latencies)
    if not ordered:
        return "no successful calls"
    rank = lambda share: ordered[max(0, -(-len(ordered) * share // 100) - 1)] * 1000
    return f"median {rank(50):.2f} ms, slowest 1% above {rank(99):.2f} ms, slowest {ordered[-1] * 1000:.2f} ms"


def send(connection, kind, value):
    """One message to the parent. It has its own format, so that the parent can read it in pieces."""
    data = pickle.dumps((kind, value))
    data = memoryview(LENGTH.pack(len(data)) + data)
    while data:
        data = data[os.write(connection.fileno(), data):]


def missing(data):
    """How many bytes of the length or, when that is there, of the message are still to come."""
    if len(data) < LENGTH.size:
        return LENGTH.size - len(data)
    return LENGTH.size + LENGTH.unpack_from(data)[0] - len(data)


def claimer(config, chronicle, prefix, seconds, count, parent_end):
    """Claim new tasks for some seconds, or `count` of them, up to the first failure, if that is not None."""
    signal.signal(signal.SIGINT, signal.SIG_IGN)  # Ctrl-C reaches this process too; the parent ends it
    parent = multiprocessing.parent_process()
    try:
        client, _ = connect(config)
        send(parent_end, "ready", None)
        parent_end.recv()  # the start; EOFError if the parent gave up or is gone
        latencies, failed = [], {}
        deadline = time.monotonic() + seconds
        index = 0
        while index < count if count is not None else time.monotonic() < deadline:
            if index % PARENT_CHECK == 0 and not parent.is_alive():
                return
            started = time.monotonic()
            reply = client.ClaimTask(chronicle, f"{prefix}-{index:07d}", prefix, CLAIM_SECS)
            if reply.status == SUCCESS:
                latencies.append(time.monotonic() - started)
            else:
                failed[reply.status] = failed.get(reply.status, 0) + 1
                if count is not None:
                    break
            index += 1
        ended = time.monotonic()  # before Disconnect, which is no part of the claims
        client.Disconnect()
        send(parent_end, "done", (latencies, failed, ended))
    except (EOFError, BrokenPipeError, ConnectionResetError):
        pass  # nobody reads this process's results any more
    except Exception as error:
        with contextlib.suppress(OSError):
            send(parent_end, "error", f"{prefix}: {error!r}")


class Claimers:
    """Client processes, all stopped when the `with` block ends.

    Each has a pipe of its own. A process that dies closes it, also halfway through a message. The parent
    reads only what has arrived, so it waits nowhere but in _collect, up to the deadline.
    """

    def __init__(self, config, chronicle, label, clients, seconds=0, counts=None):
        self.config, self.chronicle, self.label = config, chronicle, label
        self.clients, self.seconds, self.counts = clients, seconds, counts
        self.processes = {}  # by the parent's end of the pipe

    def __enter__(self):
        context = multiprocessing.get_context("spawn")
        try:
            with signals.held():  # a process whose start is cut short would be in no list
                for n in range(self.clients):
                    ours, theirs = context.Pipe()
                    with theirs:
                        process = context.Process(
                            target=claimer, daemon=True,
                            args=(self.config, self.chronicle, f"{self.label}-{n:02d}", self.seconds,
                                  self.counts[n] if self.counts else None, theirs))
                        process.start()
                        self.processes[ours] = process
            self._collect("ready", CONNECT_SECS)
        except BaseException:
            self._end(grace=0)
            raise
        return self

    def __exit__(self, kind, error, trace):
        self._end(grace=0 if kind else GRACE_SECS)

    def _end(self, grace):
        """All processes are ended together, so 32 that hang take no longer than one."""
        try:
            for connection in self.processes:
                connection.close()
            self._join(grace)
        finally:
            with signals.held():
                for end in ("terminate", "kill"):
                    for process in self.processes.values():
                        getattr(process, end)()
                    self._join(END_SECS)

    def _join(self, seconds):
        deadline = time.monotonic() + seconds
        for process in self.processes.values():
            process.join(max(0, deadline - time.monotonic()))

    def _collect(self, kind, seconds):
        """One message of a kind from every process; a process that failed or died raises at once."""
        values, waiting = [], {connection: bytearray() for connection in self.processes}
        deadline = time.monotonic() + seconds
        while waiting:
            left = deadline - time.monotonic()
            # Without time left, wait() would still return the pipes that can be read.
            ready = multiprocessing.connection.wait(waiting, left) if left > 0 else []
            if not ready:
                raise RuntimeError(f"no {kind} from {len(waiting)} client processes within {seconds:.0f} s")
            for connection in ready:
                message = self._read(connection, waiting[connection])
                if message is None:
                    continue
                found, value = message
                if found == "error":
                    raise RuntimeError(f"a client process failed: {value}")
                values.append(value)
                del waiting[connection]
        return values

    def _read(self, connection, data):
        """Adds what has arrived to `data`, but no byte of a next message. Returns the message once it is whole."""
        try:
            piece = os.read(connection.fileno(), min(missing(data), READ_BYTES))
        except OSError:
            piece = b""
        if not piece:
            raise self._died(connection)
        data += piece
        return None if missing(data) else pickle.loads(data[LENGTH.size:])

    def _died(self, connection):
        process = self.processes[connection]
        process.join(1)
        return RuntimeError(f"a client process died, exit code {process.exitcode}")

    def start(self):
        self.started = time.monotonic()
        for connection in self.processes:
            try:
                connection.send("start")
            except OSError:
                raise self._died(connection) from None

    def any_ended(self):
        return bool(multiprocessing.connection.wait(self.processes, 0))

    def finish(self):
        latencies, failed, ended = [], {}, self.started
        for part, errors, last in self._collect("done", FILL_SECS if self.counts else self.seconds + RESULT_SECS):
            latencies += part
            ended = max(ended, last)
            for status, count in errors.items():
                failed[status] = failed.get(status, 0) + count
        return latencies, failed, ended - self.started


def measure_claims(args, client, run, chronicles, problems):
    chronicle = create_chronicle(client, f"{run}-claims", chronicles)
    for clients in CLIENTS:
        with Claimers(args.config, chronicle, f"rate{clients}", clients, seconds=args.seconds) as claimers:
            claimers.start()
            latencies, failed, elapsed = claimers.finish()
        print(f"claims, {clients} client(s): {len(latencies)} in {elapsed:.1f} s = {len(latencies) / elapsed:.0f}/s; "
              f"{milliseconds(latencies)}; refused or failed {failed or 0}", flush=True)
        if failed or not latencies:
            problems.append(f"claims with {clients} client(s): refused or failed {failed or 'all'}")


def measure_list(args, client, module, run, chronicles, problems):
    chronicle = create_chronicle(client, f"{run}-list", chronicles)
    fillers = min(FILLERS, args.tasks)
    share, rest = divmod(args.tasks, fillers)
    with Claimers(args.config, chronicle, "fill", fillers,
                  counts=[share + (n < rest) for n in range(fillers)]) as claimers:
        claimers.start()
        latencies, failed, elapsed = claimers.finish()
    print(f"list: filled {len(latencies)} tasks in {elapsed:.0f} s; failed {failed or 0}", flush=True)
    if failed or len(latencies) != args.tasks:
        problems.append(f"filling the list: {len(latencies)} of {args.tasks} tasks, failed {failed or 0}")
    for label, states, expected in (("list of 100", None, min(LIST_LIMIT, len(latencies))),
                                    ("list filtered for a state no task is in", [module.TaskClaimState.Done], 0)):
        times, returned = [], None
        for _ in range(args.repeats):
            started = time.monotonic()
            reply = client.ListTaskClaims(chronicle, states=states, limit=LIST_LIMIT)
            times.append(time.monotonic() - started)
            if reply.status != SUCCESS:
                raise RuntimeError(f"ListTaskClaims failed: {reply.status}")
            returned = len(reply.claims)
            if returned != expected:
                problems.append(f"{label}: returned {returned}, expected {expected}")
                break
        print(f"{label} among {len(latencies)}: returned {returned}; {milliseconds(times)}", flush=True)


def acquire_release(client, chronicle, story, seconds, stop=lambda: False):
    latencies = []
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline and not stop():
        started = time.monotonic()
        status, handle = client.AcquireStory(chronicle, story)
        if status != SUCCESS:
            raise RuntimeError(f"AcquireStory failed: {status}")
        status = client.ReleaseStory(chronicle, story)
        if status != SUCCESS:
            raise RuntimeError(f"ReleaseStory failed: {status}")
        latencies.append(time.monotonic() - started)
    return latencies


def measure_acquire(args, client, run, chronicles, problems):
    chronicle = create_chronicle(client, f"{run}-acquire", chronicles)
    alone = acquire_release(client, chronicle, "story", args.seconds)
    print(f"acquire and release alone: {len(alone)}; {milliseconds(alone)}", flush=True)
    # The claimers run a little longer on both sides of the acquires.
    with Claimers(args.config, chronicle, "beside", 32, seconds=args.seconds + 2) as claimers:
        claimers.start()
        time.sleep(1)
        beside = acquire_release(client, chronicle, "story", args.seconds, claimers.any_ended)
        latencies, failed, elapsed = claimers.finish()
    print(f"acquire and release beside 32 claiming clients: {len(beside)}; {milliseconds(beside)}; "
          f"claims meanwhile {len(latencies) / elapsed:.0f}/s, failed {failed or 0}", flush=True)
    if failed or not latencies:
        problems.append(f"claims beside acquire: refused or failed {failed or 'all'}")


def destroy(client, chronicles, problems):
    for chronicle in chronicles:
        started = time.monotonic()
        status = client.DestroyChronicle(chronicle)
        print(f"destroyed {chronicle}: status {status}, {(time.monotonic() - started) * 1000:.0f} ms", flush=True)
        if status != SUCCESS:
            problems.append(f"DestroyChronicle({chronicle}) returned {status}")


def at_least_one(kind):
    def parse(text):
        value = kind(text)
        if not value >= 1:
            raise argparse.ArgumentTypeError(f"{text} is below 1")
        return value

    return parse


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--config", required=True, help="client configuration JSON")
    parser.add_argument("--seconds", type=at_least_one(float), default=20,
                        help="length of each timed part (default 20)")
    parser.add_argument("--tasks", type=at_least_one(int), default=100000,
                        help="tasks in the listed chronicle (default 100000)")
    parser.add_argument("--repeats", type=at_least_one(int), default=50, help="list calls of each kind (default 50)")
    parser.add_argument("--only", choices=["claims", "list", "acquire"], action="append")
    parser.add_argument("--keep", action="store_true", help="do not destroy the chronicles")
    args = parser.parse_args()
    parts = args.only or ["claims", "acquire", "list"]
    run = f"TaskClaimSpeed{time.time_ns()}"
    signals.install()
    client, module = connect(args.config)
    chronicles, problems = [], []
    try:
        if "claims" in parts:
            measure_claims(args, client, run, chronicles, problems)
        if "acquire" in parts:
            measure_acquire(args, client, run, chronicles, problems)
        if "list" in parts:
            measure_list(args, client, module, run, chronicles, problems)
    except Exception as error:
        problems.append(str(error))
    finally:
        with signals.held():
            try:
                if not args.keep:
                    destroy(client, chronicles, problems)
            finally:
                client.Disconnect()
    for problem in problems:
        print(f"FAILED: {problem}", flush=True)
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main())
