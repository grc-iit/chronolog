#!/usr/bin/env python3
"""Time that the lookup of earlier outcomes adds to the start of a task, against a running deployment. It
reports and sets no target.

For each number in --records it writes that many outcome records to a new chronicle, waits until the archive
holds them, and then makes --starts pairs of starts of new tasks, one without the lookup and one with it. The
added time is the difference in a pair. After that --together clients start tasks at the same moments.

At the end it claims --expired tasks for 2 s, lets each claim run out and starts the task again. That start
waits until the read is complete past the end of the old claim, as after a crash of the holder.

Use a Release build. PYTHONPATH must hold py_chronolog_client. --archive is the grapher's archive directory:
the records count as archived when its manifest has them all. The claims and records stay in the chronicles
that this run creates.

When a start gets another answer than "start", or a client process ends, the run ends with an error and
without a result for that part.

The player reads every archive file of the story, so the number of files matters as well as the number of
records. It is printed. --spread writes the records over that many seconds, for more files.
"""

import argparse
import glob
import json
import multiprocessing
import os
import queue
import random
import sys
import time

SUCCESS = 0
OUTCOMES = "task.outcomes"
ARCHIVE_SECS = 900
CALL_SECS = 300


def connect(config):
    import py_chronolog_client

    with open(config) as conf_file:
        conf = json.load(conf_file)["chrono_client"]
    rpc, query = conf["VisorClientPortalService"]["rpc"], conf["ClientQueryService"]["rpc"]
    # The player answers to this host's address. Port 0: every client gets a free one.
    client = py_chronolog_client.Client(
        py_chronolog_client.ClientPortalServiceConf(rpc["protocol_conf"], rpc["service_ip"],
                                                    int(rpc["service_base_port"]), int(rpc["service_provider_id"])),
        py_chronolog_client.ClientQueryServiceConf(query["protocol_conf"], query["service_ip"], 0,
                                                   int(query["service_provider_id"])))
    status = client.Connect()
    if status != SUCCESS:
        raise RuntimeError(f"Connect failed: {status}")
    return client, py_chronolog_client


def summary(seconds):
    ordered = sorted(seconds)
    middle = len(ordered) // 2
    median = ordered[middle] if len(ordered) % 2 else (ordered[middle - 1] + ordered[middle]) / 2
    return f"median {median * 1000:.1f} ms, slowest {ordered[-1] * 1000:.1f} ms"


def archived(root, chronicle):
    """The events of the outcome story that the archive's manifest records, and the number of files."""
    events, files = 0, 0
    for path in glob.glob(os.path.join(root, "%manifest", "*.log")):
        with open(path, errors="replace") as log:
            for line in log:
                try:
                    entry = json.loads(line)
                except ValueError:
                    continue  # the grapher is writing this line
                if entry.get("op") == "publish" and (entry["chronicle"], entry["story"]) == (chronicle, OUTCOMES):
                    events += int(entry["events"])
                    files += 1
    return events, files


def write_records(client, chronicle, count, spread):
    """Records as TaskClaims::finish writes them, of tasks that the measured starts do not ask for."""
    status, story = client.AcquireStory(chronicle, OUTCOMES)
    if status != SUCCESS:
        raise RuntimeError(f"AcquireStory failed: {status}")
    begin = time.monotonic()
    for n in range(count):
        time.sleep(max(0, begin + spread * n / count - time.monotonic()))
        done = story.append_event("done", "task.done", "filler",
                                  {"task.name": f"filler/n={n}", "task.claim_number": str(n + 1)})
        if done.status != SUCCESS:
            raise RuntimeError(f"append_event failed: {done.status}")


def fill(args, client, chronicle, count):
    status = client.CreateChronicle(chronicle)
    if status != SUCCESS:
        raise RuntimeError(f"CreateChronicle failed: {status}")
    write_records(client, chronicle, count, args.spread)
    deadline = time.monotonic() + ARCHIVE_SECS
    while (found := archived(args.archive, chronicle))[0] < count:
        if time.monotonic() > deadline:
            raise RuntimeError(f"only {found[0]} of {count} records are in the archive {args.archive}")
        time.sleep(1)
    time.sleep(args.settle)
    return found[1]


def start(module, helper, task, holder, look_up):
    """The time of one start, which must succeed."""
    begin = time.monotonic()
    result = helper.start(task, holder, look_up=look_up)
    took = time.monotonic() - begin
    if result.answer != module.TaskAnswer.Start:
        raise RuntimeError(f"the start of {task}: {result.answer.name} {result.status} {result.reason}")
    return took


def racer(config, chronicle, name, rounds, barrier, results):
    try:
        client, module = connect(config)
        helper = module.TaskClaims(client, chronicle)
        start(module, helper, f"together/{name}/first", name, True)
        times = []
        for n in range(rounds):
            barrier.wait(CALL_SECS)
            times.append(start(module, helper, f"together/{name}/{n}", name, True))
        results.put(times)
        client.Disconnect()
    except Exception as error:  # the parent ends the run
        results.put(f"{name}: {error!r}")
    results.close()
    results.join_thread()
    # The times are out. Nothing here measures how the client is taken down.
    os._exit(0)


def collect(args, racers, results):
    """The times of all racers. One that fails or ends without its times ends the wait at once."""
    times, received = [], 0
    deadline = time.monotonic() + CALL_SECS + args.starts * 60
    while received < len(racers):
        ended = [process for process in racers if process.exitcode is not None]
        try:
            found = results.get(timeout=0.5)
        except queue.Empty:
            # What a racer sent before its end has arrived by now.
            if len(ended) > received or any(process.exitcode for process in ended):
                raise RuntimeError(f"a client process ended without its times, exit codes "
                                   f"{[process.exitcode for process in racers]}") from None
            if time.monotonic() > deadline:
                raise RuntimeError("the client processes did not end in time") from None
            continue
        if isinstance(found, str):
            raise RuntimeError(f"a client process failed: {found}")
        times += found
        received += 1
    return times


def together(args, chronicle):
    context = multiprocessing.get_context("spawn")
    barrier, results = context.Barrier(args.together), context.Queue()
    racers = [context.Process(target=racer, daemon=True,
                              args=(args.config, chronicle, f"racer-{n}", args.starts, barrier, results))
              for n in range(args.together)]
    try:
        for process in racers:
            process.start()
        times = collect(args, racers, results)
        for process in racers:
            process.join(60)
        return times
    finally:
        for process in racers:
            if process.pid:
                process.kill()


def after_expiry(args, client, module, chronicle):
    """Starts of tasks whose claim has just run out, at random moments of the keepers' chunks."""
    helper = module.TaskClaims(client, chronicle)
    times = []
    for n in range(args.expired):
        time.sleep(random.uniform(0, 10))
        old = helper.start(f"expired/{n}", "crashed", seconds=2, look_up=False)
        if old.answer != module.TaskAnswer.Start:
            raise RuntimeError(f"the first claim of expired/{n}: {old.answer.name} {old.status}")
        # Both times are the visor's, so the clock of this host does not matter.
        time.sleep(max(0, old.claim.until - old.now) / 1e9 + 0.1)
        times.append(start(module, helper, f"expired/{n}", "speed", True))
    print(f"after a claim that ran out, {len(times)} starts: {summary(times)}", flush=True)


def measure(args, client, module, chronicle, count):
    files = fill(args, client, chronicle, count)
    helper = module.TaskClaims(client, chronicle)
    first = start(module, helper, "alone/first", "speed", True)
    print(f"{count} records in {files} archive files; the first start: {first * 1000:.1f} ms", flush=True)
    pairs = [(start(module, helper, f"alone/without/{n}", "speed", False),
              start(module, helper, f"alone/with/{n}", "speed", True)) for n in range(args.starts)]
    print(f"  without the lookup, {len(pairs)} starts: {summary([pair[0] for pair in pairs])}", flush=True)
    print(f"  with the lookup, {len(pairs)} starts: {summary([pair[1] for pair in pairs])}", flush=True)
    print(f"  added by the lookup, {len(pairs)} pairs: {summary([b - a for a, b in pairs])}", flush=True)
    times = together(args, chronicle)
    print(f"  with the lookup, {args.together} clients at once, {len(times)} starts: {summary(times)}", flush=True)


def positive(text):
    if (number := int(text)) < 1:
        raise ValueError
    return number


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--config", required=True, help="client configuration JSON")
    parser.add_argument("--archive", required=True, help="the grapher's archive directory")
    parser.add_argument("--records", type=int, nargs="+", default=[0, 100, 10000],
                        help="numbers of archived outcome records (default 0 100 10000)")
    parser.add_argument("--starts", type=positive, default=50, help="starts of each kind, per client (default 50)")
    parser.add_argument("--together", type=positive, default=8, help="clients that start at once (default 8)")
    parser.add_argument("--expired", type=int, default=10, help="starts after a claim that ran out (default 10)")
    parser.add_argument("--spread", type=float, default=0, help="seconds over which the records are written (default 0)")
    parser.add_argument("--settle", type=float, default=20,
                        help="seconds to wait after the records are archived, until keepers no longer return them "
                             "(default 20)")
    args = parser.parse_args()
    if not os.path.isdir(args.archive):
        sys.exit(f"no archive directory {args.archive}")
    run = f"TaskLookupSpeed{time.time_ns()}"
    try:
        client, module = connect(args.config)
        for count in args.records:
            measure(args, client, module, f"{run}-{count}", count)
        if args.expired:
            after_expiry(args, client, module, f"{run}-{args.records[-1]}")
        client.Disconnect()
    except RuntimeError as error:
        sys.exit(f"task_lookup_speed.py: {error}")


if __name__ == "__main__":
    main()
