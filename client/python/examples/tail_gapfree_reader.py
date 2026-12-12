# Resumable read of one story: py_chronolog_client.StoryTail and Client.TailStory.
#
# Prints each event after a saved position and below the story frontier.
# The position file is JSON with time, has_id, client_id and index. A missing
# file starts at TailPosition.FromStart(). Each event is printed and flushed,
# and the position file is replaced only after the whole batch has been
# flushed. A kill between that flush and the rename repeats the last batch
# and never skips one. A broken stdout pipe exits without saving, so the
# next run repeats that batch too.
#
# playback() is a different call. It returns the last n events in the keepers'
# memory, with no resume position and no completeness claim.
#
# Give --events, --seconds, or both. With both, the run stops when either
# limit is reached. --events counts events printed; a batch that crosses the
# limit is printed in full, and the saved position is the end of that batch.
# --max-wait and --seconds are checked between calls, so one TailStory call
# can still run up to the replay deadline. After a call that returns no
# events, the reader waits out the rest of one poll before calling again.
#
# A record that is not UTF-8 is printed with the bad bytes escaped
# (backslashreplace), so the reader moves past it.
#
# The position file is written to a new temporary file in its directory,
# flushed, fsynced and renamed over the old one.
#
# --expect-manifest names a file of "<time> <payload>" lines, one per event
# the writer stored. After those events have been read, one more next()
# runs, long enough for StoryTail to reach the frontier or to stall for
# one poll. Any event or error from that call fails the run. The run also exits
# 1 unless the printed events match the list in order and their
# (time, client id, index) identities strictly increase. Without the option the
# exit status is unchanged, and the reader does not keep the events.
#
# See writer_client.py for PYTHONPATH, LD_LIBRARY_PATH and the
# py_chronolog_client.so symlink.

import argparse
import json
import os
import sys
import tempfile
import time
from collections import Counter


def parse_args():
    parser = argparse.ArgumentParser(description="Resumable ChronoLog story tail")
    parser.add_argument("--chronicle", default="py_chronicle")
    parser.add_argument("--story", default="my_story")
    parser.add_argument(
        "--config",
        help="ChronoLog client config JSON. VisorClientPortalService and "
        "ClientQueryService supply the connection. Without it, the "
        "--visor-* and --query-* defaults are used.",
    )
    parser.add_argument("--position-file", required=True, help="JSON file of the resume position")
    parser.add_argument(
        "--max-wait",
        type=int,
        default=5000,
        help="milliseconds one StoryTail.next may keep polling for a batch (at least 1). "
        "This and --seconds are checked between calls, so one call can run up to "
        "the replay deadline.",
    )
    parser.add_argument("--events", type=int, help="stop after at least this many events")
    parser.add_argument(
        "--seconds",
        type=float,
        help="stop after this many seconds, checked between calls",
    )
    parser.add_argument("--visor-ip", default="127.0.0.1")
    parser.add_argument("--visor-port", type=int, default=5555)
    parser.add_argument("--visor-provider", type=int, default=55)
    parser.add_argument("--query-ip", default="127.0.0.1")
    parser.add_argument("--query-port", type=int, default=5557)
    parser.add_argument("--query-provider", type=int, default=57)
    parser.add_argument("--protocol", default="ofi+tcp")
    parser.add_argument("--max-events", type=int, default=4096, help="events per TailStory call")
    parser.add_argument("--poll-interval", type=int, default=1000, help="milliseconds between polls")
    parser.add_argument(
        "--expect-manifest",
        help="file of '<time> <payload>' lines, one per event the writer stored. "
        "Exit 1 unless the printed events match the list in order and their "
        "(time, client id, index) identities strictly increase.",
    )
    args = parser.parse_args()
    if args.events is None and args.seconds is None:
        parser.error("give --events or --seconds")
    if args.max_wait < 1:
        parser.error("--max-wait must be at least 1")
    if (args.events is not None and args.events < 0) or (args.seconds is not None and args.seconds < 0):
        parser.error("--events and --seconds must be >= 0")
    return args


def rpc_from(block, protocol, ip, port, provider):
    rpc = block["rpc"]
    return (
        rpc.get("protocol_conf", protocol),
        rpc.get("service_ip", ip),
        int(rpc.get("service_base_port", port)),
        int(rpc.get("service_provider_id", provider)),
    )


def confs_from(args, py_chronolog_client):
    visor = (args.protocol, args.visor_ip, args.visor_port, args.visor_provider)
    query = (args.protocol, args.query_ip, args.query_port, args.query_provider)
    if args.config:
        with open(args.config) as conf_file:
            client = json.load(conf_file)["chrono_client"]
        visor = rpc_from(client["VisorClientPortalService"], *visor)
        query = rpc_from(client["ClientQueryService"], *query)
    portal = py_chronolog_client.ClientPortalServiceConf(*visor)
    query_conf = py_chronolog_client.ClientQueryServiceConf(*query)
    return portal, query_conf


def load_position(path, py_chronolog_client):
    try:
        handle = open(path)
    except FileNotFoundError:
        return py_chronolog_client.TailPosition.FromStart()
    with handle:
        data = json.load(handle)
    position = py_chronolog_client.TailPosition()
    position.time = int(data["time"])
    position.has_id = bool(data["has_id"])
    position.client_id = int(data["client_id"])
    position.index = int(data["index"])
    return position


def save_position(path, position):
    data = {
        "time": int(position.time),
        "has_id": bool(position.has_id),
        "client_id": int(position.client_id),
        "index": int(position.index),
    }
    # The directory as the kernel resolves it. mkstemp applies abspath to
    # dir, which collapses link/.. lexically and could put the temporary
    # file on another mount, where the rename fails with EXDEV; realpath
    # follows the link first. The prefix does not grow with the file
    # name, so a name near the length limit still fits.
    directory = os.path.realpath(os.path.dirname(path) or ".")
    descriptor, temporary = tempfile.mkstemp(prefix=".tail-position-", suffix=".tmp", dir=directory)
    try:
        with os.fdopen(descriptor, "w") as handle:
            json.dump(data, handle)
            handle.write("\n")
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary, path)
    except BaseException:
        try:
            os.unlink(temporary)
        except FileNotFoundError:
            pass
        raise


def load_manifest(path):
    rows = []
    with open(path) as handle:
        for line_no, line in enumerate(handle, 1):
            text = line.strip()
            if not text:
                continue
            parts = text.split(" ", 1)
            if len(parts) != 2:
                raise ValueError("line %d has no payload" % line_no)
            rows.append((int(parts[0]), parts[1]))
    return rows


def manifest_mismatch(printed, written):
    # printed rows are (time, client id, index, payload). written rows are
    # (time, payload), the events the writer stored, in write order.
    identities = [(row[0], row[1], row[2]) for row in printed]
    if len(identities) != len(set(identities)):
        return "repeated event identity"
    for previous, current in zip(identities, identities[1:]):
        if current <= previous:
            return "event identities out of order: %s then %s" % (previous, current)
    got = [(row[0], row[3]) for row in printed]
    if got == written:
        return None
    got_counts = Counter(got)
    written_counts = Counter(written)
    missing = sum(
        written_counts[item] - got_counts[item]
        for item in written_counts
        if got_counts[item] < written_counts[item]
    )
    repeated = sum(
        got_counts[item] - written_counts[item] for item in got_counts if got_counts[item] > written_counts[item]
    )
    unexpected = sum(count for item, count in got_counts.items() if item not in written_counts)
    if missing or repeated or unexpected:
        return "missing %d, repeated %d, unexpected %d (read %d, wrote %d)" % (
            missing,
            repeated,
            unexpected,
            len(got),
            len(written),
        )
    return "read once but not in the order written"


def record_text(event):
    # log_record() raises UnicodeDecodeError for bytes that are not UTF-8.
    # The error carries the raw record, which is printed escaped instead.
    try:
        return event.log_record()
    except UnicodeDecodeError as error:
        return bytes(error.object).decode("utf-8", "backslashreplace")


# StoryTail returns this when the player had no free RPC slot. It is
# transient. An earlier empty success in the same next() can already
# have advanced the position, so this status does not mean the position
# stayed put. The loop calls next() again after at least one poll.
CL_ERR_RPC_CAPACITY = -24


def silence_broken_stdout():
    try:
        null_fd = os.open(os.devnull, os.O_WRONLY)
        os.dup2(null_fd, sys.stdout.fileno())
        os.close(null_fd)
    except OSError:
        pass


def main():
    args = parse_args()
    import py_chronolog_client

    portal, query = confs_from(args, py_chronolog_client)
    client = py_chronolog_client.Client(portal, query)
    connected = False
    acquired = False
    try:
        status = client.Connect()
        if status != 0:
            print("Connect returned", status, file=sys.stderr)
            return 1
        connected = True
        status, handle = client.AcquireStory(args.chronicle, args.story)
        if status != 0 or handle is None:
            print("AcquireStory returned", status, file=sys.stderr)
            return 1
        acquired = True

        written = None
        if args.expect_manifest:
            try:
                written = load_manifest(args.expect_manifest)
            except (OSError, ValueError) as error:
                print("manifest:", error, file=sys.stderr)
                return 1

        position = load_position(args.position_file, py_chronolog_client)
        tail = py_chronolog_client.StoryTail(
            client,
            args.chronicle,
            args.story,
            position,
            max_events=args.max_events,
            poll_interval_ms=args.poll_interval,
        )
        started = time.monotonic()
        printed = 0
        printed_rows = []
        probing = False
        while True:
            # One more next() after the manifest's events. StoryTail keeps
            # calling while the resume position is still below the frontier,
            # then waits one poll on a stall. Any event from that call fails
            # the check. --events and --seconds do not skip it.
            if written is not None and printed >= len(written):
                probing = True
            elif args.events is not None and printed >= args.events:
                break
            remaining_ms = None
            if not probing and args.seconds is not None:
                remaining_ms = int((args.seconds - (time.monotonic() - started)) * 1000)
                if remaining_ms <= 0:
                    break
            if probing:
                wait_ms = max(args.max_wait, args.poll_interval, 1)
            else:
                wait_ms = args.max_wait
                if remaining_ms is not None:
                    wait_ms = min(wait_ms, remaining_ms)
            called = time.monotonic()
            status, events = tail.next(wait_ms)
            if status != 0 and (probing or status != CL_ERR_RPC_CAPACITY):
                save_position(args.position_file, tail.position())
                print("StoryTail.next returned", status, file=sys.stderr)
                return 1
            if status == 0:
                try:
                    for event in events:
                        text = record_text(event)
                        print(event.time(), event.client_id(), event.index(), text)
                        sys.stdout.flush()
                        if written is not None:
                            printed_rows.append(
                                (int(event.time()), int(event.client_id()), int(event.index()), text)
                            )
                        printed += 1
                except BrokenPipeError:
                    silence_broken_stdout()
                    if written is not None:
                        print(
                            "gap-free tail: stdout closed before the manifest check",
                            file=sys.stderr,
                        )
                        return 1
                    return 0
                save_position(args.position_file, tail.position())
            if probing:
                break
            if status == CL_ERR_RPC_CAPACITY or len(events) == 0:
                # next() returns at once with no events when max_wait is
                # shorter than a poll, both on a stall and on
                # CL_ERR_RPC_CAPACITY. Wait out the rest of one poll so
                # the loop does not spin.
                pause = max(args.poll_interval, 1) / 1000.0 - (time.monotonic() - called)
                if args.seconds is not None:
                    pause = min(pause, args.seconds - (time.monotonic() - started))
                if pause > 0:
                    time.sleep(pause)
        if written is not None:
            mismatch = manifest_mismatch(printed_rows, written)
            if mismatch:
                print("gap-free tail:", mismatch, file=sys.stderr)
                return 1
            print("exactly-once: %d events" % len(printed_rows), file=sys.stderr)
        return 0
    finally:
        if acquired:
            client.ReleaseStory(args.chronicle, args.story)
        if connected:
            client.Disconnect()


if __name__ == "__main__":
    sys.exit(main())
