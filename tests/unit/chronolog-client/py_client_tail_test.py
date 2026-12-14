# Checks the Python tail binding against the fake player in
# py_client_fake_keeper_host: TailStory returns events, next, frontier and
# holding_back; a stall; CL_ERR_FRONTIER_UNAVAILABLE (-31). TailPosition
# construction, equality and After(event); log_record of bytes that are not
# UTF-8 raises UnicodeDecodeError carrying the raw record. StoryTail.next
# returns events and advances position(), and keeps that position when the
# next call fails.
# Also: StoryTail defaults to FromStart(); the Client stays alive when the
# StoryTail holds the only reference; other threads run while next() waits
# on a delayed reply, and position() waits for next() to return; a huge
# max_wait still lets next() call again; a stall leaves the position
# unchanged; max_events rejects values that are not a size.
import gc
import os
import weakref
import socket
import subprocess
import sys
import threading
import time

import py_chronolog_client as m

CL_SUCCESS = 0
CL_ERR_UNKNOWN = -1
CL_ERR_INVALID_ARG = -2
CL_ERR_NOT_EXIST = -3
CL_ERR_FRONTIER_UNAVAILABLE = -31
UINT32_MAX = 2**32 - 1

failures = []


def check(condition, message):
    if not condition:
        failures.append(message)


class FakeKeeperHost:
    def __init__(self, host_binary, protocol="ofi+tcp"):
        env = dict(os.environ)
        env.pop("LD_PRELOAD", None)
        self.proc = subprocess.Popen(
            [host_binary, protocol],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            text=True,
            bufsize=1,
            env=env,
        )
        ready = self.proc.stdout.readline().strip().split()
        if len(ready) != 3 or ready[0] != "READY":
            raise RuntimeError("fake keeper host did not report READY: %r" % (ready,))
        self.port = int(ready[1])
        self.provider_id = int(ready[2])

    def command(self, line):
        self.proc.stdin.write(line + "\n")
        self.proc.stdin.flush()
        return self.proc.stdout.readline().strip()

    def close(self):
        if self.proc.poll() is None:
            try:
                self.command("quit")
            except OSError:
                pass
            try:
                self.proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait()


def free_loopback_port():
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.bind(("127.0.0.1", 0))
    port = sock.getsockname()[1]
    sock.close()
    return port


def event_fields(event):
    return (event.time(), event.client_id(), event.index(), event.log_record())


def position_fields(position):
    return (position.time, position.has_id, position.client_id, position.index)


def set_holding_back(host, holding_back):
    check(host.command("holding_back_clear") == "OK", "holding_back_clear command failed")
    for keeper, reason in holding_back:
        if keeper:
            line = "holding_back %d %s" % (int(reason), keeper)
        else:
            line = "holding_back %d" % int(reason)
        check(host.command(line) == "OK", "holding_back command failed: %r" % line)


def set_tail(host, event_count, status, frontier, next_position, holding_back):
    check(host.command("tail_events %d" % event_count) == "OK", "tail_events command failed")
    check(host.command("tail_status %d" % status) == "OK", "tail_status command failed")
    check(host.command("tail_frontier %d" % frontier) == "OK", "tail_frontier command failed")
    time, has_id, client_id, index = position_fields(next_position)
    line = "tail_next %d %d %d %d" % (time, 1 if has_id else 0, client_id, index)
    check(host.command(line) == "OK", "tail_next command failed: %r" % line)
    set_holding_back(host, holding_back)


def check_tail_position():
    start = m.TailPosition.FromStart()
    check(position_fields(start) == (0, False, 0, 0),
          "FromStart got %r" % (position_fields(start),))
    same_time = m.TailPosition()
    same_time.time = 0
    same_time.has_id = False
    same_time.client_id = 99
    same_time.index = 7
    check(start == same_time and not (start != same_time),
          "FromStart is not equal to another time with no identity: %r" % (position_fields(same_time),))

    at_time = m.TailPosition.FromTime(150)
    check(position_fields(at_time) == (150, False, 0, 0),
          "FromTime got %r" % (position_fields(at_time),))
    check(at_time == m.TailPosition.FromTime(150), "FromTime(150) is not equal to itself")
    check(at_time != start, "FromTime(150) equals FromStart")

    event = m.Event(150, 7, 3, "rec")
    after = m.TailPosition.After(event)
    check(position_fields(after) == (150, True, 7, 3),
          "After(event) got %r" % (position_fields(after),))
    check(after == m.TailPosition.After(m.Event(150, 7, 3, "other record")),
          "After ignores the log record")
    check(after != at_time, "After(event) equals FromTime at the same time")
    text = repr(after)
    check("150" in text and "True" in text and "7" in text and "3" in text,
          "After repr is %r" % text)

    doc = m.Client.TailStory.__doc__ or ""
    check("EventList" in doc, "TailStory signature does not name EventList:\n%s" % doc)
    check("TailInfo" in doc, "TailStory signature does not name TailInfo:\n%s" % doc)
    next_doc = m.StoryTail.next.__doc__ or ""
    check("EventList" in next_doc, "StoryTail.next signature does not name EventList:\n%s" % next_doc)
    reader = "One StoryTail is used by one reader at a time and calls are serialized."
    class_doc = m.StoryTail.__doc__ or ""
    check(reader in class_doc, "StoryTail docstring is %r" % class_doc)
    check(reader in next_doc, "StoryTail.next docstring is %r" % next_doc)
    # A record that is not UTF-8 raises UnicodeDecodeError, and the error
    # carries the raw record. tail_gapfree_reader.py prints it from there.
    try:
        m.Event(1, 1, 1, b"a\xffb").log_record()
        check(False, "log_record of b'a\\xffb' did not raise")
    except UnicodeDecodeError as error:
        check(bytes(error.object) == b"a\xffb",
              "UnicodeDecodeError.object got %r, want b'a\\xffb'" % (error.object,))
    info = m.TailInfo()
    check(info.status == CL_ERR_UNKNOWN,
          "TailInfo default status got %r, want %d" % (info.status, CL_ERR_UNKNOWN))


def expect_holding_back(got_holding, holding_back):
    check(isinstance(got_holding, list) and len(got_holding) == len(holding_back),
          "holding_back got %r, want %d entries" % (got_holding, len(holding_back)))
    if not (isinstance(got_holding, list) and len(got_holding) == len(holding_back)):
        return
    for index, entry in enumerate(got_holding):
        check(isinstance(entry, tuple) and len(entry) == 2,
              "holding_back[%d] got %r, want a (keeper, reason) tuple" % (index, entry))
        if not (isinstance(entry, tuple) and len(entry) == 2):
            continue
        keeper, reason = entry
        exp_keeper, exp_reason = holding_back[index]
        check(type(keeper) is str and keeper == exp_keeper,
              "holding_back[%d] keeper got %r, want %r" % (index, keeper, exp_keeper))
        check(reason == exp_reason,
              "holding_back[%d] reason got %r, want %r" % (index, reason, exp_reason))


def expect_tail(client, position, max_events, status, next_position, frontier, holding_back, event_count):
    result = client.TailStory("chron", "a", position, max_events)
    check(isinstance(result, tuple) and len(result) == 3,
          "TailStory returned %r, want a 3-tuple" % (result,))
    if not (isinstance(result, tuple) and len(result) == 3):
        return None
    got_status, events, info = result
    check(type(got_status) is int and got_status == status,
          "status got %r (%s), want %d" % (got_status, type(got_status), status))
    check(isinstance(events, m.EventList), "events type %s, want EventList" % type(events))
    check(len(events) == event_count, "event count got %d, want %d" % (len(events), event_count))
    for index, event in enumerate(events):
        check(event_fields(event) == (150 + index, 1, index, "ev-%d" % index),
              "event %d got %r" % (index, event_fields(event)))
    check(isinstance(info, m.TailInfo), "info type %s, want TailInfo" % type(info))
    check(type(info.status) is int and info.status == status,
          "TailInfo.status got %r, want %d" % (info.status, status))
    check(info.next == next_position,
          "next got %r, want %r" % (position_fields(info.next), position_fields(next_position)))
    check(type(info.frontier) is int and info.frontier == frontier,
          "frontier got %r, want %d" % (info.frontier, frontier))
    expect_holding_back(info.holding_back, holding_back)
    return events


def check_story_tail(client, host):
    start = m.TailPosition.FromTime(100)
    # Dropping this local name must not destroy the Client while the tail uses it.
    tail = m.StoryTail(client, "chron", "a", start, max_events=7)
    status, events = tail.next(2000)
    check(type(status) is int and status == CL_SUCCESS,
          "StoryTail.next status got %r, want 0" % (status,))
    check(isinstance(events, m.EventList) and len(events) == 2,
          "StoryTail.next events got %r" % (events,))
    if isinstance(events, m.EventList) and len(events) == 2:
        check(event_fields(events[0]) == (150, 1, 0, "ev-0"),
              "StoryTail event 0 got %r" % (event_fields(events[0]),))
        check(event_fields(events[1]) == (151, 1, 1, "ev-1"),
              "StoryTail event 1 got %r" % (event_fields(events[1]),))
    advanced = m.TailPosition.After(m.Event(151, 1, 1, "ev-1"))
    check(tail.position() == advanced,
          "position after events got %r, want %r"
          % (position_fields(tail.position()), position_fields(advanced)))
    seen = host.command("tail_query")
    check(seen == "TAIL 4 7 100 0 0 0",
          "StoryTail call got %r, want TAIL 4 7 100 0 0 0" % seen)

    set_tail(host, 5, CL_ERR_NOT_EXIST, 99999,
             m.TailPosition.FromTime(5000), ())
    status, events = tail.next(2000)
    check(type(status) is int and status == CL_ERR_NOT_EXIST,
          "StoryTail error status got %r, want %d" % (status, CL_ERR_NOT_EXIST))
    check(isinstance(events, m.EventList) and len(events) == 0,
          "StoryTail error events got %r, want empty" % (events,))
    check(tail.position() == advanced,
          "position after error got %r, want %r"
          % (position_fields(tail.position()), position_fields(advanced)))


def tail_query(host):
    line = host.command("tail_query")
    parts = line.split()
    check(len(parts) == 7 and parts[0] == "TAIL", "tail_query got %r" % line)
    if not (len(parts) == 7 and parts[0] == "TAIL"):
        return None
    return [int(part) for part in parts[1:]]


def check_max_events(client, host):
    position = m.TailPosition.FromTime(100)
    for bad in (-1, 2**64):
        try:
            client.TailStory("chron", "a", position, bad)
        except TypeError:
            continue
        check(False, "TailStory max_events %r did not raise TypeError" % (bad,))
    before = tail_query(host)
    result = client.TailStory("chron", "a", position, 0)
    check(isinstance(result, tuple) and result[0] == CL_ERR_INVALID_ARG and len(result[1]) == 0,
          "max_events 0 got %r, want status %d and no events" % (result, CL_ERR_INVALID_ARG))
    if isinstance(result, tuple) and len(result) == 3:
        check(result[2].status == CL_ERR_INVALID_ARG and result[2].next == position,
              "max_events 0 TailInfo got status %r next %r"
              % (result[2].status, position_fields(result[2].next)))
    after_zero = tail_query(host)
    if before is not None and after_zero is not None:
        check(after_zero[0] == before[0],
              "max_events 0 sent a request: calls %d -> %d" % (before[0], after_zero[0]))

    # 2**33 fits in size_t. The client sends it as a uint32, saturated at
    # 2**32-1. This fake player records that wire value; it does not apply
    # the real player's 262144 cap.
    nxt = m.TailPosition.After(m.Event(151, 1, 1, "ev-1"))
    set_tail(host, 2, CL_SUCCESS, 9000, nxt, ())
    result = client.TailStory("chron", "a", position, 2**33)
    check(isinstance(result, tuple) and result[0] == CL_SUCCESS and len(result[1]) == 2,
          "max_events 2**33 got %r" % (result,))
    seen = tail_query(host)
    if seen is not None:
        check(seen[1] == UINT32_MAX,
              "max_events 2**33 reached the player as %d, want %d" % (seen[1], UINT32_MAX))


def check_stall(client, host):
    stall_at = m.TailPosition.FromTime(700)
    set_tail(host, 0, CL_SUCCESS, 8000, stall_at, ())
    tail = m.StoryTail(client, "chron", "a", stall_at, max_events=4, poll_interval_ms=50)
    status, events = tail.next(120)
    check(status == CL_SUCCESS and isinstance(events, m.EventList) and len(events) == 0,
          "stall next got %r, %r" % (status, events))
    check(tail.position() == stall_at,
          "stall moved position to %r" % (position_fields(tail.position()),))


def check_default_position(client, host):
    nxt = m.TailPosition.After(m.Event(151, 1, 1, "ev-1"))
    set_tail(host, 2, CL_SUCCESS, 9000, nxt, ())
    try:
        tail = m.StoryTail(client, "chron", "a")
    except TypeError as error:
        check(False, "StoryTail(client, chronicle, story) raised %r" % (error,))
        return
    check(tail.position() == m.TailPosition.FromStart()
          and position_fields(tail.position()) == (0, False, 0, 0),
          "default position got %r, want FromStart()" % (position_fields(tail.position()),))
    status, events = tail.next(2000)
    check(status == CL_SUCCESS and len(events) == 2,
          "next from the default position got %r, %r" % (status, events))
    seen = tail_query(host)
    if seen is not None:
        check(seen[1:] == [4096, 0, 0, 0, 0],
              "default StoryTail call got %r, want max_events 4096 after FromStart()" % (seen,))


def check_gil_released_during_next(client, host):
    # The player holds its reply for delay_ms. While next() waits for it,
    # one thread records timestamps and another calls position(). The
    # wrapper's mutex makes position() wait until next() returns, so it
    # returns the advanced position, never the one next() started from.
    delay_ms = 600
    start = m.TailPosition.FromTime(100)
    nxt = m.TailPosition.After(m.Event(151, 1, 1, "ev-1"))
    set_tail(host, 2, CL_SUCCESS, 9000, nxt, ())
    check(host.command("tail_delay_ms %d" % delay_ms) == "OK", "tail_delay_ms command failed")
    tail = m.StoryTail(client, "chron", "a", start, max_events=7, poll_interval_ms=50)
    stamps = []
    stop = threading.Event()
    go = threading.Event()
    reader = {}

    def spin():
        while not stop.is_set():
            stamps.append(time.monotonic())
            time.sleep(0.002)

    def read_position():
        go.wait()
        time.sleep(0.15)
        reader["start"] = time.monotonic()
        reader["position"] = tail.position()
        reader["end"] = time.monotonic()

    spinner = threading.Thread(target=spin)
    position_reader = threading.Thread(target=read_position)
    spinner.start()
    position_reader.start()
    while not stamps and spinner.is_alive():
        time.sleep(0.001)
    started = time.monotonic()
    go.set()
    status, events = tail.next(5000)
    ended = time.monotonic()
    position_reader.join(10)
    stop.set()
    spinner.join()
    check(host.command("tail_delay_ms 0") == "OK", "tail_delay_ms command failed")

    check(status == CL_SUCCESS and len(events) == 2,
          "delayed next got %r, %d events" % (status, len(events) if events is not None else -1))
    check(ended - started >= delay_ms / 1000.0 - 0.05,
          "next took %.3fs; the player delay is %d ms" % (ended - started, delay_ms))
    inside = [stamp for stamp in stamps if started + 0.1 < stamp < ended - 0.1]
    check(len(inside) >= 10,
          "the other thread ran %d times inside next() (%.3fs); the GIL stayed held"
          % (len(inside), ended - started))
    check(not position_reader.is_alive() and "end" in reader,
          "position() did not return after next()")
    if "end" in reader:
        check(reader["start"] < ended - 0.2,
              "position() was called %.3fs after next() returned; it did not run during next()"
              % (reader["start"] - ended))
        check(reader["end"] - reader["start"] >= 0.2,
              "position() returned in %.3fs; it did not wait for next()" % (reader["end"] - reader["start"]))
        check(reader["position"] == nxt,
              "position() during next() got %r, want the advanced %r"
              % (position_fields(reader["position"]), position_fields(nxt)))


def check_huge_max_wait(client, host):
    # The first reply has no events and moves next to 120, below the
    # frontier and before the batch at 150 and 151, so next() calls again
    # only while its deadline is ahead. A deadline that overflowed into the
    # past would return after the first call.
    start = m.TailPosition.FromTime(100)
    nxt = m.TailPosition.After(m.Event(151, 1, 1, "ev-1"))
    set_tail(host, 2, CL_SUCCESS, 9000, nxt, ())
    check(host.command("tail_empty_replies 1 120") == "OK", "tail_empty_replies command failed")
    tail = m.StoryTail(client, "chron", "a", start, max_events=7, poll_interval_ms=1000)
    before = tail_query(host)
    started = time.monotonic()
    status, events = tail.next(sys.maxsize)
    elapsed = time.monotonic() - started
    after = tail_query(host)
    check(status == CL_SUCCESS and len(events) == 2,
          "next(sys.maxsize) got %r, %r" % (status, events))
    got = [event_fields(event) for event in events] if events is not None else None
    check(got == [(150, 1, 0, "ev-0"), (151, 1, 1, "ev-1")],
          "next(sys.maxsize) events got %r" % (got,))
    if before is not None and after is not None:
        check(after[0] - before[0] == 2,
              "next(sys.maxsize) made %d calls, want 2" % (after[0] - before[0]))
        check(after[2:] == [120, 0, 0, 0],
              "next(sys.maxsize) second call was after %r, want 120 0 0 0" % (after[2:],))
    check(tail.position() == nxt, "next(sys.maxsize) position %r" % (position_fields(tail.position()),))
    check(elapsed < 0.9, "next(sys.maxsize) took %.2fs; it waited a poll" % elapsed)


def tail_holding_only_client(held):
    # The Client leaves held; this frame's name goes when it returns. The
    # StoryTail's keep_alive is then the only reference to the Client.
    client = held.pop()
    tail = m.StoryTail(client, "chron", "a", m.TailPosition.FromTime(100), max_events=7, poll_interval_ms=20)
    return tail, weakref.ref(client)


def check_client_kept_alive(host, held):
    nxt = m.TailPosition.After(m.Event(151, 1, 1, "ev-1"))
    set_tail(host, 2, CL_SUCCESS, 9000, nxt, ())
    tail, watcher = tail_holding_only_client(held)
    gc.collect()
    kept = watcher()
    check(kept is not None, "the Client was destroyed while a StoryTail used it")
    if kept is None:
        return
    status, events = tail.next(2000)
    check(status == CL_SUCCESS and len(events) == 2,
          "StoryTail.next with only keep_alive holding the Client got %r, %r" % (status, events))
    held.append(kept)


def main():
    if len(sys.argv) != 2:
        print("usage: %s <py_client_fake_keeper_host>" % sys.argv[0])
        return 2

    missing = []
    if not hasattr(m, "TailPosition"):
        missing.append("TailPosition")
    if not hasattr(m, "TailInfo"):
        missing.append("TailInfo")
    if not hasattr(m, "StoryTail"):
        missing.append("StoryTail")
    if not hasattr(m.Client, "TailStory"):
        missing.append("Client.TailStory")
    if missing:
        failures.append("py_chronolog_client has no " + ", ".join(missing))
        for failure in failures:
            print("FAIL: " + failure)
        return 1

    check_tail_position()
    if failures:
        for failure in failures:
            print("FAIL: " + failure)
        return 1

    host = FakeKeeperHost(sys.argv[1], "ofi+tcp")
    client = None
    try:
        check(host.command("replay_enabled 1") == "OK", "replay_enabled command failed")
        portal = m.ClientPortalServiceConf("ofi+tcp", "127.0.0.1", host.port, host.provider_id)
        query = m.ClientQueryServiceConf("ofi+tcp", "127.0.0.1", free_loopback_port(), 75)
        held = [m.Client(portal, query)]
        client = held[0]
        check(client.Connect() == CL_SUCCESS, "Connect failed")
        acq_status, handle = client.AcquireStory("chron", "a")
        check(acq_status == CL_SUCCESS, "AcquireStory failed: %r" % (acq_status,))
        check(handle is not None, "AcquireStory returned None handle")

        keeper = "ServiceId{ofi+tcp:127.0.0.1:6666:21}"
        after = m.TailPosition.FromTime(100)
        nxt = m.TailPosition.After(m.Event(151, 1, 1, "ev-1"))
        holding = ((keeper, m.HoldingBackReason.CLAIM),)
        set_tail(host, 2, CL_SUCCESS, 9000, nxt, holding)
        expect_tail(client, after, 64, CL_SUCCESS, nxt, 9000, holding, 2)
        seen = host.command("tail_query")
        check(seen == "TAIL 1 64 100 0 0 0",
              "TailStory call got %r, want TAIL 1 64 100 0 0 0" % seen)

        stall_at = m.TailPosition.FromTime(400)
        stall_holding = (("", m.HoldingBackReason.ARCHIVE_UNREADABLE),)
        set_tail(host, 0, CL_SUCCESS, 8000, stall_at, stall_holding)
        expect_tail(client, stall_at, 32, CL_SUCCESS, stall_at, 8000, stall_holding, 0)

        set_tail(host, 0, CL_ERR_FRONTIER_UNAVAILABLE, 0, after, ())
        expect_tail(client, after, 16, CL_ERR_FRONTIER_UNAVAILABLE, after, 0, (), 0)

        set_tail(host, 2, CL_SUCCESS, 9000, nxt, holding)
        check_story_tail(client, host)
        check_max_events(client, host)
        check_stall(client, host)
        check_default_position(client, host)
        check_gil_released_during_next(client, host)
        check_huge_max_wait(client, host)
        # main keeps no name for the Client while the keep_alive check runs.
        client = None
        handle = None
        check_client_kept_alive(host, held)
        client = held[0] if held else None

        check(client is not None and client.ReleaseStory("chron", "a") == CL_SUCCESS,
              "ReleaseStory failed")
        check(client is not None and client.Disconnect() == CL_SUCCESS, "Disconnect failed")
    finally:
        host.close()
        client = None

    for failure in failures:
        print("FAIL: " + failure)
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
