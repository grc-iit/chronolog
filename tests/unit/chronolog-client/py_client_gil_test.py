# A second Python thread's counter keeps advancing while each blocking
# py_chronolog_client call waits on the fake keeper. The peer answers only
# after that counter has moved N times since the request arrived, so a wait
# that holds the GIL times out instead of passing on samples taken at the
# call's edges. Also checks that a handle whose story another thread
# released raises StoryReleasedError, that playback and ReplayStory publish
# under the GIL, and that Event fields round-trip through TailPosition.
import os
import socket
import subprocess
import sys
import threading
import time

import py_chronolog_client as m

CL_SUCCESS = 0
GIL_GATE_TICKS = 8
RACE_ROUNDS = 10
CL_ERR_UNKNOWN = -1
CL_ERR_NOT_EXIST = -3
CL_ERR_NOT_ACQUIRED = -5
CL_ERR_DEADLINE_EXCEEDED = -22
# RpcTimeoutPolicy{}.control_ms; the binding waits at most this long for its
# handle lock in ReleaseStory.
CONTROL_BUDGET_S = 5.0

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
        self.lock = threading.Lock()

    def command(self, line):
        with self.lock:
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


def position_fields(position):
    return (position.time, position.has_id, position.client_id, position.index)


def restore_position(fields):
    position = m.TailPosition()
    position.time = fields[0]
    position.has_id = fields[1]
    position.client_id = fields[2]
    position.index = fields[3]
    return position


def check_event_identity_and_position():
    # TailPosition::After copies time, client_id and index and sets has_id.
    # The MCP event id is {story, time, client_id, index}; story is the
    # caller's, and the other three come from these Event accessors.
    story = "chron"
    event = m.Event(150, 7, 3, "rec")
    after = m.TailPosition.After(event)
    check(position_fields(after) == (event.time(), True, event.client_id(), event.index()),
          "After(event) got %r, want the event accessors" % (position_fields(after),))
    event_id = {
        "story": story,
        "time": str(event.time()),
        "client_id": str(event.client_id()),
        "index": str(event.index()),
    }
    check(event_id == {"story": "chron", "time": "150", "client_id": "7", "index": "3"},
          "MCP event id got %r" % (event_id,))
    check(event_id["time"] == str(after.time) and event_id["client_id"] == str(after.client_id)
          and event_id["index"] == str(after.index),
          "event id does not match After(event) %r" % (position_fields(after),))
    check(event.log_record() == "rec", "log_record of a text record got %r" % (event.log_record(),))
    check(event.log_record_bytes() == b"rec",
          "log_record_bytes of a text record got %r" % (event.log_record_bytes(),))

    # Same construction as py_client_tail_test.py: Event(time, client_id, index, record).
    # b"\xff" is not UTF-8, so log_record() raises. b"a\x00b" is UTF-8 and
    # contains a NUL. log_record_bytes() returns each record unchanged.
    for raw, decode_error in ((b"\xff", True), (b"a\x00b", False)):
        binary = m.Event(1, 1, 1, raw)
        got = binary.log_record_bytes()
        check(type(got) is bytes and got == raw,
              "log_record_bytes got %r (%s), want %r" % (got, type(got).__name__, raw))
        try:
            text = binary.log_record()
        except UnicodeDecodeError:
            check(decode_error, "log_record raised UnicodeDecodeError for %r" % (raw,))
        else:
            check(not decode_error and text == "a\x00b",
                  "log_record of %r returned %r" % (raw, text))

    # A token stores the four fields and builds the same position again.
    # Equality follows event order, so a time with no identity compares equal
    # even when client_id and index differ; the field tuple is the round trip.
    samples = (
        position_fields(m.TailPosition.FromStart()),
        position_fields(m.TailPosition.FromTime(150)),
        position_fields(after),
        (150, False, 99, 7),
    )
    check(samples[0] == (0, False, 0, 0), "FromStart got %r" % (samples[0],))
    check(samples[1] == (150, False, 0, 0), "FromTime got %r" % (samples[1],))
    for fields in samples:
        restored = restore_position(fields)
        check(position_fields(restored) == fields,
              "round trip got %r, want %r" % (position_fields(restored), fields))
        if fields[1]:
            check(restored == after, "restored After position is not ==")


def advances_during(host, label, call):
    # Beats are gil_beat commands. The fake peer snapshots the shared counter
    # when the RPC arrives and waits until it has moved GIL_GATE_TICKS times.
    # Samples from before the call or after it returns do not open that gate.
    beats = []
    stop = threading.Event()

    def spin():
        while not stop.is_set():
            if host.command("gil_beat") == "OK":
                beats.append(time.monotonic())

    thread = threading.Thread(target=spin)
    thread.start()
    armed = time.monotonic() + 2.0
    while not beats and time.monotonic() < armed:
        time.sleep(0.001)
    if not beats:
        stop.set()
        thread.join(timeout=2)
        check(False, "%s: counter thread did not start" % label)
        return None
    outcome = None
    error = None
    start = time.monotonic()
    try:
        outcome = call()
    except Exception as exc:
        error = exc
    end = time.monotonic()
    stop.set()
    thread.join(timeout=2)
    during = [stamp for stamp in beats if start < stamp < end]
    check(error is None, "%s raised %r" % (label, error))
    check(len(during) >= 1,
          "%s: no gil_beat landed strictly inside a %.3fs call" % (label, end - start))
    return outcome


def stall(host, on, off, label, call):
    check(host.command(on) == "OK", "%s: command %r failed" % (label, on))
    try:
        return advances_during(host, label, call)
    finally:
        cleared = host.command(off)
        check(cleared == "OK", "%s: command %r returned %r" % (label, off, cleared))


def check_released(handle, label):
    # Every use of a handle whose story was released raises StoryReleasedError
    # and leaves the caller's list alone.
    error_type = getattr(m, "StoryReleasedError", None)
    if error_type is None:
        check(False, "%s: module has no StoryReleasedError" % label)
        return
    events = m.EventList()
    events.append(m.Event(5, 5, 5, "keep"))
    uses = (
        ("log_event(record)", lambda: handle.log_event("late")),
        ("log_event(record, options)", lambda: handle.log_event("late", m.LogEventOptions())),
        ("playback", lambda: handle.playback(1, events)),
    )
    for name, use in uses:
        try:
            got = use()
        except error_type:
            continue
        except Exception as exc:
            check(False, "%s: %s raised %r, want StoryReleasedError" % (label, name, exc))
            continue
        check(False, "%s: %s returned %r, want StoryReleasedError" % (label, name, got))
    check(len(events) == 1 and events[0].log_record() == "keep",
          "%s: playback changed the list to %d events" % (label, len(events)))


def acquire_count(host, method):
    # The fake visor counts the RPCs of the two calls apart.
    return int(host.command("acquisitions").split()[("AcquireStory", "AcquireExistingStory").index(method) + 1])


def release_during_acquire_reply(host, client, rounds, method):
    # Thread B calls ReleaseStory once the fake peer has received thread A's
    # acquire (`method`) and is still delaying the reply. The release completes
    # after the acquire, so it returns CL_SUCCESS and ends the handle A got.
    # A's handle then raises instead of touching the freed native handle.
    #
    # Not covered here, split out of M07 as a native client issue: a
    # ReleaseStory whose public call timed out can still run on its native
    # worker after the deadline (RpcPending::wait gives up while the work
    # goes on). If a later AcquireStory returned the cached handle and the
    # renewal marked the story no longer held, that late worker reaps the
    # handle through removeNotHeldStoryHandle, and the binding's new slot for
    # it is still valid. The binding cannot see that free; the fix belongs in
    # the native client.
    check(host.command("metadata_delay 1") == "OK", "race: metadata_delay 1 failed")
    try:
        for round_index in range(rounds):
            story = "race%d" % round_index
            label = "%s race round %d" % (method, round_index)
            base = acquire_count(host, method)
            released = []

            def release():
                deadline = time.monotonic() + 3
                while acquire_count(host, method) == base:
                    if time.monotonic() >= deadline:
                        released.append("acquire never reached the peer")
                        return
                    time.sleep(0.002)
                released.append(client.ReleaseStory("chron", story))

            releaser = threading.Thread(target=release)
            releaser.start()
            acquired = getattr(client, method)("chron", story)
            releaser.join(timeout=10)
            check(not releaser.is_alive(), "%s: release did not finish" % label)
            check(released == [CL_SUCCESS], "%s: release returned %r" % (label, released))
            if not (isinstance(acquired, tuple) and len(acquired) == 2 and acquired[0] == CL_SUCCESS
                    and acquired[1] is not None):
                check(False, "%s: acquire returned %r" % (label, acquired))
                continue
            check_released(acquired[1], label)
    finally:
        check(host.command("metadata_delay 0") == "OK", "race: metadata_delay 0 failed")


def release_behind_durable_write(host, client):
    # A durable log_event on one story holds the handle lock shared while the
    # fake keeper sits on the write. ReleaseStory of another story waits for
    # the lock only until its control budget, then returns
    # CL_ERR_DEADLINE_EXCEEDED without touching either handle. While that
    # release waits, a new log_event on the other story does not get in ahead
    # of it: the lock prefers the waiting release.
    held = client.AcquireStory("chron", "durable")
    other = client.AcquireStory("chron", "other")
    if not (isinstance(held, tuple) and held[0] == CL_SUCCESS and held[1] is not None
            and isinstance(other, tuple) and other[0] == CL_SUCCESS and other[1] is not None):
        check(False, "durable hold: acquire returned %r and %r" % (held, other))
        return
    durable_handle, other_handle = held[1], other[1]
    hold_ms = int(CONTROL_BUDGET_S * 1000) + 2500
    check(host.command("durable_delay_ms %d" % hold_ms) == "OK", "durable_delay_ms failed")
    try:
        base_durable = int(host.command("counts").split()[2])
        options = m.LogEventOptions()
        options.durability = m.Durability.Durable
        options.timeout_ms = hold_ms + 3000
        options.attempts = 1
        written = []
        times = {}

        def durable_write():
            written.append(durable_handle.log_event("held", options))

        writer = threading.Thread(target=durable_write)
        writer.start()
        deadline = time.monotonic() + 3
        while int(host.command("counts").split()[2]) == base_durable and time.monotonic() < deadline:
            time.sleep(0.005)
        check(int(host.command("counts").split()[2]) > base_durable, "durable hold: write never reached the keeper")

        late = []

        def late_write():
            late.append(other_handle.log_event("late"))
            times["late"] = time.monotonic()

        # Started well after the release below is queued on the lock. Its own
        # lock budget (append_ms) runs past the release's control budget, so
        # it can still get in once the release gives up.
        late_writer = threading.Timer(2.0, late_write)
        started = time.monotonic()
        late_writer.start()
        status = client.ReleaseStory("chron", "other")
        elapsed = time.monotonic() - started
        check(status == CL_ERR_DEADLINE_EXCEEDED, "durable hold: release returned %r" % (status,))
        check(CONTROL_BUDGET_S - 0.5 <= elapsed <= CONTROL_BUDGET_S + 1.5,
              "durable hold: release took %.2fs, want about %.1fs" % (elapsed, CONTROL_BUDGET_S))
        late_writer.join(timeout=10)
        writer.join(timeout=hold_ms / 1000.0 + 10)
        check(not writer.is_alive() and not late_writer.is_alive(), "durable hold: a write did not finish")
        check(len(written) == 1 and written[0][0] == CL_SUCCESS and written[0][1] != 0,
              "durable hold: durable write returned %r" % (written,))
        check(len(late) == 1 and type(late[0]) is int and late[0] != 0,
              "durable hold: log_event on the other story returned %r" % (late,))
        # Without writer preference it would enter at once, about 2 s in.
        check("late" in times and times["late"] - started >= CONTROL_BUDGET_S - 0.2,
              "durable hold: log_event on the other story finished %.2fs after the release started, before the "
              "queued release gave up" % (times.get("late", started) - started))
    finally:
        check(host.command("durable_delay_ms 0") == "OK", "durable_delay_ms 0 failed")
    for story in ("other", "durable"):
        status = client.ReleaseStory("chron", story)
        check(status == CL_SUCCESS, "durable hold: release of %s afterwards returned %r" % (story, status))


def huge_durable_budget_waits(host, client):
    # A durable write's lock budget is timeout_ms x attempts. With both at
    # their maximum it is past what the clock can add; the deadline must
    # saturate, not wrap into the past. Here the write has to wait behind a
    # queued release, so a deadline in the past would return
    # CL_ERR_DEADLINE_EXCEEDED at once.
    acquired = [client.AcquireStory("chron", story) for story in ("hold", "huge", "queued")]
    if not all(isinstance(a, tuple) and a[0] == CL_SUCCESS and a[1] is not None for a in acquired):
        check(False, "huge budget: acquire returned %r" % (acquired,))
        return
    hold_handle, huge_handle = acquired[0][1], acquired[1][1]
    check(host.command("durable_delay_ms 1500") == "OK", "durable_delay_ms 1500 failed")
    try:
        base_durable = int(host.command("counts").split()[2])
        hold_options = m.LogEventOptions()
        hold_options.durability = m.Durability.Durable
        hold_options.timeout_ms = 5000
        hold_options.attempts = 1
        holder = threading.Thread(target=lambda: hold_handle.log_event("hold", hold_options))
        holder.start()
        deadline = time.monotonic() + 3
        while int(host.command("counts").split()[2]) == base_durable and time.monotonic() < deadline:
            time.sleep(0.005)
        released = []
        releaser = threading.Thread(target=lambda: released.append(client.ReleaseStory("chron", "queued")))
        releaser.start()
        time.sleep(0.3)
        huge = m.LogEventOptions()
        huge.durability = m.Durability.Durable
        huge.timeout_ms = 0xFFFFFFFF
        huge.attempts = 0xFFFFFFFF
        started = time.monotonic()
        got = huge_handle.log_event("huge", huge)
        waited = time.monotonic() - started
        holder.join(timeout=10)
        releaser.join(timeout=10)
        check(isinstance(got, tuple) and got[0] == CL_SUCCESS and got[1] != 0,
              "huge budget: durable write returned %r after %.2fs" % (got, waited))
        check(released == [CL_SUCCESS], "huge budget: queued release returned %r" % (released,))
    finally:
        check(host.command("durable_delay_ms 0") == "OK", "durable_delay_ms 0 failed")
    for story in ("hold", "huge"):
        status = client.ReleaseStory("chron", story)
        check(status == CL_SUCCESS, "huge budget: release of %s returned %r" % (story, status))


def reacquire_and_failed_release(host, client):
    # A story acquired again after ReleaseStory gives a working handle, and
    # the old handle still raises. A ReleaseStory that fails with a definite
    # error (here the fake visor answers CL_ERR_UNKNOWN) ends nothing.
    first = client.AcquireStory("chron", "again")
    check(isinstance(first, tuple) and first[0] == CL_SUCCESS and first[1] is not None,
          "reacquire: first acquire returned %r" % (first,))
    status = client.ReleaseStory("chron", "again")
    check(status == CL_SUCCESS, "reacquire: release returned %r" % (status,))
    second = client.AcquireStory("chron", "again")
    check(isinstance(second, tuple) and second[0] == CL_SUCCESS and second[1] is not None,
          "reacquire: second acquire returned %r" % (second,))
    if isinstance(second, tuple) and second[1] is not None:
        stamped = second[1].log_event("again")
        check(type(stamped) is int and stamped != 0, "reacquire: new handle log_event returned %r" % (stamped,))
    if isinstance(first, tuple) and first[1] is not None:
        check_released(first[1], "reacquire: old handle")
    status = client.ReleaseStory("chron", "again")
    check(status == CL_SUCCESS, "reacquire: final release returned %r" % (status,))

    kept = client.AcquireStory("chron", "kept")
    check(isinstance(kept, tuple) and kept[0] == CL_SUCCESS and kept[1] is not None,
          "failed release: acquire returned %r" % (kept,))
    # One gate tick that never comes: the peer answers CL_ERR_UNKNOWN after 200 ms.
    check(host.command("gil_gate 1 200") == "OK", "failed release: gil_gate failed")
    try:
        status = client.ReleaseStory("chron", "kept")
    finally:
        check(host.command("gil_gate 0 0") == "OK", "failed release: clearing gil_gate failed")
    check(status == CL_ERR_UNKNOWN, "failed release: release returned %r, want CL_ERR_UNKNOWN" % (status,))
    if isinstance(kept, tuple) and kept[1] is not None:
        try:
            stamped = kept[1].log_event("still")
        except Exception as exc:
            stamped = exc
        check(type(stamped) is int and stamped != 0,
              "failed release: handle log_event afterwards returned %r" % (stamped,))
    status = client.ReleaseStory("chron", "kept")
    check(status == CL_SUCCESS, "failed release: second release returned %r" % (status,))


def check_null_client_rejected():
    # The acquire calls take the Client by shared_ptr, which pybind fills
    # with null for None. They must raise TypeError, not dereference it.
    for method in ("AcquireStory", "AcquireExistingStory"):
        try:
            got = getattr(m.Client, method)(None, "chron", "a")
        except TypeError:
            continue
        except Exception as exc:
            check(False, "%s(None, ...) raised %r, want TypeError" % (method, exc))
            continue
        check(False, "%s(None, ...) returned %r, want TypeError" % (method, got))


def acquire_existing(host, client):
    # A story that exists: the reply is awaited without the GIL, the call sends
    # its own RPC, and the handle works until the story is released. A story
    # that does not exist gives CL_ERR_NOT_EXIST and None, and nothing is held.
    before = [acquire_count(host, method) for method in ("AcquireStory", "AcquireExistingStory")]
    acquired = stall(host, "metadata_delay 1", "metadata_delay 0", "AcquireExistingStory",
                     lambda: client.AcquireExistingStory("chron", "existing"))
    # The calls below are not gated.
    check(host.command("gil_gate 0 0") == "OK", "existing: clearing gil_gate failed")
    if isinstance(acquired, tuple) and len(acquired) == 2 and acquired[0] == CL_SUCCESS and acquired[1] is not None:
        stamped = acquired[1].log_event("existing")
        check(type(stamped) is int and stamped != 0, "existing: log_event returned %r" % (stamped,))
        status = client.ReleaseStory("chron", "existing")
        check(status == CL_SUCCESS, "existing: release returned %r" % (status,))
        check_released(acquired[1], "existing: released handle")
    else:
        check(False, "AcquireExistingStory returned %r" % (acquired,))
    check(host.command("acquire_status %d" % CL_ERR_NOT_EXIST) == "OK", "acquire_status failed")
    try:
        missing = client.AcquireExistingStory("chron", "missing")
    finally:
        check(host.command("acquire_status 0") == "OK", "clearing acquire_status failed")
    check(missing == (CL_ERR_NOT_EXIST, None), "AcquireExistingStory of a missing story returned %r" % (missing,))
    status = client.ReleaseStory("chron", "missing")
    check(status == CL_ERR_NOT_ACQUIRED, "missing: release returned %r, want CL_ERR_NOT_ACQUIRED" % (status,))
    after = [acquire_count(host, method) for method in ("AcquireStory", "AcquireExistingStory")]
    check(after == [before[0], before[1] + 2], "acquire RPCs went from %r to %r" % (before, after))


def main():
    if len(sys.argv) != 2:
        print("usage: %s <py_client_fake_keeper_host>" % sys.argv[0])
        return 2

    check_event_identity_and_position()
    check_null_client_rejected()

    host = FakeKeeperHost(sys.argv[1], "ofi+tcp")
    client = None
    try:
        check(host.command("replay_enabled 1") == "OK", "replay_enabled command failed")
        portal = m.ClientPortalServiceConf("ofi+tcp", "127.0.0.1", host.port, host.provider_id)
        query = m.ClientQueryServiceConf("ofi+tcp", "127.0.0.1", free_loopback_port(), 75)
        client = m.Client(portal, query)

        # Not acquired: ReplayStory returns before it assigns the caller's vector.
        kept = m.EventList()
        kept.append(m.Event(9, 9, 9, "keep"))
        untouched = client.ReplayStory("chron", "a", 0, 1000, kept)
        check(untouched != CL_SUCCESS, "ReplayStory before acquire returned %r" % (untouched,))
        check(len(kept) == 1 and kept[0].log_record() == "keep",
              "ReplayStory before acquire rewrote the list to %r"
              % ([kept[i].log_record() for i in range(len(kept))],))

        check(host.command("gil_gate %d 3000" % GIL_GATE_TICKS) == "OK", "gil_gate command failed")

        status = stall(host, "delay_connect 1", "delay_connect 0", "Connect", client.Connect)
        check(status == CL_SUCCESS, "Connect returned %r" % (status,))

        status = stall(host, "metadata_delay 1", "metadata_delay 0", "CreateChronicle",
                       lambda: client.CreateChronicle("chron"))
        check(status == CL_SUCCESS, "CreateChronicle returned %r" % (status,))

        status = stall(host, "metadata_delay 1", "metadata_delay 0", "DestroyChronicle",
                       lambda: client.DestroyChronicle("chron"))
        check(status == CL_SUCCESS, "DestroyChronicle returned %r" % (status,))

        acquired = stall(host, "metadata_delay 1", "metadata_delay 0", "AcquireStory",
                         lambda: client.AcquireStory("chron", "a"))
        handle = None
        if not (isinstance(acquired, tuple) and len(acquired) == 2):
            check(False, "AcquireStory returned %r, want (status, handle)" % (acquired,))
        else:
            acq_status, handle = acquired
            check(acq_status == CL_SUCCESS and handle is not None,
                  "AcquireStory returned %r" % (acquired,))

        if handle is not None:
            stamped = stall(host, "record_delay_ms 200", "record_delay_ms 0", "log_event",
                            lambda: handle.log_event("gil"))
            check(type(stamped) is int and stamped != 0, "log_event returned %r" % (stamped,))

            def play():
                events = m.EventList()
                events.append(m.Event(4, 4, 4, "keep"))
                status = handle.playback(1, events)
                if status == CL_SUCCESS:
                    records = [events[i].log_record() for i in range(len(events))]
                    check(records == ["tail"], "playback published %r" % (records,))
                return status

            played = stall(host, "sequence_delay_ms 200", "sequence_delay_ms 0", "playback", play)
            check(played == CL_SUCCESS, "playback returned %r" % (played,))

        def replay():
            events = m.EventList()
            events.append(m.Event(9, 9, 9, "keep"))
            status = client.ReplayStory("chron", "a", 0, 1000, events)
            if status == CL_SUCCESS:
                check(len(events) == 0, "replay published %d stale events" % len(events))
            return status

        replayed = stall(host, "metadata_delay 1", "metadata_delay 0", "ReplayStory", replay)
        check(replayed == CL_SUCCESS, "ReplayStory returned %r" % (replayed,))

        chronicles = stall(host, "metadata_delay 1", "metadata_delay 0", "ShowChronicles",
                           client.ShowChronicles)
        check(isinstance(chronicles, tuple) and len(chronicles) == 2 and chronicles[0] == CL_SUCCESS
              and list(chronicles[1]) == ["late"],
              "ShowChronicles returned %r" % (chronicles,))

        stories = stall(host, "metadata_delay 1", "metadata_delay 0", "ShowStories",
                        lambda: client.ShowStories("chron"))
        check(isinstance(stories, tuple) and len(stories) == 2 and stories[0] == CL_SUCCESS
              and list(stories[1]) == ["a"],
              "ShowStories returned %r" % (stories,))

        if handle is not None:
            status = stall(host, "metadata_delay 1", "metadata_delay 0", "ReleaseStory",
                           lambda: client.ReleaseStory("chron", "a"))
            check(status == CL_SUCCESS, "ReleaseStory returned %r" % (status,))

        status = stall(host, "metadata_delay 1", "metadata_delay 0", "DestroyStory",
                       lambda: client.DestroyStory("chron", "a"))
        check(status == CL_SUCCESS, "DestroyStory returned %r" % (status,))

        acquire_existing(host, client)

        # The overlap calls below are not gated. A second Client constructed
        # while this one is still closing gets CL_ERR_RPC_CAPACITY, so these
        # run on the connected client before Disconnect.
        check(host.command("gil_gate 0 0") == "OK", "clearing gil_gate failed")
        acquired_held = client.AcquireStory("chron", "held")
        check(isinstance(acquired_held, tuple) and acquired_held[0] == CL_SUCCESS and acquired_held[1] is not None,
              "overlap acquire returned %r" % (acquired_held,))
        handle = acquired_held[1] if isinstance(acquired_held, tuple) else None
        if handle is not None:
            check(host.command("record_delay_ms 400") == "OK", "record_delay_ms 400 failed")
            base_records = int(host.command("counts").split()[1])
            released_held = []

            def release_during_append():
                deadline = time.monotonic() + 3
                while time.monotonic() < deadline:
                    if int(host.command("counts").split()[1]) > base_records:
                        break
                    time.sleep(0.01)
                released_held.append(client.ReleaseStory("chron", "held"))

            releaser = threading.Thread(target=release_during_append)
            releaser.start()
            stamped = handle.log_event("overlap")
            releaser.join(timeout=5)
            check(not releaser.is_alive(), "release during log_event did not finish")
            check(type(stamped) is int, "log_event during release returned %r" % (stamped,))
            check(released_held == [CL_SUCCESS], "release during log_event returned %r" % (released_held,))
            check_released(handle, "handle after a release during log_event")
            handle = None
            check(host.command("record_delay_ms 0") == "OK", "record_delay_ms 0 failed")

        for method in ("AcquireStory", "AcquireExistingStory"):
            release_during_acquire_reply(host, client, RACE_ROUNDS, method)
        release_behind_durable_write(host, client)
        huge_durable_budget_waits(host, client)
        reacquire_and_failed_release(host, client)

        # Disconnect ends every handle. One acquired before it raises after it.
        acquired_last = client.AcquireStory("chron", "last")
        check(isinstance(acquired_last, tuple) and acquired_last[0] == CL_SUCCESS and acquired_last[1] is not None,
              "acquire before Disconnect returned %r" % (acquired_last,))
        last = acquired_last[1] if isinstance(acquired_last, tuple) else None

        check(host.command("gil_gate %d 3000" % GIL_GATE_TICKS) == "OK", "restoring gil_gate failed")
        status = stall(host, "delay_disconnect 1", "delay_disconnect 0", "Disconnect", client.Disconnect)
        check(status == CL_SUCCESS, "Disconnect returned %r" % (status,))
        if last is not None:
            check_released(last, "handle after Disconnect")
    finally:
        host.close()

    for failure in failures:
        print("FAIL: " + failure)
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
