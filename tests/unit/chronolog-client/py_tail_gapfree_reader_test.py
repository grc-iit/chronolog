# Runs client/python/examples/tail_gapfree_reader.py against a stand-in
# py_chronolog_client module.
# - StoryTail.next returns CL_ERR_RPC_CAPACITY (-24), or success with no
#   events, at once. With --max-wait 1 the reader must still wait one poll
#   interval before each next call instead of calling again at once.
# - A record that is not UTF-8 makes log_record() raise UnicodeDecodeError,
#   as the binding does. The reader prints it with the bytes escaped and
#   reads the following event.
# - The position file is written through a unique temporary file: a file
#   named <position file>.tmp is left alone, and a failed rename leaves no
#   temporary file behind. The temporary file is created in the directory
#   the kernel resolves for the path (link/../name through a symlinked
#   directory), and a 250-byte file name still saves.
# - --expect-manifest names a file of "<time> <payload>" lines. The reader
#   exits 1 when a printed event is missing, repeated, unexpected, or not
#   in that order, or when printed identities do not strictly increase.
#   After the file's events are read, one more next() runs; an event from
#   that call fails the run.
import contextlib
import importlib.util
import io
import json
import os
import sys
import tempfile
import time
import types

CL_SUCCESS = 0
CL_ERR_RPC_CAPACITY = -24

failures = []


def check(condition, message):
    if not condition:
        failures.append(message)


class Event:
    def __init__(self, event_time, client_id, index, record):
        self.values = (event_time, client_id, index, record)

    def time(self):
        return self.values[0]

    def client_id(self):
        return self.values[1]

    def index(self):
        return self.values[2]

    def log_record(self):
        record = self.values[3]
        if isinstance(record, bytes):
            return record.decode("utf-8")
        return record


def fake_module(replies, calls):
    # replies(call_number) returns (status, events) for that next() call.
    module = types.ModuleType("py_chronolog_client")

    class Conf:
        def __init__(self, *args):
            self.args = args

    class TailPosition:
        def __init__(self):
            self.time = 0
            self.has_id = False
            self.client_id = 0
            self.index = 0

        @staticmethod
        def FromStart():
            return TailPosition()

    class Client:
        def __init__(self, portal, query):
            pass

        def Connect(self):
            return 0

        def AcquireStory(self, chronicle, story):
            return 0, object()

        def ReleaseStory(self, chronicle, story):
            return 0

        def Disconnect(self):
            return 0

    class StoryTail:
        def __init__(self, client, chronicle, story, position, max_events=4096, poll_interval_ms=1000):
            self.at = position

        def next(self, max_wait_ms):
            calls.append(time.monotonic())
            status, events = replies(len(calls))
            if events:
                self.at = TailPosition()
                self.at.time = events[-1].time()
                self.at.has_id = True
                self.at.client_id = events[-1].client_id()
                self.at.index = events[-1].index()
            return status, events

        def position(self):
            return self.at

    module.ClientPortalServiceConf = Conf
    module.ClientQueryServiceConf = Conf
    module.TailPosition = TailPosition
    module.Client = Client
    module.StoryTail = StoryTail
    return module


def run_reader(reader, replies, position_file, extra):
    calls = []
    sys.modules["py_chronolog_client"] = fake_module(replies, calls)
    sys.argv = ["tail_gapfree_reader.py", "--position-file", position_file] + extra
    output = io.StringIO()
    error_output = io.StringIO()
    started = time.monotonic()
    with contextlib.redirect_stdout(output), contextlib.redirect_stderr(error_output):
        try:
            status = reader.main()
        except Exception as error:
            check(False, "reader raised %r" % (error,))
            status = None
    return status, calls, time.monotonic() - started, output.getvalue(), error_output.getvalue()


def check_paced(reader, directory, name, reply):
    position_file = os.path.join(directory, name + ".json")
    status, calls, elapsed, _, _ = run_reader(
        reader,
        lambda call: (reply, []),
        position_file,
        ["--max-wait", "1", "--seconds", "1", "--poll-interval", "200"],
    )
    check(status == 0, "%s: reader returned %r, want 0" % (name, status))
    check(elapsed < 2.0, "%s: reader ran %.2fs past --seconds 1" % (name, elapsed))
    check(2 <= len(calls) <= 7,
          "%s: reader called next() %d times in %.2fs with --poll-interval 200; want one per poll"
          % (name, len(calls), elapsed))
    gaps = [later - earlier for earlier, later in zip(calls, calls[1:])]
    short = [gap for gap in gaps if gap < 0.18]
    check(not short, "%s: next() calls came %d times less than a poll apart: %r"
          % (name, len(short), short[:5]))
    return position_file


def check_not_utf8(reader, directory):
    position_file = os.path.join(directory, "bytes.json")
    batch = [Event(10, 7, 0, b"a\xffb"), Event(11, 7, 1, "next")]
    status, calls, _, output, _ = run_reader(
        reader,
        lambda call: (CL_SUCCESS, batch if call == 1 else []),
        position_file,
        ["--events", "2", "--poll-interval", "10"],
    )
    check(status == 0, "not UTF-8: reader returned %r, want 0" % (status,))
    lines = output.splitlines()
    check(lines == ["10 7 0 a\\xffb", "11 7 1 next"],
          "not UTF-8: reader printed %r" % (lines,))
    try:
        with open(position_file) as handle:
            saved = json.load(handle)
    except (OSError, ValueError) as error:
        check(False, "not UTF-8: no position saved: %r" % (error,))
        return
    check(saved == {"time": 11, "has_id": True, "client_id": 7, "index": 1},
          "not UTF-8: saved position %r" % (saved,))


def check_temporary_file(reader, directory):
    position_file = os.path.join(directory, "resume.json")
    other = position_file + ".tmp"
    with open(other, "w") as handle:
        handle.write("another reader's checkpoint\n")
    batch = [Event(20, 3, 4, "x")]
    status, _, _, _, _ = run_reader(
        reader,
        lambda call: (CL_SUCCESS, batch if call == 1 else []),
        position_file,
        ["--events", "1", "--poll-interval", "10"],
    )
    check(status == 0, "temporary file: reader returned %r, want 0" % (status,))
    kept = None
    if os.path.exists(other):
        with open(other) as handle:
            kept = handle.read()
    check(kept == "another reader's checkpoint\n",
          "the reader replaced %s; it now holds %r" % (other, kept))
    with open(position_file) as handle:
        saved = json.load(handle)
    check(saved == {"time": 20, "has_id": True, "client_id": 3, "index": 4},
          "temporary file: saved position %r" % (saved,))
    names = sorted(os.listdir(directory))
    check(names == ["resume.json", "resume.json.tmp"],
          "temporary file: directory holds %r after a save" % (names,))

    position = types.SimpleNamespace(time=30, has_id=False, client_id=0, index=0)
    real_replace = reader.os.replace

    def failing_replace(source, destination):
        raise OSError("rename refused")

    reader.os.replace = failing_replace
    try:
        reader.save_position(position_file, position)
        check(False, "save_position did not raise when the rename failed")
    except OSError:
        pass
    finally:
        reader.os.replace = real_replace
    names = sorted(os.listdir(directory))
    check(names == ["resume.json", "resume.json.tmp"],
          "a failed rename left %r" % (names,))
    with open(position_file) as handle:
        check(json.load(handle) == saved, "a failed rename changed the position file")


def check_temporary_directory(reader, directory):
    # work/link points at target/sub, so work/link/../resume.json is
    # target/resume.json to the kernel. Lexical collapsing would put the
    # temporary file in work/, a different directory (a different mount
    # gives EXDEV on the rename).
    work = os.path.join(directory, "work")
    target = os.path.join(directory, "target")
    os.makedirs(os.path.join(target, "sub"))
    os.makedirs(work)
    os.symlink(os.path.join(target, "sub"), os.path.join(work, "link"))
    path = os.path.join(work, "link", "..", "resume.json")
    created = []
    real_mkstemp = reader.tempfile.mkstemp

    def recording_mkstemp(*args, **kwargs):
        result = real_mkstemp(*args, **kwargs)
        created.append(result[1])
        return result

    reader.tempfile.mkstemp = recording_mkstemp
    try:
        reader.save_position(path, types.SimpleNamespace(time=40, has_id=False, client_id=0, index=0))
    except OSError as error:
        check(False, "save through link/..: %r" % (error,))
    finally:
        reader.tempfile.mkstemp = real_mkstemp
    check(len(created) == 1 and os.path.realpath(os.path.dirname(created[0])) == os.path.realpath(target),
          "temporary file for link/../resume.json was %r, want it in %s" % (created, target))
    check(os.path.exists(os.path.join(target, "resume.json")), "link/../resume.json was not saved in target")
    check(os.listdir(work) == ["link"], "work/ holds %r after the save" % (sorted(os.listdir(work)),))

    long_name = os.path.join(directory, "p" * 250)
    try:
        reader.save_position(long_name, types.SimpleNamespace(time=41, has_id=False, client_id=0, index=0))
    except OSError as error:
        check(False, "save to a 250-byte file name: %r" % (error,))
    check(os.path.exists(long_name), "a 250-byte file name was not saved")


def write_manifest(path, rows):
    with open(path, "w") as handle:
        for event_time, payload in rows:
            handle.write("%d %s\n" % (event_time, payload))


def check_manifest(reader, directory):
    # Two stored events. The printed line is time, client id, index, payload.
    events = [Event(10, 7, 0, "py_tail_event.0"), Event(11, 7, 1, "py_tail_event.1")]
    written = [(10, "py_tail_event.0"), (11, "py_tail_event.1")]
    manifest = os.path.join(directory, "written.txt")
    position_file = os.path.join(directory, "pos.json")

    def once(name, rows, batch, extra_tail):
        write_manifest(manifest, rows)
        status, calls, elapsed, output, err = run_reader(
            reader,
            lambda call, batch=batch: (CL_SUCCESS, batch if call == 1 else []),
            position_file,
            ["--events", str(max(len(batch), 1)), "--seconds", "0.4",
             "--poll-interval", "50", "--max-wait", "50",
             "--expect-manifest", manifest] + extra_tail,
        )
        lines = output.splitlines()
        return name, status, elapsed, lines, err, calls

    name, status, elapsed, lines, err, calls = once("match", written, events, [])
    check(status == 0, "%s: reader returned %r, want 0 (%s)" % (name, status, err.strip()))
    check(lines == ["10 7 0 py_tail_event.0", "11 7 1 py_tail_event.1"],
          "%s: reader printed %r" % (name, lines))
    check("exactly-once: 2 events" in err, "%s: stderr was %r" % (name, err))
    check(len(calls) >= 2, "%s: reader called next() %d times, want a call after the manifest" % (name, len(calls)))
    check(elapsed < 2.0, "%s: reader ran %.2fs" % (name, elapsed))

    name, status, elapsed, _, err, _ = once(
        "missing",
        written + [(12, "py_tail_event.2")],
        events,
        [],
    )
    check(status == 1, "%s: reader returned %r, want 1" % (name, status))
    check("missing 1" in err, "%s: stderr was %r" % (name, err))
    check(elapsed < 2.0, "%s: reader ran %.2fs" % (name, elapsed))

    repeated = [Event(10, 7, 0, "py_tail_event.0"), Event(10, 7, 0, "py_tail_event.0")]
    name, status, _, _, err, _ = once("repeated", written[:1], repeated, [])
    check(status == 1, "%s: reader returned %r, want 1" % (name, status))
    check("repeated" in err, "%s: stderr was %r" % (name, err))

    extra = events + [Event(12, 7, 2, "py_tail_event.2")]
    name, status, _, _, err, _ = once("unexpected", written, extra, [])
    check(status == 1, "%s: reader returned %r, want 1" % (name, status))
    check("unexpected 1" in err, "%s: stderr was %r" % (name, err))

    name, status, _, _, err, _ = once("order", list(reversed(written)), events, [])
    check(status == 1, "%s: reader returned %r, want 1" % (name, status))
    check("order" in err, "%s: stderr was %r" % (name, err))

    same_time = [(10, "one"), (10, "two"), (10, "three")]
    out_of_order = [Event(10, 3, 0, "one"), Event(10, 2, 0, "two"), Event(10, 1, 0, "three")]
    name, status, _, _, err, _ = once("decreasing identity", same_time, out_of_order, [])
    check(status == 1, "%s: reader returned %r, want 1" % (name, status))
    check("event identities out of order: (10, 3, 0) then (10, 2, 0)" in err,
          "%s: stderr was %r" % (name, err))

    increasing = [Event(10, 2, 7, "one"), Event(10, 3, 0, "two"), Event(10, 3, 1, "three")]
    name, status, _, _, err, _ = once("increasing identity", same_time, increasing, [])
    check(status == 0, "%s: reader returned %r, want 0 (%s)" % (name, status, err.strip()))
    check("exactly-once: 3 events" in err, "%s: stderr was %r" % (name, err))

    write_manifest(manifest, written)

    def repeat_on_next_call(call):
        if call == 1:
            return CL_SUCCESS, events
        if call == 2:
            return CL_SUCCESS, [events[-1]]
        return CL_SUCCESS, []

    status, calls, elapsed, _, err = run_reader(
        reader,
        repeat_on_next_call,
        position_file,
        ["--events", "2", "--seconds", "0.4", "--poll-interval", "50",
         "--max-wait", "50", "--expect-manifest", manifest],
    )
    check(status == 1, "later repeat: reader returned %r, want 1" % (status,))
    check("repeated" in err, "later repeat: stderr was %r" % (err,))
    check(len(calls) >= 2, "later repeat: reader called next() %d times" % (len(calls),))
    check(elapsed < 2.0, "later repeat: reader ran %.2fs" % (elapsed,))

    status, calls, _, _, err = run_reader(
        reader,
        lambda call: (CL_SUCCESS, events) if call == 1 else (CL_ERR_RPC_CAPACITY, []),
        position_file,
        ["--events", "2", "--poll-interval", "1", "--max-wait", "1",
         "--expect-manifest", manifest],
    )
    check(status == 1, "busy final probe: reader returned %r, want 1" % (status,))
    check(len(calls) == 2, "busy final probe: reader called next() %d times" % (len(calls),))
    check("exactly-once:" not in err, "busy final probe: stderr was %r" % (err,))


def main():
    if len(sys.argv) != 2:
        print("usage: %s <tail_gapfree_reader.py>" % sys.argv[0])
        return 2
    spec = importlib.util.spec_from_file_location("tail_gapfree_reader", sys.argv[1])
    reader = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(reader)
    argv = sys.argv

    with tempfile.TemporaryDirectory() as directory:
        position_file = check_paced(reader, directory, "capacity", CL_ERR_RPC_CAPACITY)
        check(not os.path.exists(position_file), "capacity: reader saved a position with no call succeeding")
        position_file = check_paced(reader, directory, "empty", CL_SUCCESS)
        check(os.path.exists(position_file), "empty: reader did not save the position")
    with tempfile.TemporaryDirectory() as directory:
        check_not_utf8(reader, directory)
    with tempfile.TemporaryDirectory() as directory:
        check_temporary_file(reader, directory)
    with tempfile.TemporaryDirectory() as directory:
        check_temporary_directory(reader, directory)
    with tempfile.TemporaryDirectory() as directory:
        check_manifest(reader, directory)
    sys.argv = argv

    for failure in failures:
        print("FAIL: " + failure)
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
