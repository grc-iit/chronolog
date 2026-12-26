"""Recovery state file: atomic writes, the identity lock, and the operation cap."""

import errno
import fcntl
import hashlib
import json
import os
import pathlib
import signal
import stat
import subprocess
import sys
import textwrap
import threading

import pytest

from chronomcp import state as state_module
from chronomcp.state import (
    MAX_OPERATIONS,
    STATE_VERSION,
    State,
    StateError,
    chronolog_home,
    identity_hash,
    state_directory,
)
from tests import data_3_10_0
from tests.fake_backend import FAKE_DEPLOYMENT


# The key every State these tests open is bound to, as a connected server's would be. An unbound
# State matches no saved record.
DEPLOYMENT = "deployment:test"


@pytest.fixture(autouse=True)
def _bound_open(monkeypatch):
    opened = State.open

    def open_bound(*args, **kwargs):
        state = opened(*args, **kwargs)
        state.bind(DEPLOYMENT)
        return state

    monkeypatch.setattr(State, "open", staticmethod(open_bound))


def _op(name, outcome="unknown", floor=0, time=None, client_id=None, digest=None, index=None):
    return {
        "op": name,
        "digest": digest if digest is not None else "d-" + name,
        "outcome": outcome,
        "time": time,
        "client_id": client_id,
        "index": index,
        "floor": floor,
        "deployment": DEPLOYMENT,
    }


def _seed(home, identity, operations):
    """Write a state file without going through State, so a cap test need not fsync 10,000 times."""
    directory = state_directory(identity, home)
    directory.mkdir(parents=True, exist_ok=True)
    os.chmod(directory, 0o700)
    contexts = {}
    for (agent, story), ops in operations.items():
        contexts.setdefault(agent, {})[story] = {"operations": ops, "processed": None, "deployment": None}
    document = {
        "version": STATE_VERSION,
        "contexts": contexts,
        "frontiers": {},
        "checkpoints": {},
    }
    path = directory / "state.json"
    path.write_text(json.dumps(document), encoding="utf-8")
    os.chmod(path, 0o600)
    return path


def test_home_and_identity_directory(tmp_path, monkeypatch):
    monkeypatch.delenv("CHRONOLOG_HOME", raising=False)
    monkeypatch.delenv("XDG_STATE_HOME", raising=False)
    monkeypatch.setattr(pathlib.Path, "home", staticmethod(lambda: tmp_path))
    assert chronolog_home() == tmp_path / ".local" / "state" / "chronolog"

    monkeypatch.setenv("XDG_STATE_HOME", str(tmp_path / "xdg"))
    assert chronolog_home() == tmp_path / "xdg" / "chronolog"

    monkeypatch.setenv("CHRONOLOG_HOME", str(tmp_path / "explicit"))
    identity = "team/planner"
    directory = state_directory(identity)
    assert directory == tmp_path / "explicit" / "mcp" / identity_hash(identity)
    assert directory.name == hashlib.sha256(identity.encode("utf-8")).hexdigest()
    assert "/" not in directory.name

    state = State.open(identity)
    try:
        assert state.directory == directory
        assert state.path == directory / "state.json"
        assert stat.S_IMODE(state.directory.stat().st_mode) == 0o700
        assert state.writable
        assert state.verdict is None
    finally:
        state.close()


def test_record_unknown_then_outcome_survives_reopen(tmp_path):
    state = State.open("agent", home=tmp_path)
    floor = (1 << 62) + 12345
    recorded = state.record_unknown("self", "notes", "turn-1", "digest-1", floor=floor)
    assert recorded == {
        "op": "turn-1",
        "digest": "digest-1",
        "outcome": "unknown",
        "time": None,
        "client_id": None,
        "index": None,
        "floor": floor,
    }
    event_time = (1 << 62) + 99
    client_id = (1 << 64) - 1
    index = (1 << 32) - 1
    finished = state.record_outcome(
        "self", "notes", "turn-1", "durable", time=event_time, client_id=client_id, index=index)
    assert finished["outcome"] == "durable"
    assert finished["time"] == event_time
    assert finished["client_id"] == client_id
    assert finished["index"] == index
    assert finished["floor"] == floor
    assert finished["digest"] == "digest-1"
    state.close()

    again = State.open("agent", home=tmp_path)
    try:
        assert again.operation("self", "notes", "turn-1") == finished
        assert [item["op"] for item in again.operations("self", "notes")] == ["turn-1"]
        assert again.operation("self", "notes", "missing") is None
        mode = stat.S_IMODE(again.path.stat().st_mode)
        assert mode == 0o600
    finally:
        again.close()


def test_durability_unknown_keeps_time_and_stays_unresolved(tmp_path):
    state = State.open("agent", home=tmp_path)
    try:
        state.record_unknown("self", "notes", "turn-1", "digest-1", floor=0)
        state.record_outcome("self", "notes", "turn-1", "unknown", time=99, client_id=3)
        assert state.unresolved("self", "notes") == ["turn-1"]
        assert state.operation("self", "notes", "turn-1")["time"] == 99
    finally:
        state.close()


def test_each_mutation_fsyncs_the_file_and_the_directory(tmp_path, monkeypatch):
    state = State.open("agent", home=tmp_path)
    order = []
    real_fsync = os.fsync
    real_replace = os.replace

    def fsync(fd):
        kind = "fsync_dir" if stat.S_ISDIR(os.fstat(fd).st_mode) else "fsync_file"
        order.append(kind)
        return real_fsync(fd)

    def replace(src, dst):
        order.append("replace")
        assert pathlib.Path(src).parent == pathlib.Path(dst).parent == state.directory
        return real_replace(src, dst)

    monkeypatch.setattr(os, "fsync", fsync)
    monkeypatch.setattr(os, "replace", replace)
    try:
        state.record_unknown("self", "notes", "turn-1", "digest-1", floor=1)
        assert order == ["fsync_file", "replace", "fsync_dir"]
        order.clear()
        state.record_outcome("self", "notes", "turn-1", "rejected", time=None, client_id=None)
        assert order == ["fsync_file", "replace", "fsync_dir"]
    finally:
        state.close()


def test_failed_rename_keeps_the_previous_record(tmp_path, monkeypatch):
    state = State.open("agent", home=tmp_path)
    state.record_unknown("self", "notes", "op-1", "digest-1", floor=10)

    def boom(src, dst):
        raise OSError("killed before rename")

    monkeypatch.setattr(os, "replace", boom)
    with pytest.raises(OSError):
        state.record_unknown("self", "notes", "op-2", "digest-2", floor=11)
    assert [item["op"] for item in state.operations("self", "notes")] == ["op-1"]
    state.close()

    again = State.open("agent", home=tmp_path)
    try:
        assert [item["op"] for item in again.operations("self", "notes")] == ["op-1"]
        assert again.operation("self", "notes", "op-1")["floor"] == 10
    finally:
        again.close()


def test_process_killed_before_rename_keeps_the_old_file(tmp_path):
    script = textwrap.dedent(
        """
        import os, sys
        from chronomcp.state import State
        home, identity = sys.argv[1], sys.argv[2]
        state = State.open(identity, home=home)
        state.bind("deployment:test")
        state.record_unknown("self", "notes", "op-1", "digest-1", floor=10)
        def die(src, dst):
            os.kill(os.getpid(), 9)
        os.replace = die
        state.record_unknown("self", "notes", "op-2", "digest-2", floor=11)
        """
    )
    proc = subprocess.run([sys.executable, "-c", script, str(tmp_path), "agent"], check=False)
    assert proc.returncode == -signal.SIGKILL

    state = State.open("agent", home=tmp_path)
    try:
        assert [item["op"] for item in state.operations("self", "notes")] == ["op-1"]
        assert state.operation("self", "notes", "op-1")["floor"] == 10
        assert state.operation("self", "notes", "op-2") is None
    finally:
        state.close()


def test_second_process_is_read_only_and_names_the_holder(tmp_path):
    script = textwrap.dedent(
        """
        import json, os, sys
        from chronomcp.state import State
        state = State.open(sys.argv[2], home=sys.argv[1])
        state.bind("deployment:test")
        state.record_unknown("self", "notes", "op-1", "digest-1", floor=4)
        print(json.dumps({"pid": os.getpid()}), flush=True)
        if sys.stdin.readline().strip() != "write":
            raise SystemExit(2)
        state.set_frontier("notes", 80, seen_at=8)
        state.record_outcome("self", "notes", "op-1", "durable", time=80, client_id=1)
        print("wrote", flush=True)
        sys.stdin.read()
        state.close()
        """
    )
    proc = subprocess.Popen(
        [sys.executable, "-c", script, str(tmp_path), "agent"],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        text=True,
    )
    try:
        holder = json.loads(proc.stdout.readline())
        reader = State.open("agent", home=tmp_path)
        try:
            assert reader.writable is False
            assert str(holder["pid"]) in reader.verdict
            assert reader.holder_pid == holder["pid"]
            assert reader.operation("self", "notes", "op-1")["outcome"] == "unknown"
            before = reader.path.read_bytes()
            with pytest.raises(StateError) as caught:
                reader.record_unknown("self", "notes", "op-2", "digest-2", floor=0)
            assert caught.value.verdict == reader.verdict
            assert reader.path.read_bytes() == before

            proc.stdin.write("write\n")
            proc.stdin.flush()
            assert proc.stdout.readline().strip() == "wrote"
            assert reader.operation("self", "notes", "op-1")["outcome"] == "durable"
            assert reader.frontier("notes") == {"value": 80, "seen_at": 8}
        finally:
            reader.close()
    finally:
        proc.stdin.close()
        proc.wait(timeout=10)
    assert proc.returncode == 0

    writer = State.open("agent", home=tmp_path)
    try:
        assert writer.writable
        assert (writer.directory / "lock").read_text().strip() == str(os.getpid())
    finally:
        writer.close()


def test_second_open_in_one_process_is_read_only(tmp_path):
    holder = State.open("agent", home=tmp_path)
    try:
        reader = State.open("agent", home=tmp_path)
        try:
            assert holder.writable
            assert reader.writable is False
            assert str(os.getpid()) in reader.verdict
            with pytest.raises(StateError):
                reader.set_frontier("notes", 1, seen_at=1)
        finally:
            reader.close()
        holder.record_unknown("self", "notes", "op-1", "digest-1", floor=0)
    finally:
        holder.close()
    reopened = State.open("agent", home=tmp_path)
    try:
        assert reopened.writable
        assert reopened.operation("self", "notes", "op-1") is not None
    finally:
        reopened.close()


def test_newer_version_is_refused_and_the_lock_is_released(tmp_path):
    state = State.open("agent", home=tmp_path)
    state.record_unknown("self", "notes", "op-1", "digest-1", floor=1)
    path = state.path
    state.close()
    document = json.loads(path.read_text(encoding="utf-8"))
    document["version"] = STATE_VERSION + 1
    path.write_text(json.dumps(document), encoding="utf-8")

    with pytest.raises(StateError) as caught:
        State.open("agent", home=tmp_path)
    assert "newer" in caught.value.verdict
    assert str(STATE_VERSION + 1) in caught.value.verdict
    assert json.loads(path.read_text(encoding="utf-8"))["version"] == STATE_VERSION + 1

    lock_path = path.parent / "lock"
    script = textwrap.dedent(
        """
        import fcntl, os, sys
        fd = os.open(sys.argv[1], os.O_RDWR)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            print("held")
        else:
            print("free")
        """
    )
    proc = subprocess.run(
        [sys.executable, "-c", script, str(lock_path)],
        check=False,
        capture_output=True,
        text=True,
    )
    assert proc.returncode == 0
    assert proc.stdout.strip() == "free"

    document["version"] = STATE_VERSION
    path.write_text(json.dumps(document), encoding="utf-8")
    restored = State.open("agent", home=tmp_path)
    try:
        assert restored.writable
        assert restored.operation("self", "notes", "op-1")["digest"] == "digest-1"
    finally:
        restored.close()


def test_corrupt_file_is_left_in_place(tmp_path):
    state = State.open("agent", home=tmp_path)
    state.record_unknown("self", "notes", "op-1", "digest-1", floor=1)
    path = state.path
    state.close()
    path.write_text("{", encoding="utf-8")
    with pytest.raises(StateError) as caught:
        State.open("agent", home=tmp_path)
    assert "corrupt" in caught.value.verdict
    assert path.read_text(encoding="utf-8") == "{"


def test_duplicate_unknown_and_missing_outcome_are_refused(tmp_path):
    state = State.open("agent", home=tmp_path)
    try:
        state.record_unknown("self", "notes", "op-1", "digest-1", floor=1)
        with pytest.raises(StateError) as caught:
            state.record_unknown("self", "notes", "op-1", "other-digest", floor=2)
        assert "already recorded" in caught.value.verdict
        assert state.operation("self", "notes", "op-1")["digest"] == "digest-1"
        with pytest.raises(StateError):
            state.record_outcome("self", "notes", "missing", "durable", time=1, client_id=1)
        assert len(state.operations("self", "notes")) == 1
    finally:
        state.close()


def test_cap_drops_the_oldest_resolved_and_keeps_unresolved(tmp_path):
    ops = [_op("u0", "unknown"), _op("r-old", "durable"), _op("u1", "unknown"), _op("r-new", "rejected")]
    ops.extend(_op(f"u{index}") for index in range(2, MAX_OPERATIONS - 2))
    assert len(ops) == MAX_OPERATIONS
    _seed(tmp_path, "agent", {("self", "notes"): ops})

    state = State.open("agent", home=tmp_path)
    try:
        state.record_unknown("self", "notes", "fresh", "digest-fresh", floor=3)
        names = [item["op"] for item in state.operations("self", "notes")]
        assert len(names) == MAX_OPERATIONS
        assert "r-old" not in names
        assert names[0] == "u0"
        assert "r-new" in names
        assert "u1" in names
        assert names[-1] == "fresh"
        fresh = state.operation("self", "notes", "fresh")
        assert fresh["outcome"] == "unknown" and fresh["floor"] == 3
        state.record_unknown("self", "other", "x", "d", floor=0)
        assert [item["op"] for item in state.operations("self", "other")] == ["x"]
        assert len(state.operations("self", "notes")) == MAX_OPERATIONS
    finally:
        state.close()


def test_cap_refuses_a_new_unresolved_op_when_none_are_resolved(tmp_path):
    ops = [_op(f"u{index}") for index in range(MAX_OPERATIONS)]
    path = _seed(tmp_path, "agent", {("self", "notes"): ops})
    raw = path.read_bytes()
    state = State.open("agent", home=tmp_path)
    try:
        state.record_outcome("self", "notes", "u0", "unknown", time=5, client_id=1)
        assert len(state.operations("self", "notes")) == MAX_OPERATIONS
        with pytest.raises(StateError) as caught:
            state.record_unknown("self", "notes", "overflow", "digest", floor=1)
        assert caught.value.verdict == "resource_exhausted"
        names = [item["op"] for item in state.operations("self", "notes")]
        assert "overflow" not in names
        assert names[0] == "u0"
        assert state.operation("self", "notes", "u0")["time"] == 5
    finally:
        state.close()
    reloaded = json.loads(path.read_text(encoding="utf-8"))
    stored = reloaded["contexts"]["self"]["notes"]["operations"]
    assert len(stored) == MAX_OPERATIONS
    assert stored[0]["op"] == "u0"
    assert stored[0]["time"] == 5
    assert all(item["outcome"] == "unknown" for item in stored)
    assert raw != path.read_bytes()


def test_resolved_outcome_makes_room_for_one_more(tmp_path):
    ops = [_op(f"u{index}") for index in range(MAX_OPERATIONS - 1)]
    ops.append(_op("done", "landed", time=4, client_id=2))
    _seed(tmp_path, "agent", {("self", "notes"): ops})
    state = State.open("agent", home=tmp_path)
    try:
        state.record_unknown("self", "notes", "fresh", "digest", floor=9)
        names = [item["op"] for item in state.operations("self", "notes")]
        assert len(names) == MAX_OPERATIONS
        assert "done" not in names
        assert names[0] == "u0"
        assert names[-1] == "fresh"
    finally:
        state.close()


def test_frontier_processed_and_checkpoint_round_trip(tmp_path):
    state = State.open("agent", home=tmp_path)
    try:
        assert state.frontier("notes") is None
        assert state.set_frontier("notes", 1000, seen_at=60) == {"value": 1000, "seen_at": 60}
        assert state.frontier("notes") == {"value": 1000, "seen_at": 60}
        state.set_frontier("other", 5, seen_at=6)
        position = {"time": "1000", "client_id": "7", "index": "0"}
        assert state.processed("self", "notes") is None
        state.set_processed("self", "notes", position)
        checkpoint_id = "k1.caller-made"
        assert state.save_checkpoint(
            [{"agent": "self", "story": "notes", "position": position},
             {"agent": "self", "story": "other", "position": {"time": "5"}}],
            checkpoint_id,
        ) == checkpoint_id
        saved = state.checkpoint(checkpoint_id)
        assert saved["contexts"][0]["position"] == position
        assert state.processed("self", "other") == {"time": "5"}
        assert state.checkpoint("missing") is None
    finally:
        state.close()

    again = State.open("agent", home=tmp_path)
    try:
        assert again.frontier("notes") == {"value": 1000, "seen_at": 60}
        assert again.processed("self", "notes") == position
        assert again.checkpoint(checkpoint_id)["contexts"][1]["story"] == "other"
    finally:
        again.close()


def test_resend_after_absent_replaces_the_absent_op(tmp_path):
    state = State.open("agent", home=tmp_path)
    try:
        state.record_unknown("self", "notes", "turn-1", "digest-1", floor=4)
        state.record_outcome("self", "notes", "turn-1", "absent", time=None, client_id=None)
        with pytest.raises(StateError) as mismatch:
            state.record_unknown("self", "notes", "turn-1", "other", floor=9, resend_after_absent=True)
        assert "digest" in mismatch.value.verdict
        assert state.operation("self", "notes", "turn-1")["outcome"] == "absent"
        with pytest.raises(StateError):
            state.record_unknown("self", "notes", "turn-1", "digest-1", floor=9, resend_after_absent=False)
        resent = state.record_unknown("self", "notes", "turn-1", "digest-1", floor=11, resend_after_absent=True)
        assert resent == {
            "op": "turn-1", "digest": "digest-1", "outcome": "unknown",
            "time": None, "client_id": None, "index": None, "floor": 11,
        }
        assert len(state.operations("self", "notes")) == 1
    finally:
        state.close()


def test_resend_replaces_the_digest_of_an_operation_of_3_10_0(tmp_path):
    """The old digest identifies the operation, and the same sync stores the new one."""
    state = State.open("agent", home=tmp_path)
    try:
        state.record_unknown("self", "notes", "turn-1", "old", floor=4)
        with pytest.raises(StateError, match="operation already recorded$"):
            state.record_unknown("self", "notes", "turn-1", "new", floor=9, resend_after_absent=True, old_digest="old")
        state.record_outcome("self", "notes", "turn-1", "absent", time=3, client_id=2, index=1)
        for old_digest in (None, "other"):
            with pytest.raises(StateError, match="different digest"):
                state.record_unknown("self", "notes", "turn-1", "new", floor=9, resend_after_absent=True,
                                     old_digest=old_digest)
        with pytest.raises(StateError, match="operation already recorded$"):
            state.record_unknown("self", "notes", "turn-1", "new", floor=9, old_digest="old")
        assert state.operation("self", "notes", "turn-1")["digest"] == "old"
        state.record_unknown("self", "notes", "turn-1", "new", floor=9, resend_after_absent=True, old_digest="old")
        resent = {"op": "turn-1", "digest": "new", "outcome": "unknown", "time": None, "client_id": None,
                  "index": None, "floor": 9}
        assert state.operations("self", "notes") == [resent]
        written = json.loads(state.path.read_text(encoding="utf-8"))["contexts"]["self"]["notes"]["operations"]
        assert written == [{**resent, "deployment": DEPLOYMENT}]
    finally:
        state.close()


def test_resend_of_absent_does_not_exhaust_a_full_context(tmp_path):
    ops = [_op("turn-1", "absent", digest="same")]
    ops.extend(_op(f"u{index}") for index in range(MAX_OPERATIONS - 1))
    _seed(tmp_path, "agent", {("self", "notes"): ops})
    state = State.open("agent", home=tmp_path)
    try:
        state.record_unknown("self", "notes", "turn-1", "same", floor=8, resend_after_absent=True)
        names = [item["op"] for item in state.operations("self", "notes")]
        assert names.count("turn-1") == 1
        assert len(names) == MAX_OPERATIONS
        assert state.operation("self", "notes", "turn-1")["outcome"] == "unknown"
        assert state.operation("self", "notes", "turn-1")["floor"] == 8
        assert "u0" in names
    finally:
        state.close()


def test_record_outcome_is_final_and_keeps_a_recorded_time(tmp_path):
    state = State.open("agent", home=tmp_path)
    try:
        state.record_unknown("self", "notes", "turn-1", "digest-1", floor=1)
        state.record_outcome("self", "notes", "turn-1", "unknown", time=50, client_id=7)
        with pytest.raises(StateError):
            state.record_outcome("self", "notes", "turn-1", "unknown", time=None, client_id=7)
        with pytest.raises(StateError):
            state.record_outcome("self", "notes", "turn-1", "unknown", time=51, client_id=7)
        assert state.operation("self", "notes", "turn-1")["time"] == 50
        state.record_outcome("self", "notes", "turn-1", "durable", time=50, client_id=7)
        for outcome in ("absent", "landed", "unknown", "rejected"):
            with pytest.raises(StateError) as caught:
                state.record_outcome("self", "notes", "turn-1", outcome, time=50, client_id=7)
            assert "unknown" in caught.value.verdict
        assert state.operation("self", "notes", "turn-1")["outcome"] == "durable"
        state.record_unknown("self", "notes", "turn-2", "digest-2", floor=1)
        state.record_outcome("self", "notes", "turn-2", "landed", time=3, client_id=1)
        with pytest.raises(StateError):
            state.record_outcome("self", "notes", "turn-2", "absent", time=3, client_id=1)
        assert state.operation("self", "notes", "turn-2")["outcome"] == "landed"
    finally:
        state.close()


def test_recorded_index_cannot_change_while_the_outcome_is_unknown(tmp_path):
    state = State.open("agent", home=tmp_path)
    try:
        state.record_unknown("self", "notes", "turn-1", "digest-1", floor=1)
        state.record_outcome("self", "notes", "turn-1", "unknown", time=50, client_id=7, index=0)
        for index in (None, 1):
            with pytest.raises(StateError, match="recorded index cannot change"):
                state.record_outcome("self", "notes", "turn-1", "unknown", time=50, client_id=7, index=index)
        with pytest.raises(StateError, match="index is outside uint32"):
            state.record_outcome("self", "notes", "turn-1", "durable", time=50, client_id=7, index=1 << 32)
        assert state.operation("self", "notes", "turn-1")["index"] == 0
    finally:
        state.close()


def _write_state(home, text):
    directory = state_directory("team/planner", home)
    directory.mkdir(parents=True)
    os.chmod(directory, 0o700)
    path = directory / "state.json"
    path.write_text(text, encoding="utf-8")
    os.chmod(path, 0o600)
    return path


def test_a_state_file_of_3_10_0_is_kept_with_unknown_indexes(tmp_path):
    before = json.loads(data_3_10_0.STATE)
    assert before["version"] == 2
    path = _write_state(tmp_path, data_3_10_0.STATE)
    state = State.open("team/planner", home=tmp_path)
    try:
        state.bind(FAKE_DEPLOYMENT)
        operations = before["contexts"]["self"]["chronolog/notes"]["operations"]
        assert len(operations) == 19
        assert state.operations("self", "chronolog/notes") == [
            {**{key: value for key, value in item.items() if key != "deployment"}, "index": None}
            for item in operations]
        written = json.loads(path.read_text(encoding="utf-8"))
        assert written["version"] == 3
        assert written["frontiers"] == before["frontiers"]
        assert written["contexts"]["self"]["chronolog/notes"]["operations"] == [
            {**item, "index": None} for item in operations]
    finally:
        state.close()


def test_a_version_2_file_keeps_the_deployment_of_each_record(tmp_path):
    context = {"operations": [{"op": "o", "digest": "d", "outcome": "durable", "time": 1, "client_id": 2, "floor": 0,
                               "deployment": "mine"}],
               "processed": {"time": 4}, "deployment": "mine"}
    checkpoint = {"contexts": [{"agent": "self", "story": "notes", "position": {"time": 4}}], "deployment": "mine"}
    path = _write_state(tmp_path, json.dumps({
        "version": 2, "contexts": {"self": {"notes": context}},
        "frontiers": {"notes": {"value": 9, "seen_at": 1, "deployment": "mine"}}, "checkpoints": {"k": checkpoint}}))
    state = State.open("team/planner", home=tmp_path)
    try:
        state.bind("mine")
        assert state.operation("self", "notes", "o")["outcome"] == "durable"
        assert state.processed("self", "notes") == {"time": 4}
        assert state.frontier("notes") == {"value": 9, "seen_at": 1}
        assert state.checkpoint("k") == {"contexts": checkpoint["contexts"]}
        assert json.loads(path.read_text(encoding="utf-8"))["version"] == 3
    finally:
        state.close()


@pytest.mark.parametrize(("version", "change"), [
    (3, {"index": "1"}), (3, {"index": True}), (3, {"index": -1}), (3, {"index": 1 << 32}), (3, None),
    (2, {"index": 1}),
], ids=["text", "bool", "negative", "over uint32", "missing", "not in version 2"])
def test_a_bad_index_is_a_corrupt_file(tmp_path, version, change):
    operation = _op("turn-1")
    del operation["index"]
    operation.update(change or {})
    text = json.dumps({
        "version": version, "frontiers": {}, "checkpoints": {},
        "contexts": {"self": {"notes": {"operations": [operation], "processed": None, "deployment": None}}}})
    path = _write_state(tmp_path, text)
    with pytest.raises(StateError, match="corrupt"):
        State.open("team/planner", home=tmp_path)
    assert path.read_text(encoding="utf-8") == text


def test_close_rejects_later_reads_and_waits_for_an_in_flight_write(tmp_path):
    state = State.open("agent", home=tmp_path)
    state.record_unknown("self", "notes", "op-1", "digest-1", floor=1)
    state.close()
    assert state.writable is False
    with pytest.raises(StateError) as caught:
        state.operations("self", "notes")
    assert caught.value.verdict == "state is closed"

    holder = State.open("agent", home=tmp_path)
    entered = threading.Event()
    release = threading.Event()
    real_replace = os.replace

    def blocking_replace(src, dst):
        entered.set()
        assert release.wait(5)
        return real_replace(src, dst)

    original = os.replace
    os.replace = blocking_replace
    error = []

    def write():
        try:
            holder.record_unknown("self", "notes", "op-2", "digest-2", floor=2)
        except Exception as exc:
            error.append(exc)

    try:
        worker = threading.Thread(target=write)
        worker.start()
        assert entered.wait(5)
        closed = threading.Event()

        def shutdown():
            holder.close()
            closed.set()

        stopper = threading.Thread(target=shutdown)
        stopper.start()
        stopper.join(0.2)
        assert not closed.is_set()
        probe = textwrap.dedent(
            """
            import fcntl, os, sys
            fd = os.open(sys.argv[1], os.O_RDWR)
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                print("held")
            else:
                print("free")
            """
        )
        proc = subprocess.run(
            [sys.executable, "-c", probe, str(holder.directory / "lock")],
            check=False, capture_output=True, text=True,
        )
        release.set()
        stopper.join(5)
        worker.join(5)
        assert proc.returncode == 0
        assert proc.stdout.strip() == "held"
        assert closed.is_set()
        assert error == []
    finally:
        release.set()
        os.replace = original


def test_directory_fsync_failure_keeps_memory_with_the_renamed_file(tmp_path, monkeypatch):
    state = State.open("agent", home=tmp_path)
    real_fsync = os.fsync

    def fsync(fd):
        if stat.S_ISDIR(os.fstat(fd).st_mode):
            raise OSError(errno.EIO, "directory fsync failed")
        return real_fsync(fd)

    monkeypatch.setattr(os, "fsync", fsync)
    try:
        with pytest.raises(OSError) as caught:
            state.record_unknown("self", "notes", "op-1", "digest-1", floor=3)
        assert caught.value.errno == errno.EIO
        assert state.operation("self", "notes", "op-1")["floor"] == 3
    finally:
        state.close()
    again = State.open("agent", home=tmp_path)
    try:
        assert again.operation("self", "notes", "op-1")["digest"] == "digest-1"
    finally:
        again.close()


def test_short_write_reports_enospc_and_leaves_no_temp(tmp_path, monkeypatch):
    state = State.open("agent", home=tmp_path)
    state.record_unknown("self", "notes", "op-1", "digest-1", floor=1)

    def fail_write(fd, data):
        raise OSError(errno.ENOSPC, "no space")

    monkeypatch.setattr(os, "write", fail_write)
    try:
        with pytest.raises(OSError) as caught:
            state.record_unknown("self", "notes", "op-2", "digest-2", floor=2)
        assert caught.value.errno == errno.ENOSPC
        assert [item["op"] for item in state.operations("self", "notes")] == ["op-1"]
        leftovers = [name for name in os.listdir(state.directory) if name.startswith(".state-")]
        assert leftovers == []
    finally:
        state.close()


def test_private_directories_and_refusal_of_a_non_directory(tmp_path):
    home = tmp_path / "home"
    home.mkdir()
    os.chmod(home, 0o755)
    identity = state_directory("agent", home)
    identity.mkdir(parents=True)
    os.chmod(identity, 0o755)
    os.chmod(identity.parent, 0o755)
    state = State.open("agent", home=home)
    try:
        assert stat.S_IMODE(state.directory.stat().st_mode) == 0o700
        assert stat.S_IMODE((home / "mcp").stat().st_mode) == 0o700
        assert stat.S_IMODE(home.stat().st_mode) == 0o755
    finally:
        state.close()

    blocked = tmp_path / "blocked"
    blocked.mkdir()
    (blocked / "mcp").write_text("not a directory", encoding="utf-8")
    with pytest.raises(StateError) as caught:
        State.open("agent", home=blocked)
    assert "not a directory" in caught.value.verdict

    linked = tmp_path / "linked"
    real = linked / "real"
    real.mkdir(parents=True)
    (linked / "mcp").symlink_to(real)
    with pytest.raises(StateError) as caught:
        State.open("agent", home=linked)
    assert "symlink" in caught.value.verdict


def test_frontier_does_not_move_backward_and_defers_seen_at(tmp_path):
    state = State.open("agent", home=tmp_path)
    try:
        assert state.set_frontier("notes", 1000, seen_at=5) == {"value": 1000, "seen_at": 5}
        raw = state.path.read_bytes()
        assert state.set_frontier("notes", 40, seen_at=9) == {"value": 1000, "seen_at": 9}
        assert state.set_frontier("notes", 0, seen_at=12) == {"value": 1000, "seen_at": 12}
        assert state.path.read_bytes() == raw
        assert state.frontier("notes") == {"value": 1000, "seen_at": 12}
        state.record_unknown("self", "notes", "op-1", "digest-1", floor=1000)
        stored = json.loads(state.path.read_text(encoding="utf-8"))["frontiers"]["notes"]
        assert stored == {"value": 1000, "seen_at": 12, "deployment": DEPLOYMENT}
        assert state.set_frontier("notes", 1500, seen_at=20) == {"value": 1500, "seen_at": 20}
        stored = json.loads(state.path.read_text(encoding="utf-8"))["frontiers"]["notes"]
        assert stored == {"value": 1500, "seen_at": 20, "deployment": DEPLOYMENT}
    finally:
        state.close()


def test_deleted_lock_refuses_the_next_write(tmp_path):
    state = State.open("agent", home=tmp_path)
    try:
        os.unlink(state.directory / "lock")
        with pytest.raises(StateError) as caught:
            state.record_unknown("self", "notes", "op-1", "digest-1", floor=1)
        assert "lock" in caught.value.verdict
        assert state.operation("self", "notes", "op-1") is None
    finally:
        state.close()


def test_forked_child_cannot_write_the_inherited_state(tmp_path):
    script = textwrap.dedent(
        """
        import os, sys
        from chronomcp.state import State, StateError
        state = State.open(sys.argv[2], home=sys.argv[1])
        state.bind("deployment:test")
        pid = os.fork()
        if pid == 0:
            try:
                state.record_unknown("self", "notes", "child", "digest", 1)
            except StateError as error:
                os._exit(0 if "closed" in error.verdict else 3)
            os._exit(4)
        _pid, status = os.waitpid(pid, 0)
        if os.waitstatus_to_exitcode(status) != 0:
            raise SystemExit("child wrote")
        state.record_unknown("self", "notes", "parent", "digest", 1)
        state.close()
        """
    )
    proc = subprocess.run([sys.executable, "-c", script, str(tmp_path), "agent"], check=False)
    assert proc.returncode == 0
    state = State.open("agent", home=tmp_path)
    try:
        assert [item["op"] for item in state.operations("self", "notes")] == ["parent"]
    finally:
        state.close()


def test_checkpoint_id_is_required_and_values_stay_in_uint64(tmp_path):
    state = State.open("agent", home=tmp_path)
    try:
        with pytest.raises(TypeError):
            state.save_checkpoint([{"agent": "self", "story": "notes", "position": {"n": 1}}])
        state.record_unknown("self", "notes", "op-1", "digest-1", floor=1)
        with pytest.raises(StateError):
            state.record_outcome("self", "notes", "op-1", "durable", time=-1, client_id=1)
        with pytest.raises(StateError):
            state.record_outcome("self", "notes", "op-1", "durable", time=1 << 64, client_id=1)
        with pytest.raises(StateError):
            state.set_processed("self", "notes", {"n": float("nan")})
    finally:
        state.close()


def test_io_error_is_not_called_corrupt_and_stale_temps_are_removed(tmp_path):
    state = State.open("agent", home=tmp_path)
    directory = state.directory
    path = state.path
    state.record_unknown("agent", "story", "op-1", "digest-1", 1)
    state.close()
    stale = directory / ".state-crash.tmp"
    stale.write_text("leftover", encoding="utf-8")
    path.unlink()
    path.mkdir()
    with pytest.raises(StateError) as caught:
        State.open("agent", home=tmp_path)
    assert "I/O" in caught.value.verdict
    assert "corrupt" not in caught.value.verdict
    path.rmdir()
    reopened = State.open("agent", home=tmp_path)
    try:
        assert not stale.exists()
    finally:
        reopened.close()


def _mode(path):
    return stat.S_IMODE(path.stat().st_mode)


def test_fresh_home_without_local_state_is_created(tmp_path, monkeypatch):
    user_home = tmp_path / "user"
    user_home.mkdir()
    os.chmod(user_home, 0o755)
    monkeypatch.setenv("HOME", str(user_home))
    monkeypatch.delenv("CHRONOLOG_HOME", raising=False)
    monkeypatch.delenv("XDG_STATE_HOME", raising=False)
    state = State.open("agent")
    try:
        home = user_home / ".local" / "state" / "chronolog"
        assert state.directory == home / "mcp" / identity_hash("agent")
        assert _mode(home) == 0o700
        assert _mode(home / "mcp") == 0o700
        assert _mode(state.directory) == 0o700
        assert _mode(user_home) == 0o755
    finally:
        state.close()


def test_nested_chronolog_home_with_missing_parents_is_created(tmp_path, monkeypatch):
    existing = tmp_path / "existing"
    existing.mkdir()
    os.chmod(existing, 0o755)
    home = existing / "a" / "b" / "c"
    monkeypatch.setenv("CHRONOLOG_HOME", str(home))
    state = State.open("agent")
    try:
        assert _mode(home) == 0o700
        assert _mode(state.directory) == 0o700
        assert _mode(existing) == 0o755
    finally:
        state.close()


@pytest.mark.parametrize("tail", [("home",), ("sub", "home")])
def test_non_directory_ancestor_is_refused(tmp_path, tail):
    blocker = tmp_path / "file"
    blocker.write_text("not a directory", encoding="utf-8")
    with pytest.raises(StateError) as caught:
        State.open("agent", home=blocker.joinpath(*tail))
    assert "could not be created" in caught.value.verdict


@pytest.mark.parametrize("call", ["pwrite", "ftruncate", "fsync", "fdopen"])
def test_failed_pid_write_releases_the_lock(tmp_path, monkeypatch, call):
    def fail(*args, **kwargs):
        raise OSError(errno.ENOSPC, "no space")

    with monkeypatch.context() as patched:
        patched.setattr(os, call, fail)
        with pytest.raises(OSError):
            State.open("agent", home=tmp_path)
    fd = os.open(state_directory("agent", tmp_path) / "lock", os.O_RDWR)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    finally:
        os.close(fd)


def test_close_drops_the_flock_before_the_open_guard(tmp_path):
    state = State.open("agent", home=tmp_path)
    handle = state._lock_handle
    guarded = []

    class Handle:
        def close(self):
            guarded.append(state_module._OPEN_GUARD.locked())
            handle.close()

    state._lock_handle = Handle()
    state.close()
    assert guarded == [True]


@pytest.mark.parametrize("renamed", [False, True])
def test_close_error_during_a_write_is_raised(tmp_path, monkeypatch, renamed):
    state = State.open("agent", home=tmp_path)
    real_close = os.close

    def close(fd):
        is_directory = stat.S_ISDIR(os.fstat(fd).st_mode)
        real_close(fd)
        if is_directory == renamed:
            raise OSError(errno.EIO, "close failed")

    try:
        with monkeypatch.context() as patched:
            patched.setattr(os, "close", close)
            with pytest.raises(OSError) as caught:
                state.record_unknown("self", "notes", "op-1", "digest-1", floor=1)
        assert caught.value.errno == errno.EIO
        assert (state.operation("self", "notes", "op-1") is not None) == renamed
        assert state.path.exists() == renamed
        assert [name for name in os.listdir(state.directory) if name.startswith(".state-")] == []
    finally:
        state.close()


def test_reader_reports_a_stat_failure_as_io_error(tmp_path, monkeypatch):
    holder = State.open("agent", home=tmp_path)
    reader = State.open("agent", home=tmp_path)
    real_lstat = os.lstat

    def lstat(path, *args, **kwargs):
        if os.fspath(path) == os.fspath(reader.path):
            raise PermissionError(errno.EACCES, "Permission denied")
        return real_lstat(path, *args, **kwargs)

    try:
        with monkeypatch.context() as patched:
            patched.setattr(os, "lstat", lstat)
            with pytest.raises(StateError) as caught:
                reader.operations("self", "notes")
        assert "I/O" in caught.value.verdict
    finally:
        reader.close()
        holder.close()


def test_frontier_seen_at_does_not_move_backward(tmp_path):
    state = State.open("agent", home=tmp_path)
    try:
        state.set_frontier("notes", 1000, seen_at=50)
        assert state.set_frontier("notes", 900, seen_at=40) == {"value": 1000, "seen_at": 50}
        assert state.set_frontier("notes", 2000, seen_at=30) == {"value": 2000, "seen_at": 50}
        assert state.frontier("notes") == {"value": 2000, "seen_at": 50}
    finally:
        state.close()


def test_fsync_syncs_existing_state_without_adding_records(tmp_path, monkeypatch):
    state = State.open("agent", home=tmp_path)
    try:
        state.record_unknown("self", "notes", "op-1", "digest-1", floor=1)
        before_bytes = state.path.read_bytes()
        before_ino = os.lstat(state.path).st_ino
        synced_kinds = []
        real_fsync = os.fsync

        def spy_fsync(fd):
            mode = os.fstat(fd).st_mode
            synced_kinds.append("dir" if stat.S_ISDIR(mode) else "file")
            real_fsync(fd)

        monkeypatch.setattr(os, "fsync", spy_fsync)
        state.fsync()
        assert synced_kinds == ["file", "dir"]
        assert state.path.read_bytes() == before_bytes
        assert os.lstat(state.path).st_ino == before_ino
    finally:
        state.close()


def test_fsync_persists_in_memory_frontier_seen_at_and_refuses_read_only(tmp_path):
    holder = State.open("agent", home=tmp_path)
    reader = State.open("agent", home=tmp_path)
    try:
        holder.set_frontier("notes", 1000, seen_at=50)
        holder.set_frontier("notes", 1000, seen_at=99)
        assert reader.frontier("notes") == {"value": 1000, "seen_at": 50}
        holder.fsync()
        assert reader.frontier("notes") == {"value": 1000, "seen_at": 99}
        with pytest.raises(StateError):
            reader.fsync()
    finally:
        reader.close()
        holder.close()


def test_permanently_unknown_persists_stays_uncapped_and_can_still_resolve(tmp_path):
    state = State.open("agent", home=tmp_path)
    try:
        state.record_unknown("self", "notes", "op-1", "digest-1", floor=10)
        state.record_outcome("self", "notes", "op-1", "unknown", time=42, client_id=7)
        perm = state.record_outcome("self", "notes", "op-1", "permanently_unknown", time=42, client_id=7)
        assert perm["outcome"] == "permanently_unknown"
        assert state.unresolved("self", "notes") == []
        assert state.permanently_unknown("self", "notes") == ["op-1"]
        with pytest.raises(StateError):
            state.record_outcome("self", "notes", "op-1", "permanently_unknown", time=99, client_id=7)
        with pytest.raises(StateError):
            state.record_outcome("self", "notes", "op-1", "permanently_unknown", time=None, client_id=7)
    finally:
        state.close()

    reopened = State.open("agent", home=tmp_path)
    try:
        assert reopened.operation("self", "notes", "op-1")["outcome"] == "permanently_unknown"
        assert reopened.unresolved("self", "notes") == []
        assert reopened.permanently_unknown("self", "notes") == ["op-1"]
        resolved = reopened.record_outcome("self", "notes", "op-1", "landed", time=42, client_id=7)
        assert resolved["outcome"] == "landed"
        assert reopened.permanently_unknown("self", "notes") == []
        with pytest.raises(StateError):
            reopened.record_outcome("self", "notes", "op-1", "permanently_unknown", time=42, client_id=7)
    finally:
        reopened.close()


def test_cap_never_drops_permanently_unknown_operations(tmp_path):
    ops = [_op(f"p{index}", "permanently_unknown") for index in range(MAX_OPERATIONS)]
    _seed(tmp_path, "agent", {("self", "notes"): ops})
    state = State.open("agent", home=tmp_path)
    try:
        assert len(state.permanently_unknown("self", "notes")) == MAX_OPERATIONS
        with pytest.raises(StateError) as caught:
            state.record_unknown("self", "notes", "overflow", "digest", floor=1)
        assert caught.value.verdict == "resource_exhausted"
        assert state.operation("self", "notes", "overflow") is None
    finally:
        state.close()


def test_record_outcome_directory_fsync_failure_leaves_outcome_unconfirmed(tmp_path, monkeypatch):
    state = State.open("agent", home=tmp_path)
    try:
        state.record_unknown("self", "notes", "op-1", "digest-1", floor=5)
        real_fsync = os.fsync
        replaced = []
        real_replace = os.replace

        def spy_replace(src, dst):
            replaced.append((src, dst))
            return real_replace(src, dst)

        def fail_dir_fsync(fd):
            if stat.S_ISDIR(os.fstat(fd).st_mode):
                raise OSError(errno.EIO, "directory fsync failed")
            return real_fsync(fd)

        monkeypatch.setattr(os, "replace", spy_replace)
        monkeypatch.setattr(os, "fsync", fail_dir_fsync)
        with pytest.raises(OSError) as caught:
            state.record_outcome("self", "notes", "op-1", "durable", time=100, client_id=1)
        assert caught.value.errno == errno.EIO
        assert len(replaced) == 1
        # Directory fsync failed after os.replace: outcome must remain unconfirmed in memory.
        assert state.operation("self", "notes", "op-1")["outcome"] == "unknown"
        assert state.unresolved("self", "notes") == ["op-1"]

        # Once directory fsync succeeds, recording the outcome publishes it cleanly.
        monkeypatch.setattr(os, "fsync", real_fsync)
        confirmed = state.record_outcome("self", "notes", "op-1", "durable", time=100, client_id=1)
        assert confirmed["outcome"] == "durable"
        assert state.operation("self", "notes", "op-1")["outcome"] == "durable"
        assert state.unresolved("self", "notes") == []
    finally:
        state.close()


def test_reopen_after_directory_fsync_failure_confirms_before_publishing(tmp_path, monkeypatch):
    """A renamed outcome stays unconfirmed until the reopened file and directory are synced."""
    state = State.open("agent", home=tmp_path)
    try:
        state.record_unknown("self", "notes", "op-1", "digest-1", floor=5)
        real_fsync = os.fsync

        def fail_dir_fsync(fd):
            if stat.S_ISDIR(os.fstat(fd).st_mode):
                raise OSError(errno.EIO, "directory fsync failed")
            return real_fsync(fd)

        monkeypatch.setattr(os, "fsync", fail_dir_fsync)
        with pytest.raises(OSError):
            state.record_outcome("self", "notes", "op-1", "durable", time=100, client_id=1)
        assert state.operation("self", "notes", "op-1")["outcome"] == "unknown"
    finally:
        state.close()

    reopened = State.open("agent", home=tmp_path)
    try:
        # Directory fsync is still failing: the visible file must not publish durable.
        assert reopened.operation("self", "notes", "op-1")["outcome"] == "unknown"
        assert reopened.unresolved("self", "notes") == ["op-1"]
        monkeypatch.setattr(os, "fsync", real_fsync)
        assert reopened.operation("self", "notes", "op-1")["outcome"] == "durable"
        assert reopened.unresolved("self", "notes") == []
    finally:
        reopened.close()


def test_close_during_read_does_not_publish_unconfirmed_durable(tmp_path, monkeypatch):
    """close() overlapping a public read must not reveal an unsynced durable outcome."""
    state = State.open("agent", home=tmp_path)
    try:
        state.record_unknown("self", "notes", "op-1", "digest-1", floor=5)
        real_fsync = os.fsync

        def fail_dir_fsync(fd):
            if stat.S_ISDIR(os.fstat(fd).st_mode):
                raise OSError(errno.EIO, "directory fsync failed")
            return real_fsync(fd)

        monkeypatch.setattr(os, "fsync", fail_dir_fsync)
        with pytest.raises(OSError):
            state.record_outcome("self", "notes", "op-1", "durable", time=100, client_id=1)
    finally:
        state.close()

    reopened = State.open("agent", home=tmp_path)
    closers: list[threading.Thread] = []
    real_public = state_module._public_op

    def public_then_close(item):
        thread = threading.Thread(target=reopened.close)
        closers.append(thread)
        thread.start()
        thread.join(timeout=0.2)
        return real_public(item)

    monkeypatch.setattr(state_module, "_public_op", public_then_close)
    try:
        seen = reopened.operation("self", "notes", "op-1")
        assert seen is not None and seen["outcome"] == "unknown"
    finally:
        for thread in closers:
            thread.join(timeout=2)
        if not reopened._closed:
            reopened.close()


def test_open_confirmation_does_not_hold_the_process_guard(tmp_path, monkeypatch):
    """Confirming one identity must not stall another identity's open on the process guard."""
    holder = State.open("agent-a", home=tmp_path)
    try:
        holder.record_unknown("self", "notes", "op-1", "digest-1", floor=1)
    finally:
        holder.close()

    real_fsync = os.fsync
    entered = threading.Event()
    release = threading.Event()

    def slow_dir_fsync(fd):
        if stat.S_ISDIR(os.fstat(fd).st_mode):
            entered.set()
            assert release.wait(timeout=2)
        return real_fsync(fd)

    monkeypatch.setattr(os, "fsync", slow_dir_fsync)
    opened: list[State] = []

    def open_a():
        opened.append(State.open("agent-a", home=tmp_path))

    thread_a = threading.Thread(target=open_a)
    thread_a.start()
    assert entered.wait(timeout=2)
    other: list[State] = []
    done = threading.Event()

    def open_b():
        other.append(State.open("agent-b", home=tmp_path))
        done.set()

    thread_b = threading.Thread(target=open_b)
    thread_b.start()
    try:
        assert done.wait(timeout=0.3)
    finally:
        release.set()
        thread_a.join(timeout=2)
        thread_b.join(timeout=2)
        for item in opened + other:
            item.close()


def _fail_dir_fsync(monkeypatch):
    """Every directory fsync fails until the returned function restores it."""
    real_fsync = os.fsync

    def fail(fd):
        if stat.S_ISDIR(os.fstat(fd).st_mode):
            raise OSError(errno.EIO, "directory fsync failed")
        return real_fsync(fd)

    monkeypatch.setattr(os, "fsync", fail)
    return lambda: monkeypatch.setattr(os, "fsync", real_fsync)


def _reopened_unconfirmed(tmp_path, monkeypatch, outcome="durable"):
    """A writable state holding one final outcome that this process has not synced."""
    _seed(tmp_path, "agent", {("self", "notes"): [_op("op-1", outcome, time=100, client_id=1)]})
    restore = _fail_dir_fsync(monkeypatch)
    state = State.open("agent", home=tmp_path)
    assert state.operation("self", "notes", "op-1")["outcome"] == "unknown"
    return state, restore


def _stored(state):
    return json.loads(state.path.read_text(encoding="utf-8"))


def _raise_oserror(call, *args, **kwargs):
    with pytest.raises(OSError):
        call(*args, **kwargs)


@pytest.mark.parametrize("mutate", [
    lambda s: _raise_oserror(s.set_frontier, "notes", 5000, 9),
    lambda s: _raise_oserror(s.record_unknown, "self", "notes", "op-2", "digest-2", 3),
    lambda s: _raise_oserror(s.set_processed, "self", "notes", [1]),
    lambda s: _raise_oserror(s.save_checkpoint, [], "k1.x"),
    lambda s: _raise_oserror(s.fsync),
], ids=["frontier", "record_unknown", "processed", "checkpoint", "fsync"])
def test_unconfirmed_outcome_is_confirmed_after_any_failed_mutation(tmp_path, monkeypatch, mutate):
    """A mutation whose directory sync failed must not stop later reads from confirming the outcome."""
    state, restore = _reopened_unconfirmed(tmp_path, monkeypatch)
    try:
        mutate(state)
        assert state.operation("self", "notes", "op-1")["outcome"] == "unknown"
        restore()
        assert state.operation("self", "notes", "op-1")["outcome"] == "durable"
        assert "op-1" not in state.unresolved("self", "notes")
        by_op = {item["op"]: item for item in _stored(state)["contexts"]["self"]["notes"]["operations"]}
        assert by_op["op-1"]["outcome"] == "durable"
        assert ("op-2" in by_op) == (state.operation("self", "notes", "op-2") is not None)
    finally:
        state.close()


def test_failed_outcome_write_while_unconfirmed_stays_unknown_and_confirms_the_rest(tmp_path, monkeypatch):
    """The failed outcome is not published by the confirmation that follows it."""
    _seed(tmp_path, "agent", {("self", "notes"): [_op("op-1", "durable", time=1, client_id=1), _op("op-2")]})
    restore = _fail_dir_fsync(monkeypatch)
    state = State.open("agent", home=tmp_path)
    try:
        with pytest.raises(OSError):
            state.record_outcome("self", "notes", "op-2", "landed", time=7, client_id=1)
        restore()
        assert [item["outcome"] for item in state.operations("self", "notes")] == ["durable", "unknown"]
        # The renamed file said landed. Confirmation puts the authoritative document back.
        on_disk = _stored(state)["contexts"]["self"]["notes"]["operations"]
        assert [item["outcome"] for item in on_disk] == ["durable", "unknown"]
    finally:
        state.close()


def test_loaded_file_that_disappears_before_confirmation_is_not_an_empty_state(tmp_path, monkeypatch):
    state, restore = _reopened_unconfirmed(tmp_path, monkeypatch)
    try:
        os.unlink(state.path)
        # The directory still cannot be synced: no outcome may be published.
        assert state.operation("self", "notes", "op-1")["outcome"] == "unknown"
        assert state.unresolved("self", "notes") == ["op-1"]
        if state.path.exists():
            os.unlink(state.path)
        restore()
        synced = []
        real_fsync = os.fsync
        monkeypatch.setattr(os, "fsync", lambda fd: (synced.append(stat.S_ISDIR(os.fstat(fd).st_mode)),
                                                     real_fsync(fd))[1])
        assert state.operation("self", "notes", "op-1")["outcome"] == "durable"
        assert synced == [False, True]
        assert _stored(state)["contexts"]["self"]["notes"]["operations"][0]["outcome"] == "durable"
    finally:
        state.close()


def test_file_that_disappears_between_load_and_the_open_confirmation(tmp_path, monkeypatch):
    path = _seed(tmp_path, "agent", {("self", "notes"): [_op("op-1", "durable", time=100, client_id=1)]})
    real_init = State.__init__

    def init_then_unlink(self, *args, **kwargs):
        real_init(self, *args, **kwargs)
        os.unlink(path)

    monkeypatch.setattr(State, "__init__", init_then_unlink)
    state = State.open("agent", home=tmp_path)
    try:
        assert state.operation("self", "notes", "op-1")["outcome"] == "durable"
        assert _stored(state)["contexts"]["self"]["notes"]["operations"][0]["outcome"] == "durable"
    finally:
        state.close()


def test_confirmation_rewrites_the_document_before_it_trusts_the_file(tmp_path, monkeypatch):
    """A second fsync after a failed one can succeed without the data on disk, so each retry writes again."""
    state, restore = _reopened_unconfirmed(tmp_path, monkeypatch)
    try:
        restore()
        replaced = []
        real_replace = os.replace
        monkeypatch.setattr(os, "replace", lambda src, dst: (replaced.append(dst), real_replace(src, dst))[1])
        assert state.operation("self", "notes", "op-1")["outcome"] == "durable"
        assert len(replaced) == 1
        state.operation("self", "notes", "op-1")
        assert len(replaced) == 1
    finally:
        state.close()


def test_confirmation_that_fails_before_the_rename_stays_unconfirmed(tmp_path, monkeypatch):
    path = _seed(tmp_path, "agent", {("self", "notes"): [_op("op-1", "durable", time=100, client_id=1)]})
    before = path.read_bytes()
    real_replace = os.replace

    def fail_replace(src, dst):
        raise OSError(errno.ENOSPC, "no space")

    monkeypatch.setattr(os, "replace", fail_replace)
    state = State.open("agent", home=tmp_path)
    try:
        assert state.operation("self", "notes", "op-1")["outcome"] == "unknown"
        assert path.read_bytes() == before
        monkeypatch.setattr(os, "replace", real_replace)
        assert state.operation("self", "notes", "op-1")["outcome"] == "durable"
    finally:
        state.close()


def test_masked_outcome_is_flagged_and_a_real_unknown_is_not(tmp_path, monkeypatch):
    _seed(tmp_path, "agent", {("self", "notes"): [_op("op-1", "absent"), _op("op-2")]})
    restore = _fail_dir_fsync(monkeypatch)
    state = State.open("agent", home=tmp_path)
    try:
        masked, real = state.operations("self", "notes")
        assert masked["outcome"] == "unknown" and masked["unconfirmed"] is True
        assert real["outcome"] == "unknown" and "unconfirmed" not in real
        restore()
        confirmed = state.operation("self", "notes", "op-1")
        assert confirmed["outcome"] == "absent" and "unconfirmed" not in confirmed
    finally:
        state.close()


def test_failed_fsync_is_retried_by_writing_the_document_again(tmp_path, monkeypatch):
    state = State.open("agent", home=tmp_path)
    try:
        state.record_unknown("self", "notes", "op-1", "digest-1", floor=1)
        state.record_outcome("self", "notes", "op-1", "durable", time=5, client_id=1)
        restore = _fail_dir_fsync(monkeypatch)
        with pytest.raises((OSError, StateError)):
            state.fsync()
        # The outcome was synced before this failure, so it stays published.
        assert state.operation("self", "notes", "op-1")["outcome"] == "durable"
        restore()
        replaced = []
        real_replace = os.replace
        monkeypatch.setattr(os, "replace", lambda src, dst: (replaced.append(dst), real_replace(src, dst))[1])
        state.fsync()
        assert len(replaced) == 1
        inode = os.lstat(state.path).st_ino
        state.fsync()
        assert len(replaced) == 1 and os.lstat(state.path).st_ino == inode
    finally:
        state.close()


def test_fsync_writes_back_a_synced_file_that_disappeared(tmp_path):
    state = State.open("agent", home=tmp_path)
    try:
        state.fsync()
        assert not state.path.exists()
        state.record_unknown("self", "notes", "op-1", "digest-1", floor=1)
        os.unlink(state.path)
        state.fsync()
        assert _stored(state)["contexts"]["self"]["notes"]["operations"][0]["op"] == "op-1"
    finally:
        state.close()


@pytest.mark.parametrize("recoverable", [True, False], ids=["rewritten", "rewrite_fails_first"])
def test_fsync_rewrites_a_file_that_disappears_as_it_is_opened(tmp_path, monkeypatch, recoverable):
    """The file is there when fsync starts and gone at the open. Syncing only the directory is not enough."""
    state = State.open("agent", home=tmp_path)
    try:
        state.record_unknown("self", "notes", "op-1", "digest-1", floor=1)
        state.record_outcome("self", "notes", "op-1", "durable", time=5, client_id=1)
        real_open, real_replace = os.open, os.replace

        def open_after_unlink(path, flags, *args, **kwargs):
            if os.fspath(path) == os.fspath(state.path) and state.path.exists():
                os.unlink(state.path)
            return real_open(path, flags, *args, **kwargs)

        def fail_replace(src, dst):
            raise OSError(errno.ENOSPC, "no space")

        monkeypatch.setattr(os, "open", open_after_unlink)
        if not recoverable:
            monkeypatch.setattr(os, "replace", fail_replace)
            with pytest.raises(OSError):
                state.fsync()
            monkeypatch.setattr(os, "replace", real_replace)
        state.fsync()
        monkeypatch.setattr(os, "open", real_open)
        assert _stored(state)["contexts"]["self"]["notes"]["operations"][0]["outcome"] == "durable"
    finally:
        state.close()
