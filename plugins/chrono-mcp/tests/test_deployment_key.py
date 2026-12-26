"""Recovery state is tagged with the deployment it was made against, and never reused across one."""
from __future__ import annotations

import asyncio
import concurrent.futures
import json
import os
import pathlib
import stat
import subprocess

import pytest

from chronomcp.instance import Instance
from chronomcp.server import ChronologApp
from chronomcp.state import FOREIGN_OPERATION, State, state_directory
from tests.fake_backend import FakeBackend, FakeCluster

IDENTITY = "writer-a"


def _run(coro):
    return asyncio.run(asyncio.wait_for(coro, timeout=15.0))


def _loads(raw: str) -> dict:
    return json.loads(raw)


ID_A, ID_B = "a" * 32, "b" * 32
DEPLOY_LOCAL = pathlib.Path(__file__).resolve().parents[3] / "tools" / "deploy" / "deploy_local.sh"


def _deployment_id(work: pathlib.Path, value: str | None) -> pathlib.Path:
    """``visor/deployment-id`` as deploy_local.sh leaves it. None: no file, as after --clean."""
    path = work / "visor" / "deployment-id"
    if path.exists() or path.is_symlink():
        path.unlink()
    if value is not None:
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(value + "\n")
        os.chmod(path, 0o600)
    return path


class _Leased:
    """The work directory's own deployment: claim always takes the lease. The id is read by the real
    ``Instance.deployment_id``."""

    def __init__(self, work: pathlib.Path):
        self.work_dir = work
        self.identity = IDENTITY
        self.lease_error = None
        self._lease = None
        self._real = Instance(work, IDENTITY)

    @property
    def lease(self):
        return self._lease

    def deployment_id(self):
        return self._real.deployment_id()

    def claim(self, _portal):
        self._lease = "lease-a.json"
        return True

    def attach(self):
        self._lease = "lease-a.json"
        return True

    def release(self):
        self._lease = None

    def detach(self):
        self._lease = None


def _app(home, cluster, *, work=None):
    app = ChronologApp(FakeBackend(cluster), identity=IDENTITY, chronicle="chronolog", home=home,
                       idle_close_s=0.0, work_dir=None if work is None else str(work))
    if work is not None:
        app._instance = _Leased(work)
    return app


async def _remember(app, op, text="one"):
    opened = _loads(await app.context_open(name="notes", create=True))
    body = _loads(await app.context_remember(
        session_handle=opened["session_handle"], operation_id=op, content=text))
    return opened, body


def _stop(app):
    _run(app.shutdown())


def test_a_retry_against_another_deployment_gets_conflict_and_writes_nothing(tmp_path):
    first_cluster = FakeCluster(portal="ofi+tcp://127.0.0.1:5555/55")
    first = _app(tmp_path, first_cluster)
    _opened, stored = _run(_remember(first, "op-1"))
    assert stored["stored"] == "durable"
    assert first.deployment == "portal:ofi+tcp://127.0.0.1:5555/55"
    unresolved = first.state.record_unknown("self", "chronolog/notes", "op-u", "digest-u", 0)
    assert unresolved["outcome"] == "unknown"
    _stop(first)

    # Another deployment, the same identity and state directory.
    second_cluster = FakeCluster(portal="ofi+tcp://127.0.0.2:5555/55")
    second = _app(tmp_path, second_cluster)

    async def scenario():
        opened, retry = await _remember(second, "op-1")
        reconciled = _loads(await second.context_reconcile(opened["session_handle"], ["op-1", "op-u"]))
        status = _loads(await second.context_status())
        fresh = _loads(await second.context_remember(
            session_handle=opened["session_handle"], operation_id="op-2", content="two"))
        return opened, retry, reconciled, status, fresh

    opened, retry, reconciled, status, fresh = _run(scenario())
    assert retry["verdict"] == "conflict"
    assert retry["stored"] == "rejected"
    assert retry["receipt"] is None
    assert retry["message"] == FOREIGN_OPERATION
    assert second_cluster.write_calls == 1  # op-2 only
    # The first deployment's unresolved op is not this deployment's to reconcile.
    assert opened["unresolved_operation_ids"] == []
    reports = {item["operation_id"]: item for item in reconciled["operations"]}
    assert reports["op-1"]["reason"] == FOREIGN_OPERATION
    assert reports["op-u"]["reason"] == FOREIGN_OPERATION
    assert status["deployment"] == "portal:ofi+tcp://127.0.0.2:5555/55"
    assert fresh["stored"] == "durable"
    _stop(second)

    # Back on the first deployment, its saved receipt is returned again.
    again = _app(tmp_path, first_cluster)
    _opened, receipt = _run(_remember(again, "op-1"))
    assert receipt["stored"] == "durable" and receipt["receipt"] == stored["receipt"]
    assert first_cluster.write_calls == 1
    _stop(again)


def test_clean_in_the_same_work_dir_is_another_deployment(tmp_path):
    work = tmp_path / "work"
    _deployment_id(work, ID_A)
    cluster = FakeCluster()
    first = _app(tmp_path / "home", cluster, work=work)
    _opened, stored = _run(_remember(first, "op-1"))
    assert first.deployment == f"deployment:{ID_A}"
    assert stored["stored"] == "durable"
    _stop(first)

    # A restart keeps the id, so the receipt comes back.
    restarted = _app(tmp_path / "home", cluster, work=work)
    _opened, receipt = _run(_remember(restarted, "op-1"))
    assert receipt["stored"] == "durable" and receipt["receipt"] == stored["receipt"]
    _stop(restarted)

    # deploy_local.sh --clean deletes the id with the catalog; the next start makes a new one.
    _deployment_id(work, ID_B)
    cleaned_cluster = FakeCluster()
    cleaned = _app(tmp_path / "home", cleaned_cluster, work=work)
    _opened, retry = _run(_remember(cleaned, "op-1"))
    assert cleaned.deployment == f"deployment:{ID_B}"
    assert retry["verdict"] == "conflict" and retry["receipt"] is None
    assert cleaned_cluster.write_calls == 0
    _stop(cleaned)


def test_a_missing_or_bad_deployment_id_shares_no_key(tmp_path):
    work = tmp_path / "work"
    _deployment_id(work, None)
    cluster = FakeCluster()
    first = _app(tmp_path / "home", cluster, work=work)

    async def scenario():
        opened, stored = await _remember(first, "op-1")
        retry = _loads(await first.context_remember(
            session_handle=opened["session_handle"], operation_id="op-1", content="one"))
        return stored, retry

    stored, retry = _run(scenario())
    assert first.deployment.startswith("unknown:")
    # One connection keeps its key, so a retry on it still gets its receipt.
    assert retry["stored"] == "durable" and retry["receipt"] == stored["receipt"]
    _stop(first)

    # A file that holds no id counts as missing.
    _deployment_id(work, "not-an-id")
    second = _app(tmp_path / "home", cluster, work=work)
    _opened, again = _run(_remember(second, "op-1"))
    assert second.deployment.startswith("unknown:") and second.deployment != first.deployment
    assert again["verdict"] == "conflict" and again["receipt"] is None
    assert cluster.write_calls == 1
    _stop(second)


def test_a_version_1_state_file_is_from_an_unknown_deployment(tmp_path):
    directory = state_directory(IDENTITY, tmp_path)
    directory.mkdir(parents=True)
    os.chmod(directory, 0o700)
    durable = {"op": "op-1", "digest": "d", "outcome": "durable", "time": 5, "client_id": 1, "floor": 0}
    path = directory / "state.json"
    path.write_text(json.dumps({
        "version": 1,
        "contexts": {"self": {"chronolog/notes": {"operations": [durable], "processed": {"time": 4}}}},
        "frontiers": {"chronolog/notes": {"value": 9, "seen_at": 1}},
        "checkpoints": {"k-old": {"contexts": [
            {"agent": "self", "story": "chronolog/notes", "position": {"time": 4}}]}},
    }))
    os.chmod(path, 0o600)
    cluster = FakeCluster()
    app = _app(tmp_path, cluster)

    async def scenario():
        opened, retry = await _remember(app, "op-1")
        resumed = _loads(await app.context_open(name="notes", agent="reader", resume=True))
        at_checkpoint = _loads(await app.context_open(name="notes", agent="other", checkpoint_id="k-old"))
        return opened, retry, resumed, at_checkpoint

    opened, retry, resumed, at_checkpoint = _run(scenario())
    assert retry["verdict"] == "conflict" and retry["receipt"] is None
    assert cluster.write_calls == 0
    assert opened["processed"] is None and resumed["processed"] is None
    assert at_checkpoint["verdict"] == "invalid_argument"
    assert "another deployment" in at_checkpoint["message"]
    # The old frontier was ignored; the open stored this deployment's own.
    assert app.state.frontier("chronolog/notes")["value"] != 9
    _stop(app)
    written = json.loads(path.read_text())
    assert written["version"] == 3
    kept = written["contexts"]["self"]["chronolog/notes"]["operations"][0]
    assert kept == dict(durable, index=None, deployment=None)
    assert written["checkpoints"]["k-old"]["deployment"] is None
    assert written["frontiers"]["chronolog/notes"]["deployment"] == "portal:ofi+tcp://fake:5555/55"


def _seed_version_1(home) -> pathlib.Path:
    """A version 1 file: a durable op-1 and checkpoint k-old, every record with a null key."""
    directory = state_directory(IDENTITY, home)
    directory.mkdir(parents=True)
    os.chmod(directory, 0o700)
    durable = {"op": "op-1", "digest": "d", "outcome": "durable", "time": 5, "client_id": 1, "floor": 0}
    path = directory / "state.json"
    path.write_text(json.dumps({
        "version": 1,
        "contexts": {"self": {"chronolog/notes": {"operations": [durable], "processed": {"time": 4}}}},
        "frontiers": {},
        "checkpoints": {"k-old": {"contexts": [
            {"agent": "self", "story": "chronolog/notes", "position": {"time": 17}}]}},
    }))
    os.chmod(path, 0o600)
    return path


def test_an_unbound_state_matches_no_saved_record(tmp_path):
    _seed_version_1(tmp_path)
    state = State.open(IDENTITY, home=tmp_path)
    try:
        assert state.deployment is None
        assert state.operation("self", "chronolog/notes", "op-1") is None
        assert state.operations("self", "chronolog/notes") == []
        assert state.processed("self", "chronolog/notes") is None
        assert state.checkpoint("k-old") is None
        assert state.foreign_checkpoint("k-old")
    finally:
        state.close()


def test_no_tool_runs_between_the_connection_and_the_deployment_bind(tmp_path):
    """A second tool that arrives while the first is connecting waits for the key, so it cannot
    match a version 1 record (null key) while the server's key is still unbound."""
    import threading

    _seed_version_1(tmp_path)
    work = tmp_path / "work"
    _deployment_id(work, ID_A)
    cluster = FakeCluster()
    app = _app(tmp_path, cluster, work=work)
    reading = threading.Event()
    release = threading.Event()
    read_id = app._instance.deployment_id

    def slow_id():
        # The backend is connected by now; the key is not bound yet.
        reading.set()
        assert release.wait(10)
        return read_id()

    app._instance.deployment_id = slow_id

    async def scenario():
        first = asyncio.ensure_future(app.context_open(name="notes", create=True))
        assert await asyncio.to_thread(reading.wait, 10)
        assert app.backend.state == "connected" and app.deployment is None
        second = asyncio.ensure_future(
            app.context_open(name="notes", agent="other", checkpoint_id="k-old"))
        await asyncio.sleep(0.2)
        waited = not second.done()
        release.set()
        return _loads(await first), _loads(await second), waited

    first, second, waited = _run(scenario())
    assert waited
    assert first["verdict"] == "open" and first["processed"] is None
    assert second["verdict"] == "invalid_argument" and second["session_handle"] is None
    assert "another deployment" in second["message"]
    assert app.deployment == f"deployment:{ID_A}"
    _stop(app)


@pytest.mark.parametrize("slot", ["held", "freed"])
def test_a_reconcile_that_cannot_take_the_slot_still_names_a_foreign_id(tmp_path, slot):
    """While a write holds the slot ("blocked behind"), or once it frees it as the wait ends
    ("timed out waiting behind"), an id recorded under another key still reports that key."""
    import time

    cluster = FakeCluster()
    app = ChronologApp(FakeBackend(cluster), identity=IDENTITY, chronicle="chronolog", home=tmp_path,
                       idle_close_s=0.0, timeout_s=0.1)
    app.state.bind("portal:another")
    app.state.record_unknown("self", "chronolog/notes", "op-foreign", "digest-f", 0)
    if slot == "freed":
        real_view = app.state.operations_view

        def view_with_the_slot_free(agent, story, ids, observe=None):
            return real_view(agent, story, ids, None if observe is None else (lambda: None))

        app.state.operations_view = view_with_the_slot_free

    async def scenario():
        handle = _loads(await app.context_open(name="notes", create=True))["session_handle"]
        cluster.gate_writes()
        try:
            slow = _loads(await app.context_remember(
                session_handle=handle, operation_id="op-slow", content="b"))
            assert slow["stored"] == "unknown"
            return _loads(await app.context_reconcile(
                session_handle=handle, operation_ids=["op-foreign", "op-never"]))
        finally:
            cluster.open_writes()
            await app._remember.drain(time.monotonic() + 2)

    body = _run(scenario())
    expected = "blocked behind op-slow" if slot == "held" else "timed out waiting behind op-slow"
    assert body["verdict"] == (
        "unknown; blocked behind op-slow" if slot == "held" else "incomplete; unresolved operations remain")
    reasons = {item["operation_id"]: (item["outcome"], item["reason"]) for item in body["operations"]}
    assert reasons["op-foreign"] == ("UNKNOWN", FOREIGN_OPERATION)
    assert reasons["op-never"][0] == "UNKNOWN" and expected in reasons["op-never"][1]
    assert "op-foreign" not in body["unresolved_operation_ids"]
    _stop(app)


def test_a_checkpoint_from_another_deployment_is_refused(tmp_path):
    first = _app(tmp_path, FakeCluster(portal="ofi+tcp://127.0.0.1:5555/55"))
    _run(_remember(first, "op-1"))
    first.state.save_checkpoint(
        [{"agent": "self", "story": "chronolog/notes", "position": {"time": 4}}], "k-first")
    _stop(first)

    second = _app(tmp_path, FakeCluster(portal="ofi+tcp://127.0.0.2:5555/55"))

    async def scenario():
        refused = _loads(await second.context_open(name="notes", create=True, checkpoint_id="k-first"))
        missing = _loads(await second.context_open(name="notes", create=True, checkpoint_id="k-none"))
        resumed = _loads(await second.context_open(name="notes", create=True, resume=True))
        return refused, missing, resumed

    refused, missing, resumed = _run(scenario())
    assert refused["verdict"] == "invalid_argument" and refused["session_handle"] is None
    assert missing["verdict"] == "not_found"
    # The processed position the checkpoint also saved belongs to the first deployment.
    assert resumed["verdict"] == "open" and resumed["processed"] is None
    _stop(second)


def test_frontiers_and_positions_are_kept_per_deployment(tmp_path):
    state = State.open(IDENTITY, home=tmp_path)
    try:
        state.bind("portal:a")
        state.set_frontier("notes", 100, 1)
        state.set_processed("self", "notes", {"time": 7})
        state.bind("portal:b")
        assert state.frontier("notes") is None
        assert state.processed("self", "notes") is None
        # A lower value is not held back by the other deployment's frontier.
        assert state.set_frontier("notes", 50, 2) == {"value": 50, "seen_at": 2}
        assert state.frontier("notes") == {"value": 50, "seen_at": 2}
        # Positions only move back against the same deployment's position.
        state.save_checkpoint([{"agent": "self", "story": "notes", "position": {"time": 3}}], "k-b")
        assert state.processed("self", "notes") == {"time": 3}
        state.bind("portal:a")
        assert state.frontier("notes") is None
        assert state.checkpoint("k-b") is None and state.foreign_checkpoint("k-b")
    finally:
        state.close()


def test_the_cap_keeps_every_deployments_unresolved_records(tmp_path, monkeypatch):
    import chronomcp.state as state_module
    from chronomcp.state import StateError

    monkeypatch.setattr(state_module, "MAX_OPERATIONS", 3)
    state = State.open(IDENTITY, home=tmp_path)
    try:
        state.bind("portal:a")
        state.record_unknown("self", "notes", "a-open", "d-a-open", 0)
        state.record_unknown("self", "notes", "a-done", "d-a-done", 0)
        state.record_outcome("self", "notes", "a-done", "durable", time=1, client_id=1)
        state.bind("portal:b")
        state.record_unknown("self", "notes", "b-open", "d-b-open", 0)
        # The oldest resolved record goes first, whichever deployment made it.
        state.record_unknown("self", "notes", "b-next", "d-b-next", 0)
        assert [item["op"] for item in state.operations("self", "notes")] == ["b-open", "b-next"]
        assert state.foreign_operation("self", "notes", "a-open")
        assert not state.foreign_operation("self", "notes", "a-done")
        # Nothing resolved is left: another deployment's unresolved record is kept.
        with pytest.raises(StateError) as caught:
            state.record_unknown("self", "notes", "b-more", "d-b-more", 0)
        assert caught.value.verdict == "resource_exhausted"
        assert state.foreign_operation("self", "notes", "a-open")
    finally:
        state.close()


def test_operations_view_finds_foreign_ids_in_one_pass(tmp_path, monkeypatch):
    state = State.open(IDENTITY, home=tmp_path)
    try:
        state.bind("portal:a")
        for op in ("a-1", "a-2"):
            state.record_unknown("self", "notes", op, f"d-{op}", 0)
        state.bind("portal:b")
        state.record_unknown("self", "notes", "b-1", "d-b-1", 0)
        wanted = ["a-1"] * 10 + ["a-2", "b-1", "missing"]
        calls = []
        real_mine = State._mine
        monkeypatch.setattr(State, "_mine", lambda self, item: calls.append(item) or real_mine(self, item))
        ops, foreign, _ = state.operations_view("self", "notes", wanted)
        assert foreign == {"a-1", "a-2"}
        assert [item["op"] for item in ops] == ["b-1"]
        # One pass for the masked copy and one for the foreign ids, however many ids are asked.
        assert len(calls) == 2 * 3
    finally:
        state.close()


def test_deployment_id_reads_only_a_plain_file_with_an_id(tmp_path):
    work = tmp_path / "work"
    path = _deployment_id(work, ID_A)
    instance = Instance(work, IDENTITY)
    assert instance.deployment_id() == ID_A
    path.write_text(ID_A)  # no newline
    assert instance.deployment_id() == ID_A
    for bad in ("", "A" * 32, "a" * 31, "a" * 33, ID_A + "\n" + ID_B, ID_A + "\n\n", " " + ID_A,
                ID_A + " ", ID_A + "\r\n", ID_A + " " * 96, ID_A + " " * 96 + "trailing data"):
        path.write_text(bad)
        assert instance.deployment_id() is None, bad
    path.write_bytes(ID_A.encode() + b"\0")
    assert instance.deployment_id() is None
    path.write_bytes(b"\xff" * 32)
    assert instance.deployment_id() is None
    real = tmp_path / "elsewhere"
    real.write_text(ID_B + "\n")
    path.unlink()
    path.symlink_to(real)
    assert instance.deployment_id() is None
    assert Instance(tmp_path / "absent", IDENTITY).deployment_id() is None
    # A FIFO is not read: opening it for reading would wait for a writer.
    path.unlink()
    os.mkfifo(path)
    reader = concurrent.futures.ThreadPoolExecutor(1)
    try:
        assert reader.submit(instance.deployment_id).result(timeout=5) is None
    finally:
        try:  # a reader blocked in open() returns once a writer opens, so the pool can stop
            os.close(os.open(path, os.O_WRONLY | os.O_NONBLOCK))
        except OSError:  # ENXIO: nobody has it open for reading
            pass
        reader.shutdown()
    path.unlink()
    path.mkdir()
    assert instance.deployment_id() is None
    assert Instance(None, IDENTITY).deployment_id() is None


def test_the_server_reads_the_id_deploy_local_writes(tmp_path):
    """ensure_deployment_id from the shipped deploy_local.sh, then Instance.deployment_id."""
    if not DEPLOY_LOCAL.is_file():
        pytest.skip("no ChronoLog source tree around the plugin (an unpacked sdist)")
    work = tmp_path / "work"
    script = (
        f'source <(sed -n "/^deployment_id_path() {{/,/^}}/p;/^ensure_deployment_id() {{/,/^}}/p" "{DEPLOY_LOCAL}")\n'
        f'WORK_DIR="{work}" ensure_deployment_id\n'
    )
    subprocess.run(["bash", "-c", script], check=True)
    path = work / "visor" / "deployment-id"
    assert stat.S_IMODE(path.stat().st_mode) == 0o600
    written = Instance(work, IDENTITY).deployment_id()
    assert written is not None and written == path.read_text().strip()
