"""Local recovery state for one MCP identity.

The file is ``$CHRONOLOG_HOME/mcp/<sha256(identity)>/state.json``.
``CHRONOLOG_HOME`` defaults to ``${XDG_STATE_HOME:-~/.local/state}/chronolog``.
That home directory is created at mode 0700 only when it is absent. ``mcp/``
and the identity directory are created at mode 0700, and an existing ``mcp/``
or identity directory is tightened to 0700. Missing ancestors above the home
are created with default permissions; existing ones are left alone.

Version 3::

    {
      "version": 3,
      "contexts": {
        "<agent>": {
          "<story>": {
            "operations": [
              {"op", "digest", "outcome", "time", "client_id", "index", "floor", "deployment"}
            ],
            "processed": null,
            "deployment": null
          }
        }
      },
      "frontiers": {"<story>": {"value": <ns>, "seen_at": <host ns>, "deployment": "<key>"}},
      "checkpoints": {"<id>": {"contexts": [{"agent", "story", "position"}], "deployment": "<key>"}}
    }

``deployment`` names the ChronoLog deployment a record was made against (the server's
deployment key), or is null. A context's ``deployment`` belongs to its ``processed`` position.
A version 1 file has no ``deployment`` fields, and neither version 1 nor version 2 (3.10.0) has an
``index``. Both load as version 3 with the missing values null and are written back as version 3 by the
first writable open. 3.10.0 refuses a version 3 file with a message that names the version, so going back
to it needs another identity or ``CHRONOLOG_HOME``.

``bind`` sets the key of the deployment this process is connected to. Operation reads and
frontier, processed and checkpoint reads see only records made under that key; ``foreign_operation``
says whether an id was recorded under another one. Before the first ``bind`` the key is None and
no saved record matches, a null one included. A null record never matches a bound key.

``outcome`` is ``durable``, ``ram_only_may_vanish``, ``rejected``, ``unknown``,
``permanently_unknown``, ``landed`` or ``absent``. ``unknown`` and
``permanently_unknown`` are unresolved. ``floor``, ``time``,
``client_id`` and frontier fields are uint64 values and ``index`` is a uint32
(``time``, ``client_id`` and ``index`` are null while they are not known).
The frontier cache stores the newest value seen. A lower
value, including 0 once a positive value is stored, does not move it.
``seen_at`` is remembered in memory on every observation, never moves backward,
and is written on the next fsync.

``record_unknown`` is the fsync before the write is sent. Passing
``resend_after_absent=True`` replaces an ``absent`` operation that has the
same digest with a fresh ``unknown`` record and the new floor. ``old_digest``
is the digest 3.10.0 gave the same operation: a record that has it is replaced
too, and the new record gets the new digest.
``record_outcome`` is the fsync after the library returns, and it accepts
only an operation that is still ``unknown``. ``landed`` and ``absent`` are
final, as are the other resolved outcomes. A checkpoint id is supplied by
the caller.

An outcome loaded from an existing file is not final until this process has
written the document back and synced the file and its directory. Until then
the public reads show it as ``unknown`` with an extra ``unconfirmed: True``,
and the operation cap counts it as unresolved. ``_Sync`` names the states.

An exclusive ``flock`` on ``<dir>/lock`` is held for the life of the writable
object. A second process gets a read-only object whose ``verdict`` names the
holder's pid. ``close`` waits for an in-flight mutation, then drops the lock.
After ``close``, reads fail and ``writable`` is false. A forked child inherits
the object closed.
"""

from __future__ import annotations

import enum
import errno
import fcntl
import hashlib
import json
import os
import pathlib
import stat
import tempfile
import threading
import time
from typing import Any, Callable, Iterable
import weakref

STATE_VERSION = 3
_OP_FIELDS = frozenset({"op", "digest", "outcome", "time", "client_id", "floor"})
MAX_OPERATIONS = 10000

OUTCOMES = frozenset({
    "durable",
    "ram_only_may_vanish",
    "rejected",
    "unknown",
    "permanently_unknown",
    "landed",
    "absent",
})
_UNRESOLVED_OUTCOMES = frozenset({"unknown", "permanently_unknown"})


class _Sync(enum.Enum):
    """How the in-memory document relates to the synced file. Guarded by ``State._mutex``.

    ``UNCONFIRMED`` is left only by a write of the whole document that syncs the file and the
    directory, and is never entered again. Failures after that lead to ``STALE`` at most.
    """

    # The file holds the document and is synced, or there is no file yet and the document is empty.
    SYNCED = "synced"
    # Every outcome in the document is confirmed, but the file may hold something else: a renamed
    # write whose directory sync failed, or a seen_at kept in memory.
    STALE = "stale"
    # The document was loaded from a file that this process has not synced. Its final outcomes are masked.
    UNCONFIRMED = "unconfirmed"


_OPEN_GUARD = threading.Lock()
_HELD: weakref.WeakValueDictionary[str, "State"] = weakref.WeakValueDictionary()
_LIVE: weakref.WeakSet["State"] = weakref.WeakSet()


def _after_fork_child() -> None:
    """The child does not keep the parent's lock or a writable view of it."""
    for state in list(_LIVE):
        state._closed = True
        state.writable = False
        handle = state._lock_handle
        state._lock_handle = None
        if handle is None:
            continue
        try:
            handle.close()
        except OSError:
            continue


os.register_at_fork(after_in_child=_after_fork_child)


FOREIGN_OPERATION = "operation_id was recorded against another deployment; use a new operation_id"


class StateError(Exception):
    """A recovery-state refusal. ``verdict`` is the text a tool should return."""

    def __init__(self, verdict: str):
        super().__init__(verdict)
        self.verdict = verdict


def identity_hash(identity: str) -> str:
    """SHA-256 hex of the identity's UTF-8 bytes. This is the directory name."""
    if not isinstance(identity, str) or identity == "":
        raise StateError("identity is empty")
    return hashlib.sha256(identity.encode("utf-8")).hexdigest()


def chronolog_home(home: str | os.PathLike[str] | None = None) -> pathlib.Path:
    """``home`` wins, then ``CHRONOLOG_HOME``, then the XDG state default."""
    if home is not None:
        return pathlib.Path(home)
    configured = os.environ.get("CHRONOLOG_HOME")
    if configured:
        return pathlib.Path(configured)
    xdg = os.environ.get("XDG_STATE_HOME")
    base = pathlib.Path(xdg) if xdg else pathlib.Path.home() / ".local" / "state"
    return base / "chronolog"


def state_directory(identity: str, home: str | os.PathLike[str] | None = None) -> pathlib.Path:
    return chronolog_home(home) / "mcp" / identity_hash(identity)


def _lock_verdict(pid: int | None) -> str:
    if pid is None:
        return "identity lock held by another process; state is read-only"
    return f"identity lock held by pid {pid}; state is read-only"


def _empty() -> dict:
    return {"version": STATE_VERSION, "contexts": {}, "frontiers": {}, "checkpoints": {}}


def _require_name(value, label: str) -> str:
    if not isinstance(value, str) or value == "":
        raise StateError(f"{label} is empty")
    return value


def _require_uint(value, label: str, allow_none: bool = False, bits: int = 64):
    if allow_none and value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, int):
        raise StateError(f"{label} must be an integer")
    if not 0 <= value < 1 << bits:
        raise StateError(f"{label} is outside uint{bits}")
    return value


def _loaded_uint(value, label: str, allow_none: bool = False, bits: int = 64) -> None:
    if allow_none and value is None:
        return
    if isinstance(value, bool) or not isinstance(value, int) or not 0 <= value < 1 << bits:
        raise _corrupt(f"{label} is outside uint{bits}")


def _json_copy(value, label: str):
    try:
        encoded = json.dumps(value, ensure_ascii=False, separators=(",", ":"), allow_nan=False)
    except (TypeError, ValueError) as error:
        raise StateError(f"{label} is not JSON") from error
    return json.loads(encoded)


def _loaded_key(value, label: str) -> None:
    if value is not None and (not isinstance(value, str) or value == ""):
        raise _corrupt(f"{label} deployment is not a key")


def _upgrade(document: dict) -> dict:
    """A version 1 or 2 document as version 3. No index is known, and version 1 names no deployment."""
    def tagged(item: dict) -> dict:
        return dict(item, deployment=item.get("deployment"))

    contexts = {
        agent: {
            story: tagged(dict(context, operations=[tagged(dict(item, index=None)) for item in context["operations"]]))
            for story, context in stories.items()
        }
        for agent, stories in document["contexts"].items()
    }
    return {
        "version": STATE_VERSION,
        "contexts": contexts,
        "frontiers": {story: tagged(item) for story, item in document["frontiers"].items()},
        "checkpoints": {key: tagged(body) for key, body in document["checkpoints"].items()},
    }


def _public_op(item: dict) -> dict:
    return {
        "op": item["op"],
        "digest": item["digest"],
        "outcome": item["outcome"],
        "time": item["time"],
        "client_id": item["client_id"],
        "index": item["index"],
        "floor": item["floor"],
    }


def _corrupt(detail: str) -> StateError:
    return StateError(f"state file is corrupt: {detail}")


def _validate_op(item, seen: set[str], version: int) -> None:
    if not isinstance(item, dict):
        raise _corrupt("operation is not an object")
    expected = set(_OP_FIELDS)
    if version >= 2:
        expected.add("deployment")
    if version >= 3:
        expected.add("index")
    if set(item) != expected:
        raise _corrupt("operation fields do not match the schema")
    if version != 1:
        _loaded_key(item["deployment"], "operation")
    if not isinstance(item["op"], str) or item["op"] == "":
        raise _corrupt("operation id is empty")
    if item["op"] in seen:
        raise _corrupt(f"duplicate operation {item['op']}")
    seen.add(item["op"])
    if not isinstance(item["digest"], str) or item["digest"] == "":
        raise _corrupt("digest is empty")
    if item["outcome"] not in OUTCOMES:
        raise _corrupt(f"outcome {item['outcome']!r} is unknown")
    _loaded_uint(item["time"], "time", allow_none=True)
    _loaded_uint(item["client_id"], "client_id", allow_none=True)
    if version >= 3:
        _loaded_uint(item["index"], "index", allow_none=True, bits=32)
    _loaded_uint(item["floor"], "floor")


def _validate(document: dict, version: int) -> None:
    tagged = version != 1
    if set(document) != {"version", "contexts", "frontiers", "checkpoints"}:
        raise _corrupt("unexpected top-level fields")
    contexts = document["contexts"]
    frontiers = document["frontiers"]
    checkpoints = document["checkpoints"]
    if not isinstance(contexts, dict) or not isinstance(frontiers, dict) or not isinstance(checkpoints, dict):
        raise _corrupt("contexts, frontiers, or checkpoints is not an object")
    for agent, stories in contexts.items():
        if not isinstance(agent, str) or agent == "" or not isinstance(stories, dict):
            raise _corrupt("agent entry is not an object")
        for story, context in stories.items():
            if not isinstance(story, str) or story == "" or not isinstance(context, dict):
                raise _corrupt("story entry is not an object")
            if set(context) != ({"operations", "processed", "deployment"} if tagged else {"operations", "processed"}):
                raise _corrupt("context fields do not match the schema")
            if tagged:
                _loaded_key(context["deployment"], "processed position")
            operations = context["operations"]
            if not isinstance(operations, list):
                raise _corrupt("operations is not a list")
            seen: set[str] = set()
            for item in operations:
                _validate_op(item, seen, version)
    for story, frontier in frontiers.items():
        if not isinstance(story, str) or story == "" or not isinstance(frontier, dict):
            raise _corrupt("frontier entry is not an object")
        if set(frontier) != ({"value", "seen_at", "deployment"} if tagged else {"value", "seen_at"}):
            raise _corrupt("frontier fields do not match the schema")
        if tagged:
            _loaded_key(frontier["deployment"], "frontier")
        _loaded_uint(frontier["value"], "frontier")
        _loaded_uint(frontier["seen_at"], "seen_at")
    for checkpoint_id, body in checkpoints.items():
        if not isinstance(checkpoint_id, str) or checkpoint_id == "" or not isinstance(body, dict):
            raise _corrupt("checkpoint entry is not an object")
        if set(body) != ({"contexts", "deployment"} if tagged else {"contexts"}) or not isinstance(
                body["contexts"], list):
            raise _corrupt("checkpoint fields do not match the schema")
        if tagged:
            _loaded_key(body["deployment"], "checkpoint")
        for item in body["contexts"]:
            if not isinstance(item, dict) or set(item) != {"agent", "story", "position"}:
                raise _corrupt("checkpoint context fields do not match the schema")
            if not isinstance(item["agent"], str) or item["agent"] == "":
                raise _corrupt("checkpoint agent is empty")
            if not isinstance(item["story"], str) or item["story"] == "":
                raise _corrupt("checkpoint story is empty")


def _read_fd(fd: int) -> bytes:
    chunks = []
    while True:
        block = os.read(fd, 1 << 20)
        if not block:
            return b"".join(chunks)
        chunks.append(block)


def _load(path: pathlib.Path) -> dict:
    document = _load_existing(path)
    return _empty() if document is None else document


def _load_existing(path: pathlib.Path) -> dict | None:
    """The validated document, or None when there is no file."""
    try:
        fd = os.open(path, os.O_RDONLY | os.O_CLOEXEC | os.O_NOFOLLOW)
    except FileNotFoundError:
        return None
    except OSError as error:
        if error.errno == errno.ELOOP:
            raise StateError("state file is a symlink") from error
        raise StateError(f"state file I/O error: {error.strerror}") from error
    try:
        try:
            text = _read_fd(fd).decode("utf-8")
        except UnicodeError as error:
            raise _corrupt(str(error)) from error
        except OSError as error:
            raise StateError(f"state file I/O error: {error.strerror}") from error
    finally:
        try:
            os.close(fd)
        except OSError:
            pass
    try:
        document = json.loads(text)
    except json.JSONDecodeError as error:
        raise _corrupt(str(error)) from error
    if not isinstance(document, dict):
        raise _corrupt("not an object")
    version = document.get("version")
    if isinstance(version, bool) or not isinstance(version, int):
        raise _corrupt("missing version")
    if version > STATE_VERSION:
        raise StateError(
            f"state file version {version} is newer than this server ({STATE_VERSION}); refusing to read or write it"
        )
    if version < 1:
        raise StateError(f"state file version {version} is not supported")
    _validate(document, version)
    return document if version == STATE_VERSION else _upgrade(document)


def _ensure_dir(path: pathlib.Path, chmod_existing: bool) -> None:
    created = False
    try:
        os.mkdir(path, 0o700)
        created = True
    except FileExistsError:
        created = False
    except FileNotFoundError as error:
        raise StateError(f"{path} could not be created") from error
    try:
        info = os.lstat(path)
    except OSError as error:
        raise StateError(f"{path} could not be created") from error
    if stat.S_ISLNK(info.st_mode):
        raise StateError(f"{path.name} is a symlink")
    if not stat.S_ISDIR(info.st_mode):
        raise StateError(f"{path.name} is not a directory")
    if created or chmod_existing:
        os.chmod(path, 0o700)


def _prepare_directory(directory: pathlib.Path) -> None:
    home = directory.parent.parent
    mcp = directory.parent
    try:
        home.parent.mkdir(parents=True, exist_ok=True)
    except OSError as error:
        raise StateError(f"{home} could not be created: {error.strerror}") from error
    _ensure_dir(home, chmod_existing=False)
    _ensure_dir(mcp, chmod_existing=True)
    _ensure_dir(directory, chmod_existing=True)


def _read_pid(fd: int) -> int | None:
    # The holder writes with pwrite then ftruncate, so a short read can still see the new pid.
    # Retry only while the file is empty, which is the window before the first pid lands.
    for _attempt in range(6):
        try:
            data = os.pread(fd, 64, 0)
        except OSError:
            return None
        line = data.split(b"\n", 1)[0].strip()
        if line.isdigit():
            return int(line)
        if data:
            return None
        time.sleep(0.001)
    return None


def _quiet_close(fd: int) -> None:
    try:
        os.close(fd)
    except OSError:
        return


def _quiet_unlink(name: str) -> None:
    try:
        os.unlink(name)
    except OSError:
        return


def _try_lock_once(path: pathlib.Path):
    """Return ``(handle, pid, inode)``, ``(None, holder_pid, None)``, or ``None`` to retry."""
    try:
        fd = os.open(path, os.O_RDWR | os.O_CREAT | os.O_CLOEXEC | os.O_NOFOLLOW, 0o600)
    except OSError as error:
        if error.errno == errno.ELOOP:
            raise StateError("lock file is a symlink") from error
        raise
    try:
        os.fchmod(fd, 0o600)
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        pid = _read_pid(fd)
        _quiet_close(fd)
        return None, pid, None
    except OSError as error:
        if error.errno in (errno.EAGAIN, errno.EWOULDBLOCK):
            pid = _read_pid(fd)
            _quiet_close(fd)
            return None, pid, None
        _quiet_close(fd)
        raise
    try:
        held = os.fstat(fd)
        listed = os.lstat(path)
    except OSError:
        _quiet_close(fd)
        return None
    if stat.S_ISLNK(listed.st_mode) or (held.st_dev, held.st_ino) != (listed.st_dev, listed.st_ino):
        _quiet_close(fd)
        return None
    data = f"{os.getpid()}\n".encode("ascii")
    try:
        os.pwrite(fd, data, 0)
        os.ftruncate(fd, len(data))
        os.fsync(fd)
        handle = os.fdopen(fd, "r+")
    except Exception:
        _quiet_close(fd)
        raise
    return handle, os.getpid(), (held.st_dev, held.st_ino)


def _try_lock(path: pathlib.Path):
    for _attempt in range(3):
        result = _try_lock_once(path)
        if result is not None:
            return result
    raise StateError("lock file changed while locking")


def _atomic_write(directory: pathlib.Path, path: pathlib.Path, payload: bytes, reached: list[str]) -> None:
    """Write ``payload`` to a sibling temp file, fsync it, rename over ``path``, and fsync the directory.

    ``reached`` gains ``"renamed"`` after the rename and ``"synced"`` after the directory fsync, so the
    caller knows how far a write that raised got.
    """
    fd, name = tempfile.mkstemp(prefix=".state-", suffix=".tmp", dir=directory)
    try:
        view = memoryview(payload)
        while view:
            written = os.write(fd, view)
            if written <= 0:
                raise OSError(errno.EIO, "short write of the state file")
            view = view[written:]
        os.fchmod(fd, 0o600)
        os.fsync(fd)
    except Exception:
        _quiet_close(fd)
        _quiet_unlink(name)
        raise
    try:
        os.close(fd)
        os.replace(name, path)
    except Exception:
        _quiet_unlink(name)
        raise
    reached.append("renamed")
    directory_fd = os.open(directory, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(directory_fd)
    except Exception:
        _quiet_close(directory_fd)
        raise
    reached.append("synced")
    os.close(directory_fd)


def _make_room(operations: list, *, outcomes_confirmed: bool) -> None:
    """Drop the oldest resolved operation, of any deployment, until one slot is free. Never drop an
    unresolved one, whichever deployment made it.

    An unconfirmed outcome is shown as unknown, so it counts as unresolved here too.
    """
    while len(operations) >= MAX_OPERATIONS:
        index = next(
            (
                i for i, item in enumerate(operations)
                if outcomes_confirmed and item["outcome"] not in _UNRESOLVED_OUTCOMES
            ),
            None,
        )
        if index is None:
            raise StateError("resource_exhausted")
        del operations[index]


def _put_context(document: dict, agent: str, story: str, context: dict) -> dict:
    contexts = dict(document["contexts"])
    stories = dict(contexts.get(agent, {}))
    stories[story] = context
    contexts[agent] = stories
    updated = dict(document)
    updated["contexts"] = contexts
    return updated


def _context_copy(existing: dict | None) -> dict:
    if existing is None:
        return {"operations": [], "processed": None, "deployment": None}
    return {"operations": list(existing["operations"]), "processed": existing["processed"],
            "deployment": existing["deployment"]}


def _lookup(document: dict, agent: str, story: str) -> dict | None:
    stories = document["contexts"].get(agent)
    if not isinstance(stories, dict):
        return None
    context = stories.get(story)
    if not isinstance(context, dict):
        return None
    return context


def processed_key(position) -> tuple[int, int, int, int] | None:
    """Tail order, the same tuple as ``Position.key``. None when ``position`` is not one."""
    if not isinstance(position, dict) or "time" not in position:
        return None
    try:
        event_time = int(position["time"])
        client_id = int(position.get("client_id") or 0)
        index = int(position.get("index") or 0)
    except (TypeError, ValueError):
        return None
    if position.get("has_id") is True:
        return (event_time, 1, client_id, index)
    return (event_time, 0, 0, 0)


def _sweep_temps(directory: pathlib.Path) -> None:
    try:
        names = os.listdir(directory)
    except OSError:
        return
    for name in names:
        if name.startswith(".state-") and name.endswith(".tmp"):
            _quiet_unlink(str(directory / name))


class State:
    """One identity's state file. Keep the writable object for the process lifetime."""

    def __init__(self, directory, path, document, writable, verdict, holder_pid, lock_handle, lock_dev, key,
                 loaded=False):
        self.directory = directory
        self.path = path
        self.writable = writable
        self.verdict = verdict
        self.holder_pid = holder_pid
        self._doc = document
        self._lock_handle = lock_handle
        self._lock_dev = lock_dev
        self._key = key
        self._mutex = threading.Lock()
        self._closed = False
        # Whether _doc belongs on disk: a file was loaded, or this object has renamed one into place.
        self._has_file = loaded
        # Read-only opens do not hold the lock, so they neither confirm nor mask.
        self._sync = _Sync.UNCONFIRMED if writable and loaded else _Sync.SYNCED
        self._cache_key = None
        self._cache_doc = None
        # The deployment this process is connected to. None until the first bind.
        self.deployment: str | None = None
        _LIVE.add(self)

    @classmethod
    def open(cls, identity: str, home: str | os.PathLike[str] | None = None) -> "State":
        """Open the identity's state. A busy lock returns a read-only object instead of raising."""
        directory = state_directory(identity, home)
        _prepare_directory(directory)
        path = directory / "state.json"
        key = os.path.realpath(directory)
        with _OPEN_GUARD:
            holder = _HELD.get(key)
            if holder is not None and holder._lock_handle is not None and not holder._closed:
                document = _load(path)
                return cls(directory, path, document, False, _lock_verdict(os.getpid()), os.getpid(), None, None, key)
            handle, pid, lock_dev = _try_lock(directory / "lock")
            if handle is None:
                document = _load(path)
                return cls(directory, path, document, False, _lock_verdict(pid), pid, None, None, key)
            try:
                _sweep_temps(directory)
                document = _load_existing(path)
            except Exception:
                handle.close()
                raise
            loaded = document is not None
            state = cls(directory, path, document if loaded else _empty(), True, None, None, handle, lock_dev, key,
                        loaded=loaded)
            _HELD[key] = state
        # close() takes _mutex and then _OPEN_GUARD. Confirm outside the guard so an fsync
        # cannot stall another identity's open or close, and so the lock order is not reversed.
        with state._mutex:
            state._confirm_locked()
        return state

    def close(self) -> None:
        """Release the identity lock after any in-flight mutation finishes."""
        with self._mutex:
            self._closed = True
            self.writable = False
            with _OPEN_GUARD:
                if self._key is not None and _HELD.get(self._key) is self:
                    del _HELD[self._key]
                handle = self._lock_handle
                self._lock_handle = None
                if handle is not None:
                    # Drop the flock before another open can miss _HELD and find it still taken.
                    try:
                        handle.close()
                    except OSError:
                        return

    def __del__(self):
        # Finalization must not take _mutex or _OPEN_GUARD; both are non-reentrant.
        handle = getattr(self, "_lock_handle", None)
        if handle is None:
            return
        self._lock_handle = None
        try:
            handle.close()
        except OSError:
            return

    def bind(self, deployment: str) -> None:
        """Make ``deployment`` the key that new records carry and that reads match."""
        deployment = _require_name(deployment, "deployment")
        with self._mutex:
            self.deployment = deployment

    def _mine(self, tagged: dict) -> bool:
        # Before the first bind no deployment is known, so no saved record matches, not even a
        # version 1 record whose key is null.
        return self.deployment is not None and tagged["deployment"] == self.deployment

    def _require_writable(self) -> None:
        if self._closed:
            raise StateError("state is closed")
        if not self.writable:
            raise StateError(self.verdict or "state is read-only")

    def _require_lock_inode(self) -> None:
        handle = self._lock_handle
        if handle is None or self._lock_dev is None:
            raise StateError("state lock is not held")
        try:
            held = os.fstat(handle.fileno())
            listed = os.lstat(self.directory / "lock")
        except OSError as error:
            raise StateError("state lock vanished") from error
        current = (held.st_dev, held.st_ino)
        if stat.S_ISLNK(listed.st_mode) or current != (listed.st_dev, listed.st_ino) or current != self._lock_dev:
            raise StateError("state lock was replaced")

    def _view(self) -> dict:
        with self._mutex:
            if self._closed:
                raise StateError("state is closed")
            if self.writable:
                return self._doc
            return self._cached_document()

    def _cached_document(self) -> dict:
        try:
            info = os.lstat(self.path)
        except FileNotFoundError:
            if self._cache_key is None and self._cache_doc is not None:
                return self._cache_doc
            self._cache_key = None
            self._cache_doc = _empty()
            return self._cache_doc
        except OSError as error:
            raise StateError(f"state file I/O error: {error.strerror}") from error
        if stat.S_ISLNK(info.st_mode):
            raise StateError("state file is a symlink")
        key = (info.st_dev, info.st_ino, info.st_mtime_ns, info.st_size)
        if key == self._cache_key and self._cache_doc is not None:
            return self._cache_doc
        document = _load(self.path)
        self._cache_key = key
        self._cache_doc = document
        return document

    def _persist(self, document: dict, *, require_dir_sync: bool = True) -> None:
        """Write ``document`` and make it the in-memory one once it is synced. Caller holds ``_mutex``.

        When the rename happened but the directory sync failed, the in-memory document stays as it
        was, so an unsynced outcome is never shown. ``record_unknown`` passes
        ``require_dir_sync=False``: an ``unknown`` record claims nothing, and it must not be dropped
        from memory once the file has it.
        """
        self._require_lock_inode()
        try:
            payload = json.dumps(
                document, ensure_ascii=False, separators=(",", ":"), allow_nan=False,
            ).encode("utf-8")
        except (TypeError, ValueError) as error:
            raise StateError("state value is not JSON") from error
        reached: list[str] = []
        try:
            _atomic_write(self.directory, self.path, payload, reached)
        finally:
            if "renamed" in reached:
                self._has_file = True
                if "synced" in reached:
                    self._doc = document
                    self._sync = _Sync.SYNCED
                else:
                    if not require_dir_sync:
                        self._doc = document
                    self._mark_stale()

    def _mark_stale(self) -> None:
        """The file may differ from the document. Outcomes that were never confirmed stay so."""
        if self._sync is _Sync.SYNCED:
            self._sync = _Sync.STALE

    def fsync(self) -> None:
        """Make the file hold the in-memory document, synced, without adding a close record.

        A synced file is fsynced in place. Anything else is written again: a ``seen_at`` kept in
        memory, a write or fsync that failed earlier, an unconfirmed load, or a file that is gone.
        """
        with self._mutex:
            self._require_writable()
            self._require_lock_inode()
            if self._sync is _Sync.SYNCED:
                # Stale until the sync in place succeeds. After a failed fsync, the next one of the
                # same file may succeed without the data on disk.
                self._sync = _Sync.STALE
                if self._sync_in_place():
                    self._sync = _Sync.SYNCED
                    return
            self._persist(self._doc)

    def _sync_in_place(self) -> bool:
        """Fsync ``state.json`` and its directory. False: the file should exist and is gone.

        Only the directory is synced when no file was ever written. Caller holds ``_mutex``.
        """
        try:
            fd = os.open(self.path, os.O_RDONLY | os.O_CLOEXEC | os.O_NOFOLLOW)
        except FileNotFoundError:
            if self._has_file:
                return False
            fd = None
        except OSError as error:
            if error.errno == errno.ELOOP:
                raise StateError("state file is a symlink") from error
            raise StateError(f"state file I/O error: {error.strerror or error}") from error
        if fd is not None:
            try:
                os.fsync(fd)
            except OSError as error:
                raise StateError(f"state file I/O error: {error.strerror or error}") from error
            finally:
                _quiet_close(fd)
        try:
            directory_fd = os.open(self.directory, os.O_RDONLY | os.O_DIRECTORY)
        except OSError as error:
            raise StateError(f"state directory I/O error: {error.strerror or error}") from error
        try:
            os.fsync(directory_fd)
        except OSError as error:
            raise StateError(f"state directory I/O error: {error.strerror or error}") from error
        finally:
            _quiet_close(directory_fd)
        return True

    def _confirm_locked(self) -> None:
        """Try to leave ``UNCONFIRMED``. Caller holds ``_mutex``.

        The loaded document is authoritative, so it is written back instead of looking at the file
        again: the file may be missing or may hold a later write that failed, and a second fsync
        after a failed one can succeed without the data on disk. A failure leaves the outcomes
        masked, and the next read tries again.
        """
        if self._closed or not self.writable or self._sync is not _Sync.UNCONFIRMED:
            return
        try:
            self._persist(self._doc)
        except (OSError, StateError):
            return

    def _visible_op(self, item: dict) -> dict:
        public = _public_op(item)
        if self._sync is _Sync.UNCONFIRMED and public["outcome"] not in _UNRESOLVED_OUTCOMES:
            public["outcome"] = "unknown"
            public["unconfirmed"] = True
        return public

    def record_unknown(self, agent: str, story: str, op: str, digest: str, floor: int,
                       resend_after_absent: bool = False, old_digest: str | None = None) -> dict:
        """Record ``op`` as ``unknown`` with no time and with ``floor``, then fsync.

        ``resend_after_absent`` replaces an existing ``absent`` operation when
        its digest is ``digest`` or ``old_digest``. The old entry is removed
        before the size cap is applied, then the fresh ``unknown`` record is
        appended with ``digest``.
        """
        agent = _require_name(agent, "agent")
        story = _require_name(story, "story")
        op = _require_name(op, "op")
        digest = _require_name(digest, "digest")
        floor = _require_uint(floor, "floor")
        record = {
            "op": op,
            "digest": digest,
            "outcome": "unknown",
            "time": None,
            "client_id": None,
            "index": None,
            "floor": floor,
            "deployment": None,
        }
        with self._mutex:
            self._require_writable()
            record["deployment"] = self.deployment
            context = _context_copy(_lookup(self._doc, agent, story))
            match = next((index for index, item in enumerate(context["operations"]) if item["op"] == op), None)
            if match is not None and not self._mine(context["operations"][match]):
                raise StateError(FOREIGN_OPERATION)
            if match is not None:
                current = context["operations"][match]
                if current["digest"] not in (digest, old_digest):
                    raise StateError("operation already recorded with a different digest")
                if not resend_after_absent or current["outcome"] != "absent":
                    raise StateError("operation already recorded")
                del context["operations"][match]
            elif resend_after_absent:
                raise StateError("resend_after_absent needs an absent operation")
            _make_room(context["operations"], outcomes_confirmed=self._sync is not _Sync.UNCONFIRMED)
            context["operations"].append(record)
            self._persist(_put_context(self._doc, agent, story, context), require_dir_sync=False)
        return _public_op(record)

    def record_outcome(
        self,
        agent: str,
        story: str,
        op: str,
        outcome: str,
        time: int | None = None,
        client_id: int | None = None,
        index: int | None = None,
        *,
        after_commit: Callable[[], None] | None = None,
    ) -> dict:
        """Set the outcome of an ``unknown`` op, then fsync. Resolved outcomes stay put."""
        agent = _require_name(agent, "agent")
        story = _require_name(story, "story")
        op = _require_name(op, "op")
        if outcome not in OUTCOMES:
            raise StateError(f"outcome {outcome!r} is not a recovery outcome")
        time = _require_uint(time, "time", allow_none=True)
        client_id = _require_uint(client_id, "client_id", allow_none=True)
        index = _require_uint(index, "index", allow_none=True, bits=32)
        with self._mutex:
            self._require_writable()
            context = _context_copy(_lookup(self._doc, agent, story))
            for position, item in enumerate(context["operations"]):
                if item["op"] != op or not self._mine(item):
                    continue
                if item["outcome"] not in _UNRESOLVED_OUTCOMES:
                    raise StateError("only an unknown operation can record an outcome")
                if outcome in _UNRESOLVED_OUTCOMES:
                    if item["time"] is not None and time != item["time"]:
                        raise StateError("recorded time cannot change while the outcome is unknown")
                    if item["client_id"] is not None and client_id != item["client_id"]:
                        raise StateError("recorded client_id cannot change while the outcome is unknown")
                    if item["index"] is not None and index != item["index"]:
                        raise StateError("recorded index cannot change while the outcome is unknown")
                updated = dict(item)
                updated["outcome"] = outcome
                updated["time"] = time
                updated["client_id"] = client_id
                updated["index"] = index
                context["operations"][position] = updated
                self._persist(_put_context(self._doc, agent, story, context))
                if after_commit is not None:
                    after_commit()
                return _public_op(updated)
        raise StateError("operation not recorded")

    def _masked_ops(
        self,
        agent: str,
        story: str,
        after_read: Callable[[], None] | None = None,
    ) -> list[dict]:
        """Confirm a loaded document if needed, then copy its records, all under one lock hold.

        ``close`` and a confirmation both change what may be shown, so neither can run between the
        decision to mask and the copy. An optional ``after_read`` runs under the same ``_mutex``
        hold right after copying the records so callers can pair the snapshot with in-memory state.
        """
        with self._mutex:
            if self._closed:
                raise StateError("state is closed")
            self._confirm_locked()
            document = self._doc if self.writable else self._cached_document()
            context = _lookup(document, agent, story)
            ops = [] if context is None else [
                self._visible_op(item) for item in context["operations"] if self._mine(item)
            ]
            if after_read is not None:
                after_read()
            return ops

    def operations_with(self, agent: str, story: str, observe: Callable[[], Any]) -> tuple[list[dict], Any]:
        """Return ``(operations, observe())`` from one ``_mutex`` hold after confirmation."""
        ops, _foreign, observed = self.operations_view(agent, story, (), observe)
        return ops, observed

    def operations_view(
        self,
        agent: str,
        story: str,
        ids: Iterable[str],
        observe: Callable[[], Any] | None = None,
    ) -> tuple[list[dict], set[str], Any]:
        """``(operations, foreign, observe())`` from one ``_mutex`` hold after confirmation.

        ``foreign`` holds the ids among ``ids`` recorded for this context only under another
        deployment key. ``observe`` is None when not given.
        """
        wanted = list(ids)
        foreign: set[str] = set()
        seen: list[Any] = [None]

        def after_read() -> None:
            if wanted:
                foreign.update(self._foreign_locked(agent, story, wanted))
            if observe is not None:
                seen[0] = observe()

        ops = self._masked_ops(agent, story, after_read)
        return ops, foreign, seen[0]

    def _foreign_locked(self, agent: str, story: str, ops: Iterable[str]) -> set[str]:
        """The ids among ``ops`` that ``foreign_operation`` reports, for a caller that holds ``_mutex``.

        One pass over the context's records, however many ids are asked.
        """
        document = self._doc if self.writable else self._cached_document()
        context = _lookup(document, agent, story)
        if context is None:
            return set()
        wanted = set(ops)
        recorded: set[str] = set()
        mine: set[str] = set()
        for item in context["operations"]:
            if item["op"] in wanted:
                recorded.add(item["op"])
                if self._mine(item):
                    mine.add(item["op"])
        return recorded - mine

    def foreign_operation(self, agent: str, story: str, op: str) -> bool:
        """Whether ``op`` is recorded for this context only under another deployment key."""
        with self._mutex:
            if self._closed:
                raise StateError("state is closed")
            return op in self._foreign_locked(agent, story, (op,))

    def operation(self, agent: str, story: str, op: str) -> dict | None:
        for item in self._masked_ops(agent, story):
            if item["op"] == op:
                return item
        return None

    def operations(self, agent: str, story: str) -> list[dict]:
        """Operation records for this context, oldest first.

        A record whose final outcome is not confirmed yet reads ``unknown`` and carries
        ``unconfirmed: True``. It needs a sync, not a reconcile read.
        """
        return self._masked_ops(agent, story)

    def unresolved(self, agent: str, story: str) -> list[str]:
        """Ids whose outcome is still ``unknown``."""
        return [item["op"] for item in self._masked_ops(agent, story) if item["outcome"] == "unknown"]

    def permanently_unknown(self, agent: str, story: str) -> list[str]:
        """Ids persisted as ``permanently_unknown`` (no frontier obtainable)."""
        return [item["op"] for item in self._masked_ops(agent, story) if item["outcome"] == "permanently_unknown"]

    def frontier(self, story: str) -> dict | None:
        """``{"value", "seen_at"}`` for this story, or None when the cache is empty."""
        found = self._view()["frontiers"].get(story)
        if found is None or not self._mine(found):
            return None
        return {"value": found["value"], "seen_at": found["seen_at"]}

    def set_frontier(self, story: str, value: int, seen_at: int) -> dict:
        """Remember a frontier observation. Only a higher value is written to disk."""
        story = _require_name(story, "story")
        value = _require_uint(value, "frontier")
        seen_at = _require_uint(seen_at, "seen_at")
        with self._mutex:
            self._require_writable()
            existing = self._doc["frontiers"].get(story)
            if existing is not None and not self._mine(existing):
                # Another deployment's frontier says nothing about this one.
                existing = None
            if existing is not None:
                seen_at = max(seen_at, existing["seen_at"])
            if existing is not None and value <= existing["value"]:
                self._remember_frontier(story, existing["value"], seen_at)
                return {"value": existing["value"], "seen_at": seen_at}
            frontiers = dict(self._doc["frontiers"])
            frontiers[story] = {"value": value, "seen_at": seen_at, "deployment": self.deployment}
            updated = dict(self._doc)
            updated["frontiers"] = frontiers
            self._persist(updated)
            return {"value": value, "seen_at": seen_at}

    def _remember_frontier(self, story: str, value: int, seen_at: int) -> None:
        frontiers = dict(self._doc["frontiers"])
        frontiers[story] = {"value": value, "seen_at": seen_at, "deployment": self.deployment}
        updated = dict(self._doc)
        updated["frontiers"] = frontiers
        self._doc = updated
        self._mark_stale()

    def processed(self, agent: str, story: str):
        """The last processed position for this context, or None."""
        context = _lookup(self._view(), agent, story)
        if context is None or not self._mine(context):
            return None
        position = context.get("processed")
        if position is None:
            return None
        return _json_copy(position, "processed position")

    def set_processed(self, agent: str, story: str, position) -> None:
        """Remember the last processed position for this context, then fsync."""
        agent = _require_name(agent, "agent")
        story = _require_name(story, "story")
        position = _json_copy(position, "processed position")
        with self._mutex:
            self._require_writable()
            context = _context_copy(_lookup(self._doc, agent, story))
            context["processed"] = position
            context["deployment"] = self.deployment
            self._persist(_put_context(self._doc, agent, story, context))

    def save_checkpoint(self, contexts: list[dict], checkpoint_id: str) -> str:
        """Store processed positions under ``checkpoint_id`` and fsync.

        Each item is ``{"agent", "story", "position"}``. The position is also
        saved as that context's last processed position. The caller mints
        ``checkpoint_id`` (a ``k1.`` token from the token module).
        """
        if not isinstance(contexts, list):
            raise StateError("checkpoint contexts must be a list")
        checkpoint_id = _require_name(checkpoint_id, "checkpoint id")
        copied = []
        for item in contexts:
            if not isinstance(item, dict) or not {"agent", "story", "position"} <= set(item):
                raise StateError("checkpoint context needs agent, story, and position")
            copied.append({
                "agent": _require_name(item["agent"], "agent"),
                "story": _require_name(item["story"], "story"),
                "position": _json_copy(item["position"], "processed position"),
            })
        with self._mutex:
            self._require_writable()
            if checkpoint_id in self._doc["checkpoints"]:
                raise StateError("checkpoint id already recorded")
            for item in copied:
                found = _lookup(self._doc, item["agent"], item["story"])
                stored = None if found is None or not self._mine(found) else found.get("processed")
                old = processed_key(stored)
                new = processed_key(item["position"])
                if old is not None and new is not None and new < old:
                    raise StateError("processed position regressed")
            checkpoints = dict(self._doc["checkpoints"])
            checkpoints[checkpoint_id] = {"contexts": copied, "deployment": self.deployment}
            updated = dict(self._doc)
            updated["checkpoints"] = checkpoints
            for item in copied:
                context = _context_copy(_lookup(updated, item["agent"], item["story"]))
                context["processed"] = item["position"]
                context["deployment"] = self.deployment
                updated = _put_context(updated, item["agent"], item["story"], context)
            self._persist(updated)
        return checkpoint_id

    def checkpoint(self, checkpoint_id: str) -> dict | None:
        """``{"contexts": [...]}`` saved under the current key, or None."""
        found = self._view()["checkpoints"].get(checkpoint_id)
        if found is None or not self._mine(found):
            return None
        return {"contexts": _json_copy(found["contexts"], "checkpoint")}

    def foreign_checkpoint(self, checkpoint_id: str) -> bool:
        """Whether ``checkpoint_id`` was saved under another deployment key."""
        found = self._view()["checkpoints"].get(checkpoint_id)
        return found is not None and not self._mine(found)
