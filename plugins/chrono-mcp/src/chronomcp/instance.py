"""This server's view of the deployment in its work directory.

``Instance.run`` calls ``<work_dir>/bin/chronolog-instance`` (``tools/deploy/chronolog_instance.py``),
which starts, inspects and stops the deployment and prints one JSON object.

``Instance.attach`` takes the attach lease: ``<work_dir>/monitor/mcp-attach/<random>.json`` with this
process's pid, start time and identity, under an ``flock`` held until ``detach`` or process exit.
``chronolog-instance status`` counts a lease only while that lock is held, and ``down`` refuses while one
is. The work directory must be on a local file system, because ``flock`` over NFS is not reliable.
"""
from __future__ import annotations

import ctypes
import fcntl
import importlib.machinery
import importlib.util
import json
import os
import pathlib
import re
import secrets
import socket
import stat
import subprocess
import sys
import threading
import time
import urllib.parse
from typing import Any, Callable

from chronomcp.backend import ConfigError, load_endpoints

NFS_SUPER_MAGIC = 0x6969
COMMAND_TIMEOUT_S = 30.0
# chronolog-instance waits up to 60 s for the daemons.
START_TIMEOUT_S = 90.0
DOWN_CHECK_S = 5.0
# deploy_local.sh writes 32 hex digits and a newline.
# The whole file: 32 lowercase hex digits and an optional newline, as deploy_local.sh writes it.
_DEPLOYMENT_ID = re.compile(rb"([0-9a-f]{32})\n?")
_DEPLOYMENT_ID_MAX = 33
# deployment_lifecycle.IDENTITY, plus the deployment the record belongs to.
_IDENTITY = ("host", "pid", "uid", "executable", "config", "start_ticks", "boot_id", "deployment_id")


class InstanceError(Exception):
    """chronolog-instance could not be run, or did not answer with JSON."""


class LeaseError(Exception):
    """The attach lease could not be taken."""


class _NoBytecodeLoader(importlib.machinery.SourceFileLoader):
    """Load a deploy module without writing __pycache__ into a shared or read-only install tree."""

    def set_data(self, path: str, data: bytes, *, _mode: int = 0o666) -> None:
        return


def _on_nfs(path: pathlib.Path) -> bool:
    libc = ctypes.CDLL(None, use_errno=True)
    buffer = ctypes.create_string_buffer(256)
    if libc.statfs(os.fsencode(path), buffer) != 0:
        raise OSError(ctypes.get_errno(), os.strerror(ctypes.get_errno()), str(path))
    return ctypes.c_long.from_buffer(buffer).value == NFS_SUPER_MAGIC


def _start_time() -> str:
    return pathlib.Path("/proc/self/stat").read_text().rsplit(")", 1)[1].split()[19]


def _resolved(portal: str) -> str:
    """``protocol://host:port/provider`` with the host as an address, so localhost equals 127.0.0.1."""
    try:
        parts = urllib.parse.urlsplit(portal)
        return f"{parts.scheme}://{socket.gethostbyname(parts.hostname or '')}:{parts.port}{parts.path}"
    except (OSError, ValueError):
        return portal


def resolved_portal(portal: str) -> str:
    """``portal`` with its host as an address, as ``claim`` compares portals."""
    return _resolved(portal)


def _portal_in(path: pathlib.Path) -> str | None:
    """The visor portal the backend loads from this file, with its defaults."""
    try:
        return load_endpoints(path, environ={}).portal.text()
    except ConfigError:
        return None


class Instance:
    """The deployment of one work directory, and this process's lease on it."""

    def __init__(self, work_dir: str | os.PathLike[str] | None, identity: str | None = None):
        self.work_dir = None if work_dir is None else pathlib.Path(work_dir).expanduser().resolve()
        self.identity = identity
        self.lease_error: str | None = None
        # Held through file system work and the wait for a `down`: never take it on an event loop.
        self._lock = threading.Lock()
        self._held: tuple[int, pathlib.Path] | None = None
        self._detached = False

    @property
    def lease(self) -> str | None:
        """The file name of the lease held now, as ``status`` lists it. Does not block."""
        held = self._held
        return None if held is None else held[1].name

    def deployment_id(self) -> str | None:
        """The id in ``<work_dir>/visor/deployment-id``.

        ``deploy_local.sh`` writes it on the first start in a work directory, a restart keeps it, and
        ``--clean`` removes it before the visor catalog, so the next start writes a new one. None when
        there is no work directory or no file, when the path is a symlink or not a regular file, or
        when the file holds anything but 32 lowercase hex digits and an optional newline.
        """
        if self.work_dir is None:
            return None
        try:
            # O_NONBLOCK: opening a FIFO for reading does not wait for a writer.
            fd = os.open(self.work_dir / "visor" / "deployment-id",
                         os.O_RDONLY | os.O_CLOEXEC | os.O_NOFOLLOW | os.O_NONBLOCK)
        except OSError:
            return None
        try:
            if not stat.S_ISREG(os.fstat(fd).st_mode):
                return None
            # One byte more than an id and its newline, so trailing data is seen.
            data = b""
            while len(data) < _DEPLOYMENT_ID_MAX + 1:
                chunk = os.read(fd, _DEPLOYMENT_ID_MAX + 1 - len(data))
                if not chunk:
                    break
                data += chunk
        except OSError:
            return None
        finally:
            os.close(fd)
        match = _DEPLOYMENT_ID.fullmatch(data)
        return None if match is None else match.group(1).decode("ascii")

    def template_portal(self) -> str | None:
        """The portal in ``conf/default-chrono-client-conf.json`` that a start publishes."""
        if self.work_dir is None:
            return None
        return _portal_in(self.work_dir / "conf" / "default-chrono-client-conf.json")

    def claim(self, portal: str) -> bool:
        """Take the lease before a Connect to ``portal``.

        False, with the reason in ``lease_error``, ONLY when there is no installed ChronoLog tree,
        the work directory is on NFS, or ``portal`` is known to name another deployment. Raises
        LeaseError whenever ``portal`` is this work directory's portal (or another deployment is
        not proven) and no live Running visor is confirmed (including when ``bin/chronolog-instance``
        is missing from a local work directory whose config matches ``portal``), or when the lease
        is refused, or when the deployment's identity changes after the lease is held. InstanceError
        when chronolog-instance cannot tell.

        The status check, the lease and the second read of the visor's lifecycle identity run here, in
        the caller's worker step, so a cancelled caller cannot split them."""
        if self._held is not None:
            return True
        if self.work_dir is None or not self.work_dir.exists():
            self.lease_error = "the server has no work directory with an installed ChronoLog tree"
            return False
        if _on_nfs(self.work_dir):
            self.lease_error = f"{self.work_dir} is on NFS, where flock is not reliable"
            return False
        script = self.work_dir / "bin" / "chronolog-instance"
        if not script.exists():
            generated = _portal_in(self.work_dir / "conf" / "chrono-client-conf.json")
            template = self.template_portal()
            known = [candidate for candidate in (generated, template) if isinstance(candidate, str)]
            if any(_resolved(candidate) == _resolved(portal) for candidate in known):
                self.lease_error = f"{script} is missing; cannot take an attach lease for {self.work_dir}"
                raise LeaseError(self.lease_error)
            if known:
                self.lease_error = self._conflict(portal, generated or template)
                return False
            self.lease_error = "the server has no work directory with an installed ChronoLog tree"
            return False
        status = self.run("status")
        if not status["ok"]:
            raise InstanceError(status["message"])
        # Context tools connect without a lease only when the client configuration is known to name
        # another deployment (or on NFS). A fresh tree, stopped tree, starting window, stopping
        # tree, or unknown state on this work directory's portal is not another deployment.
        generated = (status.get("endpoints") or {}).get("portal")
        template = self.template_portal()
        state = status.get("state")
        daemons = status.get("daemons") or []
        inactive = state == "stopped" or (state == "starting" and all(d.get("gone") for d in daemons))
        if inactive:
            known = [candidate for candidate in (generated, template) if isinstance(candidate, str)]
            shown = template or generated
        else:
            own = generated if isinstance(generated, str) else template
            known = [own] if isinstance(own, str) else []
            shown = own
        if not known:
            self.lease_error = f"the deployment in {self.work_dir} has no configured portal"
            raise LeaseError(self.lease_error)
        if not any(_resolved(candidate) == _resolved(portal) for candidate in known):
            self.lease_error = self._conflict(portal, shown)
            return False
        if state == "stopping":
            self.lease_error = "the deployment is being stopped"
            raise LeaseError(self.lease_error)
        if not isinstance(generated, str) or _resolved(generated) != _resolved(portal):
            if self._visor_present(status):
                self.lease_error = f"the ChronoVisor of {self.work_dir} is not a live running process"
            else:
                self.lease_error = f"no ChronoVisor of {self.work_dir} runs (deployment is {state})"
            raise LeaseError(self.lease_error)
        identity = self._visor_identity(status)
        if identity is None:
            if self._visor_present(status):
                self.lease_error = f"the ChronoVisor of {self.work_dir} is not a live running process"
            else:
                self.lease_error = f"no ChronoVisor of {self.work_dir} runs (deployment is {state})"
            raise LeaseError(self.lease_error)
        if not self.attach():
            raise LeaseError(self.lease_error or "this server has detached")
        try:
            # The lease is held. Read the lifecycle record again before Connect: the deployment that
            # matched above may have stopped, and another may now be listening on its portal.
            again = self.run("status")
            if not again["ok"]:
                raise InstanceError(again["message"])
            if (self._visor_identity(again) != identity
                    or self._conflict(portal, (again.get("endpoints") or {}).get("portal")) is not None):
                self.lease_error = f"the deployment in {self.work_dir} changed after its lease was taken"
                raise LeaseError(self.lease_error)
        except Exception:
            self.release()
            raise
        return True

    def _conflict(self, portal: str, own: object) -> str | None:
        if isinstance(own, str) and _resolved(own) == _resolved(portal):
            return None
        shown = own if isinstance(own, str) else "nothing"
        return (f"this server's client configuration names the portal {portal}, but the deployment "
                f"in {self.work_dir} answers at {shown}; restart the server with --client-conf "
                f"{self.work_dir / 'conf' / 'chrono-client-conf.json'}")

    def _visor_identity(self, status: dict[str, Any]) -> dict[str, Any] | None:
        """The running visor's lifecycle-record identity, not merely that a visor process is alive.

        The file ``<config>.lifecycle.json`` has to match the recorded process (``same_identity``
        and ``deployment_id``), with state Running and status 0, and that process must be live
        (``matching``). None when it does not."""
        deployment_id = status.get("deployment_id")
        visors = [daemon for daemon in status.get("daemons") or []
                  if daemon.get("component") == "visor" and not daemon.get("gone")]
        if len(visors) != 1 or not deployment_id:
            return None
        config = visors[0].get("config")
        if not isinstance(config, str) or not config:
            return None
        try:
            record = json.loads(pathlib.Path(config + ".lifecycle.json").read_text())
        except (OSError, ValueError):
            return None
        if not isinstance(record, dict):
            return None
        if record.get("pid") != visors[0].get("pid") or record.get("deployment_id") != deployment_id:
            return None
        if record.get("state") != "Running" or record.get("status") != 0:
            return None
        # lifecycle.status reports the original zombie as alive. matching does not: the live record
        # carries the executable and argv a zombie no longer has.
        saved = self._recorded_process(visors[0].get("pid"), config, deployment_id)
        if saved is None:
            return None
        lifecycle = self._lifecycle()
        if not lifecycle.same_identity(record, saved) or saved.get("deployment_id") != deployment_id:
            return None
        try:
            observed = lifecycle.process_identity(saved["pid"])
        except OSError:
            return None
        if not lifecycle.matching(observed, saved):
            return None
        return {key: record.get(key) for key in _IDENTITY}

    def _visor_present(self, status: dict[str, Any]) -> bool:
        """A visor process of this deployment that status does not call gone, including one still starting."""
        return any(daemon.get("component") == "visor" and not daemon.get("gone")
                   for daemon in status.get("daemons") or [])

    def _recorded_process(self, pid: object, config: str, deployment_id: object) -> dict[str, Any] | None:
        """The lifecycle inventory record, which has the argv ``matching`` compares."""
        root = self.work_dir / "monitor" / "lifecycle"
        if not root.is_dir():
            return None
        host = socket.gethostname()
        for path in sorted(root.glob("*.json")):
            if path.name == "deployment.json":
                continue
            try:
                saved = json.loads(path.read_text())
            except (OSError, ValueError):
                continue
            if (isinstance(saved, dict)
                    and saved.get("host") == host
                    and saved.get("component") == "visor"
                    and saved.get("pid") == pid
                    and saved.get("config") == config
                    and saved.get("deployment_id") == deployment_id):
                return saved
        return None

    def _lifecycle(self) -> Any:
        """The work directory's deployment_lifecycle module, whose ``matching`` rejects a zombie."""
        module = getattr(self, "_lifecycle_mod", None)
        if module is not None:
            return module
        path = self.work_dir / "tools" / "deploy" / "deployment_lifecycle.py"
        name = f"_chronolog_lifecycle_{id(self)}"
        spec = importlib.util.spec_from_file_location(name, path, loader=_NoBytecodeLoader(name, str(path)))
        if spec is None or spec.loader is None:
            raise InstanceError(f"{path} cannot be loaded")
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        self._lifecycle_mod = module
        return module

    def attach(self) -> bool:
        """Take the lease unless it is held. A failure is kept in ``lease_error`` and returns False.
        After ``detach`` nothing is taken."""
        with self._lock:
            if self._held is not None:
                return True
            if self._detached or self.work_dir is None or not self.work_dir.is_dir():
                return False
            try:
                self._take()
            except (OSError, LeaseError) as error:
                self.lease_error = str(error)
                return False
            self.lease_error = None
            return True

    def _take(self) -> None:
        root = self.work_dir / "monitor" / "mcp-attach"
        root.mkdir(parents=True, exist_ok=True)
        if _on_nfs(root):
            raise LeaseError(f"{root} is on NFS, where flock is not reliable")
        name = secrets.token_hex(16)
        pending, path = root / f"{name}.tmp", root / f"{name}.json"
        fd = os.open(pending, os.O_RDWR | os.O_CREAT | os.O_EXCL | os.O_CLOEXEC, 0o644)
        try:
            # Locked before it gets the name status looks for, so it is never seen unlocked.
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            holder = {"pid": os.getpid(), "start_time": _start_time(), "identity": self.identity}
            os.write(fd, json.dumps(holder).encode())
            os.rename(pending, path)
            self._refuse_during_down()
        except BaseException:
            try:
                for leftover in (pending, path):
                    leftover.unlink(missing_ok=True)
            finally:
                os.close(fd)
            raise
        self._held = fd, path

    def _refuse_during_down(self) -> None:
        """``down`` takes instance.lock before it reads the leases, and the lease is in place before
        this reads the lock, so either ``down`` counts this server or this server sees ``down``."""
        deadline = time.monotonic() + DOWN_CHECK_S
        while True:
            try:
                fd = os.open(self.work_dir / "monitor" / "instance.lock", os.O_RDONLY | os.O_CLOEXEC)
            except FileNotFoundError:
                return
            try:
                fcntl.flock(fd, fcntl.LOCK_SH | fcntl.LOCK_NB)
                return
            except BlockingIOError:
                try:
                    holder = json.loads(os.pread(fd, 4096, 0))
                except ValueError:
                    holder = {}  # the holder has not written its record yet
            finally:
                os.close(fd)
            if holder and holder.get("action") != "down":
                return
            # A `down` that is still checking may yet be refused, and then it lets go of the lock.
            if holder.get("stopping") or self._detached or time.monotonic() >= deadline:
                raise LeaseError("the deployment is being stopped")
            time.sleep(0.02)

    def detach(self) -> None:
        """Drop the lease for good."""
        self._detached = True  # before the lock, so an attach that waits for a `down` gives up
        self.release()

    def release(self) -> None:
        """Drop the lease. Closing the file is what drops it: a file that cannot be removed stays, and
        ``status`` does not count it."""
        with self._lock:
            if self._held is None:
                return
            (fd, path), self._held = self._held, None
            try:
                path.unlink(missing_ok=True)
            except OSError as error:
                self.lease_error = f"cannot remove the released lease: {error}"
            finally:
                os.close(fd)

    def run(self, *arguments: str, timeout: float = COMMAND_TIMEOUT_S,
            on_start: Callable[[], None] | None = None) -> dict[str, Any]:
        """Run chronolog-instance and return its JSON object, whose ``ok`` says whether it did what was
        asked. The command gets its own session, so a signal to this server does not cut a start short."""
        if self.work_dir is None:
            raise InstanceError("the server has no work directory (--work-dir)")
        script = self.work_dir / "bin" / "chronolog-instance"
        if not script.exists():
            raise InstanceError(f"{script} does not exist; --work-dir must name an installed ChronoLog tree")
        process = subprocess.Popen(
            [sys.executable, str(script), "--work-dir", str(self.work_dir), *arguments],
            stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
            env=self._environment(), start_new_session=True)
        if on_start is not None:
            on_start()
        try:
            output, errors = process.communicate(timeout=timeout)
        except subprocess.TimeoutExpired:
            # Left running: killing a start half way leaves more to clean up than letting it end.
            raise InstanceError(f"chronolog-instance {arguments[0]} is still running after {timeout:g} s; "
                                f"instance_list shows how it ends") from None
        try:
            reply = json.loads(output)
            if not isinstance(reply, dict) or "ok" not in reply:
                raise ValueError
        except ValueError:
            detail = (errors or output).strip()[-1000:]
            raise InstanceError(f"chronolog-instance {arguments[0]} exited {process.returncode} "
                                f"without a JSON reply: {detail}") from None
        return reply

    def _environment(self) -> dict[str, str]:
        """The environment without what bin/chronolog-mcp adds for this server or deploy switches
        that would override explicit instance_control arguments: the packages of its venv and the
        install tree's libraries must not reach the deploy scripts' own python3, jq and bash."""
        environment = dict(os.environ)
        for name in ("PYTHONPATH", "WAL_ENABLED", "LIVE_TAIL"):
            environment.pop(name, None)
        own = str(self.work_dir / "lib")
        paths = [item for item in environment.pop("LD_LIBRARY_PATH", "").split(":") if item and item != own]
        if paths:
            environment["LD_LIBRARY_PATH"] = ":".join(paths)
        return environment
