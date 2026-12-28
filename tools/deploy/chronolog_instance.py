#!/usr/bin/env python3
"""Start, inspect and stop the ChronoLog deployment of one work directory.

Installed beside deploy_local.sh, with bin/chronolog-instance linking here:

    chronolog-instance up [-k N] [-r N] [--wal] [--live-tail]
    chronolog-instance status [--probe]
    chronolog-instance down [--force]
    chronolog-instance restart-keeper N

Every command prints one JSON object on stdout. Exit status: 0 done, 1 refused or
failed (`verdict` is refused, busy, failed or error), 2 wrong arguments.

Daemon state comes from deployment_lifecycle.py and from the file each daemon
publishes as <config>.lifecycle.json. A daemon is ready when that file says Running
with status 0 for exactly the recorded process. <config>.ready.json is not a
startup file: a keeper writes it while it stops.

Files under <work_dir>/monitor:
  instance.lock          flock held by up, down (through its detached stop) and
                         restart-keeper. deploy_local.sh inherits it, so the lock
                         outlives a killed caller until the deploy script is done.
  instance-up.log        output of the last deploy_local.sh -d
  instance-restart.log   output of the last deploy_local.sh --restart-keeper
  instance-down.log      output of the last deploy_local.sh -s
  instance-down.json     how that stop ended
  mcp-attach/*.json      one per attached MCP server, which holds an flock on it
                         (plugins/chrono-mcp/src/chronomcp/instance.py)

flock over NFS is not reliable, so the work directory must be on a local file system.
"""
import argparse
import contextlib
import ctypes
import fcntl
import json
import os
from pathlib import Path
import re
import shlex
import socket
import subprocess
import sys
import time
import urllib.parse

TOOLS = Path(__file__).resolve().parent
sys.path.insert(0, str(TOOLS))
sys.dont_write_bytecode = True  # the install tree may be read-only or shared
import deployment_lifecycle as lifecycle  # noqa: E402

READY_TIMEOUT_S = 60.0
LOCK_WAIT_S = 1.0
# How long `down` watches for a stop that the lifecycle refuses right away.
REFUSAL_WAIT_S = 2.0
POLL_S = 0.1
LOG_LINES = 40
# What deploy_local.sh --stop adds to shutdown_confirm_timeout_secs, and the
# value it uses when the template has none.
STOP_MARGIN_S = 180
DEFAULT_CONFIRM_S = 150
ABANDONED_LEASE_S = 60
NFS_SUPER_MAGIC = 0x6969
ANSI = re.compile(r'\x1b\[[0-9;]*m')


class Refused(Exception):
    """The command did not do what was asked; `details` go into the JSON reply."""

    def __init__(self, verdict, message, **details):
        super().__init__(message)
        self.verdict = verdict
        self.details = details


class JsonParser(argparse.ArgumentParser):
    def error(self, message):
        emit({'ok': False, 'verdict': 'invalid_argument', 'message': message})
        raise SystemExit(2)


def emit(value):
    try:
        print(json.dumps(value, separators=(',', ':')), flush=True)
    except BrokenPipeError:
        # The caller went away; the work is done either way.
        os.dup2(os.open(os.devnull, os.O_WRONLY), 1)


def load(path):
    """The JSON object in `path`, or None when it is missing or not one."""
    try:
        value = json.loads(Path(path).read_text())
    except (OSError, ValueError):
        return None
    return value if isinstance(value, dict) else None


def dig(value, *keys):
    for key in keys:
        value = value.get(key) if isinstance(value, dict) else None
    return value


def tail(path, lines=LOG_LINES):
    try:
        return [ANSI.sub('', line) for line in Path(path).read_text(errors='replace').splitlines()[-lines:]]
    except OSError:
        return []


def on_nfs(path):
    libc = ctypes.CDLL(None, use_errno=True)
    buffer = ctypes.create_string_buffer(256)
    if libc.statfs(os.fsencode(path), buffer) != 0:
        raise OSError(ctypes.get_errno(), os.strerror(ctypes.get_errno()), str(path))
    return ctypes.c_long.from_buffer(buffer).value == NFS_SUPER_MAGIC


# instance.lock -------------------------------------------------------------------


def process_alive(holder):
    try:
        observed = lifecycle.process_identity(holder['pid'])
    except (OSError, KeyError, IndexError):
        return False
    return observed is not None and observed['start_ticks'] == holder.get('start_ticks')


def read_holder(fd):
    try:
        value = json.loads(os.pread(fd, 4096, 0))
    except (OSError, ValueError):
        return None
    return value if isinstance(value, dict) else None


class InstanceLock:
    """The exclusive flock on monitor/instance.lock, with the holder's command in the file."""

    def __init__(self, work, action, command):
        self.path = work/'monitor/instance.lock'
        self.holder = {'action': action, 'command': command}
        self.fd = None

    def acquire(self):
        self.path.parent.mkdir(parents=True, exist_ok=True)
        if on_nfs(self.path.parent):
            raise Refused('refused', f'{self.path.parent} is on NFS, where flock is not reliable; '
                                     'use a work directory on a local file system')
        self.fd = os.open(self.path, os.O_RDWR | os.O_CREAT, 0o644)
        deadline = time.monotonic()+LOCK_WAIT_S
        while True:
            try:
                fcntl.flock(self.fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                break
            except BlockingIOError:
                # A status call holds the lock for an instant, and a new holder has not
                # written its record yet; neither is a live recorded holder.
                holder = read_holder(self.fd)
                if (holder and process_alive(holder)) or time.monotonic() >= deadline:
                    os.close(self.fd)
                    self.fd = None
                    name = holder['command'] if holder and holder.get('command') else 'another command'
                    raise Refused('busy', f'{name} holds {self.path}; try again when it is done',
                                  operation=holder) from None
                time.sleep(0.02)
        self.record(os.getpid())

    def record(self, pid):
        identity = lifecycle.process_identity(pid) or {}
        self.holder.update(pid=pid, start_ticks=identity.get('start_ticks'))
        os.ftruncate(self.fd, 0)
        os.pwrite(self.fd, json.dumps(self.holder).encode(), 0)

    def release(self, handed_over=False):
        """Close our descriptor. When a child still holds the lock its record stays."""
        if self.fd is None:
            return
        if not handed_over:
            os.ftruncate(self.fd, 0)
        os.close(self.fd)
        self.fd = None


@contextlib.contextmanager
def locked(work, action, command):
    lock = InstanceLock(work, action, command)
    lock.acquire()
    lock.children = []
    try:
        yield lock
    finally:
        lock.release(handed_over=any(child.poll() is None for child in lock.children))


def current_operation(work):
    """The record of the command that holds instance.lock, or None when the lock is free."""
    try:
        fd = os.open(work/'monitor/instance.lock', os.O_RDONLY)
    except FileNotFoundError:
        return None
    try:
        # Shared, so two status calls never block each other.
        fcntl.flock(fd, fcntl.LOCK_SH | fcntl.LOCK_NB)
        return None
    except BlockingIOError:
        return read_holder(fd) or {'action': None, 'command': None}
    finally:
        os.close(fd)


# attach leases -------------------------------------------------------------------


def attached_servers(work):
    """Live attach leases. A lease counts only while its owner holds the flock; a file whose lock
    is free belongs to a server that is gone, and is removed."""
    holders = []
    root = work/'monitor/mcp-attach'
    for path in sorted(root.glob('*')):
        # A server locks its lease as <random>.tmp and then renames it to <random>.json.
        pending = path.suffix == '.tmp'
        if not pending and path.suffix != '.json':
            continue
        try:
            fd = os.open(path, os.O_RDONLY)
        except FileNotFoundError:
            continue
        try:
            if pending and time.time()-os.fstat(fd).st_mtime < ABANDONED_LEASE_S:
                continue
            try:
                fcntl.flock(fd, fcntl.LOCK_SH | fcntl.LOCK_NB)
            except BlockingIOError:
                if not pending:
                    record = read_holder(fd) or {}
                    holders.append({'lease': path.name, 'pid': record.get('pid'),
                                    'start_time': record.get('start_time'), 'identity': record.get('identity')})
            else:
                # One that cannot be removed is still not counted.
                with contextlib.suppress(OSError):
                    path.unlink()
        finally:
            os.close(fd)
    return holders


# status --------------------------------------------------------------------------


def daemon_index(record):
    found = re.search(r'-(\d+)\.json$', record.get('config', ''))
    return int(found.group(1)) if found else 1


def daemon_name(daemon):
    return 'visor' if daemon['component'] == 'visor' else f"{daemon['component']} {daemon['index']}"


def describe_daemon(record):
    """One recorded daemon. `published` is the state it wrote for itself, None when its file is
    missing or belongs to another process. `ready` requires a live matching process, not a zombie."""
    status = load(record['status_file']) or {}
    own = (lifecycle.same_identity(status, record)
           and status.get('deployment_id') == record.get('deployment_id'))
    published = status.get('state') if own else None
    live, zombie = False, False
    if record['state'] == 'alive':
        try:
            observed = lifecycle.process_identity(record['pid'])
        except OSError:
            observed = None
        live = lifecycle.matching(observed, record)
        zombie = not live and lifecycle.original_zombie(observed, record)
    return {'component': record['component'], 'index': daemon_index(record), 'pid': record['pid'],
            'config': record['config'], 'state': record['state'], 'gone': record['gone'], 'published': published,
            'zombie': zombie, 'ready': live and published == 'Running' and status.get('status') == 0}


def observe(work, manifest):
    """The recorded daemons and why the inventory was refused, if it was."""
    try:
        records, problem = lifecycle.inventory(work)['records'], None
    except (OSError, ValueError, KeyError, RuntimeError) as error:
        # The inventory refuses as a whole, for an unrecorded process for one. The
        # manifest still names the daemons.
        problem = str(error)
        records = [dict(record) for record in manifest.get('records', [])]
        for record in records:
            record['state'] = lifecycle.status(record)
            record['gone'] = record['state'] == 'stopped' or lifecycle.proved_gone(record)
    order = ('visor', 'grapher', 'player', 'keeper')
    daemons = [describe_daemon(record) for record in records]
    return sorted(daemons, key=lambda daemon: (order.index(daemon['component']), daemon['index'])), problem


def deployment_state(work, manifest, daemons, problem, operation):
    """(state, reason). The reason is None when the state needs no explanation."""
    if operation and operation.get('stopping'):
        return 'stopping', None
    state, reason = observed_state(work, manifest, daemons, problem)
    # An `up` that finds the deployment ready also holds the lock for a moment.
    if state != 'ready' and operation and operation.get('action') in ('up', 'restart-keeper'):
        return 'starting', None
    return state, reason


def observed_state(work, manifest, daemons, problem):
    recorded = manifest.get('state')
    if recorded in ('starting', 'stopping') and lifecycle.lifecycle_helpers(work):
        # deploy_local.sh was run directly, without instance.lock.
        return recorded, None
    if problem is not None:
        return 'unknown', problem
    gone = [daemon for daemon in daemons if daemon['gone']]
    if len(gone) == len(daemons):
        unclean = [daemon_name(daemon) for daemon in gone if daemon['state'] != 'stopped']
        return 'stopped', f"exited without an orderly stop: {', '.join(unclean)}" if unclean else None
    if gone:
        named = f"not running: {', '.join(daemon_name(daemon) for daemon in gone)}"
        return 'partial', named if recorded != 'starting' else f'the last start did not finish; {named}'
    unclear = [daemon_name(daemon) for daemon in daemons if daemon['state'] != 'alive']
    if unclear:
        return 'unknown', f"the process of these daemons cannot be verified: {', '.join(unclear)}"
    if recorded == 'stopping':
        return 'unknown', 'the last stop did not finish; every daemon is still there'
    if recorded != 'running':
        return 'partial', 'the last start did not finish; the daemons listed are the ones it launched'
    waiting = [daemon for daemon in daemons if not daemon['ready']]
    if not waiting:
        return 'ready', None
    named = ', '.join(
        f"{daemon_name(daemon)} ({'zombie' if daemon.get('zombie') else (daemon['published'] or 'no status yet')})"
        for daemon in waiting)
    if any(daemon.get('zombie') or daemon['published'] for daemon in waiting):
        return 'unknown', f'alive but not running normally: {named}'
    return 'starting', f'not ready yet: {named}'


def endpoint(configuration, service):
    rpc = dig(configuration, 'chrono_client', service, 'rpc')
    try:
        return (f"{rpc['protocol_conf']}://{rpc['service_ip']}:{rpc['service_base_port']}"
                f"/{rpc['service_provider_id']}")
    except (KeyError, TypeError):
        return None


def resolved_portal(portal):
    try:
        parts = urllib.parse.urlsplit(portal)
        return f"{parts.scheme}://{socket.gethostbyname(parts.hostname or '')}:{parts.port}{parts.path}"
    except (OSError, ValueError):
        return portal


def same_everywhere(values):
    """The one value all keepers share; None without keepers or when they differ."""
    return values[0] if values and all(value == values[0] for value in values) else None


def probe_portal(configuration):
    rpc = dig(configuration, 'chrono_client', 'VisorClientPortalService', 'rpc') or {}
    host, port = rpc.get('service_ip'), rpc.get('service_base_port')
    if host is None or port is None:
        return {'portal_accepts': False, 'error': 'no generated client configuration'}
    try:
        with socket.create_connection((host, port), timeout=1):
            return {'portal_accepts': True}
    except OSError as error:
        return {'portal_accepts': False, 'error': str(error)}


def still_running(daemons):
    return [{key: daemon[key] for key in ('component', 'index', 'pid', 'config')}
            for daemon in daemons if not daemon['gone']]


def survey(work, probe=False, operation=None):
    """Everything `status` reports. `operation` replaces the lock's holder when the caller is it."""
    if operation is None:
        operation = current_operation(work)
    manifest = load(lifecycle.manifest_path(work)) or {}
    daemons, problem = observe(work, manifest)
    state, reason = deployment_state(work, manifest, daemons, problem, operation)
    keeper_confs = [load(path) or {} for path in sorted((work/'conf').glob('chrono-keeper-conf-*.json'))
                    if re.search(r'-\d+\.json$', path.name)]
    client = load(work/'conf/chrono-client-conf.json')
    result = {
        'state': state, 'reason': reason, 'work_dir': str(work), 'deployment_id': manifest.get('id'),
        'keepers': sum(daemon['component'] == 'keeper' for daemon in daemons),
        'groups': sum(daemon['component'] == 'grapher' for daemon in daemons),
        'wal': same_everywhere([dig(conf, 'chrono_keeper', 'WAL', 'enabled') is True for conf in keeper_confs]),
        'live_tail': same_everywhere([dig(conf, 'chrono_keeper', 'DataStoreInternals', 'live_tail_read') is True
                                      for conf in keeper_confs]),
        'daemons': daemons,
        'endpoints': {'portal': endpoint(client, 'VisorClientPortalService'),
                      'query': endpoint(client, 'ClientQueryService')},
        'attached': attached_servers(work), 'operation': operation or None}
    last_stop = load(work/'monitor/instance-down.json')
    if last_stop and last_stop.get('deployment_id') == manifest.get('id'):
        result['last_stop'] = last_stop
        # 'ready' too: the lifecycle can refuse a stop before it changes anything.
        if state in ('ready', 'unknown', 'partial') and not last_stop['ok']:
            result['reason'] = '; '.join(filter(None, (reason, last_stop['reason'])))
            result['still_running'] = still_running(daemons)
    if probe:
        result['probe'] = probe_portal(client)
    return result


# running deploy_local.sh ---------------------------------------------------------


def deploy(work, lock, log, *arguments):
    """Start deploy_local.sh with its output in `log`. It inherits the lock; the daemons it launches
    do not, because deployment_lifecycle.launch closes every other descriptor."""
    environment = {key: value for key, value in os.environ.items() if key not in ('WAL_ENABLED', 'LIVE_TAIL')}
    with open(log, 'w') as output:
        child = subprocess.Popen(['bash', str(TOOLS/'deploy_local.sh'), *arguments, '-w', str(work)],
                                 stdin=subprocess.DEVNULL, stdout=output, stderr=subprocess.STDOUT,
                                 env=environment, pass_fds=(lock.fd,))
    lock.children.append(child)
    return child


def lifecycle_replies(log):
    """The JSON lines deployment_lifecycle.py printed into a deploy log."""
    replies = []
    try:
        lines = Path(log).read_text(errors='replace').splitlines()
    except OSError:
        return replies
    for line in lines:
        if line.startswith('{'):
            with contextlib.suppress(ValueError):
                replies.append(json.loads(line))
    return [reply for reply in replies if isinstance(reply, dict)]


def failure_reasons(log):
    reasons = []
    for reply in lifecycle_replies(log):
        if reply.get('status') not in (0, None) and reply.get('reason') and reply['reason'] not in reasons:
            reasons.append(reply['reason'])
    return '; '.join(reasons)


def launch_log_times(work):
    return {path: path.stat().st_mtime_ns for path in (work/'monitor').glob('chrono-*.launch.log')}


def wait_ready(work, child, deadline, is_ready):
    """Wait until the deploy script exits 0 and `is_ready(status)` holds; it returns None when
    that can no longer happen. Returns (ready, status)."""
    while True:
        code = child.poll()
        if code not in (None, 0):
            return False, None
        if code == 0:
            current = survey(work, operation={})
            ready = is_ready(current)
            if ready or ready is None:
                return bool(ready), current
        if time.monotonic() >= deadline:
            return False, None
        time.sleep(POLL_S)


def start_failure(work, child, log, before, what, timeout):
    """The reply for a start that failed or ran out of time. Launched daemons are left as they are."""
    code = child.poll()
    logs = {path.name: tail(path) for path, changed in sorted(launch_log_times(work).items())
            if before.get(path) != changed}
    if code is None:
        message = f'{what}: deploy_local.sh is still running after {timeout:g} s'
    else:
        message = f'{what}: deploy_local.sh exited {code}'
    current = survey(work, operation={} if code is not None else None)
    reasons = failure_reasons(log) or (current['reason'] if code == 0 else None)
    current.update(deploy_status=code, deploy_log=str(log), deploy_output=tail(log), launch_logs=logs)
    return Refused('failed', f'{message}: {reasons}' if reasons else message, **current)


# commands ------------------------------------------------------------------------


def requested(args, work):
    """What `up` should end up with. A switch that is not given keeps the template's value, as
    deploy_local.sh does, so the same command twice asks for the same deployment."""
    template = load(work/'conf/default-chrono-conf.json')

    def enabled(flag, variable):
        return flag or os.environ.get(variable) in ('1', 'true')

    wal, live_tail = enabled(args.wal, 'WAL_ENABLED'), enabled(args.live_tail, 'LIVE_TAIL')
    switches = (['--wal'] if wal else []) + (['--live-tail'] if live_tail else [])
    return switches, {
        'keepers': args.keepers, 'groups': args.groups,
        'wal': wal or dig(template, 'chrono_keeper', 'WAL', 'enabled') is True,
        'live_tail': live_tail or dig(template, 'chrono_keeper', 'DataStoreInternals', 'live_tail_read') is True}


def up(args, work):
    if args.groups > args.keepers:
        raise Refused('refused', f'{args.groups} recording groups need at least as many keepers')
    with locked(work, 'up', args.text) as lock:
        current = survey(work, operation={})
        if args.expect_portal:
            template = endpoint(load(work/'conf/default-chrono-client-conf.json'), 'VisorClientPortalService')
            target = template if current['state'] == 'stopped' else (dig(current, 'endpoints', 'portal') or template)
            if not isinstance(target, str) or resolved_portal(target) != resolved_portal(args.expect_portal):
                shown = target if isinstance(target, str) else 'nothing'
                raise Refused(
                    'refused',
                    f"this server's client configuration names the portal {args.expect_portal}, but the "
                    f"deployment in {work} answers at {shown}; restart the server with --client-conf "
                    f"{work/'conf/chrono-client-conf.json'}; nothing was started",
                    **current,
                )
        switches, wanted = requested(args, work)
        if current['state'] == 'ready':
            different = {key: {'running': current[key], 'requested': value}
                         for key, value in wanted.items() if current[key] != value}
            if different:
                named = ', '.join(f"{key} is {item['running']}, requested {item['requested']}"
                                  for key, item in different.items())
                raise Refused('refused', f'the running deployment differs: {named}; stop it with '
                                         "'chronolog-instance down' first", difference=different, **current)
            return dict(current, changed=False)
        if current['state'] != 'stopped':
            hint = "'chronolog-instance down' stops it"
            gone_daemons = [daemon for daemon in current['daemons'] if daemon['gone']]
            dead_keepers = [daemon['index'] for daemon in gone_daemons if daemon['component'] == 'keeper']
            dead_others = [daemon for daemon in gone_daemons if daemon['component'] != 'keeper']
            manifest = load(lifecycle.manifest_path(work)) or {}
            if gone_daemons:
                pids = ' '.join(str(daemon['pid']) for daemon in current['daemons'] if not daemon['gone'])
                hint = f'the managed stop refuses it, so stop the daemons that are left by hand: pid {pids}'
            if dead_keepers and not dead_others and manifest.get('state') == 'running':
                # The managed stop refuses until a killed keeper's record is replaced.
                hint = f"relaunch that keeper first with 'chronolog-instance restart-keeper {dead_keepers[0]}'"
            why = f" ({current['reason']})" if current['reason'] else ''
            raise Refused('refused', f"the deployment is {current['state']}{why}; {hint}", **current)
        log, before = work/'monitor/instance-up.log', launch_log_times(work)
        deadline = time.monotonic()+args.ready_timeout
        child = deploy(work, lock, log, '-d', '-k', str(args.keepers), '-r', str(args.groups), *switches)
        ready, current = wait_ready(
            work, child, deadline,
            lambda status: None if status['state'] == 'partial' else status['state'] == 'ready')
        if not ready:
            raise start_failure(work, child, log, before, 'the deployment did not start', args.ready_timeout)
        return dict(current, changed=True)


def restart_keeper(args, work):
    with locked(work, 'restart-keeper', args.text) as lock:
        log, before = work/'monitor/instance-restart.log', launch_log_times(work)
        deadline = time.monotonic()+args.ready_timeout
        child = deploy(work, lock, log, '--restart-keeper', str(args.keeper))

        def is_ready(status):
            for daemon in status['daemons']:
                if daemon['component'] == 'keeper' and daemon['index'] == args.keeper:
                    return None if daemon['gone'] else daemon['ready']
            return None

        ready, current = wait_ready(work, child, deadline, is_ready)
        if not ready:
            raise start_failure(work, child, log, before, f'keeper {args.keeper} did not restart', args.ready_timeout)
        # The result of an earlier stop, refused for the dead keeper, no longer describes the deployment.
        (work/'monitor/instance-down.json').unlink(missing_ok=True)
        return dict(survey(work, operation={}), changed=True)


def down(args, work):
    with locked(work, 'down', args.text) as lock:
        # The lock is held before the leases are read. A server that attaches writes its lease
        # before it looks at the lock, so one of the two always sees the other.
        current = survey(work, operation={})
        if current['state'] == 'stopped':
            return dict(current, changed=False)
        if current['attached'] and not args.force:
            named = ', '.join(f"pid {holder['pid']} ({holder['identity'] or 'no identity'})"
                              for holder in current['attached'])
            raise Refused('refused', f'MCP servers are attached: {named}; detach them or use --force', **current)
        log = work/'monitor/instance-down.log'
        (work/'monitor/instance-down.json').unlink(missing_ok=True)
        with open(log, 'w') as output:
            child = subprocess.Popen([sys.executable, str(Path(__file__).resolve()), '--work-dir', str(work),
                                      'finish-stop', '--lock-fd', str(lock.fd)],
                                     stdin=subprocess.DEVNULL, stdout=output, stderr=subprocess.STDOUT,
                                     start_new_session=True, pass_fds=(lock.fd,))
        # The child shares this flock, so there is no moment without a holder.
        lock.children.append(child)
        lock.holder['stopping'] = True
        lock.record(child.pid)
        confirm = dig(load(work/'conf/default-chrono-conf.json'), 'chrono_keeper', 'DataStoreInternals',
                      'shutdown_confirm_timeout_secs')
        budget = (confirm if isinstance(confirm, int) else DEFAULT_CONFIRM_S)+STOP_MARGIN_S
        deadline = time.monotonic()+REFUSAL_WAIT_S
        while child.poll() is None and time.monotonic() < deadline:
            time.sleep(0.02)
        if child.poll() is not None:
            after = survey(work, operation={})
            last = after.get('last_stop') or {}
            # A -27 the stop worker recorded is a refusal in every state, including stopped: the
            # daemons may have disappeared while the lifecycle was refusing, and still_running is then
            # empty. A stop that reached stopped without that refusal is reported below as stopping.
            recorded = last.get('ok') is False and last.get('status') == -27
            if recorded or after['state'] != 'stopped':
                # Nothing here kills a daemon, with or without --force.
                after['still_running'] = still_running(after['daemons'])
                why = last.get('reason') or f'the stop ended without a result, see {log}'
                if after['still_running']:
                    detail = ('the daemons in still_running were not stopped: if down keeps failing, '
                              'stop them by hand')
                else:
                    detail = 'still_running is empty: no recorded daemon is left'
                raise Refused('refused', f'{why}; {detail}', **after)
        return dict(current, changed=True, state='stopping', reason=None, operation=lock.holder,
                    stop_budget_s=budget, log=str(log))


def finish_stop(args, work):
    """The detached half of `down`: holds the inherited lock until deploy_local.sh -s is done and
    records how it ended."""
    log = work/'monitor/instance-down.log'
    manifest = load(lifecycle.manifest_path(work)) or {}
    child = subprocess.Popen(['bash', str(TOOLS/'deploy_local.sh'), '-s', '-w', str(work)],
                             stdin=subprocess.DEVNULL, pass_fds=(args.lock_fd,))
    code = child.wait()
    status, reason = code, None
    if code != 0:
        stops = [reply for reply in lifecycle_replies(log) if reply.get('aggregate')]
        if stops and stops[-1].get('status') not in (0, None):
            status = stops[-1]['status']
            reason = f"deploy_local.sh -s did not complete: {stops[-1].get('reason')}"
        elif stops:
            reason = ('the daemons stopped, but a keeper WAL has no exit summary or holds events the grapher '
                      'has not confirmed')
        else:
            reason = f'deploy_local.sh -s exited {code}: {failure_reasons(log) or "no reason given"}'
    outcome = {'ok': code == 0, 'status': status, 'exit_status': code, 'reason': reason, 'log': str(log),
               'deployment_id': manifest.get('id')}
    if code != 0:
        outcome['output'] = tail(log)
    lifecycle.atomic_json(work/'monitor/instance-down.json', outcome)
    os.ftruncate(args.lock_fd, 0)
    os.close(args.lock_fd)


def positive(text):
    value = int(text)
    if value < 1:
        raise argparse.ArgumentTypeError('must be at least 1')
    return value


def seconds(text):
    value = float(text)
    if not 0 < value < float('inf'):
        raise argparse.ArgumentTypeError('must be a positive number of seconds')
    return value


def build_parser():
    parser = JsonParser(prog='chronolog-instance', description='Start, inspect and stop the ChronoLog deployment '
                                                               'of one work directory. Prints one JSON object.')
    parser.add_argument('-w', '--work-dir', default=str(TOOLS.parents[1]),
                        help='the installed tree to run (default: the one this script belongs to)')
    commands = parser.add_subparsers(dest='command', required=True, metavar='{up,status,down,restart-keeper}')
    starting = commands.add_parser('up', help='start the deployment, or confirm that it already runs as asked')
    starting.add_argument('-k', '--keepers', type=positive, default=1)
    starting.add_argument('-r', '--record-groups', dest='groups', type=positive, default=1)
    starting.add_argument('--wal', action='store_true', help='turn the keeper WAL on (also WAL_ENABLED=1)')
    starting.add_argument('--live-tail', action='store_true',
                          help='turn live_tail_read on in the keepers (also LIVE_TAIL=1)')
    starting.add_argument('--expect-portal', default=None,
                          help='refuse before starting if the deployment portal differs from this one')
    showing = commands.add_parser('status', help='report the deployment, its daemons and attached MCP servers')
    showing.add_argument('--probe', action='store_true', help="also connect to the visor's portal port")
    stopping = commands.add_parser('down', help='start an ordered stop and return within seconds')
    stopping.add_argument('--force', action='store_true',
                          help='stop even while MCP servers are attached; kills nothing')
    restarting = commands.add_parser('restart-keeper', help='relaunch a keeper whose process is gone')
    restarting.add_argument('keeper', type=positive)
    for command in (starting, restarting):
        command.add_argument('--ready-timeout', type=seconds, default=READY_TIMEOUT_S,
                             help='seconds to wait until the daemons are ready (default: %(default)g)')
    finishing = commands.add_parser('finish-stop')  # internal, see finish_stop
    finishing.add_argument('--lock-fd', type=int, required=True)
    return parser


COMMANDS = {'up': up, 'down': down, 'restart-keeper': restart_keeper,
            'status': lambda args, work: survey(work, args.probe)}


def main(argv=None):
    argv = sys.argv[1:] if argv is None else argv
    args = build_parser().parse_args(argv)
    args.text = shlex.join(['chronolog-instance', *argv])
    work = Path(args.work_dir).resolve()
    if args.command == 'finish-stop':
        finish_stop(args, work)
        return 0
    try:
        if not (work/'bin').is_dir():
            raise Refused('error', f'{work} is not an installed ChronoLog tree: it has no bin directory')
        result = COMMANDS[args.command](args, work)
    except Refused as refusal:
        emit({'ok': False, 'command': args.command, 'verdict': refusal.verdict, 'message': str(refusal),
              **refusal.details})
        return 1
    except (OSError, ValueError, KeyError, RuntimeError) as error:
        emit({'ok': False, 'command': args.command, 'verdict': 'error',
              'message': f'{type(error).__name__}: {error}'})
        return 1
    emit({'ok': True, 'command': args.command, **result})
    return 0


if __name__ == '__main__':
    sys.exit(main())
