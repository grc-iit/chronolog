#!/usr/bin/env python3
"""One SIGTERM stops a daemon, also when a stop attempt runs out of time.

Each case deploys one visor, grapher, player and keeper with the real
deploy_local.sh, makes the first stop attempt of one daemon fail, and then
removes the obstacle. The daemon must finish without another signal. The stop
runs the real controller (deployment_lifecycle.stop) inside this process, so
the test counts the signals and can delay a permit.

  permit-late          The keeper's retirement permit comes several attempts
                       after the deadline. The keeper must not exit before it,
                       and must not fill its log or rewrite its record.
  record-unreadable    The keeper cannot read the deployment record when it
                       looks for a managed stop. It must not exit without the
                       permit, and must go on once the record can be read.
  evidence-unreadable  The grapher cannot read the evidence that its keepers
                       are gone. That evidence needs the grapher's own record
                       to be Quiescing again after the failed attempt.
  quiescing-late       The grapher's Quiescing record is written after the
                       first round. It must be written once, not once more for
                       every round that waited for it.
  retire-first:ROLE    The first engine is finalized after the deadline, so the
                       later runtimes are not closed yet.
  retire-last:ROLE     The Stopped record is written after the deadline.
  stopped-fail:ROLE    The first write of the Stopped record fails.
  unregister-late:ROLE The visor is paused and answers after the deadline.
  unregister-lost:ROLE The visor is killed before the stop, so the unregister
                       ends without an answer; a new visor is then started.
  visor-late           The visor writes its Stopped record after the first
                       round that the controller's last signal began.
  direct:ROLE          ROLE gets a SIGTERM from outside the controller. It must
                       stay, quietly, until the controller stops the deployment.

ROLE is keeper, grapher or player (grapher, player or visor for direct).

Needs WORK_DIR (install tree) and BUILD_DIR (build tree with the shims). The
caller holds /tmp/chronolog-daemons.lock. Only processes this test launched are
signalled. Not for root, which can read every file.
"""
import argparse
import contextlib
import ctypes
import importlib.util
import io
import json
import os
from pathlib import Path
import shutil
import signal
import subprocess
import threading
import time
from rpc_lifecycle_deadline_test import identity, signal_owned, patch, fixture_processes

ROLES = ('keeper', 'grapher', 'player')
CASES = (['permit-late', 'record-unreadable', 'evidence-unreadable', 'quiescing-late']
         + [name+':'+role for name in ('retire-first', 'retire-last', 'stopped-fail',
                                       'unregister-late', 'unregister-lost') for role in ROLES]
         + ['visor-late', 'direct:grapher', 'direct:player', 'direct:visor'])
SHUTDOWN_MS = 3000
# How long an obstacle outlasts the first round that it made fail.
LATE = 1.5
# The time a daemon has to finish once nothing holds it: the longest pause
# between two attempts (5 s), one attempt, and room for a loaded host.
FINISH = 15
TICKS = os.sysconf('SC_CLK_TCK')


def wait(predicate, seconds, reason):
    until = time.monotonic()+seconds
    while time.monotonic() < until:
        value = predicate()
        if value:
            return value
        time.sleep(.01)
    raise RuntimeError(reason)


class Fixture:
    def __init__(self, case, args):
        self.case = case
        self.kind, _, self.role = case.partition(':')
        self.role = self.role or {'permit-late': 'keeper', 'record-unreadable': 'keeper',
                                  'evidence-unreadable': 'grapher',
                                  'quiescing-late': 'grapher', 'visor-late': 'visor'}[self.kind]
        self.protocol = args.protocol
        self.logs = Path(args.logs).resolve()/(case.replace(':', '-')+'-'+args.protocol.replace('+', '-'))
        self.logs.mkdir(parents=True, exist_ok=False)
        installed = Path(os.environ['WORK_DIR']).resolve()
        shims = Path(os.environ['BUILD_DIR']).resolve()/'tests/integration/watermark-replay'
        self.work = self.logs/'runtime-work'
        for name in ('conf', 'monitor', 'output'):
            (self.work/name).mkdir(parents=True)
        for name in ('bin', 'lib', 'tools'):
            (self.work/name).symlink_to(installed/name, target_is_directory=True)
        if fixture_processes(self.work):
            raise RuntimeError('the installed executables already run')
        for name in ('default-chrono-conf.json', 'default-chrono-client-conf.json'):
            configuration = json.loads((installed/'conf'/name).read_text())
            patch(configuration, self.protocol, False, False)
            section = configuration.get('chrono_'+self.role)
            if section:
                section['RpcPolicy']['shutdown_ms'] = SHUTDOWN_MS
            (self.work/'conf'/name).write_text(json.dumps(configuration, indent=2))
        self.env = {key: value for key, value in os.environ.items() if not key.startswith('CHRONOLOG_')}
        # Native loopback fixture: never used for distributed runs.
        self.env.update(FI_TCP_IFACE='lo', FI_SOCKETS_IFACE='lo')
        # The status gate also counts every write of the daemon's record.
        self.status_gate, self.finalize_gate = self.logs/'status', self.logs/'finalize'
        preload = [shims/'librpc_lifecycle_status_hold.so']
        self.env['CHRONOLOG_TEST_STATUS_GATE'] = str(self.status_gate)
        self.env['CHRONOLOG_TEST_STATUS_ONLY'] = 'chrono-'+self.role+'-conf'
        if self.kind == 'retire-first':
            preload.append(shims/'librpc_finalize_hold.so')
            self.env['CHRONOLOG_TEST_FINALIZE_GATE'] = str(self.finalize_gate)
            self.env['CHRONOLOG_TEST_FINALIZE_ONLY'] = 'chrono-'+self.role
        elif self.kind in ('retire-last', 'visor-late'):
            self.env['CHRONOLOG_TEST_STATUS_HOLD_STATE'] = 'Stopped'
        elif self.kind == 'quiescing-late':
            self.env['CHRONOLOG_TEST_STATUS_HOLD_STATE'] = 'Quiescing'
        elif self.kind == 'stopped-fail':
            self.env['CHRONOLOG_TEST_STATUS_FAIL_STATE'] = 'Stopped'
        if not all(path.exists() for path in preload):
            raise RuntimeError('shim missing in BUILD_DIR: '+str(preload))
        self.env['LD_PRELOAD'] = ':'.join(map(str, preload))
        self.pids, self.owned, self.exits = {}, {}, {}
        self.terms = []  # (role, time) of each signal the controller sent
        self.permit_allowed = threading.Event()
        if self.kind != 'permit-late':
            self.permit_allowed.set()
        self.before_term = None
        self.controller = None
        self.result = None
        self.facts = {}
        self.closing = threading.Event()
        self.reaper = threading.Thread(target=self.reap, daemon=True)
        self.reaper.start()

    # The daemons are adopted by this process (subreaper). The controller waits
    # for a zombie's parent, so reap at once; this also gives the exit codes.
    def reap(self):
        while not self.closing.is_set():
            for pid in list(self.owned):
                if pid not in self.exits:
                    with contextlib.suppress(ChildProcessError):
                        found, raw = os.waitpid(pid, os.WNOHANG)
                        if found:
                            self.exits[pid] = (os.waitstatus_to_exitcode(raw), time.monotonic())
            time.sleep(.01)

    def deploy(self):
        with (self.logs/'start.log').open('w') as output:
            code = subprocess.run([str(self.work/'tools/deploy/deploy_local.sh'), '-d', '-w', str(self.work),
                                   '-k', '1', '-r', '1'], env=self.env, stdout=output, stderr=subprocess.STDOUT,
                                  timeout=120).returncode
        self.owned.update(fixture_processes(self.work))
        for pid, found in self.owned.items():
            self.pids[Path(found[0]).name.removeprefix('chrono-')] = pid
        if code != 0 or set(self.pids) != {'visor', *ROLES}:
            raise RuntimeError('deployment failed: '+(self.logs/'start.log').read_text()[-800:])
        time.sleep(1)

    def config(self, role):
        return self.work/'conf'/('chrono-visor-conf.json' if role == 'visor' else f'chrono-{role}-conf-1.json')

    def record(self, role=None):
        return json.loads(Path(str(self.config(role or self.role))+'.lifecycle.json').read_text())

    def signal(self, role, number):
        signal_owned(self.pids[role], self.owned[self.pids[role]], number)

    def gone(self, role=None):
        return self.exits.get(self.pids[role or self.role])

    def writes(self):
        path = Path(str(self.status_gate)+'.renames')
        return [line.split()[-1] for line in path.read_text().splitlines()] if path.exists() else []

    def warnings(self):
        path = self.work/'monitor'/f'chrono-{self.role}-1.log'
        return [line for line in path.read_text().splitlines() if 'stop attempt' in line] if path.exists() else []

    def cpu(self, seconds):
        """CPU use of the daemon over this time, in cores."""
        def used():
            fields = Path(f'/proc/{self.pids[self.role]}/stat').read_text().rsplit(')', 1)[1].split()
            return int(fields[11])+int(fields[12])
        before, started = used(), time.monotonic()
        time.sleep(seconds)
        return (used()-before)/TICKS/(time.monotonic()-started)

    def start_stop(self):
        """The real controller in a thread, with its signals recorded."""
        path = self.work/'tools/deploy/deployment_lifecycle.py'
        spec = importlib.util.spec_from_file_location('deployment_lifecycle_under_test', path)
        lifecycle = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(lifecycle)
        publish = lifecycle.atomic_json

        def atomic_json(target, value):
            if str(target) == str(self.config('keeper'))+'.retirement-permit.json' and not self.permit_allowed.is_set():
                return None
            return publish(target, value)

        def worker(host, work, action, deadline, record=None):
            if action == 'term':
                if record['component'] == self.role and self.before_term:
                    action_before, self.before_term = self.before_term, None
                    action_before()
                self.terms.append((record['component'], time.monotonic()))
            return lifecycle.call_worker(host, work, action, deadline, record)

        lifecycle.atomic_json = atomic_json

        def run():
            output = io.StringIO()
            with contextlib.redirect_stdout(output):
                self.result = lifecycle.stop(self.work, ['local'], 120000, worker=worker)
            (self.logs/'stop.log').write_text(output.getvalue())
        self.controller = threading.Thread(target=run, daemon=True)
        self.controller.start()

    def termed(self, count=1):
        times = wait(lambda: len(found := [at for role, at in self.terms if role == self.role]) >= count and found,
                     40, f'the controller did not signal the {self.role}')
        return times[count-1]

    def round_failed(self, attempt=1):
        """Wait until the daemon says that the first round of this attempt did not complete its stop."""
        wait(lambda: any(f'stop attempt {attempt} ' in line for line in self.warnings()), 40,
             f'the {self.role} logged no failed round of attempt {attempt}')

    def outlast(self, attempt=1):
        """Let the obstacle outlast the first round of this attempt, and last into the next one."""
        self.round_failed(attempt)
        time.sleep(LATE)
        self.require(not self.gone(), 'the daemon exited while it was held, so the case tests nothing')

    def require(self, condition, reason):
        if not condition:
            raise RuntimeError(reason)

    def finished(self, released):
        code, at = wait(self.gone, FINISH, f'the {self.role} still runs {FINISH} s after nothing held it: '
                        + json.dumps({key: self.record().get(key) for key in ('state', 'attempt', 'elapsed_ms')}))
        self.facts['exit_after_release_s'] = round(at-released, 2)
        final = self.record()
        self.require(code == 0, f'exit code {code}')
        self.require(final['state'] == 'Stopped' and final['status'] == 0 and final['native_proof']['complete'] is True,
                     'no complete Stopped record: '+json.dumps(final))
        self.facts['attempt'], self.facts['record_writes'] = final['attempt'], self.writes()
        return final

    def stopped(self):
        self.controller.join(60)
        self.require(self.result == 0, 'the controller did not complete the stop: '
                     + (self.logs/'stop.log').read_text()[-500:] if self.result is not None else 'the controller runs')
        sent = [role for role, _ in self.terms]
        # The visor gets one signal to close its portal and a last one.
        expected = {'visor': 2, 'keeper': 1, 'grapher': 1, 'player': 1}
        self.require({role: sent.count(role) for role in expected} == expected, 'not the usual signals: '+repr(sent))
        self.require(all(self.gone(role) and self.gone(role)[0] == 0 for role in ROLES+('visor',)), repr(self.exits))

    def observe(self, before):
        """What the daemon uses while it cannot complete."""
        self.facts.update(cpu_before=round(before, 3), cpu_waiting=round(self.cpu(3), 3),
                          warnings=len(self.warnings()), record_writes_waiting=self.writes())

    def quiet(self, writes):
        """It went on without using up CPU, log or disk."""
        self.require(self.facts['cpu_waiting'] < self.facts['cpu_before']+.1, 'the waiting daemon spins')
        self.require(self.facts['warnings'] <= 2, 'the waiting daemon fills its log')
        self.require(len(self.facts['record_writes_waiting']) <= writes, 'the waiting daemon rewrites its record')

    def permit_late(self):
        before = self.cpu(3)
        self.start_stop()
        self.termed()
        wait(Path(str(self.config('keeper'))+'.ready.json').exists, 20, 'the keeper published no ready proof')
        self.round_failed()
        time.sleep(2*SHUTDOWN_MS/1000+LATE)
        self.observe(before)
        self.require(not self.gone(), 'the keeper exited without its permit')
        released = time.monotonic()
        self.permit_allowed.set()
        final = self.finished(released)
        self.stopped()
        self.quiet(3)
        self.require(final['attempt'] == 1, 'the attempt number changed without a signal')

    def record_unreadable(self):
        record = self.work/'monitor/lifecycle/deployment.json'
        self.before_term = lambda: record.chmod(0)
        self.start_stop()
        self.termed()
        wait(lambda: 'Draining' in self.writes() or self.gone(), 10, 'the first round did not fail early')
        time.sleep(1)
        early = self.gone()
        released = time.monotonic()
        record.chmod(0o644)
        self.require(not early, 'the keeper exited without its permit')
        self.finished(released)
        self.require(Path(str(self.config('keeper'))+'.retirement-permit.json').exists(), 'the keeper got no permit')
        self.stopped()

    def evidence_unreadable(self):
        evidence = Path(str(self.config('grapher'))+'.stop-evidence.json')
        self.before_term = lambda: evidence.chmod(0)
        self.start_stop()
        self.termed()
        wait(lambda: 'Draining' in self.writes(), 10, 'the first round did not fail early')
        time.sleep(1)
        self.require(not self.gone(), 'the grapher exited without the evidence')
        released = time.monotonic()
        evidence.chmod(0o644)
        self.finished(released)
        self.stopped()

    def held(self, gate, signals=1):
        self.start_stop()
        self.termed(signals)
        wait(Path(str(gate)+'.entered').exists, 20, 'the gate was not reached')
        self.outlast(signals)
        released = time.monotonic()
        Path(str(gate)+'.release').touch()
        self.finished(released)
        self.stopped()

    def retire_first(self):
        self.held(self.finalize_gate)

    def retire_last(self):
        self.held(self.status_gate)
        self.require(self.writes().count('Stopped') == 1, 'the held write was repeated: '+repr(self.writes()))

    def visor_late(self):
        self.held(self.status_gate, signals=2)

    def quiescing_late(self):
        self.held(self.status_gate)
        self.require(self.writes().count('Quiescing') == 1, 'the late write was repeated: '+repr(self.writes()))

    def stopped_fail(self):
        self.start_stop()
        wait(Path(str(self.status_gate)+'.failed').exists, 40, 'the Stopped write was not reached')
        self.finished(time.monotonic())
        self.require(self.writes().count('Stopped') == 2, 'expected one repeated write: '+repr(self.writes()))
        self.stopped()

    def unregister_late(self):
        self.before_term = lambda: self.signal('visor', signal.SIGSTOP)
        self.start_stop()
        self.termed()
        self.outlast()
        released = time.monotonic()
        self.signal('visor', signal.SIGCONT)
        self.finished(released)
        self.stopped()

    def unregister_lost(self):
        def kill():
            self.signal('visor', signal.SIGKILL)
            wait(lambda: self.gone('visor'), 5, 'the visor did not die')
        self.before_term = kill
        self.start_stop()
        self.termed()
        self.outlast()
        # A new visor at the same address, outside the deployment: the old
        # one's record stays as the controller knows it.
        again = self.work/'conf/chrono-visor-again-conf.json'
        again.write_bytes(self.config('visor').read_bytes())
        env = {key: value for key, value in self.env.items() if key != 'LD_PRELOAD'}
        with (self.logs/'visor-again.log').open('w') as output:
            child = subprocess.Popen([str(self.work/'bin/chrono-visor'), '--config', str(again)], env=env,
                                     cwd=self.work, stdout=output, stderr=subprocess.STDOUT)
        status = Path(str(again)+'.lifecycle.json')
        wait(lambda: status.exists() and json.loads(status.read_text())['state'] == 'Running', 30,
             'the new visor did not start')
        self.owned[child.pid] = identity(child.pid)
        released = time.monotonic()
        self.finished(released)
        # The controller lost its visor; only this daemon's end is checked.
        self.require([role for role, _ in self.terms].count(self.role) == 1, 'more than one signal')

    def direct(self):
        before = self.cpu(3)
        self.signal(self.role, signal.SIGTERM)
        self.round_failed()
        time.sleep(2*SHUTDOWN_MS/1000)
        self.observe(before)
        self.quiet(3)
        self.require(not self.gone(), 'the daemon left the deployment that needs it')
        self.start_stop()
        self.termed(2 if self.role == 'visor' else 1)
        self.finished(time.monotonic())
        self.stopped()

    def run(self):
        self.deploy()
        getattr(self, self.kind.replace('-', '_'))()

    def cleanup(self):
        for gate in (self.status_gate, self.finalize_gate):
            Path(str(gate)+'.release').touch()
        self.permit_allowed.set()
        self.owned.update(fixture_processes(self.work))
        for pid, expected in self.owned.items():
            if pid not in self.exits and identity(pid) == expected:
                with contextlib.suppress(OSError, RuntimeError):
                    signal_owned(pid, expected, signal.SIGKILL)
        end = time.monotonic()+10
        while fixture_processes(self.work) and time.monotonic() < end:
            time.sleep(.05)
        if self.controller:
            self.controller.join(10)
        self.closing.set()
        self.reaper.join()
        if fixture_processes(self.work):
            raise RuntimeError('a daemon of this test still runs')


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('--protocol', choices=('ofi+sockets', 'ofi+tcp'), default='ofi+tcp')
    parser.add_argument('--logs', required=True, help='a directory for the logs of every case')
    parser.add_argument('cases', nargs='*', metavar='CASE', help='default: all of '+' '.join(CASES))
    args = parser.parse_args()
    unknown = [case for case in args.cases if case not in CASES]
    if unknown:
        parser.error('unknown case: '+' '.join(unknown))
    # Adopt the daemons the deploy script leaves behind, to see their exit codes.
    if ctypes.CDLL(None, use_errno=True).prctl(36, 1, 0, 0, 0) != 0:
        raise OSError(ctypes.get_errno(), 'cannot adopt the daemons')
    failed = 0
    for case in args.cases or CASES:
        fixture = Fixture(case, args)
        verdict = {'case': case, 'protocol': args.protocol, 'status': 'PASS'}
        try:
            fixture.run()
        except Exception as error:
            failed += 1
            verdict.update(status='FAIL', reason=str(error))
        finally:
            fixture.cleanup()
        print(json.dumps(verdict | fixture.facts), flush=True)
    total = len(args.cases or CASES)
    print(f'{total-failed} passed, {failed} failed', flush=True)
    return 1 if failed else 0


if __name__ == '__main__':
    raise SystemExit(main())
