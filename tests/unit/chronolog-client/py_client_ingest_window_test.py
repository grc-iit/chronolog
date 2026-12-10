# Checks that py_chronolog_client passes keeper ingest-window refusal codes
# (CL_ERR_EVENT_TOO_LATE = -14 and CL_ERR_EVENT_TOO_EARLY = -15) through
# unchanged from a real fake keeper across log_event(record) and
# log_event(record, options) for Accepted and Durable writes, including when
# attempt 1 goes unanswered and attempt 2 is refused.
import os
import subprocess
import sys
import time

import py_chronolog_client as m

CL_SUCCESS = 0
CL_ERR_EVENT_TOO_LATE = -14
CL_ERR_EVENT_TOO_EARLY = -15
CL_ERR_RPC_CAPACITY = -24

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

    def counts(self):
        parts = self.command("counts").split()
        assert len(parts) == 4 and parts[0] == "COUNTS", parts
        return int(parts[1]), int(parts[2]), int(parts[3])

    def event(self, index):
        parts = self.command("event %d" % index).split()
        assert len(parts) == 5 and parts[0] == "EVENT", parts
        return int(parts[1]), int(parts[2]), int(parts[3]), int(parts[4])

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


def log_options_when_admitted(handle, record, options, host):
    deadline = time.monotonic() + 5.0
    while True:
        rec_before, dur_before, _ = host.counts()
        status, event_time = handle.log_event(record, options)
        if status == CL_ERR_RPC_CAPACITY:
            rec_after, dur_after, _ = host.counts()
            check(rec_after == rec_before and dur_after == dur_before,
                  "capacity refusal still reached keeper")
            if time.monotonic() >= deadline:
                raise RuntimeError("timed out waiting for RPC capacity")
            time.sleep(0.005)
            continue
        rec_after, dur_after, _ = host.counts()
        return status, event_time, rec_after - rec_before, dur_after - dur_before


def log_legacy_when_admitted(handle, record, host):
    deadline = time.monotonic() + 5.0
    while True:
        rec_before, dur_before, _ = host.counts()
        ts = handle.log_event(record)
        rec_after, dur_after, _ = host.counts()
        if rec_after == rec_before:
            check(ts == 0, "legacy call returned non-zero without reaching keeper")
            if time.monotonic() >= deadline:
                raise RuntimeError("timed out waiting for RPC capacity")
            time.sleep(0.005)
            continue
        return ts, rec_after - rec_before, dur_after - dur_before


def main():
    if len(sys.argv) != 2:
        print("usage: %s <py_client_fake_keeper_host>" % sys.argv[0])
        return 2

    host = FakeKeeperHost(sys.argv[1], "ofi+tcp")
    client = None
    try:
        conf = m.ClientPortalServiceConf("ofi+tcp", "127.0.0.1", host.port, host.provider_id)
        client = m.Client(conf)
        check(client.Connect() == CL_SUCCESS, "Connect failed")
        acq_status, handle = client.AcquireStory("chron", "a")
        check(acq_status == CL_SUCCESS, "AcquireStory failed: %r" % acq_status)
        check(handle is not None, "AcquireStory returned None handle")

        accepted = m.LogEventOptions()
        accepted.durability = m.Durability.Accepted

        durable = m.LogEventOptions()
        durable.durability = m.Durability.Durable
        durable.timeout_ms = 200
        durable.attempts = 3

        # Sends 11 keeper RPCs total (7 durable calls saved in PeerState::events[16];
        # refused record_event replies return before save()).
        for code in (CL_ERR_EVENT_TOO_LATE, CL_ERR_EVENT_TOO_EARLY):
            assert host.command("record_status %d" % code) == "OK"

            # Accepted log_event(record, options) returns (code, 0) as plain int.
            status, event_time, rec_delta, dur_delta = log_options_when_admitted(
                handle, "py-accepted", accepted, host)
            check(type(status) is int and status == code,
                  "accepted status got %r (%s), want %d" % (status, type(status), code))
            check(event_time == 0, "accepted event_time got %r, want 0" % event_time)
            check(rec_delta == 1 and dur_delta == 0,
                  "accepted deltas got (%d, %d), want (1, 0)" % (rec_delta, dur_delta))

            # Legacy log_event(record) returns 0 on refusal without retrying.
            ts, rec_delta, dur_delta = log_legacy_when_admitted(handle, "py-legacy", host)
            check(ts == 0, "legacy log_event got %r for code %d, want 0" % (ts, code))
            check(rec_delta == 1 and dur_delta == 0,
                  "legacy deltas got (%d, %d), want (1, 0)" % (rec_delta, dur_delta))

        for code in (CL_ERR_EVENT_TOO_LATE, CL_ERR_EVENT_TOO_EARLY):
            assert host.command("durable_drop 0") == "OK"
            assert host.command("durable_status %d" % code) == "OK"

            # Durable attempt-1 refusal stops retrying immediately.
            status, event_time, rec_delta, dur_delta = log_options_when_admitted(
                handle, "py-durable", durable, host)
            check(type(status) is int and status == code,
                  "durable status got %r (%s), want %d" % (status, type(status), code))
            check(event_time == 0, "durable event_time got %r, want 0" % event_time)
            check(rec_delta == 0 and dur_delta == 1,
                  "durable attempt-1 deltas got (%d, %d), want (0, 1)" % (rec_delta, dur_delta))

            # Durable attempt-1 unanswered, attempt-2 refused: returns code,
            # not CL_ERR_DURABILITY_UNKNOWN (-21), with identical identity.
            _, _, events_before = host.counts()
            assert host.command("durable_drop 1") == "OK"
            status, event_time, rec_delta, dur_delta = log_options_when_admitted(
                handle, "py-durable-retry", durable, host)
            check(type(status) is int and status == code,
                  "durable attempt-2 status got %r (%s), want %d" % (status, type(status), code))
            check(event_time == 0, "durable attempt-2 event_time got %r, want 0" % event_time)
            check(rec_delta == 0 and dur_delta == 2,
                  "durable attempt-2 deltas got (%d, %d), want (0, 2)" % (rec_delta, dur_delta))
            ev1 = host.event(events_before)
            ev2 = host.event(events_before + 1)
            check(ev1[:3] == ev2[:3], "attempt 1 and 2 identities differed: %r vs %r" % (ev1, ev2))

        # Follow-up write after refusals succeeds.
        assert host.command("record_status 0") == "OK"
        assert host.command("durable_drop 0") == "OK"
        assert host.command("durable_status 0") == "OK"
        status, event_time, _, _ = log_options_when_admitted(handle, "py-ok", durable, host)
        check(status == CL_SUCCESS and event_time > 0,
              "follow-up durable write got (%r, %r), want (0, >0)" % (status, event_time))

        check(client.ReleaseStory("chron", "a") == CL_SUCCESS, "ReleaseStory failed")
        check(client.Disconnect() == CL_SUCCESS, "Disconnect failed")
    finally:
        # Stop the peer while the disconnected Client's Margo engine is still
        # open so dropped durable handlers in client_native_peer finish their
        # shutdown req.respond() without stalling on a closed ofi+tcp port.
        host.close()
        client = None

    for failure in failures:
        print("FAIL: " + failure)
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
