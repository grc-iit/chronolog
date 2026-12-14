# Checks Client.ReplayStoryInfo through the Python binding against the fake
# player in py_client_fake_keeper_host: a complete reply and a partial one,
# and that the old ReplayStory binding returns the same status and events.
import os
import socket
import subprocess
import sys

import py_chronolog_client as m

CL_SUCCESS = 0
CL_ERR_PARTIAL_RESULT = -18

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


def set_replay(host, complete, complete_through, event_count, holding_back):
    check(host.command("replay_complete %d" % (1 if complete else 0)) == "OK",
          "replay_complete command failed")
    check(host.command("replay_complete_through %d" % complete_through) == "OK",
          "replay_complete_through command failed")
    check(host.command("replay_events %d" % event_count) == "OK",
          "replay_events command failed")
    check(host.command("holding_back_clear") == "OK", "holding_back_clear command failed")
    for keeper, reason in holding_back:
        if keeper:
            line = "holding_back %d %s" % (int(reason), keeper)
        else:
            line = "holding_back %d" % int(reason)
        check(host.command(line) == "OK", "holding_back command failed: %r" % line)


def expect_replay(client, status, complete_through, holding_back, event_count):
    result = client.ReplayStoryInfo("chron", "a", 100, 1000)
    check(isinstance(result, tuple) and len(result) == 4,
          "ReplayStoryInfo returned %r, want a 4-tuple" % (result,))
    if not (isinstance(result, tuple) and len(result) == 4):
        return
    got_status, events, got_through, got_holding = result
    check(type(got_status) is int and got_status == status,
          "status got %r (%s), want %d" % (got_status, type(got_status), status))
    check(isinstance(events, m.EventList), "events type %s, want EventList" % type(events))
    check(len(events) == event_count, "event count got %d, want %d" % (len(events), event_count))
    for index, event in enumerate(events):
        check(event_fields(event) == (150 + index, 1, index, "ev-%d" % index),
              "event %d got %r" % (index, event_fields(event)))
    check(type(got_through) is int and got_through == complete_through,
          "complete_through got %r (%s), want %d" % (got_through, type(got_through), complete_through))
    check(got_through < 1000, "complete_through %r is not below the range end" % got_through)
    check(isinstance(got_holding, list) and len(got_holding) == len(holding_back),
          "holding_back got %r, want %d entries" % (got_holding, len(holding_back)))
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
        check(repr(reason) == repr(exp_reason) and any(ch.isalpha() for ch in repr(reason)),
              "holding_back[%d] reason prints as %r" % (index, reason))

    old_events = m.EventList()
    old_status = client.ReplayStory("chron", "a", 100, 1000, old_events)
    check(type(old_status) is int and old_status == got_status,
          "ReplayStory status got %r, want %r" % (old_status, got_status))
    check(len(old_events) == len(events),
          "ReplayStory event count got %d, want %d" % (len(old_events), len(events)))
    for index, (old, new) in enumerate(zip(old_events, events)):
        check(event_fields(old) == event_fields(new),
              "ReplayStory event %d got %r, ReplayStoryInfo got %r"
              % (index, event_fields(old), event_fields(new)))


def check_reason_enum():
    expected = (
        ("NONE", 0),
        ("NO_ANSWER", 1),
        ("MODE_OFF", 2),
        ("RESTART_GATE", 3),
        ("NO_ROSTER", 4),
        ("ARCHIVE_UNREADABLE", 5),
        ("CLAIM", 6),
        ("TRUNCATED", 7),
    )
    for name, value in expected:
        reason = getattr(m.HoldingBackReason, name)
        check(int(reason) == value, "HoldingBackReason.%s is %r, want %d" % (name, reason, value))
        check(name in repr(reason), "HoldingBackReason.%s prints as %r" % (name, reason))
    doc = m.Client.ReplayStoryInfo.__doc__ or ""
    check("EventList" in doc, "ReplayStoryInfo signature does not name EventList:\n%s" % doc)
    check("HoldingBackReason" in doc,
          "ReplayStoryInfo signature does not name HoldingBackReason:\n%s" % doc)


def main():
    if len(sys.argv) != 2:
        print("usage: %s <py_client_fake_keeper_host>" % sys.argv[0])
        return 2

    if not hasattr(m, "HoldingBackReason") or not hasattr(m.Client, "ReplayStoryInfo"):
        failures.append(
            "py_chronolog_client has no HoldingBackReason or Client.ReplayStoryInfo"
        )
        for failure in failures:
            print("FAIL: " + failure)
        return 1

    check_reason_enum()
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
        client = m.Client(portal, query)
        check(client.Connect() == CL_SUCCESS, "Connect failed")
        acq_status, handle = client.AcquireStory("chron", "a")
        check(acq_status == CL_SUCCESS, "AcquireStory failed: %r" % (acq_status,))
        check(handle is not None, "AcquireStory returned None handle")

        keeper = "ServiceId{ofi+tcp:127.0.0.1:6666:21}"
        complete_holding = ((keeper, m.HoldingBackReason.CLAIM),)
        set_replay(host, True, 800, 2, complete_holding)
        expect_replay(client, CL_SUCCESS, 800, complete_holding, 2)

        partial_holding = (
            (keeper, m.HoldingBackReason.NO_ANSWER),
            ("", m.HoldingBackReason.ARCHIVE_UNREADABLE),
            ("ServiceId{ofi+tcp:127.0.0.1:6666:22}", m.HoldingBackReason.TRUNCATED),
        )
        reasons = [reason for _, reason in partial_holding]
        check(len(set(int(reason) for reason in reasons)) == len(reasons),
              "partial holding_back reasons are not distinct")
        check(any(keeper_name == "" and reason == m.HoldingBackReason.ARCHIVE_UNREADABLE
                  for keeper_name, reason in partial_holding),
              "partial holding_back has no empty-keeper archive entry")
        set_replay(host, False, 350, 1, partial_holding)
        expect_replay(client, CL_ERR_PARTIAL_RESULT, 350, partial_holding, 1)

        check(client.ReleaseStory("chron", "a") == CL_SUCCESS, "ReleaseStory failed")
        check(client.Disconnect() == CL_SUCCESS, "Disconnect failed")
    finally:
        host.close()
        client = None

    for failure in failures:
        print("FAIL: " + failure)
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
