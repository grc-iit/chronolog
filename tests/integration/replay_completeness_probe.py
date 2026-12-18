# One ChronoLog client for replay_completeness_test.sh.
#
# session reads one JSON command per stdin line and prints one JSON object per
# command. tail-follow connects, issues TailStory from the start until that
# call succeeds, then keeps issuing it until --stop-file appears or
# --max-seconds elapses. Every line on stdout is one JSON object, flushed.
#
# Run with the install tree's module:
#   PYTHONPATH=$WORK_DIR/lib LD_LIBRARY_PATH=$WORK_DIR/lib python3 -u this_file

import argparse
import json
import os
import sys
import time

# Names from client/cpp/include/client_errcode.h. An unknown code stays numeric.
STATUS_NAMES = {
    0: "CL_SUCCESS",
    -1: "CL_ERR_UNKNOWN",
    -2: "CL_ERR_INVALID_ARG",
    -3: "CL_ERR_NOT_EXIST",
    -4: "CL_ERR_ACQUIRED",
    -5: "CL_ERR_NOT_ACQUIRED",
    -6: "CL_ERR_CHRONICLE_EXISTS",
    -7: "CL_ERR_NO_KEEPERS",
    -8: "CL_ERR_NO_CONNECTION",
    -10: "CL_ERR_NO_PLAYERS",
    -11: "CL_ERR_NOT_READER_MODE",
    -12: "CL_ERR_QUERY_TIMED_OUT",
    -14: "CL_ERR_EVENT_TOO_LATE",
    -15: "CL_ERR_EVENT_TOO_EARLY",
    -18: "CL_ERR_PARTIAL_RESULT",
    -19: "CL_ERR_DURABILITY_UNAVAILABLE",
    -20: "CL_ERR_DURABILITY_FULL",
    -21: "CL_ERR_DURABILITY_UNKNOWN",
    -22: "CL_ERR_DEADLINE_EXCEEDED",
    -31: "CL_ERR_FRONTIER_UNAVAILABLE",
}

REPLAY_END = 2**64 - 1
# Chronicle already exists. CreateChronicle returns this and the chronicle is usable.
CHRONICLE_EXISTS = -6


def status_name(status):
    return STATUS_NAMES.get(int(status), "CL_ERR_%s" % status)


def emit(payload):
    payload["wall_ns"] = time.time_ns()
    print(json.dumps(payload, separators=(",", ":")), flush=True)


def event_json(event):
    return {
        "time": int(event.time()),
        "client_id": int(event.client_id()),
        "index": int(event.index()),
        "record": event.log_record(),
    }


def holding_json(entries):
    out = []
    for keeper, reason in entries:
        name = getattr(reason, "name", None)
        if name is None:
            name = str(reason)
        out.append({"keeper": keeper, "reason": name})
    return out


def position_json(position):
    return {
        "time": int(position.time),
        "has_id": bool(position.has_id),
        "client_id": int(position.client_id),
        "index": int(position.index),
    }


def load_client(path, module):
    with open(path) as handle:
        client = json.load(handle)["chrono_client"]

    def rpc(block):
        remote = block["rpc"]
        return (
            remote["protocol_conf"],
            remote["service_ip"],
            int(remote["service_base_port"]),
            int(remote["service_provider_id"]),
        )

    portal = module.ClientPortalServiceConf(*rpc(client["VisorClientPortalService"]))
    query = module.ClientQueryServiceConf(*rpc(client["ClientQueryService"]))
    return module.Client(portal, query)


def import_client():
    import py_chronolog_client

    return py_chronolog_client


class Session:
    def __init__(self, module, config):
        self.module = module
        self.config = config
        self.client = None
        self.handle = None

    def connect(self, _command):
        self.client = load_client(self.config, self.module)
        status = int(self.client.Connect())
        return {"step": "connect", "ok": status == 0, "status": status, "status_name": status_name(status)}

    def create(self, command):
        status = int(self.client.CreateChronicle(command["chronicle"]))
        ok = status == 0 or status == CHRONICLE_EXISTS
        return {"step": "create", "ok": ok, "status": status, "status_name": status_name(status)}

    def acquire(self, command):
        status, handle = self.client.AcquireStory(command["chronicle"], command["story"])
        status = int(status)
        if status == 0 and handle is not None:
            self.handle = handle
        return {
            "step": "acquire",
            "ok": status == 0 and handle is not None,
            "status": status,
            "status_name": status_name(status),
        }

    def write(self, command):
        options = self.module.LogEventOptions()
        options.durability = self.module.Durability.Durable
        status, event_time = self.handle.log_event(command["record"], options)
        status = int(status)
        return {
            "step": "write",
            "ok": status == 0 and int(event_time) != 0,
            "status": status,
            "status_name": status_name(status),
            "event_time": int(event_time),
            "record": command["record"],
        }

    def replay(self, command):
        start = int(command.get("start", 0))
        end = int(command.get("end", REPLAY_END))
        status, events, complete_through, holding = self.client.ReplayStoryInfo(
            command["chronicle"], command["story"], start, end
        )
        status = int(status)
        return {
            "step": "replay",
            "ok": status == 0,
            "status": status,
            "status_name": status_name(status),
            "chronicle": command["chronicle"],
            "story": command["story"],
            "complete_through": int(complete_through),
            "holding_back": holding_json(holding),
            "events": [event_json(event) for event in events],
        }

    def release(self, command):
        status = int(self.client.ReleaseStory(command["chronicle"], command["story"]))
        if status == 0:
            self.handle = None
        return {"step": "release", "ok": status == 0, "status": status, "status_name": status_name(status)}

    def disconnect(self, _command):
        status = int(self.client.Disconnect())
        self.handle = None
        self.client = None
        return {"step": "disconnect", "ok": status == 0, "status": status, "status_name": status_name(status)}

    def quit(self, _command):
        if self.client is not None:
            try:
                self.client.Disconnect()
            except Exception:
                pass
            self.client = None
            self.handle = None
        return {"step": "quit", "ok": True}


def run_session(args):
    module = import_client()
    session = Session(module, args.config)
    ops = {
        "connect": session.connect,
        "create": session.create,
        "acquire": session.acquire,
        "write": session.write,
        "replay": session.replay,
        "release": session.release,
        "disconnect": session.disconnect,
        "quit": session.quit,
    }
    exit_status = 0
    for line in sys.stdin:
        line = line.strip()
        if not line:
            continue
        command = None
        op = None
        try:
            command = json.loads(line)
            if not isinstance(command, dict):
                raise ValueError("command must be a JSON object")
            op = command.get("op")
            if op not in ops:
                raise ValueError("unknown op %r" % (op,))
            result = ops[op](command)
        except Exception as exc:
            result = {"step": "error", "ok": False, "error": "%s: %s" % (type(exc).__name__, exc)}
            exit_status = 1
            op = None
        if isinstance(command, dict):
            result["tag"] = command.get("tag", "")
        emit(result)
        if op == "quit":
            return exit_status
    return exit_status


def tail_call(client, module, chronicle, story, max_events):
    started_ns = time.time_ns()
    position = module.TailPosition.FromStart()
    status, events, info = client.TailStory(chronicle, story, position, max_events)
    status = int(status)
    return {
        "step": "tail",
        "ok": status == 0,
        "status": status,
        "status_name": status_name(status),
        "info_status": int(info.status),
        "chronicle": chronicle,
        "story": story,
        "frontier": int(info.frontier),
        "next": position_json(info.next),
        "holding_back": holding_json(info.holding_back),
        "events": [event_json(event) for event in events],
        "started_ns": started_ns,
    }


def release_tail(client, chronicle, story):
    try:
        client.ReleaseStory(chronicle, story)
    except Exception:
        pass
    try:
        client.Disconnect()
    except Exception:
        pass


def run_tail_follow(args):
    module = import_client()
    client = load_client(args.config, module)
    status = int(client.Connect())
    if status != 0:
        emit({
            "step": "tail_ready",
            "ok": False,
            "status": status,
            "status_name": status_name(status),
            "error": "Connect failed",
        })
        return 1
    # TailStory looks the story up in this client's acquiredStoryMap. The
    # writer acquired it on a different client, so this reader acquires it
    # too. Dropping the handle does not ReleaseStory; release_tail does.
    status, handle = client.AcquireStory(args.chronicle, args.story)
    status = int(status)
    if status != 0 or handle is None:
        emit({
            "step": "tail_ready",
            "ok": False,
            "status": status,
            "status_name": status_name(status),
            "error": "AcquireStory failed",
        })
        try:
            client.Disconnect()
        except Exception:
            pass
        return 1
    deadline = time.monotonic() + min(10.0, args.max_seconds)
    first = None
    while True:
        try:
            first = tail_call(client, module, args.chronicle, args.story, args.max_events)
        except Exception as exc:
            emit({"step": "tail_ready", "ok": False, "error": "%s: %s" % (type(exc).__name__, exc)})
            release_tail(client, args.chronicle, args.story)
            return 1
        if first["ok"]:
            break
        if time.monotonic() >= deadline or os.path.exists(args.stop_file):
            first["step"] = "tail_ready"
            first["error"] = "TailStory did not succeed before the write"
            emit(first)
            release_tail(client, args.chronicle, args.story)
            return 1
        # Same 250 ms the design's follow uses when nothing is below the frontier.
        time.sleep(0.25)
    # The call that just returned is the reader running before the write.
    emit(first)
    emit({"step": "tail_ready", "ok": True, "status": 0, "status_name": status_name(0)})
    started = time.monotonic()
    exit_status = 0
    # TailStory returns at once when the frontier has not moved. Sleeping here
    # keeps the loop off the player's two hot permits between polls.
    while time.monotonic() - started < args.max_seconds and not os.path.exists(args.stop_file):
        try:
            emit(tail_call(client, module, args.chronicle, args.story, args.max_events))
        except Exception as exc:
            emit({"step": "tail", "ok": False, "error": "%s: %s" % (type(exc).__name__, exc)})
            exit_status = 1
            break
        time.sleep(0.25)
    release_tail(client, args.chronicle, args.story)
    del handle
    return exit_status


def parse_args():
    parser = argparse.ArgumentParser(description="Write, replay and tail one ChronoLog story, one JSON line per step")
    sub = parser.add_subparsers(dest="command", required=True)

    session = sub.add_parser("session", help="read JSON commands from stdin")
    session.add_argument("--config", required=True)

    follow = sub.add_parser("tail-follow", help="TailStory from the start until the stop file appears")
    follow.add_argument("--config", required=True)
    follow.add_argument("--chronicle", required=True)
    follow.add_argument("--story", required=True)
    follow.add_argument("--stop-file", required=True)
    follow.add_argument("--max-seconds", type=float, required=True)
    follow.add_argument("--max-events", type=int, default=64)
    return parser.parse_args()


def main():
    args = parse_args()
    if args.command == "session":
        return run_session(args)
    return run_tail_follow(args)


if __name__ == "__main__":
    sys.exit(main())
