#!/usr/bin/env bash
# Clio-coder shared-memory demo on a local ChronoLog 3.x deployment.
# One headless session remembers three facts. A fresh session then recalls them
# with until 1 ns past the last receipt as an RFC 3339 string, and retries until answer_complete or the
# keeper chunk, late bound, and 5 seconds have passed; a session already started
# keeps its normal timeout. The checker requires three
# durable receipts and one complete recall of the same facts. A receipt is the 3.x id
# {story, time, client_id, index}. Live receipts leave client_id and index null;
# those two fields must match only when the receipt names them. The recalled id
# must name all four.
#
#   CLIO_PROVIDER_URL   OpenAI-compatible model server. Required. No default.
#   CLIO_MODEL          Model id on that server. Required. No default.
#   CLIO_API_KEY_ENV    Name of an exported variable that holds the server key.
#                       When set, settings name that variable and do not contain
#                       the key; an unusable name or value stops before deploying.
#                       When unset, the target sends Authorization: Bearer with
#                       no token. The key is never written to settings or logs.
#   DAEMONS_LOCK        Empty skips the host daemon lock. A path selects that lock.
#                       The default lock is /tmp/chronolog-daemons.lock.
#
#   --keep-sessions DIR Copy each session's terminal JSONL and nested session
#                       transcripts into a new per-run subdirectory of DIR, after
#                       the stop. The default DIR is <work-dir>/clio-sessions. The
#                       path is printed on PASS and FAIL. A scratch work directory
#                       is removed with the deployment, so a run with neither this
#                       flag nor --work-dir keeps no transcripts, unless a failed
#                       cleanup retains that directory.
#
# With no --work-dir, the script copies bin, lib, tools, and the two default
# configuration templates from ~/chronolog-install/chronolog into a scratch
# directory, and links venv to the install venv when that directory exists.
# It removes the scratch directory after the deployment stops. It deploys
# with chronolog-instance up -k 1 -r 1 --wal --live-tail, holds the daemon lock
# while daemons run, and stops the deployment on every exit, including SIGHUP.
# A HUP, INT, or TERM at any point, including during the stop, ends with the stop
# run to completion and a FAIL line naming the first signal.
#
# Offline checker, with no deployment:
#   clio_memory.sh --check --ledgers REMEMBER.jsonl RECALL.jsonl
#   clio_memory.sh --check --sessions CLIO_CODER_HOME S1.jsonl S2.jsonl
# The ledger files contain Clio tool_result lines. A pass prints nothing.
# The live run prints PASS clio-memory or FAIL <reason>.
set -uo pipefail

PYTHON=python3

mode=run
check_kind=
work_dir_arg=
client_conf_arg=
keep_sessions_arg=
kept_sessions_dir=
keep_failure=
daemon_lock_set=0
daemon_lock_arg=
remember_ledger=
recall_ledger=
session_home=
session_s1=
session_s2=

while [ $# -gt 0 ]; do
    case $1 in
        --work-dir)
            [ $# -ge 2 ] || { printf '%s\n' "FAIL --work-dir needs a path" >&2; exit 2; }
            work_dir_arg=$2
            shift 2
            ;;
        --client-conf)
            [ $# -ge 2 ] || { printf '%s\n' "FAIL --client-conf needs a path" >&2; exit 2; }
            client_conf_arg=$2
            shift 2
            ;;
        --daemon-lock)
            [ $# -ge 2 ] || { printf '%s\n' "FAIL --daemon-lock needs a path" >&2; exit 2; }
            daemon_lock_set=1
            daemon_lock_arg=$2
            shift 2
            ;;
        --keep-sessions)
            [ $# -ge 2 ] || { printf '%s\n' "FAIL --keep-sessions needs a path" >&2; exit 2; }
            keep_sessions_arg=$2
            shift 2
            ;;
        --check)
            mode=check
            shift
            ;;
        --ledgers)
            [ $# -ge 3 ] || { printf '%s\n' "FAIL --ledgers needs two tool-result files" >&2; exit 2; }
            mode=check
            check_kind=ledgers
            remember_ledger=$2
            recall_ledger=$3
            shift 3
            ;;
        --sessions)
            [ $# -ge 4 ] || { printf '%s\n' "FAIL --sessions needs a home and two session logs" >&2; exit 2; }
            mode=check
            check_kind=sessions
            session_home=$2
            session_s1=$3
            session_s2=$4
            shift 4
            ;;
        *)
            printf '%s\n' "FAIL unknown argument: $1" >&2
            exit 2
            ;;
    esac
done

run_checker() {
    "$PYTHON" - "$@" << 'PY'
import glob
import json
import signal
import sys
from datetime import datetime, timezone

signal.signal(signal.SIGINT, signal.SIG_DFL)

FACTS = [
    "alpha: the build host is dragon",
    "beta: the gate holds mini",
    "gamma: reports go to orch/out",
]
OPERATIONS = ["clio-memory-1", "clio-memory-2", "clio-memory-3"]
ID_KEYS = ("story", "time", "client_id", "index")


def fail(message):
    print(message)
    raise SystemExit(1)


def norm(value):
    return None if value is None else str(value)


def event_id(identifier):
    if not isinstance(identifier, dict) or any(key not in identifier for key in ID_KEYS):
        return None
    return tuple(norm(identifier[key]) for key in ID_KEYS)


def ids_equal(stored, recalled):
    if stored is None or recalled is None:
        return False
    if stored[0] != recalled[0] or stored[1] != recalled[1]:
        return False
    if recalled[2] is None or recalled[3] is None:
        return False
    if stored[2] is None or stored[3] is None:
        return True
    return stored[2] == recalled[2] and stored[3] == recalled[3]


def tool_results(path):
    try:
        handle = open(path, encoding="utf-8")
    except OSError as exc:
        fail(f"cannot read tool results {path}: {exc.strerror}")
    with handle:
        for line_number, line in enumerate(handle, start=1):
            if not line.strip():
                continue
            try:
                entry = json.loads(line)
            except ValueError:
                fail(f"{path}:{line_number} is not JSON")
            if not isinstance(entry, dict):
                continue
            if entry.get("kind") != "message" or entry.get("role") != "tool_result":
                continue
            payload = entry.get("payload")
            if not isinstance(payload, dict) or payload.get("isError"):
                continue
            try:
                body = json.loads(payload["result"]["content"][0]["text"])
            except (ValueError, KeyError, IndexError, TypeError):
                continue
            if isinstance(body, dict):
                yield body


def check_ledgers(remember_path, recall_path):
    stored = {}
    for body in tool_results(remember_path):
        operation_id = body.get("operation_id")
        if body.get("stored") != "durable" or operation_id not in OPERATIONS:
            continue
        identifier = event_id(body.get("receipt"))
        if identifier is None:
            fail(
                f"session 1 operation {operation_id} receipt is not a 3.x id "
                "{story, time, client_id, index}"
            )
        stored[operation_id] = identifier
    if sorted(stored) != OPERATIONS or len(set(stored.values())) != 3:
        fail(f"session 1 stored {len(stored)} of 3 memories durably: {sorted(stored)}")

    recall = None
    for body in tool_results(recall_path):
        if "events" in body:
            recall = body
    if recall is None:
        fail("session 2 made no successful context_recall")
    if recall.get("answer_complete") is not True:
        fail(f"session 2 recall answer_complete is {recall.get('answer_complete')}")
    events = recall.get("events")
    if not isinstance(events, list):
        fail("session 2 recall events are not a list")

    recalled = []
    for event in events:
        if not isinstance(event, dict):
            fail("session 2 recall event is not an object")
        identifier = event_id(event.get("id"))
        if identifier is None:
            fail("session 2 event id is not a 3.x id {story, time, client_id, index}")
        recalled.append(identifier)
    if len(recalled) != 3 or len(set(recalled)) != 3:
        fail(f"session 2 recalled event ids {sorted(recalled)}, session 1 stored {sorted(stored.values())}")

    used = set()
    for operation_id in OPERATIONS:
        match = None
        for index, identifier in enumerate(recalled):
            if index in used:
                continue
            if ids_equal(stored[operation_id], identifier):
                match = index
                break
        if match is None:
            fail(
                f"session 2 recalled event ids {sorted(recalled)}, "
                f"session 1 stored {sorted(stored.values())}"
            )
        used.add(match)

    texts = []
    for event in events:
        content = event.get("content")
        texts.append(content.get("data") if isinstance(content, dict) else None)
    if sorted(texts) != sorted(FACTS):
        fail(f"session 2 recalled texts {texts}")


def ledger(home, events_path):
    try:
        handle = open(events_path, encoding="utf-8")
    except OSError as exc:
        fail(f"cannot read session events {events_path}: {exc.strerror}")
    with handle:
        for line in handle:
            if not line.strip():
                continue
            try:
                event = json.loads(line)
            except ValueError:
                continue
            if isinstance(event, dict) and event.get("type") == "session" and event.get("id"):
                found = glob.glob(f"{home}/state/sessions/*/{event['id']}/current.jsonl")
                if found:
                    return found[0]
    return None


def receipt_until(home, events_path):
    path = ledger(home, events_path)
    if path is None:
        fail("no session ledger found for session 1")
    best = None
    for body in tool_results(path):
        if body.get("stored") != "durable":
            continue
        receipt = body.get("receipt")
        if not isinstance(receipt, dict) or "time" not in receipt:
            continue
        text = str(receipt["time"])
        if not text.isdigit():
            fail(f"session 1 receipt time is not an integer: {receipt['time']}")
        value = int(text)
        if best is None or value > best:
            best = value
    if best is None:
        fail("session 1 has no durable receipt time")
    # RFC 3339 with all nine digits. The published schema types until as a
    # string, and a JSON integer above 2^53 is refused.
    seconds, nanos = divmod(best + 1, 1_000_000_000)
    moment = datetime.fromtimestamp(seconds, timezone.utc)
    print(f"{moment:%Y-%m-%dT%H:%M:%S}.{nanos:09d}Z")


def recall_state(home, events_path):
    path = ledger(home, events_path)
    if path is None:
        print("missing")
        return
    recall = None
    for body in tool_results(path):
        if "answer_complete" in body or "events" in body:
            recall = body
    if recall is None:
        print("missing")
        return
    print("complete" if recall.get("answer_complete") is True else "incomplete")


def main():
    kind = sys.argv[1]
    if kind == "ledgers":
        check_ledgers(sys.argv[2], sys.argv[3])
    elif kind == "sessions":
        home, first_log, second_log = sys.argv[2:5]
        first, second = ledger(home, first_log), ledger(home, second_log)
        if first is None or second is None:
            fail("no session ledger found for session " + ("1" if first is None else "2"))
        check_ledgers(first, second)
    elif kind == "until":
        receipt_until(sys.argv[2], sys.argv[3])
    elif kind == "recall-state":
        recall_state(sys.argv[2], sys.argv[3])
    else:
        fail(f"unknown checker mode {kind}")


if __name__ == "__main__":
    try:
        main()
    except SystemExit:
        raise
    except Exception as exc:
        print(f"checker failed: {exc}")
        raise SystemExit(1)
PY
}

if [ "$mode" = check ]; then
    rc=0
    case $check_kind in
        ledgers)
            run_checker ledgers "$remember_ledger" "$recall_ledger" || rc=$?
            ;;
        sessions)
            run_checker sessions "$session_home" "$session_s1" "$session_s2" || rc=$?
            ;;
        *)
            printf '%s\n' "FAIL --check needs --ledgers or --sessions" >&2
            exit 2
            ;;
    esac
    exit "$rc"
fi

missing=
if [ -z "${CLIO_PROVIDER_URL:-}" ]; then
    missing=CLIO_PROVIDER_URL
fi
if [ -z "${CLIO_MODEL:-}" ]; then
    if [ -n "$missing" ]; then
        missing="$missing and CLIO_MODEL"
    else
        missing=CLIO_MODEL
    fi
fi
if [ -n "$missing" ]; then
    printf '%s\n' "FAIL set $missing before deployment; nothing was started"
    exit 1
fi
# Neither message repeats the value: a key may have been put there by mistake.
case ${CLIO_API_KEY_ENV:-} in
    "") ;;
    *[!A-Za-z0-9_]* | [0-9]*)
        printf '%s\n' "FAIL CLIO_API_KEY_ENV is not an environment variable name; nothing was started"
        exit 1
        ;;
    *)
        if [ -z "$(printenv "$CLIO_API_KEY_ENV")" ]; then
            printf '%s\n' "FAIL the variable named by CLIO_API_KEY_ENV is not exported or is empty; nothing was started"
            exit 1
        fi
        ;;
esac

export PATH="${HOME}/.local/bin:${PATH}"
export PYTHONUNBUFFERED=1
export PYTHONDONTWRITEBYTECODE=1
export FI_TCP_IFACE=lo

for tool in python3 timeout flock setsid pgrep clio-coder; do
    if ! command -v "$tool" >/dev/null 2>&1; then
        printf '%s\n' "FAIL $tool is not on PATH"
        exit 1
    fi
done

default_install=${HOME}/chronolog-install/chronolog
if [ -z "$work_dir_arg" ] && [ ! -d "$default_install" ]; then
    printf '%s\n' "FAIL default install is missing: $default_install"
    exit 1
fi

runtime=
scratch_work_dir=
work_dir=
client_conf=
default_run=0
needs_cleanup=0
preserve_work_dir=0
failure=
reason=
signal_name=
signal_status=
finishing=0
DAEMON_LOCK_FD=
lock_path=

json_dump() {
    "$PYTHON" -c 'import json,sys; print(json.dumps(sys.argv[1]))' "$1"
}

daemon_pids() {
    local rc=0 out
    out=$(pgrep -af 'chrono-(visor|keeper|grapher|player) --config' 2>"$runtime/pgrep.err") || rc=$?
    if [ "$rc" -gt 1 ]; then
        printf 'pgrep failed: %s\n' "$(tr '\n' ' ' <"$runtime/pgrep.err")" >&2
        return 2
    fi
    if [ -n "$out" ]; then
        printf '%s\n' "$out" | awk '{print $1}'
    fi
}

# The model key stays in this process for clio-coder. Deployment commands do
# not need it, and a child that logs its environment must not receive it.
drop_api_key() {
    [ -z "${CLIO_API_KEY_ENV:-}" ] || unset "$CLIO_API_KEY_ENV"
}

run_instance() {
    local rc=0 step
    (
        drop_api_key
        timeout 70 chronolog-instance --work-dir "$work_dir" "$@" </dev/null >"$runtime/reply.json" 2>"$runtime/instance.err"
    ) || rc=$?
    step="chronolog-instance $*"
    if ! "$PYTHON" - "$runtime/reply.json" "$runtime/instance.err" "$rc" "$step" "$runtime/failreason" << 'PY'
import json
import sys

path, err_path, rc, step, reason_path = sys.argv[1:6]
raw = open(path, encoding="utf-8").read()
err = open(err_path, encoding="utf-8").read().strip()
try:
    reply = json.loads(raw) if raw.strip() else None
except json.JSONDecodeError:
    reply = None
if not isinstance(reply, dict):
    detail = err or raw.strip() or f"exit {rc}"
    open(reason_path, "w", encoding="utf-8").write(f"{step}: {detail!r}")
    raise SystemExit(1)
print(json.dumps({"step": step, "reply": reply}, separators=(",", ":")))
if rc != "0" or reply.get("ok") is not True:
    message = reply.get("message", reply.get("reason", reply))
    open(reason_path, "w", encoding="utf-8").write(f"{step}: {message}")
    raise SystemExit(1)
PY
    then
        reason=$(cat "$runtime/failreason" 2>/dev/null || true)
        [ -n "$reason" ] || reason="$step failed"
        return 1
    fi
}

json_field() {
    "$PYTHON" - "$runtime/reply.json" "$1" << 'PY'
import json
import sys

data = json.load(open(sys.argv[1], encoding="utf-8"))
cur = data
for key in sys.argv[2].split("."):
    if not isinstance(cur, dict) or key not in cur:
        raise SystemExit(2)
    cur = cur[key]
if isinstance(cur, bool):
    print("true" if cur else "false")
elif cur is None:
    print("null")
else:
    print(cur)
PY
}

fallback_stop_budget() {
    "$PYTHON" - "$work_dir/conf/default-chrono-conf.json" << 'PY'
import json
import sys

confirm = 150
try:
    template = json.load(open(sys.argv[1], encoding="utf-8"))
    value = template["chrono_keeper"]["DataStoreInternals"]["shutdown_confirm_timeout_secs"]
    if isinstance(value, int) and not isinstance(value, bool):
        confirm = value
except (OSError, ValueError, KeyError, TypeError):
    pass
print(confirm + 185)
PY
}

stop_deployment() {
    local label=$1 started state budget deadline last now pids
    started=$(date +%s)
    run_instance status || return 1
    state=$(json_field state) || { reason="$label: status has no state"; return 1; }
    if [ "$state" != "stopping" ]; then
        run_instance down || return 1
        state=$(json_field state) || { reason="$label: down has no state"; return 1; }
        if [ "$state" != "stopped" ] && [ "$state" != "stopping" ]; then
            reason="$label: down did not stop the deployment"
            return 1
        fi
    fi
    budget=$(json_field stop_budget_s 2>/dev/null || true)
    if [ -z "$budget" ] || [ "$budget" = null ]; then
        budget=$(fallback_stop_budget) || { reason="$label: cannot read the stop budget"; return 1; }
    fi
    budget=${budget%.*}
    deadline=$((started + budget + 5))
    while true; do
        run_instance status || return 1
        last=$("$PYTHON" -c 'import json,sys; reply=json.load(open(sys.argv[1])); last=reply.get("last_stop") or {}; print("" if last.get("ok") is not False else (last.get("reason") or "stop failed"))' "$runtime/reply.json") || {
            reason="$label: cannot read status"
            return 1
        }
        if [ -n "$last" ]; then
            reason="$label: $last"
            return 1
        fi
        state=$(json_field state) || { reason="$label: status has no state"; return 1; }
        if ! pids=$(daemon_pids); then
            reason="$label: pgrep failed"
            return 1
        fi
        if [ "$state" = "stopped" ] && [ -z "$pids" ]; then
            now=$(date +%s)
            printf '{"step":"%s","seconds":%s}\n' "$label" "$((now - started))"
            needs_cleanup=0
            return 0
        fi
        if [ "$(date +%s)" -ge "$deadline" ]; then
            reason="$label: did not reach stopped"
            return 1
        fi
        sleep 0.25
    done
}

force_cleanup() {
    local budget
    budget=$(fallback_stop_budget)
    "$PYTHON" - "$work_dir" "$budget" << 'PY'
import json
import os
import signal
import subprocess
import sys
import time
from pathlib import Path

work = Path(sys.argv[1])
budget = float(sys.argv[2])
if not hasattr(os, "pidfd_open") or not hasattr(signal, "pidfd_send_signal"):
    print("use the installed Linux Python with pidfd support")
    raise SystemExit(1)

def daemon_pids():
    result = subprocess.run(
        ["pgrep", "-af", r"chrono-(visor|keeper|grapher|player) --config"],
        capture_output=True, text=True, timeout=5, check=False,
    )
    if result.returncode not in (0, 1):
        print(f"pgrep failed: {result.stderr.strip()}")
        raise SystemExit(1)
    return [int(line.split(maxsplit=1)[0]) for line in result.stdout.splitlines()]

def kill_daemon(pid, conf_dir):
    try:
        fd = os.pidfd_open(pid)
    except ProcessLookupError:
        return False
    try:
        argv = (Path("/proc") / str(pid) / "cmdline").read_bytes().split(b"\0")
        if len(argv) < 3 or argv[1] != b"--config":
            return False
        actual = Path(os.fsdecode(argv[2]))
        if actual.parent != conf_dir:
            return False
        signal.pidfd_send_signal(fd, signal.SIGKILL)
        return True
    except (FileNotFoundError, ProcessLookupError):
        return False
    finally:
        os.close(fd)

lock = work / "monitor" / "instance.lock"
lock.parent.mkdir(parents=True, exist_ok=True)
deadline = time.monotonic() + budget
with lock.open("a") as handle:
    while True:
        try:
            import fcntl
            fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            break
        except BlockingIOError:
            if time.monotonic() >= deadline:
                print(json.dumps({"step": "cleanup lock timeout", "lock": str(lock)}))
                print(f"gave up waiting for instance lock: {lock}")
                raise SystemExit(1)
            time.sleep(0.25)
    conf_dir = work / "conf"
    while True:
        pids = daemon_pids()
        if not pids:
            break
        for pid in pids:
            if kill_daemon(pid, conf_dir):
                print(json.dumps({"step": "cleanup SIGKILL", "pid": pid}))
        if time.monotonic() >= deadline:
            print(f"daemons still running after cleanup: {pids}")
            raise SystemExit(1)
        time.sleep(0.25)
PY
}

# $! is the only background job there can be: a clio session, which leads its own
# process group, or the sleep between recalls.
kill_session() {
    local pid=${!:-} target
    [ -n "$pid" ] || return 0
    target=-$pid
    kill -0 -- "$target" 2>/dev/null || target=$pid
    kill -TERM -- "$target" 2>/dev/null || return 0
    for _ in {1..50}; do
        kill -0 -- "$target" 2>/dev/null || return 0
        sleep 0.1
    done
    kill -KILL -- "$target" 2>/dev/null || true
}

release_runtime() {
    if [ "$preserve_work_dir" = 1 ]; then
        printf '%s\n' "{\"step\":\"work directory retained\",\"work_dir\":$(json_dump "$work_dir")}"
        if [ -n "${DAEMON_LOCK_FD:-}" ]; then
            printf '%s\n' "{\"step\":\"daemon lock release after incomplete cleanup\",\"lock\":$(json_dump "$lock_path"),\"work_dir\":$(json_dump "$work_dir")}"
        fi
    elif [ -n "${scratch_work_dir:-}" ]; then
        rm -rf "$scratch_work_dir"
    fi
    if [ -n "${DAEMON_LOCK_FD:-}" ]; then
        exec {DAEMON_LOCK_FD}>&-
        DAEMON_LOCK_FD=
    fi
}

# Runs in the teardown, once the session is dead and the deployment is stopped,
# so a slow destination cannot delay the stop. Each run gets its own directory.
# The default destination is inside the work directory, so it is used only when
# that directory outlives the run.
keep_session_transcripts() {
    local base dest name
    if [ -n "$keep_sessions_arg" ]; then
        base=$keep_sessions_arg
    elif [ -n "$work_dir_arg" ] || [ "$preserve_work_dir" = 1 ]; then
        base=$work_dir/clio-sessions
    else
        return 0
    fi
    [ -n "${runtime:-}" ] && [ -f "$runtime/s1.jsonl" ] || return 0
    if ! mkdir -p "$base" || ! dest=$(mktemp -d "$base/run-$(date +%Y%m%dT%H%M%S).XXXXXX"); then
        keep_failure="cannot create session transcript directory $base"
        return 1
    fi
    kept_sessions_dir=$dest
    for name in "$runtime"/s*.jsonl "$runtime"/s*.err; do
        [ -f "$name" ] || continue
        command cp -f "$name" "$dest/" || {
            keep_failure="cannot copy $(basename "$name")"
            return 1
        }
    done
    if [ -d "$CLIO_CODER_HOME/state/sessions" ]; then
        mkdir -p "$dest/state" || {
            keep_failure="cannot create $dest/state"
            return 1
        }
        command cp -a "$CLIO_CODER_HOME/state/sessions" "$dest/state/" || {
            keep_failure="cannot copy nested session transcripts"
            return 1
        }
    fi
}

teardown() {
    local status=$1 stop_reason
    kill_session
    if [ "${needs_cleanup:-0}" = 1 ]; then
        if ! stop_deployment "final stop"; then
            stop_reason=$reason
            printf '%s\n' "{\"step\":\"cleanup\",\"error\":$(json_dump "$stop_reason")}"
            if ! force_cleanup; then
                preserve_work_dir=1
                stop_reason="$stop_reason. Cleanup failed"
            fi
            if [ -n "$failure" ]; then
                failure="$failure. Cleanup: $stop_reason"
            else
                failure=$stop_reason
            fi
            if [ "$status" -eq 0 ]; then
                status=1
            fi
        fi
    fi
    if ! keep_session_transcripts; then
        failure="${failure:+$failure. }$keep_failure"
        if [ "$status" -eq 0 ]; then
            status=1
        fi
    fi
    release_runtime
    if [ -n "${runtime:-}" ]; then
        printf '%s\n%s\n%s' "$status" "$kept_sessions_dir" "$failure" >"$runtime/result"
    fi
}

# The teardown runs in a subshell that ignores HUP, INT, and TERM, so a terminal
# signal cannot cut a stop step short. This shell only records the signal. The
# subshell writes to a file because the terminal or a pipe reader may be gone.
finish() {
    local status=$1
    finishing=1
    trap - EXIT
    trap '' PIPE
    exec 1>&3 2>&4
    if [ -n "${runtime:-}" ]; then
        (
            trap '' HUP INT TERM
            teardown "$status"
        ) </dev/null >"$runtime/stop.log" 2>&1
        if [ -f "$runtime/result" ]; then
            {
                read -r status
                IFS= read -r kept_sessions_dir
                IFS= read -r -d '' failure
            } <"$runtime/result"
        else
            status=1
            failure="${failure:+$failure. }the stop did not finish"
        fi
        (
            trap '' HUP INT TERM
            cat "$runtime/stop.log"
            rm -rf "$runtime"
        )
    else
        # Nothing was deployed; only a scratch directory and the lock can exist.
        (
            trap '' HUP INT TERM
            release_runtime
        )
    fi
    if [ -n "$kept_sessions_dir" ]; then
        printf '%s\n' "{\"step\":\"session transcripts\",\"path\":$(json_dump "$kept_sessions_dir")}"
    fi
    if [ -n "${signal_name:-}" ]; then
        if [ -n "$failure" ]; then
            printf 'FAIL %s; %s\n' "$signal_name" "$failure"
        else
            printf 'FAIL %s\n' "$signal_name"
        fi
        exit "$signal_status"
    fi
    if [ "$status" -eq 0 ] && [ -z "$failure" ]; then
        printf '%s\n' "PASS clio-memory"
        exit 0
    fi
    printf 'FAIL %s\n' "${failure:-${reason:-unknown failure}}"
    if [ "$status" -eq 0 ]; then
        status=1
    fi
    exit "$status"
}

on_signal() {
    if [ -z "$signal_name" ]; then
        signal_name=$1
        signal_status=$2
    fi
    if [ "$finishing" = 0 ]; then
        finish "$2"
    fi
}

copy_install_files() {
    local name src
    for name in bin lib tools; do
        src=$default_install/$name
        if [ -d "$src" ]; then
            command cp -a "$src" "$work_dir/$name" || return 1
        fi
    done
    mkdir -p "$work_dir/conf" || return 1
    for name in default-chrono-conf.json default-chrono-client-conf.json; do
        src=$default_install/conf/$name
        if [ -f "$src" ]; then
            command cp -f "$src" "$work_dir/conf/$name" || return 1
        fi
    done
    # The venv is large and its interpreter paths are absolute, so the scratch
    # tree links to the source rather than copying it. rm -rf unlinks that
    # symlink and leaves the source venv in place.
    if [ -d "$default_install/venv" ]; then
        ln -s "$(realpath "$default_install/venv")" "$work_dir/venv" || return 1
    fi
}

acquire_daemon_lock() {
    local path=$1 deadline
    # shellcheck disable=SC3023
    exec {DAEMON_LOCK_FD}>"$path" || { reason="cannot open daemon lock $path"; return 1; }
    deadline=$((SECONDS + 7200))
    while true; do
        if flock -n "$DAEMON_LOCK_FD"; then
            printf '%s\n' "{\"step\":\"daemon lock\",\"lock\":$(json_dump "$path"),\"held\":true}"
            return 0
        fi
        if [ "$SECONDS" -ge "$deadline" ]; then
            reason="daemon lock unavailable: $path"
            return 1
        fi
        sleep 0.25
    done
}

# Unsloth studio rejects the llamacpp placeholder token. With no
# CLIO_API_KEY_ENV the target sends Authorization: Bearer and no token.
# With CLIO_API_KEY_ENV it names that variable; the key is not written.
# maxTokens caps the completion: a 131072-token request gets no reply.
# The chronolog server is classed read. Contained yolo admits that
# class with no safety judge. execute, destructive, and unknown wait
# on the judge, and mcp.yaml rejects write. The class also covers
# tools that are not reads, so clio_session narrows the tool list.
write_clio_config() {
    local key_env=${CLIO_API_KEY_ENV:-}
    "$PYTHON" - "$CLIO_CODER_HOME/config/settings.yaml" "$CLIO_CODER_HOME/config/mcp.yaml" \
        "$CLIO_PROVIDER_URL" "$CLIO_MODEL" "$work_dir/bin/chronolog-mcp" "$client_conf" \
        "$work_dir" "$runtime/chrono-home" "$key_env" "$runtime/mcp-launch" << 'PY'
import json
import os
import shlex
import stat
import sys

settings, mcp, url, model, mcp_bin, client_conf, work_dir, chrono_home, key_env, launcher = sys.argv[1:11]

def q(value):
    return json.dumps(value)

if key_env:
    auth = f"    auth:\n      apiKeyEnvVar: {q(key_env)}\n"
    # The MCP server does not need the model key. Drop it before exec.
    os.umask(0o077)
    with open(launcher, "w", encoding="utf-8") as handle:
        handle.write(
            "#!/bin/bash\n"
            f"unset -- {key_env}\n"
            f"exec {shlex.quote(mcp_bin)} \"$@\"\n"
        )
    os.chmod(launcher, stat.S_IRWXU)
    mcp_cmd = launcher
else:
    auth = (
        "    auth:\n"
        "      headers:\n"
        "        Authorization: Bearer\n"
    )
    mcp_cmd = mcp_bin

open(settings, "w", encoding="utf-8").write(
    "version: 2\n"
    "targets:\n"
    "  - id: demo\n"
    "    runtime: llamacpp\n"
    f"    url: {q(url)}\n"
    f"    defaultModel: {q(model)}\n"
    "    lifecycle: user-managed\n"
    f"{auth}"
    "    capabilities:\n"
    "      maxTokens: 4096\n"
    "chat:\n"
    "  target: demo\n"
    f"  model: {q(model)}\n"
)
open(mcp, "w", encoding="utf-8").write(
    "version: 1\n"
    "servers:\n"
    "  - id: chronolog\n"
    f"    command: {q(mcp_cmd)}\n"
    f"    args: [{q('--client-conf')}, {q(client_conf)}, {q('--transport')}, {q('stdio')}]\n"
    "    env:\n"
    "      CHRONOLOG_MCP_IDENTITY: \"clio/main\"\n"
    "      CHRONOLOG_CHRONICLE: \"agent-memory\"\n"
    f"      CHRONOLOG_WORK_DIR: {q(work_dir)}\n"
    f"      CHRONOLOG_HOME: {q(chrono_home)}\n"
    "      FI_TCP_IFACE: \"lo\"\n"
    "    actionClass: read\n"
)
PY
}

read_gap_budget() {
    "$PYTHON" - "$work_dir/conf/chrono-keeper-conf-1.json" << 'PY'
import json
import sys

path = sys.argv[1]
try:
    keeper = json.load(open(path, encoding="utf-8"))["chrono_keeper"]["DataStoreInternals"]
    chunk = keeper["story_chunk_duration_secs"]
    late = keeper["ingest_late_bound_secs"]
except (OSError, ValueError, KeyError, TypeError) as exc:
    print(f"cannot read the session gap from {path}: {exc}", file=sys.stderr)
    raise SystemExit(1)
if isinstance(chunk, bool) or isinstance(late, bool) or not isinstance(chunk, (int, float)) or not isinstance(late, (int, float)):
    print(f"session gap settings are not numbers in {path}", file=sys.stderr)
    raise SystemExit(1)
if chunk < 0 or late < 0:
    print(f"session gap settings are negative in {path}", file=sys.stderr)
    raise SystemExit(1)
print(chunk + late + 5)
PY
}

interruptible_sleep() {
    local rc=0
    sleep "$1" &
    wait "$!" || rc=$?
    if [ "$rc" -ne 0 ]; then
        reason="session gap sleep failed with status $rc"
        return 1
    fi
}

recall_until_complete() {
    local budget until_arg start_mono elapsed attempts=0 state=incomplete
    local sleep_for session_status prompt2
    if ! budget=$(read_gap_budget); then
        reason="cannot read chunk and late bound from the generated keeper config"
        return 1
    fi
    if ! until_arg=$(run_checker until "$CLIO_CODER_HOME" "$runtime/s1.jsonl"); then
        reason=${until_arg:-cannot read the last receipt time}
        return 1
    fi
    prompt2="Use the chronolog MCP server through the gateway. Call context_open with name clio-memory and keep the session_handle it returns. Then call context_recall with that session_handle and until as the string \"${until_arg}\", copied character for character without converting it to another form. Print the result verdict and answer_complete fields, then every event with its text and its EventId exactly as returned. Do not call context_remember."
    start_mono=$("$PYTHON" -c 'import time; print(f"{time.monotonic():.6f}")')
    printf '%s\n' "{\"step\":\"session gap\",\"budget_s\":$budget}"
    # The budget only decides whether another attempt starts. Each attempt gets
    # the normal session timeout, and a timed-out one may hold a complete recall.
    while true; do
        attempts=$((attempts + 1))
        session_status=0
        clio_session 2 "$prompt2" || session_status=$?
        if [ "$session_status" -ne 0 ] && [ "$session_status" -ne 124 ]; then
            return 1
        fi
        session_status=0
        state=$(run_checker recall-state "$CLIO_CODER_HOME" "$runtime/s2.jsonl") || session_status=$?
        if [ "$session_status" -ne 0 ]; then
            reason=${state:-cannot read the recall ledger}
            return 1
        fi
        elapsed=$("$PYTHON" -c 'import time,sys; print(f"{time.monotonic() - float(sys.argv[1]):.3f}")' "$start_mono")
        if [ "$state" = complete ]; then
            break
        fi
        sleep_for=$("$PYTHON" -c 'import sys; print(f"{min(0.25, max(0.0, float(sys.argv[1]) - float(sys.argv[2]))):.3f}")' "$budget" "$elapsed")
        if [ "$sleep_for" = 0.000 ]; then
            break
        fi
        interruptible_sleep "$sleep_for" || return 1
    done
    printf '%s\n' "{\"step\":\"session gap\",\"seconds\":$elapsed,\"budget_s\":$budget,\"attempts\":$attempts}"
    if [ "$state" != complete ]; then
        reason="session 2 recall stayed incomplete after ${budget}s"
        return 1
    fi
}

# instance_control runs chronolog-instance up, down, and restart-keeper, and
# contained yolo would run it unjudged as a read. The sessions get these names
# only; bash and every other tool are refused.
ALLOWED_TOOLS=gateway,mcp_chronolog__context_open,mcp_chronolog__context_remember,mcp_chronolog__context_recall

clio_session() {
    local n=$1 prompt=$2 rc=0 tail
    (
        export CHRONOLOG_WORK_DIR=$work_dir
        export CHRONOLOG_HOME=$runtime/chrono-home
        export CHRONOLOG_MCP_IDENTITY=clio/main
        export CHRONOLOG_CHRONICLE=agent-memory
        export FI_TCP_IFACE=lo
        unset CHRONOLOG_PORTAL
        unset CHRONOLOG_QUERY
        cd "$runtime/work" || exit 97
        # A session and group of its own: no terminal signals, and one kill
        # reaches clio-coder and the MCP server it starts.
        exec setsid timeout -k 10 660 clio-coder run --no-delegate --autonomy yolo --timeout 600 \
            --allow-tools "$ALLOWED_TOOLS" --json-events terminal -- "$prompt"
    ) </dev/null >"$runtime/s${n}.jsonl" 2>"$runtime/s${n}.err" &
    wait "$!" || rc=$?
    if [ "$rc" -eq 124 ] || [ "$rc" -eq 137 ]; then
        reason="session $n timed out"
        return 124
    fi
    if [ "$rc" -ne 0 ]; then
        tail=$(tail -n 3 "$runtime/s${n}.err" | tr '\n' ' ')
        reason="session $n exited with status $rc: $tail"
        return 1
    fi
}

demo() {
    local prompt1 rc=0
    prompt1='Use the chronolog MCP server through the gateway. Call context_open with name clio-memory, create true and access read_write, and keep the session_handle it returns. Then call context_remember three times with that session_handle, operation ids clio-memory-1, clio-memory-2 and clio-memory-3, and these texts in order: "alpha: the build host is dragon", "beta: the gate holds mini", "gamma: reports go to orch/out". Print each remember verdict and EventId exactly as returned.'
    if ! run_instance up -k 1 -r 1 --wal --live-tail; then
        return 1
    fi
    if ! "$PYTHON" - "$runtime/reply.json" << 'PY'
import json
import sys
reply = json.load(open(sys.argv[1], encoding="utf-8"))
ok = (
    reply.get("state") == "ready" and reply.get("changed") is True and reply.get("wal") is True
    and reply.get("live_tail") is True and reply.get("keepers") == 1 and reply.get("groups") == 1
)
raise SystemExit(0 if ok else 1)
PY
    then
        reason="deployment did not start with WAL and live tail"
        return 1
    fi
    if [ ! -f "$client_conf" ]; then
        reason="client config was not generated: $client_conf"
        return 1
    fi
    if [ ! -x "$work_dir/bin/chronolog-mcp" ]; then
        reason="chronolog-mcp is missing from the work directory"
        return 1
    fi
    mkdir -p "$CLIO_CODER_HOME/config" "$XDG_STATE_HOME" "$runtime/work" "$runtime/chrono-home"
    write_clio_config || { reason="cannot write the Clio-coder config"; return 1; }
    clio_session 1 "$prompt1" || return 1
    recall_until_complete || return 1
    reason=$(run_checker sessions "$CLIO_CODER_HOME" "$runtime/s1.jsonl" "$runtime/s2.jsonl") || rc=$?
    if [ "$rc" -ne 0 ]; then
        [ -n "$reason" ] || reason="checker failed"
        return 1
    fi
    reason=
}

exec 3>&1 4>&2
trap 'on_signal SIGHUP 129' HUP
trap 'on_signal SIGINT 130' INT
trap 'on_signal SIGTERM 143' TERM
trap 'finish $?' EXIT

if [ -z "$work_dir_arg" ]; then
    parent=${TMPDIR:-$(dirname "$default_install")}
    mkdir -p "$parent" || { failure="cannot create $parent"; exit 1; }
    scratch_work_dir=$(mktemp -d "$parent/clio-memory.XXXXXX") || {
        failure="cannot create a scratch work directory"
        exit 1
    }
    work_dir=$scratch_work_dir
    default_run=1
    if ! copy_install_files; then
        failure="cannot copy the install into $work_dir"
        exit 1
    fi
else
    if [ ! -d "$work_dir_arg" ]; then
        failure="work directory is missing: $work_dir_arg"
        exit 1
    fi
    work_dir=$(realpath "$work_dir_arg")
fi
runtime=$(mktemp -d "${TMPDIR:-/tmp}/clio-memory-run.XXXXXX") || {
    failure="cannot create a runtime directory"
    exit 1
}
# Per-directory overrides beat CLIO_CODER_HOME. Drop them so this run's
# settings and session transcripts stay under the runtime directory.
unset CLIO_CODER_CONFIG_DIR CLIO_CODER_DATA_DIR CLIO_CODER_STATE_DIR CLIO_CODER_CACHE_DIR
export CLIO_CODER_HOME=$runtime/clio
export XDG_STATE_HOME=$runtime/xdg
client_conf=${client_conf_arg:-$work_dir/conf/chrono-client-conf.json}
printf '%s\n' "{\"step\":\"work directory\",\"work_dir\":$(json_dump "$work_dir"),\"default\":$([ "$default_run" = 1 ] && printf true || printf false)}"
export PATH="${work_dir}/bin:${PATH}"
for tool in chronolog-instance chronolog-mcp; do
    if ! command -v "$tool" >/dev/null 2>&1; then
        failure="$tool is not on PATH"
        exit 1
    fi
done
python_supports_pidfd() {
    "$1" -c 'import os,signal; raise SystemExit(0 if hasattr(os,"pidfd_open") and hasattr(signal,"pidfd_send_signal") else 1)'
}

if [ -x "$default_install/venv/bin/python" ] && python_supports_pidfd "$default_install/venv/bin/python"; then
    PYTHON=$default_install/venv/bin/python
elif [ -x /usr/bin/python3 ] && python_supports_pidfd /usr/bin/python3; then
    PYTHON=/usr/bin/python3
elif python_supports_pidfd "$PYTHON"; then
    PYTHON=$(command -v "$PYTHON")
else
    failure="use the installed Linux Python with pidfd support"
    exit 1
fi

if [ "$daemon_lock_set" -eq 1 ]; then
    if [ -n "$daemon_lock_arg" ]; then
        lock_path=$daemon_lock_arg
    fi
elif [ -n "${DAEMONS_LOCK+x}" ]; then
    if [ -n "$DAEMONS_LOCK" ]; then
        lock_path=$DAEMONS_LOCK
    fi
else
    lock_path=/tmp/chronolog-daemons.lock
fi
if [ -n "$lock_path" ]; then
    acquire_daemon_lock "$lock_path" || exit 1
fi

if ! pids=$(daemon_pids); then
    failure="pgrep failed"
    exit 1
fi
if [ -n "$pids" ]; then
    failure="ChronoLog daemons already running: ${pids//$'\n'/ }"
    exit 1
fi

needs_cleanup=1
demo || failure=${reason:-demo failed}
if [ -n "$failure" ]; then
    exit 1
fi
exit 0
