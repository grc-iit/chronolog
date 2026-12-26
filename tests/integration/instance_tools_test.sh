#!/bin/bash
# Integration test for chronolog-instance and the attach lease of chronolog-mcp
# against real daemons.
#
# The script makes two private work directories next to the install tree, each
# with its own conf and monitor directories and hard links to the installed
# binaries and libraries, so the install tree is only read and both
# deployments use the template's ports. The conf copies shorten
# shutdown_confirm_timeout_secs to CONFIRM_SECS and the grapher's
# story_chunk_duration_secs and acceptance_window_secs so a merged chunk
# seals within that confirm wait.
#
#   1. From no daemons, `up --wal --live-tail` starts one visor, grapher,
#      player and keeper and answers state ready, changed true, with the WAL
#      and the live tail on.
#   2. A durable write of EVENTS events is acknowledged, and a replay within
#      REPLAY_DEADLINE returns every acknowledged event by identity.
#   3. A second `up` with the same options answers changed false, and the four
#      processes are the same.
#   4. A chronolog-mcp server that ran instance_control action=attach is the
#      one entry in `status`'s attached list, with its pid.
#   5. `down` is refused while that server is attached, and the deployment
#      stays ready with the same processes.
#   6. After SIGKILL of keeper 1, `status` says partial and names keeper 1.
#   7. `restart-keeper 1` brings the state back to ready with a new keeper
#      process, and the replay returns the acknowledged events again.
#   8. `up` in the second work directory, while the first runs, fails with a
#      launch log.
#   9. The first deployment is still ready with the same processes.
#  10. `down --force` answers stopping within DOWN_SECS.
#  11. `status` reaches stopped within the stop budget, the recorded stop
#      succeeded, and every daemon of the first deployment is gone.
#
# The script reports 11 checks and its run time.
#
# Requires an install made with --with-mcp and deploy_local.sh --live-tail, and
# the build tree for the durable probe. The script takes an exclusive flock on
# DAEMONS_LOCK (default /tmp/chronolog-daemons.lock) for the whole run; set
# DAEMONS_LOCK= when the caller already holds it, and the script does not take
# the lock again. Waiting for the lock times out after 7200 seconds and exits
# 75. The script refuses to start while any ChronoLog daemon runs on the host.
# On every exit it stops its deployments, waits for any deploy helper that
# still runs, and kills only processes that run from its own directories, hold
# instance.lock or monitor/lifecycle/control.lock, or run
# deployment_lifecycle.py for that work directory. The grace wait is bounded
# by HELPER_SECS; after that, cleanup repeats verified pid+start-time kills
# until none remain, ignoring INT/TERM and never exiting while any helper is
# left. Exiting is what releases the daemon lock, both when this script took
# it and when a caller holds it around this process, so that wait runs in
# either case. Only then does cleanup sweep leftover daemons.
#
# Usage: WORK_DIR=~/chronolog-install/chronolog BUILD_DIR=~/chronolog-build/Debug \
#        [RUN_PARENT=<dir on the install's file system>] [KEEP_RUN_DIR=1] \
#        ./instance_tools_test.sh

set -u

WORK_DIR="$(realpath -m "${WORK_DIR:-$HOME/chronolog-install/chronolog}")"
BUILD_DIR="$(realpath -m "${BUILD_DIR:-$HOME/chronolog-build/Debug}")"
RUN_PARENT="$(realpath -m "${RUN_PARENT:-$(dirname "$WORK_DIR")}")"
KEEP_RUN_DIR="${KEEP_RUN_DIR:-0}"
DAEMONS_LOCK="${DAEMONS_LOCK-/tmp/chronolog-daemons.lock}"
PROBE="$BUILD_DIR/tests/integration/keeper-wal/chronolog-test-durable-probe"

CHRONICLE=InstanceToolsChronicle
STORY=InstanceToolsStory
EVENTS=50
CONFIRM_SECS=25
# The template grapher opens a window for 30 s and seals it 60 s after the
# window ends, up to 90 s after the window starts. Check 11 stops the keeper
# after CONFIRM_SECS. The keeper then gives up while that window is still
# open, so last_stop.ok is false on most runs. An event just after a boundary
# is sealed G_CHUNK_SECS later plus G_ACCEPT_SECS; that sum has to fit in
# CONFIRM_SECS. deploy_local.sh copies DataStoreInternals into each generated
# conf and rewrites ports and paths only. Each daemon parses its own block,
# so nothing rejects a keeper or player window that is larger than the
# grapher's. The keeper stays at the template 10 s / 15 s. Under reject it
# ships a chunk ingest_late_bound_secs (5 s) after the shared 10 s boundary,
# and this grapher closes that boundary 15 s after the end. The player stays
# at 60 s / 300 s; nothing ties its windows to the grapher.
G_CHUNK_SECS=10
G_ACCEPT_SECS=15
SEAL_SECS=$((G_CHUNK_SECS + G_ACCEPT_SECS))
REPLAY_DEADLINE=60
DOWN_SECS=10
PROBE_SECS=120
HELPER_SECS=90
STARTED_AT=$(date +%s)

PASS=0
FAIL=0
RUN_DIR=""
MCP_PID=""

say() { echo -e "[instance_tools_test $(date +%H:%M:%S)] $*"; }
ok() { say "PASS: $*"; PASS=$((PASS + 1)); }
bad() { say "FAIL: $*"; FAIL=$((FAIL + 1)); }
check() { # $1 = status, $2 = what it checks, $3 = what was seen
    if [ "$1" -eq 0 ]; then ok "$2"; else bad "$2: $3"; fi
}

instance() { # $1 = work directory, then the command
    local work=$1
    shift
    timeout 120 "$work/bin/chronolog-instance" --work-dir "$work" "$@"
}
field() { jq -r "$2" <<< "$1" 2> /dev/null; }
brief() { jq -c '{verdict, message, state, reason, changed}' <<< "$1" 2> /dev/null || echo "$1"; }
daemon_pids() { field "$1" '[.daemons[].pid] | sort | join(" ")'; }

# processes whose executable lies in the run directory
own_processes() {
    local entry
    for entry in /proc/[0-9]*; do
        case "$(readlink "$entry/exe" 2> /dev/null)" in
            "$RUN_DIR"/*/bin/chrono-*) echo "${entry#/proc/}" ;;
        esac
    done
}

wait_stopped() { # $1 = work directory, $2 = seconds; leaves the last status in LAST
    local deadline=$(($(seconds) + $2))
    while :; do
        LAST=$(instance "$1" status)
        [ "$(field "$LAST" .state)" != stopping ] && break
        [ "$(seconds)" -ge "$deadline" ] && break
        idle 1
    done
    [ "$(field "$LAST" .state)" = stopped ]
}

# Overridable so a test can move the clock and the pauses without sleeping.
seconds() { date +%s; }
idle() { sleep "$1"; }
wait_lock() { # $1 = seconds, $2 = lock path; 0 when this process took the lock
    flock -w "$1" "$2" true
}

# Field 22 of /proc/pid/stat: the start time, so a recycled pid is not the helper.
start_ticks() { # $1 = pid
    local rest ticks
    [ -r "/proc/$1/stat" ] || return 1
    rest=$(sed -n 's/.*) //p' "/proc/$1/stat") || return 1
    # Words of rest are stat fields 3 onward; field 22 is word 20.
    read -r _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ ticks _ <<< "$rest"
    [ -n "${ticks:-}" ] || return 1
    printf '%s\n' "$ticks"
}

# True when this pid still has instance.lock or monitor/lifecycle/control.lock open.
# A pid from an earlier listing may have exited, and the number may now be another process.
holds_lock() { # $1 = work directory, $2 = pid
    local work fd target inst ctrl
    work=$(realpath -m "$1")
    inst="$work/monitor/instance.lock"
    ctrl="$work/monitor/lifecycle/control.lock"
    [ -d "/proc/$2" ] || return 1
    for fd in /proc/"$2"/fd/*; do
        [ -e "$fd" ] || continue
        target=$(readlink "$fd" 2> /dev/null) || continue
        if [ "$target" = "$inst" ] || [ "$target" = "$ctrl" ]; then
            return 0
        fi
    done
    return 1
}

# True when this pid is a deployment_lifecycle.py command targeting $1 (--work-dir).
is_lifecycle_helper() { # $1 = work directory, $2 = pid
    local work="$1" pid="$2" arg="" seen_script=0 seen_workdir=0 resolved
    [ -r "/proc/$pid/cmdline" ] || return 1
    # Empty arg before each read so a failed read cannot reuse the previous argument.
    while arg=""; IFS= read -r -d '' arg || [ -n "$arg" ]; do
        if [ "$seen_workdir" -eq 1 ]; then
            if [ "$arg" = "$work" ]; then
                seen_workdir=2
            else
                resolved=$(realpath -m "$arg" 2> /dev/null) || resolved="$arg"
                if [ "$resolved" = "$work" ]; then
                    seen_workdir=2
                else
                    seen_workdir=0
                fi
            fi
        elif [ "$arg" = "--work-dir" ]; then
            seen_workdir=1
        elif [[ "$arg" == --work-dir=* ]]; then
            resolved="${arg#--work-dir=}"
            if [ "$resolved" = "$work" ] || [ "$(realpath -m "$resolved" 2> /dev/null || printf '%s' "$resolved")" = "$work" ]; then
                seen_workdir=2
            else
                seen_workdir=0
            fi
        fi
        if [[ "$arg" != *$'\n'* ]]; then
            case "$arg" in
                */deployment_lifecycle.py|deployment_lifecycle.py) seen_script=1 ;;
            esac
        fi
    done < "/proc/$pid/cmdline" 2> /dev/null
    [ "$seen_script" -eq 1 ] && [ "$seen_workdir" -eq 2 ]
}

# True when this pid is still a deploy helper for $1 (holds either lock or runs deployment_lifecycle.py).
is_helper() { # $1 = work directory, $2 = pid
    local work
    work=$(realpath -m "$1")
    holds_lock "$work" "$2" || is_lifecycle_helper "$work" "$2"
}

# The processes that hold the deployment's instance.lock or monitor/lifecycle/control.lock,
# one pid per line. The wrapper, deploy_local.sh (outer and inner under fenced_command) and
# its helpers have one or both open; the daemons do not. Non-zero when the listing itself
# fails: an empty result is not "nobody". find exits 1 when a process disappears mid-walk;
# the pids it did print are kept.
lock_holders() { # $1 = work directory
    local work inst ctrl found dir pid
    work=$(realpath -m "$1")
    inst="$work/monitor/instance.lock"
    ctrl="$work/monitor/lifecycle/control.lock"
    found=$(find /proc -mindepth 3 -maxdepth 3 -path '/proc/[0-9]*/fd/*' \
        \( -lname "$inst" -o -lname "$ctrl" \) -printf '%h\n' 2> /dev/null) || found=${found:-}
    if [ -z "$found" ]; then
        # Verify find and /proc fd inspection actually work on our own pid (walking all of /proc
        # can exit 1 whenever an unrelated host process disappears mid-walk).
        find "/proc/$$/fd" -maxdepth 1 -printf '%h\n' > /dev/null 2>&1 || return 1
        return 0
    fi
    for dir in $found; do
        pid=${dir#/proc/}
        pid=${pid%%/*}
        [ "$pid" = "$$" ] || [ "$pid" = "$BASHPID" ] && continue
        echo "$pid"
    done | sort -u
}

# The deployment_lifecycle.py processes running for $1 (--work-dir), one pid per line.
lifecycle_helper_pids() { # $1 = work directory
    local work entry pid
    work=$(realpath -m "$1")
    [ -r "/proc/$$/cmdline" ] || return 1
    for entry in /proc/[0-9]*; do
        [ -d "$entry" ] || continue
        pid=${entry#/proc/}
        [ "$pid" = "$$" ] || [ "$pid" = "$BASHPID" ] && continue
        if is_lifecycle_helper "$work" "$pid"; then
            echo "$pid"
        fi
    done | sort -u
}

# Every helper pid for $1: holders of instance.lock or control.lock, plus deployment_lifecycle.py.
helper_pids() { # $1 = work directory
    local holders="" helpers="" rc=0
    holders=$(lock_holders "$1") || rc=1
    helpers=$(lifecycle_helper_pids "$1") || rc=1
    {
        if [ -n "$holders" ]; then printf '%s\n' "$holders"; fi
        if [ -n "$helpers" ]; then printf '%s\n' "$helpers"; fi
    } | sort -u
    return "$rc"
}

# True when neither lock is held and no helper process for $1 remains.
helpers_gone() { # $1 = work directory
    local work inst ctrl holders helpers pid
    work=$(realpath -m "$1")
    inst="$work/monitor/instance.lock"
    ctrl="$work/monitor/lifecycle/control.lock"
    if [ -e "$inst" ] && ! wait_lock 0 "$inst"; then
        return 1
    fi
    if [ -e "$ctrl" ] && ! wait_lock 0 "$ctrl"; then
        return 1
    fi
    helpers=$(lifecycle_helper_pids "$work") || return 1
    [ -z "$helpers" ] || return 1
    if holders=$(lock_holders "$work"); then
        for pid in $holders; do
            holds_lock "$work" "$pid" && return 1
        done
    fi
    return 0
}

# Kill helpers for $1, re-verifying each pid's helper status and start time before kill -9.
stop_verified_holders() { # $1 = work directory
    local work pid start found
    work=$(realpath -m "$1")
    found=$(helper_pids "$work") || found=${found:-}
    [ -n "$found" ] || return 0
    for pid in $found; do
        start=$(start_ticks "$pid") || continue
        if is_helper "$work" "$pid" && [ "$(start_ticks "$pid" 2> /dev/null || true)" = "$start" ]; then
            say "killing pid $pid, deploy helper for $work"
            kill -9 "$pid" 2> /dev/null || say "ERROR: cannot kill helper pid $pid for $work"
        fi
    done
}

# Waits until no command that can launch a daemon runs in the work directory:
# neither instance.lock nor monitor/lifecycle/control.lock is held, and no
# deployment_lifecycle.py helper for $1 remains. After $2 seconds, repeats
# verified kills (bounded) until none are left. Returns non-zero if any remain.
wait_helpers() { # $1 = work directory, $2 = seconds
    local work deadline kill_deadline passes=0
    work=$(realpath -m "$1")
    deadline=$(($(seconds) + $2))
    while :; do
        if helpers_gone "$work"; then
            return 0
        fi
        [ "$(seconds)" -ge "$deadline" ] && break
        idle 0.2
    done
    kill_deadline=$(($(seconds) + ${HELPER_KILL_SECS:-30}))
    while :; do
        stop_verified_holders "$work" || true
        if helpers_gone "$work"; then
            return 0
        fi
        passes=$((passes + 1))
        if [ "$(seconds)" -ge "$kill_deadline" ] || [ "$passes" -ge "${HELPER_KILL_PASSES:-50}" ]; then
            break
        fi
        idle 0.2
    done
    say "ERROR: deploy helpers for $work are still running after $2 s; not releasing DAEMONS_LOCK while a helper may launch a daemon"
    return 1
}

# Never exit cleanup (which drops DAEMONS_LOCK) while a deploy helper for $1 remains.
hold_until_helpers_gone() { # $1 = work directory
    local work last_log=0 now
    work=$(realpath -m "$1")
    while ! helpers_gone "$work"; do
        stop_verified_holders "$work" || true
        if helpers_gone "$work"; then
            return 0
        fi
        now=$(seconds)
        if [ "$last_log" -eq 0 ] || [ "$((now - last_log))" -ge 10 ]; then
            say "ERROR: a deploy helper for $work is still running; holding DAEMONS_LOCK (pid $$) until it exits"
            last_log=$now
        fi
        idle 1
    done
}

stop_mcp() {
    [ -n "$MCP_PID" ] || return 0
    touch "$RUN_DIR/mcp_stop"
    local i
    for i in $(seq 1 30); do
        kill -0 "$MCP_PID" 2> /dev/null || break
        sleep 0.5
    done
    kill -9 "$MCP_PID" 2> /dev/null
    wait "$MCP_PID" 2> /dev/null
    MCP_PID=""
}

cleanup() {
    local status=$? pid work
    trap - EXIT
    trap '' INT TERM
    [ -n "$RUN_DIR" ] || exit "$status"
    stop_mcp
    for work in "$FIRST" "$SECOND"; do
        [ -d "$work" ] || continue
        if ! wait_helpers "$work" "$HELPER_SECS"; then
            [ "$status" -eq 0 ] && status=1
            hold_until_helpers_gone "$work"
        fi
        [ -x "$work/bin/chronolog-instance" ] || continue
        if [ "$(field "$(instance "$work" status)" .state)" != stopped ]; then
            instance "$work" down --force > /dev/null 2>&1
            wait_stopped "$work" $((CONFIRM_SECS + 190)) || say "the deployment in $work did not stop in order"
            if ! wait_helpers "$work" "$HELPER_SECS"; then
                [ "$status" -eq 0 ] && status=1
                hold_until_helpers_gone "$work"
            fi
        fi
    done
    for pid in $(own_processes); do
        say "killing leftover process $pid"
        kill -9 "$pid" 2> /dev/null
    done
    if [ "$KEEP_RUN_DIR" = 1 ] || [ "$FAIL" -ne 0 ]; then
        say "run directory kept: $RUN_DIR"
    else
        rm -rf -- "$RUN_DIR"
    fi
    exit "$status"
}

for tool in jq flock timeout python3; do
    command -v "$tool" > /dev/null || { say "$tool not found"; exit 2; }
done
if [ "$SEAL_SECS" -gt "$CONFIRM_SECS" ]; then
    say "worst-case grapher seal ${SEAL_SECS}s exceeds shutdown confirm ${CONFIRM_SECS}s"
    exit 2
fi
[ -x "$PROBE" ] || { say "probe not found at $PROBE"; exit 2; }
[ -x "$WORK_DIR/bin/chronolog-instance" ] || { say "no chronolog-instance in $WORK_DIR/bin"; exit 2; }
[ -f "$WORK_DIR/venv/.chronolog-mcp-complete" ] || { say "install $WORK_DIR with --with-mcp first"; exit 2; }
grep -q -- '--live-tail)' "$WORK_DIR/tools/deploy/deploy_local.sh" || {
    say "deploy_local.sh in $WORK_DIR has no --live-tail"
    exit 2
}

if [ -n "$DAEMONS_LOCK" ]; then
    exec 9> "$DAEMONS_LOCK" || { say "cannot open $DAEMONS_LOCK"; exit 2; }
    if ! flock -n 9; then
        say "waiting for $DAEMONS_LOCK"
        flock -w 7200 -E 75 9
        lock_status=$?
        if [ "$lock_status" -eq 75 ]; then
            say "timed out waiting for $DAEMONS_LOCK"
            exit 75
        fi
        [ "$lock_status" -eq 0 ] || { say "cannot take $DAEMONS_LOCK"; exit 2; }
    fi
    say "holding $DAEMONS_LOCK"
fi
if pgrep -af "chrono-(visor|keeper|grapher|player) --config"; then
    say "a ChronoLog daemon is already running on this host"
    exit 2
fi

RUN_DIR=$(mktemp -d "$RUN_PARENT/instance-tools.XXXXXX") || exit 2
FIRST="$RUN_DIR/first"
SECOND="$RUN_DIR/second"
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

for work in "$FIRST" "$SECOND"; do
    mkdir -p "$work/conf" || exit 2
    # Hard links: each daemon's /proc/<pid>/exe then names this directory.
    command cp -al "$WORK_DIR/bin" "$WORK_DIR/lib" "$work/" || { say "cannot link the install into $work"; exit 2; }
    command cp -r "$WORK_DIR/tools" "$work/" || exit 2
    ln -s "$WORK_DIR/venv" "$work/venv" || exit 2
    command cp "$WORK_DIR/conf/default-chrono-client-conf.json" "$work/conf/" || exit 2
    # Short windows: the template's 30 s chunk and 60 s acceptance seal after
    # the keeper's CONFIRM_SECS confirm wait, and check 11 then sees an
    # unconfirmed WAL. These two seal within that wait. See G_CHUNK_SECS.
    jq --argjson confirm "$CONFIRM_SECS" \
        --argjson chunk "$G_CHUNK_SECS" \
        --argjson accept "$G_ACCEPT_SECS" \
        '.chrono_keeper.DataStoreInternals.shutdown_confirm_timeout_secs = $confirm |
         .chrono_grapher.DataStoreInternals.story_chunk_duration_secs = $chunk |
         .chrono_grapher.DataStoreInternals.acceptance_window_secs = $accept' \
        "$WORK_DIR/conf/default-chrono-conf.json" > "$work/conf/default-chrono-conf.json" || exit 2
done
say "worst-case grapher seal ${SEAL_SECS}s (story_chunk_duration_secs ${G_CHUNK_SECS} + acceptance_window_secs ${G_ACCEPT_SECS}); keeper confirm ${CONFIRM_SECS}s"
# query port 0 (any free port), so the probe and the MCP server can run together
jq '.chrono_client.ClientQueryService.rpc.service_base_port = 0' \
    "$FIRST/conf/default-chrono-client-conf.json" > "$RUN_DIR/reader_conf.json" || exit 2

identities() { grep -E '^[0-9]+ [0-9]+ [0-9]+$' "$1" | sort -u; } # "<time> <client id> <index>" lines

replay_has_all() { # waits until a replay returns every acknowledged identity
    local deadline=$(($(date +%s) + REPLAY_DEADLINE)) missing
    while :; do
        timeout "$PROBE_SECS" "$PROBE" --config "$RUN_DIR/reader_conf.json" --chronicle "$CHRONICLE" \
            --story "$STORY" --replay > "$RUN_DIR/replay.out" 2>&1
        identities "$RUN_DIR/replay.out" > "$RUN_DIR/replayed"
        missing=$(comm -23 "$RUN_DIR/acked" "$RUN_DIR/replayed" | wc -l)
        [ "$missing" -eq 0 ] && grep -q '^REPLAY_STATUS CL_SUCCESS$' "$RUN_DIR/replay.out" && return 0
        [ "$(date +%s)" -ge "$deadline" ] && break
        sleep 1
    done
    say "replay misses $missing of $(wc -l < "$RUN_DIR/acked") events; $(grep '^REPLAY_STATUS' "$RUN_DIR/replay.out")"
    return 1
}

# Runs chronolog-mcp on pipes, attaches it, writes the reply to the ready file
# and ends the server once the stop file exists.
cat > "$RUN_DIR/mcp_client.py" << 'PY'
import json
import os
import pathlib
import subprocess
import sys
import time

launcher, ready, stop = sys.argv[1:4]
server = subprocess.Popen([launcher], stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True)


def send(message):
    server.stdin.write(json.dumps({"jsonrpc": "2.0", **message}) + "\n")
    server.stdin.flush()


def answer(number):
    for line in server.stdout:
        message = json.loads(line)
        if message.get("id") == number:
            return message["result"]
    raise SystemExit("chronolog-mcp closed its output")


try:
    send({"id": 1, "method": "initialize", "params": {
        "protocolVersion": "2025-03-26", "capabilities": {}, "clientInfo": {"name": "instance-tools", "version": "1"}}})
    answer(1)
    send({"method": "notifications/initialized"})
    send({"id": 2, "method": "tools/call", "params": {"name": "instance_control", "arguments": {"action": "attach"}}})
    reply = json.loads(answer(2)["content"][0]["text"])
    pathlib.Path(ready + ".tmp").write_text(json.dumps({"pid": server.pid, "reply": reply}))
    os.replace(ready + ".tmp", ready)
    while not os.path.exists(stop):
        time.sleep(0.2)
    server.stdin.close()
    server.wait(timeout=10)
finally:
    if server.poll() is None:
        server.kill()
        server.wait()
PY

# 1. up from nothing
say "up in $FIRST"
UP_OPTIONS=(up --wal --live-tail)
reply=$(instance "$FIRST" "${UP_OPTIONS[@]}")
[ "$(field "$reply" '[.state, .changed, .wal, .live_tail, (.daemons | length)] | map(tostring) | join(" ")')" = \
    "ready true true true 4" ]
check $? "up starts the deployment and reports it ready" "$(brief "$reply")"
if [ "$(field "$reply" .state)" != ready ]; then
    field "$reply" '.launch_logs // {} | to_entries[] | "--- \(.key)", .value[]'
    exit 1
fi
# deploy_local.sh copies DataStoreInternals through. Read the generated conf
# the daemons actually opened, not only the template copy.
g_chunk=$(jq -r '.chrono_grapher.DataStoreInternals.story_chunk_duration_secs' "$FIRST/conf/chrono-grapher-conf-1.json")
g_accept=$(jq -r '.chrono_grapher.DataStoreInternals.acceptance_window_secs' "$FIRST/conf/chrono-grapher-conf-1.json")
k_confirm=$(jq -r '.chrono_keeper.DataStoreInternals.shutdown_confirm_timeout_secs' "$FIRST/conf/chrono-keeper-conf-1.json")
k_chunk=$(jq -r '.chrono_keeper.DataStoreInternals.story_chunk_duration_secs' "$FIRST/conf/chrono-keeper-conf-1.json")
k_accept=$(jq -r '.chrono_keeper.DataStoreInternals.acceptance_window_secs' "$FIRST/conf/chrono-keeper-conf-1.json")
p_chunk=$(jq -r '.chrono_player.DataStoreInternals.story_chunk_duration_secs' "$FIRST/conf/chrono-player-conf-1.json")
p_accept=$(jq -r '.chrono_player.DataStoreInternals.acceptance_window_secs' "$FIRST/conf/chrono-player-conf-1.json")
say "generated conf: keeper chunk ${k_chunk}s acceptance ${k_accept}s confirm ${k_confirm}s; grapher chunk ${g_chunk}s acceptance ${g_accept}s; player chunk ${p_chunk}s acceptance ${p_accept}s; worst-case seal $((g_chunk + g_accept))s"
if [ "$g_chunk" != "$G_CHUNK_SECS" ] || [ "$g_accept" != "$G_ACCEPT_SECS" ] || [ "$k_confirm" != "$CONFIRM_SECS" ]; then
    say "generated grapher windows or keeper confirm do not match the conf copy"
    exit 2
fi
pids=$(daemon_pids "$reply")

# 2. a write and a replay
timeout "$PROBE_SECS" "$PROBE" --config "$RUN_DIR/reader_conf.json" --chronicle "$CHRONICLE" --story "$STORY" \
    --write "$EVENTS" --mode durable > "$RUN_DIR/write.out" 2>&1
identities "$RUN_DIR/write.out" > "$RUN_DIR/acked"
[ "$(wc -l < "$RUN_DIR/acked")" -eq "$EVENTS" ] && replay_has_all
check $? "$EVENTS durable events are written and replayed" "$(grep '^WRITE_' "$RUN_DIR/write.out" | paste -sd ',' -)"

# 3. a second up
reply=$(instance "$FIRST" "${UP_OPTIONS[@]}")
[ "$(field "$reply" '"\(.state) \(.changed)"')" = "ready false" ] && [ "$(daemon_pids "$reply")" = "$pids" ]
check $? "a second up changes nothing" "$(brief "$reply")"

# 4. an attached MCP server
env -u CHRONOLOG_WORK_DIR -u CHRONOLOG_PORTAL -u CHRONOLOG_QUERY CHRONOLOG_CLIENT_CONF="$RUN_DIR/reader_conf.json" \
    CHRONOLOG_MCP_IDENTITY=instance-tools CHRONOLOG_HOME="$RUN_DIR/home" \
    python3 "$RUN_DIR/mcp_client.py" "$FIRST/bin/chronolog-mcp" "$RUN_DIR/mcp_ready" "$RUN_DIR/mcp_stop" \
    2> "$RUN_DIR/mcp.err" &
MCP_PID=$!
for _ in $(seq 1 120); do
    [ -f "$RUN_DIR/mcp_ready" ] && break
    kill -0 "$MCP_PID" 2> /dev/null || break
    sleep 0.5
done
server_pid=$(jq -r .pid "$RUN_DIR/mcp_ready" 2> /dev/null)
reply=$(instance "$FIRST" status)
[ -n "$server_pid" ] &&
    [ "$(field "$reply" '.attached | map("\(.pid) \(.identity)") | join(",")')" = "$server_pid instance-tools" ]
check $? "status lists the attached MCP server" \
    "attached $(field "$reply" '.attached | tostring'); server $(cat "$RUN_DIR/mcp_ready" 2> /dev/null || tail -3 "$RUN_DIR/mcp.err")"

# 5. down is refused
refusal=$(instance "$FIRST" down)
code=$?
reply=$(instance "$FIRST" status)
[ $code -eq 1 ] && [ "$(field "$refusal" .verdict)" = refused ] && [ "$(field "$reply" .state)" = ready ] &&
    [ "$(daemon_pids "$reply")" = "$pids" ]
check $? "down is refused while a server is attached" "exit $code $(brief "$refusal"); then $(brief "$reply")"

# 6. a killed keeper
old_keeper=$(field "$reply" '.daemons[] | select(.component == "keeper") | .pid')
kill -9 "$old_keeper"
for _ in $(seq 1 50); do
    [ -d "/proc/$old_keeper" ] || break
    sleep 0.1
done
reply=$(instance "$FIRST" status)
[ "$(field "$reply" .state)" = partial ] && [[ "$(field "$reply" .reason)" == *"keeper 1"* ]]
check $? "status is partial and names keeper 1 after its SIGKILL" "$(brief "$reply")"

# 7. restart-keeper
reply=$(instance "$FIRST" restart-keeper 1)
new_keeper=$(field "$reply" '.daemons[] | select(.component == "keeper") | .pid')
[ "$(field "$reply" .state)" = ready ] && [ -n "$new_keeper" ] && [ "$new_keeper" != "$old_keeper" ] && replay_has_all
check $? "restart-keeper 1 brings the deployment back to ready" "$(brief "$reply")"
pids=$(daemon_pids "$(instance "$FIRST" status)")

# 8 and 9. a second work directory on the same ports
say "up in $SECOND while the first runs"
reply=$(instance "$SECOND" "${UP_OPTIONS[@]}")
code=$?
[ $code -eq 1 ] && [ "$(field "$reply" .verdict)" = failed ] && [ "$(field "$reply" '.launch_logs | length')" -gt 0 ]
check $? "up in a second work directory fails with the launch logs" "exit $code $(brief "$reply")"
reply=$(instance "$FIRST" status --probe)
[ "$(field "$reply" '"\(.state) \(.probe.portal_accepts)"')" = "ready true" ] && [ "$(daemon_pids "$reply")" = "$pids" ]
check $? "the first deployment keeps running" "$(brief "$reply")"

# 10 and 11. down --force
before=$(date +%s)
reply=$(instance "$FIRST" down --force)
took=$(($(date +%s) - before))
[ "$(field "$reply" .state)" = stopping ] && [ $took -le $DOWN_SECS ]
check $? "down --force starts the stop and returns" "after $took s $(brief "$reply")"
budget=$(field "$reply" '.stop_budget_s // 205')
wait_stopped "$FIRST" $((budget + 15))
stopped=$?
left=""
for pid in $pids; do [ -d "/proc/$pid" ] && left="$left $pid"; done
[ $stopped -eq 0 ] && [ "$(field "$LAST" .last_stop.ok)" = true ] && [ -z "$left" ]
check $? "the deployment reaches stopped with every daemon gone" "left:$left; $(brief "$LAST") $(field "$LAST" '.last_stop | tostring')"

say "$PASS passed, $FAIL failed in $(($(date +%s) - STARTED_AT)) s"
[ $FAIL -eq 0 ]
