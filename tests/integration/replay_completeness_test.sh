#!/bin/bash
# Integration test: with live_tail_read on, a durable write is in a replay
# before its chunk seals, and that replay does not raise complete_through.
# A tail started before the write still withholds the event until the
# frontier passes it. With the knob off, the same write stays out of the
# replay until the chunk seals.
#
# Deployment: 1 visor, 1 grapher, 1 player and 2 keepers, WAL on
# (deploy_local.sh --wal). Checks 1 and 3 deploy with --live-tail. Check 2
# deploys without it. The flag is applied only to the generated keeper
# configs; the template's live_tail_read stays false. The script patches the
# installed conf template's protocol for the second transport and restores
# that file on exit. It does not edit the source template. The keepers'
# WALs go in WORK_DIR/wal; the script refuses to start when that directory
# already holds a WAL, and removes the ones it made on exit.
#
# The seal window is read from the generated keeper config, not hard-coded.
# A chunk [start, end) seals once the keeper clock reaches end +
# ingest_late_bound_secs (AdmissionWindow::clockFloor is now minus that
# bound; KeeperStoryPipeline::sealStoryChunksThrough seals while end <=
# sealBound). dataCollectionTask sleeps 1s between collectIngestedEvents and
# extractDecayedStoryChunks, so the extract lands at most about one loop
# later. Open events are visible only after that collect
# (KeeperStoryPipeline: the ingestion deque can hold them for that tick).
# A replay waits until every keeper in the group has merged, so one loop is
# not enough: the first run on this host saw the event 1979ms after the ack.
# AT_ONCE_SECS is two of those loops. The run refuses a template whose late
# bound is not larger, so a hit inside the window cannot be a sealed chunk.
# The reply is stamped when the replay returns. A fetch that started before
# extractDecayedStoryChunks misses, and the two keepers do not extract on the
# same tick. The first run's knob-off event was in a reply 2.19s after the
# bound, so SEAL_LAG_SECS is two collection loops plus that reply.
#
# Checks, per protocol:
#   1. Knob on. A durable write is in a ReplayStoryInfo issued within
#      AT_ONCE_SECS, and that reply returns before the chunk can have sealed.
#   2. Knob off. The first replay does not contain the write. No replay
#      before end + late bound does. A replay does contain it by that time
#      plus SEAL_LAG_SECS.
#   3. Knob on. TailStory is already running before the write. A replay
#      returns the event while complete_through is below it, and that reply
#      is earlier than any tail reply that contains it. No tail reply
#      contains it unless frontier is above it, and at least one tail reply
#      after the write does not contain it.
#
# The fourth group of checks from the older text (complete_through rising,
# a stopped keeper, a WAL restart, a refused late write) is tail_gapfree_test.sh.
#
# This script does not take /tmp/chronolog-daemons.lock. Callers hold it.
# It refuses to start while any ChronoLog daemon is running, and it stops
# only daemons launched from WORK_DIR.
#
# Usage: flock -w 7200 /tmp/chronolog-daemons.lock \
#        env WORK_DIR=~/chronolog-install/chronolog \
#        [PROTOCOLS="ofi+tcp ofi+sockets"] [KEEP_RUN_DIR=1] \
#        tests/integration/replay_completeness_test.sh

set -u
set -o pipefail
# A write to the probe FIFO after the probe has exited raises SIGPIPE. The
# default action kills this shell with status 141 and does not run the EXIT
# trap, which leaves the template patched and the daemons up. Ignore SIGPIPE
# so printf returns EPIPE and the caller takes the failure path into cleanup.
trap '' PIPE

WORK_DIR="$(realpath -m "${WORK_DIR:-$HOME/chronolog-install/chronolog}")"
KEEP_RUN_DIR="${KEEP_RUN_DIR:-0}"
REPO_ROOT="$(realpath "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/../../")"
PROBE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/replay_completeness_probe.py"

CONF_DIR="$WORK_DIR/conf"
CONF_TEMPLATE="$CONF_DIR/default-chrono-conf.json"
CONF_BACKUP="$CONF_TEMPLATE.replay_completeness_backup"
CLIENT_TEMPLATE="$CONF_DIR/default-chrono-client-conf.json"
DEPLOY="$WORK_DIR/tools/deploy/deploy_local.sh"

CHRONICLE=ReplayCompleteness
# Filled in per protocol with RUN_TAG so a later run does not read an earlier
# run's archived events from a fixed story name.
STORY_IMMEDIATE=""
STORY_SEALED=""
STORY_TAIL=""
RUN_TAG=""
OUT=""
SESSION_PORT=5571
TAIL_PORT=5572

# See the header. The at-once window is two collection loops. The seal lag is
# two loops plus the replay that straddles the extract. Neither is a chunk length.
# The tail wait adds TAIL_SLACK_SECS on top of that seal window: the frontier
# can trail the extract, and the 250 ms tail poll must not stop at the replay's
# 4 s ceiling.
AT_ONCE_SECS=3
SEAL_LAG_SECS=4
TAIL_SLACK_SECS=10

PASS=0
FAIL=0
RUN_PASS=0
RUN_FAIL=0
CLEANED=0
SESSION_N=0
SESSION_FD=0
SESSION_PID=""
SESSION_LINES=0
SESSION_OUT=""
TAIL_PID=""
TAIL_STOP=""
RUN_DIR=""
# Set by deploy_stack: from then on WORK_DIR/wal holds this script's WALs.
WAL_MADE=0

if [ -z "${PYTHON:-}" ]; then
    if [ -x "$REPO_ROOT/.spack-env/view/bin/python3" ]; then
        PYTHON="$REPO_ROOT/.spack-env/view/bin/python3"
    else
        PYTHON=python3
    fi
fi
LIB_PATH="$WORK_DIR/lib${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
export FI_TCP_IFACE="${FI_TCP_IFACE:-lo}"

say() { echo "[replay_completeness_test $(date +%H:%M:%S)] $*"; }
ok() { say "PASS: $*"; PASS=$((PASS + 1)); RUN_PASS=$((RUN_PASS + 1)); }
bad() { say "FAIL: $*"; FAIL=$((FAIL + 1)); RUN_FAIL=$((RUN_FAIL + 1)); }

json_ok() {
    printf '%s\n' "$1" | "$PYTHON" -c 'import json,sys; print(1 if json.load(sys.stdin).get("ok") else 0)'
}

kill_our_daemons() {
    local bin
    for bin in chrono-visor chrono-keeper chrono-grapher chrono-player; do
        pkill -9 -f "$WORK_DIR/bin/$bin --config" 2> /dev/null || true
    done
}

any_daemons() {
    pgrep -af "chrono-(visor|keeper|grapher|player) --config" || true
}

stop_tail() {
    if [ -z "${TAIL_PID}" ]; then
        return 0
    fi
    if [ -n "${TAIL_STOP}" ]; then
        touch "$TAIL_STOP" 2> /dev/null || true
    fi
    local i
    for i in 1 2 3 4 5 6 7 8 9 10; do
        kill -0 "$TAIL_PID" 2> /dev/null || break
        sleep 0.2
    done
    if kill -0 "$TAIL_PID" 2> /dev/null; then
        kill -9 "$TAIL_PID" 2> /dev/null || true
    fi
    wait "$TAIL_PID" 2> /dev/null || true
    TAIL_PID=""
}

stop_session() {
    if [ "$SESSION_FD" -eq 1 ]; then
        if [ -n "$SESSION_PID" ] && kill -0 "$SESSION_PID" 2> /dev/null; then
            printf '%s\n' '{"op":"quit"}' >&7 2> /dev/null || true
        fi
        exec 7>&-
        SESSION_FD=0
    fi
    if [ -n "$SESSION_PID" ]; then
        local i
        for i in 1 2 3 4 5 6 7 8 9 10; do
            kill -0 "$SESSION_PID" 2> /dev/null || break
            sleep 0.2
        done
        if kill -0 "$SESSION_PID" 2> /dev/null; then
            kill -9 "$SESSION_PID" 2> /dev/null || true
        fi
        wait "$SESSION_PID" 2> /dev/null || true
        SESSION_PID=""
    fi
}

restore_template() {
    rm -f "${CONF_TEMPLATE}.replay_completeness_patched"
    if [ -n "${CONF_BACKUP:-}" ] && [ -f "$CONF_BACKUP" ]; then
        command cp -f "$CONF_BACKUP" "$CONF_TEMPLATE"
        rm -f "$CONF_BACKUP"
    fi
}

# deploy_stack puts keeper n's WAL in WORK_DIR/wal/keeper-<n>. Leaving it
# there makes the next script that runs deploy_local.sh --clean on this
# install (visor_reboot_test.sh, visor_restart_test.sh) refuse to start. The
# script refuses to start when WORK_DIR/wal already holds a WAL, so the WALs
# removed here are its own. A kept run directory first gets each WAL's small
# files and a listing of its segments, not the 64 MiB segments themselves
# (<n>.wal, and <n>.wal.partial for a spare being prepared).
remove_wal() {
    local keeper dir kept f
    # Nothing to remove when the script stopped before its first deploy.
    [ "$WAL_MADE" -eq 1 ] || return 0
    for keeper in 1 2; do
        dir="$WORK_DIR/wal/keeper-$keeper"
        [ -d "$dir" ] || continue
        if [ -n "$RUN_DIR" ] && [ -d "$RUN_DIR" ] \
            && { [ "$FAIL" -ne 0 ] || [ "$KEEP_RUN_DIR" = 1 ]; }; then
            kept="$RUN_DIR/wal/keeper-$keeper"
            mkdir -p -- "$kept"
            for f in "$dir"/*; do
                [ -f "$f" ] || continue
                case "$f" in *.wal | *.wal.partial) continue ;; esac
                command cp -f -- "$f" "$kept/"
            done
            ls -l -- "$dir" > "$kept/segments.txt" 2>&1
        fi
        rm -rf -- "$dir"
    done
    rmdir -- "$WORK_DIR/wal" 2> /dev/null || true
}

cleanup() {
    # A second Ctrl-C while deploy_local.sh -s is running would re-enter
    # on_signal, see CLEANED, and exit before kill_our_daemons and
    # restore_template. Ignore INT and TERM for the rest of this call so the
    # steps below always finish. A later EXIT trap then returns here.
    trap '' INT TERM PIPE
    [ "$CLEANED" -eq 1 ] && return 0
    CLEANED=1
    stop_tail
    stop_session
    if [ -x "${DEPLOY:-}" ]; then
        "$DEPLOY" -s -w "$WORK_DIR" > /dev/null 2>&1 || true
    fi
    kill_our_daemons
    restore_template
    remove_wal
    if [ -n "$RUN_DIR" ] && [ -d "$RUN_DIR" ]; then
        if [ "$FAIL" -eq 0 ] && [ "$KEEP_RUN_DIR" != 1 ]; then
            rm -rf -- "$RUN_DIR"
        else
            say "files kept in $RUN_DIR"
        fi
    fi
}

on_signal() {
    trap '' INT TERM PIPE
    cleanup
    exit "$1"
}

write_client_conf() {
    jq --arg proto "$PROTO" --arg log "$3" --argjson port "$2" \
        '(.. | objects | select(has("protocol_conf")) | .protocol_conf) |= $proto |
         .chrono_client.ClientQueryService.rpc.service_base_port = $port |
         .chrono_client.Monitoring.monitor.file = $log |
         .chrono_client.Monitoring.monitor.filesize = 104857600' \
        "$CLIENT_TEMPLATE" > "$1"
}

patch_protocol() {
    jq --arg proto "$PROTO" \
        '(.. | objects | select(has("protocol_conf")) | .protocol_conf) |= $proto |
         (.. | objects | select(has("extraction_protocol")) | .extraction_protocol) |= $proto' \
        "$CONF_BACKUP" > "$CONF_TEMPLATE.replay_completeness_patched" &&
        mv -f "$CONF_TEMPLATE.replay_completeness_patched" "$CONF_TEMPLATE"
}

deploy_stack() {
    local label=$1
    shift
    WAL_MADE=1
    env -u LIVE_TAIL "$DEPLOY" -d -w "$WORK_DIR" -k 2 -r 1 --wal "$@" \
        > "$OUT/deploy_${label}.log" 2>&1
}

stop_stack() {
    "$DEPLOY" -s -w "$WORK_DIR" > "$OUT/stop.log" 2>&1 || true
    kill_our_daemons
    sleep 2
}

# Prints true or false, or "missing" when the file or the field is absent.
live_tail_of() {
    jq -r '.chrono_keeper.DataStoreInternals.live_tail_read' "$1" 2> /dev/null || echo missing
}

read_timing() {
    local first="$CONF_DIR/chrono-keeper-conf-1.json"
    local second="$CONF_DIR/chrono-keeper-conf-2.json"
    CHUNK_SECS=$(jq -r '.chrono_keeper.DataStoreInternals.story_chunk_duration_secs' "$first")
    LATE_SECS=$(jq -r '.chrono_keeper.DataStoreInternals.ingest_late_bound_secs' "$first")
    INGEST_MODE=$(jq -r '.chrono_keeper.DataStoreInternals.ingest_window_mode' "$first")
    local chunk2 late2 mode2
    chunk2=$(jq -r '.chrono_keeper.DataStoreInternals.story_chunk_duration_secs' "$second")
    late2=$(jq -r '.chrono_keeper.DataStoreInternals.ingest_late_bound_secs' "$second")
    mode2=$(jq -r '.chrono_keeper.DataStoreInternals.ingest_window_mode' "$second")
    [ "$CHUNK_SECS" = "$chunk2" ] && [ "$LATE_SECS" = "$late2" ] && [ "$INGEST_MODE" = "$mode2" ]
}

timing_ok() {
    [[ "$CHUNK_SECS" =~ ^[1-9][0-9]*$ && "$LATE_SECS" =~ ^[1-9][0-9]*$ ]] || return 1
    [ "$INGEST_MODE" = "reject" ] || return 1
    [ "$LATE_SECS" -gt "$AT_ONCE_SECS" ]
}

start_session() {
    stop_session
    SESSION_N=$((SESSION_N + 1))
    local conf="$OUT/session-${SESSION_N}.json"
    local fifo="$OUT/session-${SESSION_N}.cmd"
    SESSION_OUT="$OUT/session-${SESSION_N}.out"
    write_client_conf "$conf" "$1" "$OUT/session-${SESSION_N}.client.log" || return 1
    rm -f "$fifo"
    mkfifo "$fifo"
    PYTHONUNBUFFERED=1 PYTHONPATH="$WORK_DIR/lib" LD_LIBRARY_PATH="$LIB_PATH" \
        "$PYTHON" -u "$PROBE" session --config "$conf" \
        < "$fifo" > "$SESSION_OUT" 2> "$OUT/session-${SESSION_N}.err" &
    SESSION_PID=$!
    exec 7> "$fifo"
    SESSION_FD=1
    SESSION_LINES=0
}

session_cmd() {
    local timeout_secs=$2
    printf '%s\n' "$1" >&7 || return 1
    SESSION_LINES=$((SESSION_LINES + 1))
    local deadline=$((SECONDS + timeout_secs)) count
    while :; do
        count=$(wc -l < "$SESSION_OUT" 2> /dev/null || echo 0)
        count=${count// /}
        if [ "${count:-0}" -ge "$SESSION_LINES" ]; then
            REPLY=$(sed -n "${SESSION_LINES}p" "$SESSION_OUT")
            return 0
        fi
        kill -0 "$SESSION_PID" 2> /dev/null || return 1
        [ "$SECONDS" -ge "$deadline" ] && return 1
        sleep 0.05
    done
}

open_writer() {
    local deadline=$((SECONDS + 30))
    while [ "$SECONDS" -lt "$deadline" ]; do
        start_session "$SESSION_PORT" || return 1
        if session_cmd '{"op":"connect","tag":"connect"}' 20 && [ "$(json_ok "$REPLY")" = 1 ]; then
            return 0
        fi
        say "$PROTO: connect failed (${REPLY:-no reply}); retrying"
        stop_session
        sleep 1
    done
    return 1
}

prepare_story() {
    local tag=$1 story=$2
    session_cmd "$(printf '{"op":"create","tag":"%s","chronicle":"%s"}' "$tag" "$CHRONICLE")" 20 || return 1
    [ "$(json_ok "$REPLY")" = 1 ] || return 1
    session_cmd "$(printf '{"op":"acquire","tag":"%s","chronicle":"%s","story":"%s"}' "$tag" "$CHRONICLE" "$story")" 20 || return 1
    [ "$(json_ok "$REPLY")" = 1 ]
}

do_write() {
    local tag=$1 record=$2 dest=$3
    session_cmd "$(printf '{"op":"write","tag":"%s","record":"%s"}' "$tag" "$record")" 40 || return 1
    printf '%s\n' "$REPLY" > "$dest"
    [ "$(json_ok "$REPLY")" = 1 ]
}

do_replay() {
    local tag=$1 story=$2
    session_cmd "$(printf '{"op":"replay","tag":"%s","chronicle":"%s","story":"%s"}' "$tag" "$CHRONICLE" "$story")" 60
}

release_story() {
    session_cmd "$(printf '{"op":"release","tag":"release","chronicle":"%s","story":"%s"}' "$CHRONICLE" "$1")" 20 || true
}

replay_contains() {
    "$PYTHON" -c 'import json,sys
doc=json.loads(open(sys.argv[1]).read())
record=sys.argv[2]
print(1 if any(e.get("record")==record for e in doc.get("events",[])) else 0)' "$1" "$2"
}

tail_contains() {
    "$PYTHON" -c 'import json,sys
record=sys.argv[2]
seen=0
for line in open(sys.argv[1]):
    line=line.strip()
    if not line:
        continue
    try:
        doc=json.loads(line)
    except json.JSONDecodeError:
        continue
    if doc.get("step")!="tail":
        continue
    if any(e.get("record")==record for e in doc.get("events",[])):
        seen=1
print(seen)' "$1" "$2"
}

# One line: "<0|1> <message>". Files are the write JSON, the replay JSONL and
# the tail JSONL ("-" when that check has no tail).
run_judge() {
    local line
    if ! line=$(PYTHONPATH= "$PYTHON" - "$@" << 'PY'
import json
import sys

NS = 1000000000
mode = sys.argv[1]
write_path, replay_path, tail_path = sys.argv[2:5]
chunk = int(sys.argv[5])
late = int(sys.argv[6])
at_once = int(sys.argv[7])
seal_lag = int(sys.argv[8])


def load_lines(path):
    rows = []
    if path == "-":
        return rows
    for line in open(path):
        line = line.strip()
        if not line:
            continue
        try:
            rows.append(json.loads(line))
        except json.JSONDecodeError:
            continue
    return rows


def finish(good, message):
    print(("%d %s" % (1 if good else 0, message)).replace("\n", " "))
    raise SystemExit(0)


def has_event(doc, record, event_time):
    for event in doc.get("events", []):
        if event.get("record") == record and event.get("time") == event_time:
            return True
    return False


def seal_bounds(event_time):
    chunk_ns = chunk * NS
    end = event_time - (event_time % chunk_ns) + chunk_ns
    earliest = end + late * NS
    return end, earliest


write = json.loads(open(write_path).read())
replays = load_lines(replay_path)
if not write.get("ok"):
    finish(False, "durable write status %s" % write.get("status_name", write.get("error", "?")))
record = write["record"]
event_time = int(write["event_time"])
write_wall = int(write["wall_ns"])
_end, earliest = seal_bounds(event_time)
latest = earliest + seal_lag * NS
at_once_wall = write_wall + at_once * NS
window = "template chunk %ds + late bound %ds, collection lag %ds" % (chunk, late, seal_lag)

if mode == "immediate":
    hits = [row for row in replays if has_event(row, record, event_time)]
    if not hits:
        finish(False, "event absent in %d replay(s) within %ds; earliest seal is %.2fs after the event (%s)"
               % (len(replays), at_once, (earliest - event_time) / NS, window))
    hit = hits[0]
    if hit.get("status") != 0:
        finish(False, "replay status %s" % hit.get("status_name"))
    if int(hit["wall_ns"]) > at_once_wall:
        finish(False, "replay saw the event %.2fs after the ack, past the %ds collection window"
               % ((int(hit["wall_ns"]) - write_wall) / NS, at_once))
    if int(hit["wall_ns"]) >= earliest:
        finish(False, "replay saw the event only at or after the seal bound")
    finish(True, "present %.0fms after the ack, %.2fs before the earliest seal (%s)"
           % ((int(hit["wall_ns"]) - write_wall) / 1e6, (earliest - int(hit["wall_ns"])) / NS, window))

if mode == "sealed":
    if not replays:
        finish(False, "no replay")
    pre = [row for row in replays if int(row["wall_ns"]) < earliest]
    if not pre:
        finish(False, "no replay returned before the seal bound, so it does not show the event was withheld")
    for row in pre:
        if row.get("status") != 0:
            finish(False, "pre-seal replay status %s does not show the event was withheld"
                   % row.get("status_name", row.get("status")))
        if has_event(row, record, event_time):
            finish(False, "a replay returned the event %.2fs before the chunk could seal"
                   % ((earliest - int(row["wall_ns"])) / NS))
    hits = [row for row in replays if has_event(row, record, event_time)]
    if not hits:
        finish(False, "still absent %.2fs after the event; seal window was %.2fs..%.2fs (%s)"
               % ((int(replays[-1]["wall_ns"]) - event_time) / NS,
                  (earliest - event_time) / NS, (latest - event_time) / NS, window))
    hit = hits[0]
    if hit.get("status") != 0:
        finish(False, "sealed replay status %s" % hit.get("status_name"))
    if int(hit["wall_ns"]) > latest:
        finish(False, "first present %.2fs after the event, past the seal window %.2fs..%.2fs (%s)"
               % ((int(hit["wall_ns"]) - event_time) / NS,
                  (earliest - event_time) / NS, (latest - event_time) / NS, window))
    finish(True, "withheld until %.2fs after the event; seal window %.2fs..%.2fs (%s)"
           % ((int(hit["wall_ns"]) - event_time) / NS,
              (earliest - event_time) / NS, (latest - event_time) / NS, window))

if mode != "tail":
    finish(False, "unknown judge %s" % mode)

tails = [row for row in load_lines(tail_path) if row.get("step") == "tail"]
for row in tails:
    if row.get("status") != 0 or row.get("info_status") != 0:
        finish(False, "tail status %s info %s" % (row.get("status_name", row.get("status")), row.get("info_status")))
before = [row for row in tails if int(row["wall_ns"]) < write_wall]
if not before:
    finish(False, "no TailStory call returned before the write (%d tail call(s))" % len(tails))
hits = [row for row in replays if has_event(row, record, event_time) and int(row["wall_ns"]) <= at_once_wall]
if not hits:
    finish(False, "replay did not return the event within %ds (%d replay(s))" % (at_once, len(replays)))
hit = hits[0]
if hit.get("status") != 0:
    finish(False, "replay status %s" % hit.get("status_name"))
if int(hit["wall_ns"]) >= earliest:
    finish(False, "replay saw the event only at or after the seal bound")
complete = int(hit["complete_through"])
if complete >= event_time:
    finish(False, "complete_through %d is not below the event %d" % (complete, event_time))
# started_ns is when the call began. A call that started before the write and
# returned just after it did not withhold the event after the write.
after = [row for row in tails if int(row["started_ns"]) >= write_wall]
withheld = [row for row in after if not has_event(row, record, event_time)]
if not withheld:
    finish(False, "no TailStory reply started after the write withheld the event (%d reply(ies) started after the write)" % len(after))
tail_hits = [row for row in tails if has_event(row, record, event_time)]
if not tail_hits:
    finish(False, "tail never returned the event; %d reply(ies) started after the write withheld it (%s)"
           % (len(withheld), window))
for row in tail_hits:
    if int(row["wall_ns"]) < earliest:
        finish(False, "tail returned the event %.2fs before the seal bound" % ((earliest - int(row["wall_ns"])) / NS))
tail_hit = tail_hits[0]
if int(tail_hit["frontier"]) <= event_time:
    finish(False, "tail returned the event at frontier %d, which does not pass %d" % (int(tail_hit["frontier"]), event_time))
for row in tails:
    if has_event(row, record, event_time) and int(row["frontier"]) <= event_time:
        finish(False, "a tail reply contained the event at frontier %d" % int(row["frontier"]))
if int(hit["wall_ns"]) >= int(tail_hit["wall_ns"]):
    finish(False, "the tail returned the event before the replay did")
finish(True,
       "replay returned it %.0fms after the ack with complete_through %d below the event; "
       "tail withheld it on %d reply(ies) after the write and returned it at frontier %d (%s)"
       % ((int(hit["wall_ns"]) - write_wall) / 1e6, event_time - complete, len(withheld),
          int(tail_hit["frontier"]), window))
PY
    ); then
        VERDICT=0
        MESSAGE="judge failed"
        return 0
    fi
    VERDICT=${line%% *}
    MESSAGE=${line#* }
}

poll_until_seen_or() {
    local tag=$1 story=$2 record=$3 dest=$4 deadline_ns=$5
    : > "$dest"
    local now
    while :; do
        do_replay "$tag" "$story" || return 1
        printf '%s\n' "$REPLY" >> "$dest"
        printf '%s\n' "$REPLY" > "$OUT/last-replay.json"
        if [ "$(replay_contains "$OUT/last-replay.json" "$record")" = 1 ]; then
            return 0
        fi
        now=$("$PYTHON" -c 'import time; print(time.time_ns())')
        [ "$now" -ge "$deadline_ns" ] && return 0
        sleep 0.2
    done
}

start_tail() {
    local story=$1
    local conf="$OUT/tail.json"
    TAIL_STOP="$OUT/tail.stop"
    rm -f "$TAIL_STOP" "$OUT/tail.out"
    write_client_conf "$conf" "$TAIL_PORT" "$OUT/tail.client.log" || return 1
    local max_seconds=$((CHUNK_SECS + LATE_SECS + SEAL_LAG_SECS + TAIL_SLACK_SECS + 60))
    PYTHONUNBUFFERED=1 PYTHONPATH="$WORK_DIR/lib" LD_LIBRARY_PATH="$LIB_PATH" \
        "$PYTHON" -u "$PROBE" tail-follow --config "$conf" --chronicle "$CHRONICLE" --story "$story" \
        --stop-file "$TAIL_STOP" --max-seconds "$max_seconds" \
        > "$OUT/tail.out" 2> "$OUT/tail.err" &
    TAIL_PID=$!
}

wait_tail_ready() {
    local deadline=$((SECONDS + 20))
    while [ "$SECONDS" -lt "$deadline" ]; do
        if [ -s "$OUT/tail.out" ]; then
            local state
            state=$("$PYTHON" -c 'import json,sys
state=0
for line in open(sys.argv[1]):
    line=line.strip()
    if not line:
        continue
    try:
        doc=json.loads(line)
    except json.JSONDecodeError:
        continue
    if doc.get("step")=="tail_ready":
        state=1 if doc.get("ok") else 2
print(state)' "$OUT/tail.out")
            [ "$state" = 1 ] && return 0
            [ "$state" = 2 ] && return 1
        fi
        if [ -n "$TAIL_PID" ] && ! kill -0 "$TAIL_PID" 2> /dev/null; then
            return 1
        fi
        sleep 0.1
    done
    return 1
}

wait_tail_event() {
    local record=$1 deadline_ns=$2
    local now
    while :; do
        if [ -s "$OUT/tail.out" ] && [ "$(tail_contains "$OUT/tail.out" "$record")" = 1 ]; then
            return 0
        fi
        now=$("$PYTHON" -c 'import time; print(time.time_ns())')
        [ "$now" -ge "$deadline_ns" ] && return 0
        if [ -n "$TAIL_PID" ] && ! kill -0 "$TAIL_PID" 2> /dev/null; then
            return 0
        fi
        sleep 0.2
    done
}

ns_of() {
    "$PYTHON" -c 'import json,sys; print(json.loads(open(sys.argv[1]).read())[sys.argv[2]])' "$1" "$2"
}

check_immediate() {
    local slug=$1 record="c1-${1}-${RANDOM}"
    local write="$OUT/c1-write.json" replays="$OUT/c1-replays.jsonl"
    if ! prepare_story c1 "$STORY_IMMEDIATE"; then
        bad "$PROTO: check 1 (immediate replay): acquire failed (${REPLY:-no reply})"
        return
    fi
    if ! do_write c1 "$record" "$write"; then
        bad "$PROTO: check 1 (immediate replay): durable write failed (${REPLY:-no reply})"
        release_story "$STORY_IMMEDIATE"
        return
    fi
    local deadline_ns=$(($(ns_of "$write" wall_ns) + AT_ONCE_SECS * 1000000000))
    if ! poll_until_seen_or c1 "$STORY_IMMEDIATE" "$record" "$replays" "$deadline_ns"; then
        bad "$PROTO: check 1 (immediate replay): replay command failed"
        release_story "$STORY_IMMEDIATE"
        return
    fi
    run_judge immediate "$write" "$replays" - "$CHUNK_SECS" "$LATE_SECS" "$AT_ONCE_SECS" "$SEAL_LAG_SECS"
    if [ "$VERDICT" = 1 ]; then
        ok "$PROTO: check 1 (immediate replay): $MESSAGE"
    else
        bad "$PROTO: check 1 (immediate replay): $MESSAGE"
    fi
    release_story "$STORY_IMMEDIATE"
}

check_sealed() {
    local slug=$1 record="c2-${1}-${RANDOM}"
    local write="$OUT/c2-write.json" replays="$OUT/c2-replays.jsonl"
    if ! prepare_story c2 "$STORY_SEALED"; then
        bad "$PROTO: check 2 (knob off until seal): acquire failed (${REPLY:-no reply})"
        return
    fi
    if ! do_write c2 "$record" "$write"; then
        bad "$PROTO: check 2 (knob off until seal): durable write failed (${REPLY:-no reply})"
        release_story "$STORY_SEALED"
        return
    fi
    : > "$replays"
    if ! do_replay c2 "$STORY_SEALED"; then
        bad "$PROTO: check 2 (knob off until seal): first replay failed"
        release_story "$STORY_SEALED"
        return
    fi
    printf '%s\n' "$REPLY" >> "$replays"
    local event_time earliest latest now
    event_time=$(ns_of "$write" event_time)
    earliest=$("$PYTHON" -c 'import sys
event=int(sys.argv[1]); chunk=int(sys.argv[2]); late=int(sys.argv[3]); ns=1000000000
chunk_ns=chunk*ns
end=event-(event%chunk_ns)+chunk_ns
print(end+late*ns)' "$event_time" "$CHUNK_SECS" "$LATE_SECS")
    latest=$((earliest + SEAL_LAG_SECS * 1000000000))
    while :; do
        printf '%s\n' "$REPLY" > "$OUT/last-replay.json"
        if [ "$(replay_contains "$OUT/last-replay.json" "$record")" = 1 ]; then
            break
        fi
        now=$("$PYTHON" -c 'import time; print(time.time_ns())')
        [ "$now" -ge "$latest" ] && break
        sleep 0.25
        if ! do_replay c2 "$STORY_SEALED"; then
            bad "$PROTO: check 2 (knob off until seal): replay command failed"
            release_story "$STORY_SEALED"
            return
        fi
        printf '%s\n' "$REPLY" >> "$replays"
    done
    run_judge sealed "$write" "$replays" - "$CHUNK_SECS" "$LATE_SECS" "$AT_ONCE_SECS" "$SEAL_LAG_SECS"
    if [ "$VERDICT" = 1 ]; then
        ok "$PROTO: check 2 (knob off until seal): $MESSAGE"
    else
        bad "$PROTO: check 2 (knob off until seal): $MESSAGE"
    fi
    release_story "$STORY_SEALED"
}

check_tail() {
    local slug=$1 record="c3-${1}-${RANDOM}"
    local write="$OUT/c3-write.json" replays="$OUT/c3-replays.jsonl"
    if ! prepare_story c3 "$STORY_TAIL"; then
        bad "$PROTO: check 3 (replay above complete_through, tail waits): acquire failed (${REPLY:-no reply})"
        return
    fi
    if ! start_tail "$STORY_TAIL" || ! wait_tail_ready; then
        bad "$PROTO: check 3 (replay above complete_through, tail waits): tail reader did not start ($(tail -n 1 "$OUT/tail.out" 2> /dev/null))"
        stop_tail
        release_story "$STORY_TAIL"
        return
    fi
    if ! do_write c3 "$record" "$write"; then
        bad "$PROTO: check 3 (replay above complete_through, tail waits): durable write failed (${REPLY:-no reply})"
        stop_tail
        release_story "$STORY_TAIL"
        return
    fi
    local event_time deadline_ns latest
    event_time=$(ns_of "$write" event_time)
    deadline_ns=$(($(ns_of "$write" wall_ns) + AT_ONCE_SECS * 1000000000))
    if ! poll_until_seen_or c3 "$STORY_TAIL" "$record" "$replays" "$deadline_ns"; then
        bad "$PROTO: check 3 (replay above complete_through, tail waits): replay command failed"
        stop_tail
        release_story "$STORY_TAIL"
        return
    fi
    # Same seal bound as check 2, plus TAIL_SLACK_SECS. The frontier can trail
    # the extract, and a 250 ms poll must not stop at the replay's 4 s ceiling.
    latest=$("$PYTHON" -c 'import sys
event=int(sys.argv[1]); chunk=int(sys.argv[2]); late=int(sys.argv[3])
lag=int(sys.argv[4]); slack=int(sys.argv[5]); ns=1000000000
chunk_ns=chunk*ns
end=event-(event%chunk_ns)+chunk_ns
print(end+late*ns+lag*ns+slack*ns)' "$event_time" "$CHUNK_SECS" "$LATE_SECS" "$SEAL_LAG_SECS" "$TAIL_SLACK_SECS")
    wait_tail_event "$record" "$latest"
    stop_tail
    run_judge tail "$write" "$replays" "$OUT/tail.out" "$CHUNK_SECS" "$LATE_SECS" "$AT_ONCE_SECS" "$SEAL_LAG_SECS"
    if [ "$VERDICT" = 1 ]; then
        ok "$PROTO: check 3 (replay above complete_through, tail waits): $MESSAGE"
    else
        bad "$PROTO: check 3 (replay above complete_through, tail waits): $MESSAGE"
    fi
    release_story "$STORY_TAIL"
}

run_protocol() {
    PROTO=$1
    RUN_PASS=0
    RUN_FAIL=0
    local safe=${PROTO//[^A-Za-z0-9_.-]/_}
    OUT="$RUN_DIR/$safe"
    mkdir -p "$OUT"
    # One story per run and protocol. A fixed name plus FromStart(max_events=64)
    # returns only the first 64 archived events after 32 runs on one WORK_DIR.
    STORY_IMMEDIATE="Immediate-${RUN_TAG}-${safe}"
    STORY_SEALED="Sealed-${RUN_TAG}-${safe}"
    STORY_TAIL="OpenTail-${RUN_TAG}-${safe}"
    local proto_start=$SECONDS
    say "=== protocol $PROTO ==="
    if ! patch_protocol; then
        bad "$PROTO: check 1 (immediate replay): could not patch the protocol"
        bad "$PROTO: check 2 (knob off until seal): could not patch the protocol"
        bad "$PROTO: check 3 (replay above complete_through, tail waits): could not patch the protocol"
        return
    fi
    local running
    running=$(any_daemons)
    if [ -n "$running" ]; then
        bad "$PROTO: check 1 (immediate replay): daemons already running"
        bad "$PROTO: check 2 (knob off until seal): daemons already running"
        bad "$PROTO: check 3 (replay above complete_through, tail waits): daemons already running"
        printf '%s\n' "$running" | sed 's/^/    /'
        return
    fi

    say "$PROTO: deploying 2 keepers with --wal --live-tail"
    if ! deploy_stack live --live-tail; then
        bad "$PROTO: check 1 (immediate replay): deploy failed"
        bad "$PROTO: check 3 (replay above complete_through, tail waits): deploy failed"
    elif ! read_timing || ! timing_ok; then
        bad "$PROTO: check 1 (immediate replay): keeper timing is not usable (chunk=${CHUNK_SECS:-?} late=${LATE_SECS:-?} mode=${INGEST_MODE:-?})"
        bad "$PROTO: check 3 (replay above complete_through, tail waits): keeper timing is not usable (chunk=${CHUNK_SECS:-?} late=${LATE_SECS:-?} mode=${INGEST_MODE:-?})"
    elif [ "$(live_tail_of "$CONF_DIR/chrono-keeper-conf-1.json")" != true ] ||
        [ "$(live_tail_of "$CONF_DIR/chrono-keeper-conf-2.json")" != true ] ||
        [ "$(live_tail_of "$CONF_TEMPLATE")" != false ]; then
        bad "$PROTO: check 1 (immediate replay): live_tail_read is $(live_tail_of "$CONF_DIR/chrono-keeper-conf-1.json")/$(live_tail_of "$CONF_DIR/chrono-keeper-conf-2.json") on the keepers and $(live_tail_of "$CONF_TEMPLATE") in the template"
        bad "$PROTO: check 3 (replay above complete_through, tail waits): live_tail_read was not set on the generated keeper configs only"
    elif ! open_writer; then
        bad "$PROTO: check 1 (immediate replay): client did not connect"
        bad "$PROTO: check 3 (replay above complete_through, tail waits): client did not connect"
    else
        say "$PROTO: chunk ${CHUNK_SECS}s, late bound ${LATE_SECS}s, mode ${INGEST_MODE}; at-once window ${AT_ONCE_SECS}s"
        check_immediate "$1"
        check_tail "$1"
    fi
    stop_session
    stop_tail
    stop_stack

    say "$PROTO: deploying 2 keepers with --wal and live_tail_read left off"
    running=$(any_daemons)
    if [ -n "$running" ]; then
        bad "$PROTO: check 2 (knob off until seal): daemons still running after the live-tail deploy"
    elif ! deploy_stack sealed; then
        bad "$PROTO: check 2 (knob off until seal): deploy failed"
    elif ! read_timing || ! timing_ok; then
        bad "$PROTO: check 2 (knob off until seal): keeper timing is not usable (chunk=${CHUNK_SECS:-?} late=${LATE_SECS:-?} mode=${INGEST_MODE:-?})"
    elif [ "$(live_tail_of "$CONF_DIR/chrono-keeper-conf-1.json")" != false ] ||
        [ "$(live_tail_of "$CONF_DIR/chrono-keeper-conf-2.json")" != false ] ||
        [ "$(live_tail_of "$CONF_TEMPLATE")" != false ]; then
        bad "$PROTO: check 2 (knob off until seal): live_tail_read is $(live_tail_of "$CONF_DIR/chrono-keeper-conf-1.json")/$(live_tail_of "$CONF_DIR/chrono-keeper-conf-2.json") on the keepers"
    elif ! open_writer; then
        bad "$PROTO: check 2 (knob off until seal): client did not connect"
    else
        check_sealed "$1"
    fi
    stop_session
    stop_stack
    say "$PROTO: ${RUN_PASS}/$((RUN_PASS + RUN_FAIL)) passed in $((SECONDS - proto_start))s"
}

# -------------------------------------------------------------------- main ----
command -v jq > /dev/null || { say "jq not found"; exit 2; }
[ -f "$PROBE" ] || { say "probe not found at $PROBE"; exit 2; }
[ -x "$DEPLOY" ] || { say "deploy script not found at $DEPLOY"; exit 2; }
[ -f "$CONF_TEMPLATE" ] && [ -f "$CLIENT_TEMPLATE" ] || { say "install conf templates missing under $CONF_DIR"; exit 2; }
RUN_DIR=$(mktemp -d "${TMPDIR:-/tmp}/replay_completeness_test.XXXXXX") || { say "cannot create a run directory"; exit 2; }
RUN_TAG=${RUN_DIR##*/}
RUN_TAG=${RUN_TAG#replay_completeness_test.}
if ! PYTHONPATH="$WORK_DIR/lib" LD_LIBRARY_PATH="$LIB_PATH" "$PYTHON" -c 'import py_chronolog_client' 2> "$RUN_DIR/import.err"; then
    say "cannot import py_chronolog_client from $WORK_DIR/lib with $PYTHON"
    say "import error ($RUN_DIR/import.err):"
    cat "$RUN_DIR/import.err" >&2 || true
    rm -rf -- "$RUN_DIR"
    RUN_DIR=""
    exit 2
fi

TEMPLATE_PROTO=$(jq -r '.chrono_keeper.KeeperRecordingService.rpc.protocol_conf' "$CONF_TEMPLATE")
if [ -z "${PROTOCOLS:-}" ]; then
    PROTOCOLS="$TEMPLATE_PROTO"
    if [ "$TEMPLATE_PROTO" = "ofi+tcp" ]; then
        PROTOCOLS="$PROTOCOLS ofi+sockets"
    else
        PROTOCOLS="$PROTOCOLS ofi+tcp"
    fi
fi

if [ -n "$(ls -A "$WORK_DIR/wal" 2> /dev/null)" ]; then
    say "$WORK_DIR/wal already holds a keeper WAL; clean it (deploy_local.sh -c) before running this test"
    rm -rf -- "$RUN_DIR"
    RUN_DIR=""
    exit 2
fi

running=$(any_daemons)
if [ -n "$running" ]; then
    say "ChronoLog daemons are running; refusing to deploy"
    printf '%s\n' "$running" | sed 's/^/    /'
    rm -rf -- "$RUN_DIR"
    RUN_DIR=""
    exit 2
fi

command cp -f "$CONF_TEMPLATE" "$CONF_BACKUP" || {
    say "could not back up $CONF_TEMPLATE"
    rm -rf -- "$RUN_DIR"
    RUN_DIR=""
    exit 2
}
trap cleanup EXIT
trap 'on_signal 130' INT
trap 'on_signal 143' TERM

total_start=$SECONDS
for proto in $PROTOCOLS; do
    run_protocol "$proto"
done

say "${PASS}/$((PASS + FAIL)) passed (${FAIL} failed) in $((SECONDS - total_start))s"
[ "$FAIL" -eq 0 ]
