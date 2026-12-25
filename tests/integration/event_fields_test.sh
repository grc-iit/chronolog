#!/bin/bash
# Integration test for event fields (kind, actor, attributes, links) against
# real daemons: written by the Python client to two keepers, they come back
# equal from keeper memory, from the archive, after a keeper crash and after a
# restart of every service. An archive and a WAL written by 3.10.0 are read too.
#
# Every read compares each event by its full identity (time, client id,
# index), its record and its four fields with what was written and what
# append_event returned: none missing, none twice, none that was not written.
#
# Deployment: 1 visor, 1 grapher, 1 player and 2 keepers in one recording
# group, WAL and live_tail_read on, in a private deploy directory under
# RUN_PARENT (default the install's parent directory). The install tree is
# only read; bin and lib link to it, and conf holds a patched copy of its
# templates. The scenario runs on both transports, one after the other (the
# template's protocol first; PROTOCOLS="..." overrides the list).
#
# Old data: OLD_WORK_DIR names a directory with data written by 3.10.0: a story
# with 200 accepted events that are only in the archive and 50 durable events
# that are only in the WALs of two keepers killed with SIGKILL. When the
# directory does not exist, the script makes it with the install OLD_INSTALL
# and keeps it. Each run works on a copy. Without OLD_WORK_DIR, check 1 is
# skipped.
#
# Checks, per protocol:
#   1. This build starts on a copy of the old catalog, archive and WAL. A
#      replay returns the 250 events, each once, with empty fields, and takes at
#      most the 50 of the WAL from keepers.
#   2. Two writers send 300 events with fields and 300 without, half of them
#      durable. Both keepers get both kinds (seen in their WALs). A replay
#      returns them equal from three places in turn:
#      - open chunks: the reply came before the first chunk could seal, and
#        complete_through is not past the first event;
#      - sealed keeper memory: complete_through is past the last event;
#      - the archive: the manifest records them all, and the player's log says
#        that this replay took no event from a keeper.
#      For the first two, the player's log says that all 600 came from keepers
#      and the manifest records none. No replay in between may lack an event
#      below its complete_through.
#   3. Keeper 2 is killed with SIGKILL right after the last acknowledged
#      durable write, and is gone before the first chunk can seal. A replay is
#      then partial and lacks exactly the events in keeper 2's WAL. After the
#      restart, a replay returns every event once with its fields.
#   4. playback(n) returns the fields of open events, for all of them and for
#      the last 100. TailStory returns them in pages of 128 from two places,
#      seen in the line that the player logs for each call:
#      - keeper memory: each page came from keepers, and the manifest records
#        none;
#      - the archive: no call got an event from a keeper, and the manifest
#        records them all.
#   5. New events are written, and every service is stopped at once and started
#      again, now with live_tail_read off. The events of checks 1 to 3 and the
#      new ones are all in the archive and come back equal.
#
# Locking and process hygiene: this script does NOT take
# /tmp/chronolog-daemons.lock itself; callers hold it. It refuses to start
# while any ChronoLog daemon runs. On every exit path it stops the daemons whose
# conf is under its own run directory, and no others.
#
# WORK_DIR must be a Debug install: the player logs where its events came from
# with LOG_DEBUG, which other build types leave out. Without these lines the
# checks fail.
#
# Usage: flock -w 7200 /tmp/chronolog-daemons.lock \
#        env WORK_DIR=~/chronolog-install/chronolog BUILD_DIR=~/chronolog-build/Debug \
#        [OLD_WORK_DIR=<dir>] [OLD_INSTALL=<3.10.0 install>/chronolog] \
#        [PROTOCOLS="ofi+tcp ofi+sockets"] [RUN_PARENT=<dir>] [KEEP_RUN_DIR=1] \
#        tests/integration/event_fields_test.sh

set -u

WORK_DIR="$(realpath -m "${WORK_DIR:-$HOME/chronolog-install/chronolog}")"
BUILD_DIR="$(realpath -m "${BUILD_DIR:-$HOME/chronolog-build/Debug}")"
RUN_PARENT="$(realpath -m "${RUN_PARENT:-$(dirname "$WORK_DIR")}")"
KEEP_RUN_DIR="${KEEP_RUN_DIR:-0}"
OLD_WORK_DIR="${OLD_WORK_DIR:+$(realpath -m "$OLD_WORK_DIR")}"
OLD_INSTALL="${OLD_INSTALL:+$(realpath -m "$OLD_INSTALL")}"

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(realpath "$SCRIPT_DIR/../..")"
PROBE="$SCRIPT_DIR/event_fields_probe.py"
WAL_FIXTURE="$BUILD_DIR/tests/integration/keeper-wal/chronolog-test-wal-fixture"
if [ -z "${PYTHON:-}" ]; then
    PYTHON="$REPO_ROOT/.spack-env/view/bin/python3"
    [ -x "$PYTHON" ] || PYTHON=python3
fi

KEEPERS=2
CHRONICLE=EventFields
STORY_OLD=Old
STORY_MAIN=Main
STORY_CRASH=Crash
# A story of its own: a restarted keeper sends the events of its WAL segments again, and the grapher then holds
# the later windows of their stories longer, which would make the stop in check 5 slow.
STORY_LAST=Last
OLD_ARCHIVED=200
OLD_IN_WAL=50
WRITER_EVENTS=300 # per writer in check 2, half of them with fields
CRASH_EVENTS=60
LAST_EVENTS=40
PLAYBACK_LAST=100
TAIL_PAGE=128

# The grapher writes a window G_ACCEPT_SECS after its end. Check 2 reads sealed
# chunks before that. A write that crosses into the next keeper chunk seals one
# chunk (10 s) and the late bound (5 s) after the end of the first window, which
# leaves 5 s.
G_CHUNK_SECS=10
G_ACCEPT_SECS=20
# A stopping keeper waits at most this long for the grapher's last window.
SHUTDOWN_CONFIRM_SECS=60
# The player logs a line for each archived event it reads, 2 to 4 MB in one
# protocol. The template keeps four files of 1 MB, so a line that a check needs
# could be gone.
PLAYER_LOG_BYTES=104857600
PROBE_MEMORY_KB=4000000
NS=1000000000

PASS=0
FAIL=0
RUN_PASS=0
RUN_FAIL=0
RUN_ROOT=""
RUN_DIR=""
DEPLOY_DIR=""
INSTALL=""
FINISHED=0
COMPLETED=0
BG_PIDS=()

say() { echo "[event_fields_test $(date +%H:%M:%S)] $*"; }
ok() { say "PASS: $*"; PASS=$((PASS + 1)); RUN_PASS=$((RUN_PASS + 1)); }
bad() { say "FAIL: $*"; FAIL=$((FAIL + 1)); RUN_FAIL=$((RUN_FAIL + 1)); }
now_ns() { date +%s%N; }
lines_in() { [ -f "$1" ] && wc -l < "$1" || echo 0; }

# --------------------------------------------------------------- processes ----
argument() { tr '\0' '\n' < "/proc/$1/cmdline" 2> /dev/null | sed -n "$2p"; }

any_daemons() {
    local pid
    for pid in $(pgrep -f 'chrono-(visor|keeper|grapher|player) --config'); do
        case "$(basename -- "$(argument "$pid" 1)")" in
            chrono-visor | chrono-keeper | chrono-grapher | chrono-player) echo "$pid" ;;
        esac
    done
}

# The daemons this run started: their conf is in its run directory.
run_daemons() {
    local pid
    [ -n "$RUN_ROOT" ] || return 0
    for pid in $(any_daemons); do
        case "$(argument "$pid" 3)" in "$RUN_ROOT"/*) echo "$pid" ;; esac
    done
}

keeper_pid() {
    local pid
    for pid in $(run_daemons); do
        [ "$(argument "$pid" 3)" = "$DEPLOY_DIR/conf/chrono-keeper-conf-$1.json" ] && echo "$pid"
    done
}

kill_daemons() {
    local pid i
    for i in $(seq 1 20); do
        for pid in $(run_daemons); do kill -9 "$pid" 2> /dev/null; done
        sleep 0.2
        [ -z "$(run_daemons)" ] && return 0
    done
    return 1
}

stop_probes() {
    local pid
    for pid in "${BG_PIDS[@]}"; do kill -TERM "$pid" 2> /dev/null; done
    wait # for a WAL listing too, which ends by itself
    BG_PIDS=()
}

cleanup_deploy() {
    stop_probes
    kill_daemons || { say "daemons of this run are still running: $(run_daemons | paste -sd ' ')"; return 1; }
}

finish() {
    trap '' INT TERM
    [ $FINISHED -eq 0 ] || return 0
    FINISHED=1
    local clean=1
    cleanup_deploy || clean=0
    if [ -n "$RUN_ROOT" ]; then
        if [ $clean -eq 1 ] && [ $FAIL -eq 0 ] && [ $COMPLETED -eq 1 ] && [ "$KEEP_RUN_DIR" != 1 ]; then
            rm -rf -- "$RUN_ROOT"
        else
            say "probe output, daemon logs, catalog, archive and WAL kept in $RUN_ROOT"
        fi
    fi
    [ $clean -eq 1 ] || exit 1
}

on_signal() {
    finish
    exit "$1"
}

# -------------------------------------------------------------- deployment ----
# new_deploy_dir <install> <protocol>: DEPLOY_DIR with links to the install and
# patched copies of its conf templates.
new_deploy_dir() {
    INSTALL=$1
    DEPLOY_DIR="$RUN_DIR/deploy"
    SOURCE_ARGS=(--player-log "$DEPLOY_DIR/monitor/chrono-player-1*.log" --archive "$DEPLOY_DIR/output")
    mkdir -p "$DEPLOY_DIR/conf" && ln -s "$INSTALL/bin" "$DEPLOY_DIR/bin" && ln -s "$INSTALL/lib" "$DEPLOY_DIR/lib" &&
        jq "(.. | objects | select(has(\"protocol_conf\")) | .protocol_conf) |= \"$2\" |
            (.. | objects | select(has(\"extraction_protocol\")) | .extraction_protocol) |= \"$2\" |
            .chrono_keeper.DataStoreInternals.shutdown_confirm_timeout_secs = $SHUTDOWN_CONFIRM_SECS |
            .chrono_player.Monitoring.monitor.filesize = $PLAYER_LOG_BYTES |
            .chrono_grapher.DataStoreInternals.story_chunk_duration_secs = $G_CHUNK_SECS |
            .chrono_grapher.DataStoreInternals.acceptance_window_secs = $G_ACCEPT_SECS" \
            "$INSTALL/conf/default-chrono-conf.json" > "$DEPLOY_DIR/conf/default-chrono-conf.json" &&
        jq "(.. | objects | select(has(\"protocol_conf\")) | .protocol_conf) |= \"$2\"" \
            "$INSTALL/conf/default-chrono-client-conf.json" > "$DEPLOY_DIR/conf/default-chrono-client-conf.json"
}

# deploy <label> [flags]: starts every service of DEPLOY_DIR.
deploy() {
    local label=$1
    shift
    "$INSTALL/tools/deploy/deploy_local.sh" -d -w "$DEPLOY_DIR" -k $KEEPERS -r 1 --wal "$@" \
        > "$RUN_DIR/deploy_$label.out" 2>&1
    local status=$?
    sleep 3
    if [ $status -ne 0 ] || [ "$(run_daemons | wc -l)" -ne $((3 + KEEPERS)) ]; then
        say "deploy ($label) returned $status, $(run_daemons | wc -l) of $((3 + KEEPERS)) daemons run; see $RUN_DIR/deploy_$label.out"
        return 1
    fi
}

# A running keeper deletes a segment once the grapher has confirmed its events,
# also between the fixture's look at the directory and its read of the file. The
# events just written are in a later segment, so the listing is made again.
list_keeper_wal() { # $1 = label, $2 = keeper
    local i
    for i in 1 2 3; do
        timeout 30 "$WAL_FIXTURE" --dir "$DEPLOY_DIR/wal/keeper-$2" --list-events > "$RUN_DIR/wal_$1_$2.ids" \
            2> "$RUN_DIR/wal_$1_$2.err" && return 0
    done
    say "cannot list the WAL of keeper $2: $(tail -1 "$RUN_DIR/wal_$1_$2.err")"
    return 1
}

list_wal() { # $1 = label: the events in each keeper's WAL, to wal_<label>_<keeper>.ids
    local k status=0 pids=()
    for k in $(seq 1 $KEEPERS); do
        list_keeper_wal "$1" "$k" &
        pids+=($!)
    done
    for k in "${pids[@]}"; do wait "$k" || status=1; done
    return $status
}

# ------------------------------------------------------------------ probes ----
# exec_probe <seconds> <arguments>: replaces this shell, so $! of a background
# call is the timeout process, which passes SIGTERM on.
exec_probe() {
    local seconds=$1
    shift
    ulimit -v $PROBE_MEMORY_KB
    export PYTHONPATH="$INSTALL/lib" LD_LIBRARY_PATH="$INSTALL/lib"
    exec timeout -k 5 "$seconds" "$PYTHON" "$PROBE" "$@"
}

client_conf() { # $1 = query port; prints the path of a client conf that uses it
    local conf="$RUN_DIR/client_$1.json"
    [ -f "$conf" ] || jq ".chrono_client.ClientQueryService.rpc.service_base_port = $1" \
        "$DEPLOY_DIR/conf/default-chrono-client-conf.json" > "$conf"
    echo "$conf"
}

start_probe() { # $1 = label, $2 = seconds, rest = probe arguments
    local label=$1
    shift
    (exec_probe "$@") > "$RUN_DIR/$label.out" 2>&1 &
    BG_PIDS+=($!)
}

# step <label> <seconds> <probe arguments>: runs the probe, logs what it says and
# returns its status. In the background, so that a signal is handled at once.
step() {
    local label=$1 status
    start_probe "$@"
    wait "${BG_PIDS[-1]}"
    status=$?
    unset 'BG_PIDS[-1]'
    say "    $label: $(tail -1 "$RUN_DIR/$label.out")$([ $status -eq 0 ] || echo " [exit $status]")"
    return $status
}

story() { # $1 = command, $2 = story, $3 = query port
    PROBE_ARGS=("$1" --config "$(client_conf "$3")" --chronicle "$CHRONICLE" --story "$2")
}

# read_story <label> <story> <source> <seconds> <ledger>...
read_story() {
    local label=$1 source=$3 seconds=$4 ledgers=() ledger
    story read "$2" 5601
    shift 4
    for ledger in "$@"; do ledgers+=(--ledger "$ledger"); done
    step "$label" $((seconds + 30)) "${PROBE_ARGS[@]}" "${ledgers[@]}" "${SOURCE_ARGS[@]}" --source "$source" \
        --wait "$seconds" --chunk "$CHUNK_SECS" --late "$LATE_SECS"
}

# tail_story <label> <story> <source> <ledger>...
tail_story() {
    local label=$1 source=$3 ledgers=() ledger
    story tail "$2" 5602
    shift 3
    for ledger in "$@"; do ledgers+=(--ledger "$ledger"); done
    step "$label" 90 "${PROBE_ARGS[@]}" "${ledgers[@]}" "${SOURCE_ARGS[@]}" --source "$source" \
        --page $TAIL_PAGE --wait 60
}

# ---------------------------------------------------------------- old data ----
# Written by OLD_INSTALL in RUN_DIR, then moved to OLD_WORK_DIR in one piece, so
# that a run that stops halfway leaves none there.
make_old_data() {
    RUN_DIR="$RUN_ROOT/old"
    say "making old data with $OLD_INSTALL in $OLD_WORK_DIR"
    mkdir -p "$RUN_DIR" &&
        new_deploy_dir "$OLD_INSTALL" "$(jq -r '.chrono_keeper.KeeperRecordingService.rpc.protocol_conf' \
            "$OLD_INSTALL/conf/default-chrono-conf.json")" && deploy old || return 1

    story write-old $STORY_OLD 5611
    # Accepted, so that they are in no WAL: a keeper would replay durable ones from there and hide an archive
    # that cannot be read.
    step old_write_1 60 "${PROBE_ARGS[@]}" --ledger "$RUN_DIR/archived.ledger" --writer 1 --count $OLD_ARCHIVED &&
        step old_archived 90 archived --chronicle $CHRONICLE --story $STORY_OLD --archive "$DEPLOY_DIR/output" \
            --count $OLD_ARCHIVED --wait 60 || return 1
    story resolve-old $STORY_OLD 5612
    step old_resolve_1 60 "${PROBE_ARGS[@]}" --ledger "$RUN_DIR/archived.ledger" || return 1

    # Killed well before the chunk of these events can seal, so no service but the keepers has seen them.
    story write-old $STORY_OLD 5613
    step old_write_2 60 "${PROBE_ARGS[@]}" --ledger "$RUN_DIR/in_wal.ledger" --writer 2 --count $OLD_IN_WAL --durable ||
        return 1
    kill_daemons || return 1
    list_wal old || return 1
    if [ "$(cat "$RUN_DIR"/wal_old_[12].ids | wc -l)" -ne $OLD_IN_WAL ]; then
        say "the WALs do not hold just the $OLD_IN_WAL durable events"
        return 1
    fi
    step old_resolve_2 30 resolve --ledger "$RUN_DIR/in_wal.ledger" --each-keeper plain \
        --wal "$RUN_DIR/wal_old_1.ids" --wal "$RUN_DIR/wal_old_2.ids" &&
        step old_archived_after_kill 30 archived --chronicle $CHRONICLE --story $STORY_OLD \
            --archive "$DEPLOY_DIR/output" --count $OLD_ARCHIVED || return 1
    mkdir -p "$(dirname "$OLD_WORK_DIR")" && mv -T "$RUN_DIR" "$OLD_WORK_DIR"
}

# ------------------------------------------------------------------ checks ----
check_old_data() {
    if [ -z "$OLD_WORK_DIR" ]; then
        say "$PROTO: check 1 skipped: OLD_WORK_DIR is not set"
        return
    fi
    # More than the WAL's events from keepers would mean that the others were not read from the archive.
    story read $STORY_OLD 5601
    if step old_not_in_archive 30 archived --chronicle $CHRONICLE --story $STORY_OLD \
        --archive "$OLD_WORK_DIR/deploy/output" --count $OLD_ARCHIVED &&
        step old_read 90 "${PROBE_ARGS[@]}" --ledger "${OLD_LEDGERS[0]}" --ledger "${OLD_LEDGERS[1]}" \
            "${SOURCE_ARGS[@]}" --source any --max-from-keepers $OLD_IN_WAL --wait 60; then
        ok "$PROTO: check 1: $OLD_ARCHIVED events from the 3.10.0 archive and $OLD_IN_WAL from its WAL, fields empty, each once"
    else
        bad "$PROTO: check 1 (data written by 3.10.0)"
    fi
}

# Checks 2 and 4 read the same events. A step that fails does not stop the next one.
check_reads() {
    local good=1 good_api=1 start_ns pid a="$RUN_DIR/a.ledger" b="$RUN_DIR/b.ledger"
    local main="$RUN_DIR/main.ledger" writers=()
    # From the start of a keeper chunk, so that all writes end long before it can seal, and at least 4 s from now,
    # so that both writers hold the story by then.
    start_ns=$((($(now_ns) / NS + CHUNK_SECS + 4) / CHUNK_SECS * CHUNK_SECS * NS + NS / 5))
    story write $STORY_MAIN 5603
    start_probe write_a 60 "${PROBE_ARGS[@]}" --ledger "$a" --writer a --count $WRITER_EVENTS --start-ns $start_ns
    writers+=("${BG_PIDS[-1]}")
    story write $STORY_MAIN 5604
    start_probe write_b 60 "${PROBE_ARGS[@]}" --ledger "$b" --writer b --count $WRITER_EVENTS --start-ns $start_ns
    writers+=("${BG_PIDS[-1]}")
    for pid in "${writers[@]}"; do wait "$pid" || good=0; done
    BG_PIDS=()
    say "    writers: $(tail -qn 1 "$RUN_DIR/write_a.out" "$RUN_DIR/write_b.out" | paste -sd ';')"
    cat "$a" "$b" > "$main"
    [ $good -eq 1 ] && list_wal main &&
        step resolve_main 30 resolve --ledger "$main" --each-keeper "with fields" --each-keeper plain \
            --wal "$RUN_DIR/wal_main_1.ids" --wal "$RUN_DIR/wal_main_2.ids" ||
        { bad "$PROTO: check 2 (writes)"; bad "$PROTO: check 4 (writes)"; return; }

    read_story read_open $STORY_MAIN open 10 "$main" || good=0
    story playback $STORY_MAIN 5605
    step playback 60 "${PROBE_ARGS[@]}" --ledger "$main" --page $PLAYBACK_LAST --wait 5 || good_api=0
    read_story read_sealed $STORY_MAIN sealed 30 "$main" || good=0
    tail_story tail_memory $STORY_MAIN sealed "$main" || good_api=0
    read_story read_archive $STORY_MAIN archive 60 "$main" || good=0
    tail_story tail_archive $STORY_MAIN archive "$main" || good_api=0

    if [ $good -eq 1 ]; then
        ok "$PROTO: check 2: $WRITER_EVENTS events with fields and $WRITER_EVENTS without, equal from open chunks, sealed chunks and the archive"
    else
        bad "$PROTO: check 2 (replays)"
    fi
    if [ $good_api -eq 1 ]; then
        ok "$PROTO: check 4: playback and TailStory return the fields"
    else
        bad "$PROTO: check 4 (playback and TailStory)"
    fi
}

check_crash() {
    local ledger="$RUN_DIR/crash.ledger" good=0 victim dead_ns first_ns seal_ns address i
    story hold $STORY_CRASH 5606
    # As long as the steps below may take: 60 s for the writes, 5 for the kill, 90 for the WAL, 30 to resolve,
    # 60 for the read without keeper 2, 30 for its restart and 90 for the last read.
    start_probe hold 400 "${PROBE_ARGS[@]}" --until "$RUN_DIR/release"
    for i in $(seq 1 200); do
        grep -q . "$RUN_DIR/hold.out" && break
        sleep 0.1
    done
    grep -q '^HELD$' "$RUN_DIR/hold.out" ||
        { bad "$PROTO: check 3: cannot hold the story: $(tail -1 "$RUN_DIR/hold.out")"; stop_probes; return; }

    story write $STORY_CRASH 5607
    victim=$(keeper_pid 2)
    address=$(jq -r '.chrono_keeper.KeeperRecordingService.rpc | "\(.service_ip):\(.service_base_port)"' \
        "$DEPLOY_DIR/conf/chrono-keeper-conf-2.json")
    if step write_crash 60 "${PROBE_ARGS[@]}" --ledger "$ledger" --writer c --count $CRASH_EVENTS --durable &&
        [ -n "$victim" ] && kill -9 "$victim"; then
        for i in $(seq 1 50); do
            [ -z "$(keeper_pid 2)" ] && break
            sleep 0.1
        done
        dead_ns=$(now_ns)
        first_ns=$(head -1 "$ledger" | jq -r .time)
        # The first chunk with an event seals the late bound after its end. Had keeper 2 lived until then, it could
        # have sent events to the grapher.
        seal_ns=$((first_ns - first_ns % (CHUNK_SECS * NS) + (CHUNK_SECS + LATE_SECS) * NS))
        say "    keeper 2 was gone $(((dead_ns - $(tail -1 "$ledger" | jq -r .ack_ns)) / 1000000)) ms after the last acknowledged write, $(((seal_ns - dead_ns) / 1000000)) ms before a chunk could seal"
        story read-dead $STORY_CRASH 5608
        if [ -n "$(keeper_pid 2)" ]; then
            say "    keeper 2 still runs after SIGKILL"
        elif [ "$dead_ns" -ge $seal_ns ]; then
            say "    the writes took too long: keeper 2 may have sealed a chunk and sent it to the grapher"
        elif list_wal crash &&
            step resolve_crash 30 resolve --ledger "$ledger" --each-keeper "with fields" --each-keeper plain \
                --wal "$RUN_DIR/wal_crash_1.ids" --wal "$RUN_DIR/wal_crash_2.ids" &&
            step read_dead 60 "${PROBE_ARGS[@]}" --ledger "$ledger" --wal "$RUN_DIR/wal_crash_2.ids" --keeper "$address" \
                --wait 10; then
            good=1
        fi
        "$INSTALL/tools/deploy/deploy_local.sh" --restart-keeper 2 -w "$DEPLOY_DIR" > "$RUN_DIR/restart.out" 2>&1 ||
            { good=0; say "    --restart-keeper 2 failed; see $RUN_DIR/restart.out"; }
        [ $good -eq 1 ] && { read_story read_recovered $STORY_CRASH any 60 "$ledger" || good=0; }
    fi
    touch "$RUN_DIR/release"
    for i in "${BG_PIDS[@]}"; do
        wait "$i" || { good=0; say "    the client holding the story: $(tail -1 "$RUN_DIR/hold.out")"; }
    done
    BG_PIDS=()
    if [ $good -eq 1 ]; then
        ok "$PROTO: check 3: $CRASH_EVENTS durable events, all back with their fields after SIGKILL and restart of keeper 2"
    else
        bad "$PROTO: check 3 (SIGKILL and restart of a keeper)"
    fi
}

check_restart() {
    local good=1 last="$RUN_DIR/last.ledger"
    story write $STORY_LAST 5609
    if ! { step write_last 60 "${PROBE_ARGS[@]}" --ledger "$last" --writer d --count $LAST_EVENTS && list_wal last &&
        step resolve_last 30 resolve --ledger "$last" --wal "$RUN_DIR/wal_last_1.ids" --wal "$RUN_DIR/wal_last_2.ids"; }; then
        bad "$PROTO: check 5 (writes)"
        return
    fi
    # The stop also fails when a keeper exits with events the grapher has not confirmed.
    if ! "$INSTALL/tools/deploy/deploy_local.sh" -s -w "$DEPLOY_DIR" > "$RUN_DIR/full_stop.out" 2>&1 ||
        [ -n "$(run_daemons)" ]; then
        bad "$PROTO: check 5: the stop failed; see $RUN_DIR/full_stop.out"
        return
    fi
    deploy again || { bad "$PROTO: check 5: the services did not start again"; return; }
    if [ -n "$OLD_WORK_DIR" ]; then
        read_story again_old $STORY_OLD archive 60 "${OLD_LEDGERS[@]}" || good=0
    fi
    read_story again_main $STORY_MAIN archive 60 "$RUN_DIR/main.ledger" || good=0
    read_story again_crash $STORY_CRASH archive 60 "$RUN_DIR/crash.ledger" || good=0
    read_story again_last $STORY_LAST archive 60 "$last" || good=0
    if [ $good -eq 1 ]; then
        ok "$PROTO: check 5: every event back with its fields after a stop and start of all services"
    else
        bad "$PROTO: check 5 (stop and start of all services)"
    fi
}

run_protocol() {
    PROTO=$1
    RUN_PASS=0
    RUN_FAIL=0
    RUN_DIR="$RUN_ROOT/${PROTO//[^a-z0-9]/_}"
    say "=== protocol $PROTO (run dir $RUN_DIR) ==="
    mkdir -p "$RUN_DIR" && new_deploy_dir "$WORK_DIR" "$PROTO" ||
        { bad "$PROTO: cannot prepare $RUN_DIR"; return; }
    if [ -n "$OLD_WORK_DIR" ]; then
        command cp -a "$OLD_WORK_DIR/deploy/visor" "$OLD_WORK_DIR/deploy/output" "$OLD_WORK_DIR/deploy/wal" "$DEPLOY_DIR/" ||
            { bad "$PROTO: cannot copy the old data"; return; }
    fi
    deploy first --live-tail || { bad "$PROTO: deploy failed"; return; }
    CHUNK_SECS=$(jq -r .chrono_keeper.DataStoreInternals.story_chunk_duration_secs "$DEPLOY_DIR/conf/chrono-keeper-conf-1.json")
    LATE_SECS=$(jq -r .chrono_keeper.DataStoreInternals.ingest_late_bound_secs "$DEPLOY_DIR/conf/chrono-keeper-conf-1.json")
    check_old_data
    check_reads
    check_crash
    check_restart
}

# -------------------------------------------------------------------- main ----
for tool in jq "$PYTHON"; do
    command -v "$tool" > /dev/null || { say "$tool not found"; exit 2; }
done
[ -x "$WAL_FIXTURE" ] || { say "no WAL fixture at $WAL_FIXTURE; set BUILD_DIR"; exit 2; }
[ -x "$WORK_DIR/tools/deploy/deploy_local.sh" ] || { say "no install in $WORK_DIR; set WORK_DIR"; exit 2; }
[ -d "$RUN_PARENT" ] && [ -w "$RUN_PARENT" ] || { say "RUN_PARENT $RUN_PARENT is not a writable directory"; exit 2; }
OLD_LEDGERS=("$OLD_WORK_DIR/archived.ledger" "$OLD_WORK_DIR/in_wal.ledger")
if [ -n "$OLD_WORK_DIR" ] && [ -e "$OLD_WORK_DIR" ]; then
    [ "$(lines_in "${OLD_LEDGERS[0]}")" -eq $OLD_ARCHIVED ] && [ "$(lines_in "${OLD_LEDGERS[1]}")" -eq $OLD_IN_WAL ] || {
        say "$OLD_WORK_DIR holds no old data of this script: archived.ledger must have $OLD_ARCHIVED lines and in_wal.ledger $OLD_IN_WAL"
        exit 2
    }
elif [ -n "$OLD_WORK_DIR" ]; then
    [ -n "$OLD_INSTALL" ] && [ -x "$OLD_INSTALL/tools/deploy/deploy_local.sh" ] ||
        { say "$OLD_WORK_DIR does not exist; set OLD_INSTALL to a 3.10.0 install to make it"; exit 2; }
fi
if [ -z "${PROTOCOLS:-}" ]; then
    PROTOCOLS=$(jq -r '.chrono_keeper.KeeperRecordingService.rpc.protocol_conf' "$WORK_DIR/conf/default-chrono-conf.json")
    [ "$PROTOCOLS" = ofi+tcp ] && PROTOCOLS="ofi+tcp ofi+sockets" || PROTOCOLS="$PROTOCOLS ofi+tcp"
fi
if [ -n "$(any_daemons)" ]; then
    say "ChronoLog daemons are running; refusing to deploy: $(any_daemons | paste -sd ' ')"
    exit 2
fi
export FI_TCP_IFACE="${FI_TCP_IFACE:-lo}"

RUN_ROOT=$(mktemp -d "$RUN_PARENT/event_fields_test.XXXXXX") ||
    { say "cannot create a run directory in $RUN_PARENT"; exit 2; }
trap finish EXIT
trap 'on_signal 130' INT
trap 'on_signal 143' TERM

if [ -n "$OLD_WORK_DIR" ] && [ ! -d "$OLD_WORK_DIR" ]; then
    make_old_data || { bad "cannot make the old data"; exit 1; }
fi

total_start=$SECONDS
for proto in $PROTOCOLS; do
    proto_start=$SECONDS
    run_protocol "$proto"
    # An orderly stop flushes the daemons' logs, which only a failure needs.
    [ $RUN_FAIL -eq 0 ] || "$WORK_DIR/tools/deploy/deploy_local.sh" -s -w "$DEPLOY_DIR" > "$RUN_DIR/stop.out" 2>&1
    clean=1
    cleanup_deploy || { bad "$proto: teardown left processes behind"; clean=0; }
    say "$proto: $RUN_PASS/$((RUN_PASS + RUN_FAIL)) passed in $((SECONDS - proto_start))s"
    # They hold the ports that the next protocol needs.
    [ $clean -eq 1 ] || break
done

COMPLETED=1
say "$PASS/$((PASS + FAIL)) passed ($FAIL failed) in $((SECONDS - total_start))s"
[ $FAIL -eq 0 ]
