#!/bin/bash
# Integration test for task claims against real daemons: races between processes,
# a visor killed between the commit of a claim and its answer, and claims while
# nothing but the visor works.
#
# Deployment: 1 visor, 1 grapher, 1 player and 1 keeper, in a private deploy
# directory under RUN_PARENT (default the install's parent directory). The
# install tree is only read; bin and lib link to it, and conf holds a patched
# copy of its templates. The checks run on both transports, one after the other
# (the template's protocol first; PROTOCOLS="..." overrides the list).
#
# Checks, per protocol, in the order 1, 6, 5, 2, 3, 4:
#   1. 32 client processes, connected and waiting for a common start time, ask
#      for one task at once. In each of 50 rounds with new tasks one is told to
#      start, and the other 31 are refused with the number and the holder of the
#      winner. The same for 50 rounds of takeover of one held claim and for 50
#      rounds of a redo, of done and failed tasks in turn, with "after". The
#      visor then lists the winner as the only current claim. A round counts
#      when at least two processes began before the first answer came.
#   2. The visor is killed with SIGKILL five times when the commit of a claim is
#      synced and the claim is not answered. libchronolog_wal_sync_hold.so,
#      preloaded into the daemons, does the real sync of the catalog's WAL,
#      leaves a marker and does not return. A kill counts when the marker is from
#      the killed visor and the claim is in a copy of the catalog made before the
#      restart; a kill in another commit is repeated. The client got no answer.
#      After the restart another request is refused, the same request id gets
#      CL_SUCCESS with the number that the copy holds, and the claim's start and
#      end are those of the copy, in the answer and in the list.
#   3. A claim of 5 s whose time ends while the visor is down is listed as
#      expired after the restart, and the next claim gets a higher number.
#   4. With the keeper, the grapher and the player killed and the visor started
#      again after that, all six calls work.
#   5. The keeper is stopped with SIGSTOP and AcquireStory of a second client
#      waits for it. A CreateChronicle of a third client then waits too, which
#      shows that the acquire holds the visor's lock; an acquire beside which it
#      waits less than 1 s does not count. 100 claims made wholly within the time
#      of such acquires, and all others made there, take less than 1 s each.
#   6. DestroyChronicle succeeds with a held claim. The chronicle created again
#      has no claims, and a claim of the same task gets a higher number.
#
# Expected result: 12/12 (6 per protocol), or 6/6 with one protocol.
#
# Locking and process hygiene: this script does NOT take
# /tmp/chronolog-daemons.lock itself; callers hold it. It refuses to start
# while any ChronoLog daemon runs. On every exit path it resumes and stops the
# daemons whose conf is under its own run directory, and no others. When a check
# fails, or with KEEP_RUN_DIR=1, it keeps the run directory and prints its path.
#
# Usage: flock -w 7200 /tmp/chronolog-daemons.lock \
#        env WORK_DIR=~/chronolog-install/chronolog BUILD_DIR=~/chronolog-build/Debug \
#        [PROTOCOLS="ofi+tcp ofi+sockets"] [RUN_PARENT=<dir>] [KEEP_RUN_DIR=1] \
#        tests/integration/task_claim_test.sh

set -u
unset WAL_ENABLED LIVE_TAIL

WORK_DIR="$(realpath -m "${WORK_DIR:-$HOME/chronolog-install/chronolog}")"
BUILD_DIR="$(realpath -m "${BUILD_DIR:-$HOME/chronolog-build/Debug}")"
RUN_PARENT="$(realpath -m "${RUN_PARENT:-$(dirname "$WORK_DIR")}")"
KEEP_RUN_DIR="${KEEP_RUN_DIR:-0}"

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(realpath "$SCRIPT_DIR/../..")"
PROBE="$SCRIPT_DIR/task_claim_probe.py"
HOLD_LIB="$BUILD_DIR/tests/integration/keeper-wal/libchronolog_wal_sync_hold.so"
if [ -z "${PYTHON:-}" ]; then
    PYTHON="$REPO_ROOT/.spack-env/view/bin/python3"
    [ -x "$PYTHON" ] || PYTHON=python3
fi

CHECKS=6
PROBE_SECS=600        # for all checks of one protocol
PROBE_MEMORY_KB=4000000
MARKER_SECS=10        # for the sync of an armed claim; a client call ends after 5 s
RESTART_ATTEMPTS=3

PASS=0
FAIL=0
RUN_PASS=0
RUN_FAIL=0
RUN_ROOT=""
RUN_DIR=""
DEPLOY_DIR=""
PROBE_PID=""
FINISHED=0
COMPLETED=0

# The script's own stdout. A signal can arrive while a function runs with its
# output in a file, and the messages of the trap must not go there.
exec 3>&1
say() { echo "[task_claim_test $(date +%H:%M:%S)] $*" >&3; }
ok() { say "PASS: $*"; PASS=$((PASS + 1)); RUN_PASS=$((RUN_PASS + 1)); }
bad() { say "FAIL: $*"; FAIL=$((FAIL + 1)); RUN_FAIL=$((RUN_FAIL + 1)); }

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

# The conf of a daemon, as a path without links and "..".
conf_of() { [ "$(argument "$1" 2)" = --config ] && realpath -m -- "$(argument "$1" 3)" 2> /dev/null; }

# The daemons this run started: their conf is in its run directory.
run_daemons() {
    local pid
    [ -n "$RUN_ROOT" ] || return 0
    for pid in $(any_daemons); do
        case "$(conf_of "$pid")" in "$RUN_ROOT"/*) echo "$pid" ;; esac
    done
}

conf_path() { # $1 = visor, keeper, grapher or player
    if [ "$1" = visor ]; then echo "$DEPLOY_DIR/conf/chrono-visor-conf.json"; else echo "$DEPLOY_DIR/conf/chrono-$1-conf-1.json"; fi
}

# The pid of a daemon of this run. It is looked up again for every signal: a
# daemon that has died leaves its pid to any other process.
daemon_pid() { # $1 as for conf_path
    local pid
    for pid in $(run_daemons); do
        [ "$(conf_of "$pid")" = "$(conf_path "$1")" ] && echo "$pid"
    done
}

running_names() {
    local name names=()
    for name in visor grapher player keeper; do [ -n "$(daemon_pid $name)" ] && names+=("$name"); done
    echo "${names[*]}"
}

# The states of all threads of a daemon, each once: "T" when it is stopped, and
# nothing when it does not run.
thread_states() { # $1 as for conf_path
    local pid
    pid=$(daemon_pid "$1")
    [ -n "$pid" ] || return 0
    sed -n 's/^State:[[:space:]]*\(.\).*/\1/p' /proc/"$pid"/task/*/status 2> /dev/null | sort -u | paste -sd ' '
}

signal_daemon() { # $1 = signal, $2 as for conf_path
    local pid
    pid=$(daemon_pid "$2")
    [ -n "$pid" ] && kill -"$1" "$pid"
}

stop_daemon() { # SIGSTOP, and waits until every thread is stopped
    local i
    signal_daemon STOP "$1" || return 1
    for i in $(seq 1 50); do
        [ "$(thread_states "$1")" = T ] && return 0
        sleep 0.02
    done
    return 1
}

resume_daemon() { # SIGCONT, and waits until every thread goes on: none is stopped or dead
    local i states
    signal_daemon CONT "$1" || return 1
    for i in $(seq 1 50); do
        states=$(thread_states "$1")
        [ -n "$states" ] && [[ "$states" != *[TZX]* ]] && return 0
        sleep 0.02
    done
    return 1
}

kill_daemon() { # SIGKILL, and waits until the process is gone
    local i
    signal_daemon KILL "$1" || return 1
    for i in $(seq 1 250); do
        [ -z "$(daemon_pid "$1")" ] && return 0
        sleep 0.02
    done
    return 1
}

kill_daemons() {
    local pid i
    for pid in $(run_daemons); do kill -CONT "$pid" 2> /dev/null; done
    for i in $(seq 1 20); do
        for pid in $(run_daemons); do kill -9 "$pid" 2> /dev/null; done
        sleep 0.2
        [ -z "$(run_daemons)" ] && return 0
    done
    return 1
}

# timeout passes SIGTERM on to its process group, which holds the clients too.
stop_probe() {
    [ -n "$PROBE_PID" ] || return 0
    kill -TERM "$PROBE_PID" 2> /dev/null
    wait "$PROBE_PID" 2> /dev/null
    PROBE_PID=""
}

cleanup_deploy() {
    local pid
    # First of all, so that the keeper does not stay stopped if this script is
    # killed while it waits for the probe.
    for pid in $(run_daemons); do kill -CONT "$pid" 2> /dev/null; done
    stop_probe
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
            say "probe output, daemon logs and catalog kept in $RUN_ROOT"
        fi
    fi
    [ $clean -eq 1 ] || exit 1
}

on_signal() {
    finish
    exit "$1"
}

# -------------------------------------------------------------- deployment ----
# DEPLOY_DIR with links to the install and patched copies of its conf templates.
# The visor is killed during the run, so its log lines are flushed as they come.
new_deploy_dir() { # $1 = protocol
    DEPLOY_DIR="$RUN_DIR/deploy"
    mkdir -p "$DEPLOY_DIR/conf" "$RUN_DIR/steps" && ln -s "$WORK_DIR/bin" "$DEPLOY_DIR/bin" &&
        ln -s "$WORK_DIR/lib" "$DEPLOY_DIR/lib" &&
        jq "(.. | objects | select(has(\"protocol_conf\")) | .protocol_conf) |= \"$1\" |
            (.. | objects | select(has(\"extraction_protocol\")) | .extraction_protocol) |= \"$1\" |
            (.. | objects | select(has(\"flushlevel\")) | .flushlevel) |= \"debug\"" \
            "$WORK_DIR/conf/default-chrono-conf.json" > "$DEPLOY_DIR/conf/default-chrono-conf.json" &&
        jq "(.. | objects | select(has(\"protocol_conf\")) | .protocol_conf) |= \"$1\"" \
            "$WORK_DIR/conf/default-chrono-client-conf.json" > "$DEPLOY_DIR/conf/default-chrono-client-conf.json"
}

# deploy_local.sh with the sync hold preloaded into the daemons it starts.
deploy_local() {
    env LD_PRELOAD="$HOLD_LIB" CHRONOLOG_TEST_CATALOG_WAL="$DEPLOY_DIR/visor/catalog.sqlite-wal" \
        CHRONOLOG_TEST_HOLD_CATALOG_SYNC="$RUN_DIR/hold_sync" CHRONOLOG_TEST_CATALOG_SYNC_HELD="$RUN_DIR/sync_held" \
        "$WORK_DIR/tools/deploy/deploy_local.sh" "$@" -w "$DEPLOY_DIR" 3>&-
}

deploy() {
    deploy_local -d -k 1 -r 1 > "$RUN_DIR/deploy.out" 2>&1
    local status=$?
    sleep 1
    if [ $status -ne 0 ] || [ "$(running_names)" != "visor grapher player keeper" ]; then
        say "the deployment returned $status, these daemons run: $(running_names); see $RUN_DIR/deploy.out"
        return 1
    fi
}

# A visor refuses to start on a sending port that an earlier one used shortly
# before, and says that it has to be started again.
start_visor() {
    local i refused before
    before=$(cat "$DEPLOY_DIR"/monitor/chrono-visor*.log 2> /dev/null | grep -c 'Refusing startup on recent sending port')
    for i in $(seq 1 $RESTART_ATTEMPTS); do
        deploy_local --restart-visor >> "$RUN_DIR/restart.out" 2>&1 && [ -n "$(daemon_pid visor)" ] && return 0
        refused=$(cat "$DEPLOY_DIR"/monitor/chrono-visor*.log 2> /dev/null | grep -c 'Refusing startup on recent sending port')
        [ "$refused" -gt "$before" ] || return 1
        before=$refused
    done
    return 1
}

# ------------------------------------------------------------------- steps ----
step_error() { jq -cn --arg error "$1" '{error: $error}'; }

# Waits for the marker of the held sync and kills the visor inside it. Without a
# marker nothing is killed. The copy of the catalog shows what is on disk before
# another visor opens it.
kill_held() {
    local pid deadline=$((SECONDS + MARKER_SECS)) copy="$RUN_DIR/catalog_$1" catalog="$DEPLOY_DIR/visor/catalog.sqlite"
    while [ ! -e "$RUN_DIR/sync_held" ] && [ $SECONDS -lt $deadline ]; do sleep 0.01; done
    if [ ! -e "$RUN_DIR/sync_held" ]; then
        rm -f "$RUN_DIR/hold_sync"
        jq -cn '{marker: ""}'
        return
    fi
    pid=$(daemon_pid visor)
    # The hold ends after the kill, or the visor could answer before it dies.
    kill_daemon visor || { step_error "the visor was not killed"; return; }
    rm -f "$RUN_DIR/hold_sync"
    mkdir "$copy" && command cp -- "$catalog" "$catalog-wal" "$copy/" || { step_error "cannot copy the catalog"; return; }
    jq -cn --arg marker "$(cat "$RUN_DIR/sync_held")" --argjson pid "$pid" --arg catalog "$copy/catalog.sqlite" \
        --argjson wal_bytes "$(stat -c %s "$catalog-wal")" \
        '{marker: $marker, pid: $pid, catalog: $catalog, wal_bytes: $wal_bytes}'
}

# One step for the probe. Prints the answer.
run_step() { # $1 = number, $2 = action
    local launch name
    case "$2" in
        daemons) jq -cn --arg daemons "$(running_names)" '{daemons: $daemons}' ;;
        arm) rm -f "$RUN_DIR/sync_held" && : > "$RUN_DIR/hold_sync" && echo '{}' || step_error "cannot arm the hold" ;;
        kill_held) kill_held "$1" ;;
        kill_visor)
            if kill_daemon visor; then echo "{\"gone_ns\": $(date +%s%N)}"; else step_error "the visor was not killed"; fi ;;
        start_visor)
            rm -f "$RUN_DIR/hold_sync"
            launch=$(date +%s%N)
            if start_visor; then
                echo "{\"launch_ns\": $launch, \"pid\": $(daemon_pid visor)}"
            else
                step_error "the visor did not start; see $RUN_DIR/restart.out"
            fi ;;
        kill_others)
            for name in keeper grapher player; do
                kill_daemon $name || { step_error "the $name was not killed"; return; }
            done
            echo '{}' ;;
        freeze_keeper)
            if stop_daemon keeper; then
                jq -cn --arg states "$(thread_states keeper)" '{states: $states}'
            else
                resume_daemon keeper
                step_error "the keeper did not stop"
            fi ;;
        keeper_state) jq -cn --arg states "$(thread_states keeper)" '{states: $states}' ;;
        thaw_keeper) resume_daemon keeper; jq -cn --arg states "$(thread_states keeper)" '{states: $states}' ;;
        *) step_error "unknown step $2" ;;
    esac
}

# Answers the probe's steps until it ends. Its status goes to PROBE_STATUS.
serve_probe() {
    local n=1 action answer="$RUN_DIR/steps/step."
    while :; do
        action=$(sed -n "s/^STEP $n //p" "$RUN_DIR/probe.out")
        if [ -n "$action" ]; then
            run_step $n "$action" > "$answer$n.new"
            mv -f "$answer$n.new" "$answer$n" # a probe that sees the file sees all of it
            n=$((n + 1))
        elif ! kill -0 "$PROBE_PID" 2> /dev/null; then
            break
        else
            sleep 0.02
        fi
    done
    wait "$PROBE_PID"
    PROBE_STATUS=$?
    PROBE_PID=""
}

# ------------------------------------------------------------------ checks ----
# One verdict per check, from the line the probe prints for it. The probe ends
# with 0, or with 1 when a check failed; anything else voids its results.
report() { # $1 = check
    local line
    line=$(grep "^check $1: " "$RUN_DIR/probe.out")
    grep "^    check $1: " "$RUN_DIR/probe.out" | head -20
    case "$PROBE_STATUS $line" in
        [01]" check $1: PASS: "*) ok "$PROTO: $line" ;;
        *" check $1: FAIL: "*) bad "$PROTO: $line" ;;
        *) bad "$PROTO: check $1 has no result, the probe's exit status is $PROBE_STATUS: $(tail -1 "$RUN_DIR/probe.out")" ;;
    esac
}

run_protocol() {
    PROTO=$1
    PROBE_STATUS=none
    RUN_PASS=0
    RUN_FAIL=0
    RUN_DIR="$RUN_ROOT/${PROTO//[^a-z0-9]/_}"
    say "=== protocol $PROTO (run dir $RUN_DIR) ==="
    mkdir -p "$RUN_DIR" && new_deploy_dir "$PROTO" || { bad "$PROTO: cannot prepare $RUN_DIR"; return; }
    deploy || { bad "$PROTO: deploy failed"; return; }
    : > "$RUN_DIR/probe.out" # serve_probe may read it before the probe has started
    (
        ulimit -v $PROBE_MEMORY_KB
        export PYTHONPATH="$WORK_DIR/lib" LD_LIBRARY_PATH="$WORK_DIR/lib"
        exec timeout -k 5 $PROBE_SECS "$PYTHON" "$PROBE" check --dir "$RUN_DIR/steps" \
            --config "$DEPLOY_DIR/conf/default-chrono-client-conf.json"
    ) > "$RUN_DIR/probe.out" 2>&1 3>&- &
    PROBE_PID=$!
    serve_probe
    grep '^    kill/\|^    not counted\|^    client ' "$RUN_DIR/probe.out"
    local check
    for check in $(seq 1 $CHECKS); do report "$check"; done
}

# -------------------------------------------------------------------- main ----
for tool in jq "$PYTHON"; do
    command -v "$tool" > /dev/null || { say "$tool not found"; exit 2; }
done
[ -x "$WORK_DIR/tools/deploy/deploy_local.sh" ] || { say "no install in $WORK_DIR; set WORK_DIR"; exit 2; }
[ -f "$HOLD_LIB" ] || { say "preload not found at $HOLD_LIB; set BUILD_DIR"; exit 2; }
[ -d "$RUN_PARENT" ] && [ -w "$RUN_PARENT" ] || { say "RUN_PARENT $RUN_PARENT is not a writable directory"; exit 2; }
if [ -z "${PROTOCOLS:-}" ]; then
    PROTOCOLS=$(jq -r '.chrono_keeper.KeeperRecordingService.rpc.protocol_conf' "$WORK_DIR/conf/default-chrono-conf.json")
    [ "$PROTOCOLS" = ofi+tcp ] && PROTOCOLS="ofi+tcp ofi+sockets" || PROTOCOLS="$PROTOCOLS ofi+tcp"
fi
if [ -n "$(any_daemons)" ]; then
    say "ChronoLog daemons are running; refusing to deploy: $(any_daemons | paste -sd ' ')"
    exit 2
fi
export FI_TCP_IFACE="${FI_TCP_IFACE:-lo}"

RUN_ROOT=$(mktemp -d "$RUN_PARENT/task_claim_test.XXXXXX") ||
    { say "cannot create a run directory in $RUN_PARENT"; exit 2; }
trap finish EXIT
trap 'on_signal 130' INT
trap 'on_signal 143' TERM

total_start=$SECONDS
for proto in $PROTOCOLS; do
    proto_start=$SECONDS
    run_protocol "$proto"
    clean=1
    cleanup_deploy || { bad "$proto: teardown left processes behind"; clean=0; }
    say "$proto: $RUN_PASS/$((RUN_PASS + RUN_FAIL)) passed in $((SECONDS - proto_start))s"
    # They hold the ports that the next protocol needs.
    [ $clean -eq 1 ] || break
done

COMPLETED=1
say "$PASS/$((PASS + FAIL)) passed ($FAIL failed) in $((SECONDS - total_start))s"
[ $FAIL -eq 0 ]
