#!/bin/bash
# Integration test for the task helper and chronolog-claim against real daemons:
# a new catalog with an old archive, a holder killed between its outcome record
# and its finish, stopped servers, a batch job, and a visor restart during a job.
#
# Deployment: 1 visor, 1 grapher, 1 player and 1 keeper with its WAL on, in a
# private deploy directory under RUN_PARENT (default the install's parent
# directory). The install tree is only read; bin and lib link to it, and conf
# holds a patched copy of its templates. The checks run on both transports, one
# after the other (the template's protocol first; PROTOCOLS="..." overrides the
# list).
#
# Checks, per protocol, in the order 1 (first half), 4, 2, 1, 5, 3:
#   1. One task is finished as done with a result record and one as failed. When
#      the manifest shows both outcome records, all daemons are killed and new
#      ones started in another deploy directory, so with an empty catalog and an
#      empty WAL, on the old archive. There a task that nobody did gets Start in
#      less than 10 s. The two tasks get Done and FailedBefore with the results
#      they had, and the done one gets Start with "after" and its new number.
#   2. Three times a holder is killed between its outcome record and its finish.
#      libchronolog_wal_sync_hold.so, preloaded into the keeper, holds the sync
#      of the record, so finish waits for the keeper. The holder is stopped with
#      SIGSTOP there and killed after the record is found in the WAL. A kill
#      counts when the holder had not answered, the record was in the WAL, every
#      thread of the holder was stopped, and the visor then lists the claim
#      without an outcome. A later read must return the record. When the claim
#      of 5 s has ended, the next start answers Done with that record. Two more
#      holders are killed like this, and the sync stays held until 1 s after the
#      last start. The claim of one runs out, and the claim of 1 s after it is
#      released because the lookup was not complete. The other one comes back and
#      releases its own claim. The start after each release answers Done too.
#   3. With the player stopped by SIGSTOP, start answers Unknown and the claim is
#      released; when the player goes on, the task gets Start. With the keeper
#      stopped by SIGSTOP, and again with it killed, start answers Unknown and
#      releases the claim, and finish ends its claim and says that the record is
#      missing.
#   4. The scripts of the docs page "Dividing work between agents", taken from
#      the page itself, with an sbatch that starts the job on this host. One job
#      runs to its end and its task is done. A second request for a value of the
#      same step is refused and submits nothing. A job that would run for long is
#      ended by a takeover with the default times: the command and its child are
#      gone within 90 s, run ends with 118, and no outcome is written. The script
#      with several steps records a success and a failure, and ends with an error
#      when its work succeeded but someone else has the task.
#   5. The visor is killed while two jobs run. Both jobs notice that. The command
#      of one ends while the visor is down, the command of the other after it is
#      back. Both outcomes are recorded. A start and a finish of chronolog-claim
#      that begin without a visor wait for it and succeed. A task started when
#      the visor answers again and the keeper has not registered yet gets start.
#      After that the running visor is restarted with SIGTERM, three times. A
#      start made while it answers that it is shutting down succeeds, and so do
#      four finishes that begin 0, 1, 2 and 3 s after that, with one record each.
#      A restart that did not meet the moment, or in which the keeper registered
#      before the start and the player after it, does not count and is repeated,
#      5 at most for each moment.
#
# Expected result: 10/10 (5 per protocol), or 5/5 with one protocol.
#
# Locking and process hygiene: this script does NOT take
# /tmp/chronolog-daemons.lock itself; callers hold it. It refuses to start
# while any ChronoLog daemon runs. On every exit path it resumes and stops the
# daemons whose conf is under its own run directory, and the clients and jobs
# that its probe started, and no others. When a check fails, or with
# KEEP_RUN_DIR=1, it keeps the run directory and prints its path.
#
# Usage: flock -w 7200 /tmp/chronolog-daemons.lock \
#        env WORK_DIR=~/chronolog-install/chronolog BUILD_DIR=~/chronolog-build/Debug \
#        [PROTOCOLS="ofi+tcp ofi+sockets"] [RUN_PARENT=<dir>] [KEEP_RUN_DIR=1] \
#        tests/integration/task_helper_test.sh

set -u
unset WAL_ENABLED LIVE_TAIL

WORK_DIR="$(realpath -m "${WORK_DIR:-$HOME/chronolog-install/chronolog}")"
BUILD_DIR="$(realpath -m "${BUILD_DIR:-$HOME/chronolog-build/Debug}")"
RUN_PARENT="$(realpath -m "${RUN_PARENT:-$(dirname "$WORK_DIR")}")"
KEEP_RUN_DIR="${KEEP_RUN_DIR:-0}"

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(realpath "$SCRIPT_DIR/../..")"
PROBE="$SCRIPT_DIR/task_helper_probe.py"
HOLD_LIB="$BUILD_DIR/tests/integration/keeper-wal/libchronolog_wal_sync_hold.so"
CLAIM="$WORK_DIR/tools/cli/chronolog-claim"
if [ -z "${PYTHON:-}" ]; then
    PYTHON="$REPO_ROOT/.spack-env/view/bin/python3"
    [ -x "$PYTHON" ] || PYTHON=python3
fi

CHECKS=5
PROBE_SECS=900 # for all checks of one protocol
PROBE_MEMORY_KB=4000000
MARKER=TASK_HELPER_TEST_RUN # in the environment of all that a run starts
RESTART_ATTEMPTS=3

# A merged grapher chunk is written this long after its end. Shorter than the
# template's, so that the outcome records are archived sooner.
G_CHUNK_SECS=10
G_ACCEPT_SECS=25

PASS=0
FAIL=0
RUN_PASS=0
RUN_FAIL=0
RUN_ROOT=""
RUN_DIR=""
DEPLOY_DIR=""
DEPLOYMENTS=0
PROBE_PID=""
FINISHED=0
COMPLETED=0

# A signal can come while a function runs with its output in a file. The messages
# of the cleanup must reach the caller then too.
exec 3>&1
say() { echo "[task_helper_test $(date +%H:%M:%S)] $*" >&3; }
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

# Whatever else this run started, also in a process group or session of its own:
# it inherited MARKER. This shell did not, because /proc shows the environment at
# the start of a program.
leftovers() (
    marked="$MARKER=$RUN_ROOT"
    unset "$MARKER" # so that the programs here do not find each other
    grep -slazxF -- "$marked" /proc/[0-9]*/environ | cut -d / -f 3
)

kill_leftovers() {
    local pid left i
    for i in $(seq 1 50); do
        left=$(leftovers)
        [ -n "$left" ] || return 0
        for pid in $left; do kill -9 "$pid" 2> /dev/null; done
        sleep 0.1
    done
    return 1
}

cleanup_deploy() {
    local pid clean=0
    # First of all, so that the keeper does not stay stopped if this script is
    # killed while it waits for the probe.
    for pid in $(run_daemons); do kill -CONT "$pid" 2> /dev/null; done
    stop_probe
    kill_daemons || { say "daemons of this run are still running: $(run_daemons | paste -sd ' ')"; clean=1; }
    kill_leftovers || { say "processes of this run are still running: $(echo $(leftovers))"; clean=1; }
    return $clean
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
            say "probe output, daemon logs, catalogs and archive kept in $RUN_ROOT"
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
# Daemons are killed during the run, so log lines are flushed as they come.
new_deploy_dir() { # $1 = protocol
    DEPLOYMENTS=$((DEPLOYMENTS + 1))
    DEPLOY_DIR="$RUN_DIR/deploy_$DEPLOYMENTS"
    mkdir -p "$DEPLOY_DIR/conf" && ln -s "$WORK_DIR/bin" "$DEPLOY_DIR/bin" && ln -s "$WORK_DIR/lib" "$DEPLOY_DIR/lib" &&
        jq "(.. | objects | select(has(\"protocol_conf\")) | .protocol_conf) |= \"$1\" |
            (.. | objects | select(has(\"extraction_protocol\")) | .extraction_protocol) |= \"$1\" |
            (.. | objects | select(has(\"flushlevel\")) | .flushlevel) |= \"debug\" |
            .chrono_grapher.DataStoreInternals.story_chunk_duration_secs = $G_CHUNK_SECS |
            .chrono_grapher.DataStoreInternals.acceptance_window_secs = $G_ACCEPT_SECS" \
            "$WORK_DIR/conf/default-chrono-conf.json" > "$DEPLOY_DIR/conf/default-chrono-conf.json" &&
        jq "(.. | objects | select(has(\"protocol_conf\")) | .protocol_conf) |= \"$1\"" \
            "$WORK_DIR/conf/default-chrono-client-conf.json" > "$DEPLOY_DIR/conf/default-chrono-client-conf.json"
}

# deploy_local.sh with the sync hold preloaded into the daemons it starts. Every
# deployment of a run writes to and reads from one archive.
deploy_local() {
    env LD_PRELOAD="$HOLD_LIB" CHRONOLOG_TEST_HOLD_WAL_SYNC="$RUN_DIR/hold_sync" \
        CHRONOLOG_TEST_WAL_SYNC_HELD="$RUN_DIR/sync_held" \
        "$WORK_DIR/tools/deploy/deploy_local.sh" "$@" -w "$DEPLOY_DIR" -u "$RUN_DIR/archive" 3>&-
}

deploy() {
    deploy_local -d -k 1 -r 1 --wal > "$DEPLOY_DIR/deploy.out" 2>&1
    local status=$?
    sleep 1
    if [ $status -ne 0 ] || [ "$(running_names)" != "visor grapher player keeper" ]; then
        say "the deployment returned $status, these daemons run: $(running_names); see $DEPLOY_DIR/deploy.out"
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

# Kills all daemons and starts new ones on the same archive, in a new deploy
# directory: as when the next batch job starts ChronoLog on other nodes.
new_catalog() {
    local old="$DEPLOY_DIR"
    kill_daemons || { step_error "the daemons were not killed"; return; }
    new_deploy_dir "$PROTO" || { step_error "cannot prepare $DEPLOY_DIR"; return; }
    if [ -e "$DEPLOY_DIR/visor" ] || [ -e "$DEPLOY_DIR/wal" ]; then step_error "$DEPLOY_DIR is not new"; return; fi
    deploy >&2 || { step_error "the new deployment failed; see $DEPLOY_DIR/deploy.out"; return; }
    [ "$old" != "$DEPLOY_DIR" ] && [ -s "$DEPLOY_DIR/visor/catalog.sqlite" ] ||
        { step_error "no catalog in $DEPLOY_DIR"; return; }
    echo '{}'
}

# The states of all threads of a daemon after an action on it.
states_after() { # $1 = action, $2 as for conf_path
    if "$1" "$2"; then
        jq -cn --arg states "$(thread_states "$2")" '{states: $states}'
    else
        step_error "$1 $2 failed"
    fi
}

# One step for the probe. Its answer goes to the file $1.
run_step() { # $1 = file, $2 = action
    case "$2" in
        daemons) jq -cn --arg daemons "$(running_names)" '{daemons: $daemons}' ;;
        new_catalog) new_catalog ;;
        kill_visor) if kill_daemon visor; then echo '{}'; else step_error "the visor was not killed"; fi ;;
        start_visor)
            if start_visor; then echo '{}'; else step_error "the visor did not start; see $RUN_DIR/restart.out"; fi ;;
        restart_visor) # with SIGTERM first, as a person restarts it
            if [ -z "$(daemon_pid visor)" ]; then step_error "no visor runs"
            elif start_visor; then echo '{}'; else step_error "the visor did not start; see $RUN_DIR/restart.out"; fi ;;
        kill_keeper) if kill_daemon keeper; then echo '{}'; else step_error "the keeper was not killed"; fi ;;
        freeze_player) states_after stop_daemon player ;;
        thaw_player) states_after resume_daemon player ;;
        player_state) jq -cn --arg states "$(thread_states player)" '{states: $states}' ;;
        freeze_keeper) states_after stop_daemon keeper ;;
        keeper_state) jq -cn --arg states "$(thread_states keeper)" '{states: $states}' ;;
        *) step_error "unknown step $2" ;;
    esac > "$1"
}

# Answers the probe's steps until it ends. Its status goes to PROBE_STATUS.
# run_step runs in this shell, because new_catalog changes DEPLOY_DIR.
serve_probe() {
    local n=1 action answer="$RUN_DIR/steps/step."
    while :; do
        action=$(sed -n "s/^STEP $n //p" "$RUN_DIR/probe.out")
        if [ -n "$action" ]; then
            run_step "$answer$n.new" "$action"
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
    DEPLOYMENTS=0
    RUN_PASS=0
    RUN_FAIL=0
    RUN_DIR="$RUN_ROOT/${PROTO//[^a-z0-9]/_}"
    say "=== protocol $PROTO (run dir $RUN_DIR) ==="
    mkdir -p "$RUN_DIR/steps" "$RUN_DIR/archive" && new_deploy_dir "$PROTO" ||
        { bad "$PROTO: cannot prepare $RUN_DIR"; return; }
    deploy || { bad "$PROTO: deploy failed"; return; }
    : > "$RUN_DIR/probe.out"
    (
        ulimit -v $PROBE_MEMORY_KB
        export PYTHONPATH="$WORK_DIR/lib" LD_LIBRARY_PATH="$WORK_DIR/lib"
        exec timeout -k 20 $PROBE_SECS "$PYTHON" "$PROBE" check --dir "$RUN_DIR" --cli "$(dirname "$CLAIM")" \
            --docs "$DOCS_PAGE" --config "$DEPLOY_DIR/conf/default-chrono-client-conf.json"
    ) > "$RUN_DIR/probe.out" 2>&1 3>&- &
    PROBE_PID=$!
    serve_probe
    grep '^    kill/\|^    not counted' "$RUN_DIR/probe.out"
    local check
    for check in $(seq 1 $CHECKS); do report "$check"; done
}

# -------------------------------------------------------------------- main ----
for tool in jq "$PYTHON"; do
    command -v "$tool" > /dev/null || { say "$tool not found"; exit 2; }
done
[ -x "$WORK_DIR/tools/deploy/deploy_local.sh" ] || { say "no install in $WORK_DIR; set WORK_DIR"; exit 2; }
[ -x "$CLAIM" ] || { say "no chronolog-claim at $CLAIM; set WORK_DIR"; exit 2; }
# The newest version is the first one, and its page has the scripts of check 4.
DOCS_PAGE="$REPO_ROOT/docs/versioned_docs/version-$(jq -r '.[0]' "$REPO_ROOT/docs/versions.json")/user-guide/dividing-work.md"
[ -f "$DOCS_PAGE" ] || { say "no docs page at $DOCS_PAGE"; exit 2; }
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

RUN_ROOT=$(mktemp -d "$RUN_PARENT/task_helper_test.XXXXXX") ||
    { say "cannot create a run directory in $RUN_PARENT"; exit 2; }
export "$MARKER=$RUN_ROOT"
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
