#!/bin/bash
# Integration test for filtered reads against real daemons: a replay and a tail
# with a filter return exactly what the unfiltered read returns after filtering
# it in the test, with the same coverage. The filter in event_filter_probe.py
# is a separate implementation and shares no code with ChronoLog.
#
# Every comparison is by full identity (time, client id, index), record and the
# four fields: none missing, none twice, none that does not match.
#
# Deployment: 1 visor, 1 grapher, 1 player and 2 keepers in one recording
# group, live_tail_read on, in a private deploy directory under RUN_PARENT
# (default the install's parent directory). The install tree is only read; bin
# and lib link to it, and conf holds a patched copy of its templates. The
# scenario runs on both transports, one after the other (the template's protocol
# first; PROTOCOLS="..." overrides the list).
#
# Time line of the story Main, in seconds after a chunk boundary T. Two writers
# send 5,000 events with random fields in three phases:
#   T       1,700 events; archived at T+35, and the watermark is past them
#   T+20    1,650 events; sealed at T+50, due to be archived at T+55
#   T+41    or a little later the grapher is stopped with SIGSTOP, so that the
#           rest stays in the keepers and nothing changes place during the reads
#   T+50    1,650 events; their chunk stays open until T+80
#   T+52..  the reads of checks 1 and 2
# Keeper 1 stops returning an archived chunk 2 s after it learned of it. Keeper
# 2 is started with a visibility delay of an hour, so its archived events come
# from it and from the archive in every read. The probe proves the places
# before the reads, between them and after them: from the manifest (events
# archived) and from the line that the player logs for each replay (where the
# archive ends and the keepers begin, and how many events keepers sent).
#
# The player starts queued archive reads as soon as a reader is free. The
# 20 s late bound keeps the last chunk open while check 1 makes its replays.
# Checks 4 and 5 write their events before check 1 makes its replays.
#
# Checks, per protocol:
#   1. For 60 random filters, a replay and a chain of tail calls each return
#      the matching events of the unfiltered replay, each once. The filters
#      cover every key, several values and several keys, two link conditions
#      that one event meets together and two events apart, and a right key with
#      a wrong value; at least 40 must match some events and not all. At least
#      40 of the replays are made while the last chunk is open. The tails run
#      after it has sealed, because a tail does not return open events.
#   2. complete_through, holding_back and the status of a filtered replay of a
#      closed range are those of an unfiltered one made at the same time. Both
#      follow from the chunks that the keepers have sealed: no claim comes
#      before the late bound of its chunk has passed, by the time of the reply
#      in the player's log, and none is behind an earlier reply. Only in the
#      second in which one keeper has sealed a chunk and the other has not may
#      a reply name one keeper.
#   3. With keeper 2 stopped (state T in /proc before and after the read), a
#      filtered replay is partial, has exactly the matches of the unfiltered one
#      and at least one, lacks matches of keeper 2, claims nothing past a
#      missing one and names keeper 2. After SIGCONT it is complete.
#   4. Sixteen clients with two threads each write 300,000 events of 100 bytes,
#      the last 20,000 into archive files of a later start time. A tail with a
#      filter that matches none of them reaches the frontier. Its first call
#      returns no event and stops where the scan limit of 262,144 events puts
#      it according to the manifest. A filter for 64 marked events finds them.
#   5. While a writer adds 2,000 events, a StoryTail with a filter returns every
#      match once, some of them before the last write.
# In checks 1 and 4 every tail call also has a frontier that the sealed chunks
# explain, names keepers for their claims only, and returns no more than a page.
#
# Locking and process hygiene: this script does NOT take
# /tmp/chronolog-daemons.lock itself; callers hold it. It refuses to start
# while any ChronoLog daemon runs. On every exit path it resumes and stops the
# daemons whose conf is under its own run directory, and no others.
#
# WORK_DIR must be a Debug install: the player logs where its events came from
# with LOG_DEBUG, which other build types leave out. Without these lines the
# checks fail.
#
# SEED sets the random events and filters. It is printed.
#
# Usage: flock -w 7200 /tmp/chronolog-daemons.lock \
#        env WORK_DIR=~/chronolog-install/chronolog [SEED=<text>] \
#        [PROTOCOLS="ofi+tcp ofi+sockets"] [RUN_PARENT=<dir>] [KEEP_RUN_DIR=1] \
#        tests/integration/event_filter_test.sh

set -u

WORK_DIR="$(realpath -m "${WORK_DIR:-$HOME/chronolog-install/chronolog}")"
RUN_PARENT="$(realpath -m "${RUN_PARENT:-$(dirname "$WORK_DIR")}")"
KEEP_RUN_DIR="${KEEP_RUN_DIR:-0}"
SEED="${SEED:-20261225}"

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(realpath "$SCRIPT_DIR/../..")"
PROBE="$SCRIPT_DIR/event_filter_probe.py"
if [ -z "${PYTHON:-}" ]; then
    PYTHON="$REPO_ROOT/.spack-env/view/bin/python3"
    [ -x "$PYTHON" ] || PYTHON=python3
fi

KEEPERS=2
CHRONICLE=EventFilter

# Of each of the two writers, by phase, as name:offset:events
PHASES=(--phase archive:0:850 --phase retained:20:825 --phase open:50:825)
RETAINED_OFFSET=20
END_OFFSET=60
LEAST_SOME=40
LEAST_OPEN=40
PARTS=6

BULK_WRITERS=16
BULK_THREADS=2
BULK_COUNT=17500 # per writer, as fast as it can
BULK_LAST=1250   # per writer, at T
LIVE_EVENTS=2000
LIVE_SECS=40

LATE_SECS=20
G_CHUNK_SECS=10
# The grapher writes a window this long after its end, and a keeper chunk seals
# LATE_SECS after its end, which leaves 5 s to send it.
G_ACCEPT_SECS=25
VISIBILITY_SECS=2
SLOW_VISIBILITY_SECS=3600
# The player logs a line for each archived event it returns, about 10 MB in one
# protocol. The template keeps four files of 1 MB, so a line that a check needs
# could be gone.
PLAYER_LOG_BYTES=104857600
PROBE_MEMORY_KB=4000000
# For a client that waits until the first burst of the bulk writers is written.
GO_WAIT_SECS=150
# For a reader that waits for the checks before its own, or to release its
# story: more than all of their bounds together. It ends with the script.
READER_WAIT_SECS=900
NS=1000000000

PASS=0
FAIL=0
RUN_PASS=0
RUN_FAIL=0
RUN_ROOT=""
RUN_DIR=""
DEPLOY_DIR=""
FINISHED=0
COMPLETED=0
BG_PIDS=()
declare -A PROBE_STATUS=() # exit status by label, of the probes that ended

say() { echo "[event_filter_test $(date +%H:%M:%S)] $*"; }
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

conf_path() { echo "$DEPLOY_DIR/conf/chrono-${1%-*}-conf-${1##*-}.json"; } # $1 = keeper-1, keeper-2 or grapher-1

# The pid of a daemon of this run. It is looked up again for every signal: a
# daemon that has died leaves its pid to any other process.
daemon_pid() { # $1 as for conf_path
    local pid
    for pid in $(run_daemons); do
        [ "$(conf_of "$pid")" = "$(conf_path "$1")" ] && echo "$pid"
    done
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

resume_daemons() {
    local pid
    for pid in $(run_daemons); do kill -CONT "$pid" 2> /dev/null; done
}

kill_daemons() {
    local pid i
    resume_daemons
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
    wait
    BG_PIDS=()
}

cleanup_deploy() {
    # First of all, so that no daemon stays stopped if this script is killed
    # while it waits for probes, and no probe waits for a stopped daemon.
    resume_daemons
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
            say "probe output, daemon logs, catalog and archive kept in $RUN_ROOT"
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
# Every log line is flushed, so that a failed run has all of them although its
# daemons are killed.
new_deploy_dir() { # $1 = protocol
    DEPLOY_DIR="$RUN_DIR/deploy"
    mkdir -p "$DEPLOY_DIR/conf" && ln -s "$WORK_DIR/bin" "$DEPLOY_DIR/bin" && ln -s "$WORK_DIR/lib" "$DEPLOY_DIR/lib" &&
        jq "(.. | objects | select(has(\"protocol_conf\")) | .protocol_conf) |= \"$1\" |
            (.. | objects | select(has(\"extraction_protocol\")) | .extraction_protocol) |= \"$1\" |
            .chrono_keeper.DataStoreInternals.ingest_late_bound_secs = $LATE_SECS |
            .chrono_keeper.DataStoreInternals.archive_visibility_delay_secs = $VISIBILITY_SECS |
            .chrono_player.Monitoring.monitor.filesize = $PLAYER_LOG_BYTES |
            (.. | objects | select(has(\"flushlevel\")) | .flushlevel) |= \"debug\" |
            .chrono_grapher.DataStoreInternals.story_chunk_duration_secs = $G_CHUNK_SECS |
            .chrono_grapher.DataStoreInternals.acceptance_window_secs = $G_ACCEPT_SECS" \
            "$WORK_DIR/conf/default-chrono-conf.json" > "$DEPLOY_DIR/conf/default-chrono-conf.json" &&
        jq "(.. | objects | select(has(\"protocol_conf\")) | .protocol_conf) |= \"$1\"" \
            "$WORK_DIR/conf/default-chrono-client-conf.json" > "$DEPLOY_DIR/conf/default-chrono-client-conf.json"
}

all_daemons_run() { [ "$(run_daemons | wc -l)" -eq $((3 + KEEPERS)) ]; }

deploy() {
    "$WORK_DIR/tools/deploy/deploy_local.sh" -d -w "$DEPLOY_DIR" -k $KEEPERS -r 1 --live-tail \
        > "$RUN_DIR/deploy.out" 2>&1
    local status=$?
    sleep 1
    if [ $status -ne 0 ] || ! all_daemons_run; then
        say "the deployment returned $status, $(run_daemons | wc -l) of $((3 + KEEPERS)) daemons run; see $RUN_DIR/deploy.out"
        return 1
    fi
}

# Keeper 2 gets its own visibility delay. The deploy script generates the confs
# and starts the keepers in one step, so keeper 2 is started again. It has no
# story yet.
slow_keeper() {
    local conf i
    conf=$(conf_path keeper-2)
    signal_daemon KILL keeper-2 || return 1
    for i in $(seq 1 50); do
        [ -z "$(daemon_pid keeper-2)" ] && break
        sleep 0.1
    done
    [ -z "$(daemon_pid keeper-2)" ] || return 1
    jq ".chrono_keeper.DataStoreInternals.archive_visibility_delay_secs = $SLOW_VISIBILITY_SECS" "$conf" \
        > "$conf.new" && mv -f "$conf.new" "$conf" &&
        "$WORK_DIR/tools/deploy/deploy_local.sh" --restart-keeper 2 -w "$DEPLOY_DIR" > "$RUN_DIR/restart.out" 2>&1 &&
        all_daemons_run
}

# ------------------------------------------------------------------ probes ----
# exec_probe <seconds> <arguments>: replaces this shell, so $! of a background
# call is the timeout process, which passes SIGTERM on.
exec_probe() {
    local seconds=$1
    shift
    ulimit -v $PROBE_MEMORY_KB
    export PYTHONPATH="$WORK_DIR/lib" LD_LIBRARY_PATH="$WORK_DIR/lib"
    exec timeout -k 5 "$seconds" "$PYTHON" "$PROBE" "$@"
}

# start_probe <label> <query port> <seconds> <command> <story> <arguments>: its
# output goes to <label>.out and its pid to PROBE_PID.
start_probe() {
    local label=$1 port=$2 seconds=$3 command=$4 story=$5 conf="$RUN_DIR/client_$2.json"
    shift 5
    jq ".chrono_client.ClientQueryService.rpc.service_base_port = $port" \
        "$DEPLOY_DIR/conf/default-chrono-client-conf.json" > "$conf" || return 1
    (exec_probe "$seconds" "$command" --config "$conf" --chronicle $CHRONICLE --story "$story" --seed "$SEED" "$@") \
        > "$RUN_DIR/$label.out" 2>&1 &
    PROBE_PID=$!
    BG_PIDS+=($PROBE_PID)
}

# wait_line <label> <pid> <text> <seconds>: until the probe prints a line that
# begins with the text. Fails when it exits or takes too long.
wait_line() {
    local deadline=$((SECONDS + $4))
    while ! grep -q "^$3" "$RUN_DIR/$1.out"; do
        if ! kill -0 "$2" 2> /dev/null || [ $SECONDS -ge $deadline ]; then
            grep -q "^$3" "$RUN_DIR/$1.out" && return 0
            say "    $1: no $3 line: $(tail -1 "$RUN_DIR/$1.out")"
            return 1
        fi
        sleep 0.05
    done
}

# end_probe <label> <pid>: waits for the probe and gives its status.
end_probe() {
    local status pid left=()
    wait "$2"
    status=$?
    PROBE_STATUS[$1]=$status
    for pid in "${BG_PIDS[@]}"; do [ "$pid" = "$2" ] || left+=("$pid"); done
    BG_PIDS=("${left[@]}")
    [ $status -eq 0 ] || say "    $1 ended with $status: $(tail -1 "$RUN_DIR/$1.out")"
    return $status
}

publish() { # $1 = file, $2 = content: a probe that sees the file sees all of it
    echo "${2:-}" > "$1.new" && mv -f "$1.new" "$1"
}

# report <check> <label>: one verdict per check, from the line the probe prints.
# A pass counts when the probe also came to its end, with 0, or with 1 when
# another of its checks failed. It counts too when the probe was only late after
# it: still waiting to release its story when the scenario stopped, or ended by
# timeout (124).
report() {
    local line status=${PROBE_STATUS[$2]:-none}
    line=$(grep "^check $1: " "$RUN_DIR/$2.out")
    case "$status $line" in
        [01]" check $1: PASS: "*) ok "$PROTO: check $1: ${line#*PASS: }" ;;
        none" check $1: PASS: "* | 124" check $1: PASS: "*)
            ok "$PROTO: check $1: ${line#*PASS: } (the probe did not end after that, status $status)" ;;
        *" check $1: FAIL: "*) bad "$PROTO: check $1: ${line#*FAIL: }" ;;
        *" check $1: PASS: "*)
            bad "$PROTO: check $1 passed, but then its probe ended with $status: $(tail -1 "$RUN_DIR/$2.out")" ;;
        *) bad "$PROTO: check $1 has no result, the probe's exit status is $status: $(tail -1 "$RUN_DIR/$2.out")" ;;
    esac
}

# ------------------------------------------------------------------ checks ----
# The steps that every check needs. Returns 1 when one fails; the checks that
# have no result by then are reported as failed.
scenario() {
    local go="$RUN_DIR/go" frozen="$RUN_DIR/grapher_stopped" stopped="$RUN_DIR/keeper_stopped" w start states
    local resumed="$RUN_DIR/keeper_resumed" release="$RUN_DIR/release" archive="$DEPLOY_DIR/output"
    local keepers=() deadline compare_pid frozen_pid scan_pid live_pid follow_pid
    local main=(--ledger "$RUN_DIR/a.ledger" --ledger "$RUN_DIR/b.ledger") bulk=() bulk_pids=() writer_pids=()
    for w in $(seq 1 $KEEPERS); do
        keepers+=(--keeper "$(jq -r '.chrono_keeper.KeeperRecordingService.rpc | "\(.service_ip):\(.service_base_port)"' \
            "$(conf_path "keeper-$w")")")
    done

    # Every reader acquires its story now. A first acquire needs the grapher.
    start_probe follow 5701 $READER_WAIT_SECS follow Live --ledger "$RUN_DIR/live.ledger" --wait 200 --release "$release"
    follow_pid=$PROBE_PID
    start_probe live 5702 120 write-live Live --writer live --ledger "$RUN_DIR/live.ledger" \
        --count $LIVE_EVENTS --seconds $LIVE_SECS
    live_pid=$PROBE_PID
    for w in $(seq 1 $BULK_WRITERS); do
        start_probe "bulk_$w" $((5710 + w)) $((GO_WAIT_SECS + 60)) bulk Bulk --writer "$w" \
            --ledger "$RUN_DIR/bulk_$w.ledger" --threads $BULK_THREADS --count $BULK_COUNT --last $BULK_LAST \
            --go "$go" --wait $GO_WAIT_SECS
        bulk_pids+=($PROBE_PID)
        bulk+=(--ledger "$RUN_DIR/bulk_$w.ledger")
    done
    start_probe scan 5703 $READER_WAIT_SECS scan Bulk "${bulk[@]}" --count $((BULK_WRITERS * (BULK_COUNT + BULK_LAST))) \
        --archive "$archive" --go "$release" --late $LATE_SECS --chunk "$CHUNK_SECS" "${keepers[@]}" \
        --wait $READER_WAIT_SECS
    scan_pid=$PROBE_PID
    for w in a b; do
        start_probe "write_$w" $((5706 + ${#writer_pids[@]})) $((GO_WAIT_SECS + 120)) write Main --writer $w \
            --ledger "$RUN_DIR/$w.ledger" "${PHASES[@]}" --chunk "$CHUNK_SECS" --go "$go" --wait $GO_WAIT_SECS
        writer_pids+=($PROBE_PID)
    done
    # keepers[-1] is the address of keeper 2.
    start_probe frozen 5704 $READER_WAIT_SECS frozen Main "${main[@]}" --keeper "${keepers[-1]}" --end $END_OFFSET \
        --go "$go" --frozen "$stopped" --resumed "$resumed" --release "$release" --wait $READER_WAIT_SECS
    frozen_pid=$PROBE_PID
    start_probe compare 5705 $((GO_WAIT_SECS + 300)) compare Main "${main[@]}" "${keepers[@]}" \
        --player-log "$DEPLOY_DIR/monitor/chrono-player-1*.log" --archive "$archive" --go "$go" --frozen "$frozen" \
        --settle-by $((RETAINED_OFFSET + G_CHUNK_SECS + G_ACCEPT_SECS - 1)) --late $LATE_SECS --chunk "$CHUNK_SECS" \
        --end $END_OFFSET --least-some $LEAST_SOME --least-open $LEAST_OPEN --parts $PARTS --wait $GO_WAIT_SECS
    compare_pid=$PROBE_PID

    deadline=$((SECONDS + GO_WAIT_SECS - 30))
    for w in $(seq 1 $BULK_WRITERS); do
        wait_line "bulk_$w" "${bulk_pids[$((w - 1))]}" BURST $((deadline - SECONDS)) || return 1
    done
    # At least 1.5 s ahead, so that every client waits for it by then.
    start=$((($(date +%s) + 2 + CHUNK_SECS) / CHUNK_SECS * CHUNK_SECS))
    publish "$go" $start
    say "    time line starts at $(date -d @$start +%H:%M:%S), $(tail -1 "$RUN_DIR/bulk_1.out")"
    for w in $(seq 1 $BULK_WRITERS); do end_probe "bulk_$w" "${bulk_pids[$((w - 1))]}" || return 1; done

    wait_line compare "$compare_pid" SETTLED 90 || return 1
    stop_daemon grapher-1 || { say "    the grapher does not stop: $(thread_states grapher-1)"; return 1; }
    if [ "$(date +%s)" -ge $((start + RETAINED_OFFSET + G_CHUNK_SECS + G_ACCEPT_SECS)) ]; then
        say "    the grapher was stopped too late: it may have archived the second phase"
        return 1
    fi
    say "    $(grep ^SETTLED "$RUN_DIR/compare.out"); grapher stopped $(($(date +%s) - start)) s after the start"
    publish "$frozen" "$(daemon_pid grapher-1)" # the probe looks at its state before and after checks 1 and 2
    end_probe write_a "${writer_pids[0]}" && end_probe write_b "${writer_pids[1]}" || return 1
    end_probe compare "$compare_pid"
    grep '^seed\|^replays' "$RUN_DIR/compare.out" | while read -r w; do say "    $w"; done
    [ "$(thread_states grapher-1)" = T ] || { say "    the grapher did not stay stopped"; return 1; }

    stop_daemon keeper-2 || { say "    keeper 2 does not stop: $(thread_states keeper-2)"; return 1; }
    publish "$stopped"
    wait_line frozen "$frozen_pid" FROZEN 60 || return 1
    states=$(thread_states keeper-2)
    resume_daemon keeper-2 || { say "    keeper 2 does not go on: $(thread_states keeper-2)"; return 1; }
    say "    keeper 2: every thread in state $states after the read, in $(thread_states keeper-2) after SIGCONT"
    [ "$states" = T ] || return 1
    publish "$resumed"
    wait_line frozen "$frozen_pid" "check 3" 60 || return 1

    # The last release of a story is sent to the grapher.
    resume_daemon grapher-1 || { say "    the grapher does not go on: $(thread_states grapher-1)"; return 1; }
    publish "$release"
    end_probe frozen "$frozen_pid"
    end_probe scan "$scan_pid"
    end_probe live "$live_pid"
    end_probe follow "$follow_pid"
    return 0
}

run_protocol() {
    PROTO=$1
    PROBE_STATUS=()
    RUN_PASS=0
    RUN_FAIL=0
    RUN_DIR="$RUN_ROOT/${PROTO//[^a-z0-9]/_}"
    say "=== protocol $PROTO, seed $SEED (run dir $RUN_DIR) ==="
    mkdir -p "$RUN_DIR" && new_deploy_dir "$PROTO" || { bad "$PROTO: cannot prepare $RUN_DIR"; return; }
    deploy || { bad "$PROTO: deploy failed"; return; }
    slow_keeper || { bad "$PROTO: keeper 2 did not start again; see $RUN_DIR/restart.out"; return; }
    CHUNK_SECS=$(jq -r .chrono_keeper.DataStoreInternals.story_chunk_duration_secs "$DEPLOY_DIR/conf/chrono-keeper-conf-1.json")
    scenario || say "    the scenario stopped early"
    report 1 compare
    report 2 compare
    report 3 frozen
    report 4 scan
    report 5 follow
}

# -------------------------------------------------------------------- main ----
for tool in jq "$PYTHON"; do
    command -v "$tool" > /dev/null || { say "$tool not found"; exit 2; }
done
[ -x "$WORK_DIR/tools/deploy/deploy_local.sh" ] || { say "no install in $WORK_DIR; set WORK_DIR"; exit 2; }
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

RUN_ROOT=$(mktemp -d "$RUN_PARENT/event_filter_test.XXXXXX") ||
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
