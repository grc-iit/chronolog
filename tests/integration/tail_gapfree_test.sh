#!/bin/bash
# Integration test for range-read completeness (complete_through and
# holding_back in ReplayInfo) and for the gap-free tail (TailStory) against
# real daemons: complete_through rises
# past written events within chunk + late bound + 5 s and every event below it
# is returned once by identity; a stopped keeper stalls complete_through and
# is named with NO_ANSWER until resumed; truncated fetches from every keeper
# still report a non-zero complete_through below the last served event with
# TRUNCATED; a keeper killed after a durable ack and restarted from its WAL
# holds complete_through below the event until it answers and then replays it
# once; events stamped below a reported complete_through are refused
# CL_ERR_EVENT_TOO_LATE and never replayed; and the old vector ReplayStory
# overload matches ReplayInfo.status and events in every case. A tail reader
# with max_events 7 receives every acknowledged event exactly once and in
# event order: with writers on several processes over both keepers, with the
# grapher stopped, with a keeper stopped long enough for the grapher's W to
# pass its unsealed keeper partial chunk, across a keeper SIGKILL and WAL
# restart, across kills of the reader itself, and from the start of a story
# whose older events are only in the archive.
#
# Deployment: 1 visor, 1 grapher, 1 player and 2 keepers in one recording
# group, WAL on (deploy_local.sh --wal), in a private deploy directory under
# RUN_PARENT (default the install's parent directory, on the same filesystem
# as WORK_DIR). The install tree is only read; bin and lib link to it, and
# conf holds a patched copy of its templates. The script runs the scenario on
# both ofi+tcp and ofi+sockets (the template's protocol first, then the other;
# PROTOCOLS="..." overrides the list).
#
# Timing: story_chunk_duration_secs and ingest_late_bound_secs are left at the
# template's values and read from the generated keeper conf
# (chrono-keeper-conf-1.json), never hard-coded; the player's attempt_ms
# deadline is read from chrono-player-conf-1.json. The patch shortens
# watermark_resend_timeout_secs, shutdown_confirm_timeout_secs and grapher
# windows so post-Check-3 archival and teardown finish quickly. Replays while
# a keeper is stopped or dead wait out the player's keeper fetch deadline
# (attempt_ms) once per overload (two overloads per --replay-info call). The
# tail checks also read the grapher's story_chunk_duration_secs and
# acceptance_window_secs (chrono-grapher-conf-1.json) and the keeper's
# archive_visibility_delay_secs; a tail must pass an event within the keeper
# partial chunk duration + late bound + 5 s + two polls.
#
# Checks, per protocol (12 checks per protocol, 24 across both transports):
#   1. Normal progression: acquire StoryNormal, write accepted and durable
#      events, and poll --replay-info until complete_through rises past the
#      last event's timestamp within story_chunk_duration_secs +
#      ingest_late_bound_secs + 5 s, measured to the probe's info_returned_ns
#      (the wall clock right after the ReplayInfo call returned, an upper
#      bound on when complete_through passed the event, without the probe's
#      second call and teardown). Every acknowledged event below
#      complete_through must appear in the replay once by exact identity
#      (time, client id, index); missing events are never excused as archived
#      via a keeper's watermark.
#   2. Stopped keeper: SIGSTOP keeper 2 while StoryNormal is held. A
#      --replay-info call must return CL_ERR_PARTIAL_RESULT with
#      complete_through 0 and holding_back exactly keeper 2's ServiceId string
#      (built from its generated conf) with reason no_answer. After SIGCONT,
#      complete_through must rise past its pre-stop value with CL_SUCCESS.
#   3. Truncation on every keeper: acquire StoryTrunc, prime the player's
#      roster, SIGSTOP the grapher so W stays put and no chunk is freed, and
#      write 264,000 accepted events (> 262,144 cap) straight to each keeper
#      (528,000 total; keeper 2's senders start 1 s after keeper 1's so one
#      keeper's 262,144th event is strictly earlier than the other's). Wait
#      chunk + late bound + 3 s for every chunk to seal, then run
#      --replay-info: status CL_ERR_PARTIAL_RESULT, 524,288 events returned
#      (262,144 per keeper, told apart by client id). Each keeper's bound is
#      its last served event, so complete_through must equal the time of
#      the lower of the two (non-zero and below the last served event), and
#      holding_back must be exactly that keeper with reason truncated. Every
#      acknowledged event below complete_through is present once by
#      identity. SIGCONT the grapher afterwards.
#   4. Keeper crash and WAL recovery: acquire StoryCrash, prime the player's
#      roster, write durable events, and SIGKILL keeper 2 right after the last
#      durable ack (within 2 s and under ingest_late_bound_secs). Wait
#      chunk + late bound + 2 s so keeper 1 seals and becomes quiescent while
#      keeper 2 stays dead, then verify --replay-info reports
#      CL_ERR_PARTIAL_RESULT, complete_through below the durable events (0),
#      keeper 2 named with no_answer, and at least one durable event missing.
#      Restart keeper 2 with deploy_local.sh --restart-keeper 2 and poll
#      once a second. The restarted keeper restores its saved floor and
#      claims at once, so no restart gate is expected. On every poll, every
#      acknowledged event below
#      complete_through is in the reply once, and while keeper 2 is listed
#      as holding back for any reason but claim (no_answer, restart_gate)
#      complete_through is below the first durable event. The last poll
#      must report CL_SUCCESS, complete_through past the last durable event,
#      and every acknowledged durable event exactly once.
#   5. Late write refusal: using the complete_through just reported on
#      StoryCrash, send accepted and durable events to both keepers with
#      --send --event-time-offset stamped ~2 s below that complete_through
#      (the offset is taken again right before each of the four probes).
#      Every send must be stamped below complete_through, refused with
#      CL_ERR_EVENT_TOO_LATE, and absent from a subsequent --replay-info.
#   6. Old overload parity: in every case above (1, 2-stopped, 2-resumed,
#      3-truncated, 4-killed, 4-recovered, 5-after-late), the old vector
#      ReplayStory overload, called immediately after ReplayInfo for the same
#      range while the state is held, returns the same status as
#      ReplayInfo.status and the exact same events.
#
# Checks 7-12 run chronolog-test-durable-probe --tail: TailStory in a loop
# with max_events 7 and a 1 s poll, printing each call, each batch and each
# saved position. Writers are three client processes (durable log_event)
# and direct durable sends to each keeper whose events come in runs of 10
# sharing one time, so a batch of 7 must be cut between two events of one
# time. The analyzer (tail_analyze.py in the run directory) takes every
# batch the reader saved, in order, and checks each acknowledged identity
# exactly once, in strictly increasing event order, with each batch starting
# where the previous one ended. A batch printed but not saved before a kill
# counts only when the restarted reader starts from its end; when it starts
# from the batch's beginning the batch is dropped and must open the next
# run's events. Nothing is excused for lying below a keeper's W.
#   7. Tail: a reader on TailMain from FromStart while three client writers
#      and one sender per keeper write; each sender's runs of equal-time
#      events span ten client ids, so a page boundary inside one falls
#      between two clients. Every acknowledged event once, in order, at
#      least one cut between two clients at one time.
#   8. Grapher SIGSTOP: on TailGrapher, write, stop the grapher, write to
#      both keepers (a client writer and a direct sender on each keeper, each
#      with events acknowledged during the stop); every event written before
#      SIGCONT comes back from a call that returned while the grapher was
#      still stopped; after SIGCONT more writes; all once, in order.
#   9. Keeper SIGSTOP: on TailKeeper, write to both keepers, and once every
#      writer has exited stop keeper 2 for the merged grapher chunk duration +
#      acceptance window + 5 s while keeper 1 takes an event every 200 ms.
#      Before keeper 2 resumes, keeper 1's known_W must be past keeper 2's last
#      event, the grapher is stopped, and the archive files, read by identity,
#      hold none of keeper 2's events (they cannot change until SIGCONT). The
#      tail stalls (a call with no events, next equal to after, keeper 2 named
#      no_answer) and delivers none of keeper 2's events before SIGCONT. After
#      it, keeper 2 serves them as unconfirmed events (a late keeper partial
#      chunk below the player's W, keeper 1's known_W). The tail must deliver
#      all of them while the grapher is still stopped, so the archive cannot
#      have them and keeper 2 learns no new W; then the grapher resumes and the
#      tail has all events once. A second reader from FromTime(keeper 2's first
#      event) then receives every event at or after it once. The check reports
#      whether keeper 2 freed its late keeper partial chunk within the merged
#      grapher chunk duration + acceptance window + visibility delay + 60 s.
#      Freeing it is optional for this check (see Limits).
#  10. Keeper SIGKILL: on TailCrash, write durable events (some straight to
#      keeper 2), SIGKILL keeper 2 within 2 s of its last acknowledged send,
#      wait out a fetch deadline (a stall naming keeper 2 no_answer), restart
#      it with its WAL, which must succeed. Keeper 2's events stamped within
#      the ingest late bound before the kill (no reader and no archive could
#      have them) must come back after the restart; every acknowledged
#      durable event once, in order.
#  11. Reader kill: three readers on TailMain sharing one position file: the
#      first is killed (SIGKILL) while paused between printing its third
#      batch and saving it, the second while paused after saving its fourth,
#      the third runs until it has every event. A reader is killed only after
#      its pause marker, never with a TailStory call in flight; a missing
#      marker, or one after a page with no events, fails the check. The
#      first run's unsaved batch is checked like any other page and must
#      open the second run's events; every check 7 event once, in order.
#  12. FromStart over the archive: once neither keeper's story_range_fetch
#      returns check 7's events, start a reader from FromStart, stop the
#      grapher, write new events to TailMain; the reader must get them while
#      the grapher is stopped (only the keepers have them). Check 7's events
#      then the new ones, each once, no gap.
#
#      Writes with an uncertain outcome (no answer, durability unknown,
#      outcome unconfirmed) may show up under the full identity the writer
#      stamped; a write that never left the client or that the keeper
#      refused must never show up. Every page must also stay within the
#      frontier its call reported. A writer or reader that times out or
#      exits non-zero fails its check.
#
# Limits: in check 9, a send keeper 2 had in flight to the stopped grapher
# can hold keeper 2's send capacity for minutes after SIGCONT (seen on
# ofi+tcp, about 8.5 min), so its late keeper partial chunk may stay unfreed.
# The check reports that and does not wait for it; the second reader may get
# keeper 2's events from keeper 2 rather than from the archive.
#
# Locking and process hygiene: this script does NOT take
# /tmp/chronolog-daemons.lock itself; callers hold the lock around the script.
# Before deploying, it refuses to start if any ChronoLog daemon is already
# running (never kills other deployments), and checks again before each
# further protocol. After each protocol, whether its checks ran to the end or
# returned early, and on every exit path, the script resumes any SIGSTOP'd
# process, kills background probe process groups, stops that protocol's
# deployment, and kills only daemons matched by this install's bin path and
# that protocol's private conf directory.
#
# Usage: flock /tmp/chronolog-daemons.lock \
#        env WORK_DIR=~/chronolog-install/chronolog BUILD_DIR=~/chronolog-build/Debug \
#        [PROTOCOLS="ofi+tcp ofi+sockets"] [WAL_RESERVE_PERCENT=<n>] \
#        [RUN_PARENT=<dir on the install's filesystem>] [KEEP_RUN_DIR=1] \
#        tests/integration/tail_gapfree_test.sh

set -u

WORK_DIR="$(realpath -m "${WORK_DIR:-$HOME/chronolog-install/chronolog}")"
BUILD_DIR="$(realpath -m "${BUILD_DIR:-$HOME/chronolog-build/Debug}")"
RUN_PARENT="$(realpath -m "${RUN_PARENT:-$(dirname "$WORK_DIR")}")"
KEEP_RUN_DIR="${KEEP_RUN_DIR:-0}"
WAL_RESERVE_PERCENT="${WAL_RESERVE_PERCENT:-}"

INSTALL_TEMPLATE="$WORK_DIR/conf/default-chrono-conf.json"
INSTALL_CLIENT_CONF="$WORK_DIR/conf/default-chrono-client-conf.json"
DEPLOY="$WORK_DIR/tools/deploy/deploy_local.sh"
PROBE="$BUILD_DIR/tests/integration/keeper-wal/chronolog-test-durable-probe"
REPO_ROOT="$(realpath "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/../../")"
H5DUMP="${H5DUMP:-$REPO_ROOT/.spack-env/view/bin/h5dump}"

KEEPERS=2
CHRONICLE=TailGapFree
STORY_NORMAL=StoryNormal
STORY_TRUNC=StoryTrunc
STORY_CRASH=StoryCrash

NORMAL_EVENTS_PER_MODE=40
CRASH_EVENTS=40
TRUNC_WORKERS_PER_KEEPER=4
TRUNC_EVENTS_PER_WORKER=66000
LATE_EVENTS_PER_MODE=5
KILL_WITHIN_SECS=2
PLAYER_CAP=262144

TAIL_MAIN=TailMain
TAIL_GRAPHER=TailGrapher
TAIL_KEEPER=TailKeeper
TAIL_CRASH=TailCrash
TAIL_MAX_EVENTS=7
TAIL_POLL_MS=1000
# Allowance per TailStory call that returns a page. A call with an archive
# part waits for the player's archive reading agent, which polls its queue
# once a second, so a page takes about 1 s.
TAIL_CALL_SECS=2
TAIL_SAME_TIME=10
TAIL_WRITE_EVENTS=40
TAIL_SEND_EVENTS=30
# deadline for a check's writers to exit
TAIL_WRITER_SECS=120

G_CHUNK_SECS=10
G_ACCEPT_SECS=10
REPORT_SECS=1
RESEND_SECS=5
SHUTDOWN_CONFIRM_SECS=25
NS=1000000000

PASS=0
FAIL=0
RUN_PASS=0
RUN_FAIL=0
RUN_ROOT=""
RUN_DIR=""
DEPLOY_DIR=""
MONITOR_DIR=""
CLIENT_CONF=""
DEPLOYED=0
FINISHED=0
COMPLETED=0
STARTED=()
BG_PIDS=()
PAUSED_PIDS=()
WRITERS=()
TROUBLE=""
MY_SID=$(ps -o sid= -p $$ | tr -d ' ')

say() { echo -e "[tail_gapfree_test $(date +%H:%M:%S)] $*"; }
ok() { say "PASS: $*"; PASS=$((PASS + 1)); RUN_PASS=$((RUN_PASS + 1)); }
bad() { say "FAIL: $*"; FAIL=$((FAIL + 1)); RUN_FAIL=$((RUN_FAIL + 1)); }
now_ns() { date +%s%N; }

# ------------------------------------------------ process & daemon helpers ----
argv0() { tr '\0' '\n' < "/proc/$1/cmdline" 2> /dev/null | head -1; }
daemon_config() { tr '\0' '\n' < "/proc/$1/cmdline" 2> /dev/null | sed -n 3p; }
start_ticks() { sed 's/.*) //' "/proc/$1/stat" 2> /dev/null | awk '{ print $20 }'; }
running() {
    local state
    state=$(sed 's/.*) //' "/proc/$1/stat" 2> /dev/null | awk '{ print $1 }')
    [ -n "$state" ] && [ "$state" != Z ]
}

run_daemons() {
    [ -n "$DEPLOY_DIR" ] || return 0
    local pid
    for pid in $(pgrep -f 'chrono-(visor|keeper|grapher|player) --config'); do
        case "$(argv0 "$pid")" in
            "$WORK_DIR/bin/chrono-visor" | "$WORK_DIR/bin/chrono-keeper" | "$WORK_DIR/bin/chrono-grapher" | \
                "$WORK_DIR/bin/chrono-player") ;;
            *) continue ;;
        esac
        case "$(daemon_config "$pid")" in
            "$DEPLOY_DIR/conf/"*) echo "$pid" ;;
        esac
    done
}

any_daemons() {
    local pid
    for pid in $(pgrep -f 'chrono-(visor|keeper|grapher|player) --config'); do
        case "$(basename -- "$(argv0 "$pid")")" in
            chrono-visor | chrono-keeper | chrono-grapher | chrono-player) echo "$pid" ;;
        esac
    done
}

keeper_pid() {
    local pid
    for pid in $(run_daemons); do
        [ "$(argv0 "$pid")" = "$WORK_DIR/bin/chrono-keeper" ] || continue
        [ "$(daemon_config "$pid")" = "$DEPLOY_DIR/conf/chrono-keeper-conf-$1.json" ] && echo "$pid"
    done
}

grapher_pid() {
    local pid
    for pid in $(run_daemons); do
        [ "$(argv0 "$pid")" = "$WORK_DIR/bin/chrono-grapher" ] || continue
        [ "$(daemon_config "$pid")" = "$DEPLOY_DIR/conf/chrono-grapher-conf-1.json" ] && echo "$pid"
    done
}

record_daemons() {
    local pid entry known known_entry
    for pid in $(run_daemons); do
        entry="$pid:$(start_ticks "$pid")"
        known=0
        for known_entry in "${STARTED[@]}"; do [ "$known_entry" = "$entry" ] && known=1; done
        [ $known -eq 1 ] || STARTED+=("$entry")
    done
}

started_alive() {
    local entry n=0
    for entry in "${STARTED[@]}"; do
        [ "$(start_ticks "${entry%%:*}")" = "${entry#*:}" ] && n=$((n + 1))
    done
    echo $n
}

pause_pid() {
    kill -STOP "$1" || return 1
    PAUSED_PIDS+=("$1")
}

resume_pid() {
    local target=$1 kept=() p
    kill -CONT "$target" 2> /dev/null || true
    for p in "${PAUSED_PIDS[@]}"; do
        [ "$p" = "$target" ] || kept+=("$p")
    done
    PAUSED_PIDS=("${kept[@]}")
}

resume_all_paused() {
    local p
    for p in "${PAUSED_PIDS[@]}"; do
        kill -CONT "$p" 2> /dev/null || true
    done
    PAUSED_PIDS=()
}

kill_started() {
    local entry pid
    for entry in "${STARTED[@]}"; do
        pid=${entry%%:*}
        [ "$(start_ticks "$pid")" = "${entry#*:}" ] && kill -9 "$pid" 2> /dev/null
    done
    STARTED=()
}

reap_daemons() {
    local i
    for i in $(seq 1 20); do
        record_daemons
        kill_started
        sleep 0.5
        [ -z "$(run_daemons)" ] && return 0
    done
    return 1
}

bg() {
    local saved pending=""
    saved=$(trap -p INT TERM)
    trap 'pending=INT' INT
    trap 'pending=TERM' TERM
    set -m
    { set +m; trap - INT TERM; "$@"; } &
    BG_PID=$!
    set +m
    BG_PIDS+=($BG_PID)
    eval "$saved"
    [ -z "$pending" ] || kill -s "$pending" $$
}

live_groups() {
    ps -eo pgid=,sid=,stat= | awk -v s="$MY_SID" -v list=" ${BG_PIDS[*]} " \
        '$2 == s && $3 !~ /^Z/ && index(list, " " $1 " ") { print $1 }' | sort -u
}

kill_probes() {
    local group left i
    [ ${#BG_PIDS[@]} -eq 0 ] && return 0
    for i in $(seq 1 50); do
        left=$(live_groups)
        [ -z "$left" ] && break
        for group in $left; do kill -TERM -- "-$group" 2> /dev/null; done
        sleep 0.1
    done
    for i in $(seq 1 20); do
        left=$(live_groups)
        [ -z "$left" ] && break
        for group in $left; do kill -KILL -- "-$group" 2> /dev/null; done
        sleep 0.1
    done
    left=$(live_groups)
    for group in "${BG_PIDS[@]}"; do running "$group" || wait "$group" 2> /dev/null; done
    BG_PIDS=()
    [ -z "$left" ] && return 0
    say "probe process groups still have processes after SIGKILL: $(echo $left)"
    return 1
}

cleanup_deploy() {
    local status=0 pid
    resume_all_paused
    kill_probes || status=1
    if [ $DEPLOYED -eq 1 ]; then
        record_daemons
        "$DEPLOY" -s -w "$DEPLOY_DIR" > "$RUN_DIR/stop.out" 2>&1 || true
        DEPLOYED=0
    fi
    if ! reap_daemons; then
        say "daemons of this run still run after the exit path killed them:"
        for pid in $(run_daemons); do echo "    $pid $(argv0 "$pid")"; done
        status=1
    fi
    return $status
}

finish() {
    trap '' INT TERM
    [ "${FINISHED:-0}" -eq 0 ] || return 0
    FINISHED=1
    local clean=1
    cd / || true
    cleanup_deploy || clean=0
    if [ -n "$RUN_ROOT" ]; then
        if [ $clean -eq 1 ] && [ $FAIL -eq 0 ] && [ "${COMPLETED:-0}" -eq 1 ] && [ "$KEEP_RUN_DIR" != 1 ]; then
            rm -rf -- "$RUN_ROOT"
        else
            say "probe output, daemon logs, catalog, archive and WAL kept in $RUN_ROOT"
        fi
    fi
    [ $clean -eq 1 ] || exit 1
}

on_signal() { # $1 = exit status: 130 for SIGINT, 143 for SIGTERM
    trap '' INT TERM
    finish
    exit "$1"
}

# ---------------------------------------------------- conf & probe helpers ----
patch_filter() {
    local proto=$1 reserve=""
    [ -n "$WAL_RESERVE_PERCENT" ] && reserve=".chrono_keeper.WAL.reserve_percent = $WAL_RESERVE_PERCENT |"
    echo "(.. | objects | select(has(\"protocol_conf\")) | .protocol_conf) |= \"$proto\" |
        (.. | objects | select(has(\"extraction_protocol\")) | .extraction_protocol) |= \"$proto\" |
        .chrono_keeper.DataStoreInternals.watermark_resend_timeout_secs = $RESEND_SECS |
        .chrono_keeper.DataStoreInternals.shutdown_confirm_timeout_secs = $SHUTDOWN_CONFIRM_SECS |
        .chrono_keeper.DataStoreInternals.live_tail_read = false |
        $reserve
        .chrono_grapher.DataStoreInternals.story_chunk_duration_secs = $G_CHUNK_SECS |
        .chrono_grapher.DataStoreInternals.acceptance_window_secs = $G_ACCEPT_SECS |
        .chrono_grapher.DataStoreInternals.watermark_report_interval_secs = $REPORT_SECS"
}

client_template_filter() {
    local proto=$1 log_dir=$2
    echo "(.. | objects | select(has(\"protocol_conf\")) | .protocol_conf) |= \"$proto\" |
        .chrono_client.Monitoring.monitor.file = \"$log_dir/chrono-client.log\""
}

client_conf() { # $1 = label, $2 = query port
    jq ".chrono_client.ClientQueryService.rpc.service_base_port = $2" "$CLIENT_CONF" > "$RUN_DIR/$1_client_conf.json" ||
        { say "$1 client conf patch failed"; exit 2; }
}

keeper_field() { # $1 = keeper index, $2 = field under KeeperRecordingService.rpc
    jq -r ".chrono_keeper.KeeperRecordingService.rpc.$2" "$DEPLOY_DIR/conf/chrono-keeper-conf-$1.json"
}

keeper_service_id() { # $1 = keeper index -> "ServiceId{protocol:ip:port:provider}"
    printf 'ServiceId{%s:%s:%s:%s}' \
        "$(keeper_field "$1" protocol_conf)" \
        "$(keeper_field "$1" service_ip)" \
        "$(keeper_field "$1" service_base_port)" \
        "$(keeper_field "$1" service_provider_id)"
}

keeper_args() { # $1 = keeper index
    echo "--keeper-protocol $(keeper_field "$1" protocol_conf) --keeper-ip $(keeper_field "$1" service_ip)" \
        "--keeper-port $(keeper_field "$1" service_base_port) --keeper-provider $(keeper_field "$1" service_provider_id)"
}

hold_story() { # $1 = label, $2 = story, $3 = query port
    client_conf "hold_$1" "$3"
    touch "$RUN_DIR/stop_$1"
    rm -f "$RUN_DIR/release_$1"
    bg "$PROBE" --config "$RUN_DIR/hold_$1_client_conf.json" --chronicle "$CHRONICLE" --story "$2" --loop \
        --stop-file "$RUN_DIR/stop_$1" --release-file "$RUN_DIR/release_$1" > "$RUN_DIR/hold_$1.out" 2>&1
    local deadline=$((SECONDS + 30))
    while [ $SECONDS -lt $deadline ]; do
        grep -q '^ACQUIRED ' "$RUN_DIR/hold_$1.out" && break
        sleep 0.1
    done
    grep -q '^ACQUIRED CL_SUCCESS' "$RUN_DIR/hold_$1.out" ||
        { say "could not acquire $2 ($1): $(cat "$RUN_DIR/hold_$1.out")"; return 1; }
}

release_story() { # $1 = label
    touch "$RUN_DIR/release_$1"
    local deadline=$((SECONDS + 20))
    while [ $SECONDS -lt $deadline ]; do
        grep -q '^RELEASED$' "$RUN_DIR/hold_$1.out" 2> /dev/null && return 0
        sleep 0.1
    done
    say "warning: holder $1 did not print RELEASED within 20s"
    return 0
}

# replay_info <story> <label> <start_ns> <end_ns> [query_port]
# Runs --replay-info; stdout JSON goes to $RUN_DIR/<label>.json, stderr to $RUN_DIR/<label>.err.
replay_info() {
    local story=$1 label=$2 rstart=$3 rend=$4 qport=${5:-5585}
    client_conf "replay_$label" "$qport"
    "$PROBE" --config "$RUN_DIR/replay_${label}_client_conf.json" --chronicle "$CHRONICLE" --story "$story" \
        --replay-info --range-start "$rstart" --range-end "$rend" \
        > "$RUN_DIR/$label.json" 2> "$RUN_DIR/$label.err" || true
}

# probe_trouble <label>... -> names each <label>.json that is missing, empty or
# not JSON, with the path of the probe's stderr; used when an analyzer prints
# nothing because it could not read its input.
probe_trouble() {
    local label out=""
    for label in "$@"; do
        python3 -I -c 'import json, sys; json.load(open(sys.argv[1]))' "$RUN_DIR/$label.json" 2> /dev/null ||
            out+="$label.json missing or not JSON (probe stderr in $RUN_DIR/$label.err); "
    done
    echo "${out:-analyzer printed nothing}"
}

json_field() { # $1 = json file, $2 = python expression using `d`
    python3 -I -c "import json, sys; d = json.load(open(sys.argv[1])); print($2)" "$1" 2> /dev/null
}

# ------------------------------------------------------------ tail helpers ----
# The tail checks' analyzer, written into RUN_ROOT once and imported by each
# check. It reads the --tail reader's output (START, CALL, BATCH, E, SAVED,
# PAUSED, END lines) of one or more runs of a reader, in order.
#
# Every batch is first checked on its own, whether it counts or not: it
# matches the CALL line before it, holds at most max_events events in
# strictly increasing order inside (after, next], and stays within that
# call's frontier. Which batches count: a batch with its SAVED line counts. Only a run's last
# batch can lack one (the reader saves before its next call), when the run
# was killed. The next run's START then decides: START equal to the batch's
# after means the position file still held the old position, so the batch is
# dropped and must come again as the start of the next run's events; START
# equal to its next means the file was renamed before the kill, so the batch
# counts. Any other START, a missing restart, or a batch that does not
# continue from the last counted position is a failure. Every identity in the
# counted batches is then checked once: strictly increasing in event order
# (which also rules out a repeat), every acknowledged event present, and no
# event that no writer sent. Nothing is excused because it lies below a
# keeper's watermark.
write_analyzer() {
    echo "MAX_EVENTS = $TAIL_MAX_EVENTS" > "$RUN_ROOT/tail_analyze.py"
    cat >> "$RUN_ROOT/tail_analyze.py" << 'PY'
import sys


def pos_key(text):
    parts = text.split(":")
    if len(parts) == 2 and parts[1] == "-":
        return (int(parts[0]), 0, 0, 0)
    t, c, i = parts
    return (int(t), 1, int(c), int(i))


def ev_key(e):
    return (e[0], 1, e[1], e[2])


def pos_text(k):
    return f"{k[0]}:-" if k[1] == 0 else f"{k[0]}:{k[2]}:{k[3]}"


def load_ids(path):
    out = set()
    try:
        with open(path) as f:
            for line in f:
                p = line.split()
                if len(p) == 3:
                    out.add(tuple(int(x) for x in p))
    except OSError:
        pass
    return out


def load_maybe(*paths):
    """Writes whose outcome is not known, each by its full identity: only a
    write that may have reached a keeper, with the time it was stamped."""
    out = set()
    for path in paths:
        out |= load_ids(path)
    return out


def acked_in(path):
    """Identities a keeper acknowledged in one writer's output: the "t c i"
    lines of --write and the SENT CL_SUCCESS lines of --send."""
    out = set()
    try:
        with open(path, errors="replace") as f:
            for line in f:
                p = line.split()
                if len(p) == 3 and all(x.isdigit() for x in p):
                    out.add(tuple(int(x) for x in p))
                elif len(p) >= 5 and p[0] == "SENT" and p[1] == "CL_SUCCESS":
                    out.add((int(p[2]), int(p[3]), int(p[4])))
    except OSError:
        pass
    return out


def parse_run(path):
    run = {"path": path, "start": None, "start_src": None, "batches": [], "calls": [], "end": None,
           "paused": None, "paused_saved": None, "bad": []}
    cur = None
    last_call = None
    last_wall = 0
    try:
        f = open(path, errors="replace")
    except OSError:
        run["bad"].append("no output")
        return run
    with f:
        for raw in f:
            p = raw.split()
            if not p:
                continue
            tag = p[0]
            try:
                if tag == "START":
                    if len(p) == 3:
                        run["start"], run["start_src"] = pos_key(p[1]), p[2]
                    else:
                        run["bad"].append(raw.strip())
                elif tag == "CALL" and len(p) == 9:
                    hb = [] if p[8] == "-" else [tuple(h.rsplit("|", 1)) for h in p[8].split(",")]
                    call = {"wall": int(p[1]), "ret": int(p[2]), "status": p[3], "n": int(p[4]),
                            "after": pos_key(p[5]), "next": pos_key(p[6]), "frontier": int(p[7]), "hb": hb}
                    run["calls"].append(call)
                    last_call = call
                    # an event is delivered when the call that carries it returns
                    last_wall = call["ret"]
                elif tag == "BATCH" and len(p) == 5:
                    # a batch is the page of the CALL line just before it
                    cur = {"seq": int(p[1]), "n": int(p[2]), "after": pos_key(p[3]), "next": pos_key(p[4]),
                           "events": [], "saved": False, "wall": last_wall, "call": last_call}
                    last_call = None
                    run["batches"].append(cur)
                elif tag == "E" and len(p) == 4 and cur is not None:
                    cur["events"].append((int(p[1]), int(p[2]), int(p[3])))
                elif tag == "SAVED" and len(p) == 3:
                    if cur is not None and cur["seq"] == int(p[1]) and pos_key(p[2]) == cur["next"]:
                        cur["saved"] = True
                    else:
                        run["bad"].append(raw.strip())
                elif tag in ("PAUSED", "PAUSED_SAVED") and len(p) == 2:
                    # which batch the reader paused after, and what it held
                    run["paused" if tag == "PAUSED" else "paused_saved"] = {
                        "k": int(p[1]), "seq": cur["seq"] if cur else None,
                        "n": len(cur["events"]) if cur else 0, "saved": bool(cur and cur["saved"])}
                elif tag == "END":
                    run["end"] = p[1:]
            except ValueError:
                run["bad"].append(raw.strip())
    return run


def page_problems(b):
    """What is wrong with one page on its own, counted or not: it must match
    the CALL line that returned it, hold at most max_events events in strictly
    increasing event order inside (after, next], and stay within the frontier
    that call reported. TailInfo carries only the story bound's time, so next
    must not pass that time. The bound covers its own time only when it is a
    truncated keeper's last served event (a claim covers only times below
    it), so an event at that time, or a next with an identity at it, needs a
    keeper holding back with reason truncated."""
    out = []
    c, ev, nxt = b["call"], b["events"], b["next"]
    if c is None:
        return ["no CALL line before it"]
    if c["status"] != "CL_SUCCESS" or (c["n"], c["after"], c["next"]) != (b["n"], b["after"], nxt):
        out.append("does not match its CALL line")
    if b["n"] != len(ev):
        out.append(f"lists {len(ev)} of {b['n']} events")
    if len(ev) > MAX_EVENTS:
        out.append(f"has {len(ev)} events, more than max_events {MAX_EVENTS}")
    if not nxt > b["after"]:
        out.append(f"next {pos_text(nxt)} not past its after")
    keys = [ev_key(e) for e in ev]
    if any(not x < y for x, y in zip(keys, keys[1:])):
        out.append("events not in strictly increasing event order")
    if keys and not (b["after"] < keys[0] and keys[-1] <= nxt):
        out.append("an event outside (after, next]")
    f = c["frontier"]
    if nxt[0] > f:
        out.append(f"next {pos_text(nxt)} past frontier {f}")
    inclusive = any(r == "truncated" for _, r in c["hb"])
    if nxt[0] == f and nxt[1] == 1 and not inclusive:
        out.append(f"next {pos_text(nxt)} at frontier {f}, which no truncated keeper holds back")
    beyond = [e for e in ev if e[0] > f or (e[0] == f and not inclusive)]
    if beyond:
        out.append(f"event {beyond[0]} not below frontier {f}")
    return out


def stream(paths, initial=(0, 0, 0, 0)):
    """The counted batches of the runs in `paths`, in order, with every
    problem found in how they chain."""
    runs = [parse_run(p) for p in paths]
    problems, counted, dropped = [], [], []
    run_events = []  # counted events of each run, for the refetch check
    cursor = initial
    for ri, run in enumerate(runs):
        name = f"run {ri + 1}"
        problems += [f"{name}: bad line '{b}'" for b in run["bad"]]
        if run["start"] is None:
            problems.append(f"{name}: no START")
            run_events.append([])
            break
        if run["start"] != cursor:
            problems.append(f"{name}: START {pos_text(run['start'])} is not the last saved position {pos_text(cursor)}")
            cursor = run["start"]
        mine = []
        for c in run["calls"]:
            if c["n"] > MAX_EVENTS:
                problems.append(f"{name}: a call returned {c['n']} events, more than max_events {MAX_EVENTS}")
            if c["status"] != "CL_SUCCESS" and c["n"] != 0:
                problems.append(f"{name}: a call with {c['status']} returned {c['n']} events")
        for bi, b in enumerate(run["batches"]):
            # every page is checked before deciding whether it counts, the
            # unsaved one a restart drops included
            problems += [f"{name}: batch {b['seq']}: {m}" for m in page_problems(b)]
            if not b["saved"]:
                if bi != len(run["batches"]) - 1:
                    problems.append(f"{name}: batch {b['seq']} not saved but not the last")
                    continue
                if ri + 1 >= len(runs):
                    problems.append(f"{name}: last batch {b['seq']} not saved and no restart")
                    continue
                nstart = runs[ri + 1]["start"]
                if nstart == b["after"]:
                    dropped.append((ri, b))
                    continue
                if nstart != b["next"]:
                    problems.append(f"{name}: unsaved batch {b['seq']}: restart at "
                                    f"{pos_text(nstart) if nstart else None}, neither its after nor its next")
                    continue
            if b["after"] != cursor:
                problems.append(f"{name}: batch {b['seq']} starts at {pos_text(b['after'])}, "
                                f"not at {pos_text(cursor)}")
            counted.append(b)
            mine += b["events"]
            cursor = b["next"]
        run_events.append(mine)
    refetch_bad = 0
    for ri, b in dropped:
        later = run_events[ri + 1] if ri + 1 < len(run_events) else []
        if later[:len(b["events"])] != b["events"]:
            refetch_bad += 1
            problems.append(f"run {ri + 1}: dropped batch {b['seq']} does not start the restarted run's events")
    events = [e for b in counted for e in b["events"]]
    wall = {}
    for b in counted:
        for e in b["events"]:
            wall.setdefault(e, b["wall"])
    return {"runs": runs, "problems": problems, "counted": counted, "dropped": dropped, "events": events,
            "wall": wall, "refetch_bad": refetch_bad}


def equal_time_cuts(counted):
    """Batches cut between two events of one time (next is the batch's last
    event and the next counted event has the same time), and how many of
    those cuts fall between two clients."""
    n = clients = 0
    flat = [(b, e) for b in counted for e in b["events"]]
    for i in range(len(flat) - 1):
        b, e = flat[i]
        nb, ne = flat[i + 1]
        if nb is not b and b["next"] == ev_key(e) and ne[0] == e[0]:
            n += 1
            clients += ne[1] != e[1]
    return n, clients


def verify(paths, acked, maybe=frozenset(), initial=(0, 0, 0, 0), end="stop_file"):
    """Every acknowledged identity once and in order in the counted batches,
    nothing no writer may have stored, and the last run ended with `end`."""
    s = stream(paths, initial)
    ev = s["events"]
    seen = set(ev)
    dups = len(ev) - len(seen)
    disorder = sum(1 for a, b in zip(ev, ev[1:]) if not ev_key(a) < ev_key(b))
    missing = acked - seen
    unexpected = seen - acked - maybe
    calls = [c for r in s["runs"] for c in r["calls"]]
    errors = sum(1 for c in calls if c["status"] not in ("CL_SUCCESS", "CL_ERR_RPC_CAPACITY"))
    lat = [s["wall"][e] - e[0] for e in acked & seen if s["wall"].get(e)]
    cuts, client_cuts = equal_time_cuts(s["counted"])
    last_end = s["runs"][-1]["end"] if s["runs"] else None
    end_ok = end is None or (bool(last_end) and last_end[0] == end)
    if not end_ok:
        s["problems"].append(f"last run ended {' '.join(last_end) if last_end else 'with no END line'}, not {end}")
    s.update(dups=dups, disorder=disorder, missing=missing, unexpected=unexpected, calls=calls, errors=errors,
             max_latency=(max(lat) / 1e9 if lat else 0.0), cuts=cuts, client_cuts=client_cuts)
    s["ok"] = not s["problems"] and dups == 0 and disorder == 0 and not missing and not unexpected and bool(acked)
    s["msg"] = (f"acked={len(acked)}, delivered={len(ev)}, missing={len(missing)}, dups={dups}, "
                f"out_of_order={disorder}, unexpected={len(unexpected)}, batches={len(s['counted'])}, "
                f"calls={len(calls)}, errors={errors}, equal_time_cuts={cuts} ({client_cuts} between clients), "
                f"max_delivery={s['max_latency']:.1f}s" +
                (f", problems={s['problems'][:3]}" if s["problems"] else ""))
    return s


def stalls(calls, keeper, t0, t1):
    """Successful calls made in [t0, t1) that returned nothing, left next at
    after, and named `keeper` with no_answer."""
    return [c for c in calls if t0 <= c["wall"] < t1 and c["status"] == "CL_SUCCESS" and c["n"] == 0 and
            c["next"] == c["after"] and (keeper, "no_answer") in c["hb"]]


if __name__ == "__main__":
    if sys.argv[1] == "present":
        # present <acked ids> <reader output>...: acknowledged identities seen
        # in any E line so far, and how many there are
        acked = load_ids(sys.argv[2])
        seen = set()
        for path in sys.argv[3:]:
            try:
                with open(path, errors="replace") as f:
                    for line in f:
                        p = line.split()
                        if len(p) == 4 and p[0] == "E" and all(x.isdigit() for x in p[1:]):
                            seen.add((int(p[1]), int(p[2]), int(p[3])))
            except OSError:
                pass
        print(len(acked & seen), len(acked))
    elif sys.argv[1] == "fetch":
        # fetch <ids> <FETCH line fields...>: how many of the identities the
        # reply holds, its event count and known_W
        ids = load_ids(sys.argv[2])
        f = sys.argv[3:]
        if len(f) != 9 or f[0] != "FETCH":
            print(0, len(ids), -1, -1)
        else:
            got = set()
            if f[4] != "-":
                for x in f[4].split(","):
                    t, c, i = x.split(":")
                    got.add((int(t), int(c), int(i)))
            print(len(ids & got), len(ids), f[3], f[6])
PY
}

# start_reader <label> <story> <query port> <position file> [probe args...]
# Starts a --tail reader in the background (output $RUN_DIR/<label>.out) and
# waits for its START line; READER_PID is its process group.
start_reader() {
    local label=$1 story=$2 qport=$3 pos=$4
    shift 4
    client_conf "$label" "$qport"
    bg "$PROBE" --config "$RUN_DIR/${label}_client_conf.json" --chronicle "$CHRONICLE" --story "$story" \
        --tail --position-file "$pos" --max-events "$TAIL_MAX_EVENTS" --poll-ms "$TAIL_POLL_MS" "$@" \
        > "$RUN_DIR/$label.out" 2>&1
    READER_PID=$BG_PID
    local deadline=$((SECONDS + 30))
    while [ $SECONDS -lt $deadline ]; do
        grep -q '^START [0-9]' "$RUN_DIR/$label.out" && return 0
        running "$READER_PID" || break
        sleep 0.1
    done
    say "reader $label did not start: $(head -5 "$RUN_DIR/$label.out")"
    return 1
}

# trouble <message>: a writer or reader of the running check timed out or
# failed. Each check clears TROUBLE first and fails when it is not empty.
trouble() {
    say "$*"
    TROUBLE="${TROUBLE:+$TROUBLE; }$*"
}

# wait_reader_end <label> <pid> <secs>: waits up to <secs> for the reader to
# exit, release its story and disconnect; fails, with the reason in
# READER_END, when it had to be killed, exited non-zero or printed no END.
wait_reader_end() {
    local deadline=$((SECONDS + $3)) status
    READER_END=""
    while [ $SECONDS -lt $deadline ] && running "$2"; do sleep 0.2; done
    if running "$2"; then
        kill -KILL -- "-$2" 2> /dev/null
        wait "$2" 2> /dev/null
        READER_END="still running after ${3}s: killed"
        return 1
    fi
    wait "$2" 2> /dev/null
    status=$?
    if [ $status -ne 0 ]; then
        READER_END="exited $status"
    elif ! grep -q '^END ' "$RUN_DIR/$1.out"; then
        READER_END="printed no END"
    fi
    [ -z "$READER_END" ]
}

# stop_reader <label> <pid> <stop file>: one TailStory call may wait out a
# stopped keeper's fetch deadline, so allow two of them and a poll
stop_reader() {
    touch "$3"
    wait_reader_end "$1" "$2" $((2 * attempt_secs + 2 * TAIL_POLL_MS / 1000 + 15)) ||
        trouble "reader $1 $READER_END"
}

# wait_marker <label> <regex> <secs>: waits for a line of the reader's output
# to match; fails when the reader exits or the time runs out
wait_marker() {
    local deadline=$((SECONDS + $3))
    while [ $SECONDS -lt $deadline ]; do
        grep -qE "$2" "$RUN_DIR/$1.out" && return 0
        running "$READER_PID" || break
        sleep 0.1
    done
    grep -qE "$2" "$RUN_DIR/$1.out"
}

# kill_reader <pid>: SIGKILL the reader's process group and reap it
kill_reader() {
    kill -KILL -- "-$1" 2> /dev/null
    wait "$1" 2> /dev/null
}

# tail_write <label> <story> <query port> <n>: a client writer in the
# background (durable writes through AcquireStory and log_event); it exits
# non-zero unless a keeper acknowledged every event
tail_write() {
    client_conf "$1" "$3"
    bg "$PROBE" --config "$RUN_DIR/$1_client_conf.json" --chronicle "$CHRONICLE" --story "$2" \
        --write "$4" --mode durable > "$RUN_DIR/$1.out" 2>&1
    WRITERS+=("$1:$BG_PID")
}

# wait_writers <secs>: waits up to <secs> in all for every writer started
# since the last call, kills the process group of one still running, and
# reports through trouble each one that had to be killed or exited non-zero
wait_writers() {
    local deadline=$((SECONDS + $1)) entry label pid status rc=0
    for entry in "${WRITERS[@]}"; do
        label=${entry%%:*}
        pid=${entry#*:}
        while [ $SECONDS -lt $deadline ] && running "$pid"; do sleep 0.2; done
        if running "$pid"; then
            kill -KILL -- "-$pid" 2> /dev/null
            wait "$pid" 2> /dev/null
            trouble "writer $label still running after ${1}s: killed"
            rc=1
            continue
        fi
        wait "$pid" 2> /dev/null
        status=$?
        if [ $status -ne 0 ]; then
            trouble "writer $label exited $status"
            rc=1
        fi
    done
    WRITERS=()
    return $rc
}

# tail_send <label> <story> <keeper> <client id> <n> [probe args...]: durable
# events straight to one keeper in the background, each run of
# TAIL_SAME_TIME sharing one time
tail_send() {
    local label=$1 story=$2 k=$3 cid=$4 n=$5 kargs
    shift 5
    kargs=$(keeper_args "$k")
    # shellcheck disable=SC2086
    bg "$PROBE" --chronicle "$CHRONICLE" --story "$story" --send "$n" --mode durable --client-id "$cid" \
        --same-time "$TAIL_SAME_TIME" $kargs "$@" > "$RUN_DIR/$label.out" 2>&1
    WRITERS+=("$label:$BG_PID")
}

# acked_ids <writer outputs...>: "<time> <client id> <index>" of every event a
# keeper acknowledged, from --write ("t c i") and --send ("SENT CL_SUCCESS")
acked_ids() {
    cat "$@" 2> /dev/null |
        awk '/^[0-9]+ [0-9]+ [0-9]+$/ { print; next } $1 == "SENT" && $2 == "CL_SUCCESS" { print $3, $4, $5 }' |
        sort -u
}

# maybe_ids <writer outputs...>: "<time> <client id> <index>" of each write
# that may have reached a keeper without an answer that settles it: an
# UNCERTAIN line of --write (the client returned the time it stamped), and a
# SENT line of --send with no answer or an answer that says the event may be
# stored. A write that never left the client, or that a keeper refused
# (CL_ERR_EVENT_TOO_LATE and every other error), is not listed: the reader
# must never see it. An UNCERTAIN line whose index the probe could not tell
# ("-") is not listed either, so such an event, if stored, fails the check.
TAIL_UNCERTAIN='^(NO_ANSWER|CL_ERR_DURABILITY_UNKNOWN|CL_ERR_OUTCOME_UNCONFIRMED|CL_ERR_UNKNOWN)$'
maybe_ids() {
    cat "$@" 2> /dev/null |
        awk -v re="$TAIL_UNCERTAIN" '$1 == "UNCERTAIN" && NF == 5 && $5 ~ /^[0-9]+$/ { print $3, $4, $5 }
            $1 == "SENT" && $2 ~ re { print $3, $4, $5 }' | sort -u
}

# archive_ids <story>: "<time> <client id> <index>" of every event in the
# story's archive files; prints ARCHIVE_UNREADABLE when h5dump fails on one
archive_ids() {
    local f
    for f in "$DEPLOY_DIR/output/$CHRONICLE/$1"/*.h5; do
        [ -f "$f" ] || continue
        "$H5DUMP" -d /story_chunks/data.vlen_bytes "$f" 2> /dev/null || echo ARCHIVE_UNREADABLE
    done | awk '/^ARCHIVE_UNREADABLE$/ { print; next }
                /^ *\([0-9]+\): \{/ { n = 1; next }
                n >= 1 && n <= 4 { gsub(/[ ,]/, ""); v[n] = $0; n++
                                   if(n == 5) { print v[2], v[3], v[4]; n = 0 } }' | sort -u
}

# wait_delivered <acked ids> <seconds> <reader outputs...>: waits until every
# identity in <acked ids> is in an E line, for <seconds> plus
# TAIL_CALL_SECS per page of TAIL_MAX_EVENTS events
wait_delivered() {
    local ids=$1 deadline got want
    want=$(wc -l < "$ids")
    deadline=$((SECONDS + $2 + (want / TAIL_MAX_EVENTS + 1) * TAIL_CALL_SECS))
    shift 2
    while :; do
        read -r got want <<< "$(python3 -I "$RUN_ROOT/tail_analyze.py" present "$ids" "$@")"
        [ "${want:-0}" -gt 0 ] && [ "$got" = "$want" ] && return 0
        [ $SECONDS -ge "$deadline" ] && return 1
        sleep 0.5
    done
}

# fetch_once <keeper> <story> <start ns> <end ns>: one story_range_fetch to
# the keeper, its FETCH line (empty when the probe printed none); the probe
# runs for about a second
fetch_once() {
    local kargs
    kargs=$(keeper_args "$1")
    # shellcheck disable=SC2086
    "$PROBE" --chronicle "$CHRONICLE" --story "$2" --fetch-watch --range-start "$3" --range-end "$4" \
        --until-ns $(($(now_ns) + NS)) --interval-ms 1000 $kargs 2> /dev/null | grep '^FETCH ' | head -1
}

# fetch_has <ids file> <FETCH line>: "<ids held> <ids> <events> <known_W>"
fetch_has() {
    # shellcheck disable=SC2086
    python3 -I "$RUN_ROOT/tail_analyze.py" fetch "$1" $2
}

# --------------------------------------------------------- tail checks ----
# run_tail_checks runs checks 7-12 on the deployment run_scenario set up; it
# reads run_scenario's locals (chunk_secs, late_secs, attempt_secs, k1_id,
# k2_id). Each check reports PASS or FAIL and the next one still runs.
run_tail_checks() {
    local proto=$1
    local g_chunk_secs g_accept_secs visibility_secs poll_secs
    g_chunk_secs=$(jq -r '.chrono_grapher.DataStoreInternals.story_chunk_duration_secs' "$DEPLOY_DIR/conf/chrono-grapher-conf-1.json")
    g_accept_secs=$(jq -r '.chrono_grapher.DataStoreInternals.acceptance_window_secs' "$DEPLOY_DIR/conf/chrono-grapher-conf-1.json")
    visibility_secs=$(jq -r '.chrono_keeper.DataStoreInternals.archive_visibility_delay_secs' "$DEPLOY_DIR/conf/chrono-keeper-conf-1.json")
    poll_secs=$(((TAIL_POLL_MS + 999) / 1000))
    # the time a tail needs to pass an event: keeper partial chunk duration +
    # late bound + 5 s, as complete_through in check 1, plus two polls
    local deliver_secs=$((chunk_secs + late_secs + 5 + 2 * poll_secs))
    say "$proto: tail checks: max_events=$TAIL_MAX_EVENTS, poll ${TAIL_POLL_MS}ms; grapher conf story_chunk_duration_secs=${g_chunk_secs}, acceptance_window_secs=${g_accept_secs}; keeper archive_visibility_delay_secs=${visibility_secs}"

    local ok_flag msg p
    WRITERS=()
    # -------------------------------------------------------------- check 7 ----
    local c7_start=$SECONDS
    TROUBLE=""
    say "$proto: check 7 (tail delivers every acknowledged event once, in event order)"
    if start_reader tail7 "$TAIL_MAIN" 5601 "$RUN_DIR/tail7.pos" --stop-file "$RUN_DIR/stop_tail7"; then
        local r7=$READER_PID
        tail_write t7_w1 "$TAIL_MAIN" 5602 "$TAIL_WRITE_EVENTS"
        tail_write t7_w2 "$TAIL_MAIN" 5603 "$TAIL_WRITE_EVENTS"
        tail_write t7_w3 "$TAIL_MAIN" 5604 "$TAIL_WRITE_EVENTS"
        # each run of equal-time events spans TAIL_SAME_TIME clients, so a
        # page boundary inside one falls between two clients at one time
        tail_send t7_s1 "$TAIL_MAIN" 1 7100 "$TAIL_SEND_EVENTS" --client-cycle "$TAIL_SAME_TIME"
        tail_send t7_s2 "$TAIL_MAIN" 2 7200 "$TAIL_SEND_EVENTS" --client-cycle "$TAIL_SAME_TIME"
        wait_writers "$TAIL_WRITER_SECS"
        acked_ids "$RUN_DIR"/t7_*.out > "$RUN_DIR/tail7_acked.ids"
        maybe_ids "$RUN_DIR"/t7_*.out > "$RUN_DIR/tail7_maybe.ids"
        wait_delivered "$RUN_DIR/tail7_acked.ids" "$deliver_secs" "$RUN_DIR/tail7.out"
        stop_reader tail7 "$r7" "$RUN_DIR/stop_tail7"
        read -r ok_flag msg <<< "$(python3 -I - "$RUN_ROOT" "$RUN_DIR" "$((3 * TAIL_WRITE_EVENTS + 2 * TAIL_SEND_EVENTS))" \
            "$((3 + 2 * TAIL_SAME_TIME))" "$TROUBLE" << 'PY'
import sys
sys.path.insert(0, sys.argv[1])
import tail_analyze as ta
d, want, want_writers, trouble = sys.argv[2], int(sys.argv[3]), int(sys.argv[4]), sys.argv[5]
acked = ta.load_ids(f"{d}/tail7_acked.ids")
s = ta.verify([f"{d}/tail7.out"], acked, ta.load_maybe(f"{d}/tail7_maybe.ids"))
writers = {e[1] for e in acked}
good = s["ok"] and len(acked) == want and s["client_cuts"] >= 1 and len(writers) == want_writers and not trouble
print(1 if good else 0, f"writers={len(writers)}, {s['msg']}" + (f", trouble: {trouble}" if trouble else ""))
PY
)"
        [ -n "${msg:-}" ] || msg="analyzer printed nothing"
        if [ "${ok_flag:-0}" -eq 1 ]; then
            ok "$proto: check 7 (tail exactly once, $((SECONDS - c7_start))s): $msg"
        else
            bad "$proto: check 7 (tail exactly once, $((SECONDS - c7_start))s): $msg"
        fi
    else
        bad "$proto: check 7: reader did not start"
    fi

    # -------------------------------------------------------------- check 8 ----
    local c8_start=$SECONDS
    TROUBLE=""
    say "$proto: check 8 (grapher SIGSTOP: the tail keeps up from the keepers, then continues after SIGCONT)"
    local gp ab8_ok=0
    gp=$(grapher_pid)
    if [ -z "$gp" ]; then
        bad "$proto: check 8: grapher pid not found"
    elif start_reader tail8 "$TAIL_GRAPHER" 5611 "$RUN_DIR/tail8.pos" --stop-file "$RUN_DIR/stop_tail8"; then
        local r8=$READER_PID
        tail_write t8a_w1 "$TAIL_GRAPHER" 5612 "$TAIL_WRITE_EVENTS"
        tail_send t8a_s1 "$TAIL_GRAPHER" 1 8001 "$TAIL_SEND_EVENTS"
        wait_writers "$TAIL_WRITER_SECS"
        pause_pid "$gp"
        local stop8_ns
        stop8_ns=$(now_ns)
        # a client writer and a direct sender on each keeper while it is stopped
        tail_write t8b_w1 "$TAIL_GRAPHER" 5613 "$TAIL_WRITE_EVENTS"
        tail_send t8b_s1 "$TAIL_GRAPHER" 1 8002 "$TAIL_SEND_EVENTS"
        tail_send t8b_s2 "$TAIL_GRAPHER" 2 8003 "$TAIL_SEND_EVENTS"
        wait_writers "$TAIL_WRITER_SECS"
        acked_ids "$RUN_DIR"/t8a_*.out "$RUN_DIR"/t8b_*.out > "$RUN_DIR/tail8_ab.ids"
        # the grapher stays stopped until the tail has every event written
        # before and during the stop, or the deadline passes
        wait_delivered "$RUN_DIR/tail8_ab.ids" "$deliver_secs" "$RUN_DIR/tail8.out" && ab8_ok=1
        local cont8_ns grapher_state
        grapher_state=$(sed 's/.*) //' "/proc/$gp/stat" 2> /dev/null | awk '{ print $1 }')
        cont8_ns=$(now_ns)
        resume_pid "$gp"
        local stopped8_secs=$(((cont8_ns - stop8_ns) / NS))
        tail_write t8c_w1 "$TAIL_GRAPHER" 5614 "$TAIL_WRITE_EVENTS"
        tail_send t8c_s1 "$TAIL_GRAPHER" 2 8004 "$TAIL_SEND_EVENTS"
        wait_writers "$TAIL_WRITER_SECS"
        acked_ids "$RUN_DIR"/t8?_*.out > "$RUN_DIR/tail8_acked.ids"
        maybe_ids "$RUN_DIR"/t8?_*.out > "$RUN_DIR/tail8_maybe.ids"
        wait_delivered "$RUN_DIR/tail8_acked.ids" "$deliver_secs" "$RUN_DIR/tail8.out"
        stop_reader tail8 "$r8" "$RUN_DIR/stop_tail8"
        read -r ok_flag msg <<< "$(python3 -I - "$RUN_ROOT" "$RUN_DIR" "$cont8_ns" "$stopped8_secs" "${grapher_state:-?}" \
            "$ab8_ok" "$TROUBLE" << 'PY'
import sys
sys.path.insert(0, sys.argv[1])
import tail_analyze as ta
d, cont_ns, stopped_s, state, ab_ok = sys.argv[2], int(sys.argv[3]), int(sys.argv[4]), sys.argv[5], int(sys.argv[6])
trouble = sys.argv[7]
acked = ta.load_ids(f"{d}/tail8_acked.ids")
ab = ta.load_ids(f"{d}/tail8_ab.ids")
s = ta.verify([f"{d}/tail8.out"], acked, ta.load_maybe(f"{d}/tail8_maybe.ids"))
# every writer that ran while the grapher was stopped (the client writer and
# the direct sender on each keeper) had events acknowledged then
during = {w: len(ta.acked_in(f"{d}/t8b_{w}.out")) for w in ("w1", "s1", "s2")}
# every event written before SIGCONT came back from a call that returned
# while the grapher was still stopped
late = [e for e in ab if s["wall"].get(e, cont_ns) >= cont_ns]
after = len(acked - ab)
good = (s["ok"] and ab_ok == 1 and state == "T" and not late and after > 0 and all(during.values()) and
        not trouble)
print(1 if good else 0, f"grapher_state_at_sigcont={state}, stopped={stopped_s}s, acked_while_stopped="
      f"{'/'.join(f'{w}:{n}' for w, n in during.items())}, before_sigcont={len(ab) - len(late)}/{len(ab)}"
      f" (wait {'met' if ab_ok else 'timed out'}), after_sigcont={after}, {s['msg']}" +
      (f", trouble: {trouble}" if trouble else ""))
PY
)"
        [ -n "${msg:-}" ] || msg="analyzer printed nothing"
        if [ "${ok_flag:-0}" -eq 1 ]; then
            ok "$proto: check 8 (grapher SIGSTOP, $((SECONDS - c8_start))s): $msg"
        else
            bad "$proto: check 8 (grapher SIGSTOP, $((SECONDS - c8_start))s): $msg"
        fi
    else
        bad "$proto: check 8: reader did not start"
    fi

    # -------------------------------------------------------------- check 9 ----
    local c9_start=$SECONDS
    TROUBLE=""
    # The grapher seals a merged grapher chunk acceptance_window_secs after its
    # end. Stopping keeper 2 for that chunk duration + acceptance window + 5 s
    # lets W pass every event in keeper 2's unsealed keeper partial chunks.
    local stop9_secs=$((g_chunk_secs + g_accept_secs + 5))
    say "$proto: check 9 (keeper 2 SIGSTOP for ${stop9_secs}s: the tail stalls naming it, then catches up through its late chunk before the archive has it)"
    local k2p gp9
    k2p=$(keeper_pid 2)
    gp9=$(grapher_pid)
    if [ -z "$k2p" ] || [ -z "$gp9" ]; then
        bad "$proto: check 9: keeper 2 or grapher pid not found"
    elif start_reader tail9 "$TAIL_KEEPER" 5621 "$RUN_DIR/tail9.pos" --stop-file "$RUN_DIR/stop_tail9"; then
        local r9=$READER_PID
        tail_write t9a_w1 "$TAIL_KEEPER" 5622 "$TAIL_WRITE_EVENTS"
        tail_send t9a_s1 "$TAIL_KEEPER" 1 9001 "$TAIL_SEND_EVENTS"
        tail_send t9a_k2 "$TAIL_KEEPER" 2 9002 "$TAIL_SEND_EVENTS"
        # every writer has exited before keeper 2 stops
        wait_writers "$TAIL_WRITER_SECS"
        pause_pid "$k2p"
        local stop9_ns cont9_ns
        stop9_ns=$(now_ns)
        acked_ids "$RUN_DIR/t9a_k2.out" > "$RUN_DIR/tail9_k2.ids"
        local k2_first k2_last
        k2_first=$(awk '{ print $1 }' "$RUN_DIR/tail9_k2.ids" | sort -n | head -1)
        k2_last=$(awk '{ print $1 }' "$RUN_DIR/tail9_k2.ids" | sort -n | tail -1)
        # keeper 1 keeps taking events for the whole stop
        tail_send t9b_s1 "$TAIL_KEEPER" 1 9003 $((stop9_secs * 5 + 50)) --interval-ms 200 \
            --until-ns $((stop9_ns + stop9_secs * NS))
        sleep "$stop9_secs"
        # keeper 1's known_W must be past keeper 2's last held event before
        # keeper 2 resumes; wait up to 20 s more for it
        local w1_line w1 deadline9=$((SECONDS + 20))
        while :; do
            w1_line=$(fetch_once 1 "$TAIL_KEEPER" "${k2_first:-1}" $((${k2_last:-1} + 1)))
            w1=$(echo "$w1_line" | awk '{ print $7 }')
            [ -n "$w1" ] && [ "$w1" -gt "${k2_last:-0}" ] 2> /dev/null && break
            [ $SECONDS -ge $deadline9 ] && break
            sleep 1
        done
        wait_writers "$TAIL_WRITER_SECS"
        # The grapher stops before keeper 2 resumes, so the late keeper partial
        # chunk cannot reach the archive and keeper 2 learns no new W: it
        # serves those events as unconfirmed, and the player's W (the highest
        # keeper's known_W, keeper 1's) is already past them. With the grapher
        # stopped the archive files cannot change, so reading them now, by
        # identity, shows whether keeper 2 shipped any of its events before it
        # stopped; none may be there. The reader can then only get them from
        # keeper 2's unconfirmed events below W.
        local arch9_dir="$DEPLOY_DIR/output/$CHRONICLE/$TAIL_KEEPER" arch9_before arch9_after
        pause_pid "$gp9"
        arch9_before=$(find "$arch9_dir" -type f 2> /dev/null | wc -l)
        archive_ids "$TAIL_KEEPER" > "$RUN_DIR/tail9_archive_at_resume.ids"
        cont9_ns=$(now_ns)
        resume_pid "$k2p"
        local k2_line k2_held=0 k2_w=0 late_seen=0 late_secs_seen=-1 deadline=$((SECONDS + 20)) held_n want_n ev_n
        while [ $SECONDS -lt $deadline ]; do
            k2_line=$(fetch_once 2 "$TAIL_KEEPER" "${k2_first:-1}" $((${k2_last:-1} + 1)))
            read -r held_n want_n ev_n k2_w <<< "$(fetch_has "$RUN_DIR/tail9_k2.ids" "$k2_line")"
            if [ "${want_n:-0}" -gt 0 ] && [ "$held_n" = "$want_n" ]; then
                late_seen=1
                late_secs_seen=$((($(now_ns) - cont9_ns) / NS))
                break
            fi
            sleep 0.5
        done
        local k2_9_ok=0 gstate9 gcont9_ns
        wait_delivered "$RUN_DIR/tail9_k2.ids" $((deliver_secs + 2 * attempt_secs)) "$RUN_DIR/tail9.out" && k2_9_ok=1
        arch9_after=$(find "$arch9_dir" -type f 2> /dev/null | wc -l)
        gstate9=$(sed 's/.*) //' "/proc/$gp9/stat" 2> /dev/null | awk '{ print $1 }')
        gcont9_ns=$(now_ns)
        resume_pid "$gp9"
        acked_ids "$RUN_DIR"/t9?_*.out > "$RUN_DIR/tail9_acked.ids"
        maybe_ids "$RUN_DIR"/t9?_*.out > "$RUN_DIR/tail9_maybe.ids"
        wait_delivered "$RUN_DIR/tail9_acked.ids" $((deliver_secs + 2 * attempt_secs)) "$RUN_DIR/tail9.out"
        local caught9_secs=$((($(now_ns) - cont9_ns) / NS))
        stop_reader tail9 "$r9" "$RUN_DIR/stop_tail9"
        # Give keeper 2 one sealing and visibility cycle to free the late
        # keeper partial chunk, then read the story again from before
        # keeper 2's events. The freeing is reported, not required (see
        # Limits in the header): the reread is correct whether keeper 2
        # or the archive serves them.
        local freed=0 freed_secs=-1 free_wait=$((g_chunk_secs + g_accept_secs + visibility_secs + 60))
        deadline=$((SECONDS + free_wait))
        while [ $SECONDS -lt $deadline ]; do
            k2_line=$(fetch_once 2 "$TAIL_KEEPER" "${k2_first:-1}" $((${k2_last:-1} + 1)))
            read -r held_n want_n ev_n k2_w <<< "$(fetch_has "$RUN_DIR/tail9_k2.ids" "$k2_line")"
            if [ "${ev_n:--1}" = 0 ]; then
                freed=1
                freed_secs=$((($(now_ns) - cont9_ns) / NS))
                break
            fi
            sleep 1
        done
        echo "${k2_first:-0} 0 0 0" > "$RUN_DIR/tail9b.pos"
        # bash compares the nanosecond times exactly (awk would round them)
        local t c i
        while read -r t c i; do
            [ "$t" -ge "${k2_first:-0}" ] && echo "$t $c $i"
        done < "$RUN_DIR/tail9_acked.ids" > "$RUN_DIR/tail9b_acked.ids"
        if start_reader tail9b "$TAIL_KEEPER" 5623 "$RUN_DIR/tail9b.pos" --stop-file "$RUN_DIR/stop_tail9b"; then
            local r9b=$READER_PID
            wait_delivered "$RUN_DIR/tail9b_acked.ids" "$deliver_secs" "$RUN_DIR/tail9b.out"
            stop_reader tail9b "$r9b" "$RUN_DIR/stop_tail9b"
        fi
        read -r ok_flag msg <<< "$(python3 -I - "$RUN_ROOT" "$RUN_DIR" "$stop9_ns" "$cont9_ns" "$k2_id" \
            "${k2_first:-0}" "${w1:-0}" "${k2_last:-0}" "$late_seen" "$late_secs_seen" "$caught9_secs" \
            "$freed" "$freed_secs" "$free_wait" "$k2_9_ok" "$gcont9_ns" "${gstate9:-?}" "${arch9_before:-0}" "${arch9_after:-0}" \
            "${k2_w:-0}" "$TROUBLE" << 'PY'
import sys
sys.path.insert(0, sys.argv[1])
import tail_analyze as ta
d = sys.argv[2]
stop_ns, cont_ns, k2_id, k2_first = int(sys.argv[3]), int(sys.argv[4]), sys.argv[5], int(sys.argv[6])
w1, k2_last = int(sys.argv[7] or 0), int(sys.argv[8])
late_seen, late_s, caught_s, freed, freed_s, free_wait, k2_ok, gcont_ns = (int(x) for x in sys.argv[9:17])
gstate, arch_before, arch_after, k2_w = sys.argv[17], int(sys.argv[18]), int(sys.argv[19]), int(sys.argv[20] or 0)
trouble = sys.argv[21]
acked = ta.load_ids(f"{d}/tail9_acked.ids")
k2 = ta.load_ids(f"{d}/tail9_k2.ids")
# the archive read with the grapher stopped, before keeper 2 resumed
with open(f"{d}/tail9_archive_at_resume.ids") as f:
    arch_lines = f.read().split("\n")
arch_readable = "ARCHIVE_UNREADABLE" not in arch_lines
in_archive = k2 & ta.load_ids(f"{d}/tail9_archive_at_resume.ids")
maybe = ta.load_maybe(f"{d}/tail9_maybe.ids")
s = ta.verify([f"{d}/tail9.out"], acked, maybe)
st = ta.stalls(s["calls"], k2_id, stop_ns, cont_ns)
# nothing keeper 2 held came back from a call that returned before it resumed
early = [e for e in k2 if s["wall"].get(e, cont_ns) < cont_ns]
# and all of it came back while the grapher, stopped before keeper 2 resumed,
# could not have archived it
before_archive = [e for e in k2 if e in s["wall"] and s["wall"][e] < gcont_ns]
b_acked = ta.load_ids(f"{d}/tail9b_acked.ids")
sb = ta.verify([f"{d}/tail9b.out"], b_acked, maybe, initial=(k2_first, 0, 0, 0))
good = (s["ok"] and len(st) >= 1 and not early and w1 > k2_last and late_seen == 1 and k2_ok == 1 and
        len(before_archive) == len(k2) > 0 and gstate == "T" and arch_after == arch_before and sb["ok"]
        and arch_readable and not in_archive and not trouble)
# reported only: a held send capacity can delay the freeing for minutes
freed_msg = (f"freed its late chunk {freed_s}s after SIGCONT" if freed == 1 else
             f"not freed within {free_wait}s: keeper send capacity held, see the limits")
print(1 if good else 0,
      f"k2_in_archive_before_resume={len(in_archive)}/{len(k2)} (archive {'read' if arch_readable else 'UNREADABLE'}), "
      f"stall_calls={len(st)} naming keeper 2 no_answer, keeper1_known_W_past_k2_last={(w1 - k2_last) / 1e9:.1f}s, "
      f"keeper 2 serving all its events={late_seen} ({late_s}s after SIGCONT; its own known_W "
      f"{'past' if k2_w > k2_last else 'below'} them), "
      f"k2_delivered_while_grapher_stopped={len(before_archive)}/{len(k2)} (grapher state {gstate}, archive files "
      f"{arch_before}->{arch_after}), caught_up={caught_s}s after SIGCONT, k2_events_before_sigcont={len(early)}; "
      f"tail: {s['msg']}; keeper 2 {freed_msg}, reread from before it: {sb['msg']}" +
      (f"; trouble: {trouble}" if trouble else ""))
PY
)"
        [ -n "${msg:-}" ] || msg="analyzer printed nothing"
        if [ "${ok_flag:-0}" -eq 1 ]; then
            ok "$proto: check 9 (keeper SIGSTOP stall and late chunk, $((SECONDS - c9_start))s): $msg"
        else
            bad "$proto: check 9 (keeper SIGSTOP stall and late chunk, $((SECONDS - c9_start))s): $msg"
        fi
    else
        bad "$proto: check 9: reader did not start"
    fi

    # ------------------------------------------------------------- check 10 ----
    local c10_start=$SECONDS
    TROUBLE=""
    say "$proto: check 10 (keeper 2 SIGKILL after durable acks, WAL restart: every durable event delivered once)"
    if start_reader tail10 "$TAIL_CRASH" 5631 "$RUN_DIR/tail10.pos" --stop-file "$RUN_DIR/stop_tail10"; then
        local r10=$READER_PID
        tail_write t10_w1 "$TAIL_CRASH" 5632 "$TAIL_WRITE_EVENTS"
        tail_send t10_s1 "$TAIL_CRASH" 1 10001 "$TAIL_SEND_EVENTS"
        tail_send t10_k2 "$TAIL_CRASH" 2 10002 "$TAIL_SEND_EVENTS"
        wait_writers "$TAIL_WRITER_SECS"
        k2p=$(keeper_pid 2)
        local kill10_ns restart10_ns gap10_ms=-1 restart10_ok=0
        if [ -z "$k2p" ]; then
            bad "$proto: check 10: keeper 2 not running before SIGKILL"
            kill_reader "$r10"
        else
            kill -9 "$k2p"
            kill10_ns=$(now_ns)
            local last_k2_sent
            last_k2_sent=$(awk '$1 == "SENT" && $2 == "CL_SUCCESS" { print $7 }' "$RUN_DIR/t10_k2.out" | sort -n | tail -1)
            gap10_ms=$(((kill10_ns - ${last_k2_sent:-0}) / 1000000))
            for p in $(seq 1 50); do kill -0 "$k2p" 2> /dev/null || break; sleep 0.1; done
            # long enough for at least one tail call to wait out keeper 2's deadline
            sleep $((attempt_secs + 2 * poll_secs + 2))
            restart10_ns=$(now_ns)
            if "$DEPLOY" --restart-keeper 2 -w "$DEPLOY_DIR" > "$RUN_DIR/restart_k2_tail.out" 2>&1; then
                restart10_ok=1
            else
                say "$proto: check 10: --restart-keeper 2 failed: $(tail -3 "$RUN_DIR/restart_k2_tail.out")"
            fi
            record_daemons
            [ -n "$(keeper_pid 2)" ] || restart10_ok=0
            acked_ids "$RUN_DIR"/t10_*.out > "$RUN_DIR/tail10_acked.ids"
            acked_ids "$RUN_DIR/t10_k2.out" > "$RUN_DIR/tail10_k2.ids"
            maybe_ids "$RUN_DIR"/t10_*.out > "$RUN_DIR/tail10_maybe.ids"
            wait_delivered "$RUN_DIR/tail10_acked.ids" $((deliver_secs + 2 * attempt_secs + 10)) "$RUN_DIR/tail10.out"
            local caught10_secs=$((($(now_ns) - restart10_ns) / NS))
            stop_reader tail10 "$r10" "$RUN_DIR/stop_tail10"
            read -r ok_flag msg <<< "$(python3 -I - "$RUN_ROOT" "$RUN_DIR" "$kill10_ns" "$restart10_ns" "$k2_id" \
                "$gap10_ms" "$caught10_secs" "$restart10_ok" "$late_secs" "$TROUBLE" << 'PY'
import sys
sys.path.insert(0, sys.argv[1])
import tail_analyze as ta
d, kill_ns, restart_ns, k2_id, gap_ms, caught_s = (sys.argv[2], int(sys.argv[3]), int(sys.argv[4]), sys.argv[5],
                                                   int(sys.argv[6]), int(sys.argv[7]))
restart_ok, late_s, trouble = int(sys.argv[8]), int(sys.argv[9]), sys.argv[10]
acked = ta.load_ids(f"{d}/tail10_acked.ids")
k2 = ta.load_ids(f"{d}/tail10_k2.ids")
s = ta.verify([f"{d}/tail10.out"], acked, ta.load_maybe(f"{d}/tail10_maybe.ids"))
st = ta.stalls(s["calls"], k2_id, kill_ns, restart_ns)
# Keeper 2's events stamped within the ingest late bound before the kill:
# the frontier had not passed them (so no reader had them) and keeper 2 had
# not sealed their chunk (so the archive did not), so only its WAL held them.
# Each must come back from a call that returned after the restart began.
wal_only = {e for e in k2 if e[0] > kill_ns - late_s * 10**9}
after_restart = {e for e in wal_only if s["wall"].get(e, 0) >= restart_ns}
good = (s["ok"] and restart_ok == 1 and len(st) >= 1 and len(wal_only) > 0 and after_restart == wal_only and
        0 <= gap_ms < 2000 and not trouble)
print(1 if good else 0, f"restart_ok={restart_ok}, kill_gap={gap_ms}ms after keeper 2's last acknowledged send, "
      f"stall_calls={len(st)} naming keeper 2 no_answer, keeper 2 events={len(k2)}, only in its WAL at the kill="
      f"{len(wal_only)} (delivered after the restart: {len(after_restart)}), caught_up={caught_s}s after restart; "
      f"{s['msg']}" + (f"; trouble: {trouble}" if trouble else ""))
PY
)"
            [ -n "${msg:-}" ] || msg="analyzer printed nothing"
            if [ "${ok_flag:-0}" -eq 1 ]; then
                ok "$proto: check 10 (keeper SIGKILL and WAL restart, $((SECONDS - c10_start))s): $msg"
            else
                bad "$proto: check 10 (keeper SIGKILL and WAL restart, $((SECONDS - c10_start))s): $msg"
            fi
        fi
    else
        bad "$proto: check 10: reader did not start"
    fi

    # ------------------------------------------------------------- check 11 ----
    local c11_start=$SECONDS
    TROUBLE=""
    say "$proto: check 11 (reader killed between printing a batch and saving it, then after saving one; restarted from its saved position)"
    # A reader is killed only once it printed its pause marker, so never with
    # a TailStory call in flight; without the marker it is stopped and the
    # check fails.
    local flow11=""
    if ! start_reader tail11a "$TAIL_MAIN" 5641 "$RUN_DIR/tail11.pos" --pause-before-save 3 \
        --stop-file "$RUN_DIR/stop_tail11a"; then
        flow11="reader A did not start"
    elif ! wait_marker tail11a '^PAUSED 3$' "$deliver_secs"; then
        flow11="reader A printed no PAUSED 3 in ${deliver_secs}s"
        stop_reader tail11a "$READER_PID" "$RUN_DIR/stop_tail11a"
    else
        kill_reader "$READER_PID"
        if ! start_reader tail11b "$TAIL_MAIN" 5642 "$RUN_DIR/tail11.pos" --pause-after-save 4 \
            --stop-file "$RUN_DIR/stop_tail11b"; then
            flow11="reader B did not start"
        elif ! wait_marker tail11b '^PAUSED_SAVED 4$' "$deliver_secs"; then
            flow11="reader B printed no PAUSED_SAVED 4 in ${deliver_secs}s"
            stop_reader tail11b "$READER_PID" "$RUN_DIR/stop_tail11b"
        else
            kill_reader "$READER_PID"
            if start_reader tail11c "$TAIL_MAIN" 5643 "$RUN_DIR/tail11.pos" --stop-file "$RUN_DIR/stop_tail11"; then
                local r11=$READER_PID
                wait_delivered "$RUN_DIR/tail7_acked.ids" "$deliver_secs" "$RUN_DIR"/tail11?.out
                stop_reader tail11c "$r11" "$RUN_DIR/stop_tail11"
            else
                flow11="reader C did not start"
            fi
        fi
    fi
    if [ -n "$flow11" ]; then
        bad "$proto: check 11 (reader kill and resume, $((SECONDS - c11_start))s): $flow11"
    else
        read -r ok_flag msg <<< "$(python3 -I - "$RUN_ROOT" "$RUN_DIR" "$TROUBLE" << 'PY'
import sys
sys.path.insert(0, sys.argv[1])
import tail_analyze as ta
d, trouble = sys.argv[2], sys.argv[3]
acked = ta.load_ids(f"{d}/tail7_acked.ids")
paths = [f"{d}/tail11{x}.out" for x in "abc"]
s = ta.verify(paths, acked, ta.load_maybe(f"{d}/tail7_maybe.ids"))
runs = s["runs"]
# each pause marker follows the page it names, and that page has events, so
# the kill falls after a real page: before saving it (A), after saving it (B)
pa, pb = runs[0]["paused"], runs[1]["paused_saved"]
paused = (bool(pa) and (pa["k"], pa["seq"]) == (3, 3) and pa["n"] > 0 and not pa["saved"] and
          bool(pb) and (pb["k"], pb["seq"]) == (4, 4) and pb["n"] > 0 and pb["saved"])
first_dropped = any(ri == 0 and b["seq"] == 3 for ri, b in s["dropped"])
ends = [r["end"][0] if r["end"] else "killed" for r in runs]
good = (s["ok"] and paused and first_dropped and s["refetch_bad"] == 0 and ends[:2] == ["killed", "killed"] and
        not trouble)
print(1 if good else 0, f"runs={ends}, starts={[r['start_src'] for r in runs]}, paused after pages of "
      f"{pa['n'] if pa else '-'} and {pb['n'] if pb else '-'} events, dropped_batches="
      f"{[(ri + 1, b['seq'], len(b['events'])) for ri, b in s['dropped']]} (each the start of the next run's events: "
      f"{s['refetch_bad'] == 0}), {s['msg']}" + (f", trouble: {trouble}" if trouble else ""))
PY
)"
        [ -n "${msg:-}" ] || msg="analyzer printed nothing"
        if [ "${ok_flag:-0}" -eq 1 ]; then
            ok "$proto: check 11 (reader kill and resume, $((SECONDS - c11_start))s): $msg"
        else
            bad "$proto: check 11 (reader kill and resume, $((SECONDS - c11_start))s): $msg"
        fi
    fi

    # ------------------------------------------------------------- check 12 ----
    local c12_start=$SECONDS
    TROUBLE=""
    say "$proto: check 12 (FromStart over archived events, then hot ones the archive cannot have, no gap)"
    local old_first old_last line1 line2 n1 n2 archived=0
    old_first=$(awk '{ print $1 }' "$RUN_DIR/tail7_acked.ids" | sort -n | head -1)
    old_last=$(awk '{ print $1 }' "$RUN_DIR/tail7_acked.ids" | sort -n | tail -1)
    # both keepers must have freed check 7's events, so only the archive has them
    local deadline12=$((SECONDS + g_chunk_secs + g_accept_secs + visibility_secs + 60))
    while [ $SECONDS -lt $deadline12 ]; do
        line1=$(fetch_once 1 "$TAIL_MAIN" "${old_first:-1}" $((${old_last:-1} + 1)))
        line2=$(fetch_once 2 "$TAIL_MAIN" "${old_first:-1}" $((${old_last:-1} + 1)))
        n1=$(echo "$line1" | awk '{ print $4 }')
        n2=$(echo "$line2" | awk '{ print $4 }')
        if [ "$n1" = 0 ] && [ "$n2" = 0 ]; then
            archived=1
            break
        fi
        sleep 1
    done
    local archived_wait=$((SECONDS - c12_start)) gp12
    gp12=$(grapher_pid)
    if [ -z "$gp12" ]; then
        bad "$proto: check 12: grapher pid not found"
    elif start_reader tail12 "$TAIL_MAIN" 5651 "$RUN_DIR/tail12.pos" --stop-file "$RUN_DIR/stop_tail12"; then
        local r12=$READER_PID new12_ok=0 gstate12 gcont12_ns
        # the grapher stays stopped from before the new writes until the reader
        # has them, so the reader can only get them from the keepers
        pause_pid "$gp12"
        tail_write t12_w1 "$TAIL_MAIN" 5652 "$TAIL_WRITE_EVENTS"
        tail_send t12_s1 "$TAIL_MAIN" 2 12001 "$TAIL_SEND_EVENTS"
        wait_writers "$TAIL_WRITER_SECS"
        acked_ids "$RUN_DIR"/t12_*.out > "$RUN_DIR/tail12_new.ids"
        sort -u "$RUN_DIR/tail7_acked.ids" "$RUN_DIR/tail12_new.ids" > "$RUN_DIR/tail12_acked.ids"
        maybe_ids "$RUN_DIR"/t12_*.out > "$RUN_DIR/tail12_maybe.ids"
        wait_delivered "$RUN_DIR/tail12_acked.ids" "$deliver_secs" "$RUN_DIR/tail12.out" && new12_ok=1
        gstate12=$(sed 's/.*) //' "/proc/$gp12/stat" 2> /dev/null | awk '{ print $1 }')
        gcont12_ns=$(now_ns)
        resume_pid "$gp12"
        stop_reader tail12 "$r12" "$RUN_DIR/stop_tail12"
        read -r ok_flag msg <<< "$(python3 -I - "$RUN_ROOT" "$RUN_DIR" "$archived" "$archived_wait" "$new12_ok" \
            "$gcont12_ns" "${gstate12:-?}" "$TROUBLE" << 'PY'
import sys
sys.path.insert(0, sys.argv[1])
import tail_analyze as ta
d, archived, waited, new_ok, gcont_ns, gstate = (sys.argv[2], int(sys.argv[3]), int(sys.argv[4]), int(sys.argv[5]),
                                                 int(sys.argv[6]), sys.argv[7])
trouble = sys.argv[8]
old = ta.load_ids(f"{d}/tail7_acked.ids")
old_maybe = ta.load_maybe(f"{d}/tail7_maybe.ids")
new = ta.load_ids(f"{d}/tail12_new.ids")
s = ta.verify([f"{d}/tail12.out"], old | new, ta.load_maybe(f"{d}/tail7_maybe.ids", f"{d}/tail12_maybe.ids"))
ev = s["events"]
# no gap at the boundary: check 7's events (acknowledged or maybe stored)
# come first, then the new ones
is_old = [e in old or e in old_maybe for e in ev]
boundary = next((i for i, o in enumerate(is_old) if not o), len(ev))
split_ok = not any(is_old[boundary:])
hot = [e for e in new if e in s["wall"] and s["wall"][e] < gcont_ns]
good = (s["ok"] and archived == 1 and len(new) > 0 and split_ok and new_ok == 1 and len(hot) == len(new) and
        gstate == "T" and not trouble)
print(1 if good else 0, f"old_events_only_in_archive={archived} (waited {waited}s), old={len(old)}, new={len(new)}, "
      f"new_delivered_while_grapher_stopped={len(hot)}/{len(new)} (grapher state {gstate}), old_then_new={split_ok}, "
      f"{s['msg']}" + (f", trouble: {trouble}" if trouble else ""))
PY
)"
        [ -n "${msg:-}" ] || msg="analyzer printed nothing"
        if [ "${ok_flag:-0}" -eq 1 ]; then
            ok "$proto: check 12 (FromStart archive then hot, $((SECONDS - c12_start))s): $msg"
        else
            bad "$proto: check 12 (FromStart archive then hot, $((SECONDS - c12_start))s): $msg"
        fi
    else
        bad "$proto: check 12: reader did not start"
    fi
}

# ------------------------------------------------------------ scenario ----
# run_scenario returns early when a step the later checks need fails; the
# main loop tears its deployment down on every return, before the next
# protocol resets the state the exit path reads.
run_scenario() {
    local proto=$1
    RUN_PASS=0
    RUN_FAIL=0
    RUN_DIR="$RUN_ROOT/${proto//[^a-z0-9]/_}"
    DEPLOY_DIR="$RUN_DIR/deploy"
    MONITOR_DIR="$DEPLOY_DIR/monitor"
    CLIENT_CONF="$DEPLOY_DIR/conf/default-chrono-client-conf.json"
    STARTED=()
    BG_PIDS=()
    PAUSED_PIDS=()
    DEPLOYED=0

    say "=== protocol $proto (run dir $RUN_DIR) ==="
    mkdir -p "$DEPLOY_DIR/conf" && ln -s "$WORK_DIR/bin" "$DEPLOY_DIR/bin" && ln -s "$WORK_DIR/lib" "$DEPLOY_DIR/lib" ||
        { bad "$proto: cannot create $DEPLOY_DIR"; return 1; }
    jq "$(patch_filter "$proto")" "$INSTALL_TEMPLATE" > "$DEPLOY_DIR/conf/default-chrono-conf.json" ||
        { bad "$proto: conf template patch failed"; return 1; }
    jq "$(client_template_filter "$proto" "$RUN_DIR")" "$INSTALL_CLIENT_CONF" > "$CLIENT_CONF" ||
        { bad "$proto: client conf template patch failed"; return 1; }

    # Check free disk space against the keeper WAL reserve + 2 segments per keeper.
    local reserve_percent reserve_min segment_bytes fs_size fs_avail fs_reserve fs_need
    reserve_percent=$(jq -r '.chrono_keeper.WAL.reserve_percent // 10' "$DEPLOY_DIR/conf/default-chrono-conf.json")
    reserve_min=$(jq -r '.chrono_keeper.WAL.reserve_min_bytes // 268435456' "$DEPLOY_DIR/conf/default-chrono-conf.json")
    segment_bytes=$(jq -r '.chrono_keeper.WAL.segment_bytes // 67108864' "$DEPLOY_DIR/conf/default-chrono-conf.json")
    read -r fs_size fs_avail <<< "$(df -B1 --output=size,avail "$DEPLOY_DIR" | tail -1)"
    fs_reserve=$((fs_size / 100 * reserve_percent + fs_size % 100 * reserve_percent / 100))
    [ "$fs_reserve" -lt "$reserve_min" ] && fs_reserve=$reserve_min
    fs_need=$((fs_reserve + 2 * KEEPERS * segment_bytes))
    if [ "$fs_avail" -le "$fs_need" ]; then
        bad "$proto: $fs_avail bytes free in $DEPLOY_DIR, need above WAL reserve $fs_reserve + $((2 * KEEPERS)) segments"
        return 1
    fi

    export FI_TCP_IFACE="${FI_TCP_IFACE:-lo}"
    say "$proto: deploying 1 visor, 1 grapher, 1 player, $KEEPERS keepers, WAL on"
    DEPLOYED=1
    local status=0
    "$DEPLOY" -d -w "$DEPLOY_DIR" -k $KEEPERS -r 1 --wal > "$RUN_DIR/deploy.out" 2>&1 || status=$?
    record_daemons
    if [ $status -ne 0 ]; then
        bad "$proto: deploy failed"
        tail -20 "$RUN_DIR/deploy.out" | sed 's/^/    /'
        return 1
    fi
    sleep 3
    record_daemons
    if [ "$(started_alive)" -lt $((3 + KEEPERS)) ]; then
        bad "$proto: expected $((3 + KEEPERS)) daemons up, $(started_alive) running"
        return 1
    fi

    # Read keeper chunk duration, late bound, and player attempt_ms from the generated confs.
    local chunk_secs late_secs attempt_ms attempt_secs k1_id k2_id
    chunk_secs=$(jq -r '.chrono_keeper.DataStoreInternals.story_chunk_duration_secs' "$DEPLOY_DIR/conf/chrono-keeper-conf-1.json")
    late_secs=$(jq -r '.chrono_keeper.DataStoreInternals.ingest_late_bound_secs' "$DEPLOY_DIR/conf/chrono-keeper-conf-1.json")
    attempt_ms=$(jq -r '.chrono_player.RpcPolicy.attempt_ms // 5000' "$DEPLOY_DIR/conf/chrono-player-conf-1.json")
    attempt_secs=$(((attempt_ms + 999) / 1000))
    k1_id=$(keeper_service_id 1)
    k2_id=$(keeper_service_id 2)
    say "$proto: keeper conf story_chunk_duration_secs=${chunk_secs}, ingest_late_bound_secs=${late_secs}; player attempt_ms=${attempt_ms}; keepers=${k1_id}, ${k2_id}"

    local range_start range_end
    range_start=$(($(now_ns) - 3600 * NS))
    range_end=$(($(now_ns) + 86400 * NS))

    # -------------------------------------------------------------- check 1 ----
    local c1_start=$SECONDS
    say "$proto: check 1 (normal progression, deadline $((chunk_secs + late_secs + 5))s)"
    hold_story normal "$STORY_NORMAL" 5581 || { bad "$proto: check 1: could not hold $STORY_NORMAL"; return 1; }
    client_conf write_normal_acc 5582
    client_conf write_normal_dur 5583
    "$PROBE" --config "$RUN_DIR/write_normal_acc_client_conf.json" --chronicle "$CHRONICLE" --story "$STORY_NORMAL" \
        --write "$NORMAL_EVENTS_PER_MODE" --mode accepted > "$RUN_DIR/write_normal_acc.out" 2>&1 || true
    "$PROBE" --config "$RUN_DIR/write_normal_dur_client_conf.json" --chronicle "$CHRONICLE" --story "$STORY_NORMAL" \
        --write "$NORMAL_EVENTS_PER_MODE" --mode durable > "$RUN_DIR/write_normal_dur.out" 2>&1 || true
    grep -E '^[0-9]+ [0-9]+ [0-9]+$' "$RUN_DIR/write_normal_acc.out" "$RUN_DIR/write_normal_dur.out" |
        awk -F: '{ print $NF }' | sort -u > "$RUN_DIR/normal_acked.ids"
    local normal_want=$((2 * NORMAL_EVENTS_PER_MODE))
    local normal_acked last_normal_ns
    normal_acked=$(wc -l < "$RUN_DIR/normal_acked.ids")
    last_normal_ns=$(awk '{ print $1 }' "$RUN_DIR/normal_acked.ids" | sort -n | tail -1)
    local rise_limit_secs=$((chunk_secs + late_secs + 5))
    local poll_deadline_ns=$((last_normal_ns + rise_limit_secs * NS))
    local passed_ns=0 ct_normal=0 poll_i=0
    while :; do
        poll_i=$((poll_i + 1))
        replay_info "$STORY_NORMAL" "replay_1" "$range_start" "$range_end" 5585
        local st ct
        st=$(json_field "$RUN_DIR/replay_1.json" 'd["status"]')
        ct=$(json_field "$RUN_DIR/replay_1.json" 'd["complete_through"]')
        if [ "$st" = "CL_SUCCESS" ] && [ -n "${ct:-}" ] && [ "$ct" -gt "${last_normal_ns:-0}" ]; then
            # the time the ReplayInfo call returned; the clock now if the
            # probe printed none
            passed_ns=$(json_field "$RUN_DIR/replay_1.json" 'd.get("info_returned_ns", 0)')
            [ "${passed_ns:-0}" -gt 0 ] 2> /dev/null || passed_ns=$(now_ns)
            ct_normal=$ct
            break
        fi
        [ "$(now_ns)" -ge $((poll_deadline_ns + 5 * NS)) ] && break
        sleep 1
    done
    local c1_msg c1_ok
    read -r c1_ok c1_msg <<< "$(python3 -I - "$RUN_DIR/replay_1.json" "$RUN_DIR/normal_acked.ids" \
        "$normal_want" "${last_normal_ns:-0}" "$passed_ns" "$rise_limit_secs" "$k1_id" "$k2_id" << 'PY'
import json, sys
d = json.load(open(sys.argv[1]))
acked = [tuple(int(x) for x in line.split()) for line in open(sys.argv[2]) if line.strip()]
want = int(sys.argv[3])
last_ns = int(sys.argv[4])
passed_ns = int(sys.argv[5])
limit_s = int(sys.argv[6])
valid_keepers = {sys.argv[7], sys.argv[8]}
NS = 1_000_000_000
ct = d["complete_through"]
events = [tuple(e) for e in d["events"]]
ev_set = set(events)
dups = len(events) - len(ev_set)
acked_below = {e for e in acked if e[0] < ct}
missing = acked_below - ev_set
unexpected = ev_set - set(acked)
hb_bad = [h for h in d["holding_back"] if h["reason"] != "claim" or h["keeper"] not in valid_keepers]
passed = (f"ct_passed_in={(passed_ns - last_ns) / NS:.2f}s (limit {limit_s}s)" if passed_ns > 0 and last_ns > 0
          else f"not passed within {limit_s} s")
good = (len(acked) == want and d["status"] == "CL_SUCCESS" and d["info_status"] == "CL_SUCCESS" and
        ct > last_ns and passed_ns > 0 and (passed_ns - last_ns) <= limit_s * NS and
        len(acked_below) == want and not missing and dups == 0 and not unexpected and
        len(d["holding_back"]) >= 1 and not hb_bad)
print(1 if good else 0,
      f"status={d['status']}, acked={len(acked)}/{want}, {passed}, "
      f"events={len(events)}, missing={len(missing)}, dups={dups}, unexpected={len(unexpected)}, "
      f"holding_back={d['holding_back']}")
PY
)"
    [ -n "${c1_msg:-}" ] || c1_msg=$(probe_trouble replay_1)
    if [ "${c1_ok:-0}" -eq 1 ]; then
        ok "$proto: check 1 (normal progression, $((SECONDS - c1_start))s): $c1_msg"
    else
        bad "$proto: check 1 (normal progression, $((SECONDS - c1_start))s): $c1_msg"
    fi

    # -------------------------------------------------------------- check 2 ----
    local c2_start=$SECONDS
    say "$proto: check 2 (keeper 2 SIGSTOP -> NO_ANSWER, SIGCONT -> rises again)"
    local k2p
    k2p=$(keeper_pid 2)
    if [ -z "$k2p" ]; then
        bad "$proto: check 2: keeper 2 pid not found"
    else
        pause_pid "$k2p"
        sleep 1
        replay_info "$STORY_NORMAL" "replay_2a" "$range_start" "$range_end" 5586
        resume_pid "$k2p"
        # Wait for complete_through to rise past ct_normal after SIGCONT.
        local c2_deadline=$((SECONDS + chunk_secs + late_secs + 2 * attempt_secs + 15))
        while [ $SECONDS -lt $c2_deadline ]; do
            replay_info "$STORY_NORMAL" "replay_2b" "$range_start" "$range_end" 5587
            local st2 ct2
            st2=$(json_field "$RUN_DIR/replay_2b.json" 'd["status"]')
            ct2=$(json_field "$RUN_DIR/replay_2b.json" 'd["complete_through"]')
            if [ "$st2" = "CL_SUCCESS" ] && [ -n "${ct2:-}" ] && [ "$ct2" -gt "$ct_normal" ]; then
                break
            fi
            sleep 1
        done
        local c2_ok c2_msg
        read -r c2_ok c2_msg <<< "$(python3 -I - "$RUN_DIR/replay_2a.json" "$RUN_DIR/replay_2b.json" \
            "$RUN_DIR/normal_acked.ids" "$ct_normal" "$k1_id" "$k2_id" << 'PY'
import json, sys
da = json.load(open(sys.argv[1]))
db = json.load(open(sys.argv[2]))
acked = {tuple(int(x) for x in line.split()) for line in open(sys.argv[3]) if line.strip()}
ct_before = int(sys.argv[4])
k1_id, k2_id = sys.argv[5], sys.argv[6]
stopped_hb_ok = da["holding_back"] == [{"keeper": k2_id, "reason": "no_answer"}]
b_no_ans = any(h["reason"] == "no_answer" for h in db["holding_back"])
ev_b = [tuple(e) for e in db["events"]]
good = (da["status"] == "CL_ERR_PARTIAL_RESULT" and da["info_status"] == "CL_ERR_PARTIAL_RESULT" and
        da["complete_through"] == 0 and stopped_hb_ok and
        db["status"] == "CL_SUCCESS" and db["info_status"] == "CL_SUCCESS" and
        db["complete_through"] > ct_before and not b_no_ans and
        len(ev_b) == len(acked) and set(ev_b) == acked)
print(1 if good else 0,
      f"stopped=(status={da['status']}, ct={da['complete_through']}, hb={da['holding_back']}), "
      f"resumed=(status={db['status']}, ct_delta={(db['complete_through'] - ct_before) / 1e9:.2f}s, "
      f"hb={db['holding_back']}, events={len(ev_b)}/{len(acked)})")
PY
)"
        [ -n "${c2_msg:-}" ] || c2_msg=$(probe_trouble replay_2a replay_2b)
        if [ "${c2_ok:-0}" -eq 1 ]; then
            ok "$proto: check 2 (SIGSTOP/SIGCONT, $((SECONDS - c2_start))s): $c2_msg"
        else
            bad "$proto: check 2 (SIGSTOP/SIGCONT, $((SECONDS - c2_start))s): $c2_msg"
        fi
    fi
    release_story normal

    # -------------------------------------------------------------- check 3 ----
    local c3_start=$SECONDS
    local trunc_per_keeper=$((TRUNC_WORKERS_PER_KEEPER * TRUNC_EVENTS_PER_WORKER))
    local trunc_total=$((KEEPERS * trunc_per_keeper))
    say "$proto: check 3 (truncation: $trunc_per_keeper events/keeper = $trunc_total total with grapher SIGSTOP'd)"
    hold_story trunc "$STORY_TRUNC" 5588 || { bad "$proto: check 3: could not hold $STORY_TRUNC"; return 1; }
    replay_info "$STORY_TRUNC" "replay_3_init" "$range_start" "$range_end" 5589
    local gp
    gp=$(grapher_pid)
    if [ -z "$gp" ]; then
        bad "$proto: check 3: grapher pid not found"
    else
        pause_pid "$gp"
        local t_write0=$SECONDS
        local sender_pids=() k w kargs cid
        for k in 1 2; do
            kargs=$(keeper_args "$k")
            if [ "$k" -eq 2 ]; then
                # Start keeper 2's writers 1 s after keeper 1's so keeper 1's
                # 262,144th event timestamp is strictly below keeper 2's.
                sleep 1
            fi
            for w in $(seq 1 $TRUNC_WORKERS_PER_KEEPER); do
                cid=$((k * 1000 + w))
                # shellcheck disable=SC2086
                bg "$PROBE" --chronicle "$CHRONICLE" --story "$STORY_TRUNC" --send "$TRUNC_EVENTS_PER_WORKER" \
                    --mode accepted --client-id "$cid" $kargs > "$RUN_DIR/trunc_send_${k}_${w}.out" 2>&1
                sender_pids+=($BG_PID)
            done
        done
        local sp
        for sp in "${sender_pids[@]}"; do wait "$sp" 2> /dev/null || true; done
        local write_secs=$((SECONDS - t_write0))
        local seal_wait=$((chunk_secs + late_secs + 3))
        say "$proto: check 3: wrote $trunc_total events in ${write_secs}s; waiting ${seal_wait}s to seal"
        sleep "$seal_wait"
        local t_rep0=$SECONDS
        replay_info "$STORY_TRUNC" "replay_3" "$range_start" "$range_end" 5590
        local rep_secs=$((SECONDS - t_rep0))
        resume_pid "$gp"
        local c3_ok c3_msg
        read -r c3_ok c3_msg <<< "$(python3 -I - "$RUN_DIR/replay_3.json" "$RUN_DIR" \
            "$trunc_per_keeper" "$PLAYER_CAP" "$k1_id" "$k2_id" "$write_secs" "$rep_secs" << 'PY'
import glob, json, os, sys
d = json.load(open(sys.argv[1]))
run_dir = sys.argv[2]
per_keeper = int(sys.argv[3])
cap = int(sys.argv[4])
keeper_ids = {1: sys.argv[5], 2: sys.argv[6]}
write_s, rep_s = int(sys.argv[7]), int(sys.argv[8])
ct = d["complete_through"]
events = [tuple(e) for e in d["events"]]
ev_set = set(events)
dups = len(events) - len(ev_set)
k_acked = {1: 0, 2: 0}
other_codes = 0
acked_below = set()
for k in (1, 2):
    for path in sorted(glob.glob(os.path.join(run_dir, f"trunc_send_{k}_*.out"))):
        with open(path) as f:
            for line in f:
                if not line.startswith("SENT "):
                    continue
                parts = line.split()
                if parts[1] == "CL_SUCCESS":
                    k_acked[k] += 1
                    t = int(parts[2])
                    if t < ct:
                        acked_below.add((t, int(parts[3]), int(parts[4])))
                else:
                    other_codes += 1
last_served_time = events[-1][0] if events else 0
# Keeper k's senders use client ids k*1000+w. Each keeper's bound is its
# last served event (its reply is truncated and its final_below lies past it
# after the seal wait), so the story bound is the lower of the two in event
# order: complete_through is that event's time and only that keeper is
# holding back, with reason truncated (ReplayCoverage.h).
served = {k: [e for e in events if e[1] // 1000 == k] for k in (1, 2)}
last_served = {k: max(served[k]) for k in (1, 2) if served[k]}
if len(last_served) == 2:
    bound_k = min(last_served, key=lambda k: last_served[k])
    want_ct = last_served[bound_k][0]
    want_hb = [{"keeper": keeper_ids[bound_k], "reason": "truncated"}]
else:
    bound_k, want_ct, want_hb = 0, -1, None
got_below = {e for e in ev_set if e[0] < ct}
missing = acked_below - got_below
extra = got_below - acked_below
hb = d["holding_back"]
hb_ok = hb == want_hb
good = (k_acked[1] == per_keeper and k_acked[2] == per_keeper and other_codes == 0 and
        d["status"] == "CL_ERR_PARTIAL_RESULT" and d["info_status"] == "CL_ERR_PARTIAL_RESULT" and
        len(events) == 2 * cap and len(served[1]) == cap and len(served[2]) == cap and dups == 0 and
        ct > 0 and ct == want_ct and ct < last_served_time and hb_ok and
        len(acked_below) > 0 and not missing and not extra)
print(1 if good else 0,
      f"status={d['status']}, acked=({k_acked[1]},{k_acked[2]}), other_codes={other_codes}, "
      f"returned={len(events)} ({len(served[1])}+{len(served[2])}, want {cap} each), ct={ct} "
      f"(want keeper {bound_k}'s last served time {want_ct}), last_served_gap={(last_served_time - ct) / 1e9:.3f}s, "
      f"below_ct={len(acked_below)}, missing={len(missing)}, extra={len(extra)}, dups={dups}, "
      f"hb={hb}, write={write_s}s, replay={rep_s}s")
PY
)"
        [ -n "${c3_msg:-}" ] || c3_msg=$(probe_trouble replay_3)
        if [ "${c3_ok:-0}" -eq 1 ]; then
            ok "$proto: check 3 (truncation, $((SECONDS - c3_start))s): $c3_msg"
        else
            bad "$proto: check 3 (truncation, $((SECONDS - c3_start))s): $c3_msg"
        fi
    fi
    release_story trunc

    # -------------------------------------------------------------- check 4 ----
    local c4_start=$SECONDS
    say "$proto: check 4 (keeper 2 SIGKILL after durable ack -> WAL restart -> exactly-once)"
    hold_story crash "$STORY_CRASH" 5591 || { bad "$proto: check 4: could not hold $STORY_CRASH"; return 1; }
    replay_info "$STORY_CRASH" "replay_4_init" "$range_start" "$range_end" 5592
    client_conf write_crash 5593
    "$PROBE" --config "$RUN_DIR/write_crash_client_conf.json" --chronicle "$CHRONICLE" --story "$STORY_CRASH" \
        --write "$CRASH_EVENTS" --mode durable > "$RUN_DIR/write_crash.out" 2>&1 || true
    local last_ack_ns kill_ns first_crash_ns last_crash_ns
    last_ack_ns=$(sed -n 's/^LAST_ACK_NS //p' "$RUN_DIR/write_crash.out")
    grep -E '^[0-9]+ [0-9]+ [0-9]+$' "$RUN_DIR/write_crash.out" | sort -u > "$RUN_DIR/crash_acked.ids"
    first_crash_ns=$(awk '{ print $1 }' "$RUN_DIR/crash_acked.ids" | sort -n | head -1)
    last_crash_ns=$(awk '{ print $1 }' "$RUN_DIR/crash_acked.ids" | sort -n | tail -1)
    k2p=$(keeper_pid 2)
    if [ -z "$k2p" ]; then
        bad "$proto: check 4: keeper 2 not running before SIGKILL"
    else
        kill -9 "$k2p"
        kill_ns=$(now_ns)
        local i
        for i in $(seq 1 50); do kill -0 "$k2p" 2> /dev/null || break; sleep 0.1; done
        local gap_ms=$(((kill_ns - ${last_ack_ns:-0}) / 1000000))
        local span_ms=$(((kill_ns - ${first_crash_ns:-0}) / 1000000))
        # Wait chunk + late + 2 s while keeper 2 is dead so keeper 1 seals its
        # chunk and becomes quiescent before the paired replay (Check 6).
        local dead_wait=$((chunk_secs + late_secs + 2))
        say "$proto: check 4: killed keeper 2 (pid $k2p) ${gap_ms}ms after last durable ack (${span_ms}ms after first); waiting ${dead_wait}s before dead-keeper replay"
        sleep "$dead_wait"
        replay_info "$STORY_CRASH" "replay_4a" "$range_start" "$range_end" 5594

        # Restart keeper 2 with its WAL.
        "$DEPLOY" --restart-keeper 2 -w "$DEPLOY_DIR" > "$RUN_DIR/restart_k2.out" 2>&1 ||
            { bad "$proto: check 4: --restart-keeper 2 failed"; cat "$RUN_DIR/restart_k2.out"; }
        record_daemons
        local c4_deadline=$((SECONDS + chunk_secs + late_secs + 2 * attempt_secs + 25))
        # Poll until the replay succeeds past the last durable event. Every
        # poll is kept (replay_4b_<n>.json) and checked below: none may claim
        # an acknowledged event it lacks, and none that names keeper 2 as
        # holding back may reach the first crash event.
        local mid_i=0
        while [ $SECONDS -lt $c4_deadline ]; do
            mid_i=$((mid_i + 1))
            replay_info "$STORY_CRASH" "replay_4b_$mid_i" "$range_start" "$range_end" 5595
            command cp -f "$RUN_DIR/replay_4b_$mid_i.json" "$RUN_DIR/replay_4b.json"
            local st4 ct4
            st4=$(json_field "$RUN_DIR/replay_4b.json" 'd["status"]')
            ct4=$(json_field "$RUN_DIR/replay_4b.json" 'd["complete_through"]')
            if [ "$st4" = "CL_SUCCESS" ] && [ -n "${ct4:-}" ] && [ "$ct4" -gt "${last_crash_ns:-0}" ]; then
                break
            fi
            sleep 1
        done
        local mid_bad mid_held
        read -r mid_bad mid_held <<< "$(python3 -I - "$RUN_DIR" "$mid_i" "$RUN_DIR/crash_acked.ids" \
            "${first_crash_ns:-0}" "$k2_id" << 'PY'
import json, os, sys
run_dir, polls = sys.argv[1], int(sys.argv[2])
acked = {tuple(int(x) for x in line.split()) for line in open(sys.argv[3]) if line.strip()}
first_ns, k2_id = int(sys.argv[4]), sys.argv[5]
bad = held = 0
for i in range(1, polls + 1):
    try:
        d = json.load(open(os.path.join(run_dir, f"replay_4b_{i}.json")))
    except (OSError, ValueError):
        bad += 1
        continue
    ct = d["complete_through"]
    events = [tuple(e) for e in d["events"]]
    k2_held = any(h["keeper"] == k2_id and h["reason"] != "claim" for h in d["holding_back"])
    held += int(k2_held)
    claimed_missing = {e for e in acked if e[0] < ct} - set(events)
    if claimed_missing or len(events) != len(set(events)) or (k2_held and ct >= first_ns):
        bad += 1
print(bad, held)
PY
)"
        local c4_ok c4_msg
        read -r c4_ok c4_msg <<< "$(python3 -I - "$RUN_DIR/replay_4a.json" "$RUN_DIR/replay_4b.json" \
            "$RUN_DIR/crash_acked.ids" "$CRASH_EVENTS" "${first_crash_ns:-0}" "${last_crash_ns:-0}" \
            "$gap_ms" "$span_ms" "$KILL_WITHIN_SECS" "$late_secs" "${mid_bad:-1}" "$k2_id" "$mid_i" "${mid_held:-0}" << 'PY'
import json, sys
da = json.load(open(sys.argv[1]))
db = json.load(open(sys.argv[2]))
acked = {tuple(int(x) for x in line.split()) for line in open(sys.argv[3]) if line.strip()}
want = int(sys.argv[4])
first_ns, last_ns = int(sys.argv[5]), int(sys.argv[6])
gap_ms, span_ms = int(sys.argv[7]), int(sys.argv[8])
kill_within_s, late_s = int(sys.argv[9]), int(sys.argv[10])
mid_bad = int(sys.argv[11])
k2_id = sys.argv[12]
polls, held_polls = int(sys.argv[13]), int(sys.argv[14])
ev_a = {tuple(e) for e in da["events"]}
missing_dead = acked - ev_a
dead_k2_no_ans = any(h["keeper"] == k2_id and h["reason"] == "no_answer" for h in da["holding_back"])
ev_b = [tuple(e) for e in db["events"]]
ev_b_set = set(ev_b)
dups_b = len(ev_b) - len(ev_b_set)
missing_b = acked - ev_b_set
unexpected_b = ev_b_set - acked
good = (len(acked) == want and gap_ms < kill_within_s * 1000 and span_ms < late_s * 1000 and
        da["status"] == "CL_ERR_PARTIAL_RESULT" and da["info_status"] == "CL_ERR_PARTIAL_RESULT" and
        da["complete_through"] < first_ns and da["complete_through"] == 0 and
        dead_k2_no_ans and len(missing_dead) > 0 and mid_bad == 0 and
        db["status"] == "CL_SUCCESS" and db["info_status"] == "CL_SUCCESS" and
        db["complete_through"] > last_ns and
        not missing_b and not unexpected_b and dups_b == 0)
print(1 if good else 0,
      f"acked={len(acked)}/{want}, kill_gap={gap_ms}ms, kill_span={span_ms}ms, "
      f"dead=(status={da['status']}, ct={da['complete_through']}, missing={len(missing_dead)}, hb={da['holding_back']}), "
      f"polls={polls} (keeper 2 held back in {held_polls}, bad {mid_bad}), recovered=(status={db['status']}, ct_past_last={(db['complete_through'] - last_ns) / 1e9:.2f}s, "
      f"events={len(ev_b)}, missing={len(missing_b)}, dups={dups_b}, unexpected={len(unexpected_b)})")
PY
)"
        [ -n "${c4_msg:-}" ] || c4_msg=$(probe_trouble replay_4a replay_4b)
        if [ "${c4_ok:-0}" -eq 1 ]; then
            ok "$proto: check 4 (SIGKILL + WAL restart, $((SECONDS - c4_start))s): $c4_msg"
        else
            bad "$proto: check 4 (SIGKILL + WAL restart, $((SECONDS - c4_start))s): $c4_msg"
        fi
    fi

    # -------------------------------------------------------------- check 5 ----
    local c5_start=$SECONDS
    local ct_reported
    ct_reported=$(json_field "$RUN_DIR/replay_4b.json" 'd["complete_through"]')
    say "$proto: check 5 (late writes below reported complete_through=${ct_reported:-0} refused CL_ERR_EVENT_TOO_LATE)"
    local offset_ms mode
    for k in 1 2; do
        kargs=$(keeper_args "$k")
        for mode in accepted durable; do
            cid=$((k * 100 + $([ "$mode" = "accepted" ] && echo 1 || echo 2)))
            # --send stamps each event with its own send time plus the offset,
            # so take the offset right before each probe: its stamps then
            # sit about 2 s below the reported complete_through.
            offset_ms=$(((${ct_reported:-0} - $(now_ns)) / 1000000 - 2000))
            # shellcheck disable=SC2086
            "$PROBE" --chronicle "$CHRONICLE" --story "$STORY_CRASH" --send "$LATE_EVENTS_PER_MODE" \
                --mode "$mode" --client-id "$cid" --event-time-offset "$offset_ms" $kargs \
                > "$RUN_DIR/late_${k}_${mode}.out" 2>&1 || true
        done
    done
    sleep 1
    replay_info "$STORY_CRASH" "replay_5" "$range_start" "$range_end" 5596
    local c5_ok c5_msg
    read -r c5_ok c5_msg <<< "$(python3 -I - "$RUN_DIR" "$RUN_DIR/replay_5.json" "$RUN_DIR/crash_acked.ids" \
        "${ct_reported:-0}" "$LATE_EVENTS_PER_MODE" << 'PY'
import glob, json, os, sys
run_dir, rep_path, acked_path = sys.argv[1], sys.argv[2], sys.argv[3]
ct_rep = int(sys.argv[4])
per_mode = int(sys.argv[5])
want_total = 4 * per_mode
sent = []
for path in sorted(glob.glob(os.path.join(run_dir, "late_*.out"))):
    for line in open(path):
        if line.startswith("SENT "):
            p = line.split()
            sent.append((p[1], (int(p[2]), int(p[3]), int(p[4]))))
too_late = [s for s in sent if s[0] == "CL_ERR_EVENT_TOO_LATE"]
not_below = [s for s in sent if s[1][0] >= ct_rep]
refused_ids = {s[1] for s in sent}
d = json.load(open(rep_path))
ev = {tuple(e) for e in d["events"]}
old_ev = {tuple(e) for e in d["old_events"]}
acked = {tuple(int(x) for x in line.split()) for line in open(acked_path) if line.strip()}
leaked = (refused_ids & ev) | (refused_ids & old_ev)
good = (ct_rep > 0 and len(sent) == want_total and len(too_late) == want_total and
        not not_below and d["status"] == "CL_SUCCESS" and not leaked and ev == acked)
codes = {}
for c, _ in sent:
    codes[c] = codes.get(c, 0) + 1
print(1 if good else 0,
      f"sent={len(sent)}/{want_total}, codes={codes}, not_below_ct={len(not_below)}, "
      f"replay_status={d['status']}, leaked={len(leaked)}, events={len(ev)}/{len(acked)}")
PY
)"
    [ -n "${c5_msg:-}" ] || c5_msg=$(probe_trouble replay_5)
    if [ "${c5_ok:-0}" -eq 1 ]; then
        ok "$proto: check 5 (late write refusal, $((SECONDS - c5_start))s): $c5_msg"
    else
        bad "$proto: check 5 (late write refusal, $((SECONDS - c5_start))s): $c5_msg"
    fi
    release_story crash

    # -------------------------------------------------------------- check 6 ----
    local c6_start=$SECONDS
    local c6_ok c6_msg
    read -r c6_ok c6_msg <<< "$(python3 -I - "$RUN_DIR" << 'PY'
import json, os, sys
run_dir = sys.argv[1]
cases = ["replay_1", "replay_2a", "replay_2b", "replay_3", "replay_4a", "replay_4b", "replay_5"]
problems = []
summary = []
for name in cases:
    path = os.path.join(run_dir, name + ".json")
    if not os.path.exists(path):
        problems.append(f"{name}:missing")
        continue
    d = json.load(open(path))
    st, ist, ost = d["status"], d["info_status"], d["old_status"]
    same_status = (st == ist == ost)
    same_events = (d["events"] == d["old_events"])
    summary.append(f"{name}={st}({len(d['events'])})")
    if not same_status:
        problems.append(f"{name}:status({st}/{ist}/{ost})")
    if not same_events:
        problems.append(f"{name}:events({len(d['events'])}!={len(d['old_events'])})")
good = not problems
print(1 if good else 0,
      f"cases={len(cases)}, mismatches={len(problems)}" +
      (f" [{', '.join(problems)}]" if problems else "") +
      f"; {', '.join(summary)}")
PY
)"
    [ -n "${c6_msg:-}" ] || c6_msg=$(probe_trouble replay_1 replay_2a replay_2b replay_3 replay_4a replay_4b replay_5)
    if [ "${c6_ok:-0}" -eq 1 ]; then
        ok "$proto: check 6 (old overload parity, $((SECONDS - c6_start))s): $c6_msg"
    else
        bad "$proto: check 6 (old overload parity, $((SECONDS - c6_start))s): $c6_msg"
    fi

    run_tail_checks "$proto"
}

# -------------------------------------------------------------------- main ----
command -v jq > /dev/null || { echo "jq not found"; exit 2; }
command -v python3 > /dev/null || { echo "python3 not found"; exit 2; }
[ -x "$PROBE" ] || { say "probe not found at $PROBE"; exit 2; }
[ -x "$H5DUMP" ] || { say "h5dump not found at $H5DUMP"; exit 2; }
[ -x "$DEPLOY" ] || { say "deploy script not found at $DEPLOY"; exit 2; }
[ -d "$WORK_DIR/bin" ] && [ -d "$WORK_DIR/lib" ] || { say "$WORK_DIR has no bin or lib directory"; exit 2; }
[ -d "$RUN_PARENT" ] && [ -w "$RUN_PARENT" ] || { say "RUN_PARENT $RUN_PARENT is not a writable directory"; exit 2; }
[ "$(stat -c %d "$RUN_PARENT")" = "$(stat -c %d "$WORK_DIR")" ] ||
    { say "RUN_PARENT $RUN_PARENT is not on the filesystem of $WORK_DIR"; exit 2; }
if [ -n "$WAL_RESERVE_PERCENT" ] && ! [[ "$WAL_RESERVE_PERCENT" =~ ^[0-9]{1,3}$ && 10#$WAL_RESERVE_PERCENT -le 100 ]]; then
    say "WAL_RESERVE_PERCENT must be an integer from 0 to 100, got '$WAL_RESERVE_PERCENT'"; exit 2
fi
[ -n "$WAL_RESERVE_PERCENT" ] && WAL_RESERVE_PERCENT=$((10#$WAL_RESERVE_PERCENT))
[ -f "$INSTALL_TEMPLATE" ] && [ -f "$INSTALL_CLIENT_CONF" ] ||
    { say "install conf templates missing under $WORK_DIR/conf"; exit 2; }

TEMPLATE_PROTO=$(jq -r '.chrono_keeper.KeeperRecordingService.rpc.protocol_conf' "$INSTALL_TEMPLATE")
if [ -z "${PROTOCOLS:-}" ]; then
    PROTOCOLS="$TEMPLATE_PROTO"
    if [ "$TEMPLATE_PROTO" = "ofi+tcp" ]; then
        PROTOCOLS="$PROTOCOLS ofi+sockets"
    else
        PROTOCOLS="$PROTOCOLS ofi+tcp"
    fi
fi

running_daemons=$(any_daemons)
if [ -n "$running_daemons" ]; then
    say "ChronoLog daemons are running; refusing to deploy:"
    for pid in $running_daemons; do echo "    $pid $(argv0 "$pid")"; done
    exit 2
fi

RUN_ROOT=$(mktemp -d "$RUN_PARENT/tail_gapfree_test.XXXXXX") ||
    { say "cannot create a run directory in $RUN_PARENT"; exit 2; }
write_analyzer
trap finish EXIT
trap 'on_signal 130' INT
trap 'on_signal 143' TERM

total_start=$SECONDS
for proto in $PROTOCOLS; do
    running_daemons=$(any_daemons)
    if [ -n "$running_daemons" ]; then
        bad "ChronoLog daemons are running; not deploying $proto:"
        for pid in $running_daemons; do echo "    $pid $(argv0 "$pid")"; done
        break
    fi
    proto_start=$SECONDS
    run_scenario "$proto"
    say "$proto: stopping private deployment"
    cleanup_deploy || bad "$proto: teardown left processes behind"
    say "$proto: ${RUN_PASS}/$((RUN_PASS + RUN_FAIL)) passed in $((SECONDS - proto_start))s"
    sleep 2
done

COMPLETED=1
TOTAL=$((PASS + FAIL))
say "${PASS}/${TOTAL} passed (${FAIL} failed) in $((SECONDS - total_start))s"
[ $FAIL -eq 0 ]
