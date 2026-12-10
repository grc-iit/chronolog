#!/bin/bash
# Integration test for range-read completeness (complete_through and
# holding_back in ReplayInfo) against real daemons: complete_through rises
# past written events within chunk + late bound + 5 s and every event below it
# is returned once by identity; a stopped keeper stalls complete_through and
# is named with NO_ANSWER until resumed; truncated fetches from every keeper
# still report a non-zero complete_through below the last served event with
# TRUNCATED; a keeper killed after a durable ack and restarted from its WAL
# holds complete_through below the event until it answers and then replays it
# once; events stamped below a reported complete_through are refused
# CL_ERR_EVENT_TOO_LATE and never replayed; and the old vector ReplayStory
# overload matches ReplayInfo.status and events in every case.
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
# (attempt_ms) once per overload (two overloads per --replay-info call).
#
# Checks, per protocol (6 checks per protocol, 12 across both transports):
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
        "$DEPLOY" -s -w "$DEPLOY_DIR" > /dev/null 2>&1 || true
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
}

# -------------------------------------------------------------------- main ----
command -v jq > /dev/null || { echo "jq not found"; exit 2; }
command -v python3 > /dev/null || { echo "python3 not found"; exit 2; }
[ -x "$PROBE" ] || { say "probe not found at $PROBE"; exit 2; }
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
