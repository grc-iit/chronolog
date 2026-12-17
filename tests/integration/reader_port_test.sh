#!/bin/bash
# Integration test: several reader processes on one host (#719).
#
# The client template's query port is 0, so each reader binds a free port.
# A second reader no longer dies on the fixed port. Four checks, each
# printed PASS or FAIL, with a count at the end:
#
#   1. four reader processes started together replay one story and each
#      gets every event
#   2. mpiexec -n 4 of that reader on one host, all succeed and each gets
#      every event
#   3. a reader killed with SIGKILL during ReplayStory, then a new reader
#      on the same query port and a different story, rejects the killed
#      reader's in-flight reply (same query_id 1, old session) and gets
#      only its own story
#   4. a reader whose fixed query port is held by another process exits
#      with CL_ERR_QUERY_SERVICE_UNAVAILABLE. The probe returns -32 from
#      main; the shell status is 224, the low 8 bits of -32. It also
#      prints "status=-32 CL_ERR_QUERY_SERVICE_UNAVAILABLE". No core file.
#
# Deployment isolation: each protocol runs in its own private deploy directory
# under RUN_ROOT (created under RUN_PARENT, default the install's parent
# directory on the same filesystem as WORK_DIR). The install tree is read-only:
# bin and lib link to it, and conf, monitor, output, visor catalog and the
# deployment manifest all live in the private deploy directory. Nothing is
# staged beside the installed template and no logs are sliced by byte offset.
#
# Process hygiene and teardown:
#   - This script does NOT take /tmp/chronolog-daemons.lock; callers hold the
#     lock around the script.
#   - Before deploying each protocol, it refuses to start if any ChronoLog
#     daemon is running on the host and never kills another deployment.
#   - Every background reader, mpiexec, holder and probe runs in its own
#     process group (set -m + exec). Cleanup signals whole groups (SIGTERM
#     first so mpiexec tears down hydra_pmi_proxy and ranks, then SIGKILL)
#     and checks that no tracked group or probe for this run remains.
#   - Cleanup tracks the deploy -d launcher through teardown, resumes any
#     SIGSTOP'd daemon first, runs deploy_local.sh -s against this protocol's
#     private deploy directory, and checks remaining PIDs whose executable and
#     --config point at this run's private deploy directory. If any remain
#     (for example after an exit-27 stop), cleanup SIGKILLs them by verified
#     PID, cmdline and start_ticks, emits a WARN line when verified cleanup
#     succeeds, and FAILS the run (reporting the deploy directory, deployment
#     id and stop log) if any daemon still remains.
#   - SIGPIPE is ignored so a closed stdout consumer never aborts teardown;
#     cleanup logs independently to $RUN_ROOT/cleanup.log.
#
# Check 1 and Check 2:
#   The player runs two replay queries at a time and answers a further one at
#   once with CL_ERR_RPC_CAPACITY. Both checks start all four readers together
#   in read-capacity mode (retries only CL_ERR_RPC_CAPACITY with 200-500 ms
#   jitter; a short success or CL_ERR_QUERY_TIMED_OUT is final and fails).
#   Client conf copies set replay_ms to 15000, verified via RPC_REPLAY_MS.
#   The daemon template keeps its standard timeouts; only protocol_conf and
#   extraction_protocol are patched in the private deploy copy.
#
# Check 3 (stale-reply rejection):
#   Wait for kill_story to be archived into the private deploy's HDF5 output
#   so its reply carries all 8 real events even while the keeper is paused.
#   Keep new_story active on the visor with a background acquire-hold client so
#   the replacement's AcquireStory needs no keeper RPC. Start the victim on a
#   fixed query port P, SIGSTOP this deployment's keeper, let the victim enter
#   ReplayStory (the running player accepts query_id 1 and blocks in
#   fetchHotRanges on the paused keeper for attempt_ms = 5 s), verify
#   REPLAY_IN_FLIGHT, and SIGKILL the victim (wait status 137). Bind the
#   replacement on the same port P and let it enter ReplayStory on new_story
#   (also query_id 1) about 3.2 s into the victim's 5 s window, verifying
#   REPLAY_IN_FLIGHT. When the victim's 5 s keeper fetch expires, the player
#   reads kill_story's archived chunk (8 events) and sends the stale reply to
#   port P while the replacement's query_id 1 is still pending on the paused
#   keeper. Verify the player log records the victim's query and archive chunk
#   after REPLAY_IN_FLIGHT, verify the replacement's client log records
#   ClientQueryService rejecting query_id 1 for a mismatched session after
#   REPLAY_IN_FLIGHT and before keeper SIGCONT, verify the replacement stays
#   pending, then SIGCONT the keeper so the replacement receives its own 8
#   events of new_story with CL_SUCCESS.
#
# Usage: flock -w 7200 /tmp/chronolog-daemons.lock \
#        env WORK_DIR=~/chronolog-install/chronolog \
#            BUILD_DIR=~/chronolog-build/Debug \
#        [PROTOCOLS="ofi+tcp ofi+sockets"] [RUN_PARENT=<dir>] [KEEP_RUN_DIR=0|1] \
#        tests/integration/reader_port_test.sh

set -u
trap '' PIPE

WORK_DIR="$(realpath -m "${WORK_DIR:-$HOME/chronolog-install/chronolog}")"
BUILD_DIR="$(realpath -m "${BUILD_DIR:-$HOME/chronolog-build/Debug}")"
RUN_PARENT="$(realpath -m "${RUN_PARENT:-$(dirname "$WORK_DIR")}")"
KEEP_RUN_DIR="${KEEP_RUN_DIR:-0}"
REPO_ROOT="$(realpath "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/../../")"

INSTALL_TEMPLATE="$WORK_DIR/conf/default-chrono-conf.json"
INSTALL_CLIENT_CONF="$WORK_DIR/conf/default-chrono-client-conf.json"
DEPLOY="$WORK_DIR/tools/deploy/deploy_local.sh"
PROBE="$BUILD_DIR/tests/integration/reader-port/chronolog-test-reader-port"
MPIEXEC="${MPIEXEC:-$REPO_ROOT/.spack-env/view/bin/mpiexec}"

export FI_TCP_IFACE="${FI_TCP_IFACE:-lo}"

CHRONICLE=ReaderPort
EVENT_COUNT=8
REGISTER_WAIT_SECS=10
ARCHIVE_WAIT_SECS=140

PASS=0
FAIL=0
WARN_COUNT=0
run_pass=0
run_fail=0
PROTO=""
RUN_ROOT=""
RUN_DIR=""
DEPLOY_DIR=""
MONITOR_DIR=""
MANIFEST=""
CLIENT_CONF=""
CLEANUP_LOG=""
DEPLOY_PID=""
DEPLOY_ID=""
DEPLOYED=0
FINISHING=0
COMPLETED=0
BG_PID=""
BG_PIDS=()
PAUSED_PIDS=()
STARTED=()
MY_SID=$(ps -o sid= -p $$ | tr -d ' ')

# ------------------------------------------------------------- logging ----
clog()
{
    if [ -n "${CLEANUP_LOG:-}" ]; then
        printf '%s\n' "[reader_port_test $(date +%H:%M:%S)] $*" >> "$CLEANUP_LOG" 2> /dev/null || true
    fi
}

note()
{
    clog "$*"
    if [ "${FINISHING:-0}" -eq 0 ]; then
        printf '%s\n' "[reader_port_test $(date +%H:%M:%S)] $*" 2> /dev/null || true
    fi
}

ok()
{
    note "PASS: $*"
    PASS=$((PASS + 1))
    run_pass=$((run_pass + 1))
}

bad()
{
    note "FAIL: $*"
    FAIL=$((FAIL + 1))
    run_fail=$((run_fail + 1))
}

now_ms() { echo $(( $(date +%s%N) / 1000000 )); }
wall_ts() { date '+%Y-%m-%d %H:%M:%S.%3N'; }

log_ts_of()
{
    printf '%s\n' "$1" |
        sed -n 's/^\[\([0-9]\{4\}-[0-9]\{2\}-[0-9]\{2\} [0-9]\{2\}:[0-9]\{2\}:[0-9]\{2\}\.[0-9]\{3\}\)\].*/\1/p'
}

ts_le()
{
    [ -n "$1" ] && [ -n "$2" ] && [ "$(printf '%s\n%s\n' "$1" "$2" | LC_ALL=C sort | head -1)" = "$1" ]
}

# ------------------------------------------------ process & daemon helpers ----
argv0() { tr '\0' '\n' < "/proc/$1/cmdline" 2> /dev/null | head -1; }

daemon_config()
{
    tr '\0' '\n' < "/proc/$1/cmdline" 2> /dev/null | awk '$0 == "--config" { getline; print; exit }'
}

start_ticks() { sed 's/.*) //' "/proc/$1/stat" 2> /dev/null | awk '{ print $20 }'; }

running()
{
    local state
    state=$(sed 's/.*) //' "/proc/$1/stat" 2> /dev/null | awk '{ print $1 }')
    [ -n "$state" ] && [ "$state" != Z ]
}

is_our_daemon()
{
    local pid="$1" exe cfg
    [ -n "${DEPLOY_DIR:-}" ] || return 1
    running "$pid" || return 1
    exe=$(argv0 "$pid")
    case "$exe" in
        "$WORK_DIR/bin/chrono-visor" | "$WORK_DIR/bin/chrono-keeper" | \
            "$WORK_DIR/bin/chrono-grapher" | "$WORK_DIR/bin/chrono-player" | \
            "$DEPLOY_DIR/bin/chrono-visor" | "$DEPLOY_DIR/bin/chrono-keeper" | \
            "$DEPLOY_DIR/bin/chrono-grapher" | "$DEPLOY_DIR/bin/chrono-player") ;;
        *) return 1 ;;
    esac
    cfg=$(daemon_config "$pid")
    case "$cfg" in
        "$DEPLOY_DIR/conf/"*) return 0 ;;
        *) return 1 ;;
    esac
}

run_daemons()
{
    [ -n "${DEPLOY_DIR:-}" ] || return 0
    local pid seen=" "
    local candidates=""
    candidates=$(pgrep -f 'chrono-(visor|keeper|grapher|player) --config' 2> /dev/null || true)
    if [ -n "${MANIFEST:-}" ] && [ -f "$MANIFEST" ]; then
        local mpids
        mpids=$(jq -r '.records[]?.pid // empty' "$MANIFEST" 2> /dev/null || true)
        candidates="$candidates $mpids"
    fi
    for pid in $candidates; do
        case "$pid" in '' | *[!0-9]*) continue ;; esac
        case "$seen" in *" $pid "*) continue ;; esac
        seen="$seen$pid "
        is_our_daemon "$pid" && echo "$pid"
    done
}

any_daemons()
{
    local pid
    for pid in $(pgrep -f 'chrono-(visor|keeper|grapher|player) --config' 2> /dev/null || true); do
        case "$(basename -- "$(argv0 "$pid")")" in
            chrono-visor | chrono-keeper | chrono-grapher | chrono-player)
                running "$pid" && echo "$pid"
                ;;
        esac
    done
}

keeper_pid()
{
    local pid exe
    for pid in $(run_daemons); do
        exe=$(argv0 "$pid")
        case "$exe" in
            */chrono-keeper) ;;
            *) continue ;;
        esac
        [ "$(daemon_config "$pid")" = "$DEPLOY_DIR/conf/chrono-keeper-conf-$1.json" ] && echo "$pid"
    done
}

record_daemons()
{
    local pid entry known known_entry
    for pid in $(run_daemons); do
        entry="$pid:$(start_ticks "$pid")"
        known=0
        for known_entry in "${STARTED[@]+"${STARTED[@]}"}"; do
            [ "$known_entry" = "$entry" ] && known=1
        done
        [ "$known" -eq 1 ] || STARTED+=("$entry")
    done
}

started_alive()
{
    local entry n=0 pid ticks
    for entry in "${STARTED[@]+"${STARTED[@]}"}"; do
        pid=${entry%%:*}
        ticks=${entry#*:}
        is_our_daemon "$pid" && [ "$(start_ticks "$pid")" = "$ticks" ] && n=$((n + 1))
    done
    echo "$n"
}

kill_started()
{
    local entry pid ticks
    for entry in "${STARTED[@]+"${STARTED[@]}"}"; do
        pid=${entry%%:*}
        ticks=${entry#*:}
        if is_our_daemon "$pid" && [ "$(start_ticks "$pid")" = "$ticks" ]; then
            kill -KILL "$pid" 2> /dev/null || true
        fi
    done
    STARTED=()
}

reap_daemons()
{
    local i
    for i in $(seq 1 20); do
        record_daemons
        kill_started
        [ -z "$(run_daemons)" ] && return 0
        sleep 0.5
    done
    [ -z "$(run_daemons)" ]
}

pause_pid()
{
    local pid="$1"
    is_our_daemon "$pid" || return 1
    kill -STOP "$pid" 2> /dev/null || return 1
    PAUSED_PIDS+=("$pid")
    return 0
}

resume_pid()
{
    local target="$1" kept=() p
    kill -CONT "$target" 2> /dev/null || true
    for p in "${PAUSED_PIDS[@]+"${PAUSED_PIDS[@]}"}"; do
        [ "$p" = "$target" ] || kept+=("$p")
    done
    PAUSED_PIDS=("${kept[@]+"${kept[@]}"}")
}

resume_all_paused()
{
    local p
    for p in "${PAUSED_PIDS[@]+"${PAUSED_PIDS[@]}"}"; do
        kill -CONT "$p" 2> /dev/null || true
    done
    PAUSED_PIDS=()
}

# ------------------------------------------------ background process groups ----
# Launch an external command in its own process group (PGID == PID == BG_PID)
# inside this script's session. Holding INT/TERM across the fork guarantees
# BG_PIDS never misses a group.
bg()
{
    local saved pending=""
    saved=$(trap -p INT TERM)
    trap 'pending=INT' INT
    trap 'pending=TERM' TERM
    set -m
    { set +m; trap - INT TERM; exec "$@"; } &
    BG_PID=$!
    set +m
    BG_PIDS+=("$BG_PID")
    eval "$saved"
    [ -z "$pending" ] || kill -s "$pending" $$
}

drop_bg_pid()
{
    local target="$1" kept=() p
    for p in "${BG_PIDS[@]+"${BG_PIDS[@]}"}"; do
        [ "$p" = "$target" ] || kept+=("$p")
    done
    BG_PIDS=("${kept[@]+"${kept[@]}"}")
}

live_groups_for()
{
    [ "$#" -gt 0 ] || return 0
    ps -eo pgid=,sid=,stat= 2> /dev/null | awk -v s="$MY_SID" -v list=" $* " \
        '$2 == s && $3 !~ /^Z/ && index(list, " " $1 " ") { print $1 }' | sort -u
}

live_groups()
{
    [ ${#BG_PIDS[@]} -eq 0 ] && return 0
    live_groups_for "${BG_PIDS[@]}"
}

stray_run_probes()
{
    [ -n "${RUN_ROOT:-}" ] || return 0
    local pid cmd
    for pid in $(pgrep -f "$RUN_ROOT/" 2> /dev/null || true); do
        [ "$pid" -eq "$$" ] && continue
        running "$pid" || continue
        cmd=$(tr '\0' ' ' < "/proc/$pid/cmdline" 2> /dev/null || true)
        case "$cmd" in
            *"$PROBE"*) echo "$pid" ;;
        esac
    done
}

# Kill and reap a single tracked process group, then remove it from BG_PIDS.
kill_group()
{
    local group="$1" i left
    for i in $(seq 1 10); do
        left=$(live_groups_for "$group")
        [ -z "$left" ] && break
        kill -KILL -- "-$group" 2> /dev/null || true
        sleep 0.05
    done
    running "$group" || wait "$group" 2> /dev/null || true
    drop_bg_pid "$group"
}

kill_probes()
{
    local group left i pid stray
    if [ ${#BG_PIDS[@]} -gt 0 ]; then
        # SIGTERM first so mpiexec tears down hydra_pmi_proxy and its ranks.
        for i in $(seq 1 30); do
            left=$(live_groups)
            [ -z "$left" ] && break
            for group in $left; do kill -TERM -- "-$group" 2> /dev/null || true; done
            sleep 0.1
        done
        for i in $(seq 1 20); do
            left=$(live_groups)
            [ -z "$left" ] && break
            for group in $left; do kill -KILL -- "-$group" 2> /dev/null || true; done
            sleep 0.1
        done
        left=$(live_groups)
        for group in "${BG_PIDS[@]}"; do
            running "$group" || wait "$group" 2> /dev/null || true
        done
        BG_PIDS=()
    else
        left=""
    fi

    # Also catch any rank that mpiexec placed in its own session if mpiexec
    # died before terminating it.
    stray=""
    for i in $(seq 1 20); do
        stray=$(stray_run_probes)
        [ -z "$stray" ] && break
        for pid in $stray; do kill -KILL "$pid" 2> /dev/null || true; done
        sleep 0.1
    done
    stray=$(stray_run_probes)

    if [ -n "$left" ] || [ -n "$stray" ]; then
        clog "probe cleanup left processes: groups='${left:-none}' stray='${stray:-none}'"
        if [ "${FINISHING:-0}" -eq 0 ]; then
            note "probe process groups still have processes after SIGKILL: groups='${left:-none}' stray='${stray:-none}'"
        fi
        return 1
    fi
    return 0
}

# ---------------------------------------------------- deployment lifecycle ----
reap_launcher()
{
    local pid="${DEPLOY_PID:-}"
    [ -n "$pid" ] || return 0
    clog "waiting for deploy launcher $pid"
    while kill -0 "$pid" 2> /dev/null; do
        wait "$pid" 2> /dev/null || true
    done
    clog "deploy launcher $pid is gone"
    DEPLOY_PID=""
}

launch_deployment()
{
    local saved pending=""
    saved=$(trap -p INT TERM)
    trap 'pending=INT' INT
    trap 'pending=TERM' TERM
    "$DEPLOY" -d -w "$DEPLOY_DIR" -k 1 -r 1 > "$RUN_DIR/deploy.log" 2>&1 &
    DEPLOY_PID=$!
    DEPLOYED=1
    DEPLOY_ID=""
    eval "$saved"
    clog "deploy launcher $DEPLOY_PID started in $DEPLOY_DIR"
    if [ -n "$pending" ]; then
        kill -s "$pending" $$
        return 1
    fi
    local rc=0
    wait "$DEPLOY_PID" || rc=$?
    clog "deploy launcher $DEPLOY_PID exited $rc"
    DEPLOY_PID=""
    if [ -n "${MANIFEST:-}" ] && [ -f "$MANIFEST" ]; then
        DEPLOY_ID=$(jq -r '.id // empty' "$MANIFEST" 2> /dev/null || true)
    fi
    record_daemons
    clog "deployment id ${DEPLOY_ID:-none} in $DEPLOY_DIR"
    return "$rc"
}

stop_deployment()
{
    resume_all_paused
    reap_launcher
    if [ "${DEPLOYED:-0}" -ne 1 ] && [ -z "$(run_daemons)" ]; then
        clog "stop skipped: no deployment started in ${DEPLOY_DIR:-none}"
        return 0
    fi
    if [ -z "${DEPLOY_ID:-}" ] && [ -n "${MANIFEST:-}" ] && [ -f "$MANIFEST" ]; then
        DEPLOY_ID=$(jq -r '.id // empty' "$MANIFEST" 2> /dev/null || true)
    fi
    record_daemons
    local began=$SECONDS src=0
    local stop_log="${RUN_DIR:-$RUN_ROOT}/stop.log"
    if [ "${DEPLOYED:-0}" -eq 1 ] && [ -x "$DEPLOY" ] && [ -n "${DEPLOY_DIR:-}" ]; then
        "$DEPLOY" -s -w "$DEPLOY_DIR" > "$stop_log" 2>&1 || src=$?
    fi
    DEPLOYED=0
    local elapsed=$((SECONDS - began))
    local remaining
    remaining=$(run_daemons)
    if [ "$src" -eq 0 ] && [ -z "$remaining" ]; then
        note "deploy -s took ${elapsed}s for ${DEPLOY_ID:-$DEPLOY_DIR} (exit 0)"
        DEPLOY_ID=""
        STARTED=()
        return 0
    fi
    if [ -n "$remaining" ]; then
        clog "deploy -s exited $src; remaining pids in $DEPLOY_DIR: $(echo "$remaining" | tr '\n' ' '); sending SIGKILL after cmdline verification"
    fi
    if ! reap_daemons; then
        local still pid
        still=$(run_daemons)
        clog "FAIL: daemons still running after deploy -s (exit $src) and SIGKILL; deploy_dir=$DEPLOY_DIR deploy_id=${DEPLOY_ID:-none} stop_log=$stop_log"
        printf '%s\n' "[reader_port_test $(date +%H:%M:%S)] FAIL: daemons still running after deploy -s (exit $src) and SIGKILL; deploy_dir=$DEPLOY_DIR deploy_id=${DEPLOY_ID:-none} stop_log=$stop_log" 2> /dev/null || true
        for pid in $still; do
            local cmd
            cmd=$(tr '\0' ' ' < "/proc/$pid/cmdline" 2> /dev/null || true)
            clog "  remaining pid=$pid cmd=$cmd"
            printf '%s\n' "[reader_port_test $(date +%H:%M:%S)]   remaining pid=$pid cmd=$cmd" 2> /dev/null || true
        done
        DEPLOY_ID=""
        return 1
    fi
    WARN_COUNT=$((WARN_COUNT + 1))
    if [ "$src" -eq 27 ]; then
        note "WARN: deploy -s returned 27 after ${elapsed}s for ${DEPLOY_ID:-$DEPLOY_DIR} (stop log: $stop_log); remaining daemons killed by verified PID/cmdline and confirmed gone"
    else
        note "WARN: deploy -s returned $src after ${elapsed}s for ${DEPLOY_ID:-$DEPLOY_DIR} (stop log: $stop_log); remaining daemons killed by verified PID/cmdline and confirmed gone"
    fi
    DEPLOY_ID=""
    STARTED=()
    return 0
}

finish()
{
    trap '' INT TERM PIPE
    [ "${FINISHING:-0}" -eq 0 ] || return 0
    FINISHING=1
    local clean=1
    cd / || true
    resume_all_paused
    kill_probes || clean=0
    stop_deployment || clean=0
    clog "cleanup finished clean=$clean fail=$FAIL warn=$WARN_COUNT"
    if [ -n "${RUN_ROOT:-}" ]; then
        if [ "$clean" -eq 1 ] && [ "$FAIL" -eq 0 ] && [ "$WARN_COUNT" -eq 0 ] &&
            [ "${COMPLETED:-0}" -eq 1 ] && [ "$KEEP_RUN_DIR" != 1 ]; then
            rm -rf -- "$RUN_ROOT"
        else
            clog "run artifacts kept in $RUN_ROOT"
            printf '%s\n' "[reader_port_test $(date +%H:%M:%S)] run artifacts kept in $RUN_ROOT" 2> /dev/null || true
        fi
    fi
    [ "$clean" -eq 1 ] || exit 1
}

on_signal()
{
    trap '' INT TERM PIPE
    finish
    exit "$1"
}

# ----------------------------------------------------------- probe helpers ----
events_of() { grep '^EVENT ' "$1" 2> /dev/null | sort; }

same_events()
{
    local got expect
    got=$(events_of "$1")
    expect=$(events_of "$2")
    [ -n "$expect" ] && [ "$got" = "$expect" ]
}

field_of()
{
    local key="$1" file="$2" line
    line=$(grep "^${key} " "$file" 2> /dev/null | tail -1)
    if [ -n "$line" ]; then
        echo "${line#"$key "}"
    else
        echo "?"
    fi
}

attempts_of() { field_of ATTEMPTS "$1"; }
capacity_of() { field_of CAPACITY_RETRIES "$1"; }
replay_ms_of() { field_of RPC_REPLAY_MS "$1"; }
query_port_of() { field_of QUERY_PORT "$1"; }

status_of()
{
    grep -E '^(REPLAY_STATUS|REPLAY_STATUS_CODE|status=|WRITE_STATUS|HOLD_STATUS|ATTEMPTS|CAPACITY_RETRIES|RPC_REPLAY_MS|REPLAY_ELAPSED_MS) ' "$1" 2> /dev/null |
        tr '\n' ' '
}

make_client_conf()
{
    local dest="$1" log="$2" port="${3:-}"
    if [ -n "$port" ]; then
        jq --arg proto "$PROTO" --arg log "$log" --argjson port "$port" \
            '(.. | objects | select(has("protocol_conf")) | .protocol_conf) |= $proto |
             .chrono_client.ClientQueryService.rpc.service_base_port = $port |
             .chrono_client.RpcPolicy.replay_ms = 15000 |
             .chrono_client.Monitoring.monitor.file = $log |
             .chrono_client.Monitoring.monitor.filesize = 104857600' \
            "$CLIENT_CONF" > "$dest"
    else
        jq --arg proto "$PROTO" --arg log "$log" \
            '(.. | objects | select(has("protocol_conf")) | .protocol_conf) |= $proto |
             .chrono_client.RpcPolicy.replay_ms = 15000 |
             .chrono_client.Monitoring.monitor.file = $log |
             .chrono_client.Monitoring.monitor.filesize = 104857600' \
            "$CLIENT_CONF" > "$dest"
    fi
}

# Writes EVENT_COUNT events. Sets W_START and W_END (last timestamp + 1).
write_story()
{
    local story="$1" out="$2" conf="$RUN_DIR/writer.json" rc=0
    make_client_conf "$conf" "$RUN_DIR/writer.log" || return 1
    bg timeout 60 "$PROBE" -c "$conf" write "$CHRONICLE" "$story" "$EVENT_COUNT" > "$out" 2>&1
    local wpid=$BG_PID
    wait "$wpid" || rc=$?
    kill_group "$wpid"
    [ "$rc" -eq 0 ] || return 1
    local line count start last
    line=$(grep '^WROTE ' "$out" | tail -1) || return 1
    read -r _ count start last <<< "$line"
    [ "$count" = "$EVENT_COUNT" ] || return 1
    W_START=$start
    W_END=$((last + 1))
}

require_replay_ms()
{
    local file="$1" who="$2" ms
    ms=$(replay_ms_of "$file")
    if [ "$ms" != "15000" ]; then
        note "$who replay_ms is ${ms}, wanted 15000"
        return 1
    fi
    return 0
}

# Read until the story is sealed. The concurrent checks do not do this.
seal_story()
{
    local story="$1" start="$2" end="$3" label="$4" rc=0
    make_client_conf "$RUN_DIR/seal-${label}.json" "$RUN_DIR/seal-${label}.log" || return 1
    bg timeout 90 "$PROBE" -c "$RUN_DIR/seal-${label}.json" read "$CHRONICLE" "$story" "$start" "$end" \
        "$EVENT_COUNT" > "$RUN_DIR/seal-${label}.out" 2>&1
    local spid=$BG_PID
    wait "$spid" || rc=$?
    kill_group "$spid"
    [ "$rc" -eq 0 ] && same_events "$RUN_DIR/seal-${label}.out" "$RUN_DIR/${label}.out"
}

wait_archived()
{
    local story="$1" timeout_secs="$2"
    local story_dir="$DEPLOY_DIR/output/$CHRONICLE/$story"
    local manifest_dir="$DEPLOY_DIR/output/%manifest"
    local deadline=$((SECONDS + timeout_secs))
    while [ "$SECONDS" -lt "$deadline" ]; do
        if grep -rqF "$story" "$manifest_dir" 2> /dev/null &&
            find "$story_dir" -maxdepth 1 -type f -name '*.vlen.h5' ! -name '*.partial.*' 2> /dev/null | grep -q .; then
            return 0
        fi
        sleep 1
    done
    return 1
}

# ---------------------------------------------------------------- checks ----
check_four_readers()
{
    local story="$1" start="$2" end="$3" i pid rc attempts="" capacity=""
    local pids=()
    for i in 1 2 3 4; do
        make_client_conf "$RUN_DIR/r$i.json" "$RUN_DIR/r$i.log" || {
            for pid in "${pids[@]+"${pids[@]}"}"; do kill_group "$pid"; done
            bad "$PROTO: four readers: client conf $i failed"
            return
        }
        bg timeout 40 \
            "$PROBE" -c "$RUN_DIR/r$i.json" read-capacity "$CHRONICLE" "$story" "$start" "$end" \
            "$EVENT_COUNT" > "$RUN_DIR/r$i.out" 2>&1
        pids+=("$BG_PID")
    done
    local all_ok=1
    for i in 1 2 3 4; do
        pid="${pids[$((i - 1))]}"
        rc=0
        wait "$pid" || rc=$?
        kill_group "$pid"
        echo "$rc" > "$RUN_DIR/r$i.rc"
        attempts="$attempts $(attempts_of "$RUN_DIR/r$i.out")"
        capacity="$capacity $(capacity_of "$RUN_DIR/r$i.out")"
        if [ "$rc" -ne 0 ] || ! same_events "$RUN_DIR/r$i.out" "$RUN_DIR/shared.out"; then
            all_ok=0
            note "$PROTO: reader $i exit $rc $(status_of "$RUN_DIR/r$i.out")"
        fi
        if ! require_replay_ms "$RUN_DIR/r$i.out" "$PROTO: reader $i"; then
            all_ok=0
        fi
        if grep -q 'CL_ERR_QUERY_TIMED_OUT' "$RUN_DIR/r$i.out" 2> /dev/null; then
            all_ok=0
            note "$PROTO: reader $i waited out replay_ms"
        fi
    done
    if [ "$all_ok" -eq 1 ]; then
        ok "$PROTO: four readers started together each got every event (attempts$attempts capacity$capacity replay_ms 15000)"
    else
        bad "$PROTO: four readers started together did not each get every event (attempts$attempts capacity$capacity)"
    fi
}

check_mpiexec()
{
    local story="$1" start="$2" end="$3" rc=0 rank f attempts="" capacity=""
    make_client_conf "$RUN_DIR/mpi.json" "$RUN_DIR/mpi.log" || {
        bad "$PROTO: mpiexec: client conf failed"
        return
    }
    mkdir -p "$RUN_DIR/mpi"
    rm -f "$RUN_DIR/mpi"/rank-* "$RUN_DIR/mpi"/pid-*
    bg env READER_PORT_DIR="$RUN_DIR/mpi" timeout 120 "$MPIEXEC" -n 4 timeout 40 \
        "$PROBE" -c "$RUN_DIR/mpi.json" \
        read-capacity "$CHRONICLE" "$story" "$start" "$end" "$EVENT_COUNT" > "$RUN_DIR/mpi.out" 2>&1
    local mpid=$BG_PID
    wait "$mpid" || rc=$?
    kill_group "$mpid"
    local n=0 missing=""
    for rank in 0 1 2 3; do
        f="$RUN_DIR/mpi/rank-$rank"
        if [ ! -f "$f" ]; then
            missing="$missing $rank"
            continue
        fi
        n=$((n + 1))
        attempts="$attempts $(attempts_of "$f")"
        capacity="$capacity $(capacity_of "$f")"
        if ! same_events "$f" "$RUN_DIR/shared.out"; then
            missing="$missing $rank"
        fi
        if ! require_replay_ms "$f" "$PROTO: mpiexec rank $rank"; then
            missing="$missing $rank"
        fi
        if grep -q 'CL_ERR_QUERY_TIMED_OUT' "$f" 2> /dev/null; then
            missing="$missing $rank"
            note "$PROTO: mpiexec rank $rank waited out replay_ms"
        fi
    done
    if [ "$rc" -eq 0 ] && [ "$n" -eq 4 ] && [ -z "$missing" ]; then
        ok "$PROTO: mpiexec -n 4 readers all succeeded and each got every event (attempts$attempts capacity$capacity replay_ms 15000)"
    else
        bad "$PROTO: mpiexec -n 4 exit $rc, rank files $n, mismatch or missing:${missing:- none} (attempts$attempts capacity$capacity)"
    fi
}

check_restart()
{
    local kill_story="$1" kstart="$2" kend="$3" new_story="$4" nstart="$5" nend="$6"
    local arch_began=$SECONDS
    note "$PROTO: restart: waiting up to ${ARCHIVE_WAIT_SECS}s for $kill_story to archive in $DEPLOY_DIR/output"
    if ! wait_archived "$kill_story" "$ARCHIVE_WAIT_SECS"; then
        bad "$PROTO: restart: $kill_story did not archive within ${ARCHIVE_WAIT_SECS}s"
        return
    fi
    note "$PROTO: restart: $kill_story archived after $((SECONDS - arch_began))s"
    if ! seal_story "$new_story" "$nstart" "$nend" new; then
        bad "$PROTO: restart: $new_story was not readable ($(status_of "$RUN_DIR/seal-new.out"))"
        return
    fi

    local attempt_ms anew_delay_ms
    attempt_ms=$(jq -r '.chrono_player.RpcPolicy.attempt_ms // 5000' "$DEPLOY_DIR/conf/chrono-player-conf-1.json")
    anew_delay_ms=$((attempt_ms * 64 / 100))

    local query_port
    query_port=$(python3 -c 'import socket; s=socket.socket(); s.bind(("127.0.0.1", 0)); print(s.getsockname()[1]); s.close()')
    if [ -z "$query_port" ]; then
        bad "$PROTO: restart: could not reserve a query port"
        return
    fi
    make_client_conf "$RUN_DIR/hold-new.json" "$RUN_DIR/hold-new.log" || {
        bad "$PROTO: restart: hold-new client conf failed"
        return
    }
    make_client_conf "$RUN_DIR/hold.json" "$RUN_DIR/hold.log" "$query_port" || {
        bad "$PROTO: restart: hold client conf failed"
        return
    }
    make_client_conf "$RUN_DIR/anew.json" "$RUN_DIR/anew.log" "$query_port" || {
        bad "$PROTO: restart: anew client conf failed"
        return
    }
    rm -f "$RUN_DIR/release-new.go" "$RUN_DIR/hold.go" "$RUN_DIR/replay.go"

    # Keep new_story active on the visor so anew's AcquireStory needs no RPC
    # to the SIGSTOP'd keeper.
    bg env READER_PORT_RELEASE_GO="$RUN_DIR/release-new.go" \
        "$PROBE" -c "$RUN_DIR/hold-new.json" acquire-hold "$CHRONICLE" "$new_story" \
        > "$RUN_DIR/hold-new.out" 2>&1
    local hnpid=$BG_PID
    local deadline=$((SECONDS + 30)) hn_ready=0
    while [ "$SECONDS" -lt "$deadline" ]; do
        if grep -q '^ACQUIRED$' "$RUN_DIR/hold-new.out" 2> /dev/null; then
            hn_ready=1
            break
        fi
        running "$hnpid" || break
        sleep 0.05
    done
    if [ "$hn_ready" -ne 1 ]; then
        kill_group "$hnpid"
        bad "$PROTO: restart: could not hold $new_story active ($(status_of "$RUN_DIR/hold-new.out"))"
        return
    fi

    bg env READER_PORT_HOLD_GO="$RUN_DIR/hold.go" \
        "$PROBE" -c "$RUN_DIR/hold.json" hold "$CHRONICLE" "$kill_story" "$kstart" "$kend" \
        > "$RUN_DIR/hold.out" 2>&1
    local hpid=$BG_PID
    deadline=$((SECONDS + 30))
    local ready=0
    while [ "$SECONDS" -lt "$deadline" ]; do
        if grep -q '^HOLD_READY$' "$RUN_DIR/hold.out" 2> /dev/null; then
            ready=1
            break
        fi
        running "$hpid" || break
        sleep 0.05
    done
    if [ "$ready" -ne 1 ]; then
        kill_group "$hpid"
        : > "$RUN_DIR/release-new.go"
        wait "$hnpid" 2> /dev/null || true
        kill_group "$hnpid"
        bad "$PROTO: restart: victim exited before HOLD_READY ($(status_of "$RUN_DIR/hold.out"))"
        return
    fi

    local kpid
    kpid=$(keeper_pid 1)
    if [ -z "$kpid" ] || ! pause_pid "$kpid"; then
        kill_group "$hpid"
        : > "$RUN_DIR/release-new.go"
        wait "$hnpid" 2> /dev/null || true
        kill_group "$hnpid"
        bad "$PROTO: restart: could not SIGSTOP keeper 1"
        return
    fi

    local hold_go_ms
    hold_go_ms=$(now_ms)
    : > "$RUN_DIR/hold.go"

    deadline=$((SECONDS + 10))
    local inflight=0
    while [ "$SECONDS" -lt "$deadline" ]; do
        if grep -qE '^REPLAY_IN_FLIGHT( |$)' "$RUN_DIR/hold.out" 2> /dev/null; then
            inflight=1
            break
        fi
        running "$hpid" || break
        sleep 0.05
    done
    if [ "$inflight" -ne 1 ]; then
        kill_group "$hpid"
        resume_pid "$kpid"
        : > "$RUN_DIR/release-new.go"
        wait "$hnpid" 2> /dev/null || true
        kill_group "$hnpid"
        bad "$PROTO: restart: victim ReplayStory was not observed in flight ($(status_of "$RUN_DIR/hold.out"))"
        return
    fi

    kill -KILL -- "-$hpid" 2> /dev/null || true
    local krc=0
    wait "$hpid" || krc=$?
    kill_group "$hpid"
    if [ "$krc" -ne 137 ]; then
        resume_pid "$kpid"
        : > "$RUN_DIR/release-new.go"
        wait "$hnpid" 2> /dev/null || true
        kill_group "$hnpid"
        bad "$PROTO: restart: victim wait status $krc, wanted 137 (SIGKILL)"
        return
    fi
    local vport
    vport=$(query_port_of "$RUN_DIR/hold.out")
    if [ "$vport" != "$query_port" ]; then
        resume_pid "$kpid"
        : > "$RUN_DIR/release-new.go"
        wait "$hnpid" 2> /dev/null || true
        kill_group "$hnpid"
        bad "$PROTO: restart: victim query port ${vport}, wanted $query_port"
        return
    fi

    # Start the replacement on the same fixed port while the keeper is paused.
    local bound=0 tries=0 apid="" tend=$((SECONDS + 4))
    while [ "$SECONDS" -lt "$tend" ]; do
        tries=$((tries + 1))
        rm -f "$RUN_DIR/replay.go"
        bg env READER_PORT_REPLAY_GO="$RUN_DIR/replay.go" \
            "$PROBE" -c "$RUN_DIR/anew.json" read-once \
            "$CHRONICLE" "$new_story" "$nstart" "$nend" \
            > "$RUN_DIR/anew.out" 2>&1
        apid=$BG_PID
        local bdeadline=$((SECONDS + 3))
        bound=0
        while [ "$SECONDS" -lt "$bdeadline" ]; do
            if grep -q '^BOUND$' "$RUN_DIR/anew.out" 2> /dev/null; then
                bound=1
                break
            fi
            running "$apid" || break
            sleep 0.05
        done
        if [ "$bound" -eq 1 ] && [ "$(query_port_of "$RUN_DIR/anew.out")" = "$query_port" ]; then
            break
        fi
        kill_group "$apid"
        apid=""
        bound=0
        sleep 0.1
    done
    if [ "$bound" -ne 1 ] || [ -z "$apid" ]; then
        resume_pid "$kpid"
        : > "$RUN_DIR/release-new.go"
        wait "$hnpid" 2> /dev/null || true
        kill_group "$hnpid"
        bad "$PROTO: restart: replacement did not bind port $query_port while keeper was paused (tries $tries, $(status_of "$RUN_DIR/anew.out"))"
        return
    fi

    # Stagger anew's ReplayStory so its attempt_ms fetch expires ~3.2 s after
    # the victim's, guaranteeing the victim's stale reply arrives while anew's
    # query_id 1 is still pending on the paused keeper.
    local target_ms=$((hold_go_ms + anew_delay_ms))
    local latest_ms=$((hold_go_ms + attempt_ms - 500))
    local now
    now=$(now_ms)
    if [ "$now" -lt "$target_ms" ]; then
        local sleep_ms=$((target_ms - now))
        sleep "$(awk -v ms="$sleep_ms" 'BEGIN { printf "%.3f", ms / 1000.0 }')"
    fi
    now=$(now_ms)
    if [ "$now" -ge "$latest_ms" ]; then
        kill_group "$apid"
        resume_pid "$kpid"
        : > "$RUN_DIR/release-new.go"
        wait "$hnpid" 2> /dev/null || true
        kill_group "$hnpid"
        bad "$PROTO: restart: replacement setup took $((now - hold_go_ms))ms, too close to attempt_ms=${attempt_ms}ms"
        return
    fi

    local player_log="$MONITOR_DIR/chrono-player-1.log"
    local anew_log="$RUN_DIR/anew.log"
    local player_log_mark=0 anew_log_mark=0
    if [ -f "$player_log" ]; then
        player_log_mark=$(wc -l < "$player_log")
    fi
    if [ -f "$anew_log" ]; then
        anew_log_mark=$(wc -l < "$anew_log")
    fi

    : > "$RUN_DIR/replay.go"

    # Require anew's ReplayStory to be observed in flight before victim's
    # keeper fetch expires, and record the timestamp REPLAY_IN_FLIGHT was
    # printed so ts_order_ok can enforce strict chronological ordering.
    local anew_inflight=0 anew_inflight_ts="" ideadline=$((SECONDS + 5))
    while [ "$SECONDS" -lt "$ideadline" ]; do
        if grep -qE '^REPLAY_IN_FLIGHT( |$)' "$RUN_DIR/anew.out" 2> /dev/null; then
            anew_inflight=1
            anew_inflight_ts=$(sed -n 's/^REPLAY_IN_FLIGHT //p' "$RUN_DIR/anew.out" | tail -1)
            break
        fi
        running "$apid" || break
        sleep 0.05
    done
    if [ "$anew_inflight" -ne 1 ] || [ -z "$anew_inflight_ts" ]; then
        kill_group "$apid"
        resume_pid "$kpid"
        : > "$RUN_DIR/release-new.go"
        wait "$hnpid" 2> /dev/null || true
        kill_group "$hnpid"
        bad "$PROTO: restart: replacement ReplayStory was not observed in flight ($(status_of "$RUN_DIR/anew.out"))"
        return
    fi

    # Wait while keeper 1 is still paused for:
    #   1. the player to finish the victim's query (hot fetch timeout + HDF5
    #      archive read of kill_story's 8 events), and
    #   2. anew's ClientQueryService to log that it pulled and rejected the
    #      victim's query_id 1 reply due to a session mismatch.
    local victim_answered=0 stale_rejected=0
    local vdeadline=$((SECONDS + (attempt_ms / 1000) + 6))
    local ra_pat="\[ReadingAgent\] Read [1-9][0-9]* StoryChunks for query 1 Chronicle=${CHRONICLE}, Story=${kill_story}, TimeRange=\[${kstart}, ${kend}\)"
    local pb_kill_pat="\[PlaybackService\] query_id 1 story_id .* range ${kstart}-${kend} "
    local pb_new_pat="\[PlaybackService\] query_id 1 story_id .* range ${nstart}-${nend} "
    local reject_pat="\[ClientQueryService\] rejected replay response for query_id 1: session [0-9]+:[0-9]+:[0-9]+:[0-9]+ != expected [0-9]+:[0-9]+:[0-9]+:[0-9]+"
    while [ "$SECONDS" -lt "$vdeadline" ]; do
        if [ "$victim_answered" -eq 0 ] && [ -f "$player_log" ] &&
            tail -n +$((player_log_mark + 1)) "$player_log" | grep -qE "$ra_pat"; then
            victim_answered=1
        fi
        if [ "$stale_rejected" -eq 0 ] && [ -f "$anew_log" ] &&
            tail -n +$((anew_log_mark + 1)) "$anew_log" | grep -qE "$reject_pat"; then
            stale_rejected=1
        fi
        if [ "$victim_answered" -eq 1 ] && [ "$stale_rejected" -eq 1 ]; then
            break
        fi
        sleep 0.05
    done

    # Confirm anew is still pending in ReplayStory after rejecting the stale
    # reply and before resuming keeper 1.
    local anew_alive_after_stale=0
    if [ "$stale_rejected" -eq 1 ] && running "$apid"; then
        anew_alive_after_stale=1
    fi

    local keeper_resume_ts
    keeper_resume_ts=$(wall_ts)
    resume_pid "$kpid"

    local rc=0 wdeadline=$((SECONDS + 40))
    while running "$apid" && [ "$SECONDS" -lt "$wdeadline" ]; do
        sleep 0.1
    done
    if running "$apid"; then
        kill_group "$apid"
        rc=124
    else
        wait "$apid" || rc=$?
        kill_group "$apid"
    fi

    : > "$RUN_DIR/release-new.go"
    local hndeadline=$((SECONDS + 15))
    while running "$hnpid" && [ "$SECONDS" -lt "$hndeadline" ]; do
        sleep 0.1
    done
    kill_group "$hnpid"

    local listen_line="" victim_pb_line="" victim_ra_line="" stale_reject_line="" anew_pb_line=""
    if [ -f "$anew_log" ]; then
        listen_line=$(grep -F "Reader query service listening at " "$anew_log" | tail -1 || true)
        stale_reject_line=$(tail -n +$((anew_log_mark + 1)) "$anew_log" | grep -E "$reject_pat" | head -1 || true)
    fi
    if [ -f "$player_log" ]; then
        victim_pb_line=$(tail -n +$((player_log_mark + 1)) "$player_log" | grep -E "$pb_kill_pat" | head -1 || true)
        victim_ra_line=$(tail -n +$((player_log_mark + 1)) "$player_log" | grep -E "$ra_pat" | head -1 || true)
        anew_pb_line=$(tail -n +$((player_log_mark + 1)) "$player_log" | grep -E "$pb_new_pat" | head -1 || true)
    fi

    local listen_ts victim_pb_ts victim_ra_ts stale_reject_ts anew_pb_ts got_sess exp_sess ts_order_ok=0
    listen_ts=$(log_ts_of "$listen_line")
    victim_pb_ts=$(log_ts_of "$victim_pb_line")
    victim_ra_ts=$(log_ts_of "$victim_ra_line")
    stale_reject_ts=$(log_ts_of "$stale_reject_line")
    anew_pb_ts=$(log_ts_of "$anew_pb_line")
    got_sess=$(printf '%s\n' "$stale_reject_line" | sed -n 's/.*session \([0-9:]\+\) != expected \([0-9:]\+\).*/\1/p')
    exp_sess=$(printf '%s\n' "$stale_reject_line" | sed -n 's/.*session \([0-9:]\+\) != expected \([0-9:]\+\).*/\2/p')
    if [ -n "$got_sess" ] && [ -n "$exp_sess" ] && [ "$got_sess" != "$exp_sess" ] &&
        ts_le "$listen_ts" "$anew_inflight_ts" &&
        ts_le "$anew_inflight_ts" "$victim_pb_ts" &&
        ts_le "$victim_pb_ts" "$victim_ra_ts" &&
        ts_le "$victim_ra_ts" "$stale_reject_ts" &&
        ts_le "$stale_reject_ts" "$keeper_resume_ts" &&
        ts_le "$keeper_resume_ts" "$anew_pb_ts"; then
        ts_order_ok=1
    fi

    [ -n "$listen_line" ] && note "  anew listen: $listen_line"
    note "  anew REPLAY_IN_FLIGHT: $anew_inflight_ts"
    [ -n "$victim_pb_line" ] && note "  victim query after REPLAY_IN_FLIGHT: $victim_pb_line"
    [ -n "$victim_ra_line" ] && note "  victim archive read after REPLAY_IN_FLIGHT: $victim_ra_line"
    [ -n "$stale_reject_line" ] && note "  anew stale rejection before SIGCONT: $stale_reject_line"
    note "  keeper SIGCONT: $keeper_resume_ts"
    [ -n "$anew_pb_line" ] && note "  anew query after SIGCONT: $anew_pb_line"

    if [ "$bound" -eq 1 ] && [ "$anew_inflight" -eq 1 ] && [ "$victim_answered" -eq 1 ] &&
        [ "$stale_rejected" -eq 1 ] && [ "$anew_alive_after_stale" -eq 1 ] && [ "$ts_order_ok" -eq 1 ] &&
        [ -n "$victim_pb_line" ] && [ -n "$victim_ra_line" ] && [ -n "$stale_reject_line" ] &&
        [ -n "$anew_pb_line" ] && [ "$rc" -eq 0 ] &&
        grep -q '^REPLAY_STATUS CL_SUCCESS$' "$RUN_DIR/anew.out" &&
        [ "$(query_port_of "$RUN_DIR/anew.out")" = "$query_port" ] &&
        same_events "$RUN_DIR/anew.out" "$RUN_DIR/new.out" &&
        ! grep -q "^EVENT ${kill_story}#" "$RUN_DIR/anew.out"; then
        ok "$PROTO: SIGKILL during ReplayStory (wait 137) on query port $query_port; replacement logged session-mismatch rejection for query_id 1 ($got_sess != $exp_sess) at $stale_reject_ts (after REPLAY_IN_FLIGHT $anew_inflight_ts and before keeper SIGCONT $keeper_resume_ts) and got only $new_story (tries $tries)"
    else
        bad "$PROTO: restart port $query_port bound=$bound inflight=$anew_inflight victim_answered=$victim_answered stale_rejected=$stale_rejected alive_after_stale=$anew_alive_after_stale ts_order_ok=$ts_order_ok victim_pb=$([ -n "$victim_pb_line" ] && echo 1 || echo 0) victim_ra=$([ -n "$victim_ra_line" ] && echo 1 || echo 0) reject_line=$([ -n "$stale_reject_line" ] && echo 1 || echo 0) anew_pb=$([ -n "$anew_pb_line" ] && echo 1 || echo 0) exit=$rc tries=$tries ($(status_of "$RUN_DIR/anew.out"))"
    fi
}

check_held_port()
{
    local core_dir="$RUN_DIR/cores" rc=0 port=""
    mkdir -p "$core_dir"
    bg python3 -u -c '
import socket
import time
s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
s.bind(("127.0.0.1", 0))
s.listen(1)
print(s.getsockname()[1], flush=True)
time.sleep(3600)
' > "$RUN_DIR/holder.port" 2> "$RUN_DIR/holder.err"
    local holder_pid=$BG_PID
    local deadline=$((SECONDS + 10))
    while [ "$SECONDS" -lt "$deadline" ]; do
        if [ -s "$RUN_DIR/holder.port" ]; then
            port=$(head -1 "$RUN_DIR/holder.port")
            break
        fi
        running "$holder_pid" || break
        sleep 0.1
    done
    if [ -z "$port" ]; then
        kill_group "$holder_pid"
        bad "$PROTO: held port: the python socket did not bind ($(tr '\n' ' ' < "$RUN_DIR/holder.err"))"
        return
    fi
    make_client_conf "$RUN_DIR/busy.json" "$RUN_DIR/busy.log" "$port" || {
        kill_group "$holder_pid"
        bad "$PROTO: held port: client conf failed"
        return
    }
    bg bash -c 'cd "$1" && ulimit -c unlimited && exec timeout 30 "$2" -c "$3" read-once "$4" unused 0 1' \
        _ "$core_dir" "$PROBE" "$RUN_DIR/busy.json" "$CHRONICLE" > "$RUN_DIR/busy.out" 2>&1
    local bpid=$BG_PID
    wait "$bpid" || rc=$?
    kill_group "$bpid"
    kill_group "$holder_pid"
    local cores
    cores=$(find "$core_dir" "$RUN_DIR" -type f \( -name 'core' -o -name 'core.*' -o -name 'vgcore.*' \) 2> /dev/null)
    if [ "$rc" -eq 124 ]; then
        bad "$PROTO: held port $port: probe timed out (exit 124)"
    elif [ "$rc" -eq 224 ] && grep -q '^status=-32 CL_ERR_QUERY_SERVICE_UNAVAILABLE$' "$RUN_DIR/busy.out" &&
        [ -z "$cores" ]; then
        ok "$PROTO: a reader on a port held by another process exited 224 (main returned -32) and left no core file"
    else
        bad "$PROTO: held port $port: exit $rc, cores '${cores:-none}', $(status_of "$RUN_DIR/busy.out")"
    fi
}

run_protocol()
{
    PROTO="$1"
    run_pass=0
    run_fail=0
    local ptag
    case "$PROTO" in
        ofi+tcp) ptag=tcp ;;
        ofi+sockets) ptag=soc ;;
        *) ptag=$(printf '%s' "$PROTO" | tr -c 'A-Za-z0-9' _) ;;
    esac
    RUN_DIR="$RUN_ROOT/${ptag}"
    DEPLOY_DIR="$RUN_DIR/deploy"
    MONITOR_DIR="$DEPLOY_DIR/monitor"
    MANIFEST="$MONITOR_DIR/lifecycle/deployment.json"
    CLIENT_CONF="$DEPLOY_DIR/conf/default-chrono-client-conf.json"
    STARTED=()
    DEPLOY_ID=""
    DEPLOYED=0

    mkdir -p "$RUN_DIR"
    note "=== protocol $PROTO (run dir $RUN_DIR, deploy dir $DEPLOY_DIR) ==="

    local running_now
    running_now=$(any_daemons)
    if [ -n "$running_now" ]; then
        note "$PROTO: ChronoLog daemons are already running; not killing them"
        local pid
        for pid in $running_now; do
            note "    $pid $(argv0 "$pid")"
        done
        bad "$PROTO: daemons were already running"
        return
    fi

    mkdir -p "$DEPLOY_DIR/conf" && ln -s "$WORK_DIR/bin" "$DEPLOY_DIR/bin" && ln -s "$WORK_DIR/lib" "$DEPLOY_DIR/lib" || {
        bad "$PROTO: cannot create private deploy dir $DEPLOY_DIR"
        return
    }
    jq --arg proto "$PROTO" \
        '(.. | objects | select(has("protocol_conf")) | .protocol_conf) |= $proto |
         (.. | objects | select(has("extraction_protocol")) | .extraction_protocol) |= $proto' \
        "$INSTALL_TEMPLATE" > "$DEPLOY_DIR/conf/default-chrono-conf.json" || {
        bad "$PROTO: daemon conf patch failed"
        return
    }
    jq --arg proto "$PROTO" --arg log "$RUN_DIR/chrono-client.log" \
        '(.. | objects | select(has("protocol_conf")) | .protocol_conf) |= $proto |
         .chrono_client.Monitoring.monitor.file = $log' \
        "$INSTALL_CLIENT_CONF" > "$CLIENT_CONF" || {
        bad "$PROTO: client conf patch failed"
        return
    }

    note "deploying 1 keeper / 1 recording group over $PROTO in $DEPLOY_DIR"
    local deploy_began=$SECONDS deploy_rc=0
    launch_deployment || deploy_rc=$?
    if [ "$deploy_rc" -ne 0 ]; then
        bad "$PROTO: deploy failed (exit $deploy_rc; see $RUN_DIR/deploy.log)"
        stop_deployment || bad "$PROTO: teardown after failed deploy left daemons running"
        return
    fi
    note "deploy -d took $((SECONDS - deploy_began))s (id ${DEPLOY_ID:-none})"
    sleep "$REGISTER_WAIT_SECS"
    record_daemons
    local up
    up=$(started_alive)
    if [ "$up" -ne 4 ]; then
        bad "$PROTO: expected 4 daemons, found $up"
        stop_deployment || bad "$PROTO: teardown left daemons running"
        return
    fi

    local shared="sh-${ptag}-$$" kill_story="kill-${ptag}-$$" new_story="new-${ptag}-$$"
    local shared_start shared_end kill_start kill_end new_start new_end
    if ! write_story "$kill_story" "$RUN_DIR/kill.out"; then
        bad "$PROTO: writing $kill_story failed ($(status_of "$RUN_DIR/kill.out"))"
        stop_deployment || bad "$PROTO: teardown left daemons running"
        return
    fi
    kill_start=$W_START
    kill_end=$W_END
    if ! write_story "$shared" "$RUN_DIR/shared.out"; then
        bad "$PROTO: writing $shared failed ($(status_of "$RUN_DIR/shared.out"))"
        stop_deployment || bad "$PROTO: teardown left daemons running"
        return
    fi
    shared_start=$W_START
    shared_end=$W_END
    if ! write_story "$new_story" "$RUN_DIR/new.out"; then
        bad "$PROTO: writing $new_story failed ($(status_of "$RUN_DIR/new.out"))"
        stop_deployment || bad "$PROTO: teardown left daemons running"
        return
    fi
    new_start=$W_START
    new_end=$W_END

    # One reader waits out the keeper seal. The four below then start together
    # against a story that is already readable. That wait may poll a short reply.
    make_client_conf "$RUN_DIR/warm.json" "$RUN_DIR/warm.log" || {
        bad "$PROTO: warmup client conf failed"
        stop_deployment || bad "$PROTO: teardown left daemons running"
        return
    }
    local warm_rc=0
    bg timeout 90 "$PROBE" -c "$RUN_DIR/warm.json" read "$CHRONICLE" "$shared" "$shared_start" "$shared_end" \
        "$EVENT_COUNT" > "$RUN_DIR/warm.out" 2>&1
    local warm_pid=$BG_PID
    wait "$warm_pid" || warm_rc=$?
    kill_group "$warm_pid"
    if [ "$warm_rc" -ne 0 ] || ! same_events "$RUN_DIR/warm.out" "$RUN_DIR/shared.out"; then
        bad "$PROTO: the story was not readable before the four readers ($(status_of "$RUN_DIR/warm.out"))"
        stop_deployment || bad "$PROTO: teardown left daemons running"
        return
    fi

    check_four_readers "$shared" "$shared_start" "$shared_end"
    check_mpiexec "$shared" "$shared_start" "$shared_end"
    check_restart "$kill_story" "$kill_start" "$kill_end" "$new_story" "$new_start" "$new_end"
    check_held_port

    kill_probes || bad "$PROTO: probe cleanup left processes behind"
    stop_deployment || bad "$PROTO: teardown left daemons running (deploy_dir=$DEPLOY_DIR)"
    note "$PROTO: $run_pass passed, $run_fail failed"
}

# ---------------------------------------------------------------- setup ----
command -v jq > /dev/null || {
    note "jq not found"
    exit 2
}
command -v python3 > /dev/null || {
    note "python3 not found"
    exit 2
}
[ -x "$PROBE" ] || {
    note "probe not found at $PROBE"
    exit 2
}
[ -x "$MPIEXEC" ] || {
    note "mpiexec not found at $MPIEXEC"
    exit 2
}
[ -x "$DEPLOY" ] || {
    note "deploy script not found at $DEPLOY"
    exit 2
}
[ -d "$WORK_DIR/bin" ] && [ -d "$WORK_DIR/lib" ] || {
    note "$WORK_DIR has no bin or lib directory"
    exit 2
}
[ -f "$INSTALL_TEMPLATE" ] && [ -f "$INSTALL_CLIENT_CONF" ] || {
    note "install conf templates missing under $WORK_DIR/conf"
    exit 2
}
[ -d "$RUN_PARENT" ] && [ -w "$RUN_PARENT" ] || {
    note "RUN_PARENT $RUN_PARENT is not a writable directory"
    exit 2
}
[ "$(stat -c %d "$RUN_PARENT")" = "$(stat -c %d "$WORK_DIR")" ] || {
    note "RUN_PARENT $RUN_PARENT is not on the filesystem of $WORK_DIR"
    exit 2
}

running_daemons=$(any_daemons)
if [ -n "$running_daemons" ]; then
    note "ChronoLog daemons are running on this host; this test will not kill another install"
    for pid in $running_daemons; do
        note "    $pid $(argv0 "$pid")"
    done
    exit 2
fi

TEMPLATE_PROTO=$(jq -r '.chrono_keeper.KeeperRecordingService.rpc.protocol_conf' "$INSTALL_TEMPLATE")
if [ -z "${PROTOCOLS:-}" ]; then
    PROTOCOLS="$TEMPLATE_PROTO"
    if [ "$TEMPLATE_PROTO" = "ofi+tcp" ]; then
        PROTOCOLS="$PROTOCOLS ofi+sockets"
    else
        PROTOCOLS="$PROTOCOLS ofi+tcp"
    fi
fi

RUN_ROOT=$(mktemp -d "$RUN_PARENT/reader_port_test.XXXXXX") || {
    note "mktemp failed in $RUN_PARENT"
    exit 2
}
CLEANUP_LOG="$RUN_ROOT/cleanup.log"
: > "$CLEANUP_LOG"
trap finish EXIT
trap 'on_signal 130' INT
trap 'on_signal 143' TERM
note "run directory $RUN_ROOT"

total_start=$SECONDS
for proto in $PROTOCOLS; do
    run_protocol "$proto"
    sleep 2
done

COMPLETED=1
note "$PASS passed, $FAIL failed (warnings $WARN_COUNT) in $((SECONDS - total_start))s"
[ "$FAIL" -eq 0 ]
