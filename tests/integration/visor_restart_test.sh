#!/bin/bash
# Integration test for a visor that dies and restarts alone: the keepers,
# graphers, players and clients keep running, and the relaunched visor must
# rebuild its holds, leases, client records, rosters, pending stops and
# pending destroys from its SQLite catalog.
#
# Two keepers in two recording groups (one keeper, grapher and player each),
# acquisition_lease_secs 30, the keeper WAL off. The clients are
# chronolog-test-visor-restart-probe processes driven line by line, so one
# process can hold a story across the outage:
#
#   writer A holds two stories and writes one accepted event to each every
#   INTERVAL_MS; writer B holds one story and writes too; client C and
#   client D connect and hold nothing; a seeder writes and releases the
#   stories the destroys use, so they have archive files.
#
# Phase 1, one outage. The visor and writer B are killed with SIGKILL, the
# visor is relaunched DOWN_SECS later with deploy_local.sh --restart-visor
# (which finds it gone and only relaunches it), and client D is stopped with
# SIGSTOP for longer than one lease.
#
# Phase 2, two more restarts. Writer A acquires three more stories; two of
# them are on one keeper, K. The grapher of the destroy stories' group, G,
# is stopped with SIGSTOP, and a destroy of story D10 is not confirmed. The
# visor and keeper K are killed with SIGKILL and the visor relaunched; writer
# A releases one story of K, and story D9 is destroyed while G is not
# registered. Keeper K is relaunched with --restart-keeper before the destroy,
# so a recording group stays active. deploy_local.sh --restart-visor then
# restarts the running visor (SIGTERM, SIGKILL after 3 s, relaunch), and G
# gets SIGCONT and registers again.
#
# Checks, per protocol, one numbered PASS/FAIL line each, printed in step
# order at the end of the protocol's run (some are read from the daemon logs
# after the stop, when the keepers and the visor have flushed them):
#
#   1. Deployed: seven daemons Running, the visor conf has the patched lease.
#   2. Writer A acquired its two stories and writer B its one, both write,
#      and clients C and D connected.
#   3. The visor and writer B are gone after SIGKILL.
#   4. Every one of writer A's calls while the visor was down succeeded (the
#      count is printed), and no call of A failed in the whole run.
#   5. After the relaunch, both keepers, both graphers and both players each
#      logged "does not know this process" (the visor answered
#      CL_ERR_NOT_REGISTERED) and then "Registered again", within
#      REREGISTER_SECS of the relaunch, and the visor logged the registration
#      of two keepers, two graphers and two players in that time.
#   6. Writer A releases both stories with CL_SUCCESS without a new Connect,
#      and each story's keeper logs its stop after the release.
#   7. Replays of writer A's stories return every event A acknowledged,
#      before, during and after the outage, and nothing else.
#   8. Writer B's story is held until its lease expires: destroys sent every
#      2 s from the relaunch get CL_ERR_ACQUIRED until no earlier than one
#      lease after the relaunch started, and one gets CL_SUCCESS within one
#      lease plus the timer's second plus LEASE_SLACK_SECS after it ended.
#   9. A destroy of D9 sent while G is not registered answers CL_SUCCESS; a
#      re-create (acquire) of D9 gets CL_ERR_DESTROY_PENDING before and after
#      the visor restart that follows, while D9's archive files are still
#      there; after G registers again, the re-create succeeds, D9's files are
#      gone by then, and the visor logged sending G its pending destroys.
#  10. The destroy of D10 sent while G was stopped returns
#      CL_ERR_OUTCOME_UNCONFIRMED; after the restarts and G's SIGCONT, an
#      acquire of D10 succeeds, the visor logged sending the destroy again,
#      and D10's archive files are gone.
#  11. Client C, connected before the outage and holding nothing, acquires a
#      story after the relaunch without a new Connect, releases it and
#      disconnects with CL_SUCCESS.
#  12. Writer A's release of a story of keeper K while K is down answers
#      CL_SUCCESS. After K is relaunched, K's log shows the stop of that
#      story before the held start of A's other story on K, and that it had
#      no pipeline for it; the visor logged a pending stop sent to K and no
#      warning that a pending stop of that story was not confirmed.
#  13. After the relaunch, client E acquires one of writer A's stories (A
#      still holds it) and gets the same keepers as A, and E's replay of it
#      returns every event A acknowledged on it.
#  14. Client D, stopped with SIGSTOP longer than one lease after the
#      relaunch, gets CL_ERR_NO_CONNECTION for an acquire, then Disconnect
#      and Connect answer CL_SUCCESS and an acquire, release and disconnect
#      succeed.
#  15. deploy_local.sh --restart-visor on a running visor took at least the
#      3 s SIGTERM grace, gave the visor a new pid and left the other
#      daemons' pids alone; at the end deploy_local.sh -s succeeds and no
#      daemon is left.
#
# Expected result: 30/30 (15 per protocol) in about 15 minutes.
#
# The scenario runs with the template's protocol and then with the other of
# ofi+tcp and ofi+sockets (PROTOCOLS="..." overrides the list). FI_TCP_IFACE
# is lo unless set, for the probes; deploy_local.sh sets it for the daemons.
#
# The script patches the *installed* conf template (never the source tree)
# and restores it on exit. Each protocol's run starts with
# deploy_local.sh --clean on WORK_DIR, which removes the generated confs, the
# logs in work_dir/monitor, the archive in work_dir/output and the visor
# catalog, so the test refuses to start while daemons of WORK_DIR run or
# work_dir/wal exists. The visor and the keepers flush their logs at info,
# not the template's warning: the test kills some of them with SIGKILL and
# reads their logs afterwards. It needs BUILD_DIR for the probe. A failed run
# keeps its files and the daemon logs in the directory it prints.
#
# Usage: WORK_DIR=~/chronolog-install/chronolog BUILD_DIR=~/chronolog-build/Debug \
#        ./visor_restart_test.sh

set -u
unset WAL_ENABLED
# a probe that died must not kill the script through its fifo
trap '' PIPE

WORK_DIR="$(realpath -ms "${WORK_DIR:-$HOME/chronolog-install/chronolog}")"
BUILD_DIR="$(realpath -ms "${BUILD_DIR:-$HOME/chronolog-build/Debug}")"

MONITOR_DIR="$WORK_DIR/monitor"
OUTPUT_DIR="$WORK_DIR/output"
CONF_DIR="$WORK_DIR/conf"
CONF_TEMPLATE="$CONF_DIR/default-chrono-conf.json"
CLIENT_CONF="$CONF_DIR/default-chrono-client-conf.json"
DEPLOY="$WORK_DIR/tools/deploy/deploy_local.sh"
PROBE="$BUILD_DIR/tests/integration/visor-restart/chronolog-test-visor-restart-probe"
BACKUP="$CONF_TEMPLATE.visor_restart_backup"

CHRONICLE=VisorRestartChronicle
STORY_A1=HeldStory1
STORY_A2=HeldStory2
STORY_B=ExpiringStory
STORY_C=IdleClientStory
STORY_D=ReconnectStory

LEASE_SECS=30
INTERVAL_MS=100
PRE_SECS=10
DOWN_SECS=15
REREGISTER_SECS=15
# the wait after a relaunch before anything needs the daemons registered
REGISTER_WAIT_SECS=20
LEASE_SLACK_SECS=5
READY_DEADLINE=60
REPLAY_DEADLINE=180
ARCHIVE_DEADLINE=150
DESTROY_DEADLINE=120
SEED_EVENTS=20

PASS=0
FAIL=0

say() { echo -e "[visor_restart_test $(date +%H:%M:%S)] $*"; }

# check <step> pass|fail <message>: kept until the protocol's report
check() {
    if [ "$2" = pass ]; then
        RESULT[$1]="$1. PASS: $PROTO: $3"
    else
        RESULT[$1]="$1. FAIL: $PROTO: $3"
    fi
    say "(step $1 decided) ${RESULT[$1]}"
}

now_ms() { date +%s%3N; }

daemon_count() { pgrep -c -f "$WORK_DIR/bin/chrono-(visor|keeper|grapher|player) --config"; }

kill_daemons() {
    for bin in chrono-visor chrono-keeper chrono-grapher chrono-player; do
        pkill -CONT -f "$WORK_DIR/bin/$bin --config" 2> /dev/null
        pkill -9 -f "$WORK_DIR/bin/$bin --config" 2> /dev/null
    done
}

# daemon_pid visor | <component> <n>
daemon_pid() {
    if [ "$1" = visor ]; then
        pgrep -f "$WORK_DIR/bin/chrono-visor --config $CONF_DIR/chrono-visor-conf.json" | head -1
    else
        pgrep -f "$WORK_DIR/bin/chrono-$1 --config $CONF_DIR/chrono-$1-conf-$2.json" | head -1
    fi
}

deploy() {
    local label=$1
    shift
    "$DEPLOY" "$@" -w "$WORK_DIR" > "$RUN_DIR/deploy_$label.out" 2>&1
}

# --restart-visor, run once more when the new visor refused its sending port
# because it is in <catalog>.sender-ports: the documented response to that
# exit, and a chance collision with a port an earlier visor of this run used.
# A failure prints the last lines of the attempt that failed.
restart_visor() {
    local label=$1 log="$MONITOR_DIR/chrono-visor-1.log" before after rc
    before=$(grep -c 'Refusing startup on recent sending port' "$log" 2> /dev/null)
    deploy "$label" --restart-visor
    rc=$?
    after=$(grep -c 'Refusing startup on recent sending port' "$log" 2> /dev/null)
    if [ $rc -ne 0 ] && [ "${after:-0}" -gt "${before:-0}" ]; then
        say "$label: the visor refused a recent sending port; running --restart-visor again"
        label="${label}_retry"
        deploy "$label" --restart-visor
        rc=$?
    fi
    [ $rc -eq 0 ] || say "$label: --restart-visor failed: $(tail -3 "$RUN_DIR/deploy_$label.out" | paste -sd ' ')"
    return $rc
}

DAEMON_CONFS="chrono-visor-conf.json chrono-grapher-conf-1.json chrono-grapher-conf-2.json chrono-player-conf-1.json chrono-player-conf-2.json chrono-keeper-conf-1.json chrono-keeper-conf-2.json"

# the confs in DAEMON_CONFS whose daemon is not Running in its lifecycle file
not_ready() {
    local name conf pid state
    for name in $DAEMON_CONFS; do
        conf="$CONF_DIR/$name"
        state=$(jq -r '"\(.state) \(.status)"' "$conf.lifecycle.json" 2> /dev/null)
        pid=$(jq -r '.pid // empty' "$conf.lifecycle.json" 2> /dev/null)
        if [ "$state" != "Running 0" ]; then
            echo "$name: ${state:-no lifecycle file}"
        elif ! tr '\0' ' ' < "/proc/$pid/cmdline" 2> /dev/null | grep -qF -- "--config $conf"; then
            echo "$name: pid ${pid:-?} is not running with this conf"
        fi
    done
}

client_conf() { # <name> <query port>
    jq --arg proto "$PROTO" --arg log "$RUN_DIR/$1.client.log" --argjson port "$2" \
        '(.. | objects | select(has("protocol_conf")) | .protocol_conf) |= $proto |
         .chrono_client.ClientQueryService.rpc.service_base_port = $port |
         .chrono_client.RpcPolicy.control_ms = 15000 |
         .chrono_client.Monitoring.monitor.file = $log |
         .chrono_client.Monitoring.monitor.filesize = 104857600' "$CLIENT_CONF" > "$RUN_DIR/$1.conf.json"
}

# start_client <name> <query port>: a probe reading commands from a fifo
start_client() {
    local name=$1 fd
    client_conf "$name" "$2" || return 1
    mkfifo "$RUN_DIR/$name.in" || return 1
    "$PROBE" --config "$RUN_DIR/$name.conf.json" < "$RUN_DIR/$name.in" > "$RUN_DIR/$name.out" 2>&1 &
    PIDS[$name]=$!
    exec {fd}> "$RUN_DIR/$name.in"
    FDS[$name]=$fd
}

close_client() { # <name>: closes its fifo (the probe sees end of input) and kills what is left
    local name=$1
    local fd=${FDS[$name]:-}
    [ -n "$fd" ] && exec {fd}>&-
    unset "FDS[$name]"
    if [ -n "${PIDS[$name]:-}" ]; then
        kill -CONT "${PIDS[$name]}" 2> /dev/null
        sleep 0.2
        kill -9 "${PIDS[$name]}" 2> /dev/null
        wait "${PIDS[$name]}" 2> /dev/null
    fi
    unset "PIDS[$name]"
}

close_all_clients() {
    local name
    for name in "${!PIDS[@]}"; do close_client "$name"; done
    [ -n "${DESTROY_LOOP_PID:-}" ] && kill "$DESTROY_LOOP_PID" 2> /dev/null
    DESTROY_LOOP_PID=""
}

# send <name> <secs> <command...>: sends one command and waits up to <secs>
# for its last line, which goes to ANSWER (empty after the wait); FIELD3 is
# its status and FIELD4, FIELD5 what follows
send() {
    local name=$1 secs=$2
    shift 2
    TAG=$((TAG + 1))
    local tag="t$TAG" deadline=$((SECONDS + secs))
    echo "$tag $*" >&"${FDS[$name]}" 2> /dev/null
    ANSWER=""
    while :; do
        ANSWER=$(grep -E "^$tag (CONNECT|DISCONNECT|CREATE|ACQUIRE|RELEASE|DESTROY|WRITE|LOOP_STARTED|LOOP_STOPPED|REPLAY|QUIT)( |\$)" \
            "$RUN_DIR/$name.out" 2> /dev/null | tail -1)
        [ -n "$ANSWER" ] && break
        [ $SECONDS -ge $deadline ] && break
        sleep 0.2
    done
    LAST_TAG=$tag
    read -r _ _ FIELD3 FIELD4 FIELD5 _ <<< "$ANSWER"
    say "$name: $* -> ${ANSWER:-no answer in ${secs}s}"
    [ -n "$ANSWER" ]
}

# oneshot <label> <port> <command>...: a probe that runs the commands and
# exits; its output is $RUN_DIR/oneshot_<label>.out
oneshot() {
    local label=$1 port=$2 i=0 c
    shift 2
    client_conf "oneshot_$port" "$port"
    for c in "$@"; do
        i=$((i + 1))
        echo "o$i $c"
    done | timeout 120 "$PROBE" --config "$RUN_DIR/oneshot_$port.conf.json" > "$RUN_DIR/oneshot_$label.out" 2>&1
}

# the status oneshot <label> got for its command <COMMAND> (the last one)
oneshot_code() { awk -v c="$2" '$2 == c { s = $3 } END { print s }' "$RUN_DIR/oneshot_$1.out"; }

archive_files() { find "$OUTPUT_DIR/$CHRONICLE/$1" -maxdepth 1 -type f -name '*.h5' 2> /dev/null | wc -l; }

# EVENT lines of client output $1 for story $2: "<code> <time> <client> <index> <wall ns>"
events_of() { awk -v s="$CHRONICLE/$2" '$2 == "EVENT" && $3 == s { print $4, $5, $6, $7, $8 }' "$RUN_DIR/$1.out"; }

acked_ids() { events_of "$1" "$2" | awk '$1 == "CL_SUCCESS" { print $2, $3, $4 }' | sort -u; }

# the identities of the REPLAYED lines of tag $2 in client output $1
replayed_ids() { awk -v t="$2" '$1 == t && $2 == "REPLAYED" { print $3, $4, $5 }' "$RUN_DIR/$1.out" | sort -u; }

missing() { comm -23 "$1" "$2" | wc -l; } # lines of sorted $1 not in sorted $2

keeper_of_port() { # the keeper index whose recording port is $1
    local n
    for n in 1 2; do
        [ "$(jq -r '.chrono_keeper.KeeperRecordingService.rpc.service_base_port' "$CONF_DIR/chrono-keeper-conf-$n.json")" = "$1" ] &&
            { echo "$n"; return; }
    done
}

# the log lines of a daemon ("visor" or "<component>-<n>"), launch logs excluded
daemon_log() {
    local f
    for f in "$MONITOR_DIR"/chrono-$1*.log; do
        case "$f" in *.launch.log) continue ;; esac
        [ -f "$f" ] && cat "$f"
    done
}

# "<epoch ms> <line>" for each log line of daemon $1 that matches the
# extended regex $2 and is not older than epoch ms $3
log_after() {
    daemon_log "$1" | grep -E -- "$2" | while IFS= read -r line; do
        local ts ms
        ts=$(sed -n 's/^\[\([0-9-]* [0-9:.]*\)\].*/\1/p' <<< "$line")
        [ -n "$ts" ] || continue
        ms=$(date -d "$ts" +%s%3N 2> /dev/null) || continue
        [ "$ms" -ge "$3" ] && echo "$ms $line"
    done
}

first_ms_after() { log_after "$@" | head -1 | cut -d' ' -f1; }

# destroy_loop <label> <story> <until epoch ms>: one destroy every 2 s from a
# new client until CL_SUCCESS; "<epoch ms> <code>" per attempt to <label>.attempts
destroy_loop() {
    local n=0 code started
    : > "$RUN_DIR/$1.attempts"
    while [ "$(now_ms)" -lt "$3" ]; do
        n=$((n + 1))
        started=$(now_ms)
        oneshot "$1_$n" 5578 connect "destroy $CHRONICLE $2" disconnect
        code=$(oneshot_code "$1_$n" DESTROY)
        echo "$started ${code:-none}" >> "$RUN_DIR/$1.attempts"
        [ "$code" = CL_SUCCESS ] && break
        sleep 2
    done
}

# ------------------------------------------------------------ scenario ----
run_scenario() {
    PROTO=$1
    RUN_DIR="$RUN_ROOT/${PROTO//[^a-z0-9]/_}"
    mkdir -p "$RUN_DIR"
    unset RESULT PIDS FDS
    declare -gA RESULT=() PIDS=() FDS=()
    late_id=()
    TAG=0
    DESTROY_LOOP_PID=""
    say "=== protocol $PROTO (files in $RUN_DIR) ==="

    jq --arg proto "$PROTO" --argjson lease "$LEASE_SECS" \
        '(.. | objects | select(has("protocol_conf")) | .protocol_conf) |= $proto |
        (.. | objects | select(has("extraction_protocol")) | .extraction_protocol) |= $proto |
        .chrono_visor.acquisition_lease_secs = $lease |
        .chrono_visor.Monitoring.monitor.flushlevel = "info" |
        .chrono_keeper.Monitoring.monitor.flushlevel = "info" |
        .chrono_keeper.DataStoreInternals.shutdown_confirm_timeout_secs = 60 |
        .chrono_grapher.DataStoreInternals.story_chunk_duration_secs = 10 |
        .chrono_grapher.DataStoreInternals.acceptance_window_secs = 20 |
        (.. | objects | select(has("filesize")) | .filesize) |= 104857600' \
        "$BACKUP" > "$CONF_TEMPLATE.visor_restart_patched" || { check 1 fail "conf patch failed"; return 1; }
    mv -f "$CONF_TEMPLATE.visor_restart_patched" "$CONF_TEMPLATE"

    # ------------------------------------------------------ 1. deploy ----
    kill_daemons
    sleep 1
    if ! deploy clean -c || ! deploy start -d -k 2 -r 2; then
        check 1 fail "deploy_local.sh --clean or --start failed: $(tail -3 "$RUN_DIR"/deploy_clean.out "$RUN_DIR"/deploy_start.out | paste -sd ' ')"
        return 1
    fi
    local deadline=$((SECONDS + READY_DEADLINE)) waiting
    while waiting=$(not_ready) && [ -n "$waiting" ] && [ $SECONDS -lt $deadline ]; do sleep 1; done
    local lease
    lease=$(jq -r '.chrono_visor.acquisition_lease_secs' "$CONF_DIR/chrono-visor-conf.json")
    if [ -z "$waiting" ] && [ "$lease" = "$LEASE_SECS" ]; then
        check 1 pass "deployed 2 keepers in 2 recording groups; all 7 daemons Running; acquisition_lease_secs $lease"
    else
        check 1 fail "not ready after ${READY_DEADLINE}s: $(paste -sd ';' <<< "$waiting"); lease in the visor conf: $lease"
        return 1
    fi

    # -------------------------------------------- the destroy stories ----
    # eight candidates; D9 and D10 are two on one keeper, so one grapher, G,
    # holds the files of both
    start_client seed 5576
    send seed 30 connect
    send seed 30 create "$CHRONICLE"
    local c port
    declare -A cand_port=()
    for c in DestroyCandidate1 DestroyCandidate2 DestroyCandidate3 DestroyCandidate4 \
        DestroyCandidate5 DestroyCandidate6 DestroyCandidate7 DestroyCandidate8; do
        send seed 30 acquire "$CHRONICLE" "$c" && [ "$FIELD3" = CL_SUCCESS ] || continue
        cand_port[$c]=$FIELD5
        send seed 30 write "$CHRONICLE" "$c" "$SEED_EVENTS"
        send seed 30 release "$CHRONICLE" "$c"
    done
    send seed 30 disconnect
    close_client seed
    local g_port=""
    for port in $(printf '%s\n' "${cand_port[@]}" | sort | uniq -c | awk '$1 >= 2 { print $2 }' | head -1); do g_port=$port; done
    D9=""
    D10=""
    for c in $(printf '%s\n' "${!cand_port[@]}" | sort); do
        [ "${cand_port[$c]}" = "$g_port" ] || continue
        if [ -z "$D9" ]; then D9=$c; elif [ -z "$D10" ]; then D10=$c; fi
    done
    G=$(keeper_of_port "$g_port")
    say "destroy stories: D9=$D9 D10=$D10 on keeper port $g_port, recording group and grapher ${G:-?}"

    # ------------------------------------------- 2. writers and clients ----
    start_client A 5571
    start_client B 5572
    start_client C 5573
    start_client D 5574
    local a_ok=0 b_ok=0 cd_ok=0
    send A 30 connect && [ "$FIELD3" = CL_SUCCESS ] && a_ok=1
    send A 30 acquire "$CHRONICLE" "$STORY_A1" && [ "$FIELD3" = CL_SUCCESS ] || a_ok=0
    A1_ID=$FIELD4
    A1_PORTS=$FIELD5
    send A 30 acquire "$CHRONICLE" "$STORY_A2" && [ "$FIELD3" = CL_SUCCESS ] || a_ok=0
    A2_ID=$FIELD4
    A2_PORTS=$FIELD5
    send A 10 loop "$INTERVAL_MS" "$CHRONICLE/$STORY_A1" "$CHRONICLE/$STORY_A2" || a_ok=0
    A_LOOP_TAG=$LAST_TAG
    send B 30 connect && [ "$FIELD3" = CL_SUCCESS ] && b_ok=1
    send B 30 acquire "$CHRONICLE" "$STORY_B" && [ "$FIELD3" = CL_SUCCESS ] || b_ok=0
    send B 10 loop "$INTERVAL_MS" "$CHRONICLE/$STORY_B" || b_ok=0
    send C 30 connect && [ "$FIELD3" = CL_SUCCESS ] && send D 30 connect && [ "$FIELD3" = CL_SUCCESS ] && cd_ok=1
    sleep "$PRE_SECS"
    local a_acked b_acked
    a_acked=$(grep -c " EVENT .* CL_SUCCESS " "$RUN_DIR/A.out")
    b_acked=$(grep -c " EVENT .* CL_SUCCESS " "$RUN_DIR/B.out")
    if [ $a_ok -eq 1 ] && [ $b_ok -eq 1 ] && [ $cd_ok -eq 1 ] && [ "$a_acked" -gt 0 ] && [ "$b_acked" -gt 0 ]; then
        check 2 pass "writer A holds $STORY_A1 (keeper port $A1_PORTS) and $STORY_A2 (port $A2_PORTS) and writer B $STORY_B; $a_acked and $b_acked events acknowledged; clients C and D connected"
    else
        check 2 fail "writer A ok=$a_ok ($a_acked acked), writer B ok=$b_ok ($b_acked acked), clients C and D connected=$cd_ok"
    fi

    # ------------------------------------------------- 3. the outage ----
    local visor_pid
    visor_pid=$(daemon_pid visor)
    kill -9 "$visor_pid" "${PIDS[B]}" 2> /dev/null
    KILL1_MS=$(now_ms)
    sleep 1
    if [ -n "$visor_pid" ] && ! kill -0 "$visor_pid" 2> /dev/null && ! kill -0 "${PIDS[B]}" 2> /dev/null; then
        check 3 pass "the visor (pid $visor_pid) and writer B (pid ${PIDS[B]}) were killed with SIGKILL"
    else
        check 3 fail "the visor (pid ${visor_pid:-none}) or writer B is still running after SIGKILL"
    fi
    sleep "$DOWN_SECS"

    # ------------------------------------------------- 5. the relaunch ----
    R1_START_MS=$(now_ms)
    restart_visor restart1
    local r1_rc=$?
    R1_END_MS=$(now_ms)
    say "--restart-visor exit $r1_rc after $((R1_END_MS - R1_START_MS)) ms"
    destroy_loop expiry "$STORY_B" $((R1_END_MS + (LEASE_SECS + 1 + LEASE_SLACK_SECS + 10) * 1000)) &
    DESTROY_LOOP_PID=$!
    kill -STOP "${PIDS[D]}"
    D_STOP_MS=$(now_ms)
    sleep "$REGISTER_WAIT_SECS"

    # -------------------------------------- 4. writes while it was down ----
    local down_calls down_bad a_bad
    down_calls=$(events_of A "$STORY_A1"; events_of A "$STORY_A2")
    down_bad=$(awk -v k="$KILL1_MS" -v r="$R1_END_MS" '$5 / 1e6 > k && $5 / 1e6 < r && $1 != "CL_SUCCESS"' <<< "$down_calls" | wc -l)
    local down_n
    down_n=$(awk -v k="$KILL1_MS" -v r="$R1_END_MS" '$5 / 1e6 > k && $5 / 1e6 < r' <<< "$down_calls" | wc -l)
    a_bad=$(awk '$1 != "CL_SUCCESS"' <<< "$down_calls" | wc -l)
    if [ "$down_n" -gt 0 ] && [ "$down_bad" -eq 0 ] && [ "$a_bad" -eq 0 ]; then
        check 4 pass "all $down_n of writer A's calls while the visor was down succeeded, and none of its calls so far failed"
    else
        check 4 fail "writer A made $down_n calls while the visor was down, $down_bad failed; $a_bad of its calls so far failed: $(awk '$1 != "CL_SUCCESS" { c[$1]++ } END { for(k in c) printf "%s=%d ", k, c[k] }' <<< "$down_calls")"
    fi

    # ------------------------------------- 11. a client with no holds ----
    local c_acq c_rel c_disc
    send C 30 acquire "$CHRONICLE" "$STORY_C"
    c_acq=$FIELD3
    send C 30 release "$CHRONICLE" "$STORY_C"
    c_rel=$FIELD3
    send C 30 disconnect
    c_disc=$FIELD3
    if [ "$c_acq" = CL_SUCCESS ] && [ "$c_rel" = CL_SUCCESS ] && [ "$c_disc" = CL_SUCCESS ]; then
        check 11 pass "client C, connected before the outage with no holds, acquired and released $STORY_C and disconnected with CL_SUCCESS, with no new Connect"
    else
        check 11 fail "client C after the relaunch: acquire ${c_acq:-no answer}, release ${c_rel:-no answer}, disconnect ${c_disc:-no answer}"
    fi
    close_client C

    # ---------------------------------- 13. a second client, same keepers ----
    start_client E 5575
    local e_acq e_ports
    send E 30 connect
    send E 30 acquire "$CHRONICLE" "$STORY_A1"
    e_acq=$FIELD3
    e_ports=$FIELD5
    send A 30 stop
    sleep 1
    acked_ids A "$STORY_A1" > "$RUN_DIR/acked_A1.ids"
    acked_ids A "$STORY_A2" > "$RUN_DIR/acked_A2.ids"
    local e_status="" e_missing=-1 e_got=0
    deadline=$((SECONDS + REPLAY_DEADLINE))
    while [ "$e_acq" = CL_SUCCESS ]; do
        send E 200 replay "$CHRONICLE" "$STORY_A1"
        e_status=$FIELD3
        replayed_ids E "$LAST_TAG" > "$RUN_DIR/replay_E.ids"
        e_got=$(wc -l < "$RUN_DIR/replay_E.ids")
        e_missing=$(missing "$RUN_DIR/acked_A1.ids" "$RUN_DIR/replay_E.ids")
        [ "$e_missing" -eq 0 ] && break
        [ $SECONDS -ge $deadline ] && break
        sleep 10
    done
    if [ "$e_acq" = CL_SUCCESS ] && [ "$e_ports" = "$A1_PORTS" ] && [ "$e_missing" -eq 0 ]; then
        check 13 pass "client E acquired $STORY_A1, still held by writer A, and got A's keepers (port $e_ports); its replay returned all $(wc -l < "$RUN_DIR/acked_A1.ids") events A acknowledged on it ($e_got returned)"
    else
        check 13 fail "client E: acquire ${e_acq:-no answer} with keepers ${e_ports:-none} (writer A got $A1_PORTS); replay ${e_status:-none}: $e_missing of $(wc -l < "$RUN_DIR/acked_A1.ids") acknowledged events missing"
    fi
    send E 30 release "$CHRONICLE" "$STORY_A1"
    send E 30 disconnect
    close_client E

    # --------------------------------------------- 6. writer A releases ----
    local rel1 rel2
    A_REL_MS=$(now_ms)
    send A 30 release "$CHRONICLE" "$STORY_A1"
    rel1=$FIELD3
    send A 30 release "$CHRONICLE" "$STORY_A2"
    rel2=$FIELD3
    A_REL_CODES="$rel1 $rel2"

    # ------------------------------------------------------ 7. replays ----
    local s r_bad="" r_summary=""
    for s in A1 A2; do
        local story_var="STORY_$s"
        local story=${!story_var}
        deadline=$((SECONDS + REPLAY_DEADLINE))
        local n=0 status got m extra
        while :; do
            n=$((n + 1))
            oneshot "replay_${s}_$n" 5579 connect "acquire $CHRONICLE $story" "replay $CHRONICLE $story" \
                "release $CHRONICLE $story" disconnect
            status=$(oneshot_code "replay_${s}_$n" REPLAY)
            replayed_ids "oneshot_replay_${s}_$n" o3 > "$RUN_DIR/replay_$s.ids"
            got=$(wc -l < "$RUN_DIR/replay_$s.ids")
            m=$(missing "$RUN_DIR/acked_$s.ids" "$RUN_DIR/replay_$s.ids")
            extra=$(comm -13 "$RUN_DIR/acked_$s.ids" "$RUN_DIR/replay_$s.ids" | wc -l)
            [ "$m" -eq 0 ] && [ "$extra" -eq 0 ] && [ "$status" = CL_SUCCESS ] && break
            [ $SECONDS -ge $deadline ] && break
            sleep 10
        done
        r_summary="$r_summary $story: $got returned of $(wc -l < "$RUN_DIR/acked_$s.ids") acknowledged ($m missing, $extra not written, status ${status:-none}, $n replays);"
        [ "$m" -eq 0 ] && [ "$extra" -eq 0 ] && [ "$status" = CL_SUCCESS ] || r_bad=1
    done
    if [ -z "${r_bad:-}" ]; then
        check 7 pass "replays returned every event writer A acknowledged, and nothing else:$r_summary"
    else
        check 7 fail "replays of writer A's stories:$r_summary"
    fi

    # ------------------------------------------- 8. the expired lease ----
    wait "$DESTROY_LOOP_PID" 2> /dev/null
    DESTROY_LOOP_PID=""
    local first_ok before_bad attempts
    attempts=$(wc -l < "$RUN_DIR/expiry.attempts")
    first_ok=$(awk '$2 == "CL_SUCCESS" { print $1; exit }' "$RUN_DIR/expiry.attempts")
    before_bad=$(awk '$2 != "CL_SUCCESS" && $2 != "CL_ERR_ACQUIRED"' "$RUN_DIR/expiry.attempts" | wc -l)
    local acquired_n
    acquired_n=$(awk '$2 == "CL_ERR_ACQUIRED"' "$RUN_DIR/expiry.attempts" | wc -l)
    local low=$((R1_START_MS + LEASE_SECS * 1000)) high=$((R1_END_MS + (LEASE_SECS + 1 + LEASE_SLACK_SECS) * 1000))
    # an attempt that started before the expiry may get its answer after it,
    # so the success counts from the end of the oneshot, not from its start
    if [ -n "$first_ok" ] && [ "$acquired_n" -gt 0 ] && [ "$before_bad" -eq 0 ] &&
       [ $((first_ok + 3000)) -ge "$low" ] && [ "$first_ok" -le "$high" ]; then
        check 8 pass "writer B's $STORY_B stayed held: $acquired_n destroy(s) got CL_ERR_ACQUIRED, and one sent $(((first_ok - R1_START_MS) / 1000)) s after the relaunch began got CL_SUCCESS (lease $LEASE_SECS s)"
    else
        check 8 fail "destroys of $STORY_B from the relaunch on: $attempts attempt(s), $acquired_n CL_ERR_ACQUIRED, $before_bad other; first CL_SUCCESS sent at $([ -n "$first_ok" ] && echo "$(((first_ok - R1_START_MS) / 1000)) s after the relaunch began" || echo never) (expected between $(((low - 3000 - R1_START_MS) / 1000)) and $(((high - R1_START_MS) / 1000)) s): $(awk '{ print $2 }' "$RUN_DIR/expiry.attempts" | uniq -c | paste -sd ' ')"
    fi

    # ------------------------------------- 14. an expired client record ----
    while [ $(($(now_ms) - D_STOP_MS)) -lt $(((LEASE_SECS + 10) * 1000)) ]; do sleep 1; done
    kill -CONT "${PIDS[D]}"
    sleep 1
    local d_codes=""
    send D 30 acquire "$CHRONICLE" "$STORY_D"
    d_codes="$FIELD3"
    send D 30 disconnect
    d_codes="$d_codes $FIELD3"
    send D 30 connect
    d_codes="$d_codes $FIELD3"
    send D 30 acquire "$CHRONICLE" "$STORY_D"
    d_codes="$d_codes $FIELD3"
    send D 30 release "$CHRONICLE" "$STORY_D"
    d_codes="$d_codes $FIELD3"
    send D 30 disconnect
    d_codes="$d_codes $FIELD3"
    if [ "$d_codes" = "CL_ERR_NO_CONNECTION CL_SUCCESS CL_SUCCESS CL_SUCCESS CL_SUCCESS CL_SUCCESS" ]; then
        check 14 pass "client D, stopped for $(((LEASE_SECS + 10))) s after the relaunch, got CL_ERR_NO_CONNECTION for an acquire, then Disconnect, Connect, acquire, release and disconnect answered CL_SUCCESS"
    else
        check 14 fail "client D after its record expired: acquire, disconnect, connect, acquire, release, disconnect answered: $d_codes (expected CL_ERR_NO_CONNECTION then five CL_SUCCESS)"
    fi
    close_client D

    # ============================================================ phase 2 ====
    # writer A takes three stories; two of them are on one keeper, K
    local a_more_ok=1
    declare -A late_port=()
    for c in LateStopCandidate1 LateStopCandidate2 LateStopCandidate3; do
        send A 30 acquire "$CHRONICLE" "$c" && [ "$FIELD3" = CL_SUCCESS ] || { a_more_ok=0; continue; }
        late_port[$c]=$FIELD5
        late_id[$c]=$FIELD4
        send A 30 write "$CHRONICLE" "$c" 5
    done
    local k_port
    k_port=$(printf '%s\n' "${late_port[@]}" | sort | uniq -c | awk '$1 >= 2 { print $2 }' | head -1)
    S4=""
    SX=""
    for c in LateStopCandidate1 LateStopCandidate2 LateStopCandidate3; do
        [ "${late_port[$c]:-}" = "$k_port" ] || continue
        if [ -z "$S4" ]; then S4=$c; elif [ -z "$SX" ]; then SX=$c; fi
    done
    K=$(keeper_of_port "$k_port")
    S4_ID=${late_id[$S4]:-}
    say "late stop stories: release $S4 (StoryID=$S4_ID), keep $SX, both on keeper ${K:-?} (port $k_port)"

    # the destroy stories have archive files before they are destroyed
    deadline=$((SECONDS + ARCHIVE_DEADLINE))
    while { [ "$(archive_files "$D9")" -eq 0 ] || [ "$(archive_files "$D10")" -eq 0 ]; } && [ $SECONDS -lt $deadline ]; do sleep 5; done
    D9_FILES=$(archive_files "$D9")
    D10_FILES=$(archive_files "$D10")
    say "archive files before the destroys: $D9 $D9_FILES, $D10 $D10_FILES"

    # 10: a destroy grapher G does not confirm
    local g_pid
    g_pid=$(daemon_pid grapher "$G")
    kill -STOP "$g_pid"
    oneshot destroy_d10 5579 connect "destroy $CHRONICLE $D10" disconnect
    D10_DESTROY=$(oneshot_code destroy_d10 DESTROY)
    say "destroy of $D10 with grapher $G stopped: ${D10_DESTROY:-no answer}"

    # the second outage: the visor and keeper K
    local k_pid
    visor_pid=$(daemon_pid visor)
    k_pid=$(daemon_pid keeper "$K")
    kill -9 "$visor_pid" "$k_pid"
    sleep 2
    restart_visor restart2
    local r2_rc=$?
    say "second --restart-visor exit $r2_rc"
    sleep "$REGISTER_WAIT_SECS"

    # 12: a release while keeper K is down
    send A 30 release "$CHRONICLE" "$S4"
    S4_RELEASE=$FIELD3

    # 12: keeper K comes back; its group is active again, so the re-creates
    # below are not refused for want of an active recording group
    K_BACK_MS=$(now_ms)
    deploy restart_keeper --restart-keeper "$K" || say "--restart-keeper $K failed: $(tail -3 "$RUN_DIR/deploy_restart_keeper.out" | paste -sd ' ')"
    sleep 5

    # 9: a destroy while G is not registered
    oneshot destroy_d9 5579 connect "destroy $CHRONICLE $D9" disconnect
    D9_DESTROY=$(oneshot_code destroy_d9 DESTROY)
    oneshot recreate_d9_a 5579 connect "acquire $CHRONICLE $D9" "release $CHRONICLE $D9" disconnect
    D9_RECREATE_A=$(oneshot_code recreate_d9_a ACQUIRE)

    # 15: --restart-visor on a running visor
    local before_pids after_pids n comp
    before_pids=""
    for comp in "grapher 1" "grapher 2" "player 1" "player 2" "keeper $((3 - K))"; do
        before_pids="$before_pids $(daemon_pid $comp)"
    done
    visor_pid=$(daemon_pid visor)
    local r3_start r3_rc
    r3_start=$(now_ms)
    restart_visor restart3
    r3_rc=$?
    R3_MS=$(($(now_ms) - r3_start))
    after_pids=""
    for comp in "grapher 1" "grapher 2" "player 1" "player 2" "keeper $((3 - K))"; do
        after_pids="$after_pids $(daemon_pid $comp)"
    done
    local new_visor
    new_visor=$(daemon_pid visor)
    if [ $r3_rc -eq 0 ] && [ "$R3_MS" -ge 3000 ] && [ -n "$new_visor" ] && [ "$new_visor" != "$visor_pid" ] &&
       [ "$before_pids" = "$after_pids" ]; then
        R3_RESULT="pass --restart-visor of the running visor took $R3_MS ms and gave it pid $new_visor (was $visor_pid); the other daemons kept their pids ($after_pids )"
    else
        R3_RESULT="fail --restart-visor of the running visor: exit $r3_rc after $R3_MS ms, visor pid $visor_pid -> ${new_visor:-none}, other pids$before_pids ->$after_pids"
    fi
    say "${R3_RESULT#* }"
    sleep "$REGISTER_WAIT_SECS"
    oneshot recreate_d9_b 5579 connect "acquire $CHRONICLE $D9" "release $CHRONICLE $D9" disconnect
    D9_RECREATE_B=$(oneshot_code recreate_d9_b ACQUIRE)
    local d9_files_blocked
    d9_files_blocked=$(archive_files "$D9")

    # 9: G comes back; the re-create waits for its report
    G_BACK_MS=$(now_ms)
    kill -CONT "$g_pid"
    local d9_codes="" d9_ok_files=-1 code
    n=0
    deadline=$((SECONDS + DESTROY_DEADLINE))
    while [ $SECONDS -lt $deadline ]; do
        n=$((n + 1))
        oneshot "recreate_d9_c$n" 5579 connect "acquire $CHRONICLE $D9" "release $CHRONICLE $D9" disconnect
        code=$(oneshot_code "recreate_d9_c$n" ACQUIRE)
        d9_codes="$d9_codes ${code:-none}"
        if [ "$code" = CL_SUCCESS ]; then
            d9_ok_files=$(archive_files "$D9")
            break
        fi
        sleep 3
    done
    D9_LATE_CODES=$d9_codes
    D9_OK_FILES=$d9_ok_files

    # 10: the next acquire of D10 sends its destroy again
    oneshot acquire_d10 5579 connect "acquire $CHRONICLE $D10" "release $CHRONICLE $D10" disconnect
    D10_ACQUIRE=$(oneshot_code acquire_d10 ACQUIRE)
    deadline=$((SECONDS + 60))
    while [ "$(archive_files "$D10")" -gt 0 ] && [ $SECONDS -lt $deadline ]; do sleep 2; done
    D10_FILES_AFTER=$(archive_files "$D10")

    # writer A lets go of the rest
    for c in "${!late_port[@]}"; do
        [ "$c" = "$S4" ] && continue
        send A 30 release "$CHRONICLE" "$c"
    done
    send A 30 disconnect
    A_DISCONNECT=$FIELD3
    close_all_clients

    # -------------------------------------------------------- the stop ----
    say "stopping the deployment"
    deploy stop -s
    local stop_rc=$?
    sleep 1
    local left
    left=$(daemon_count)
    kill_daemons
    if [ "${R3_RESULT%% *}" = pass ] && [ $stop_rc -eq 0 ] && [ "$left" -eq 0 ]; then
        check 15 pass "${R3_RESULT#* }; deploy_local.sh -s succeeded and left no daemon"
    else
        check 15 fail "${R3_RESULT#* }; deploy_local.sh -s exit $stop_rc ($(tail -2 "$RUN_DIR/deploy_stop.out" | paste -sd ' ')), $left daemon(s) left"
    fi

    # ------------------------------------------ checks read from the logs ----
    # 5: every daemon registered again after the first relaunch
    local d late="" reg_summary="" t_unknown t_again
    for d in keeper-1 keeper-2 grapher-1 grapher-2 player-1 player-2; do
        t_unknown=$(first_ms_after "$d" 'ChronoVisor does not know this process; registering again' "$R1_START_MS")
        t_again=$(first_ms_after "$d" 'Registered again with ChronoVisor' "$R1_START_MS")
        if [ -z "$t_unknown" ] || [ -z "$t_again" ] || [ "$t_again" -lt "$t_unknown" ] ||
           [ $((t_again - R1_END_MS)) -gt $((REREGISTER_SECS * 1000)) ]; then
            late="$late $d"
        fi
        reg_summary="$reg_summary $d $([ -n "$t_again" ] && echo "$((t_again - R1_END_MS)) ms" || echo never),"
    done
    local until=$((R1_END_MS + REREGISTER_SECS * 1000)) v_keepers v_graphers v_players
    v_keepers=$(log_after visor 'Register Keeper: .* created DataStoreAdminClient' "$R1_START_MS" | awk -v u="$until" '$1 <= u' | wc -l)
    v_graphers=$(log_after visor 'Register grapher .* created DataStoreAdminClient' "$R1_START_MS" | awk -v u="$until" '$1 <= u' | wc -l)
    v_players=$(log_after visor 'Register Player .* created DataStoreAdminClient' "$R1_START_MS" | awk -v u="$until" '$1 <= u' | wc -l)
    if [ -z "$late" ] && [ "$v_keepers" -ge 2 ] && [ "$v_graphers" -ge 2 ] && [ "$v_players" -ge 2 ]; then
        check 5 pass "each daemon was told CL_ERR_NOT_REGISTERED and registered again within ${REREGISTER_SECS}s of the relaunch (after the relaunch returned:${reg_summary%,}); the visor registered $v_keepers keepers, $v_graphers graphers and $v_players players in that time"
    else
        check 5 fail "registered again after the relaunch:$reg_summary; late or without the NOT_REGISTERED answer first:${late:- none}; the visor registered $v_keepers keepers, $v_graphers graphers, $v_players players within ${REREGISTER_SECS}s"
    fi

    # 6: the stops after writer A's release
    local k1 k2 stop1 stop2
    k1=$(keeper_of_port "${A1_PORTS%%,*}")
    k2=$(keeper_of_port "${A2_PORTS%%,*}")
    stop1=$(first_ms_after "keeper-$k1" "Stopping Story Recording: StoryID=$A1_ID\$" "$A_REL_MS")
    stop2=$(first_ms_after "keeper-$k2" "Stopping Story Recording: StoryID=$A2_ID\$" "$A_REL_MS")
    if [ "$A_REL_CODES" = "CL_SUCCESS CL_SUCCESS" ] && [ -n "$stop1" ] && [ -n "$stop2" ]; then
        check 6 pass "writer A released $STORY_A1 and $STORY_A2 with CL_SUCCESS and no new Connect; keeper $k1 logged the stop of $STORY_A1 $((stop1 - A_REL_MS)) ms and keeper $k2 that of $STORY_A2 $((stop2 - A_REL_MS)) ms after the release began"
    else
        check 6 fail "writer A's releases answered: $A_REL_CODES; stop logged by keeper $k1 for $STORY_A1: ${stop1:-no}, by keeper $k2 for $STORY_A2: ${stop2:-no}"
    fi

    # 9: the destroy of D9 waited for G
    local resent_d9
    resent_d9=$(first_ms_after visor "Sending [0-9]+ pending destroys to" "$G_BACK_MS")
    local d9_blocked_all
    d9_blocked_all=$(echo "$D9_LATE_CODES" | awk '{ for(i = 1; i < NF; i++) if($i != "CL_ERR_DESTROY_PENDING") bad++ } END { print bad + 0 }')
    if [ "$D9_FILES" -gt 0 ] && [ "$D9_DESTROY" = CL_SUCCESS ] && [ "$D9_RECREATE_A" = CL_ERR_DESTROY_PENDING ] &&
       [ "$D9_RECREATE_B" = CL_ERR_DESTROY_PENDING ] && [ "$d9_files_blocked" -gt 0 ] &&
       [ "${D9_LATE_CODES##* }" = CL_SUCCESS ] && [ "$d9_blocked_all" -eq 0 ] && [ "$D9_OK_FILES" -eq 0 ] && [ -n "$resent_d9" ]; then
        check 9 pass "the destroy of $D9 with grapher $G unregistered answered CL_SUCCESS; re-creates got CL_ERR_DESTROY_PENDING before and after the next visor restart ($d9_files_blocked file(s) still there); once G registered again the visor sent it the pending destroy and the re-create succeeded (answers:$D9_LATE_CODES) with the $D9_FILES archive file(s) gone"
    else
        check 9 fail "$D9: $D9_FILES archive file(s) before; destroy ${D9_DESTROY:-none}; re-create before the restart ${D9_RECREATE_A:-none}, after it ${D9_RECREATE_B:-none} with $d9_files_blocked file(s); after G's SIGCONT:$D9_LATE_CODES, files then $D9_OK_FILES; pending destroys sent after G's SIGCONT: ${resent_d9:-not logged}"
    fi

    # 10: the destroy of D10 was sent again
    local resent_d10
    resent_d10=$(first_ms_after visor "Sending again the destroy of Story $CHRONICLE/$D10 that a grapher did not confirm" "$G_BACK_MS")
    if [ "$D10_FILES" -gt 0 ] && [ "$D10_DESTROY" = CL_ERR_OUTCOME_UNCONFIRMED ] && [ "$D10_ACQUIRE" = CL_SUCCESS ] &&
       [ -n "$resent_d10" ] && [ "$D10_FILES_AFTER" -eq 0 ]; then
        check 10 pass "the destroy of $D10 with grapher $G stopped answered CL_ERR_OUTCOME_UNCONFIRMED; after two visor restarts and G's SIGCONT the next acquire of it sent the destroy again and answered CL_SUCCESS, and its $D10_FILES archive file(s) are gone"
    else
        check 10 fail "$D10: $D10_FILES archive file(s) before; destroy ${D10_DESTROY:-none}; acquire after the restarts ${D10_ACQUIRE:-none}; destroy sent again: ${resent_d10:-not logged}; $D10_FILES_AFTER file(s) left"
    fi
    say "grapher $G received the destroy of $D10 $(daemon_log "grapher-$G" | grep -c "Destroying Story: Chronicle=$CHRONICLE, Story=$D10,") time(s)"

    # 12: the stop owed to keeper K
    local k_stop k_start k_absent v_sent v_unconfirmed
    k_stop=$(first_ms_after "keeper-$K" "Stopping Story Recording: StoryID=$S4_ID\$" "$K_BACK_MS")
    k_start=$(first_ms_after "keeper-$K" "Starting Story Recording: StoryName=$SX," "$K_BACK_MS")
    k_absent=$(first_ms_after "keeper-$K" "stop recording for non-existent StoryID=$S4_ID\$" "$K_BACK_MS")
    # a pending stop that is confirmed is deleted without a log line; one that
    # is not is logged as a warning
    v_sent=$(first_ms_after visor "Sending [0-9]+ pending stops to keeper KeeperIdCard\\{Group\\{[0-9]+\\}ServiceId\\{[^:]*:[0-9.]*:$k_port:" "$K_BACK_MS")
    v_unconfirmed=$(log_after visor "A pending stop of StoryID=$S4_ID was not confirmed|Cannot delete the pending stop of StoryID=$S4_ID" "$K_BACK_MS" | wc -l)
    if [ "$S4_RELEASE" = CL_SUCCESS ] && [ -n "$k_stop" ] && [ -n "$k_start" ] && [ "$k_stop" -le "$k_start" ] &&
       [ -n "$k_absent" ] && [ -n "$v_sent" ] && [ "$v_unconfirmed" -eq 0 ]; then
        check 12 pass "writer A released $S4 with keeper $K down (CL_SUCCESS); the relaunched keeper $K got its stop $((k_stop - K_BACK_MS)) ms after the relaunch, before the held start of $SX, and answered it with no pipeline for it; the visor logged the pending stop sent to keeper $K and no unconfirmed pending stop"
    else
        check 12 fail "release of $S4 with keeper $K down: ${S4_RELEASE:-none}; keeper $K after its relaunch: stop ${k_stop:-not logged}, held start of $SX ${k_start:-not logged}, no-pipeline warning ${k_absent:-not logged}; visor: pending stops sent to keeper $K ${v_sent:-not logged}, $v_unconfirmed unconfirmed or undeleted pending stop line(s)"
    fi
    say "writer A disconnect: ${A_DISCONNECT:-none}"

}

report_scenario() {
    # ----------------------------------------------------------- report ----
    local step run_fail=0
    for step in 1 2 3 4 5 6 7 8 9 10 11 12 13 14 15; do
        if [ -z "${RESULT[$step]:-}" ]; then
            RESULT[$step]="$step. FAIL: $PROTO: not reached"
        fi
        case "${RESULT[$step]}" in
            *". PASS: "*) PASS=$((PASS + 1)) ;;
            *) FAIL=$((FAIL + 1)); run_fail=1 ;;
        esac
    done
    if [ $run_fail -ne 0 ]; then
        command cp -f "$MONITOR_DIR"/chrono-*.log "$RUN_DIR/" 2> /dev/null
    fi
    say "=== results for $PROTO ==="
    for step in 1 2 3 4 5 6 7 8 9 10 11 12 13 14 15; do say "${RESULT[$step]}"; done
}

# ---------------------------------------------------------------- setup ----
command -v jq > /dev/null || { say "jq not found"; exit 2; }
[ -x "$PROBE" ] || { say "probe not found at $PROBE"; exit 2; }
[ -x "$DEPLOY" ] || { say "deploy script not found at $DEPLOY"; exit 2; }
if [ -e "$BACKUP" ]; then
    say "$BACKUP exists, left by an interrupted run; restore the template from it (mv -f $BACKUP $CONF_TEMPLATE) or remove it, then run again"
    exit 2
fi
if [ -e "$WORK_DIR/wal" ]; then
    say "$WORK_DIR/wal exists; this test runs --clean, which refuses or removes keeper WALs. Move it away and run again"
    exit 2
fi
running=$(daemon_count)
if [ "$running" -gt 0 ]; then
    say "$running daemon(s) of $WORK_DIR are running; this test would kill them and --clean their files. Stop them and run again"
    exit 2
fi
export FI_TCP_IFACE="${FI_TCP_IFACE:-lo}"

TEMPLATE_PROTO=$(jq -r '.chrono_keeper.KeeperRecordingService.rpc.protocol_conf' "$CONF_TEMPLATE")
if [ -z "${PROTOCOLS:-}" ]; then
    PROTOCOLS="$TEMPLATE_PROTO"
    if [ "$TEMPLATE_PROTO" = "ofi+tcp" ]; then PROTOCOLS="$PROTOCOLS ofi+sockets"; else PROTOCOLS="$PROTOCOLS ofi+tcp"; fi
fi

RUN_ROOT=$(mktemp -d /tmp/visor_restart.XXXXXX) || exit 2
command cp -f "$CONF_TEMPLATE" "$BACKUP" || exit 2
declare -A PIDS=() FDS=() RESULT=()
declare -A late_id=()
finish() {
    close_all_clients
    "$DEPLOY" -s -w "$WORK_DIR" > /dev/null 2>&1
    kill_daemons
    mv -f "$BACKUP" "$CONF_TEMPLATE"
    if [ $FAIL -eq 0 ] && [ $PASS -gt 0 ]; then rm -rf "$RUN_ROOT"; else say "files of the run kept in $RUN_ROOT"; fi
}
trap finish EXIT

for proto in $PROTOCOLS; do
    run_scenario "$proto"
    report_scenario
    close_all_clients
    "$DEPLOY" -s -w "$WORK_DIR" > /dev/null 2>&1
    kill_daemons
    sleep 2
done

# ------------------------------------------------------------------ report ----
say "${PASS} passed, ${FAIL} failed"
[ "$PASS" -gt 0 ] && [ "$FAIL" -eq 0 ]
