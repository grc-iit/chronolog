#!/bin/bash
# Integration test for the keeper's sealed frontier, final_below in each
# story_range_fetch reply: below it, every event the keeper holds or will
# hold for the story is in the reply or already visible in the archive. It
# never decreases while the keeper runs, it keeps rising after the keeper
# stops recording the story, and after a restart with the WAL on it is never
# below the floor reservation the keeper saved before it died.
#
# 1 visor, 1 grapher, 1 player and 2 keepers in one recording group, WAL on
# (deploy_local.sh --wal), one story held by a client so both keepers record
# it. The probe's --send mode sends crafted events straight to a keeper.
#
# Step 1, writes and fetches (WATCH_SECS):
#   Four senders: s1 accepted to keeper 1, s2 durable to keeper 2, s3 durable
#   to keeper 1 stamped 3 s behind, and s4, which starts an event every
#   second, alternately to each keeper and in each mode, and waits a random
#   0 to DELAY_MAX_MS between stamping it and sending it, so some of its events
#   arrive after the late bound and are refused and some are admitted. Both
#   keepers are fetched every WATCH_INTERVAL_MS for the story's whole range.
#   A pair of fetches is one reply from each keeper sent within
#   PAIR_WINDOW_MS of each other, and F of the pair is the smaller of the two
#   final_below values. The probe fetches with a cap of 1,000,000 events, so
#   no reply should be truncated. Checks 2 and 3 read each claim without the
#   bound of the reply's last served key, so a truncated reply fails both.
#   1. Sender codes: every probe exited 0 and each s4 probe sent its event;
#      s1 and s2 events are all admitted; every refused event is
#      CL_ERR_EVENT_TOO_LATE; an s4 event that waited more than the late bound
#      is refused and one that waited less than late - 0.5 s admitted; s4 had
#      both outcomes.
#   2. Every event found anywhere (an admitted send, any fetch, the final
#      replay) with time < F of a pair was in that pair, or is below the
#      known_W its keeper had reported by then (fetchRange leaves out events
#      already visible in the archive below known_W, and the keeper frees a
#      chunk only after that).
#   3. The same per reply: every event of a keeper below that reply's own
#      final_below is in the reply or below its keeper's known_W.
#   4. Each keeper's final_below never decreases apart from 0, over every
#      answer of steps 1 and 2, and it rose during step 1. A final_below
#      above 0 comes with frontier_state claim, and mode_off or restart_gate
#      with final_below 0 (a claim of 0 is allowed: it claims nothing). Every
#      watcher ran to its end: the step 1 watchers exited 0 after fetching
#      until their end time, the step 2 watchers were still running when
#      stopped.
#   5. A replay returns exactly the admitted events, each once; no refused
#      event is in it or in any fetch.
# Step 2, release and re-acquire:
#   The senders stop and the holder releases the story. Each keeper retires
#   its pipeline once the exit delay (acceptance_window_secs) has passed and
#   its seal bound is above the stop time plus the early bound, about 35 s
#   after the stop. The script sees the retirement in the keeper log.
#   6. After its retirement, each keeper's final_below keeps rising (by at
#      least half the time watched, RISE_SECS) and passes the time of the
#      last admitted event.
#   7. A new holder acquires the story again: neither keeper's final_below
#      drops below the largest value it reported before. The script acquires
#      when the retired frontier (about now - late) is REACQUIRE_POS_LO_MS to
#      REACQUIRE_POS_HI_MS into a keeper chunk. A new pipeline's timeline
#      starts at the chunk boundary below now - late, so without the
#      high-water mark the answers would drop by at least that much until
#      the frontier reaches the next boundary; the check requires 5 answers
#      inside that span and a would-be drop of at least 2 s.
# Step 3, keeper restart with its clock 60 s behind (RESTART_STEP=1):
#   Keeper 1 is killed with SIGKILL, P is read from its WAL directory's
#   admission_floor (8 little-endian bytes and their CRC32C), and it is
#   restarted with deploy_local.sh --restart-keeper and
#   CHRONOLOG_KEEPER_TEST_CLOCK_OFFSET_SECS=CLOCK_OFFSET_SECS.
#   8. The floor file is valid, and P is at least the largest final_below
#      keeper 1 reported before the kill.
#   9. The restarted keeper logged the clock offset and restored P.
#   10. An event stamped with the real time is refused CL_ERR_EVENT_TOO_EARLY:
#       the keeper's clock really is behind.
#   11. Six probes (three accepted, three durable, RESTART_N events each) send
#       events stamped inside [the keeper's clock, min(P, its clock + early)),
#       computed when each probe starts, at RESTART_FRACTIONS percent of that
#       span. All of them exit 0, and every configured identity (the six
#       batches, 18 events) comes back once in its mode, CL_ERR_EVENT_TOO_LATE,
#       stamped below P; the file recording each probe's span must hold
#       exactly those batches. Without the reservation they would be admitted.
#   12. The restart watcher exited 0 after fetching until its end time;
#       every final_below the restarted keeper answers, 0 included, is at
#       least max(P, the largest value it reported before the kill), with
#       frontier_state claim (a valid floor file means no restart gate), and
#       no answer is truncated; one answer exceeds P by the deadline below.
#   13. None of the refused events of step 3 is in any fetch.
#
# Timing assumptions (the template's values, pinned by the patch): keeper
# chunks of 10 s on boundaries of the epoch, late bound 5 s, early bound
# 30 s, exit delay 15 s; grapher windows of 10 s with a 30 s grace, so chunks
# stay on the keepers for most of step 1. The keeper and the probes share the
# host clock. A stopped pipeline retires about late + early = 35 s after the
# stop plus up to 1 s of data collection loop; the script waits up to
# RETIRE_DEADLINE. The restarted keeper reports P until it seals the chunk
# holding P: its floor (its clock - late) reaches the chunk's end B at real
# time B + late - CLOCK_OFFSET_SECS, so the first answer above P must come by
# then plus ABOVE_MARGIN_SECS, and the restart watcher runs 5 s past that.
# The step 3 stamps are chosen from the span left when each probe starts; a
# span under RESTART_ROOM_MS skips that probe, and check 11 fails.
#
# Logs. The retirement is seen by its INFO line ("Finalized ingestion handle"),
# so the patch raises the keeper's flushlevel to info: the line reaches the
# file when it is logged.
#
# Requires an installed tree (deploy_local.sh layout), the build tree for the
# probe, jq, flock and python3. The install is only read. The script deploys
# from a private directory, deploy/, in its run directory (made in RUN_PARENT,
# default the install's parent directory, and refused on any other filesystem
# than the install's, as the deploy and lifecycle code rename files): bin and
# lib link to the install's, the only paths deploy_local.sh reads from its work
# directory besides conf, which holds a patched copy of the install's two
# default-*.json templates. The visor catalog, the archive, the keeper WAL,
# the monitor logs, the generated confs and the deployment's lifecycle state
# all live there, and the run directory is removed when every check passed
# (KEEP_RUN_DIR=1 keeps it). It takes an
# exclusive flock on DAEMONS_LOCK (default /tmp/chronolog-daemons.lock) for
# the whole run; set DAEMONS_LOCK= when the caller already holds it. It
# refuses to start while any ChronoLog daemon runs, and it stops and kills
# only the daemons its own deploy started (by PID and start time, never by
# name). Every background probe or sender loop starts in a process group of
# its own; cleanup signals whole groups until none has a process left, and a
# group that keeps one fails the run.
#
# The keeper WAL answers durable writes CL_ERR_DURABILITY_FULL while its
# filesystem has less free space than the larger of WAL.reserve_percent of
# its size and WAL.reserve_min_bytes, so after taking the lock the script
# refuses to start unless the run directory's filesystem has that much plus
# two WAL segments per keeper free. WAL_RESERVE_PERCENT=<n> (0-100) sets the
# percentage in the patched template; unset, the template's value is used.
#
# Usage: WORK_DIR=~/chronolog-install/chronolog BUILD_DIR=~/chronolog-build/Debug \
#        [WAL_RESERVE_PERCENT=<n>] [RESTART_STEP=0|1] [RUN_PARENT=<dir on the install's filesystem>] [KEEP_RUN_DIR=1] \
#        ./ingest_frontier_test.sh

set -u

# normalized, so the daemons' executables compare equal to WORK_DIR/bin/...
WORK_DIR="$(realpath -m "${WORK_DIR:-$HOME/chronolog-install/chronolog}")"
BUILD_DIR="$(realpath -m "${BUILD_DIR:-$HOME/chronolog-build/Debug}")"
REPO_ROOT="$(realpath "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/../../")"
H5DUMP="$(realpath -m "${H5DUMP:-$REPO_ROOT/.spack-env/view/bin/h5dump}")"
DAEMONS_LOCK="${DAEMONS_LOCK-/tmp/chronolog-daemons.lock}"
RUN_PARENT="$(realpath -m "${RUN_PARENT:-$(dirname "$WORK_DIR")}")"
KEEP_RUN_DIR="${KEEP_RUN_DIR:-0}"

INSTALL_TEMPLATE="$WORK_DIR/conf/default-chrono-conf.json"
INSTALL_CLIENT_CONF="$WORK_DIR/conf/default-chrono-client-conf.json"
DEPLOY="$WORK_DIR/tools/deploy/deploy_local.sh"
PROBE="$BUILD_DIR/tests/integration/keeper-wal/chronolog-test-durable-probe"

# set once the run directory exists
RUN_DIR=""
DEPLOY_DIR=""
MONITOR_DIR=""
OUTPUT_DIR=""
WAL_ROOT=""
CLIENT_CONF=""

KEEPERS=2
CHRONICLE=IngestFrontier
STORY=FrontierStory

K_CHUNK_SECS=10
LATE_SECS=5
EARLY_SECS=30
# the exit delay of a stopped pipeline
K_ACCEPT_SECS=15
G_CHUNK_SECS=10
G_ACCEPT_SECS=30
REPORT_SECS=1
VISIBILITY_SECS=3

WATCH_SECS=60
WATCH_INTERVAL_MS=200
PAIR_WINDOW_MS=150
SEND_INTERVAL_MS=100
DELAY_MAX_MS=8000
RETIRE_DEADLINE=90
RISE_SECS=10
# where in a keeper chunk the retired frontier is when the story is acquired again
REACQUIRE_POS_LO_MS=3000
REACQUIRE_POS_HI_MS=4000
REACQUIRE_WATCH_SECS=15
CLOCK_OFFSET_SECS=-60
# percent positions of the step 3 stamps in [keeper clock, min(P, keeper clock + early))
RESTART_FRACTIONS="15 50 85"
RESTART_N=3
RESTART_ROOM_MS=3000
ABOVE_MARGIN_SECS=5
ARCHIVE_DEADLINE=240
REPLAY_DEADLINE=60
WAL_RESERVE_PERCENT="${WAL_RESERVE_PERCENT:-}"
RESTART_STEP="${RESTART_STEP:-1}"
NS=1000000000

PASS=0
FAIL=0

say() { echo -e "[ingest_frontier_test $(date +%H:%M:%S)] $*"; }
ok() { say "PASS: $*"; PASS=$((PASS + 1)); }
bad() { say "FAIL: $*"; FAIL=$((FAIL + 1)); }

now_ns() { date +%s%N; }

# argv[0] of a process, read from /proc
argv0() { tr '\0' '\n' < "/proc/$1/cmdline" 2> /dev/null | head -1; }
# argv[2] of a daemon, its --config path
daemon_config() { tr '\0' '\n' < "/proc/$1/cmdline" 2> /dev/null | sed -n 3p; }
# start time of a process in clock ticks (field 22 of /proc/<pid>/stat,
# counted after the command name, which may hold spaces)
start_ticks() { sed 's/.*) //' "/proc/$1/stat" 2> /dev/null | awk '{ print $20 }'; }
# running <pid>: the process exists and is not a zombie
running() {
    local state
    state=$(sed 's/.*) //' "/proc/$1/stat" 2> /dev/null | awk '{ print $1 }')
    [ -n "$state" ] && [ "$state" != Z ]
}

# PIDs of this run's daemons: the executable is exactly the install's (the
# deploy resolves the bin link) and the --config is in the private conf
# directory (string compares, so no character of a path acts as a pattern)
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

# PIDs of every ChronoLog daemon on the host, whatever its install
any_daemons() {
    local pid
    for pid in $(pgrep -f 'chrono-(visor|keeper|grapher|player) --config'); do
        case "$(basename -- "$(argv0 "$pid")")" in
            chrono-visor | chrono-keeper | chrono-grapher | chrono-player) echo "$pid" ;;
        esac
    done
}

# the PID of keeper <n> of this deployment
keeper_pid() {
    local pid
    for pid in $(run_daemons); do
        [ "$(argv0 "$pid")" = "$WORK_DIR/bin/chrono-keeper" ] || continue
        [ "$(daemon_config "$pid")" = "$DEPLOY_DIR/conf/chrono-keeper-conf-$1.json" ] && echo "$pid"
    done
}

# "<pid>:<start ticks>" of every daemon this run's deploys started
STARTED=()
DEPLOYED=0
# record_daemons: adds this run's daemons now running
record_daemons() {
    local pid entry known known_entry
    for pid in $(run_daemons); do
        entry="$pid:$(start_ticks "$pid")"
        known=0
        for known_entry in "${STARTED[@]}"; do [ "$known_entry" = "$entry" ] && known=1; done
        [ $known -eq 1 ] || STARTED+=("$entry")
    done
}
# started_alive: how many recorded daemons still run (same PID, same start)
started_alive() {
    local entry n=0
    for entry in "${STARTED[@]}"; do
        [ "$(start_ticks "${entry%%:*}")" = "${entry#*:}" ] && n=$((n + 1))
    done
    echo $n
}
# kill_started: SIGKILL the recorded daemons that still run, then forget them
kill_started() {
    local entry pid
    for entry in "${STARTED[@]}"; do
        pid=${entry%%:*}
        [ "$(start_ticks "$pid")" = "${entry#*:}" ] && kill -9 "$pid" 2> /dev/null
    done
    STARTED=()
}
# reap_daemons: kills this run's daemons, also any not recorded yet, and
# returns 0 once none is left. It looks again for 10 s, so a launch still
# under way is caught.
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

# Probes and sender loops started in the background. Each starts as the
# leader of a process group of its own (job control is on only for the fork),
# and everything it forks stays in that group, also a probe a sender loop
# starts after cleanup began, so cleanup signals and checks whole groups.
BG_PIDS=()
MY_SID=$(ps -o sid= -p $$ | tr -d ' ')
# bg <command...>: runs it in the background in a new process group; its PID,
# which is also the group id, goes to BG_PID and BG_PIDS. A SIGINT or SIGTERM
# arriving before the group is recorded is held and raised again after, so
# the exit path never misses a group. The saved traps replace the holding
# ones directly: a reset to the default action in between would let a signal
# end the script there.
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
# live_groups: the groups of BG_PIDS that still have a live (not zombie)
# process in this script's session; a group id reused elsewhere is not in it
live_groups() {
    ps -eo pgid=,sid=,stat= | awk -v s="$MY_SID" -v list=" ${BG_PIDS[*]} " \
        '$2 == s && $3 !~ /^Z/ && index(list, " " $1 " ") { print $1 }' | sort -u
}
# kill_probes: SIGTERM every background group, again while any of its
# processes is left (one forked after the first signal), SIGKILL the groups
# left after 5 s, then reap only the group leaders that are gone, so a process
# stuck in the kernel cannot hold up the daemons' teardown; returns 1 when a
# group still has a process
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

# cleanup: stops the probes and this run's daemons; returns 1 when one survived
cleanup() {
    local status=0 pid
    kill_probes || status=1
    if [ $DEPLOYED -eq 1 ]; then
        record_daemons
        "$DEPLOY" -s -w "$DEPLOY_DIR" > /dev/null 2>&1
        DEPLOYED=0
    fi
    if ! reap_daemons; then
        say "daemons of this run still run after the exit path killed them:"
        for pid in $(run_daemons); do echo "    $pid $(argv0 "$pid")"; done
        status=1
    fi
    return $status
}

keeper_field() { # $1 = keeper, $2 = jq path under KeeperRecordingService.rpc
    jq -r ".chrono_keeper.KeeperRecordingService.rpc.$2" "$DEPLOY_DIR/conf/chrono-keeper-conf-$1.json"
}

keeper_args() { # $1 = keeper
    echo "--keeper-protocol $(keeper_field "$1" protocol_conf) --keeper-ip $(keeper_field "$1" service_ip)" \
        "--keeper-port $(keeper_field "$1" service_base_port) --keeper-provider $(keeper_field "$1" service_provider_id)"
}

h5_story_events() { # $1 = story; total events across its archive files
    local total=0 f n
    for f in "$OUTPUT_DIR/$CHRONICLE/$1"/*.h5; do
        [ -f "$f" ] || continue
        n=$("$H5DUMP" -H -d /story_chunks/data.vlen_bytes "$f" 2> /dev/null |
            sed -n 's/.*DATASPACE *SIMPLE *{ *( *\([0-9]*\) *).*/\1/p' | head -1)
        total=$((total + ${n:-0}))
    done
    echo "$total"
}

# patch_filter: the jq program applied to the install's template
patch_filter() {
    local reserve=""
    [ -n "$WAL_RESERVE_PERCENT" ] && reserve=".chrono_keeper.WAL.reserve_percent = $WAL_RESERVE_PERCENT |"
    echo ".chrono_keeper.DataStoreInternals.story_chunk_duration_secs = $K_CHUNK_SECS |
        .chrono_keeper.DataStoreInternals.acceptance_window_secs = $K_ACCEPT_SECS |
        .chrono_keeper.DataStoreInternals.ingest_window_mode = \"reject\" |
        .chrono_keeper.DataStoreInternals.ingest_late_bound_secs = $LATE_SECS |
        .chrono_keeper.DataStoreInternals.ingest_early_bound_secs = $EARLY_SECS |
        .chrono_keeper.DataStoreInternals.archive_visibility_delay_secs = $VISIBILITY_SECS |
        .chrono_keeper.DataStoreInternals.shutdown_confirm_timeout_secs = 30 |
        .chrono_keeper.DataStoreInternals.live_tail_read = false |
        .chrono_keeper.Monitoring.monitor.flushlevel = \"info\" |
        $reserve
        .chrono_grapher.DataStoreInternals.story_chunk_duration_secs = $G_CHUNK_SECS |
        .chrono_grapher.DataStoreInternals.acceptance_window_secs = $G_ACCEPT_SECS |
        .chrono_grapher.DataStoreInternals.watermark_report_interval_secs = $REPORT_SECS"
}

# the clients' log goes to the run directory, not the caller's cwd
client_log_filter() { echo ".chrono_client.Monitoring.monitor.file = \"$1/chrono-client.log\""; }

# client_conf <label> <query port>: each probe that connects to the visor gets
# a query port of its own, so it never waits for another one's to be released
client_filter() { echo ".chrono_client.ClientQueryService.rpc.service_base_port = $1"; }
client_conf() {
    jq "$(client_filter "$2")" "$CLIENT_CONF" > "$RUN_DIR/$1_client_conf.json" ||
        { say "$1 client conf patch failed"; exit 2; }
}

# hold <label> <query port>: a client that acquires the story, so the visor
# starts its pipelines on both keepers, and holds it until released. Sets
# HELD_NS to the time ACQUIRED was seen.
hold() {
    client_conf "$1" "$2"
    touch "$RUN_DIR/stop_$1"
    bg "$PROBE" --config "$RUN_DIR/$1_client_conf.json" --chronicle "$CHRONICLE" --story "$STORY" --loop \
        --stop-file "$RUN_DIR/stop_$1" --release-file "$RUN_DIR/release_$1" > "$RUN_DIR/hold_$1.out" 2>&1 9>&-
    local deadline=$((SECONDS + 30))
    while [ $SECONDS -lt $deadline ]; do
        grep -q '^ACQUIRED ' "$RUN_DIR/hold_$1.out" && break
        sleep 0.1
    done
    HELD_NS=$(now_ns)
    grep -q '^ACQUIRED CL_SUCCESS' "$RUN_DIR/hold_$1.out" ||
        { say "could not acquire $STORY: $(cat "$RUN_DIR/hold_$1.out")"; exit 2; }
}

release() { touch "$RUN_DIR/release_$1"; }

# watch <keeper> <label> <until ns>: a background fetch watcher of the story's
# whole range on one keeper; its PID goes to WATCH_PID
watch() {
    # shellcheck disable=SC2046
    bg "$PROBE" --chronicle "$CHRONICLE" --story "$STORY" --fetch-watch --range-start "$RANGE_START" \
        --range-end "$RANGE_END" --until-ns "$3" --interval-ms $WATCH_INTERVAL_MS $(keeper_args "$1") \
        > "$RUN_DIR/watch_$2_$1.out" 2>&1 9>&-
    WATCH_PID=$BG_PID
}

# send <keeper> <sender> <mode> <out file> <probe options...>: one --send probe;
# its SENT lines become "<keeper> <sender> <mode> <code> <time> <client id>
# <index> <story id> <sent ns>" in <out file>.sent, its exit status goes to
# <out file>.status
send() {
    local k=$1 sender=$2 mode=$3 out=$4 status=0
    shift 4
    # shellcheck disable=SC2046
    "$PROBE" --chronicle "$CHRONICLE" --story "$STORY" --mode "$mode" "$@" $(keeper_args "$k") > "$out" 2>&1 9>&- ||
        status=$?
    echo "$status" > "$out.status"
    sed -n "s/^SENT /$k $sender $mode /p" "$out" > "$out.sent"
    return $status
}

# delayed_sender <until ns>: every second until then, one event to each keeper
# in turn and in each mode, waiting a random 0 to DELAY_MAX_MS between its
# stamp and its send; waits for the events still in flight. Started with bg,
# so its probes stay in its process group.
delayed_sender() {
    trap 'kill $(jobs -p) 2> /dev/null; exit 0' TERM
    local i=1 k mode
    while [ "$(now_ns)" -lt "$1" ]; do
        k=$((1 + i % 2))
        mode=$([ $(((i - 1) / 2 % 2)) -eq 0 ] && echo accepted || echo durable)
        send $k s4 $mode "$RUN_DIR/s4_$i.out" --send 1 --client-id 304 --first-index $i \
            --delay-max-ms $DELAY_MAX_MS &
        i=$((i + 1))
        sleep 1
    done
    wait
}

# finish_watch <pid> <status file>: waits for a watcher that runs to its end
# time and writes its exit status
finish_watch() {
    local status=0
    wait "$1" || status=$?
    echo "$status" > "$2"
}
# stop_watch <pid> <status file>: stops a watcher that has no end time of its
# own (the whole process group bg started); writes "alive" when it still ran,
# else "exited <status>"
stop_watch() {
    local status=0
    if running "$1"; then
        kill -- "-$1" 2> /dev/null
        wait "$1" 2> /dev/null
        echo alive > "$2"
    else
        wait "$1" || status=$?
        echo "exited $status" > "$2"
    fi
}

# last_frontier <watch file>: "<answered ns> <final_below>" of the last reply
# with a final_below above 0 (fields kept as strings: awk numbers are doubles)
last_frontier() {
    tail -n 50 "$1" 2> /dev/null | awk '$1 == "FETCH" && NF == 9 && $6 != "0" && $6 != "-1" { a = $3; f = $6 }
        END { if (f != "") print a, f }'
}

# keeper_log_count <keeper> <fixed string>: lines of that keeper's log holding it
keeper_log_count() { grep -cF -- "$2" "$MONITOR_DIR/chrono-keeper-$1.log" 2> /dev/null || true; }

# report <label> <expected results> analyze <program> <args...>: runs the
# analysis, which prints "ok <message>" and "bad <message>" lines, and turns
# each into a PASS or FAIL. The program and its arguments are kept in the
# run directory as <label>.py and <label>.args. A non-zero exit, or a number
# of results other than the expected one, is one more FAIL.
report() {
    local label=$1 expected=$2 status=0 n=0 verdict message
    shift 2
    printf '%s' "$2" > "$RUN_DIR/$label.py"
    printf '%s\n' "${@:3}" > "$RUN_DIR/$label.args"
    "$@" > "$RUN_DIR/$label.out" || status=$?
    while read -r verdict message; do
        case "$verdict" in
            ok) ok "$message"; n=$((n + 1)) ;;
            bad) bad "$message"; n=$((n + 1)) ;;
            *) say "$verdict $message" ;;
        esac
    done < "$RUN_DIR/$label.out"
    if [ $status -ne 0 ] || [ $n -ne "$expected" ]; then
        bad "$label analysis exited $status after $n of $expected results"
    fi
}

# analyze <python program> <args...>: the shared reader of the probe outputs,
# then the program
analyze() {
    local program=$1
    shift
    python3 -I - "$@" << PY
import bisect, glob, os, sys
NS = 1_000_000_000

def replies(path):
    """Answered and unanswered FETCH lines of one watcher, in sending order."""
    out = []
    try:
        lines = open(path).read().splitlines()
    except OSError:
        return out
    for line in lines:
        f = line.split(' ')
        if len(f) != 9 or f[0] != 'FETCH':
            continue
        sent, answered, n, fb, kw = int(f[1]), int(f[2]), int(f[3]), int(f[5]), int(f[6])
        ids = set()
        if n > 0:
            for i in f[4].split(','):
                t, c, x = i.split(':')
                ids.add((int(t), int(c), int(x)))
        out.append({'sent': sent, 'answered': answered, 'n': n, 'ids': ids, 'fb': fb, 'kw': kw,
                    'state': f[7], 'truncated': f[8] == '1'})
    out.sort(key=lambda r: r['sent'])
    return out

def sends(run_dir):
    """Every send: (keeper, sender, mode, code, (time, cid, idx), sent ns)."""
    out = []
    for path in sorted(glob.glob(os.path.join(run_dir, '*.sent'))):
        for line in open(path).read().splitlines():
            f = line.split(' ')
            if len(f) != 9:
                continue
            out.append((int(f[0]), f[1], f[2], f[3], (int(f[4]), int(f[5]), int(f[6])), int(f[8])))
    return out

def statuses(pattern):
    """The exit status files matching pattern: {path: contents}."""
    return {p: open(p).read().strip() for p in sorted(glob.glob(pattern))}

def secs(ns):
    return '%.3f' % (ns / NS)

$program
PY
}

# ---------------------------------------------------------------- setup ----
command -v jq > /dev/null || { echo "jq not found"; exit 2; }
command -v flock > /dev/null || { echo "flock not found"; exit 2; }
command -v python3 > /dev/null || { echo "python3 not found"; exit 2; }
[ -x "$PROBE" ] || { say "probe not found at $PROBE"; exit 2; }
[ -x "$H5DUMP" ] || { say "h5dump not found at $H5DUMP"; exit 2; }
[ -x "$DEPLOY" ] || { say "deploy script not found at $DEPLOY"; exit 2; }
[ -d "$WORK_DIR/bin" ] && [ -d "$WORK_DIR/lib" ] || { say "$WORK_DIR has no bin or lib directory"; exit 2; }

# Inputs are checked before the script takes the lock or creates anything,
# so a bad value has no side effect.
if [ -n "$WAL_RESERVE_PERCENT" ] && ! [[ "$WAL_RESERVE_PERCENT" =~ ^[0-9]{1,3}$ && 10#$WAL_RESERVE_PERCENT -le 100 ]]; then
    say "WAL_RESERVE_PERCENT must be an integer from 0 to 100, got '$WAL_RESERVE_PERCENT'"; exit 2
fi
[ -n "$WAL_RESERVE_PERCENT" ] && WAL_RESERVE_PERCENT=$((10#$WAL_RESERVE_PERCENT))
case "$RESTART_STEP" in
    0 | 1) ;;
    *) say "RESTART_STEP must be 0 or 1, got '$RESTART_STEP'"; exit 2 ;;
esac
[ -d "$RUN_PARENT" ] && [ -w "$RUN_PARENT" ] || { say "RUN_PARENT $RUN_PARENT is not a writable directory"; exit 2; }
[ "$(stat -c %d "$RUN_PARENT")" = "$(stat -c %d "$WORK_DIR")" ] ||
    { say "RUN_PARENT $RUN_PARENT is not on the filesystem of $WORK_DIR"; exit 2; }
[ -f "$INSTALL_CLIENT_CONF" ] && jq -e "(.chrono_client.VisorClientPortalService.rpc | type == \"object\") and
    (.chrono_client.ClientQueryService.rpc | type == \"object\") and
    (.chrono_client.Monitoring.monitor | type == \"object\") and
    ($(client_filter 5579) | $(client_log_filter /tmp) | type == \"object\")" "$INSTALL_CLIENT_CONF" > /dev/null 2>&1 ||
    { say "client conf $INSTALL_CLIENT_CONF missing, not JSON, or without the chrono_client sections the script sets"; exit 2; }
[ -f "$INSTALL_TEMPLATE" ] && jq -e "(.chrono_keeper.DataStoreInternals | type == \"object\") and
    (.chrono_keeper.WAL | type == \"object\") and
    (.chrono_keeper.Monitoring.monitor | type == \"object\") and
    (.chrono_keeper.KeeperRecordingService.rpc | type == \"object\") and
    (.chrono_grapher.DataStoreInternals | type == \"object\") and
    ($(patch_filter) | type == \"object\")" "$INSTALL_TEMPLATE" > /dev/null 2>&1 ||
    { say "conf template $INSTALL_TEMPLATE missing, not JSON, or without the sections the patch sets"; exit 2; }

if [ -n "$DAEMONS_LOCK" ]; then
    exec 9> "$DAEMONS_LOCK" || { say "cannot open $DAEMONS_LOCK"; exit 2; }
    if ! flock -n 9; then
        say "waiting for $DAEMONS_LOCK"
        flock 9 || { say "cannot take $DAEMONS_LOCK"; exit 2; }
    fi
    say "holding $DAEMONS_LOCK"
fi

running_daemons=$(any_daemons)
if [ -n "$running_daemons" ]; then
    say "ChronoLog daemons are running; refusing to deploy:"
    for pid in $running_daemons; do echo "    $pid $(argv0 "$pid")"; done
    exit 2
fi

RUN_DIR=$(mktemp -d "$RUN_PARENT/ingest_frontier_test.XXXXXX") || { say "cannot create a run directory in $RUN_PARENT"; exit 2; }
DEPLOY_DIR="$RUN_DIR/deploy"
MONITOR_DIR="$DEPLOY_DIR/monitor"
OUTPUT_DIR="$DEPLOY_DIR/output"
WAL_ROOT="$DEPLOY_DIR/wal"
CLIENT_CONF="$DEPLOY_DIR/conf/default-chrono-client-conf.json"
# finish: the EXIT trap, also called by on_signal; a second call returns at
# once, so the first call's exit status stands
finish() {
    # first, so a second Ctrl-C cannot cut the cleanup short
    trap '' INT TERM
    [ "${FINISHED:-0}" -eq 0 ] || return 0
    FINISHED=1
    local clean=1
    cd / || true
    cleanup || clean=0
    if [ $clean -eq 1 ] && [ $FAIL -eq 0 ] && [ "${COMPLETED:-0}" -eq 1 ] && [ "$KEEP_RUN_DIR" != 1 ]; then
        rm -rf -- "$RUN_DIR"
    else
        say "probe output, daemon logs, catalog, archive and WAL kept in $RUN_DIR"
    fi
    [ $clean -eq 1 ] || exit 1
}
# on_signal: the INT and TERM trap. It cleans up itself instead of leaving it
# to exit and the EXIT trap: a signal handled just as the EXIT trap starts
# would run its exit inside that trap, and bash would end there, before the
# cleanup.
on_signal() {
    trap '' INT TERM
    finish
    exit 130
}
# the flags finish reads, set here so a value from the environment cannot change the exit path
FINISHED=0
COMPLETED=0
trap finish EXIT
trap on_signal INT TERM

# the private deployment: the install's binaries and libraries, a patched copy
# of its templates, and everything the daemons write
mkdir -p "$DEPLOY_DIR/conf" && ln -s "$WORK_DIR/bin" "$DEPLOY_DIR/bin" && ln -s "$WORK_DIR/lib" "$DEPLOY_DIR/lib" ||
    { say "cannot create $DEPLOY_DIR"; exit 2; }
jq "$(patch_filter)" "$INSTALL_TEMPLATE" > "$DEPLOY_DIR/conf/default-chrono-conf.json" ||
    { say "conf patch failed"; exit 2; }
jq "$(client_log_filter "$RUN_DIR")" "$INSTALL_CLIENT_CONF" > "$CLIENT_CONF" || { say "client conf patch failed"; exit 2; }
cd "$RUN_DIR" || exit 2

# The WAL refuses durable writes below max(reserve_percent of its filesystem,
# reserve_min_bytes) free; checked on the filesystem it will use, with the lock
# held, plus two segments per keeper for this run's writes.
reserve_percent=$(jq -r '.chrono_keeper.WAL.reserve_percent // 10' "$DEPLOY_DIR/conf/default-chrono-conf.json")
reserve_min=$(jq -r '.chrono_keeper.WAL.reserve_min_bytes // 268435456' "$DEPLOY_DIR/conf/default-chrono-conf.json")
segment_bytes=$(jq -r '.chrono_keeper.WAL.segment_bytes // 67108864' "$DEPLOY_DIR/conf/default-chrono-conf.json")
read -r fs_size fs_avail <<< "$(df -B1 --output=size,avail "$DEPLOY_DIR" | tail -1)"
fs_reserve=$((fs_size / 100 * reserve_percent + fs_size % 100 * reserve_percent / 100))
[ "$fs_reserve" -lt "$reserve_min" ] && fs_reserve=$reserve_min
fs_need=$((fs_reserve + 2 * KEEPERS * segment_bytes))
if [ "$fs_avail" -le "$fs_need" ]; then
    say "$fs_avail bytes free where the WAL goes ($DEPLOY_DIR), not above the keeper's reserve of $fs_reserve" \
        "(${reserve_percent}%, at least $reserve_min) plus $((2 * KEEPERS)) segments; free space, set RUN_PARENT" \
        "or WAL_RESERVE_PERCENT"
    exit 2
fi
say "run directory $RUN_DIR; $fs_avail bytes free there, above the WAL reserve of $fs_reserve plus $((2 * KEEPERS)) segments"
export FI_TCP_IFACE=lo

# --------------------------------------------------------------- deploy ----
say "deploying 1 visor, 1 grapher, 1 player, $KEEPERS keepers, WAL on, from $DEPLOY_DIR"
DEPLOYED=1
status=0
"$DEPLOY" -d -w "$DEPLOY_DIR" -k $KEEPERS -r 1 --wal > "$RUN_DIR/deploy.out" 2>&1 || status=$?
record_daemons
if [ $status -ne 0 ]; then
    say "deploy failed (see output below)"; cat "$RUN_DIR/deploy.out"; exit 2
fi
sleep 3
record_daemons
if [ "$(started_alive)" -lt $((3 + KEEPERS)) ]; then
    say "expected $((3 + KEEPERS)) daemons up, $(started_alive) running"; exit 2
fi
hold main 5581
STORY_ID=""

# --------------------------------------------------------------- step 1 ----
RANGE_START=$(($(now_ns) - 3600 * NS))
RANGE_END=$(($(now_ns) + 86400 * NS))
step1_until=$(($(now_ns) + WATCH_SECS * NS))
say "step 1: four senders and fetches of both keepers every ${WATCH_INTERVAL_MS} ms for ${WATCH_SECS}s"
watch_pids=()
for k in $(seq 1 $KEEPERS); do
    watch $k step1 $step1_until
    watch_pids+=($WATCH_PID)
done
bg send 1 s1 accepted "$RUN_DIR/s1.out" --send 1000000 --client-id 301 --interval-ms $SEND_INTERVAL_MS \
    --until-ns $step1_until
sender_pids=($BG_PID)
bg send 2 s2 durable "$RUN_DIR/s2.out" --send 1000000 --client-id 302 --interval-ms $SEND_INTERVAL_MS \
    --until-ns $step1_until
sender_pids+=($BG_PID)
bg send 1 s3 durable "$RUN_DIR/s3.out" --send 1000000 --client-id 303 --interval-ms $SEND_INTERVAL_MS \
    --until-ns $step1_until --event-time-offset -3000
sender_pids+=($BG_PID)
bg delayed_sender $step1_until
sender_pids+=($BG_PID)
for k in $(seq 1 $KEEPERS); do finish_watch "${watch_pids[$((k - 1))]}" "$RUN_DIR/watch_step1_$k.status"; done
wait "${sender_pids[@]}"
cat "$RUN_DIR"/*.sent > "$RUN_DIR/sent"
STORY_ID=$(awk 'NR == 1 { print $8 }' "$RUN_DIR/sent")
say "senders stopped: $(wc -l < "$RUN_DIR/sent") events sent, $(awk '$4 == "CL_SUCCESS"' "$RUN_DIR/sent" | wc -l) admitted; story id ${STORY_ID:-?}"
[ -n "$STORY_ID" ] || { bad "step 1: no event was sent"; exit 1; }

# --------------------------------------------------------------- step 2 ----
say "step 2: releasing the story; waiting up to ${RETIRE_DEADLINE}s for both keepers to retire its pipeline"
retire_line="Finalized ingestion handle for storyId: $STORY_ID"
declare -A RETIRE_BASE RETIRED_NS
for k in $(seq 1 $KEEPERS); do RETIRE_BASE[$k]=$(keeper_log_count $k "$retire_line"); done
step2_until=$(($(now_ns) + (RETIRE_DEADLINE + RISE_SECS + K_CHUNK_SECS + REACQUIRE_WATCH_SECS + 60) * NS))
watch_pids=()
for k in $(seq 1 $KEEPERS); do
    watch $k step2 $step2_until
    watch_pids+=($WATCH_PID)
done
release main
RELEASE_NS=$(now_ns)
retired=0
deadline=$((SECONDS + RETIRE_DEADLINE))
while [ $SECONDS -lt $deadline ]; do
    for k in $(seq 1 $KEEPERS); do
        if [ -z "${RETIRED_NS[$k]:-}" ] && [ "$(keeper_log_count $k "$retire_line")" -gt "${RETIRE_BASE[$k]}" ]; then
            RETIRED_NS[$k]=$(now_ns)
            retired=$((retired + 1))
            say "keeper $k retired the pipeline $(((RETIRED_NS[$k] - RELEASE_NS) / 1000000)) ms after the release"
        fi
    done
    [ $retired -eq $KEEPERS ] && break
    sleep 0.5
done
sleep $RISE_SECS
# acquire again while the retired frontier of both keepers is
# REACQUIRE_POS_LO_MS to REACQUIRE_POS_HI_MS into a chunk, from replies at most
# 1 s old
chunk_ns=$((K_CHUNK_SECS * NS))
deadline=$((SECONDS + K_CHUNK_SECS + 5))
placed=0
while [ $placed -eq 0 ] && [ $SECONDS -lt $deadline ]; do
    now=$(now_ns)
    inside=0
    for k in $(seq 1 $KEEPERS); do
        read -r answered fb <<< "$(last_frontier "$RUN_DIR/watch_step2_$k.out")"
        [ -n "${fb:-}" ] && [ "$answered" -ge $((now - NS)) ] || continue
        pos=$(((fb % chunk_ns) / 1000000))
        [ $pos -ge $REACQUIRE_POS_LO_MS ] && [ $pos -lt $REACQUIRE_POS_HI_MS ] && inside=$((inside + 1))
    done
    [ $inside -eq $KEEPERS ] && placed=1 || sleep 0.05
done
[ $placed -eq 1 ] || say "the retired frontier was not ${REACQUIRE_POS_LO_MS}-${REACQUIRE_POS_HI_MS} ms into a chunk within $((K_CHUNK_SECS + 5)) s; acquiring anyway"
REACQUIRE_NS=$(now_ns)
hold again 5582
say "acquired the story again $(((HELD_NS - REACQUIRE_NS) / 1000000)) ms after asking; watching ${REACQUIRE_WATCH_SECS}s more"
sleep $REACQUIRE_WATCH_SECS
for k in $(seq 1 $KEEPERS); do stop_watch "${watch_pids[$((k - 1))]}" "$RUN_DIR/watch_step2_$k.status"; done

# ------------------------------------------------------------ replay ----
awk '$4 == "CL_SUCCESS" { print $5 " " $6 " " $7 }' "$RUN_DIR/sent" | sort -u > "$RUN_DIR/admitted.ids"
want=$(wc -l < "$RUN_DIR/admitted.ids")
say "waiting up to ${ARCHIVE_DEADLINE}s for the $want admitted events in the archive"
deadline=$((SECONDS + ARCHIVE_DEADLINE))
n=$(h5_story_events "$STORY")
while [ "$n" -lt "$want" ] && [ $SECONDS -lt $deadline ]; do
    sleep 5
    n=$(h5_story_events "$STORY")
done
say "the archive files hold $n event(s) of $STORY"
client_conf replay 5583
deadline=$((SECONDS + REPLAY_DEADLINE))
while :; do
    "$PROBE" --config "$RUN_DIR/replay_client_conf.json" --chronicle "$CHRONICLE" --story "$STORY" --replay \
        > "$RUN_DIR/replay.out" 2>&1 9>&-
    grep -E '^[0-9]+ [0-9]+ [0-9]+$' "$RUN_DIR/replay.out" > "$RUN_DIR/replay.ids"
    grep -q '^REPLAY_STATUS CL_SUCCESS' "$RUN_DIR/replay.out" &&
        [ "$(sort -u "$RUN_DIR/replay.ids" | comm -3 - "$RUN_DIR/admitted.ids" | wc -l)" -eq 0 ] && break
    [ $SECONDS -ge $deadline ] && break
    sleep 5
done

# --------------------------------------------------- checks of steps 1-2 ----
report steps1-2 5 analyze '
run_dir, keepers, late = sys.argv[1], int(sys.argv[2]), int(sys.argv[3]) * NS
pair_window = int(sys.argv[4]) * 1_000_000
watch_secs, step1_until, interval = int(sys.argv[5]), int(sys.argv[6]), int(sys.argv[7]) * 1_000_000
all_sends = sends(run_dir)
rep = {k: replies(os.path.join(run_dir, "watch_step1_%d.out" % k)) +
          replies(os.path.join(run_dir, "watch_step2_%d.out" % k)) for k in range(1, keepers + 1)}
step1 = {k: replies(os.path.join(run_dir, "watch_step1_%d.out" % k)) for k in range(1, keepers + 1)}

# 1. probe exits and sender codes
msgs, good = [], True
probe_status = statuses(os.path.join(run_dir, "*.out.status"))
failed = [os.path.basename(p) for p, s in probe_status.items() if s != "0"]
s4_probes = sum(1 for p in probe_status if os.path.basename(p).startswith("s4_"))
good &= len(probe_status) > 0 and not failed
msgs.append("%d probes, %d exited non-zero%s" % (len(probe_status), len(failed), (" (" + ",".join(failed[:5]) + ")") if failed else ""))
by_sender = {}
for k, s, m, code, ident, sent in all_sends:
    by_sender.setdefault(s, []).append((k, m, code, ident, sent))
for s in ("s1", "s2"):
    evs = by_sender.get(s, [])
    n_ok = sum(1 for e in evs if e[2] == "CL_SUCCESS")
    good &= len(evs) > 0 and n_ok == len(evs)
    msgs.append("%s %d/%d admitted" % (s, n_ok, len(evs)))
evs = by_sender.get("s3", [])
msgs.append("s3 (3 s behind) %d/%d admitted" % (sum(1 for e in evs if e[2] == "CL_SUCCESS"), len(evs)))
other = sorted({e[2] for e in sum(by_sender.values(), []) if e[2] not in ("CL_SUCCESS", "CL_ERR_EVENT_TOO_LATE")})
good &= not other and len(evs) > 0
s4 = by_sender.get("s4", [])
s4_ok = [e for e in s4 if e[2] == "CL_SUCCESS"]
s4_late = [e for e in s4 if e[2] == "CL_ERR_EVENT_TOO_LATE"]
wrong = [e for e in s4 if (e[4] - e[3][0] > late and e[2] != "CL_ERR_EVENT_TOO_LATE") or
         (e[4] - e[3][0] < late - NS // 2 and e[2] != "CL_SUCCESS")]
good &= len(s4_ok) > 0 and len(s4_late) > 0 and not wrong and len(s4) == s4_probes
msgs.append("s4 %d admitted, %d too late of %d sent by %d probes (waits %s-%s s), %d inconsistent with its wait" % (
    len(s4_ok), len(s4_late), len(s4), s4_probes, secs(min((e[4] - e[3][0] for e in s4), default=0)),
    secs(max((e[4] - e[3][0] for e in s4), default=0)), len(wrong)))
if other:
    msgs.append("other codes: " + ",".join(other))
print(("ok" if good else "bad") + " step 1: probe exits and sender codes: " + "; ".join(msgs))

# the events found anywhere, and the keeper each came from
keeper_of, universe = {}, set()
for k, s, m, code, ident, sent in all_sends:
    if code == "CL_SUCCESS":
        universe.add(ident)
        keeper_of[ident] = k
for k in rep:
    for r in rep[k]:
        for i in r["ids"]:
            universe.add(i)
            keeper_of.setdefault(i, k)
replay_ids = set()
for line in open(os.path.join(run_dir, "replay.ids")).read().splitlines():
    t, c, x = line.split()
    replay_ids.add((int(t), int(c), int(x)))
universe |= replay_ids
ordered = sorted(universe)
times = [i[0] for i in ordered]

# the largest known_W each keeper had reported up to each of its replies
for k in rep:
    best = 0
    for r in sorted(rep[k], key=lambda r: r["answered"]):
        if r["n"] >= 0:
            best = max(best, r["kw"])
        r["kwmax"] = best

# missing() and the per-reply check below treat an event below its keeper W
# as archived. fetchRange leaves such an event out only once its chunk is
# visible in the archive (written, and past the archive visibility delay);
# the keeper unit tests (chrono_keeper_final_below_test.cpp and
# chrono_keeper_retention_store_test.cpp) cover that rule, not this script.
def missing(reply_of, bound):
    """Events below bound in none of the replies and not below their keeper W."""
    union = set().union(*(r["ids"] for r in reply_of.values()))
    out = []
    for i in ordered[:bisect.bisect_left(times, bound)]:
        if i in union:
            continue
        r = reply_of.get(keeper_of.get(i))
        if r is not None and i[0] < r["kwmax"]:
            continue
        out.append(i)
    return out

# A truncated reply claims only up to its last served key, which checks 2
# and 3 do not read; with the probe cap of 1,000,000 events none is expected.
truncated = [(k, r["sent"]) for k in rep for r in rep[k] if r["n"] >= 0 and r["truncated"]]
truncated_msg = ("; %d truncated replies, first keeper %d at %s" % (len(truncated), truncated[0][0], secs(truncated[0][1]))
                 if truncated else "; no truncated reply")

# 2. pairs
pairs = checked = 0
bad_pairs = []
others = {k: [r for r in rep[k] if r["n"] >= 0] for k in rep}
sent_of = {k: [r["sent"] for r in others[k]] for k in others}
for r1 in others[1]:
    reply_of = {1: r1}
    for k in range(2, keepers + 1):
        j = bisect.bisect_left(sent_of[k], r1["sent"])
        near = [c for c in (j - 1, j) if 0 <= c < len(sent_of[k])]
        if not near:
            break
        c = min(near, key=lambda c: abs(sent_of[k][c] - r1["sent"]))
        if abs(sent_of[k][c] - r1["sent"]) > pair_window:
            break
        reply_of[k] = others[k][c]
    if len(reply_of) != keepers:
        continue
    F = min(r["fb"] for r in reply_of.values())
    if F <= 0:
        continue
    pairs += 1
    checked += bisect.bisect_left(times, F)
    m = missing(reply_of, F)
    if m:
        bad_pairs.append((r1["sent"], F, m))
good = pairs > 0 and checked > 0 and not bad_pairs and not truncated
msg = "%d pairs with F > 0, %d (pair, event) checks below F, %d events found in all" % (pairs, checked, len(universe))
if bad_pairs:
    s, F, m = bad_pairs[0]
    msg += "; %d pairs miss events, first at %s with F %s: %s" % (
        len(bad_pairs), secs(s), secs(F), ",".join("%d:%d:%d" % i for i in m[:5]))
msg += truncated_msg
print(("ok" if good else "bad") + " step 1: every event below F of a pair of fetches was in the pair or below its keeper W: " + msg)

# 3. each reply
replies_checked = checked = 0
bad_replies = []
for k in rep:
    for r in rep[k]:
        if r["n"] < 0 or r["fb"] <= 0:
            continue
        replies_checked += 1
        below = [i for i in ordered[:bisect.bisect_left(times, r["fb"])] if keeper_of.get(i) == k]
        checked += len(below)
        m = [i for i in below if i not in r["ids"] and i[0] >= r["kwmax"]]
        if m:
            bad_replies.append((k, r["sent"], r["fb"], m))
good = replies_checked > 0 and checked > 0 and not bad_replies and not truncated
msg = "%d replies with final_below > 0, %d (reply, event) checks" % (replies_checked, checked)
if bad_replies:
    k, s, fb, m = bad_replies[0]
    msg += "; %d replies miss events, first keeper %d at %s with final_below %s: %s" % (
        len(bad_replies), k, secs(s), secs(fb), ",".join("%d:%d:%d" % i for i in m[:5]))
msg += truncated_msg
print(("ok" if good else "bad") + " step 1: every event of a keeper below its reply final_below was in the reply or below its W: " + msg)

# 4. never decreases apart from 0, rose during step 1, every watcher ran to its end
good, msgs = True, []
for k in rep:
    answered = [r for r in rep[k] if r["n"] >= 0]
    zeros = sum(1 for r in answered if r["fb"] == 0)
    zero_states = sorted({r["state"] for r in answered if r["fb"] == 0})
    # final_below > 0 needs claim; mode_off and restart_gate need final_below 0
    mismatched = [r for r in answered if (r["fb"] > 0 and r["state"] != "claim") or
                  (r["state"] in ("mode_off", "restart_gate") and r["fb"] != 0)]
    best, drops = 0, []
    for r in answered:
        if r["fb"] == 0:
            continue
        if r["fb"] < best:
            drops.append((r["sent"], best, r["fb"]))
        best = max(best, r["fb"])
    s1 = [r["fb"] for r in step1[k] if r["n"] >= 0 and r["fb"] > 0]
    rise = (s1[-1] - s1[0]) if s1 else 0
    w1 = statuses(os.path.join(run_dir, "watch_step1_%d.status" % k))
    w2 = statuses(os.path.join(run_dir, "watch_step2_%d.status" % k))
    w1_status = next(iter(w1.values()), "missing")
    w2_status = next(iter(w2.values()), "missing")
    last_sent = step1[k][-1]["sent"] if step1[k] else 0
    ran = w1_status == "0" and last_sent >= step1_until - interval - 3 * NS // 2 and w2_status == "alive"
    good &= not drops and not mismatched and len(answered) > 0 and rise >= (watch_secs - 20) * NS and ran
    msgs.append("keeper %d: %d answers (%d unanswered), %d zero%s, %d drops%s, %d with a frontier_state that does not match%s, rose %s s in step 1; step 1 watcher exit %s, last fetch %s s before its end, step 2 watcher %s" % (
        k, len(answered), len(rep[k]) - len(answered), zeros, (" (" + ",".join(zero_states) + ")") if zero_states else "",
        len(drops), (" (first at %s: %s after %s)" % (secs(drops[0][0]), secs(drops[0][2]), secs(drops[0][1]))) if drops else "",
        len(mismatched), (" (first at %s: %s with %s)" % (secs(mismatched[0]["sent"]), secs(mismatched[0]["fb"]), mismatched[0]["state"])) if mismatched else "",
        secs(rise), w1_status, secs(step1_until - last_sent), w2_status))
print(("ok" if good else "bad") + " steps 1-2: final_below never decreases apart from 0, a value above 0 comes with claim, and mode_off or restart_gate with 0: " + "; ".join(msgs))

# 5. replay and refused events
admitted = {ident for k, s, m, code, ident, sent in all_sends if code == "CL_SUCCESS"}
refused = {ident for k, s, m, code, ident, sent in all_sends if code != "CL_SUCCESS"}
found = set().union(*(r["ids"] for k in rep for r in rep[k]))
lines = [l.split() for l in open(os.path.join(run_dir, "replay.ids")).read().splitlines()]
twice = len(lines) - len(replay_ids)
status = [l for l in open(os.path.join(run_dir, "replay.out")).read().splitlines() if l.startswith("REPLAY_STATUS ")]
good = (status == ["REPLAY_STATUS CL_SUCCESS"] and replay_ids == admitted and twice == 0 and
        not (refused & found) and not (refused & replay_ids) and found <= admitted)
print(("ok" if good else "bad") + " step 1: replay %s returns %d events (%d admitted, %d missing, %d not admitted, %d twice); "
      "%d refused events in a fetch, %d in the replay; %d fetched events not admitted" % (
    status[0].split()[1] if status else "none", len(replay_ids), len(admitted), len(admitted - replay_ids),
    len(replay_ids - admitted), twice, len(refused & found), len(refused & replay_ids), len(found - admitted)))
' "$RUN_DIR" $KEEPERS $LATE_SECS $PAIR_WINDOW_MS $WATCH_SECS "$step1_until" $WATCH_INTERVAL_MS

retired_args=""
for k in $(seq 1 $KEEPERS); do retired_args="$retired_args ${RETIRED_NS[$k]:-0}"; done
# shellcheck disable=SC2086
report step2 2 analyze '
run_dir, keepers, release, reacquire, held, rise_secs = sys.argv[1], int(sys.argv[2]), int(sys.argv[3]), \
    int(sys.argv[4]), int(sys.argv[5]), int(sys.argv[6])
chunk, late = int(sys.argv[7]) * NS, int(sys.argv[8]) * NS
retired = [int(x) for x in sys.argv[9:]]
last = max((ident[0] for k, s, m, code, ident, sent in sends(run_dir) if code == "CL_SUCCESS"), default=0)
before_all = {k: [r for f in ("step1", "step2") for r in replies(os.path.join(run_dir, "watch_%s_%d.out" % (f, k)))
                  if r["n"] >= 0] for k in range(1, keepers + 1)}

# 6. rising after retirement, past the last admitted event
good, msgs = True, []
for k in range(1, keepers + 1):
    t = retired[k - 1]
    if t == 0:
        good = False
        msgs.append("keeper %d never logged the retirement" % k)
        continue
    after = [r for r in before_all[k] if r["sent"] >= t + NS and r["answered"] <= reacquire and r["fb"] > 0]
    if len(after) < 2:
        good = False
        msgs.append("keeper %d: %d answers between its retirement and the re-acquire" % (k, len(after)))
        continue
    span = after[-1]["sent"] - after[0]["sent"]
    rise = after[-1]["fb"] - after[0]["fb"]
    passed = after[-1]["fb"] > last
    good &= span >= rise_secs * NS // 2 and rise >= span // 2 and passed
    msgs.append("keeper %d retired %s s after the release; over %s s after it final_below rose %s s, ending %s s past the last admitted event (%s s behind the clock)" % (
        k, secs(t - release), secs(span), secs(rise), secs(after[-1]["fb"] - last), secs(after[-1]["answered"] - after[-1]["fb"])))
print(("ok" if good else "bad") + " step 2: final_below keeps rising after retirement and passes the last admitted event: " + "; ".join(msgs))

# 7. re-acquire: no drop, observed while a pipeline starting at the chunk
# boundary would still report less
good, msgs = True, []
for k in range(1, keepers + 1):
    prior = [r["fb"] for r in before_all[k] if r["answered"] < reacquire]
    later = [r for r in before_all[k] if r["sent"] > held]
    if not prior or len(later) < 5:
        good = False
        msgs.append("keeper %d: %d answers before, %d after" % (k, len(prior), len(later)))
        continue
    top = max(prior)
    boundary = top // chunk * chunk
    inside = [r for r in later if r["answered"] < boundary + chunk + late]
    lowest = min(r["fb"] for r in later)
    good &= lowest >= top and len(inside) >= 5 and top - boundary >= 2 * NS
    msgs.append("keeper %d: largest before %s, smallest of %d after %s (%s s higher); %d answers before its floor reached the next chunk boundary, while a pipeline starting at the boundary below would report %s s less" % (
        k, secs(top), len(later), secs(lowest), secs(lowest - top), len(inside), secs(top - boundary)))
print(("ok" if good else "bad") + " step 2: final_below does not drop when the story is acquired again: " + "; ".join(msgs))
' "$RUN_DIR" $KEEPERS "$RELEASE_NS" "$REACQUIRE_NS" "$HELD_NS" $RISE_SECS $K_CHUNK_SECS $LATE_SECS $retired_args

# --------------------------------------------------------------- step 3 ----
if [ "$RESTART_STEP" -eq 1 ]; then
    K=1
    say "step 3: SIGKILL keeper $K, restart it with its clock ${CLOCK_OFFSET_SECS}s off"
    watch $K prekill $(($(now_ns) + 60 * NS))
    prekill_pid=$WATCH_PID
    sleep 5
    stop_watch "$prekill_pid" "$RUN_DIR/watch_prekill_$K.status"
    pid=$(keeper_pid $K)
    [ -n "$pid" ] || { bad "step 3: keeper $K is not running"; exit 1; }
    kill -9 "$pid"
    KILL_NS=$(now_ns)
    for _ in $(seq 1 50); do kill -0 "$pid" 2> /dev/null || break; sleep 0.1; done
    kill -0 "$pid" 2> /dev/null && { bad "step 3: keeper $K ($pid) still runs after SIGKILL"; exit 1; }
    floor_file="$WAL_ROOT/keeper-$K/admission_floor"
    # P, and whether its CRC32C (Castagnoli) is right
    read -r P CRC_OK <<< "$(python3 -I -c '
import sys
data = open(sys.argv[1], "rb").read()
def crc32c(b):
    c = 0xFFFFFFFF
    for x in b:
        c ^= x
        for _ in range(8):
            c = (c >> 1) ^ (0x82F63B78 if c & 1 else 0)
    return c ^ 0xFFFFFFFF
if len(data) != 12:
    print(0, "size%d" % len(data))
else:
    print(int.from_bytes(data[:8], "little"), int(crc32c(data[:8]) == int.from_bytes(data[8:], "little")))
' "$floor_file" 2> /dev/null)"
    # sort -n compares the digits exactly; awk would round nanoseconds to a double
    MAX_BEFORE=$(cat "$RUN_DIR"/watch_*_$K.out | awk '$1 == "FETCH" && NF == 9 { print $6 }' | sort -n | tail -1)
    MAX_BEFORE=${MAX_BEFORE:-0}
    if [ "${CRC_OK:-}" = "1" ] && [ "${P:-0}" -gt 0 ] && [ "$P" -ge "$MAX_BEFORE" ]; then
        ok "step 3: $floor_file holds P = $P with a valid CRC32C, $(((KILL_NS - P) / 1000000)) ms behind the kill and $(((P - MAX_BEFORE) / 1000000)) ms above the largest final_below keeper $K reported ($MAX_BEFORE)"
    else
        bad "step 3: floor file $floor_file: P ${P:-none}, CRC check ${CRC_OK:-unreadable}, largest final_below before the kill $MAX_BEFORE"
        # every later step 3 check depends on P
        exit 1
    fi
    # the restarted keeper reports P until its floor (its clock - late) passes
    # the end of the chunk holding P
    P_CHUNK_END=$(((P / chunk_ns + 1) * chunk_ns))
    ABOVE_DEADLINE_NS=$((P_CHUNK_END + LATE_SECS * NS - CLOCK_OFFSET_SECS * NS + ABOVE_MARGIN_SECS * NS))
    RESTART_UNTIL=$((ABOVE_DEADLINE_NS + 5 * NS))
    offset_line="CHRONOLOG_KEEPER_TEST_CLOCK_OFFSET_SECS is set. Shifting the keeper ingest clock by $CLOCK_OFFSET_SECS s."
    restored_line="Restored admission floor reservation $P"
    offset_base=$(keeper_log_count $K "$offset_line")
    restored_base=$(keeper_log_count $K "$restored_line")
    CHRONOLOG_KEEPER_TEST_CLOCK_OFFSET_SECS=$CLOCK_OFFSET_SECS "$DEPLOY" --restart-keeper $K -w "$DEPLOY_DIR" \
        > "$RUN_DIR/restart.out" 2>&1 ||
        { record_daemons; bad "step 3: deploy_local.sh --restart-keeper $K failed"; cat "$RUN_DIR/restart.out"; exit 1; }
    RESTART_NS=$(now_ns)
    record_daemons
    watch $K restart $RESTART_UNTIL
    restart_watch=$WATCH_PID
    deadline=$((SECONDS + 30))
    while [ $SECONDS -lt $deadline ]; do
        awk '$1 == "FETCH" && $4 >= 0 { found = 1 } END { exit !found }' "$RUN_DIR/watch_restart_$K.out" 2> /dev/null &&
            break
        sleep 0.2
    done
    say "restarted $(((RESTART_NS - KILL_NS) / 1000000)) ms after the kill; first answer $(awk '$1 == "FETCH" && $4 >= 0 { print int(($3 - '"$KILL_NS"') / 1000000) " ms after the kill"; exit }' "$RUN_DIR/watch_restart_$K.out" 2> /dev/null); watching until $(((RESTART_UNTIL - KILL_NS) / NS)) s after it"
    # step 3 events: stamped inside [keeper clock, min(P, keeper clock + early)),
    # the span computed when each probe starts
    mkdir -p "$RUN_DIR/restart"
    : > "$RUN_DIR/restart/expected" || bad "step 3: cannot write $RUN_DIR/restart/expected"
    i=1
    for fraction in $RESTART_FRACTIONS; do
        for mode in accepted durable; do
            now=$(now_ns)
            lo=$((now + CLOCK_OFFSET_SECS * NS))
            hi=$((lo + EARLY_SECS * NS))
            [ "$P" -lt $hi ] && hi=$P
            first=$(((i - 1) * RESTART_N + 1))
            echo "$i $mode $first $RESTART_N $lo $hi" >> "$RUN_DIR/restart/expected" ||
                bad "step 3: cannot write probe $i to $RUN_DIR/restart/expected"
            if [ $((hi - lo)) -ge $((RESTART_ROOM_MS * 1000000)) ]; then
                target=$((lo + (hi - lo) / 100 * fraction))
                send $K r3 $mode "$RUN_DIR/restart/r3_$i.out" --send $RESTART_N --client-id 305 \
                    --first-index $first --event-time-offset $(((target - now) / 1000000))
            else
                say "step 3: only $(((hi - lo) / 1000000)) ms between the keeper clock and min(P, its early bound); probe $i not sent"
            fi
            i=$((i + 1))
        done
    done
    send $K c3 accepted "$RUN_DIR/restart/c3.out" --send 1 --client-id 306
    for _ in $(seq 1 20); do
        [ "$(keeper_log_count $K "$offset_line")" -gt "$offset_base" ] && break
        sleep 0.5
    done
    if [ "$(keeper_log_count $K "$offset_line")" -gt "$offset_base" ] &&
        [ "$(keeper_log_count $K "$restored_line")" -gt "$restored_base" ]; then
        ok "step 3: the restarted keeper logged the ${CLOCK_OFFSET_SECS}s clock offset and restored P = $P"
    else
        bad "step 3: the restarted keeper log lacks the clock offset warning ($(keeper_log_count $K "$offset_line") vs $offset_base) or the restored P ($(keeper_log_count $K "$restored_line") vs $restored_base)"
    fi
    finish_watch "$restart_watch" "$RUN_DIR/watch_restart_$K.status"
    report step3 4 analyze '
restart_dir, watch_path, watch_status = sys.argv[1], sys.argv[2], sys.argv[3]
P, before, kill, deadline, until = (int(x) for x in sys.argv[4:9])
offset, late, early, interval = int(sys.argv[9]) * NS, int(sys.argv[10]) * NS, int(sys.argv[11]) * NS, int(sys.argv[12]) * 1_000_000
probes, per_probe = int(sys.argv[13]), int(sys.argv[14])
# the configured batches: probe i is accepted when odd, durable when even,
# per_probe events from index (i - 1) * per_probe + 1
config = [(str(i), "accepted" if i % 2 else "durable", (i - 1) * per_probe + 1, per_probe) for i in range(1, probes + 1)]
total = probes * per_probe

def sent_lines(path):
    try:
        return [l.split() for l in open(path).read().splitlines()]
    except OSError:
        return []

def status_of(path):
    try:
        return open(path).read().strip()
    except OSError:
        return "missing"

# 10. control: one event stamped with the real time, refused too early
control = sent_lines(os.path.join(restart_dir, "c3.out.sent"))
control_status = status_of(os.path.join(restart_dir, "c3.out.status"))
good = control_status == "0" and len(control) == 1 and control[0][3] == "CL_ERR_EVENT_TOO_EARLY"
print(("ok" if good else "bad") + " step 3: an event stamped with the real time is refused CL_ERR_EVENT_TOO_EARLY (probe exit %s, %d results: %s): the keeper clock is behind" % (
    control_status, len(control), ",".join(l[3] for l in control) or "none"))

# 11. every configured identity once, in its mode, too late, below P, inside
# its span; the expected file must hold exactly the configured batches, and
# only gives each one its span
problems, refused_ids, last = [], set(), 0
rows = {}
for l in sent_lines(os.path.join(restart_dir, "expected")):
    if len(l) != 6:
        problems.append("expected file row %s malformed" % " ".join(l))
        continue
    rows.setdefault(l[0], []).append(l)
for extra in sorted(set(rows) - {c[0] for c in config}):
    problems.append("expected file has an unconfigured probe %s" % extra)
for probe, mode, first, count in config:
    r = rows.get(probe, [])
    if len(r) != 1 or r[0][1:4] != [mode, str(first), str(count)]:
        problems.append("expected file: probe %s should be %s, %d events from index %d; has %s" % (
            probe, mode, count, first, " | ".join(" ".join(x[1:4]) for x in r) or "nothing"))
        continue
    lo, hi = int(r[0][4]), int(r[0][5])
    base = os.path.join(restart_dir, "r3_%s.out" % probe)
    status = status_of(base + ".status")
    if status != "0":
        problems.append("probe %s (%s) exit %s" % (probe, mode, status))
    got = sent_lines(base + ".sent")
    want = {(305, first + j) for j in range(count)}
    seen = [(int(l[5]), int(l[6])) for l in got]
    if sorted(seen) != sorted(want):
        problems.append("probe %s (%s): identities %s, expected %d from index %d" % (probe, mode, seen, count, first))
    for l in got:
        k, sender, m, code, t, sent = l[0], l[1], l[2], l[3], int(l[4]), int(l[8])
        refused_ids.add((t, int(l[5]), int(l[6])))
        last = max(last, sent)
        own = sent + offset
        if m != mode or code != "CL_ERR_EVENT_TOO_LATE":
            problems.append("%s:%s mode %s code %s" % (l[5], l[6], m, code))
        if t >= P or t < lo or t >= hi or t < own - late or t > own + early:
            problems.append("%s:%s stamped %s, P %s, span [%s, %s), keeper clock at send %s" % (
                l[5], l[6], secs(t), secs(P), secs(lo), secs(hi), secs(own)))
good = total > 0 and not problems and len(refused_ids) == total
print(("ok" if good else "bad") + " step 3: %d of %d accepted and durable events from %d probes, stamped inside [keeper clock, min(P, keeper clock + early)), refused CL_ERR_EVENT_TOO_LATE in their mode, last sent %s s after the kill%s" % (
    len(refused_ids), total, probes, secs(last - kill) if last else "?",
    ("; " + str(len(problems)) + " problems: " + "; ".join(problems[:5])) if problems else ""))

# 12. the watcher ran to its end; every answer at least max(P, before); one
# above P by the deadline
rs = replies(watch_path)
answered = [r for r in rs if r["n"] >= 0]
need = max(P, before)
low = [r for r in answered if r["fb"] < need]
not_claim = [r for r in answered if r["state"] != "claim"]
# the probe cap of 1,000,000 events should never be hit
cut = [r for r in answered if r["truncated"]]
above = [r for r in answered if r["fb"] > P]
last_sent = rs[-1]["sent"] if rs else 0
ran = watch_status == "0" and last_sent >= until - interval - 3 * NS // 2
good = ran and bool(answered) and not low and not not_claim and not cut and bool(above) and above[0]["answered"] <= deadline
print(("ok" if good else "bad") + " step 3: watcher exit %s, last fetch %s s before its end; %d answers after the restart (%d unanswered), %d below max(P, largest before the kill)%s, %d without frontier_state claim%s, %d truncated%s; the first, %s s after the kill, is %s; first above P %s, deadline %s s after the kill" % (
    watch_status, secs(until - last_sent) if rs else "?", len(answered), len(rs) - len(answered), len(low),
    (" (first %s at %s s after the kill)" % (secs(low[0]["fb"]), secs(low[0]["answered"] - kill))) if low else "",
    len(not_claim), (" (first %s at %s s after the kill)" % (not_claim[0]["state"], secs(not_claim[0]["answered"] - kill))) if not_claim else "",
    len(cut), (" (first at %s s after the kill)" % secs(cut[0]["answered"] - kill)) if cut else "",
    secs(answered[0]["answered"] - kill) if answered else "?",
    ("P + %s s" % secs(answered[0]["fb"] - P)) if answered else "none",
    ("%s s after the kill (P + %s s)" % (secs(above[0]["answered"] - kill), secs(above[0]["fb"] - P))) if above else "never",
    secs(deadline - kill)))

# 13. no refused step 3 event in a fetch
found = set().union(*(r["ids"] for r in answered)) if answered else set()
good = bool(refused_ids) and len(refused_ids) == total and not (refused_ids & found)
print(("ok" if good else "bad") + " step 3: %d of the %d refused step 3 events in a fetch after the restart" % (
    len(refused_ids & found), len(refused_ids)))
' "$RUN_DIR/restart" "$RUN_DIR/watch_restart_$K.out" "$(cat "$RUN_DIR/watch_restart_$K.status")" "$P" "$MAX_BEFORE" \
        "$KILL_NS" "$ABOVE_DEADLINE_NS" "$RESTART_UNTIL" $CLOCK_OFFSET_SECS $LATE_SECS $EARLY_SECS $WATCH_INTERVAL_MS \
        $((2 * $(echo $RESTART_FRACTIONS | wc -w))) $RESTART_N
else
    say "step 3 skipped (RESTART_STEP=0)"
fi

# ----------------------------------------------------------------- stop ----
for label in main again; do [ -e "$RUN_DIR/release_$label" ] || release $label; done
sleep 1
kill_probes || bad "probe processes of this run still ran at the end"
say "stopping the deployment"
"$DEPLOY" -s -w "$DEPLOY_DIR" > "$RUN_DIR/stop.out" 2>&1 || {
    say "deploy_local.sh --stop failed (not a check):"
    tail -5 "$RUN_DIR/stop.out" | sed 's/^/    /'
}
DEPLOYED=0
reap_daemons || bad "daemons of this run still ran after the stop"

COMPLETED=1
say "${PASS} passed, ${FAIL} failed"
[ $FAIL -eq 0 ]
