#!/bin/bash
# Integration test for the keeper's ingest window: a keeper refuses accepted
# and durable events stamped too far behind or ahead of its clock, stores none
# of them, and seals each keeper partial chunk as soon as no event below its
# end can still be admitted; with ingest_window_mode off it admits everything,
# counts what it would have refused, and seals by the decay grace.
#
# 1 visor, 1 grapher, 1 player and 2 keepers in one recording group, WAL on
# (deploy_local.sh --wal). The client library stamps every event itself, so
# the probe's --send mode sends crafted events straight to a keeper's
# record_event or record_event_durable, stamped with the wall clock plus an
# offset. Every case below sends SEND_N events to each keeper, accepted and
# durable: 30 s late, 40 s early, and inside the window (now, 2 s late, 20 s
# early), against the template bounds of 5 s late and 30 s early.
#
# Mode reject (the template default):
#   1-6. Late events get CL_ERR_EVENT_TOO_LATE, early ones
#        CL_ERR_EVENT_TOO_EARLY, inside ones CL_SUCCESS (accepted, durable).
#   7.   Right after the sends, the E records in each keeper's WAL are
#        exactly the durable identities (story id, time, client id, index) it
#        acknowledged, each once: no refused event is in it.
#   8.   Once the floor has passed them (LATE_SECS + 1 s after their stamps),
#        the admitted durable events stamped now and 2 s late are sent again
#        with the same identities: each is answered CL_SUCCESS from the WAL,
#        and each keeper's retry probe exits 0 with RETRY_OK equal to the
#        number of identities in its retry file.
#   9.   The retries wrote no E record: each WAL still holds exactly the
#        acknowledged identities, each once.
#   10.  Seal timing: a burst of accepted events in the first seconds of one
#        keeper partial chunk [c, c + g) is absent from story_range_fetch on
#        both keepers in every answer received before c + g + late.
#   11.  ...and one reply received by c + g + late + SEAL_MARGIN_SECS holds
#        exactly the burst. A reply that comes later is reported as a timing
#        failure, a reply that never holds exactly the burst as a data one.
#   12.  Within ARCHIVE_DEADLINE the archive files hold at least as many
#        events as were admitted.
#   13.  A replay then returns exactly the admitted events, each once, and none
#        of the refused ones.
#   14.  ...in particular each retried identity once.
#   15.  deploy_local.sh --stop succeeds (no keeper left unconfirmed durable
#        events in its WAL exit summary).
#   16.  Each keeper's "Ingest counts (exit)" totals: too_late and too_early
#        equal to the refusals it answered, admitted equal to its admissions,
#        late_merges 0.
# Redeployed with ingest_window_mode off (fresh WAL, another chronicle):
#   17.  Every accepted send gets CL_SUCCESS.
#   18.  Every durable send gets CL_SUCCESS, and each keeper's WAL holds
#        exactly those identities, each once.
#   19.  Seal timing by the decay grace: the burst is absent before
#        c + g + acceptance_window_secs...
#   20.  ...and in one reply received by that time + SEAL_MARGIN_SECS.
#   21.  The archive holds at least as many events as were sent.
#   22.  A replay returns every event sent, each once.
#   23.  deploy_local.sh --stop succeeds.
#   24.  Each keeper's exit totals: too_late and too_early equal to what the
#        same keeper refused under reject, admitted equal to every event sent.
#
# Seal margin. Under reject a chunk seals on the first data collection pass
# whose bound (the floor, raised to now - late on the pass) reaches its end.
# Each of the keeper's collection loops sleeps 1 s between passes, so the seal
# comes at most about 1 s after c + g + late on an idle host. The default
# SEAL_MARGIN_SECS of 2 leaves another second for a loaded host and for the
# fetch RPC itself; the measured lag (to the reply's arrival) is printed with
# checks 11 and 20. The absence check needs no margin: it uses the time the
# answer arrived, and a keeper on the same host cannot seal before its own
# clock reaches the bound.
#
# Logs. Checks 16 and 24 read the keeper's "Ingest counts (exit)" INFO line,
# which it writes during deploy_local.sh --stop. The template flushes the
# keeper log at warning, so the test raises the keeper's flushlevel to info:
# the line is in the file as soon as it is logged. The test reads it once the
# stop returns, never an earlier periodic line, and parses only the keeper
# totals that follow "Ingest counts (exit)", not the stories.
#
# Requires an installed tree (deploy_local.sh layout) and the build tree for
# the probe and the WAL fixture. Run it against an install of its own: it
# patches the *installed* conf template (never the source tree) and restores
# it on exit, pins the keeper and grapher times, raises the keeper flushlevel,
# and removes work_dir/wal/keeper-{1,2} before each deploy and on exit. It
# takes an exclusive flock on DAEMONS_LOCK (default /tmp/chronolog-daemons.lock)
# for the whole run, as other sessions on the host do; set DAEMONS_LOCK= to
# skip that when the caller already holds it. It refuses to start while any
# ChronoLog daemon runs, from WORK_DIR or another install, and it stops and
# kills only the daemons its own deploys started: it records their PIDs (and
# start times) after each deploy, also after a failed one, and never kills by
# name. It assumes nobody deploys into WORK_DIR without the lock while it runs.
# A signal during a deploy can reach the exit path before the PIDs are
# recorded; the exit path then collects the daemons whose executable is under
# WORK_DIR, kills them, and deletes the WAL directories only once none is left
# and only if this run deployed.
#
# The keeper WAL answers durable writes CL_ERR_DURABILITY_FULL while the
# filesystem holding it has less free space than WAL.reserve_percent of its
# size (template: 10), so every durable check fails on a fuller disk.
# WAL_RESERVE_PERCENT=<n> (0-100) sets that key in the patched template;
# unset, the template's value is used and nothing is patched. A bad value, a
# bad SEAL_MARGIN_SECS, or a template or client conf without the sections the
# run patches stops the script before it takes the lock or changes anything,
# and so does a failure to take the lock.
#
# Usage: WORK_DIR=~/chronolog-install/chronolog BUILD_DIR=~/chronolog-build/Debug \
#        [WAL_RESERVE_PERCENT=<n>] ./ingest_window_test.sh

set -u

# normalized, so the daemons' executables compare equal to WORK_DIR/bin/...
WORK_DIR="$(realpath -m "${WORK_DIR:-$HOME/chronolog-install/chronolog}")"
BUILD_DIR="${BUILD_DIR:-$HOME/chronolog-build/Debug}"
REPO_ROOT="$(realpath "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/../../")"
H5DUMP="${H5DUMP:-$REPO_ROOT/.spack-env/view/bin/h5dump}"
DAEMONS_LOCK="${DAEMONS_LOCK-/tmp/chronolog-daemons.lock}"

MONITOR_DIR="$WORK_DIR/monitor"
OUTPUT_DIR="$WORK_DIR/output"
CONF_TEMPLATE="$WORK_DIR/conf/default-chrono-conf.json"
CLIENT_CONF="$WORK_DIR/conf/default-chrono-client-conf.json"
DEPLOY="$WORK_DIR/tools/deploy/deploy_local.sh"
PROBE="$BUILD_DIR/tests/integration/keeper-wal/chronolog-test-durable-probe"
FIXTURE="$BUILD_DIR/tests/integration/keeper-wal/chronolog-test-wal-fixture"
WAL_ROOT="$(realpath -m "$WORK_DIR/wal")"

KEEPERS=2
CODES_STORY=CodesStory
SEAL_STORY=SealStory
SEND_N=5
# case name and offset in ms; the first two are refused under reject
CASES="late:-30000 early:40000 now:0 behind:-2000 ahead:20000"

K_CHUNK_SECS=10
LATE_SECS=5
EARLY_SECS=30
# the decay grace, used only under off
K_ACCEPT_SECS=15
# grapher windows long enough that every keeper partial chunk, sealed by the
# frontier or by the decay grace, reaches its window before the window seals
G_CHUNK_SECS=10
G_ACCEPT_SECS=30
REPORT_SECS=1
VISIBILITY_SECS=3
# opt-in override of the keeper WAL's free-space reserve (0-100); see the
# usage notes
WAL_RESERVE_PERCENT="${WAL_RESERVE_PERCENT:-}"
SEAL_MARGIN_SECS="${SEAL_MARGIN_SECS:-2}"
WATCH_INTERVAL_MS=100
ARCHIVE_DEADLINE=240
REPLAY_DEADLINE=60

PASS=0
FAIL=0

say() { echo -e "[ingest_window_test $(date +%H:%M:%S)] $*"; }
ok() { say "PASS: $*"; PASS=$((PASS + 1)); }
bad() { say "FAIL: $*"; FAIL=$((FAIL + 1)); }

now_ns() { date +%s%N; }

# argv[0] of a process, read from /proc
argv0() { tr '\0' '\n' < "/proc/$1/cmdline" 2> /dev/null | head -1; }
# start time of a process in clock ticks (field 22 of /proc/<pid>/stat,
# counted after the command name, which may hold spaces)
start_ticks() { sed 's/.*) //' "/proc/$1/stat" 2> /dev/null | awk '{ print $20 }'; }

# PIDs of the daemons whose executable is exactly WORK_DIR's (a string
# compare, so no character of the path acts as a pattern)
work_dir_daemons() {
    local pid exe
    for pid in $(pgrep -f 'chrono-(visor|keeper|grapher|player) --config'); do
        exe=$(argv0 "$pid")
        case "$exe" in
            "$WORK_DIR/bin/chrono-visor" | "$WORK_DIR/bin/chrono-keeper" | "$WORK_DIR/bin/chrono-grapher" | \
                "$WORK_DIR/bin/chrono-player") echo "$pid" ;;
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

# "<pid>:<start ticks>" of every daemon this run's deploys started
STARTED=()
DEPLOYED=0
# 1 once this run started a deploy: from then on the WAL directories are its own
OWNED=0
# record_daemons: adds the WORK_DIR daemons now running. The script refused to
# start while any ran, and it holds the daemon lock, so they are its own.
record_daemons() {
    local pid entry known known_entry
    for pid in $(work_dir_daemons); do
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
# reap_daemons: kills this run's daemons, also any not recorded yet (a signal
# can land between a launch and record_daemons; under the lock, after the
# preflight, every daemon run from WORK_DIR is this run's), and returns 0 once
# none is left. It looks again for 10 s, so a launch still under way is caught.
reap_daemons() {
    local i
    for i in $(seq 1 20); do
        record_daemons
        kill_started
        sleep 0.5
        [ -z "$(work_dir_daemons)" ] && return 0
    done
    return 1
}

# probes started in the background: holders and fetch watchers
BG_PIDS=()
kill_probes() {
    local pid
    for pid in "${BG_PIDS[@]}"; do kill "$pid" 2> /dev/null; done
    BG_PIDS=()
}

# cleanup: returns 1 when a daemon of this run survived
cleanup() {
    kill_probes
    # deploy_local.sh --stop stops the processes its lifecycle records for
    # WORK_DIR, which are this run's; only run it when a deploy was started
    if [ $DEPLOYED -eq 1 ]; then
        record_daemons
        "$DEPLOY" -s -w "$WORK_DIR" > /dev/null 2>&1
    fi
    [ $OWNED -eq 1 ] || return 0
    reap_daemons && return 0
    say "daemons still run from $WORK_DIR after the exit path killed them:"
    for pid in $(work_dir_daemons); do echo "    $pid $(argv0 "$pid")"; done
    return 1
}

remove_wal() {
    local k
    for k in $(seq 1 $KEEPERS); do rm -rf "$WAL_ROOT/keeper-$k"; done
    rmdir -- "$WAL_ROOT" 2> /dev/null || true
}

keeper_field() { # $1 = keeper, $2 = jq path under KeeperRecordingService.rpc
    jq -r ".chrono_keeper.KeeperRecordingService.rpc.$2" "$WORK_DIR/conf/chrono-keeper-conf-$1.json"
}

keeper_args() { # $1 = keeper
    echo "--keeper-protocol $(keeper_field "$1" protocol_conf) --keeper-ip $(keeper_field "$1" service_ip)" \
        "--keeper-port $(keeper_field "$1" service_base_port) --keeper-provider $(keeper_field "$1" service_provider_id)"
}

# wal_ids <keeper> <file>: the identities of the E records in that keeper's
# WAL, one line per record (a record twice is listed twice), sorted
wal_ids() {
    "$FIXTURE" --dir "$WAL_ROOT/keeper-$1" --list-events > "$2.raw" 2> "$2.err" || return 1
    LC_ALL=C sort "$2.raw" > "$2"
}

# acked_durable <keeper> <case regex> <file>: the durable identities
# "<story id> <time> <client id> <index>" that keeper answered CL_SUCCESS,
# sorted, the form the WAL fixture lists
acked_durable() {
    awk -v k="$1" -v c="^($2)\$" '$1 == k && $2 == "durable" && $3 ~ c && $4 == "CL_SUCCESS" { print $8 " " $5 " " $6 " " $7 }' \
        "$PHASE_DIR/sent" | LC_ALL=C sort > "$3"
}

# check_wal <label> <case regex> <want per keeper> <file suffix>: each keeper's
# WAL holds exactly the durable identities it acknowledged, each once
check_wal() {
    local k msg="" ok_all=1 n got
    for k in $(seq 1 $KEEPERS); do
        acked_durable "$k" "$2" "$PHASE_DIR/acked_durable_$k"
        n=$(wc -l < "$PHASE_DIR/acked_durable_$k")
        if ! wal_ids "$k" "$PHASE_DIR/wal_${k}_$4"; then
            ok_all=0
            msg="$msg keeper $k: WAL fixture failed ($(head -1 "$PHASE_DIR/wal_${k}_$4.err"));"
            continue
        fi
        got=$(wc -l < "$PHASE_DIR/wal_${k}_$4")
        # an empty WAL matches no acknowledgements, which is no check at all
        if [ "$n" -ne "$3" ] || ! cmp -s "$PHASE_DIR/wal_${k}_$4" "$PHASE_DIR/acked_durable_$k"; then
            ok_all=0
            msg="$msg keeper $k: $got E records, $n acknowledged (want $3), $(LC_ALL=C comm -13 "$PHASE_DIR/acked_durable_$k" "$PHASE_DIR/wal_${k}_$4" | wc -l) unacknowledged or repeated, $(LC_ALL=C comm -23 "$PHASE_DIR/acked_durable_$k" "$PHASE_DIR/wal_${k}_$4" | wc -l) missing;"
        else
            msg="$msg keeper $k: $got E records = the $n acknowledged;"
        fi
    done
    if [ $ok_all -eq 1 ]; then
        ok "$PHASE: $1:$msg"
    else
        bad "$PHASE: $1:$msg"
    fi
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

# patch_filter <mode>: the jq program patch_template applies
patch_filter() {
    local reserve=""
    [ -n "$WAL_RESERVE_PERCENT" ] && reserve=".chrono_keeper.WAL.reserve_percent = $WAL_RESERVE_PERCENT |"
    echo ".chrono_keeper.DataStoreInternals.story_chunk_duration_secs = $K_CHUNK_SECS |
        .chrono_keeper.DataStoreInternals.acceptance_window_secs = $K_ACCEPT_SECS |
        .chrono_keeper.DataStoreInternals.ingest_window_mode = \"$1\" |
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

# patch_template <mode>: the backup is the template as installed
patch_template() {
    jq "$(patch_filter "$1")" "$CONF_TEMPLATE.ingest_window_backup" > "$CONF_TEMPLATE.ingest_window_patched" &&
        mv -f "$CONF_TEMPLATE.ingest_window_patched" "$CONF_TEMPLATE"
}

# client_conf <label> <query port>: each probe that connects to the visor gets
# a query port of its own, so it never waits for another one's to be released
client_filter() { echo ".chrono_client.ClientQueryService.rpc.service_base_port = $1"; }
client_conf() {
    jq "$(client_filter "$2")" "$CLIENT_CONF" > "$PHASE_DIR/$1_client_conf.json" ||
        { say "$1 client conf patch failed"; exit 2; }
}

# deploy_phase <mode>: clean slate, patched template, 2 keepers with the WAL on
deploy_phase() {
    # an earlier phase's daemons were just killed; let their ports go
    sleep 2
    OWNED=1
    remove_wal
    rm -f "$MONITOR_DIR"/chrono-*.log
    rm -rf "${OUTPUT_DIR:?}/$CHRONICLE" "$OUTPUT_DIR"/"$CHRONICLE".*.h5
    patch_template "$1" || { say "conf patch failed"; exit 2; }
    say "deploying 1 visor, 1 grapher, 1 player, $KEEPERS keepers, WAL on, ingest_window_mode $1"
    DEPLOYED=1
    local status=0
    "$DEPLOY" -d -w "$WORK_DIR" -k $KEEPERS -r 1 --wal > "$PHASE_DIR/deploy.out" 2>&1 || status=$?
    # recorded before anything else, also after a partial deploy, so the exit
    # path kills exactly what this deploy started
    record_daemons
    if [ $status -ne 0 ]; then
        say "deploy failed (see output below)"; cat "$PHASE_DIR/deploy.out"; exit 2
    fi
    sleep 3
    record_daemons
    if [ "$(started_alive)" -lt $((3 + KEEPERS)) ]; then
        say "expected $((3 + KEEPERS)) daemons up, $(started_alive) running"; exit 2
    fi
    local k
    for k in $(seq 1 $KEEPERS); do
        [ "$(jq -r '.chrono_keeper.DataStoreInternals.ingest_window_mode' "$WORK_DIR/conf/chrono-keeper-conf-$k.json")" = "$1" ] ||
            { say "keeper $k conf does not have ingest_window_mode $1"; exit 2; }
    done
}

# hold <story> <label> <query port>: a client that acquires the story, so the
# visor starts its pipelines on both keepers, and holds it until released
hold() {
    client_conf "$2" "$3"
    touch "$PHASE_DIR/stop_$2"
    "$PROBE" --config "$PHASE_DIR/$2_client_conf.json" --chronicle "$CHRONICLE" --story "$1" --loop \
        --stop-file "$PHASE_DIR/stop_$2" --release-file "$PHASE_DIR/release_$2" > "$PHASE_DIR/hold_$2.out" 2>&1 &
    BG_PIDS+=($!)
    local deadline=$((SECONDS + 30))
    while [ $SECONDS -lt $deadline ]; do
        grep -q '^ACQUIRED ' "$PHASE_DIR/hold_$2.out" && break
        sleep 0.2
    done
    grep -q '^ACQUIRED CL_SUCCESS' "$PHASE_DIR/hold_$2.out" ||
        { say "could not acquire $1: $(cat "$PHASE_DIR/hold_$2.out")"; exit 2; }
}

release() { touch "$PHASE_DIR/release_$1"; }

# send_cases <story>: every case to every keeper, accepted and durable. Each
# line of $PHASE_DIR/sent is "<keeper> <mode> <case> <code> <time> <client id> <index> <story id>".
send_cases() {
    local k mode cid first c name offset
    for k in $(seq 1 $KEEPERS); do
        for mode in accepted durable; do
            cid=$((100 + 10 * k + $([ "$mode" = durable ] && echo 1 || echo 0)))
            first=1
            for c in $CASES; do
                name=${c%%:*}
                offset=${c#*:}
                # shellcheck disable=SC2046
                "$PROBE" --chronicle "$CHRONICLE" --story "$1" --send $SEND_N --mode $mode --client-id $cid \
                    --first-index $first --event-time-offset "$offset" $(keeper_args "$k") \
                    > "$PHASE_DIR/send_${k}_${mode}_$name.out" 2>&1
                sed -n "s/^SENT /$k $mode $name /p" "$PHASE_DIR/send_${k}_${mode}_$name.out" >> "$PHASE_DIR/sent"
                first=$((first + SEND_N))
            done
        done
    done
}

# sent_count <mode> <case regex> <code>: sends of that mode and case answered <code>
sent_count() { awk -v m="$1" -v c="^($2)\$" -v r="$3" '$2 == m && $3 ~ c && $4 == r' "$PHASE_DIR/sent" | wc -l; }
sent_total() { awk -v m="$1" -v c="^($2)\$" '$2 == m && $3 ~ c' "$PHASE_DIR/sent" | wc -l; }

# check_codes <mode> <case regex> <code> <label>
check_codes() {
    local want got total
    want=$((KEEPERS * SEND_N * $(tr '|' '\n' <<< "$2" | wc -l)))
    got=$(sent_count "$1" "$2" "$3")
    total=$(sent_total "$1" "$2")
    if [ "$got" -eq "$want" ] && [ "$total" -eq "$want" ]; then
        ok "$PHASE: $1 events $4: all $want answered $3"
    else
        bad "$PHASE: $1 events $4: $got of $want answered $3 ($total sent); codes: $(awk -v m="$1" -v c="^($2)\$" '$2 == m && $3 ~ c { print $4 }' "$PHASE_DIR/sent" | sort | uniq -c | paste -sd ',' -)"
    fi
}

identities_of() { awk '{ print $5 " " $6 " " $7 }' | sort -u; }

# seal_burst <story>: waits for the start of a keeper partial chunk, sends
# SEND_N accepted events stamped now to each keeper, and sets CHUNK_START and
# CHUNK_END to the chunk they fall in; their identities go to $PHASE_DIR/burst_<k>
seal_burst() {
    local g_ns=$((K_CHUNK_SECS * 1000000000)) t into k
    while :; do
        t=$(now_ns)
        into=$((t % g_ns))
        [ $into -ge 300000000 ] && [ $into -lt 1500000000 ] && break
        sleep 0.1
    done
    CHUNK_START=$((t - into))
    CHUNK_END=$((CHUNK_START + g_ns))
    for k in $(seq 1 $KEEPERS); do
        # shellcheck disable=SC2046
        "$PROBE" --chronicle "$CHRONICLE" --story "$1" --send $SEND_N --mode accepted --client-id $((200 + k)) \
            $(keeper_args "$k") > "$PHASE_DIR/burst_$k.out" 2>&1
        grep '^SENT CL_SUCCESS ' "$PHASE_DIR/burst_$k.out" | awk '{ print $3 " " $4 " " $5 }' | sort -u \
            > "$PHASE_DIR/burst_$k"
    done
}

# watch_seal <story> <seal delay secs> <label>: watches the burst's chunk on
# every keeper, then checks it is absent from every answer received before
# CHUNK_END + delay, and that one reply received by
# CHUNK_END + delay + SEAL_MARGIN_SECS holds exactly the burst
watch_seal() {
    local story=$1 delay_ns=$(($2 * 1000000000)) label=$3 k pids=() burst_ok=1
    local sealed_at=$((CHUNK_END + delay_ns))
    local due=$((sealed_at + SEAL_MARGIN_SECS * 1000000000))
    local until=$((due + 3000000000))
    for k in $(seq 1 $KEEPERS); do
        [ "$(wc -l < "$PHASE_DIR/burst_$k")" -eq $SEND_N ] || burst_ok=0
        awk -v s=$CHUNK_START -v e=$CHUNK_END '$1 < s || $1 >= e { bad = 1 } END { exit bad }' \
            "$PHASE_DIR/burst_$k" || burst_ok=0
        # shellcheck disable=SC2046
        "$PROBE" --chronicle "$CHRONICLE" --story "$story" --fetch-watch --range-start $CHUNK_START \
            --range-end $CHUNK_END --until-ns $until --interval-ms $WATCH_INTERVAL_MS $(keeper_args "$k") \
            > "$PHASE_DIR/watch_$k.out" 2>&1 &
        pids+=($!)
    done
    BG_PIDS+=("${pids[@]}")
    wait "${pids[@]}"
    if [ $burst_ok -eq 0 ]; then
        bad "$PHASE: seal timing: the burst was not $SEND_N admitted events per keeper inside [$CHUNK_START, $CHUNK_END)"
        bad "$PHASE: seal timing: not checked"
        return
    fi
    local early_hits=0 watched=0 on_time="" late="" wrong="" sig answered lag largest
    local limit_ms=$(((due - CHUNK_END) / 1000000))
    for k in $(seq 1 $KEEPERS); do
        # the burst as the probe prints a reply: identities joined in byte order
        sig=$(awk '{ print $1 ":" $2 ":" $3 }' "$PHASE_DIR/burst_$k" | LC_ALL=C sort | paste -sd ',' -)
        # answers with events that arrived before the keeper could have sealed
        early_hits=$((early_hits + $(awk -v t=$sealed_at '$1 == "FETCH" && $4 > 0 && $3 < t' "$PHASE_DIR/watch_$k.out" | wc -l)))
        # an answered empty fetch sent in the last second before the seal time:
        # the watcher really looked while the chunk was open
        watched=$((watched + $(awk -v t=$sealed_at '$1 == "FETCH" && $4 == 0 && $2 >= t - 1000000000 && $3 < t' \
            "$PHASE_DIR/watch_$k.out" | head -1 | wc -l)))
        # the first reply holding exactly the burst, by its arrival
        answered=$(awk -v s="$sig" '$1 == "FETCH" && $5 == s { print $3; exit }' "$PHASE_DIR/watch_$k.out")
        if [ -z "$answered" ]; then
            largest=$(awk '$1 == "FETCH" && $4 > m { m = $4 } END { print m + 0 }' "$PHASE_DIR/watch_$k.out")
            wrong="$wrong keeper $k never returned exactly its $SEND_N burst events (largest reply $largest events);"
            continue
        fi
        lag=$(((answered - CHUNK_END) / 1000000))
        if [ "$answered" -le $due ]; then
            on_time="$on_time keeper $k ${lag} ms after the chunk end;"
        else
            late="$late keeper $k ${lag} ms after the chunk end, limit ${limit_ms} ms;"
        fi
    done
    if [ $early_hits -eq 0 ] && [ $watched -eq $KEEPERS ]; then
        ok "$PHASE: seal timing: the burst was absent from every fetch answered before chunk end + $label on both keepers"
    else
        bad "$PHASE: seal timing: $early_hits fetch answer(s) before chunk end + $label held events; $watched of $KEEPERS keepers watched in the last second before it"
    fi
    if [ -z "$late" ] && [ -z "$wrong" ]; then
        ok "$PHASE: seal timing: a reply holding exactly the burst arrived by chunk end + $label + ${SEAL_MARGIN_SECS}s:$on_time"
    else
        [ -n "$late" ] && bad "$PHASE: seal timing (too slow): the exact burst arrived after chunk end + $label + ${SEAL_MARGIN_SECS}s:$late"
        [ -n "$wrong" ] && bad "$PHASE: seal timing (wrong data):$wrong"
    fi
}

# replay_until <story> <expected ids file>: waits for the archive to hold
# them (one check), then replays until the returned identities match or
# REPLAY_DEADLINE passes; sets R_STATUS, R_MISSING, R_UNEXPECTED, R_TWICE
replay_until() {
    local out="$PHASE_DIR/replay.out" want n deadline
    want=$(wc -l < "$2")
    say "waiting up to ${ARCHIVE_DEADLINE}s for $want events of $1 in the archive"
    deadline=$((SECONDS + ARCHIVE_DEADLINE))
    n=$(h5_story_events "$1")
    while [ "$n" -lt "$want" ] && [ $SECONDS -lt $deadline ]; do
        sleep 5
        n=$(h5_story_events "$1")
    done
    if [ "$n" -ge "$want" ]; then
        ok "$PHASE: archive: $1 holds $n event(s) in its files, at least the $want expected"
    else
        bad "$PHASE: archive: $1 holds only $n of $want event(s) after ${ARCHIVE_DEADLINE}s"
    fi
    client_conf replay 5579
    deadline=$((SECONDS + REPLAY_DEADLINE))
    while :; do
        "$PROBE" --config "$PHASE_DIR/replay_client_conf.json" --chronicle "$CHRONICLE" --story "$1" --replay \
            > "$out" 2>&1
        R_STATUS=$(sed -n 's/^REPLAY_STATUS \(.*\)$/\1/p' "$out")
        grep -E '^[0-9]+ [0-9]+ [0-9]+$' "$out" > "$PHASE_DIR/replay.ids"
        R_MISSING=$(comm -23 "$2" <(sort -u "$PHASE_DIR/replay.ids") | wc -l)
        R_UNEXPECTED=$(comm -13 "$2" <(sort -u "$PHASE_DIR/replay.ids") | wc -l)
        # an identity twice, or two events at the same (time, client id)
        R_TWICE=$(awk '{ n[$1 " " $2]++ } END { c = 0; for(k in n) if(n[k] > 1) c++; print c }' "$PHASE_DIR/replay.ids")
        if { [ "$R_STATUS" = "CL_SUCCESS" ] && [ "$R_MISSING" -eq 0 ] && [ "$R_UNEXPECTED" -eq 0 ] &&
            [ "$R_TWICE" -eq 0 ]; } || [ $SECONDS -ge $deadline ]; then
            break
        fi
        sleep 5
    done
    say "replay of $1: status ${R_STATUS:-?}, $(wc -l < "$PHASE_DIR/replay.ids") event(s)"
}

# stop_phase: stops the deployment, so each keeper logs its exit summary
stop_phase() {
    kill_probes
    say "stopping the deployment"
    if "$DEPLOY" -s -w "$WORK_DIR" > "$PHASE_DIR/stop.out" 2>&1; then
        ok "$PHASE: stop: clean; the WAL exit summaries report no pending durable events"
    else
        bad "$PHASE: stop: deploy_local.sh --stop failed"
        tail -5 "$PHASE_DIR/stop.out" | sed 's/^/    /'
    fi
    DEPLOYED=0
    # the next phase deletes the WAL directories: nothing may still use them
    reap_daemons || { say "daemons still run from $WORK_DIR after the stop"; exit 2; }
    mkdir -p "$PHASE_DIR/logs"
    cp -f "$MONITOR_DIR"/chrono-*.log "$PHASE_DIR/logs/" 2> /dev/null
}

# summary_totals <keeper>: "<admitted> <too_late> <too_early> <late_merges>"
# from the keeper totals of its "Ingest counts (exit)" line; empty when the
# keeper wrote none
summary_totals() {
    grep -h 'Ingest counts (exit) ' "$PHASE_DIR/logs/chrono-keeper-$1.log" 2> /dev/null | tail -1 |
        sed -n 's/.*Ingest counts (exit) admitted=\([0-9]*\) too_late=\([0-9]*\) too_early=\([0-9]*\) late_merges=\([0-9]*\).* slot_waits=[0-9][0-9]*$/\1 \2 \3 \4/p'
}

keeper_sent() { # <keeper> <code>: sends to that keeper, either mode, answered <code>
    awk -v k="$1" -v r="$2" '$1 == k && $4 == r' "$PHASE_DIR/sent" | wc -l
}

# ---------------------------------------------------------------- setup ----
command -v jq > /dev/null || { echo "jq not found"; exit 2; }
command -v flock > /dev/null || { echo "flock not found"; exit 2; }
[ -x "$PROBE" ] || { say "probe not found at $PROBE"; exit 2; }
[ -x "$FIXTURE" ] || { say "WAL fixture not found at $FIXTURE"; exit 2; }
[ -x "$H5DUMP" ] || { say "h5dump not found at $H5DUMP"; exit 2; }
[ -x "$DEPLOY" ] || { say "deploy script not found at $DEPLOY"; exit 2; }

# Inputs are checked here, before the script takes the lock, backs up or
# patches the template, or deletes anything, so a bad value has no side effect.
# reserve_percent: the keeper accepts 0-100
if [ -n "$WAL_RESERVE_PERCENT" ] && ! [[ "$WAL_RESERVE_PERCENT" =~ ^[0-9]{1,3}$ && 10#$WAL_RESERVE_PERCENT -le 100 ]]; then
    say "WAL_RESERVE_PERCENT must be an integer from 0 to 100, got '$WAL_RESERVE_PERCENT'"; exit 2
fi
[ -n "$WAL_RESERVE_PERCENT" ] && WAL_RESERVE_PERCENT=$((10#$WAL_RESERVE_PERCENT))
if ! [[ "$SEAL_MARGIN_SECS" =~ ^[0-9]{1,4}$ ]]; then
    say "SEAL_MARGIN_SECS must be a whole number of seconds (0-9999), got '$SEAL_MARGIN_SECS'"; exit 2
fi
SEAL_MARGIN_SECS=$((10#$SEAL_MARGIN_SECS))
# The patches the run will apply, tried on the files as they are now; the
# sections they write into must already be there (jq would create them in an
# empty object, and the daemons or probes would then miss everything else).
[ -f "$CLIENT_CONF" ] && jq -e "(.chrono_client.VisorClientPortalService.rpc | type == \"object\") and
    (.chrono_client.ClientQueryService.rpc | type == \"object\") and
    ($(client_filter 5579) | type == \"object\")" "$CLIENT_CONF" > /dev/null 2>&1 ||
    { say "client conf $CLIENT_CONF missing, not JSON, or without the chrono_client service sections"; exit 2; }
[ -f "$CONF_TEMPLATE" ] && jq -e "(.chrono_keeper.DataStoreInternals | type == \"object\") and
    (.chrono_keeper.WAL | type == \"object\") and
    (.chrono_keeper.Monitoring.monitor | type == \"object\") and
    (.chrono_keeper.KeeperRecordingService.rpc | type == \"object\") and
    (.chrono_grapher.DataStoreInternals | type == \"object\") and
    ($(patch_filter reject) | type == \"object\")" "$CONF_TEMPLATE" > /dev/null 2>&1 ||
    { say "conf template $CONF_TEMPLATE missing, not JSON, or without the sections the patch sets"; exit 2; }

if [ -n "$DAEMONS_LOCK" ]; then
    exec 9> "$DAEMONS_LOCK" || { say "cannot open $DAEMONS_LOCK"; exit 2; }
    if ! flock -n 9; then
        say "waiting for $DAEMONS_LOCK"
        flock 9 || { say "cannot take $DAEMONS_LOCK"; exit 2; }
    fi
    say "holding $DAEMONS_LOCK"
fi

# A daemon from WORK_DIR belongs to someone else's deployment of this install
# (this run has started nothing yet), and one from another install holds the
# fixed ports this deploy needs: either way, leave them alone and stop here.
mine=$(work_dir_daemons)
running=$(any_daemons)
if [ -n "$mine" ]; then
    say "daemons already run from $WORK_DIR; refusing to deploy over them:"
    for pid in $mine; do echo "    $pid $(argv0 "$pid")"; done
    exit 2
elif [ -n "$running" ]; then
    say "daemons of another install are running; refusing to deploy:"
    for pid in $running; do echo "    $pid $(argv0 "$pid")"; done
    exit 2
fi

# a backup left by an interrupted run is the real template; this one is patched
if [ -e "$CONF_TEMPLATE.ingest_window_backup" ]; then
    say "$CONF_TEMPLATE.ingest_window_backup exists (an earlier run did not finish); restore it by hand first"
    exit 2
fi
RUN_DIR=$(mktemp -d /tmp/ingest_window_test.XXXXXX)
restore_conf() {
    [ -f "$CONF_TEMPLATE.ingest_window_backup" ] && mv -f "$CONF_TEMPLATE.ingest_window_backup" "$CONF_TEMPLATE"
}
finish() {
    # a second Ctrl-C must not cut the restore short
    trap '' INT TERM
    restore_conf
    if cleanup; then
        [ $OWNED -eq 1 ] && remove_wal
    else
        say "WAL directories under $WAL_ROOT left in place"
    fi
    if [ $FAIL -eq 0 ] && [ "${COMPLETED:-0}" -eq 1 ]; then
        rm -rf "$RUN_DIR"
    else
        say "probe output and daemon logs kept in $RUN_DIR"
    fi
}
trap finish EXIT
trap 'exit 130' INT TERM
# through a side file, so a failed copy never leaves a partial backup to restore
cp "$CONF_TEMPLATE" "$CONF_TEMPLATE.ingest_window_backup.tmp" &&
    mv -f "$CONF_TEMPLATE.ingest_window_backup.tmp" "$CONF_TEMPLATE.ingest_window_backup" ||
    { rm -f "$CONF_TEMPLATE.ingest_window_backup.tmp"; say "cannot back up $CONF_TEMPLATE"; exit 2; }

# ======================================================== mode reject ====
PHASE=reject
PHASE_DIR="$RUN_DIR/reject"
CHRONICLE=IngestWindowReject
mkdir -p "$PHASE_DIR"
deploy_phase reject
hold "$CODES_STORY" codes 5571
hold "$SEAL_STORY" seal 5572

say "sending $SEND_N events per case, keeper and mode to $CODES_STORY: $CASES (ms)"
send_cases "$CODES_STORY"
check_codes accepted late CL_ERR_EVENT_TOO_LATE "30 s late"
check_codes accepted early CL_ERR_EVENT_TOO_EARLY "40 s early"
check_codes accepted 'now|behind|ahead' CL_SUCCESS "inside the window"
check_codes durable late CL_ERR_EVENT_TOO_LATE "30 s late"
check_codes durable early CL_ERR_EVENT_TOO_EARLY "40 s early"
check_codes durable 'now|behind|ahead' CL_SUCCESS "inside the window"

# right after the sends: nothing has been sealed for the grapher to confirm
# yet, so no record has been released
check_wal "WAL holds exactly the acknowledged durable identities, no refused one" \
    'late|early|now|behind|ahead' $((SEND_N * 3)) before

# retry the stored events stamped now and 2 s late once the floor is above them
stamped_max=$(awk '$2 == "durable" && $4 == "CL_SUCCESS" && ($3 == "now" || $3 == "behind") { print $5 }' \
    "$PHASE_DIR/sent" | sort -n | tail -1)
retry_at=$((stamped_max + (LATE_SECS + 1) * 1000000000))
while [ "$(now_ns)" -lt $retry_at ]; do sleep 0.2; done
retry_ok=0
retry_total=0
retry_msg=""
retry_good=1
for k in $(seq 1 $KEEPERS); do
    # the retry file holds "<time> <client id> <index>"; the probe adds the
    # story id of the chronicle and story names
    awk -v k=$k '$1 == k && $2 == "durable" && $4 == "CL_SUCCESS" && ($3 == "now" || $3 == "behind") { print $5 " " $6 " " $7 }' \
        "$PHASE_DIR/sent" > "$PHASE_DIR/retry_$k"
    lines=$(wc -l < "$PHASE_DIR/retry_$k")
    retry_total=$((retry_total + lines))
    # shellcheck disable=SC2046
    "$PROBE" --chronicle "$CHRONICLE" --story "$CODES_STORY" --retry-file "$PHASE_DIR/retry_$k" $(keeper_args "$k") \
        > "$PHASE_DIR/retry_$k.out" 2>&1
    status=$?
    line=$(grep -E '^RETRY_OK [0-9]+ [0-9]+$' "$PHASE_DIR/retry_$k.out" | tail -1)
    if [ -z "$line" ]; then
        # the probe stopped before its summary; count nothing for this keeper
        retry_good=0
        retry_msg="$retry_msg keeper $k: probe exited $status without RETRY_OK;"
        continue
    fi
    read -r _ k_ok k_total <<< "$line"
    retry_ok=$((retry_ok + k_ok))
    # both summary counts equal the retry file's lines, and the probe exits 0
    [ $status -eq 0 ] && [ "$k_ok" -eq "$lines" ] && [ "$k_total" -eq "$lines" ] || retry_good=0
    retry_msg="$retry_msg keeper $k: $k_ok ok of $k_total sent, $lines in the file, exit $status;"
done
retried_ns=$(now_ns)
floor_gap_ms=$(((retried_ns - LATE_SECS * 1000000000 - stamped_max) / 1000000))
want_retry=$((KEEPERS * SEND_N * 2))
if [ $retry_good -eq 1 ] && [ $retry_total -eq $want_retry ] && [ $retry_ok -eq $want_retry ]; then
    ok "$PHASE: durable retry: all $want_retry stored identities answered CL_SUCCESS with the floor ${floor_gap_ms} ms above the newest of them"
else
    bad "$PHASE: durable retry: $retry_ok of $retry_total identities answered CL_SUCCESS, wanted $want_retry:$retry_msg"
    cat "$PHASE_DIR"/retry_*.out | grep '^RETRY ' | grep -v CL_SUCCESS | head -5 | sed 's/^/    /'
fi
check_wal "durable retry: no E record written; WAL still holds exactly the acknowledged identities" \
    'late|early|now|behind|ahead' $((SEND_N * 3)) after

say "seal timing: burst of $SEND_N accepted events per keeper into one chunk of $SEAL_STORY"
seal_burst "$SEAL_STORY"
watch_seal "$SEAL_STORY" $LATE_SECS "late (${LATE_SECS}s)"
release codes
release seal

awk '$4 == "CL_SUCCESS"' "$PHASE_DIR/sent" | identities_of > "$PHASE_DIR/admitted.ids"
replay_until "$CODES_STORY" "$PHASE_DIR/admitted.ids"
refused_back=$(awk '$4 != "CL_SUCCESS"' "$PHASE_DIR/sent" | identities_of | comm -12 - <(sort -u "$PHASE_DIR/replay.ids") | wc -l)
if [ "$R_STATUS" = "CL_SUCCESS" ] && [ "$R_MISSING" -eq 0 ] && [ "$R_UNEXPECTED" -eq 0 ] && [ "$R_TWICE" -eq 0 ]; then
    ok "$PHASE: replay returns exactly the $(wc -l < "$PHASE_DIR/admitted.ids") admitted events, each once ($refused_back refused)"
else
    bad "$PHASE: replay status ${R_STATUS:-none}: $R_MISSING admitted missing, $R_UNEXPECTED not admitted ($refused_back refused), $R_TWICE (time, client id) more than once"
fi
cat "$PHASE_DIR"/retry_? | sort -u > "$PHASE_DIR/retried.ids"
retried_once=$(sort "$PHASE_DIR/replay.ids" | uniq -c | awk '$1 == 1 { print $2 " " $3 " " $4 }' |
    comm -12 - "$PHASE_DIR/retried.ids" | wc -l)
if [ "$retried_once" -eq "$want_retry" ]; then
    ok "$PHASE: replay returns each of the $want_retry retried identities once"
else
    bad "$PHASE: replay returns $retried_once of the $want_retry retried identities exactly once"
fi

stop_phase
declare -A REJECT_LATE REJECT_EARLY
sum_ok=1
sum_msg=""
for k in $(seq 1 $KEEPERS); do
    REJECT_LATE[$k]=$(keeper_sent $k CL_ERR_EVENT_TOO_LATE)
    REJECT_EARLY[$k]=$(keeper_sent $k CL_ERR_EVENT_TOO_EARLY)
    admitted=$(($(keeper_sent $k CL_SUCCESS) + $(wc -l < "$PHASE_DIR/burst_$k")))
    s_adm="" s_late="" s_early="" s_merges=""
    read -r s_adm s_late s_early s_merges <<< "$(summary_totals $k)"
    if [ "${s_late:-x}" != "${REJECT_LATE[$k]}" ] || [ "${s_early:-x}" != "${REJECT_EARLY[$k]}" ] ||
        [ "${s_adm:-x}" != "$admitted" ] || [ "${s_merges:-x}" != "0" ]; then
        sum_ok=0
    fi
    sum_msg="$sum_msg keeper $k$([ -n "$s_adm" ] || echo ' (no exit line)'): admitted ${s_adm:-?}/$admitted too_late ${s_late:-?}/${REJECT_LATE[$k]} too_early ${s_early:-?}/${REJECT_EARLY[$k]} late_merges ${s_merges:-?};"
done
if [ $sum_ok -eq 1 ]; then
    ok "$PHASE: exit summary totals match the answers (logged/answered):$sum_msg"
else
    bad "$PHASE: exit summary totals do not match the answers (logged/answered):$sum_msg"
fi

# =========================================================== mode off ====
PHASE=off
PHASE_DIR="$RUN_DIR/off"
CHRONICLE=IngestWindowOff
mkdir -p "$PHASE_DIR"
deploy_phase off
hold "$CODES_STORY" codes 5573
hold "$SEAL_STORY" seal 5574

say "sending the same cases to $CODES_STORY"
send_cases "$CODES_STORY"
check_codes accepted 'late|early|now|behind|ahead' CL_SUCCESS "in every case"
codes_ok=$(sent_count durable 'late|early|now|behind|ahead' CL_SUCCESS)
want=$((KEEPERS * SEND_N * 5))
if [ "$codes_ok" -eq $want ]; then
    check_wal "durable events in every case: all $want answered CL_SUCCESS; WAL holds exactly them" \
        'late|early|now|behind|ahead' $((SEND_N * 5)) off
else
    bad "$PHASE: durable events: $codes_ok of $want answered CL_SUCCESS ($(awk '$2 == "durable" { print $4 }' "$PHASE_DIR/sent" | sort | uniq -c | paste -sd ',' -))"
fi

say "seal timing: burst of $SEND_N accepted events per keeper into one chunk of $SEAL_STORY"
seal_burst "$SEAL_STORY"
watch_seal "$SEAL_STORY" $K_ACCEPT_SECS "decay grace (${K_ACCEPT_SECS}s)"
release codes
release seal

identities_of < "$PHASE_DIR/sent" > "$PHASE_DIR/admitted.ids"
replay_until "$CODES_STORY" "$PHASE_DIR/admitted.ids"
if [ "$R_STATUS" = "CL_SUCCESS" ] && [ "$R_MISSING" -eq 0 ] && [ "$R_UNEXPECTED" -eq 0 ] && [ "$R_TWICE" -eq 0 ]; then
    ok "$PHASE: replay returns every one of the $(wc -l < "$PHASE_DIR/admitted.ids") events sent, each once"
else
    bad "$PHASE: replay status ${R_STATUS:-none}: $R_MISSING sent missing, $R_UNEXPECTED not sent, $R_TWICE (time, client id) more than once"
fi

stop_phase
sum_ok=1
sum_msg=""
for k in $(seq 1 $KEEPERS); do
    admitted=$(($(awk -v k=$k '$1 == k' "$PHASE_DIR/sent" | wc -l) + $(wc -l < "$PHASE_DIR/burst_$k")))
    s_adm="" s_late="" s_early="" s_merges=""
    read -r s_adm s_late s_early s_merges <<< "$(summary_totals $k)"
    if [ "${s_late:-x}" != "${REJECT_LATE[$k]}" ] || [ "${s_early:-x}" != "${REJECT_EARLY[$k]}" ] ||
        [ "${s_adm:-x}" != "$admitted" ]; then
        sum_ok=0
    fi
    sum_msg="$sum_msg keeper $k$([ -n "$s_adm" ] || echo ' (no exit line)'): too_late ${s_late:-?}/${REJECT_LATE[$k]} too_early ${s_early:-?}/${REJECT_EARLY[$k]} admitted ${s_adm:-?}/$admitted;"
done
if [ $sum_ok -eq 1 ]; then
    ok "$PHASE: exit summary totals count what reject refused (off/reject) and admit everything:$sum_msg"
else
    bad "$PHASE: exit summary totals (off/reject, admitted logged/sent):$sum_msg"
fi

COMPLETED=1
# ------------------------------------------------------------------ report ----
say "${PASS} passed, ${FAIL} failed"
[ $FAIL -eq 0 ]
