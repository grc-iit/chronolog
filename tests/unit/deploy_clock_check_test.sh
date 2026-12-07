#!/usr/bin/env bash
# Checks the deploy-time clock warning in deploy_cluster.sh. Stub timedatectl
# and chronyc binaries on PATH cover a synchronized host, an unsynchronized
# host, a chrony offset below and above half of ingest_late_bound_secs, and
# both tools missing. The deploy check runs once per host over the ssh stub
# and always exits 0.
set -uo pipefail
repo_root=${1:?repository root required}
script="$repo_root/tools/deploy/deploy_cluster.sh"
fixture=$(mktemp -d /tmp/chronolog-deploy-clock-check.XXXXXX)
trap 'rm -rf -- "$fixture"' EXIT
failures=0
passes=0
pass() {
    echo "PASS: $1"
    passes=$((passes + 1))
}
fail() {
    echo "FAIL: $1" >&2
    failures=$((failures + 1))
}

for fn in host_clock_warnings check_host_clocks; do
    source <(sed -n "/^${fn}() {/,/^}/p" "$script")
done
ERR='' INFO='' DEBUG='' WARN='' NC=''
verbose=false
# The stubs are separate processes; they read these from the environment.
export STUB_NTP_SYNCHRONIZED=yes STUB_CHRONY_OFFSET=0.000001 STUB_CHRONY_DIRECTION=slow STUB_CHRONY_FAIL=

minpath="$fixture/minpath"
stubs="$fixture/stubs"
only_chrony="$fixture/only-chrony"
only_timedate="$fixture/only-timedate"
mkdir -p "$minpath" "$stubs" "$only_chrony" "$only_timedate"
for tool in awk sed head; do
    ln -sf "$(command -v "$tool")" "$minpath/$tool"
done
cat > "$stubs/timedatectl" << 'EOF'
#!/bin/bash
if [[ "${1:-}" == show ]]; then
    printf '%s\n' "${STUB_NTP_SYNCHRONIZED:-yes}"
    exit 0
fi
exit 1
EOF
cat > "$stubs/chronyc" << 'EOF'
#!/bin/bash
if [[ "${1:-}" == tracking ]]; then
    if [[ -n "${STUB_CHRONY_FAIL:-}" ]]; then
        echo "506 Cannot talk to daemon" >&2
        exit 1
    fi
    printf 'Reference ID    : TEST\n'
    printf 'System time     : %s seconds %s of NTP time\n' \
        "${STUB_CHRONY_OFFSET:-0.000001}" "${STUB_CHRONY_DIRECTION:-slow}"
    exit 0
fi
exit 1
EOF
chmod +x "$stubs/timedatectl" "$stubs/chronyc"
cp -a "$stubs/chronyc" "$only_chrony/chronyc"
cp -a "$stubs/timedatectl" "$only_timedate/timedatectl"

# Prints host_clock_warnings output. $1 is the late bound. PATH is $2.
# STUB_* in the environment selects the stub answers.
run_warnings() {
    local late=$1 path=$2
    PATH="$path" host_clock_warnings "$late"
}

warnings_of() { # late path
    run_warnings "$1" "$2" > "$fixture/warn-out" 2> "$fixture/warn-err"
    echo $? > "$fixture/warn-status"
}

check_quiet() { # LABEL
    local label=$1
    if [[ ! -s "$fixture/warn-out" && ! -s "$fixture/warn-err" && "$(cat "$fixture/warn-status")" == 0 ]]; then
        pass "$label"
    else
        fail "$label: status=$(cat "$fixture/warn-status") out=$(cat "$fixture/warn-out") err=$(cat "$fixture/warn-err")"
    fi
}

both="$stubs:$minpath"
STUB_NTP_SYNCHRONIZED=yes STUB_CHRONY_OFFSET=0.1 STUB_CHRONY_DIRECTION=slow STUB_CHRONY_FAIL=
warnings_of 5 "$both"
check_quiet "synchronized and 0.1 s slow is within half of 5"

STUB_NTP_SYNCHRONIZED=no STUB_CHRONY_OFFSET=0.1 STUB_CHRONY_DIRECTION=slow
warnings_of 5 "$both"
grep -q 'NTPSynchronized=no' "$fixture/warn-out" && ! grep -q 'chronyc tracking' "$fixture/warn-out" &&
    [[ "$(cat "$fixture/warn-status")" == 0 ]] &&
    pass "unsynchronized clock warns and a 0.1 s offset does not" ||
    fail "unsynchronized clock warns and a 0.1 s offset does not: $(cat "$fixture/warn-out")"

STUB_NTP_SYNCHRONIZED=yes STUB_CHRONY_OFFSET=3 STUB_CHRONY_DIRECTION=slow
warnings_of 5 "$both"
grep -q '3 seconds slow' "$fixture/warn-out" && grep -q 'ingest_late_bound_secs (5)' "$fixture/warn-out" &&
    ! grep -q 'NTPSynchronized' "$fixture/warn-out" && [[ "$(cat "$fixture/warn-status")" == 0 ]] &&
    pass "a clock 3 s slow warns against half of 5" ||
    fail "a clock 3 s slow warns against half of 5: $(cat "$fixture/warn-out")"

STUB_CHRONY_OFFSET=2.5 STUB_CHRONY_DIRECTION=slow
warnings_of 5 "$both"
check_quiet "an offset of exactly half the bound does not warn"

STUB_CHRONY_OFFSET=2.6 STUB_CHRONY_DIRECTION=fast
warnings_of 5 "$both"
grep -q '2.6 seconds fast' "$fixture/warn-out" && [[ "$(cat "$fixture/warn-status")" == 0 ]] &&
    pass "a clock 2.6 s fast warns against half of 5" ||
    fail "a clock 2.6 s fast warns against half of 5: $(cat "$fixture/warn-out")"

STUB_NTP_SYNCHRONIZED=yes STUB_CHRONY_OFFSET=9 STUB_CHRONY_DIRECTION=slow
warnings_of 5 "$minpath"
check_quiet "both timedatectl and chronyc missing prints nothing and exits 0"

STUB_CHRONY_OFFSET=4 STUB_CHRONY_DIRECTION=slow
warnings_of 5 "$only_chrony:$minpath"
grep -q '4 seconds slow' "$fixture/warn-out" && ! grep -q 'NTPSynchronized' "$fixture/warn-out" &&
    [[ "$(cat "$fixture/warn-status")" == 0 ]] &&
    pass "a missing timedatectl still reports a chrony offset and exits 0" ||
    fail "a missing timedatectl still reports a chrony offset and exits 0: $(cat "$fixture/warn-out")"

STUB_NTP_SYNCHRONIZED=no
warnings_of 5 "$only_timedate:$minpath"
grep -q 'NTPSynchronized=no' "$fixture/warn-out" && ! grep -q 'chronyc tracking' "$fixture/warn-out" &&
    [[ "$(cat "$fixture/warn-status")" == 0 ]] &&
    pass "a missing chronyc still reports an unsynchronized clock and exits 0" ||
    fail "a missing chronyc still reports an unsynchronized clock and exits 0: $(cat "$fixture/warn-out")"

STUB_NTP_SYNCHRONIZED=yes STUB_CHRONY_FAIL=1
warnings_of 5 "$both"
check_quiet "chronyc that cannot talk to its daemon does not warn and exits 0"
STUB_CHRONY_FAIL=

# The deploy loop: one ssh per host, the bound from the conf, never a failure.
WORK_DIR="$fixture/work"
CONF_DIR="$WORK_DIR/conf"
CONF_FILE="$CONF_DIR/default-chrono-conf.json"
VISOR_HOSTS="$CONF_DIR/hosts_visor"
GRAPHER_HOSTS="$CONF_DIR/hosts_grapher"
KEEPER_HOSTS="$CONF_DIR/hosts_keeper"
PLAYER_HOSTS="$CONF_DIR/hosts_player"
mkdir -p "$CONF_DIR"
ssh() { # -n [-o OPTION]... HOST COMMAND, as check_host_clocks calls it
    [[ "$1" == -n ]] || return 255
    shift
    while [[ "${1:-}" == -o ]]; do
        shift 2
    done
    local host=$1
    local cmd=$2
    printf '%s\n' "$host" >> "$fixture/ssh-hosts"
    if [[ "$host" == nodeDown ]]; then
        return 255
    fi
    case "$host" in
    nodeSync)
        STUB_NTP_SYNCHRONIZED=yes STUB_CHRONY_OFFSET=0.1 STUB_CHRONY_DIRECTION=slow
        ;;
    nodeLate)
        STUB_NTP_SYNCHRONIZED=no STUB_CHRONY_OFFSET=3 STUB_CHRONY_DIRECTION=slow
        ;;
    *)
        return 255
        ;;
    esac
    export STUB_NTP_SYNCHRONIZED STUB_CHRONY_OFFSET STUB_CHRONY_DIRECTION STUB_CHRONY_FAIL
    # The remote command is "bash -c <script>", so bash itself has to be on PATH
    # after the stubs. The stubs stay first, ahead of a real timedatectl or chronyc.
    PATH="$both:/usr/bin:/bin" bash -c "$cmd" < /dev/null
}

write_hosts() {
    printf 'nodeSync\n' > "$VISOR_HOSTS"
    printf 'nodeSync\n# a comment\n\n' > "$GRAPHER_HOSTS"
    printf 'nodeSync\nnodeLate\n' > "$KEEPER_HOSTS"
    printf 'nodeLate\n' > "$PLAYER_HOSTS"
}
write_conf() { # JSON text
    printf '%s\n' "$1" > "$CONF_FILE"
}

run_check() {
    : > "$fixture/ssh-hosts"
    (
        set -e
        check_host_clocks > "$fixture/check-out" 2> "$fixture/check-err"
    )
    echo $? > "$fixture/check-status"
}

write_hosts
write_conf '{"chrono_keeper":{"DataStoreInternals":{}}}'
run_check
sort "$fixture/ssh-hosts" | uniq -c | grep -q '1 nodeLate' &&
    sort "$fixture/ssh-hosts" | uniq -c | grep -q '1 nodeSync' &&
    [[ "$(wc -l < "$fixture/ssh-hosts")" == 2 ]] &&
    pass "each host is checked once" ||
    fail "each host is checked once: $(cat "$fixture/ssh-hosts")"
grep -q 'nodeLate: timedatectl reports NTPSynchronized=no' "$fixture/check-err" &&
    grep -q 'nodeLate: chronyc tracking reports the system clock 3 seconds slow' "$fixture/check-err" &&
    ! grep -q 'nodeSync:' "$fixture/check-err" &&
    [[ "$(cat "$fixture/check-status")" == 0 ]] &&
    pass "the absent late bound defaults to 5 and the warning names the host" ||
    fail "the absent late bound defaults to 5 and the warning names the host: $(cat "$fixture/check-err") status=$(cat "$fixture/check-status")"

write_conf '{"chrono_keeper":{"DataStoreInternals":{"ingest_late_bound_secs":10}}}'
run_check
grep -q 'NTPSynchronized=no' "$fixture/check-err" &&
    ! grep -q 'chronyc tracking' "$fixture/check-err" &&
    [[ "$(cat "$fixture/check-status")" == 0 ]] &&
    pass "a late bound of 10 does not warn on a 3 s offset" ||
    fail "a late bound of 10 does not warn on a 3 s offset: $(cat "$fixture/check-err")"

printf 'nodeDown\n' >> "$KEEPER_HOSTS"
run_check
grep -q 'nodeLate:' "$fixture/check-err" && grep -q 'nodeDown' "$fixture/ssh-hosts" &&
    [[ "$(cat "$fixture/check-status")" == 0 ]] &&
    pass "a host that does not answer does not fail the check" ||
    fail "a host that does not answer does not fail the check: status=$(cat "$fixture/check-status") $(cat "$fixture/check-err")"

echo "$passes passed, $failures failed"
test "$failures" -eq 0
