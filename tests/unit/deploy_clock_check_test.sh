#!/usr/bin/env bash
# Checks the deploy-time clock warning in deploy_cluster.sh. Stub timedatectl
# and chronyc binaries on PATH cover a synchronized host, an unsynchronized
# host, a chrony offset below and above half of ingest_late_bound_secs, a
# chrony Leap status other than Normal, both tools missing, chronyc alone
# unable to reach its daemon, and a timedatectl that prints yes but exits
# nonzero. The last three warn that synchronization could not be confirmed.
# The deploy check runs once per host over the ssh stub, warns for a host ssh
# cannot reach, and always exits 0. The
# stub drops stdin, the way ssh -n does, and runs the remote command with
# /bin/sh.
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
export STUB_NTP_FAIL= STUB_NTP_EXIT= STUB_CHRONY_LEAP=Normal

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
# Installed, but D-Bus does not answer: empty stdout, noise on stderr, exit 1.
if [[ -n "${STUB_NTP_FAIL:-}" ]]; then
    echo "Failed to connect to bus: No such file or directory" >&2
    exit 1
fi
if [[ "${1:-}" == show ]]; then
    printf '%s\n' "${STUB_NTP_SYNCHRONIZED:-yes}"
    exit "${STUB_NTP_EXIT:-0}"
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
    printf 'Leap status     : %s\n' "${STUB_CHRONY_LEAP:-Normal}"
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
[[ "$(grep -c . "$fixture/warn-out")" == 1 ]] &&
    grep -q 'clock synchronization could not be confirmed' "$fixture/warn-out" &&
    [[ "$(cat "$fixture/warn-status")" == 0 ]] &&
    pass "both timedatectl and chronyc missing warns once that synchronization could not be confirmed" ||
    fail "both timedatectl and chronyc missing warns once that synchronization could not be confirmed: $(cat "$fixture/warn-out")"

STUB_CHRONY_OFFSET=0.000001 STUB_CHRONY_LEAP='Not synchronised'
warnings_of 5 "$only_chrony:$minpath"
grep -q 'Leap status: Not synchronised' "$fixture/warn-out" &&
    ! grep -q 'could not be confirmed' "$fixture/warn-out" &&
    [[ "$(cat "$fixture/warn-status")" == 0 ]] &&
    pass "chrony alone with Leap status Not synchronised and a tiny offset warns" ||
    fail "chrony alone with Leap status Not synchronised and a tiny offset warns: $(cat "$fixture/warn-out")"
STUB_CHRONY_LEAP=Normal

STUB_CHRONY_OFFSET=0.1
warnings_of 5 "$only_chrony:$minpath"
check_quiet "chrony alone with Leap status Normal and a 0.1 s offset does not warn"

STUB_CHRONY_FAIL=1
warnings_of 5 "$only_chrony:$minpath"
grep -q 'clock synchronization could not be confirmed' "$fixture/warn-out" &&
    [[ "$(cat "$fixture/warn-status")" == 0 ]] &&
    pass "chronyc alone that cannot talk to its daemon warns that synchronization could not be confirmed" ||
    fail "chronyc alone that cannot talk to its daemon warns that synchronization could not be confirmed: $(cat "$fixture/warn-out")"
STUB_CHRONY_FAIL=

STUB_CHRONY_OFFSET=4 STUB_CHRONY_DIRECTION=slow
warnings_of 5 "$only_chrony:$minpath"
grep -q '4 seconds slow' "$fixture/warn-out" && ! grep -q 'NTPSynchronized' "$fixture/warn-out" &&
    ! grep -q 'could not be confirmed' "$fixture/warn-out" &&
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

STUB_NTP_FAIL=1 STUB_NTP_SYNCHRONIZED=yes STUB_CHRONY_OFFSET=0.1 STUB_CHRONY_DIRECTION=slow
warnings_of 5 "$both"
grep -q 'clock synchronization could not be confirmed' "$fixture/warn-out" &&
    ! grep -q 'chronyc tracking' "$fixture/warn-out" &&
    [[ "$(cat "$fixture/warn-status")" == 0 ]] &&
    pass "timedatectl that prints nothing and exits 1 warns and exits 0" ||
    fail "timedatectl that prints nothing and exits 1 warns and exits 0: $(cat "$fixture/warn-out") err=$(cat "$fixture/warn-err")"
STUB_NTP_FAIL=

STUB_NTP_EXIT=1 STUB_NTP_SYNCHRONIZED=yes STUB_CHRONY_OFFSET=0.1 STUB_CHRONY_DIRECTION=slow
warnings_of 5 "$both"
grep -q 'clock synchronization could not be confirmed' "$fixture/warn-out" &&
    ! grep -q 'reports NTPSynchronized' "$fixture/warn-out" &&
    ! grep -q 'chronyc tracking' "$fixture/warn-out" &&
    [[ "$(cat "$fixture/warn-status")" == 0 ]] &&
    pass "timedatectl that prints yes and exits 1 warns that synchronization could not be confirmed" ||
    fail "timedatectl that prints yes and exits 1 warns that synchronization could not be confirmed: $(cat "$fixture/warn-out") err=$(cat "$fixture/warn-err")"
STUB_NTP_EXIT=

# The deploy loop: one ssh per host, the bound from the conf, never a failure.
# ssh is a program on PATH, because check_host_clocks runs it under timeout,
# which cannot see a shell function. It discards stdin, as ssh -n does, and
# runs the remote command through /bin/sh, which is dash here. A script sent
# on stdin, or a $'...' quote, never runs.
WORK_DIR="$fixture/work"
CONF_DIR="$WORK_DIR/conf"
CONF_FILE="$CONF_DIR/default-chrono-conf.json"
VISOR_HOSTS="$CONF_DIR/hosts_visor"
GRAPHER_HOSTS="$CONF_DIR/hosts_grapher"
KEEPER_HOSTS="$CONF_DIR/hosts_keeper"
PLAYER_HOSTS="$CONF_DIR/hosts_player"
mkdir -p "$CONF_DIR" "$fixture/sshbin"
export CLOCK_TEST_SSH_LOG="$fixture/ssh-hosts" CLOCK_TEST_TOOL_PATH="$both"
export CLOCK_TEST_STALL_HOST= CLOCK_TEST_STALL_SECS=60
cat > "$fixture/sshbin/ssh" << 'EOF'
#!/bin/bash
# Stands in for ssh -n. Stdin is not forwarded, so a script delivered on
# stdin never runs. The remote command is executed by /bin/sh (dash).
log=${CLOCK_TEST_SSH_LOG:?}
exec 0</dev/null
while [[ $# -gt 0 ]]; do
    case "$1" in
    -n) shift ;;
    -o) shift 2 ;;
    *) break ;;
    esac
done
host=$1
shift
printf '%s\n' "$host" >> "$log"
if [[ "$host" == nodeDown ]]; then
    exit 255
fi
if [[ -n "${CLOCK_TEST_STALL_HOST:-}" && "$host" == "$CLOCK_TEST_STALL_HOST" ]]; then
    exec sleep "${CLOCK_TEST_STALL_SECS:-60}"
fi
case "$host" in
nodeSync)
    STUB_NTP_SYNCHRONIZED=yes STUB_CHRONY_OFFSET=0.1 STUB_CHRONY_DIRECTION=slow STUB_NTP_FAIL=
    ;;
nodeLate)
    STUB_NTP_SYNCHRONIZED=no STUB_CHRONY_OFFSET=3 STUB_CHRONY_DIRECTION=slow STUB_NTP_FAIL=
    ;;
*)
    exit 255
    ;;
esac
export STUB_NTP_SYNCHRONIZED STUB_CHRONY_OFFSET STUB_CHRONY_DIRECTION STUB_CHRONY_FAIL STUB_NTP_FAIL STUB_CHRONY_LEAP
export PATH="${CLOCK_TEST_TOOL_PATH:?}:/usr/bin:/bin"
exec /bin/sh -c "$*"
EOF
chmod +x "$fixture/sshbin/ssh"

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
        PATH="$fixture/sshbin:$PATH" check_host_clocks > "$fixture/check-out" 2> "$fixture/check-err"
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
    grep -q 'nodeDown: the clock could not be checked; the probe exited with status 255' "$fixture/check-err" &&
    ! grep -q 'nodeSync:' "$fixture/check-err" &&
    [[ "$(cat "$fixture/check-status")" == 0 ]] &&
    pass "a host that does not answer warns and does not fail the check" ||
    fail "a host that does not answer warns and does not fail the check: status=$(cat "$fixture/check-status") $(cat "$fixture/check-err")"

# A connected probe that stalls. timeout 20s must win over the 60 s sleep,
# warn, and still contact a host that sorts after nodeStall. nodeLate sorts
# before it, so that warning alone would pass if the loop stopped on the
# timeout. Under 30 s is the deadline plus slack; 15 s or more shows the
# probe was not skipped at once.
write_hosts
printf 'nodeStall\n' >> "$KEEPER_HOSTS"
CLOCK_TEST_STALL_HOST=nodeStall
SECONDS=0
run_check
stalled=$SECONDS
CLOCK_TEST_STALL_HOST=
[[ "$stalled" -ge 15 && "$stalled" -lt 30 ]] &&
    grep -q 'nodeStall: the clock could not be checked' "$fixture/check-err" &&
    grep -q 'nodeLate:' "$fixture/check-err" &&
    awk '$0 == "nodeStall" { stall = 1 } stall && $0 == "nodeSync" { sync = 1 } END { exit !sync }' "$fixture/ssh-hosts" &&
    [[ "$(cat "$fixture/check-status")" == 0 ]] &&
    pass "a probe that stalls is given up within 20 s and nodeSync is still contacted (${stalled} s)" ||
    fail "a probe that stalls is given up within 20 s and nodeSync is still contacted (${stalled} s): status=$(cat "$fixture/check-status") hosts=$(cat "$fixture/ssh-hosts") $(cat "$fixture/check-err")"

echo "$passes passed, $failures failed"
test "$failures" -eq 0
