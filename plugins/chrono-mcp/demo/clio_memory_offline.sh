#!/usr/bin/env bash
# Offline checks for clio_memory.sh against stub tools. It deploys nothing and needs no
# model. CTest runs it as Unit_ChronoMCP_ClioMemoryOffline.
set -uo pipefail

demo=$(cd "$(dirname "$0")" && pwd)/clio_memory.sh
failures=0

say() {
    printf '== %s\n' "$1"
}

fail() {
    printf 'FAIL %s\n' "$1" >&2
    failures=$((failures + 1))
}

assert_eq() {
    local label=$1 expected=$2 actual=$3
    if [ "$actual" != "$expected" ]; then
        fail "$label: expected [$expected] actual [$actual]"
    fi
}

require_demo() {
    if [ ! -f "$demo" ]; then
        printf 'FAIL missing %s\n' "$demo" >&2
        exit 1
    fi
}

tool_line() {
    python3 -c 'import json,sys; body=json.loads(sys.argv[1]); print(json.dumps({"kind":"message","role":"tool_result","payload":{"isError":False,"result":{"content":[{"text":json.dumps(body)}]}}}))' "$1"
}

receipt() {
    local op=$1 time=$2 client=${3-1} index=${4-0}
    local client_json index_json
    if [ "$client" = "null" ]; then client_json=null; else client_json=\"$client\"; fi
    if [ "$index" = "null" ]; then index_json=null; else index_json=\"$index\"; fi
    printf '%s' "{\"stored\":\"durable\",\"operation_id\":\"$op\",\"receipt\":{\"story\":\"clio-memory\",\"time\":\"$time\",\"client_id\":$client_json,\"index\":$index_json}}"
}

event_obj() {
    local time=$1 text=$2 client=${3-1} index=${4-0}
    local client_json index_json
    if [ "$client" = "null" ]; then client_json=null; else client_json=\"$client\"; fi
    if [ "$index" = "null" ]; then index_json=null; else index_json=\"$index\"; fi
    printf '%s' "{\"id\":{\"story\":\"clio-memory\",\"time\":\"$time\",\"client_id\":$client_json,\"index\":$index_json},\"content\":{\"encoding\":\"utf8\",\"data\":$(python3 -c 'import json,sys; print(json.dumps(sys.argv[1]))' "$text")}}"
}

write_pair() {
    local remember=$1 recall=$2
    shift 2
    : >"$remember"
    : >"$recall"
    local spec
    for spec in "$@"; do
        IFS='|' read -r op time text client index <<<"$spec"
        tool_line "$(receipt "$op" "$time" "$client" "$index")" >>"$remember"
        events+=("$(event_obj "$time" "$text" "$client" "$index")")
    done
}

write_recall() {
    local path=$1 complete=$2
    shift 2
    local joined="" event
    for event in "$@"; do
        if [ -n "$joined" ]; then joined="$joined,"; fi
        joined="$joined$event"
    done
    local flag=false
    if [ "$complete" = yes ]; then flag=true; fi
    tool_line "{\"answer_complete\":$flag,\"events\":[$joined]}" >"$path"
}

check_ledgers() {
    local rc=0
    check_out=$(bash "$demo" --check --ledgers "$1" "$2" 2>&1) || rc=$?
    check_status=$rc
}

require_demo

say "missing CLIO_PROVIDER_URL and CLIO_MODEL"
empty=$(mktemp -d)
rc=0
demo_out=$(TMPDIR=$empty env -u CLIO_PROVIDER_URL -u CLIO_MODEL -u DAEMONS_LOCK bash "$demo" 2>"$empty.err") || rc=$?
assert_eq "missing both status" 1 "$rc"
assert_eq "missing both message" "FAIL set CLIO_PROVIDER_URL and CLIO_MODEL before deployment; nothing was started" "$demo_out"
if [ -n "$(find "$empty" -mindepth 1 -print -quit)" ]; then
    fail "missing both created files"
fi
rm -rf "$empty" "$empty.err"

say "missing CLIO_MODEL only"
rc=0
demo_out=$(env -u CLIO_MODEL -u DAEMONS_LOCK CLIO_PROVIDER_URL=http://127.0.0.1:9/v1 bash "$demo" 2>/dev/null) || rc=$?
assert_eq "missing model status" 1 "$rc"
assert_eq "missing model message" "FAIL set CLIO_MODEL before deployment; nothing was started" "$demo_out"

say "checker pass with full 3.x ids"
case=$(mktemp -d)
events=()
write_pair "$case/remember.jsonl" "$case/unused.jsonl" \
    "clio-memory-1|100|alpha: the build host is dragon|7|1" \
    "clio-memory-2|200|beta: the gate holds mini|7|2" \
    "clio-memory-3|300|gamma: reports go to orch/out|7|3"
write_recall "$case/recall.jsonl" yes "${events[@]}"
check_ledgers "$case/remember.jsonl" "$case/recall.jsonl"
assert_eq "full id status" 0 "$check_status"
assert_eq "full id output" "" "$check_out"
rm -rf "$case"

say "checker pass when live receipts omit client_id and index"
case=$(mktemp -d)
events=()
write_pair "$case/remember.jsonl" "$case/unused.jsonl" \
    "clio-memory-1|100|alpha: the build host is dragon|null|null" \
    "clio-memory-2|200|beta: the gate holds mini|null|null" \
    "clio-memory-3|300|gamma: reports go to orch/out|null|null"
events=("$(event_obj 100 "alpha: the build host is dragon" 4 1)" "$(event_obj 200 "beta: the gate holds mini" 4 2)" "$(event_obj 300 "gamma: reports go to orch/out" 4 3)")
write_recall "$case/recall.jsonl" yes "${events[@]}"
check_ledgers "$case/remember.jsonl" "$case/recall.jsonl"
assert_eq "null receipt status" 0 "$check_status"
assert_eq "null receipt output" "" "$check_out"
rm -rf "$case"

say "checker fail when a receipt client_id disagrees"
case=$(mktemp -d)
events=()
write_pair "$case/remember.jsonl" "$case/unused.jsonl" \
    "clio-memory-1|100|alpha: the build host is dragon|7|1" \
    "clio-memory-2|200|beta: the gate holds mini|7|2" \
    "clio-memory-3|300|gamma: reports go to orch/out|7|3"
events=("$(event_obj 100 "alpha: the build host is dragon" 8 1)" "$(event_obj 200 "beta: the gate holds mini" 7 2)" "$(event_obj 300 "gamma: reports go to orch/out" 7 3)")
write_recall "$case/recall.jsonl" yes "${events[@]}"
check_ledgers "$case/remember.jsonl" "$case/recall.jsonl"
assert_eq "client mismatch status" 1 "$check_status"
case "$check_out" in
    "session 2 recalled event ids "*) ;;
    *) fail "client mismatch message: $check_out" ;;
esac
rm -rf "$case"

say "checker fail on two durable stores"
case=$(mktemp -d)
events=()
write_pair "$case/remember.jsonl" "$case/unused.jsonl" \
    "clio-memory-1|100|alpha: the build host is dragon|7|1" \
    "clio-memory-2|200|beta: the gate holds mini|7|2"
write_recall "$case/recall.jsonl" yes "${events[@]}"
check_ledgers "$case/remember.jsonl" "$case/recall.jsonl"
assert_eq "short store status" 1 "$check_status"
assert_eq "short store message" "session 1 stored 2 of 3 memories durably: ['clio-memory-1', 'clio-memory-2']" "$check_out"
rm -rf "$case"

say "checker fail when answer_complete is false"
case=$(mktemp -d)
events=()
write_pair "$case/remember.jsonl" "$case/unused.jsonl" \
    "clio-memory-1|100|alpha: the build host is dragon|7|1" \
    "clio-memory-2|200|beta: the gate holds mini|7|2" \
    "clio-memory-3|300|gamma: reports go to orch/out|7|3"
write_recall "$case/recall.jsonl" no "${events[@]}"
check_ledgers "$case/remember.jsonl" "$case/recall.jsonl"
assert_eq "incomplete status" 1 "$check_status"
assert_eq "incomplete message" "session 2 recall answer_complete is False" "$check_out"
rm -rf "$case"

say "checker fail on two recalled events"
case=$(mktemp -d)
events=()
write_pair "$case/remember.jsonl" "$case/unused.jsonl" \
    "clio-memory-1|100|alpha: the build host is dragon|7|1" \
    "clio-memory-2|200|beta: the gate holds mini|7|2" \
    "clio-memory-3|300|gamma: reports go to orch/out|7|3"
write_recall "$case/recall.jsonl" yes "${events[@]:0:2}"
check_ledgers "$case/remember.jsonl" "$case/recall.jsonl"
assert_eq "two events status" 1 "$check_status"
if [[ "$check_out" != "session 2 recalled event ids "* ]]; then
    fail "two events message: $check_out"
fi
if [[ "$check_out" != *"('clio-memory', '200', '7', '2')], session 1 stored"* ]]; then
    fail "two events did not stop after the second id: $check_out"
fi
rm -rf "$case"

say "checker fail on four recalled events"
case=$(mktemp -d)
events=()
write_pair "$case/remember.jsonl" "$case/unused.jsonl" \
    "clio-memory-1|100|alpha: the build host is dragon|7|1" \
    "clio-memory-2|200|beta: the gate holds mini|7|2" \
    "clio-memory-3|300|gamma: reports go to orch/out|7|3"
events+=("$(event_obj 400 "extra: not a stored fact" 7 4)")
write_recall "$case/recall.jsonl" yes "${events[@]}"
check_ledgers "$case/remember.jsonl" "$case/recall.jsonl"
assert_eq "four events status" 1 "$check_status"
case "$check_out" in
    *"('clio-memory', '400', '7', '4')"*) ;;
    *) fail "four events message: $check_out" ;;
esac
rm -rf "$case"

say "checker fail when the texts differ"
case=$(mktemp -d)
events=()
write_pair "$case/remember.jsonl" "$case/unused.jsonl" \
    "clio-memory-1|100|alpha: the build host is dragon|7|1" \
    "clio-memory-2|200|beta: the gate holds mini|7|2" \
    "clio-memory-3|300|gamma: reports go to orch/out|7|3"
events=("$(event_obj 100 "alpha: wrong" 7 1)" "$(event_obj 200 "beta: the gate holds mini" 7 2)" "$(event_obj 300 "gamma: reports go to orch/out" 7 3)")
write_recall "$case/recall.jsonl" yes "${events[@]}"
check_ledgers "$case/remember.jsonl" "$case/recall.jsonl"
assert_eq "text status" 1 "$check_status"
case "$check_out" in
    "session 2 recalled texts "*) ;;
    *) fail "text message: $check_out" ;;
esac
rm -rf "$case"

say "checker fail on a sprint-shaped receipt"
case=$(mktemp -d)
tool_line '{"stored":"durable","operation_id":"clio-memory-1","receipt":{"event_id":{"story_id":1,"writer_id":2,"incarnation":3,"sequence":4}}}' >"$case/remember.jsonl"
tool_line '{"answer_complete":true,"events":[]}' >"$case/recall.jsonl"
check_ledgers "$case/remember.jsonl" "$case/recall.jsonl"
assert_eq "sprint receipt status" 1 "$check_status"
case "$check_out" in
    *"not a 3.x id"*) ;;
    *) fail "sprint receipt message: $check_out" ;;
esac
rm -rf "$case"

say "checker session lookup"
case=$(mktemp -d)
events=()
write_pair "$case/remember.jsonl" "$case/unused.jsonl" \
    "clio-memory-1|100|alpha: the build host is dragon|7|1" \
    "clio-memory-2|200|beta: the gate holds mini|7|2" \
    "clio-memory-3|300|gamma: reports go to orch/out|7|3"
write_recall "$case/recall.jsonl" yes "${events[@]}"
mkdir -p "$case/home/state/sessions/main/remember-1" "$case/home/state/sessions/main/recall-2"
command cp -f "$case/remember.jsonl" "$case/home/state/sessions/main/remember-1/current.jsonl"
command cp -f "$case/recall.jsonl" "$case/home/state/sessions/main/recall-2/current.jsonl"
printf '%s\n' '{"type":"other"}' '{"type":"session","id":"remember-1"}' >"$case/s1.jsonl"
printf '%s\n' '{"type":"session","id":"recall-2"}' >"$case/s2.jsonl"
rc=0
check_out=$(bash "$demo" --check --sessions "$case/home" "$case/s1.jsonl" "$case/s2.jsonl" 2>&1) || rc=$?
assert_eq "session lookup status" 0 "$rc"
assert_eq "session lookup output" "" "$check_out"
rm -rf "$case"

install_fake() {
    local root=$1 clio_body=$2
    local install=$root/home/chronolog-install/chronolog
    mkdir -p "$install/bin" "$install/lib" "$install/tools/deploy" "$install/conf" \
        "$install/wal/keeper-1" "$install/monitor" "$root/home/.local/bin" "$root/tmp" "$root/fixture"
    printf '%s\n' 'template' >"$install/conf/default-chrono-conf.json"
    printf '%s\n' 'client' >"$install/conf/default-chrono-client-conf.json"
    printf '%s\n' 'library' >"$install/lib/libchrono.so"
    printf '%s\n' 'script' >"$install/tools/deploy/deploy_local.sh"
    printf '%s\n' 'wal' >"$install/wal/keeper-1/events.wal"
    printf '%s\n' 'lock' >"$install/monitor/instance.lock"
    printf '%s\n' '#!/bin/bash' 'exit 0' >"$root/home/.local/bin/pgrep"
    printf '%s\n' '#!/bin/bash' '[ -z "${FAKE_MCP_ENV:-}" ] || env >"$FAKE_MCP_ENV"' 'exit 0' \
        >"$install/bin/chronolog-mcp"
    cat >"$install/bin/chronolog-instance" << 'EOF'
#!/bin/bash
log=${FAKE_LOG:?}
work=
args=()
while [ $# -gt 0 ]; do
    case $1 in
        --work-dir) work=$2; shift 2 ;;
        *) args+=("$1"); shift ;;
    esac
done
cmd=${args[0]:-}
printf '%s %s\n' "$cmd" "$work" >>"$log"
[ -z "${FAKE_ENV:-}" ] || env >>"$FAKE_ENV"
case $cmd in
    up)
        if [ -e "$work/wal" ] || [ -e "$work/monitor" ]; then
            printf 'runtime state copied into %s\n' "$work" >&2
            exit 1
        fi
        if [ ! -f "$work/conf/default-chrono-conf.json" ] || [ ! -d "$work/bin" ] || [ ! -d "$work/lib" ] || [ ! -d "$work/tools" ]; then
            printf 'static install files missing in %s\n' "$work" >&2
            exit 1
        fi
        mkdir -p "$work/conf"
        printf '%s\n' '{"chrono_keeper":{"DataStoreInternals":{"story_chunk_duration_secs":0,"ingest_late_bound_secs":0,"live_tail_read":true},"WAL":{"enabled":true}}}' >"$work/conf/chrono-keeper-conf-1.json"
        printf '%s\n' '{"chrono_client":{}}' >"$work/conf/chrono-client-conf.json"
        printf '%s\n' '{"ok":true,"command":"up","state":"ready","changed":true,"wal":true,"live_tail":true,"keepers":1,"groups":1}'
        ;;
    status)
        printf '%s\n' '{"ok":true,"command":"status","state":"stopped"}'
        ;;
    down)
        if [ -n "${FAKE_DOWN_SLEEP:-}" ]; then
            sleep "$FAKE_DOWN_SLEEP"
            printf 'down-end %s\n' "$work" >>"$log"
        fi
        printf '%s\n' '{"ok":true,"command":"down","state":"stopped","stop_budget_s":1}'
        ;;
    *)
        printf 'unexpected command %s\n' "$cmd" >&2
        exit 1
        ;;
esac
EOF
    printf '%s\n' "$clio_body" >"$root/home/.local/bin/clio-coder"
    chmod +x "$root/home/.local/bin/pgrep" "$root/home/.local/bin/clio-coder" \
        "$install/bin/chronolog-instance" "$install/bin/chronolog-mcp"
}

say "fake deployment passes and stops"
root=$(mktemp -d)
install_fake "$root" '#!/bin/bash
prompt=${!#}
settings=$CLIO_CODER_HOME/config/settings.yaml
if ! grep -q "Authorization: Bearer" "$settings" || ! grep -q "maxTokens: 4096" "$settings"; then
    printf "demo target is missing the bare Authorization header or the output cap\n" >&2
    exit 1
fi
mcp=$CLIO_CODER_HOME/config/mcp.yaml
if ! grep -q "actionClass: read" "$mcp" || grep -q "actionClass: execute" "$mcp"; then
    printf "chronolog server is not classed read\n" >&2
    exit 1
fi
tools=gateway,mcp_chronolog__context_open,mcp_chronolog__context_remember,mcp_chronolog__context_recall
if [[ " $* " != *" --allow-tools $tools "* ]]; then
    printf "session tools are not narrowed: %s\n" "${*:1:$#-1}" >&2
    exit 1
fi
if [ -n "${CLIO_CODER_CONFIG_DIR:-}${CLIO_CODER_DATA_DIR:-}${CLIO_CODER_STATE_DIR:-}${CLIO_CODER_CACHE_DIR:-}" ]; then
    printf "clio directory overrides are still set\n" >&2
    exit 1
fi
if [[ $prompt == *context_recall* ]]; then
    id=recall-2
    src=$CLIO_FIXTURE/recall.jsonl
else
    id=remember-1
    src=$CLIO_FIXTURE/remember.jsonl
fi
mkdir -p "$CLIO_CODER_HOME/state/sessions/main/$id"
command cp -f "$src" "$CLIO_CODER_HOME/state/sessions/main/$id/current.jsonl"
printf "%s\n" "{\"type\":\"session\",\"id\":\"$id\"}"
'
events=()
write_pair "$root/fixture/remember.jsonl" "$root/fixture/blank" \
    "clio-memory-1|100|alpha: the build host is dragon|7|1" \
    "clio-memory-2|200|beta: the gate holds mini|7|2" \
    "clio-memory-3|300|gamma: reports go to orch/out|7|3"
write_recall "$root/fixture/recall.jsonl" yes "${events[@]}"
rc=0
demo_out=$(
    HOME=$root/home TMPDIR=$root/tmp FAKE_LOG=$root/instance.log CLIO_FIXTURE=$root/fixture \
        CLIO_PROVIDER_URL=http://127.0.0.1:9/v1 CLIO_MODEL=demo-model \
        CLIO_CODER_CONFIG_DIR=$root/wrong-config CLIO_CODER_DATA_DIR=$root/wrong-data \
        CLIO_CODER_STATE_DIR=$root/wrong-state CLIO_CODER_CACHE_DIR=$root/wrong-cache \
        env -u DAEMONS_LOCK -u CLIO_API_KEY_ENV bash "$demo" --daemon-lock "$root/daemons.lock" \
        --keep-sessions "$root/kept" 2>"$root/err"
) || rc=$?
assert_eq "fake deploy status" 0 "$rc"
last_line=$(printf '%s\n' "$demo_out" | tail -n 1)
assert_eq "fake deploy result" "PASS clio-memory" "$last_line"
gap_line=$(printf '%s\n' "$demo_out" | grep '"attempts":' | tail -n 1)
case "$gap_line" in
    '{"step":"session gap","seconds":'*',"budget_s":5,"attempts":1}') ;;
    *) fail "fake deploy did not report one recall inside budget 5: $gap_line" ;;
esac
case "$demo_out" in
    *'"held":true'*) ;;
    *) fail "fake deploy did not hold the daemon lock" ;;
esac
if ! grep -q '^up ' "$root/instance.log" || ! grep -q '^down ' "$root/instance.log"; then
    fail "fake deploy instance log: $(cat "$root/instance.log")"
fi
work_line=$(grep '^up ' "$root/instance.log" | head -n 1)
work_path=${work_line#up }
if [ -d "$work_path" ]; then
    fail "scratch work directory remains: $work_path"
fi
if [ -n "$(find "$root/tmp" -mindepth 1 -print -quit)" ]; then
    fail "runtime directory remains"
fi
if ! flock -n "$root/daemons.lock" -c true; then
    fail "daemon lock is still held"
fi
if [ "$(cat "$root/home/chronolog-install/chronolog/wal/keeper-1/events.wal")" != wal ]; then
    fail "install WAL was modified"
fi
if [ -s "$root/err" ]; then
    fail "fake deploy stderr: $(cat "$root/err")"
fi
kept_run=$(echo "$root"/kept/run-*)
if [ ! -f "$kept_run/s1.jsonl" ] || [ ! -f "$kept_run/s2.jsonl" ]; then
    fail "kept terminal transcripts missing"
fi
if [ ! -f "$kept_run/state/sessions/main/remember-1/current.jsonl" ] \
    || [ ! -f "$kept_run/state/sessions/main/recall-2/current.jsonl" ]; then
    fail "kept nested transcripts missing"
fi
case "$demo_out" in
    *"\"path\":\"$kept_run\""*) ;;
    *) fail "transcript path was not printed: $(printf '%s\n' "$demo_out" | grep transcripts || true)" ;;
esac
rm -rf "$root"

say "default staging links the install venv and cleanup leaves it"
root=$(mktemp -d)
install_fake "$root" '#!/bin/bash
prompt=${!#}
if [[ $prompt == *context_recall* ]]; then
    id=recall-2
    src=$CLIO_FIXTURE/recall.jsonl
else
    id=remember-1
    src=$CLIO_FIXTURE/remember.jsonl
fi
mkdir -p "$CLIO_CODER_HOME/state/sessions/main/$id"
command cp -f "$src" "$CLIO_CODER_HOME/state/sessions/main/$id/current.jsonl"
printf "%s\n" "{\"type\":\"session\",\"id\":\"$id\"}"
'
install=$root/home/chronolog-install/chronolog
mkdir -p "$install/venv/bin" "$install/venv/lib"
marker='sample marker'
printf '%s\n' "$marker" >"$install/venv/.chronolog-mcp-complete"
printf '%s\n' '#!/bin/bash' 'exec /usr/bin/python3 "$@"' >"$install/venv/bin/python"
chmod +x "$install/venv/bin/python"
command mv "$install/bin/chronolog-instance" "$install/bin/chronolog-instance.real"
cat >"$install/bin/chronolog-instance" << EOF
#!/bin/bash
work=
args=("\$@")
while [ \$# -gt 0 ]; do
    case \$1 in
        --work-dir) work=\$2; shift 2 ;;
        *) shift ;;
    esac
done
if [ "\${args[0]:-}" = --work-dir ] && [ "\${args[2]:-}" = up ]; then
    if [ ! -L "\$work/venv" ] || [ "\$(realpath "\$work/venv")" != "\$(realpath "$install/venv")" ]; then
        printf 'scratch venv is not the source install venv in %s\n' "\$work" >&2
        exit 1
    fi
    if [ ! -f "\$work/venv/.chronolog-mcp-complete" ]; then
        printf 'scratch venv is missing the MCP marker in %s\n' "\$work" >&2
        exit 1
    fi
fi
exec "$install/bin/chronolog-instance.real" "\${args[@]}"
EOF
chmod +x "$install/bin/chronolog-instance"
events=()
write_pair "$root/fixture/remember.jsonl" "$root/fixture/blank" \
    "clio-memory-1|100|alpha: the build host is dragon|7|1" \
    "clio-memory-2|200|beta: the gate holds mini|7|2" \
    "clio-memory-3|300|gamma: reports go to orch/out|7|3"
write_recall "$root/fixture/recall.jsonl" yes "${events[@]}"
rc=0
demo_out=$(
    HOME=$root/home TMPDIR=$root/tmp FAKE_LOG=$root/instance.log CLIO_FIXTURE=$root/fixture \
        CLIO_PROVIDER_URL=http://127.0.0.1:9/v1 CLIO_MODEL=demo-model \
        env -u DAEMONS_LOCK -u CLIO_API_KEY_ENV bash "$demo" --daemon-lock "$root/daemons.lock" \
        2>"$root/err"
) || rc=$?
assert_eq "venv staging status" 0 "$rc"
assert_eq "venv staging result" "PASS clio-memory" "$(printf '%s\n' "$demo_out" | tail -n 1)"
if [ "$(cat "$install/venv/.chronolog-mcp-complete")" != "$marker" ] \
    || [ ! -x "$install/venv/bin/python" ]; then
    fail "source venv was removed or changed"
fi
if [ -s "$root/err" ]; then
    fail "venv staging stderr: $(cat "$root/err")"
fi
rm -rf "$root"

say "named key variable reaches clio only, and transcripts default to the work directory"
root=$(mktemp -d)
install_fake "$root" '#!/bin/bash
prompt=${!#}
settings=$CLIO_CODER_HOME/config/settings.yaml
mcp=$CLIO_CODER_HOME/config/mcp.yaml
if [ "${CLIO_KEY:-}" != offline-sentinel-not-a-key ]; then
    printf "clio did not receive the key variable\n" >&2
    exit 1
fi
if ! grep -q "apiKeyEnvVar: \"CLIO_KEY\"" "$settings" || ! grep -q "maxTokens: 4096" "$settings"; then
    printf "settings missing apiKeyEnvVar or the output cap\n" >&2
    exit 1
fi
if grep -q "Authorization: Bearer" "$settings"; then
    printf "settings still send the bare scheme\n" >&2
    exit 1
fi
server=$(sed -n "s/^    command: \"\(.*\)\"$/\1/p" "$mcp")
if [[ $server != */clio-memory-run.*/mcp-launch ]]; then
    printf "mcp command is not the launcher: %s\n" "$server" >&2
    exit 1
fi
"$server" || { printf "mcp launcher failed\n" >&2; exit 1; }
command cp -f "$settings" "$mcp" "$server" "$CLIO_CONFIG_COPY/"
if [[ $prompt == *context_recall* ]]; then
    id=recall-2
    src=$CLIO_FIXTURE/recall.jsonl
else
    id=remember-1
    src=$CLIO_FIXTURE/remember.jsonl
fi
mkdir -p "$CLIO_CODER_HOME/state/sessions/main/$id"
command cp -f "$src" "$CLIO_CODER_HOME/state/sessions/main/$id/current.jsonl"
printf "%s\n" "{\"type\":\"session\",\"id\":\"$id\"}"
'
events=()
write_pair "$root/fixture/remember.jsonl" "$root/fixture/blank" \
    "clio-memory-1|100|alpha: the build host is dragon|7|1" \
    "clio-memory-2|200|beta: the gate holds mini|7|2" \
    "clio-memory-3|300|gamma: reports go to orch/out|7|3"
write_recall "$root/fixture/recall.jsonl" yes "${events[@]}"
# A dollar sign and a space in the work directory must survive the launcher.
work="$root/work \$unset dir"
mkdir -p "$work" "$root/config-copy"
for part in bin lib tools conf; do
    command cp -a "$root/home/chronolog-install/chronolog/$part" "$work/$part"
done
for run in 1 2; do
    rc=0
    demo_out=$(
        HOME=$root/home TMPDIR=$root/tmp FAKE_LOG=$root/instance.log CLIO_FIXTURE=$root/fixture \
            FAKE_ENV=$root/instance.env FAKE_MCP_ENV=$root/mcp.env CLIO_CONFIG_COPY=$root/config-copy \
            CLIO_PROVIDER_URL=http://127.0.0.1:9/v1 CLIO_MODEL=demo-model \
            CLIO_API_KEY_ENV=CLIO_KEY CLIO_KEY=offline-sentinel-not-a-key \
            env -u DAEMONS_LOCK bash "$demo" --daemon-lock "$root/daemons.lock" \
            --work-dir "$work" 2>"$root/err"
    ) || rc=$?
    printf '%s\n' "$demo_out" >>"$root/out"
    assert_eq "named key status, run $run" 0 "$rc"
    assert_eq "named key result, run $run" "PASS clio-memory" "$(printf '%s\n' "$demo_out" | tail -n 1)"
done
runs=("$work"/clio-sessions/run-*)
assert_eq "per-run transcript directories" 2 "${#runs[@]}"
for run_dir in "${runs[@]}"; do
    [ -f "$run_dir/state/sessions/main/remember-1/current.jsonl" ] || fail "default transcripts missing in $run_dir"
    grep -qF "\"path\":\"$run_dir\"" "$root/out" || fail "default transcript path not printed: $run_dir"
done
if [ ! -s "$root/instance.env" ] || grep -q '^CLIO_KEY=' "$root/instance.env"; then
    fail "chronolog-instance received the key variable"
fi
if [ ! -s "$root/mcp.env" ] || grep -q '^CLIO_KEY=' "$root/mcp.env"; then
    fail "the MCP server received the key variable"
fi
if grep -rq "offline-sentinel-not-a-key" "$root/config-copy" "$work" "$root/instance.env" \
    "$root/mcp.env" "$root/out" "$root/err"; then
    fail "the key value was written"
fi
if [ -s "$root/err" ]; then
    fail "named key stderr: $(cat "$root/err")"
fi
: >"$root/not-a-directory"
rc=0
demo_out=$(
    HOME=$root/home TMPDIR=$root/tmp FAKE_LOG=$root/instance.log CLIO_FIXTURE=$root/fixture \
        CLIO_CONFIG_COPY=$root/config-copy CLIO_PROVIDER_URL=http://127.0.0.1:9/v1 CLIO_MODEL=demo-model \
        CLIO_API_KEY_ENV=CLIO_KEY CLIO_KEY=offline-sentinel-not-a-key \
        env -u DAEMONS_LOCK bash "$demo" --daemon-lock "$root/daemons.lock" \
        --work-dir "$work" --keep-sessions "$root/not-a-directory" 2>/dev/null
) || rc=$?
assert_eq "uncopied transcripts status" 1 "$rc"
[[ $(printf '%s\n' "$demo_out" | tail -n 1) == "FAIL cannot create session transcript directory "* ]] \
    || fail "uncopied transcripts result: $demo_out"
rm -rf "$root"

say "a bad CLIO_API_KEY_ENV is refused before anything starts"
empty=$(mktemp -d)
key_refusal() {
    local label=$1 want=$2
    shift 2
    local rc=0 out
    out=$(env -u CLIO_KEY -u DAEMONS_LOCK TMPDIR="$empty" CLIO_PROVIDER_URL=http://127.0.0.1:9/v1 \
        CLIO_MODEL=demo-model "$@" bash "$demo" 2>&1) || rc=$?
    assert_eq "$label status" 1 "$rc"
    assert_eq "$label message" "$want" "$out"
}
unusable="FAIL the variable named by CLIO_API_KEY_ENV is not exported or is empty; nothing was started"
key_refusal "invalid key variable name" \
    "FAIL CLIO_API_KEY_ENV is not an environment variable name; nothing was started" CLIO_API_KEY_ENV=sk-not-a-name
key_refusal "unset key variable" "$unusable" CLIO_API_KEY_ENV=CLIO_KEY
key_refusal "empty key variable" "$unusable" CLIO_API_KEY_ENV=CLIO_KEY CLIO_KEY=
if [ -n "$(find "$empty" -mindepth 1 -print -quit)" ]; then
    fail "key refusal created files"
fi
rm -rf "$empty"

say "SIGHUP stops the deployment without the host lock"
root=$(mktemp -d)
install_fake "$root" '#!/bin/bash
touch "$CLIO_STARTED"
sleep 300
'
rc=0
HOME=$root/home TMPDIR=$root/tmp FAKE_LOG=$root/instance.log CLIO_FIXTURE=$root/fixture \
    CLIO_PROVIDER_URL=http://127.0.0.1:9/v1 CLIO_MODEL=demo-model CLIO_STARTED=$root/started \
    DAEMONS_LOCK= bash "$demo" >"$root/out" 2>"$root/err" &
demo_pid=$!
for _ in 1 2 3 4 5 6 7 8 9 10 11 12 13 14 15 16 17 18 19 20; do
    if [ -f "$root/started" ]; then
        break
    fi
    sleep 0.1
done
if [ ! -f "$root/started" ]; then
    kill -TERM "$demo_pid" 2>/dev/null || true
    wait "$demo_pid" 2>/dev/null || true
    fail "SIGHUP setup did not reach clio: $(cat "$root/out" "$root/err" "$root/instance.log" 2>/dev/null)"
else
    kill -HUP "$demo_pid"
    wait "$demo_pid" || rc=$?
    assert_eq "SIGHUP status" 129 "$rc"
    if ! grep -q 'FAIL SIGHUP' "$root/out"; then
        fail "SIGHUP output: $(cat "$root/out")"
    fi
    if ! grep -q '^down ' "$root/instance.log"; then
        fail "SIGHUP did not stop the deployment: $(cat "$root/instance.log")"
    fi
    if grep -q '"held":true' "$root/out"; then
        fail "empty DAEMONS_LOCK still took a daemon lock"
    fi
    if [ -n "$(find "$root/tmp" -mindepth 1 -print -quit)" ]; then
        fail "SIGHUP left a runtime directory"
    fi
    work_line=$(grep '^up ' "$root/instance.log" | head -n 1)
    work_path=${work_line#up }
    if [ -n "$work_path" ] && [ -d "$work_path" ]; then
        fail "SIGHUP left the scratch work directory: $work_path"
    fi
fi
rm -rf "$root"

say "recall retries until answer_complete within the gap"
root=$(mktemp -d)
install_fake "$root" '#!/bin/bash
prompt=${!#}
printf "%s\n" "$prompt" >>"$CLIO_PROMPTS"
readlink /proc/self/fd/0 >"$CLIO_STDIN"
if [[ $prompt == *context_recall* ]]; then
    n=0
    if [ -f "$CLIO_RECALL_COUNT" ]; then
        n=$(cat "$CLIO_RECALL_COUNT")
    fi
    n=$((n + 1))
    printf "%s\n" "$n" >"$CLIO_RECALL_COUNT"
    if [ "$n" -eq 1 ]; then
        id=recall-1
        src=$CLIO_FIXTURE/recall-incomplete.jsonl
    else
        id=recall-2
        src=$CLIO_FIXTURE/recall.jsonl
    fi
else
    id=remember-1
    src=$CLIO_FIXTURE/remember.jsonl
fi
mkdir -p "$CLIO_CODER_HOME/state/sessions/main/$id"
command cp -f "$src" "$CLIO_CODER_HOME/state/sessions/main/$id/current.jsonl"
printf "%s\n" "{\"type\":\"session\",\"id\":\"$id\"}"
'
events=()
write_pair "$root/fixture/remember.jsonl" "$root/fixture/blank" \
    "clio-memory-1|1797634477168690597|alpha: the build host is dragon|7|1" \
    "clio-memory-2|1797634593818443186|beta: the gate holds mini|7|2" \
    "clio-memory-3|1797634599629582050|gamma: reports go to orch/out|7|3"
write_recall "$root/fixture/recall-incomplete.jsonl" no
write_recall "$root/fixture/recall.jsonl" yes "${events[@]}"
rc=0
demo_out=$(
    HOME=$root/home TMPDIR=$root/tmp FAKE_LOG=$root/instance.log CLIO_FIXTURE=$root/fixture \
        CLIO_PROMPTS=$root/prompts CLIO_STDIN=$root/stdin CLIO_RECALL_COUNT=$root/recalls \
        CLIO_PROVIDER_URL=http://127.0.0.1:9/v1 CLIO_MODEL=demo-model \
        env -u DAEMONS_LOCK bash "$demo" --daemon-lock "$root/daemons.lock" 2>"$root/err"
) || rc=$?
assert_eq "recall retry status" 0 "$rc"
last_line=$(printf '%s\n' "$demo_out" | tail -n 1)
assert_eq "recall retry result" "PASS clio-memory" "$last_line"
gap_line=$(printf '%s\n' "$demo_out" | grep '"attempts":' | tail -n 1)
case "$gap_line" in
    '{"step":"session gap","seconds":'*',"budget_s":5,"attempts":2}') ;;
    *) fail "recall retry did not report two attempts inside budget 5: ${gap_line:-$demo_out}" ;;
esac
# One nanosecond past the last receipt, as a string: all nine digits kept.
if ! grep -qF 'until as the string "2026-12-18T22:56:39.629582051Z", copied character for character' "$root/prompts"; then
    fail "recall prompt did not pass the RFC 3339 until: $(cat "$root/prompts" 2>/dev/null)"
fi
if [[ $demo_out == *'"step":"session transcripts"'* ]]; then
    fail "printed a transcript path inside the removed scratch directory"
fi
rm -rf "$root"

say "Ctrl-C during the gap stops, and a later SIGTERM does not"
root=$(mktemp -d)
install_fake "$root" '#!/bin/bash
readlink /proc/self/fd/0 >"$CLIO_STDIN"
prompt=${!#}
if [[ $prompt == *context_recall* ]]; then
    touch "$CLIO_RECALL_STARTED"
    sleep 300
    exit 0
fi
id=remember-1
src=$CLIO_FIXTURE/remember.jsonl
mkdir -p "$CLIO_CODER_HOME/state/sessions/main/$id"
command cp -f "$src" "$CLIO_CODER_HOME/state/sessions/main/$id/current.jsonl"
printf "%s\n" "{\"type\":\"session\",\"id\":\"$id\"}"
'
events=()
write_pair "$root/fixture/remember.jsonl" "$root/fixture/blank" \
    "clio-memory-1|100|alpha: the build host is dragon|7|1" \
    "clio-memory-2|200|beta: the gate holds mini|7|2" \
    "clio-memory-3|300|gamma: reports go to orch/out|7|3"
write_recall "$root/fixture/recall.jsonl" yes "${events[@]}"
python3 - "$demo" "$root" << 'PY' >"$root/signal-out" 2>"$root/signal-err"
import os
import pty
import select
import signal
import sys
import time

demo, root = sys.argv[1:3]
env = os.environ.copy()
env.update({
    "HOME": os.path.join(root, "home"),
    "TMPDIR": os.path.join(root, "tmp"),
    "FAKE_LOG": os.path.join(root, "instance.log"),
    "FAKE_DOWN_SLEEP": "3",
    "CLIO_FIXTURE": os.path.join(root, "fixture"),
    "CLIO_STDIN": os.path.join(root, "stdin"),
    "CLIO_RECALL_STARTED": os.path.join(root, "recall-started"),
    "CLIO_PROVIDER_URL": "http://127.0.0.1:9/v1",
    "CLIO_MODEL": "demo-model",
    "DAEMONS_LOCK": "",
})
pid, master = pty.fork()
if pid == 0:
    os.execvpe("bash", ["bash", demo, "--daemon-lock", ""], env)
    os._exit(127)

buf = b""
out_path = os.path.join(root, "pty-out")
started = os.path.join(root, "recall-started")

def dump():
    open(out_path, "w", encoding="utf-8").write(buf.decode("utf-8", "replace"))

deadline = time.monotonic() + 20
saw_recall = False
while time.monotonic() < deadline:
    if os.path.exists(started):
        saw_recall = True
        break
    ready, _, _ = select.select([master], [], [], 0.2)
    if not ready:
        continue
    try:
        chunk = os.read(master, 4096)
    except OSError:
        break
    if not chunk:
        break
    buf += chunk
if not saw_recall:
    dump()
    os.kill(pid, signal.SIGKILL)
    os.waitpid(pid, 0)
    sys.stderr.write(buf.decode("utf-8", "replace"))
    sys.exit("never reached the recall wait")

os.write(master, b"\x03")
log_path = os.path.join(root, "instance.log")
down_started = False
deadline = time.monotonic() + 15
while time.monotonic() < deadline:
    try:
        text = open(log_path, encoding="utf-8").read()
    except OSError:
        text = ""
    if "\ndown " in "\n" + text or text.startswith("down "):
        down_started = True
        break
    ready, _, _ = select.select([master], [], [], 0.2)
    if ready:
        try:
            chunk = os.read(master, 4096)
        except OSError:
            chunk = b""
        if chunk:
            buf += chunk
if not down_started:
    dump()
    os.kill(pid, signal.SIGKILL)
    os.waitpid(pid, 0)
    sys.stderr.write(buf.decode("utf-8", "replace"))
    sys.exit("Ctrl-C did not reach the stop")

os.kill(pid, signal.SIGTERM)
deadline = time.monotonic() + 15
status = None
while time.monotonic() < deadline:
    wpid, status = os.waitpid(pid, os.WNOHANG)
    ready, _, _ = select.select([master], [], [], 0.2)
    if ready:
        try:
            chunk = os.read(master, 4096)
        except OSError:
            chunk = b""
        if chunk:
            buf += chunk
    if wpid != 0:
        break
else:
    dump()
    os.kill(pid, signal.SIGKILL)
    os.waitpid(pid, 0)
    sys.stderr.write(buf.decode("utf-8", "replace"))
    sys.exit("script did not exit after SIGTERM during the stop")

dump()
if os.WIFEXITED(status) and os.WEXITSTATUS(status) == 130:
    sys.exit(0)
if os.WIFSIGNALED(status):
    sys.exit(f"script died from signal {os.WTERMSIG(status)}")
sys.exit(f"script exit status {os.WEXITSTATUS(status)}")
PY
signal_rc=$?
if [ "$signal_rc" -ne 0 ]; then
    fail "pty signal driver: $(cat "$root/signal-err" 2>/dev/null) output: $(cat "$root/pty-out" 2>/dev/null)"
else
    if ! grep -q 'FAIL SIGINT' "$root/pty-out"; then
        fail "Ctrl-C output: $(cat "$root/pty-out" 2>/dev/null)"
    fi
    if ! grep -q '^down ' "$root/instance.log" || ! grep -q '^down-end ' "$root/instance.log"; then
        fail "SIGTERM during stop interrupted down: $(cat "$root/instance.log" 2>/dev/null)"
    fi
    stdin_target=$(cat "$root/stdin" 2>/dev/null || true)
    if [ "$stdin_target" != /dev/null ]; then
        fail "session stdin is [$stdin_target]"
    fi
fi
rm -rf "$root"

# Signal cases. Each fake step named in FAKE_PAUSE drops a mark, waits, and drops
# mark.end, so a signal can be aimed at that step and the step checked for completion.
install_pausing_fakes() {
    local root=$1 install=$1/home/chronolog-install/chronolog
    install_fake "$root" '#!/bin/bash
prompt=${!#}
if [[ $prompt == *context_recall* ]]; then
    id=recall-2
    src=$CLIO_FIXTURE/${CLIO_RECALL_FIXTURE:-recall}.jsonl
    point=session2
else
    id=remember-1
    src=$CLIO_FIXTURE/remember.jsonl
    point=session1
fi
mkdir -p "$CLIO_CODER_HOME/state/sessions/main/$id"
command cp -f "$src" "$CLIO_CODER_HOME/state/sessions/main/$id/current.jsonl"
printf "%s\n" "{\"type\":\"session\",\"id\":\"$id\"}"
trap "echo written-while-dying >>\"$CLIO_CODER_HOME/state/sessions/main/$id/current.jsonl\"; exit 143" TERM
pause "$point"
if [[ $point == session2 ]]; then
    /bin/sleep "${CLIO_RECALL_SLEEP:-0}"
    exit "${CLIO_RECALL_STATUS:-0}"
fi
'
    cat >"$root/home/.local/bin/pause" << 'EOS'
#!/bin/bash
case " ${FAKE_PAUSE:-} " in *" $1 "*) ;; *) exit 0 ;; esac
[ -e "$FAKE_MARKS/$1" ] && exit 0
touch "$FAKE_MARKS/$1"
/bin/sleep 1.5
touch "$FAKE_MARKS/$1.end"
EOS
    cat >"$root/home/.local/bin/pgrep" << 'EOS'
#!/bin/bash
if grep -q '^down ' "$FAKE_LOG" 2>/dev/null; then
    pause pgrep-stop
    exit "${FAKE_PGREP_STATUS:-0}"
fi
exit 0
EOS
    cat >"$root/home/.local/bin/rm" << 'EOS'
#!/bin/bash
[[ ${!#} == */clio-memory.* ]] && pause rm
exec /bin/rm "$@"
EOS
    cat >"$root/home/.local/bin/sleep" << 'EOS'
#!/bin/bash
[ "$1" = 0.250 ] && pause gap
exec /bin/sleep "$@"
EOS
    cat >"$root/home/.local/bin/cp" << 'EOS'
#!/bin/bash
[ "$1" = -a ] && pause copy
[[ $2 == */state/sessions ]] && echo copy-transcripts >>"$FAKE_LOG"
exec /bin/cp "$@"
EOS
    mkdir -p "$install/venv/bin"
    cat >"$install/venv/bin/python" << 'EOS'
#!/bin/bash
if [ "${1:-}" = - ]; then
    case ${2:-} in until | recall-state) pause "$2" ;; esac
fi
exec /usr/bin/python3 "$@"
EOS
    sed -i 's/^    up)$/    up)\n        pause up/; s/^    status)$/    status)\n        if grep -q "^down " "$log"; then pause status-poll; else pause status-before; fi/; s/^    down)$/    down)\n        pause down\n        if [ -n "${FAKE_DOWN_FAIL:-}" ]; then echo "{\\"ok\\":false,\\"message\\":\\"down refused\\"}"; exit 1; fi/' \
        "$install/bin/chronolog-instance"
    chmod +x "$root"/home/.local/bin/* "$install/venv/bin/python"

    events=()
    write_pair "$root/fixture/remember.jsonl" "$root/fixture/blank" \
        "clio-memory-1|100|alpha: the build host is dragon|7|1" \
        "clio-memory-2|200|beta: the gate holds mini|7|2" \
        "clio-memory-3|300|gamma: reports go to orch/out|7|3"
    write_recall "$root/fixture/recall.jsonl" yes "${events[@]}"
    write_recall "$root/fixture/recall-incomplete.jsonl" no
    mkdir -p "$root/marks"
}

demo_env() {
    local root=$1
    shift
    env HOME="$root/home" TMPDIR="$root/tmp" FAKE_LOG="$root/instance.log" FAKE_MARKS="$root/marks" \
        CLIO_FIXTURE="$root/fixture" CLIO_PROVIDER_URL=http://127.0.0.1:9/v1 CLIO_MODEL=demo-model \
        DAEMONS_LOCK= "$@"
}

driver=$(mktemp)
cat >"$driver" << 'PY'
import os, pty, select, signal, sys, time

demo, root = sys.argv[1:3]
triggers = [arg.split(":", 1) for arg in sys.argv[3:]]
pid, master = pty.fork()
if pid == 0:
    keep = os.environ.get("KEEP_DIR")
    os.execvp("bash", ["bash", demo] + (["--keep-sessions", keep] if keep else []))
buf = b""

def pump():
    global buf, master
    if master is None:
        time.sleep(0.05)
        return
    if select.select([master], [], [], 0.05)[0]:
        try:
            buf += os.read(master, 4096)
        except OSError:
            time.sleep(0.05)

deadline = time.monotonic() + 40
status = None
while time.monotonic() < deadline:
    if triggers and os.path.exists(os.path.join(root, "marks", triggers[0][0])):
        time.sleep(0.2)
        action = triggers.pop(0)[1]
        if action == "int":
            os.write(master, b"\x03")
        elif action == "hangup":
            os.close(master)
            master = None
        else:
            os.killpg(pid, getattr(signal, "SIG" + action.upper()))
    done, code = os.waitpid(pid, os.WNOHANG)
    if done:
        status = code
        break
    pump()
for _ in range(10):
    pump()
open(os.path.join(root, "pty-out"), "wb").write(buf)
if status is None:
    os.killpg(pid, signal.SIGKILL)
    sys.exit("script did not exit")
if triggers:
    sys.exit(f"never reached {triggers[0][0]}")
if os.WIFSIGNALED(status):
    sys.exit(f"script died from signal {os.WTERMSIG(status)}")
print(os.WEXITSTATUS(status))
PY

# signal_case NAME EXPECTED_STATUS EXPECTED_LAST_LINE_PREFIX "ENV=..." POINT:ACTION...
signal_case() {
    local name=$1 want_status=$2 want_last=$3 extra=$4
    shift 4
    say "$name"
    local root got last point
    root=$(mktemp -d)
    install_pausing_fakes "$root"
    local points=""
    for point in "$@"; do points="$points ${point%%:*}"; done
    # shellcheck disable=SC2086
    got=$(demo_env "$root" FAKE_PAUSE="$points" KEEP_DIR="${keep:+$root/kept}" $extra python3 "$driver" "$demo" "$root" "$@" 2>"$root/driver-err")
    if [ $? -ne 0 ]; then
        fail "$name: $(cat "$root/driver-err") output: $(cat "$root/pty-out" 2>/dev/null)"
        rm -rf "$root"
        return
    fi
    assert_eq "$name status" "$want_status" "$got"
    last=$(tr -d '\r' <"$root/pty-out" | grep -v '^$' | tail -n 1)
    while [[ $last == '^C'* ]]; do last=${last#??}; done
    if [ -n "$want_last" ] && [[ $last != "$want_last"* ]]; then
        fail "$name last line: $last"
    fi
    for point in "$@"; do
        point=${point%%:*}
        case $point in
            up | down | status-* | pgrep-stop | rm)
                [ -e "$root/marks/$point.end" ] || fail "$name: stop step $point was cut short"
                ;;
        esac
    done
    if [ "$point" = copy ]; then
        [ ! -e "$root/instance.log" ] || fail "$name: something was deployed: $(cat "$root/instance.log")"
    else
        grep -q '^down ' "$root/instance.log" || fail "$name: down did not run: $(cat "$root/instance.log")"
    fi
    if [ -n "${keep:-}" ]; then
        grep -q written-while-dying "$root"/kept/run-*/state/sessions/main/recall-2/current.jsonl \
            || fail "$name: transcripts were copied before the session ended"
        [ "$(grep -n -m 1 '^copy-transcripts' "$root/instance.log" | cut -d: -f1)" -gt \
            "$(grep -n -m 1 '^down ' "$root/instance.log" | cut -d: -f1)" ] \
            || fail "$name: transcripts were not copied after the stop"
        tr -d '\r' <"$root/pty-out" | grep -qF "\"path\":\"$root/kept/run-" || fail "$name: path not printed"
    fi
    if [[ $extra == *FAKE_PGREP_STATUS* ]]; then
        tr -d '\r' <"$root/pty-out" | grep -q '"step":"work directory retained"' || fail "$name: work directory not reported"
        [ -n "$(find "$root/tmp" -mindepth 1 -maxdepth 1 -name 'clio-memory.*')" ] || fail "$name: work directory removed"
        [ -z "$(find "$root/tmp" -mindepth 1 -maxdepth 1 -name 'clio-memory-run.*')" ] || fail "$name: runtime directory left"
    else
        [ -z "$(find "$root/tmp" -mindepth 1 -print -quit)" ] || fail "$name: left $(ls -A "$root/tmp")"
        if grep -q 'work directory retained' "$root/pty-out"; then fail "$name: reported a retained work directory"; fi
    fi
    rm -rf "$root"
}

for step in status-before down status-poll pgrep-stop rm; do
    signal_case "Ctrl-C during stop step $step" 130 "FAIL SIGINT" "" "$step:int"
    signal_case "second Ctrl-C during stop step $step" 130 "FAIL SIGINT" "" session2:int "$step:int"
done
signal_case "second Ctrl-C during forced cleanup" 130 "FAIL SIGINT" FAKE_DOWN_FAIL=1 session2:int down:int pgrep-stop:int
signal_case "Ctrl-C when the stop fails keeps the work directory" 130 "FAIL SIGINT" FAKE_PGREP_STATUS=2 session2:int
signal_case "Ctrl-C during the install copy" 130 "FAIL SIGINT" "" copy:int
for step in up session1 until session2 recall-state; do
    signal_case "Ctrl-C during $step" 130 "FAIL SIGINT" "" "$step:int"
done
signal_case "Ctrl-C during the sleep between recalls" 130 "FAIL SIGINT" CLIO_RECALL_FIXTURE=recall-incomplete gap:int
keep=1 signal_case "Ctrl-C keeps the transcripts of the interrupted session" 130 "FAIL SIGINT" "" session2:int
signal_case "SIGTERM to the group in session 1" 143 "FAIL SIGTERM" "" session1:term
signal_case "SIGHUP to the group during down" 129 "FAIL SIGHUP" "" down:hup
signal_case "terminal hangup in session 2" 129 "" "" session2:hangup
signal_case "terminal hangup during down" 129 "" "" down:hangup
rm -f "$driver"

slow_case() {
    local name=$1
    shift
    say "$name"
    local root out rc=0
    root=$(mktemp -d)
    install_pausing_fakes "$root"
    out=$(demo_env "$root" "$@" bash "$demo" 2>"$root/err") || rc=$?
    assert_eq "$name status" 0 "$rc"
    assert_eq "$name result" "PASS clio-memory" "$(printf '%s\n' "$out" | tail -n 1)"
    [[ $out == *'"budget_s":5,"attempts":1}'* ]] || fail "$name gap line: $out"
    rm -rf "$root"
}

slow_case "a recall slower than the budget passes" CLIO_RECALL_SLEEP=7
slow_case "a complete recall in a timed-out session passes" CLIO_RECALL_STATUS=124

if [ "$failures" -ne 0 ]; then
    printf '%s offline checks failed\n' "$failures" >&2
    exit 1
fi
printf 'PASS clio-memory offline\n'
