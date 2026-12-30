#!/usr/bin/env bash
# The default install writes bin/chronolog-mcp and does not build a venv or
# contact a package index. --with-mcp (and CHRONOLOG_MCP=1) installs mcp
# from the lock file and reinstalls chronolog-mcp so a source edit reaches
# the venv. An empty uv cache then fails with a network message. Without the
# completion marker the launcher exits non-zero with one line naming --with-mcp.
set -uo pipefail

repo_root=${1:?repository root required}
installer="$repo_root/tools/deploy/install_chrono_mcp.sh"
source_dir="$repo_root/plugins/chrono-mcp"
python=${CHRONOLOG_MCP_TEST_PYTHON:-/usr/bin/python3.12}
lock="$source_dir/uv.lock"
fixture=$(mktemp -d "${TMPDIR:-/tmp}/chronolog-mcp-install.XXXXXX") || exit 1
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

if [[ ! -x "$installer" ]]; then
    fail "missing installer $installer"
    echo "deploy_chrono_mcp_install_test: ${passes} passed, ${failures} failed"
    exit 1
fi

if [[ ! -x "$python" ]]; then
    fail "test python is not executable: $python"
    echo "deploy_chrono_mcp_install_test: ${passes} passed, ${failures} failed"
    exit 1
fi

if ! expected_mcp_version=$(awk -F '"' '
    /^\[\[package\]\]$/ { mcp = 0 }
    /^name = "mcp"$/ { mcp = 1 }
    mcp && /^version = "/ { print $2; exit }
' "$lock") || [[ -z "$expected_mcp_version" ]]; then
    fail "could not read the locked mcp version from $lock"
    echo "deploy_chrono_mcp_install_test: ${passes} passed, ${failures} failed"
    exit 1
fi
lock_before=$(sha256sum "$lock")
python_real=$(realpath "$python")
unset CHRONOLOG_MCP

run_install() {
    local prefix=$1
    shift
    bash "$installer" --prefix "$prefix" --source "$source_dir" --python "$python" "$@"
}

# --- default: launcher only, no venv, no network ---------------------------------
default_prefix="$fixture/default/chronolog"
mkdir -p "$default_prefix/lib" "$default_prefix/conf"
default_log="$fixture/default.log"
# Closed port. A default install that calls uv or pip fails here.
if PIP_INDEX_URL=http://127.0.0.1:9 \
    UV_INDEX_URL=http://127.0.0.1:9 \
    UV_DEFAULT_INDEX=http://127.0.0.1:9 \
    run_install "$default_prefix" >"$default_log" 2>&1; then
    pass "default install exited 0 with an unreachable package index"
else
    fail "default install failed with an unreachable package index"
    cat "$default_log" >&2
fi
if [[ -d "$default_prefix/venv" ]]; then
    fail "default install created a venv"
else
    pass "default install left no venv"
fi
default_launcher="$default_prefix/bin/chronolog-mcp"
if [[ -x "$default_launcher" ]]; then
    pass "default install wrote bin/chronolog-mcp"
else
    fail "default install did not write bin/chronolog-mcp"
fi
default_msg="$fixture/default-launcher.txt"
default_code=0
env -u CHRONOLOG_CLIENT_CONF "$default_launcher" --help >"$default_msg" 2>&1 || default_code=$?
if [[ "$default_code" -ne 0 ]]; then
    pass "launcher without a venv exits non-zero"
else
    fail "launcher without a venv exited 0"
fi
default_lines=$(grep -c . "$default_msg" || true)
if [[ "$default_lines" -eq 1 ]] && grep -q -- "--with-mcp" "$default_msg"; then
    pass "launcher without a venv prints one line naming --with-mcp"
else
    fail "launcher without a venv printed ${default_lines} lines"
    cat "$default_msg" >&2
fi

# --- --with-mcp offline ----------------------------------------------------------
offline_prefix="$fixture/offline/chronolog"
mkdir -p "$offline_prefix/lib" "$offline_prefix/conf"
offline_log="$fixture/offline.log"
if UV_OFFLINE=1 UV_CACHE_DIR="$fixture/empty-uv-cache" \
    run_install "$offline_prefix" --with-mcp >"$offline_log" 2>&1
then
    fail "offline --with-mcp install exited 0"
else
    pass "offline --with-mcp install exited non-zero"
fi
if [[ -e "$offline_prefix/bin/chronolog-mcp" ]]; then
    fail "offline --with-mcp install wrote bin/chronolog-mcp"
else
    pass "offline --with-mcp install did not write bin/chronolog-mcp"
fi
if grep -Fq "downloading the locked packages (mcp ${expected_mcp_version} from plugins/chrono-mcp/uv.lock) needs network access to PyPI" "$offline_log" \
    && grep -q "does not skip this" "$offline_log"
then
    pass "offline --with-mcp install explains the network failure"
else
    fail "offline --with-mcp install message missing"
    cat "$offline_log" >&2
fi

# --- online ----------------------------------------------------------------------
online_prefix="$fixture/online/chronolog"
mkdir -p "$online_prefix/lib" "$online_prefix/conf"
cat > "$online_prefix/lib/py_chronolog_client.py" << 'EOF'
"""Stand-in for the pybind module installed into chronolog/lib."""
INSTALLED = "stub"
EOF
printf '{}\n' > "$online_prefix/conf/default-chrono-client-conf.json"
online_log="$fixture/online.log"
if run_install "$online_prefix" --with-mcp >"$online_log" 2>&1; then
    pass "--with-mcp install exited 0"
else
    fail "--with-mcp install failed"
    cat "$online_log" >&2
fi

launcher="$online_prefix/bin/chronolog-mcp"
if [[ -x "$launcher" ]]; then
    pass "launcher is executable"
else
    fail "launcher missing or not executable: $launcher"
fi

help_out="$fixture/help.txt"
if env -u CHRONOLOG_CLIENT_CONF "$launcher" --help >"$help_out" 2>&1; then
    pass "chronolog-mcp --help exited 0"
else
    fail "chronolog-mcp --help failed"
    cat "$help_out" >&2
fi
if [[ ! -f "$launcher" ]]; then
    fail "launcher missing for the network-command check"
elif grep -Eq '(^|[^[:alnum:]_])(uv|pip|curl|wget)([^[:alnum:]_]|$)|https?://' "$launcher"; then
    fail "launcher contains a network or package-manager command"
    grep -nE 'uv|pip|curl|wget|https?://' "$launcher" >&2 || true
else
    pass "launcher has no network or package-manager command"
fi

capture_env() {
    # $1 is the launcher. A preset conf is passed in the environment.
    bash -c '
exec() {
    printf "PYTHONPATH=%s\n" "$PYTHONPATH"
    printf "LD_LIBRARY_PATH=%s\n" "$LD_LIBRARY_PATH"
    printf "CHRONOLOG_CLIENT_CONF=%s\n" "${CHRONOLOG_CLIENT_CONF:-}"
    printf "CMD:"
    printf " %q" "$@"
    printf "\n"
    exit 0
}
launcher=$1
set --
source "$launcher"
' bash "$1"
}

env_out="$fixture/env.txt"
if [[ -x "$launcher" ]]; then
    (
        unset CHRONOLOG_CLIENT_CONF
        capture_env "$launcher" >"$env_out"
    )
fi

pythonpath=$(sed -n 's/^PYTHONPATH=//p' "$env_out" | head -n 1)
libpath=$(sed -n 's/^LD_LIBRARY_PATH=//p' "$env_out" | head -n 1)
client_conf=$(sed -n 's/^CHRONOLOG_CLIENT_CONF=//p' "$env_out" | head -n 1)
cmd=$(sed -n 's/^CMD: //p' "$env_out" | head -n 1)

case "$pythonpath" in
    "$online_prefix/lib:"*) pass "PYTHONPATH starts with the install lib" ;;
    *) fail "PYTHONPATH does not start with the install lib: $pythonpath" ;;
esac
case "$libpath" in
    "$online_prefix/lib"*) pass "LD_LIBRARY_PATH starts with the install lib" ;;
    *) fail "LD_LIBRARY_PATH does not start with the install lib: $libpath" ;;
esac
if [[ "$client_conf" == "$online_prefix/conf/default-chrono-client-conf.json" ]]; then
    pass "launcher defaults CHRONOLOG_CLIENT_CONF to the install conf"
else
    fail "launcher client conf is '$client_conf'"
fi
if [[ "$cmd" == "$python_real -m chronomcp.server" ]]; then
    pass "launcher execs the requested Python on chronomcp.server"
else
    fail "launcher command is '$cmd', expected '$python_real -m chronomcp.server'"
fi

preset="$fixture/preset.txt"
if [[ -x "$launcher" ]]; then
    CHRONOLOG_CLIENT_CONF="/tmp/preset-client.json" capture_env "$launcher" >"$preset"
fi
preset_conf=$(sed -n 's/^CHRONOLOG_CLIENT_CONF=//p' "$preset" | head -n 1)
if [[ "$preset_conf" == "/tmp/preset-client.json" ]]; then
    pass "launcher keeps a preset CHRONOLOG_CLIENT_CONF"
else
    fail "preset client conf was replaced with '$preset_conf'"
fi

import_out="$fixture/import.txt"
if [[ -n "$pythonpath" ]]; then
    if PYTHONPATH="$pythonpath" LD_LIBRARY_PATH="$libpath" \
        CHRONOLOG_CLIENT_CONF="$client_conf" "$python_real" -c '
import chronomcp.server
import py_chronolog_client
import mcp
import importlib.metadata as metadata
from chronomcp.server import parse_args
print(chronomcp.server.__file__)
print(py_chronolog_client.__file__)
print(py_chronolog_client.INSTALLED)
print(metadata.version("mcp"))
print(parse_args([]).client_conf)
' >"$import_out" 2>&1; then
        pass "import of chronomcp.server, py_chronolog_client, and mcp succeeded"
    else
        fail "import under the launcher environment failed"
        cat "$import_out" >&2
    fi
    server_file=$(sed -n '1p' "$import_out")
    client_file=$(sed -n '2p' "$import_out")
    installed=$(sed -n '3p' "$import_out")
    mcp_version=$(sed -n '4p' "$import_out")
    case "$server_file" in
        "$online_prefix/venv/"*) pass "chronomcp.server loads from the install venv" ;;
        *) fail "chronomcp.server loaded from '$server_file'" ;;
    esac
    case "$client_file" in
        "$online_prefix/lib/"*) pass "py_chronolog_client loads from the install lib" ;;
        *) fail "py_chronolog_client loaded from '$client_file'" ;;
    esac
    if [[ "$installed" == "stub" ]]; then
        pass "py_chronolog_client is the install-tree module"
    else
        fail "py_chronolog_client.INSTALLED is '$installed'"
    fi
    if [[ "$mcp_version" == "$expected_mcp_version" ]]; then
        pass "venv mcp is ${expected_mcp_version}"
    else
        fail "venv mcp is '$mcp_version', expected ${expected_mcp_version}"
    fi
    parsed_conf=$(sed -n '5p' "$import_out")
    if [[ "$parsed_conf" == "$online_prefix/conf/default-chrono-client-conf.json" ]]; then
        pass "parse_args defaults --client-conf to the install conf"
    else
        fail "parsed --client-conf is '$parsed_conf'"
    fi
fi

if [[ -d "$source_dir/.venv" ]]; then
    fail "install created $source_dir/.venv"
else
    pass "install did not create a venv in the source tree"
fi
lock_after=$(sha256sum "$lock")
if [[ "$lock_before" == "$lock_after" ]]; then
    pass "uv.lock was not modified"
else
    fail "uv.lock changed"
fi

env_prefix="$fixture/env/chronolog"
mkdir -p "$env_prefix/lib" "$env_prefix/conf"
printf '{}\n' > "$env_prefix/conf/default-chrono-client-conf.json"
cat > "$env_prefix/lib/py_chronolog_client.py" << 'EOF'
INSTALLED = "stub"
EOF
env_log="$fixture/env.log"
if CHRONOLOG_MCP=1 run_install "$env_prefix" >"$env_log" 2>&1; then
    pass "CHRONOLOG_MCP=1 install exited 0"
else
    fail "CHRONOLOG_MCP=1 install failed"
    cat "$env_log" >&2
fi
if [[ -x "$env_prefix/venv/bin/python" ]]; then
    pass "CHRONOLOG_MCP=1 created a venv"
else
    fail "CHRONOLOG_MCP=1 did not create a venv"
fi

deploy="$repo_root/tools/deploy/local_single_user_deploy.sh"
deploy_help="$fixture/deploy-help.txt"
bash "$deploy" --help >"$deploy_help" 2>&1 || true
if grep -q -- "--with-mcp" "$deploy_help" && grep -q "CHRONOLOG_MCP=1" "$deploy_help"; then
    pass "local_single_user_deploy.sh --help documents --with-mcp and CHRONOLOG_MCP=1"
else
    fail "local_single_user_deploy.sh --help does not document the MCP install"
    cat "$deploy_help" >&2
fi

if [[ -f "$online_prefix/venv/.chronolog-mcp-complete" ]]; then
    pass "opt-in install writes the completion marker last"
    marker_msg="$fixture/marker-missing.txt"
    marker_code=0
    mv "$online_prefix/venv/.chronolog-mcp-complete" "$fixture/marker-saved"
    env -u CHRONOLOG_CLIENT_CONF "$launcher" --help >"$marker_msg" 2>&1 || marker_code=$?
    mv "$fixture/marker-saved" "$online_prefix/venv/.chronolog-mcp-complete"
    marker_lines=$(grep -c . "$marker_msg" || true)
    if [[ "$marker_code" -ne 0 && "$marker_lines" -eq 1 ]] && grep -q -- "--with-mcp" "$marker_msg"; then
        pass "launcher without the completion marker prints one reinstall line"
    else
        fail "launcher without the completion marker printed ${marker_lines} lines, exit ${marker_code}"
        cat "$marker_msg" >&2
    fi
else
    fail "opt-in install left no completion marker"
fi

# Same uv cache for both installs. The project version does not change, so a
# sync that trusts the wheel cache would keep the first server.py.
refresh_cache="$fixture/refresh-uv-cache"
refresh_src="$fixture/refresh-src"
mkdir -p "$refresh_src"
cp -a "$source_dir/." "$refresh_src/"
rm -rf "$refresh_src/.venv"
refresh_prefix="$fixture/refresh/chronolog"
mkdir -p "$refresh_prefix/lib" "$refresh_prefix/conf"
refresh_log="$fixture/refresh-first.log"
if UV_CACHE_DIR="$refresh_cache" \
    bash "$installer" --prefix "$refresh_prefix" --source "$refresh_src" --python "$python" --with-mcp \
    >"$refresh_log" 2>&1
then
    pass "first opt-in install of a source copy exited 0"
else
    fail "first opt-in install of a source copy failed"
    cat "$refresh_log" >&2
fi
refresh_marker="CHRONOLOG_MCP_SOURCE_MARKER_refresh"
printf '\n# %s\n' "$refresh_marker" >> "$refresh_src/src/chronomcp/server.py"
refresh_python="$refresh_prefix/venv/bin/python"
if UV_CACHE_DIR="$refresh_cache" uv pip install --python "$refresh_python" 'mcp==1.26.0' \
    >"$fixture/seed-old-mcp.log" 2>&1 && \
    [[ $("$refresh_python" -c 'from importlib.metadata import version; print(version("mcp"))') == 1.26.0 ]]
then
    pass "venv has mcp 1.26.0 before reinstall"
else
    fail "could not put mcp 1.26.0 in the venv before reinstall"
    cat "$fixture/seed-old-mcp.log" >&2
fi
refresh_log2="$fixture/refresh-second.log"
if UV_CACHE_DIR="$refresh_cache" \
    bash "$installer" --prefix "$refresh_prefix" --source "$refresh_src" --python "$python" --with-mcp \
    >"$refresh_log2" 2>&1
then
    pass "opt-in reinstall of an edited server.py exited 0"
else
    fail "opt-in reinstall of an edited server.py failed"
    cat "$refresh_log2" >&2
fi
installed_server=$(find "$refresh_prefix/venv" -path '*/site-packages/chronomcp/server.py' -print -quit)
if [[ -n "$installed_server" ]] && grep -q "$refresh_marker" "$installed_server"; then
    pass "opt-in reinstall put the edited server.py in the venv"
else
    fail "opt-in reinstall left a stale chronomcp/server.py"
    echo "installed: ${installed_server:-missing}" >&2
fi
if [[ $("$refresh_python" -c 'from importlib.metadata import version; print(version("mcp"))') == "$expected_mcp_version" ]]; then
    pass "reinstall replaced mcp 1.26.0 with ${expected_mcp_version}"
else
    fail "reinstall did not update mcp to ${expected_mcp_version}"
fi

echo "deploy_chrono_mcp_install_test: ${passes} passed, ${failures} failed"
if [[ "$failures" -ne 0 ]]; then
    exit 1
fi
