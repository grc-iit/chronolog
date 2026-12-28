#!/bin/bash
# Ten MCP checks against a private two-keeper deployment. The installed tree
# and its Debug build supply the binaries and WAL sync preload, respectively.
#
# Usage: WORK_DIR=~/chronolog-install/chronolog BUILD_DIR=~/chronolog-build/Debug \
#        tests/integration/mcp_tools_test.sh
# Set RUN_ROOT to keep the per-run directories somewhere other than TMPDIR.
# Set DAEMONS_LOCK= if the caller already holds the daemon lock. Lock timeout exits 75.
set -euo pipefail

script_dir=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
work_dir=${WORK_DIR:-"$HOME/chronolog-install/chronolog"}
build_dir=${BUILD_DIR:-"$HOME/chronolog-build/Debug"}
daemons_lock=${DAEMONS_LOCK-/tmp/chronolog-daemons.lock}

# Keep the lock in the probe process through its cleanup. The probe's
# subprocesses close inherited descriptors, so daemons cannot retain it.
lock=()
if [[ -n "$daemons_lock" ]]; then
    lock=(flock -w 7200 -E 75 -F "$daemons_lock")
fi
exec "${lock[@]}" env FI_TCP_IFACE=lo "${PYTHON:-/usr/bin/python3}" \
    "$script_dir/mcp_probe.py" --install "$work_dir" \
    --hold-lib "$build_dir/tests/integration/keeper-wal/libchronolog_wal_sync_hold.so" \
    --run-root "${RUN_ROOT:-${TMPDIR:-/tmp}}"
