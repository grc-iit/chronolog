#!/bin/bash
# Integration test for the task claim tools context_task_claim, _extend, _end
# and context_tasks: real MCP servers over stdio, as agents use them, against a
# private deployment of one visor, one grapher, one player and two keepers with
# the WAL on. The checks are in mcp_task_probe.py. They run on both transports,
# one after the other.
#
# Checks, per protocol, in the order 1, 3, 2, 6, 5, 4:
#   1. Two servers with two identities claim a task, both questions sent before
#      an answer is read. One gets start, the other held. The first ends the task
#      with the receipt of a record. Then the second gets done, and
#      context_search finds the record through the id in that answer. 5 rounds.
#      A round with the answer unknown is repeated, 5 at most.
#   2. A server is killed with SIGKILL after its start. A new one with the same
#      identity gets already_yours with the same number, extends the claim and
#      ends it. Another agent gets held meanwhile, and done after it.
#      Another server is killed while it ends its task. The keepers hold the sync
#      of its outcome record, so nobody can read it yet, and the task claim is
#      still held. The agent comes back, releases the claim and claims again. Only
#      then do the keepers go on. It gets done with the result, and no start.
#   3. An agent claims a task and "chronolog-claim run" does its work with that
#      number. The task is done for this agent and for another one, and
#      context_search finds the outcome record.
#   4. All services stop and start again with an empty catalog and an empty WAL
#      on the old archive, once the manifest shows the result and the outcome
#      record of a task of check 1. That task is done, from that record and with
#      that result, and a task that nobody did gets start.
#   5. With the visor stopped (SIGSTOP), and again with it killed,
#      context_task_claim and context_task_end answer unknown within the time
#      limit of the server, 10 s. With the visor back the same calls succeed.
#      Then libchronolog_wal_sync_hold.so, preloaded into the keepers, holds the
#      sync of an outcome record for longer than that limit. The tool answers
#      unknown, its finish goes on, and the next call says that the task has
#      ended. Every task has one outcome record in the end.
#   6. Two servers are told to stop, one with SIGTERM and one by the end of its
#      input, while the player is stopped and both look for an earlier outcome of
#      the task they claim. Each ends with 0 within 7 s and leaves no process.
#      Its claim is released or runs out. Until then the task is held for another
#      agent, which then gets the only start with one call. It releases the task,
#      and the next call gets start again, while another tool of the same server
#      answers at once. A try in which a server had answered before the signal does
#      not count and is repeated, 5 at most.
#
# Expected result: 12/12 (6 per protocol).
#
# What can fail a check on a slow host and not because of an error: an answer
# that takes 2 s longer than the limit of its tool (all checks; 10 s, and 45 s for
# context_task_claim with a visor), a server that needs 2 s more than its own 5 s
# to stop (6), a record that cannot be read 10 s after its receipt (1, 3, 4),
# reads that are not complete 30 s after a task claim has ended (2, 6) or 60 s
# after a start of the keepers (1, 4, 5), a list that takes 2 s beside a waiting
# claim (6), and records not in the archive after 78 s (4).
#
# WORK_DIR must be a Debug install made with --with-mcp: check 6 reads in the
# visor's log that the lookups have begun, which it writes with LOG_DEBUG, and
# other build types leave that out. It is only read. BUILD_DIR holds the
# preload. PYTHON (default /usr/bin/python3) drives the test. It needs pidfd
# support and no packages.
#
# The script takes /tmp/chronolog-daemons.lock itself; set DAEMONS_LOCK= if the
# caller holds it. Lock timeout exits 75. It refuses to start when neither it nor
# a process that it descends from holds that lock, whoever else does, and while
# any ChronoLog daemon runs. On every way out it stops its own daemons, servers
# and jobs, also those in a process group of their own, and no others. The run
# directory is deleted after a pass unless KEEP_RUN_DIR=1.
#
# Usage: WORK_DIR=~/chronolog-install/chronolog BUILD_DIR=~/chronolog-build/Debug \
#        [PROTOCOLS="ofi+tcp ofi+sockets"] [RUN_ROOT=<dir>] [KEEP_RUN_DIR=1] \
#        tests/integration/mcp_task_test.sh
set -euo pipefail

script_dir=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
work_dir=${WORK_DIR:-"$HOME/chronolog-install/chronolog"}
build_dir=${BUILD_DIR:-"$HOME/chronolog-build/Debug"}
daemons_lock=${DAEMONS_LOCK-/tmp/chronolog-daemons.lock}

# Keep the lock in the probe process through its cleanup. The probe's
# subprocesses close inherited descriptors, so daemons cannot retain it.
lock=()
if [[ -n "$daemons_lock" ]]; then
    if [[ "$daemons_lock" != /tmp/chronolog-daemons.lock ]]; then
        echo "DAEMONS_LOCK can only be empty: all daemon runs of a host share /tmp/chronolog-daemons.lock" >&2
        exit 64
    fi
    lock=(flock -w 7200 -E 75 -F "$daemons_lock")
fi
options=()
if [[ "${KEEP_RUN_DIR:-0}" == 1 ]]; then
    options+=(--keep)
fi
exec "${lock[@]}" env FI_TCP_IFACE="${FI_TCP_IFACE:-lo}" PYTHONDONTWRITEBYTECODE=1 \
    "${PYTHON:-/usr/bin/python3}" "$script_dir/mcp_task_probe.py" --install "$work_dir" \
    --hold-lib "$build_dir/tests/integration/keeper-wal/libchronolog_wal_sync_hold.so" \
    --run-root "${RUN_ROOT:-${TMPDIR:-/tmp}}" --protocols "${PROTOCOLS:-ofi+tcp ofi+sockets}" "${options[@]}"
