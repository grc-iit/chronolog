#!/bin/bash
# Integration test for records with event fields and context_search: the real
# MCP server over stdio, as an agent uses it, against a private deployment of
# one visor, one grapher, one player and two keepers with the WAL on. The
# checks are in mcp_search_probe.py. They run on both transports, one after the
# other, about 75 s each.
#
# Two servers with two identities run side by side: A records, B searches. A
# program without MCP writes events with fields to the same stories. Every
# answer is compared field by field with what was sent: none missing, none
# twice, none that does not match, and some records must not match.
#
# Checks, per protocol:
#   1. B finds the records by kind, attribute, link and trace id while they are
#      in the archive, in sealed chunks and in an open chunk. That they are there is
#      proved before and after the searches, from the manifest and the line the
#      player logs for each replay, with the grapher stopped meanwhile. Only
#      those in the open chunk are not final.
#   2. A replaced record is marked and last. The replacement is in a story that
#      was not searched.
#   3. Once the player's line for a replay shows every chunk sealed, the same
#      searches are complete and all is final, and so is a search that finds
#      nothing.
#   4. With keeper 1 stopped (SIGSTOP, state T in /proc before and after) no
#      answer is complete, one that finds nothing included, and the story is
#      named with a reason. The records in the archive are still found. After
#      SIGCONT the answers are complete again.
#   5. Fields at every limit together (a block of 65536 bytes, 64 attributes, 16
#      links, a kind of 64 and an actor of 256 bytes) are stored, found and read
#      back. One more of each is refused, with no operation in the state file
#      and no event.
#   6. Records and a state file of the 3.10.0 server: the new server recognises
#      the operation on a retry, context_recall reads the record, and
#      context_search does not find it.
#   7. Pages of 20 KiB over 300 matches give each one once, and only the last
#      one is complete. Three writers with a coarse clock make events of the same
#      time. A byte limit inside such a group leaves all of it to the next page.
#   8. After a stop and start of all services a new server finds the same, and
#      by trace id once every record is in the archive.
#   9. A search with no since and no until answers "complete through <time>"
#      within the tool's 10 s.
#
# Interpreter: the servers run with the one that bin/chronolog-mcp names, the
# Python of the Spack view the client module was built for. The program without
# MCP uses the same interpreter. The 3.10.0 server uses a separate venv built
# with that interpreter. PYTHON (default /usr/bin/python3) drives the test.
# It needs pidfd support and no packages.
#
# WORK_DIR must be a Debug install made with --with-mcp: the player logs where
# its events came from with LOG_DEBUG, which other build types leave out. The
# install is only read. CHRONOLOG_HOME of every server is in the run directory.
#
# The 3.10.0 server is commit 187e1bc4, taken from this repository's history
# with git archive. It runs with the new client module, because all parts of a
# deployment have to be of one version. uv installs the old server's locked
# dependencies in the run directory. OLD_MCP_SRC=<dir with chronomcp/>
# overrides the source. When the commit is unavailable, that directory must
# be beside the 3.10.0 pyproject.toml and uv.lock.
#
# The script takes /tmp/chronolog-daemons.lock itself; set DAEMONS_LOCK= if the
# caller holds it. Lock timeout exits 75. It refuses to start while any
# ChronoLog daemon runs, and on every way out stops its own by pid, and every
# server and program it started. Checks 5 to 7 run beside the others; an error in
# one is reported under its number and stops no other check. The run directory is
# deleted after a pass unless KEEP_RUN_DIR=1.
#
# Usage: WORK_DIR=~/chronolog-install/chronolog [PROTOCOLS="ofi+tcp ofi+sockets"] \
#        [RUN_ROOT=<dir>] [KEEP_RUN_DIR=1] tests/integration/mcp_search_test.sh
set -euo pipefail

script_dir=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
work_dir=${WORK_DIR:-"$HOME/chronolog-install/chronolog"}
daemons_lock=${DAEMONS_LOCK-/tmp/chronolog-daemons.lock}

# Keep the lock in the probe process through its cleanup. The probe's
# subprocesses close inherited descriptors, so daemons cannot retain it.
lock=()
if [[ -n "$daemons_lock" ]]; then
    lock=(flock -w 7200 -E 75 -F "$daemons_lock")
fi
options=()
if [[ -n "${OLD_MCP_SRC:-}" ]]; then
    options+=(--old-source "$OLD_MCP_SRC")
fi
if [[ "${KEEP_RUN_DIR:-0}" == 1 ]]; then
    options+=(--keep)
fi
exec "${lock[@]}" env FI_TCP_IFACE="${FI_TCP_IFACE:-lo}" PYTHONDONTWRITEBYTECODE=1 \
    "${PYTHON:-/usr/bin/python3}" "$script_dir/mcp_search_probe.py" run --install "$work_dir" \
    --run-root "${RUN_ROOT:-${TMPDIR:-/tmp}}" --protocols "${PROTOCOLS:-ofi+tcp ofi+sockets}" "${options[@]}"
