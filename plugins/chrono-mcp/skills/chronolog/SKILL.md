---
name: chronolog
description: Install, deploy, and use ChronoLog 3.x and the chronolog-mcp server for durable agent memory with explicit completeness and recovery. Use when asked to start, stop, or inspect a local ChronoLog 3.x stack; register chronolog-mcp with Claude Code, Codex, or Antigravity; or store, recall, follow, and reconcile agent memories.
---

# ChronoLog 3.x MCP

ChronoLog 3.x is a distributed log store ordered by writer timestamp (`eventTime`, tie-broken by `clientId` and `eventIndex`). Chronicles hold stories, stories hold events, and `chronolog-mcp` stores each memory as a JSON envelope in a story's log record.

Reads report whether an answer is complete (`answer_complete` and `holding_back`) using the keepers' sealed frontier (`complete_through`), so an agent can tell "nothing happened" apart from "events are still unsealed or a keeper did not answer".

## Install and deploy

Install the MCP dependencies explicitly when building or installing from the ChronoLog tree. A plain `-i` writes `bin/chronolog-mcp` without the Python venv, and running it prints a reinstall message. The opt-in install needs network access once for `uv sync` (`mcp` 1.26.0):

```bash
. ~/pkg_src/spack-v1.2.2-env.sh
tools/deploy/local_single_user_deploy.sh -b
tools/deploy/local_single_user_deploy.sh -i --with-mcp
```

`CHRONOLOG_MCP=1` enables the same opt-in install.

To start a local 3.x stack manually from the install tree (default `~/chronolog-install/chronolog`):

```bash
cd ~/chronolog-install/chronolog
tools/deploy/deploy_local.sh -d --wal --live-tail
```

- `--wal` turns on the keeper write-ahead log. Without `--wal`, the default `durability="durable"` in `context_remember` is refused (`CL_ERR_DURABILITY_UNAVAILABLE`).
- `--live-tail` turns on `live_tail_read` in the generated keeper configs so `until="now"` and `context_latest` can read open chunks immediately. `--live-tail` requires a ChronoLog build with PR B's live-tail support.
- Stop a manual deployment with `tools/deploy/deploy_local.sh -s`.

## Register the MCP server

The launcher at `${CHRONOLOG_WORK_DIR:-$HOME/chronolog-install/chronolog}/bin/chronolog-mcp` sets `PYTHONPATH`, `LD_LIBRARY_PATH`, `CHRONOLOG_CLIENT_CONF` (default `<prefix>/conf/default-chrono-client-conf.json`), and `CHRONOLOG_WORK_DIR` (default `<prefix>`), with no network access at startup.

Set a stable `CHRONOLOG_MCP_IDENTITY` (or `--identity`) for each independently writing agent. Writable opens and checkpoint resume require an identity; without one, read-only tools still work. Recovery state is stored locally at `$CHRONOLOG_HOME/mcp/<sha256(identity)>/state.json` (default `${XDG_STATE_HOME:-~/.local/state}/chronolog`). A second process using the same identity on the same host gets read-only state and a verdict naming the lock holder's pid. Saved outcomes, checkpoints and positions count only on the deployment they were made against (`context_status` shows its key as `deployment`): retrying an `operation_id` recorded on another deployment returns `conflict` and writes nothing, so use a new `operation_id`.

Claude Code:

```bash
claude mcp add chronolog -e CHRONOLOG_MCP_IDENTITY=team/main -- \
  "$HOME/chronolog-install/chronolog/bin/chronolog-mcp"
```

Codex (`~/.codex/config.toml`) and Antigravity (`mcp_config.json`) run the same launcher binary with `CHRONOLOG_MCP_IDENTITY` (and optional `CHRONOLOG_WORK_DIR`, `CHRONOLOG_CHRONICLE`, `CHRONOLOG_CLIENT_CONF`, `CHRONOLOG_PORTAL`, `CHRONOLOG_QUERY`). Pass `--transport http --host 127.0.0.1 --port 8000` for streamable HTTP.

## Tools

Twelve tools are registered in `chronomcp.server`, including `context_follow` and `context_checkpoint`. Every tool returns compact JSON starting with `verdict`, `answer_complete`, `has_more`, and `next_cursor`. Integers that can exceed 2^53 are returned as decimal strings.

### Context tools

| Tool | Parameters | Behaviour |
| --- | --- | --- |
| `context_open` | `name`, `ref_token`, `agent="self"`, `create=false`, `access="read_write"`, `resume=false`, `checkpoint_id` | Creates the chronicle and story when `create=true`. Acquires the story for both `read_write` and `read_only` (`read_only` refuses writes). Labels match `[A-Za-z0-9][A-Za-z0-9._-]{0,63}`. Returns `session_handle`, `ref_token`, `unresolved_operation_ids`, `permanently_unknown_operation_ids`, and `processed`. Opening a context that is already open in this server returns its session; `resume=true` then moves it forward to the saved position, never back, and `checkpoint_id` is refused with `invalid_argument` (close the context first). |
| `context_remember` | `session_handle`, `operation_id`, `content`, `content_type`, `attributes`, `kind`, `links`, `durability="durable"`, `trace_id`, `span_id`, `resend_after_absent=false` | Stores one memory with two-point state fsync. Returns `operation_id`, `stored` (`durable`, `ram_only_may_vanish`, `rejected`, or `unknown`), `outcome`, and `receipt` (`{story, time, client_id, index}` with `client_id` and `index` null on live writes, or null if not acknowledged). |
| `context_recall` | `session_handle`, `cursor`, `start`, `end`, `since`, `until`, `max_events=50`, `max_json_bytes`, `max_read_calls=32`, `view="compact"` | Forward pages over `[start, end)` or `[since, until)`. `start` and `end` take the event token returned as `at`; an int64 or RFC 3339 string is refused. Pass `since` and `until` as strings: a decimal string of int64 nanoseconds, or RFC 3339 writer time. A JSON integer above 2^53 is refused. Omitted `end`/`until` pins the first page to the frontier when that frontier is past 0 and the ingest window is on. Frontier 0 returns no events. Mode `off` reads through now and the events are not final. `until="now"` reads past the frontier. |
| `context_latest` | `session_handle`, `n=10`, `before`, `until`, `max_json_bytes`, `max_read_calls=32`, `view="compact"` | Last `n` events before a bound, oldest first, with `as_of` and `selection_complete`. Uses `playback(n)` and backward replays for both `read_write` and `read_only`. `before` takes the event token returned as `at`; an int64 or RFC 3339 string is refused. Pass `until` as a string: a decimal string of int64 nanoseconds, RFC 3339, or `"now"`. A JSON integer above 2^53 is refused. Omitting `until` and passing `"now"` both read up to now when `before` is absent. Passing `until`, including `"now"`, together with `before` is refused. |
| `context_reconcile` | `session_handle`, `operation_ids`, `max_read_calls=32` | Resolves `unknown` operations (given `operation_ids`, or all `unknown` ones if omitted) to `LANDED`, `ABSENT`, or `UNKNOWN`. |
| `context_search` | `chronicle`, `stories`, `kinds`, `actors`, `attributes`, `link_to`, `event_ids`, `since`, `until`, `max_results=20`, `max_json_bytes`, `view="compact"` | Searches a chronicle's stories for records with the given fields, newest first. Values match exactly. No session needed. |
| `context_close` | `session_handle` | Releases the story hold and (for `read_write`) fsyncs recovery state. |
| `context_list` | `chronicle` | Lists stories in a chronicle with a `ref_token` per story. Metadata only, no acquisition. |
| `context_status` | `session_handle`, `agent` | Open sessions, `unresolved_operation_ids`, `permanently_unknown_operation_ids`, `ingest_window_mode` (`not yet known`, `available`, or `off`), `endpoints`, `state_path`, `work_dir`, `identity`, and `deployment`. |
| `context_follow` | `subscriptions`, `timeout_s=10`, `max_events=50`, `max_json_bytes`, `view="compact"` | `subscriptions=[{session_handle, from}]`, `timeout_s` up to 60. `max_events` applies to each subscription; `max_json_bytes` is one budget for the whole result. Calls `TailStory` per context until any has events or the deadline passes. New tails and capacity retries stop at the deadline. A tail already in flight can take up to about 5 s past `timeout_s`. Returns `next_follow_token` per context and never claims completeness. If the starting position for `from="now"` is unavailable, that page returns `start_unavailable: true` and `"now"` as its token. Pass it back to retry the start. Ingest window mode `off` returns verdict `frontier_unavailable`. |
| `context_checkpoint` | `session_handle` (optional), `processed` | Saves processed follow tokens in the state file (`session_handle` is optional) and returns a `checkpoint_id` for `context_open(resume=true)` or `context_open(checkpoint_id=...)`. |

### Instance tools

| Tool | Parameters | Behaviour |
| --- | --- | --- |
| `instance_list` | `probe=false` | Reports the deployment in this server's `work_dir`: `state` (`ready`, `starting`, `partial`, `stopping`, `stopped`, `unknown`), daemons, endpoints, WAL and live-tail settings, attached MCP servers, `bound`, `connected`, and `lease_error`. `probe=true` also checks the visor portal port. |
| `instance_control` | `action`, `name="default"`, `create=false`, `keepers=1`, `groups=1`, `wal=true`, `live_tail=true`, `keeper`, `force=false`, `on_last_detach`, `idle_grace_s` | `action` is `up`, `down`, `restart_keeper`, `attach`, or `detach`. Only `name="default"` exists; `create` is ignored; `on_last_detach` and `idle_grace_s` return `unsupported`. |

## Rules for agents

1. **Start or attach when `unbound`.** The server starts without a running stack. If a context tool returns verdict `unbound`, call `instance_control(action="up")` to start the local deployment (defaults: 1 keeper, 1 recording group, `--wal`, `--live-tail`) and connect, or start it manually with `deploy_local.sh -d --wal --live-tail`.
2. **Do not stop a shared stack lightly.** `instance_control(action="down")` stops the ChronoLog stack for every agent on the host using that work directory. It returns `busy` while a context tool is running in the calling server (even with `force=true`), and `refused` while other MCP servers hold attach leases unless `force=true` (which bypasses foreign leases but still does not kill daemons; if the managed stop is refused, `still_running` lists the daemons that need `restart_keeper` or a manual stop). An admitted stop returns `stopping` while daemons are still shutting down; poll `instance_list` until `state` is `stopped` or shows a stop failure.
3. **Restart after `detach` or `down`.** One `chronolog-mcp` process makes one ChronoLog connection. After `instance_control(action="detach")` or `action="down"`, context tools, `up`, and `attach` answer `unbound`; restart the MCP server to connect again.
4. **Reuse `operation_id` on retry.** Pass a stable `operation_id` to `context_remember` and reuse the exact same `operation_id` when retrying after an error or timeout. Reusing an `operation_id` with different content is refused. Ids are retained for up to 10,000 operations per agent and story. Unresolved records are always kept; an id no longer retained is treated as new.
5. **Trust `stored` and `receipt` for your own writes.** `context_remember` already confirms a write when `stored` is `"durable"` (or `"ram_only_may_vanish"` for `durability="accepted"`) and `receipt` is non-null. You do not need to recall immediately to verify your own write.
6. **Reconcile after errors or crashes.** If `context_remember` returns `stored: "unknown"` (e.g. `CL_ERR_DURABILITY_UNKNOWN`, `CL_ERR_OUTCOME_UNCONFIRMED`, or timeout) or if `context_open` / `context_status` lists `unresolved_operation_ids`, call `context_reconcile` before retrying. Only resend with `resend_after_absent=true` once reconcile reports `ABSENT`.
7. **Check `verdict` and `answer_complete` before trusting absence.** Inspect `verdict`, `answer_complete` (or `selection_complete` on `context_latest`), and `holding_back` (`[{keeper, reason}]`) before concluding that no matching events exist.
8. **Choose the right read for freshness vs completeness:**
   - `context_recall` with no `end` and no `until` stops at the first page's frontier when the ingest window is active, returning final events up to 5–16 s behind writer clocks with template defaults (10 s chunk, 5 s late bound); if the frontier is 0, it returns no events and tells you to pass `until="now"`. Under `ingest_window_mode` `off`, recall with no `end` falls back to `ReplayStoryInfo` through now and can return non-final events with `answer_complete: false`.
   - `context_recall` with `until="now"` and `context_latest` return the newest events (including open chunks when `--live-tail` is on), marked incomplete (`answer_complete: false` / `selection_complete: false` until verified below `complete_through`). Because `until="now"` keeps the cursor at the last event below the frontier, the next page can repeat events above the frontier.
   - `context_follow` delivers events below the frontier about 5–16 s after a write, can run up to about 5 s past `timeout_s` if a `TailStory` call is in flight, and never claims completeness.

## Common verdicts and fixes

| Verdict / symptom | Cause | Fix |
| --- | --- | --- |
| `unbound` | Stack is not running, or server detached/stopped | Call `instance_control(action="up")`, or run `deploy_local.sh -d --wal --live-tail`. After `detach`/`down`, restart `chronolog-mcp`. |
| `rejected` (`CL_ERR_DURABILITY_UNAVAILABLE`) | Keeper WAL is off | If a WAL-off deployment is already running, stop it first (`up(wal=true)` refuses a mismatch on a running stack): call `instance_control(action="down")`, wait for `instance_list` to show `stopped`, restart the MCP server, then call `instance_control(action="up", wal=true)` (or stop with `deploy_local.sh -s` and redeploy with `deploy_local.sh -d --wal --live-tail`). Otherwise pass `durability="accepted"`. |
| `rejected` (`CL_ERR_EVENT_TOO_LATE` / `TOO_EARLY`) | Host clock differs from keeper clock by more than the ingest window | Sync host clocks or check the keeper ingest window config. |
| `unknown` on `context_remember` | Write outcome unconfirmed or timed out | Call `context_reconcile`; resend with `resend_after_absent=true` only after `ABSENT`. |
| `frontier_unavailable` / `answer_complete: false` with `mode_off` | Keeper runs with `ingest_window_mode` `off` | Recall and latest still return events (incomplete); follow and reconcile `ABSENT` require an ingest window mode other than `off`. |
| `chronolog-mcp: MCP dependencies are not installed` | Installed without `--with-mcp` | Reinstall with `local_single_user_deploy.sh -i --with-mcp`. |
| `Unknown option: --live-tail` on `up` or deploy | Install is from a build without PR B's live-tail support | Rebuild and reinstall from a branch with PR B, or pass `live_tail=false` when testing without it. |
