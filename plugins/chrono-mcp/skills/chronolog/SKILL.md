---
name: chronolog
description: Install, start, stop, or inspect a local ChronoLog 3.x stack. Register chronolog-mcp with Claude Code, Codex, or Antigravity. Use this skill to store, recall, follow, or reconcile agent memories, or to search for what other agents recorded.
---

# ChronoLog 3.x MCP

ChronoLog orders events by writer timestamp (`eventTime`, then `clientId` and `eventIndex`). A chronicle holds
stories of events. Each memory has a JSON envelope and event fields for kind, actor, attributes and links.

**Find records.** Use `context_search` to find records by field across stories, `context_recall` to read a known
story, and `context_follow` to wait for new records. Search needs at least one filter. All filters must hold.
`kinds`, `actors` and `event_ids` match any listed value. Every attribute and `link_to` entry must match.
Values are case-sensitive and match exactly. Attribute values are text, so `137` becomes `"137"`. For `actors`,
copy the whole `actor` value from a result, of the form `agent-context/v1:["<identity>","<agent>"]`. Each
`link_to` entry gives a `type`, an `event_id` or both. For 3.10.0 records, use `event_ids` alone or `context_recall`.

**Read the answer.** `complete` means the requested range is final and no match is missing. With
`complete through <time>`, only records at or after that time may still appear. Without `until`,
`answer_complete` stays false. With `incomplete: ...`, an empty result says nothing about what was left out.
`not_covered` names stories the search could not cover. Check their names on `not_found`. Search those stories again
over the original range or name them as unread. `searched_from` and `searched_through` bound coverage for the
covered stories. An event marked `final` is below its story's frontier, so no earlier record can still appear there.
If `has_more` is true, earlier time remains to be searched. Continue with exclusive `until` set to `searched_from`.
Pass `since` when you know the lower bound and want to read less.

**Record a failure.** Use `kind="failure"` and pass `app`, `partition`, `error.type` and `fix` in `attributes`.
Take the first three values from the scheduler or program and use your proposed fix for `fix`.
Use `out_of_memory`, `time_limit`, `wrong_module`, `partition_limit`, `missing_file` or `other` for `error.type`.
Say in the content what ran, what happened and how you checked the fix.

```json
{
  "attributes": {"app": "solver", "partition": "gpu", "error.type": "out_of_memory", "fix": "--mem=64G"}
}
```

**Replace an outdated record.** Give the new record a link of type `replaces` with the old record's `event_id`.
If `replaced_by` is nonempty, read the replacement with `event_ids`. A null `replacements_checked_through` means
the replacement check could not finish.

**Claim a task.** Before work that another agent could start too and that is costly to do twice, claim it with
`context_task_claim`. Name it with `task`, or with `type`, `parameters` and `steps` so that nearby values count as
one task. Start only on verdict `start`. On `already_yours` you hold it: go on with its `number` if its work is
running, otherwise end it with `outcome="released"` and claim again. On `held` choose other work or ask again after
the time it names. On `done` read the result with `context_search` and the `event_ids` it gives, and on
`failed_before` read about the failure. If that search finds nothing, as it can after a new catalog, open the
story that `event_ids` names with `context_open` (`create=true`, `access="read_only"`) and search again. To do the
task again, claim it with `after=<claim number>`. On `unknown` do not start; ask again, and if the message says the
claim may be yours, release it first. Any other verdict also means
do not start. Call `context_task_end` as soon as the work is over, with `outcome="done"` and the `event_id` of the
record of the result, or with `outcome="failed"`, which may carry the `event_id` of a failure record. Call
`context_task_extend` before the time of the claim is over, and end it with `outcome="released"` if the work will not
be done. From `context_task_extend` and `context_task_end`, `lost` means that the task is no longer yours: stop the
work and keep what is done. `refused` means that nothing was changed. `context_task_end` answers within `--timeout`
(10 s by default), while the finish can go on for about 15 s, or longer if a keeper does not answer, so `unknown`
there does not mean that it failed; calling again with the same arguments does no harm. If a tool that starts work
claims by itself, do not claim as well. Agents that work at the same time need different `agent` values, or different
identities.

## Install and deploy

Install the MCP dependencies explicitly when building or installing from the ChronoLog tree. A plain `-i` writes `bin/chronolog-mcp` without the Python venv, and running it prints a reinstall message. The opt-in install needs network access once for `uv sync` (`mcp` 2.3.0):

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

Set a stable `CHRONOLOG_MCP_IDENTITY` (or `--identity`) for each independently writing agent. Writable opens, checkpoint resume, `context_task_claim`, `context_task_extend` and `context_task_end` require an identity; without one, read-only tools still work. Recovery state is stored locally at `$CHRONOLOG_HOME/mcp/<sha256(identity)>/state.json` (default `${XDG_STATE_HOME:-~/.local/state}/chronolog`). A second process using the same identity on the same host gets read-only state and a verdict naming the lock holder's pid. Saved outcomes, checkpoints and positions count only on the deployment they were made against (`context_status` shows its key as `deployment`): retrying an `operation_id` recorded on another deployment returns `conflict` and writes nothing, so use a new `operation_id`.

Claude Code:

```bash
claude mcp add chronolog -e CHRONOLOG_MCP_IDENTITY=team/main -- \
  "$HOME/chronolog-install/chronolog/bin/chronolog-mcp"
```

Codex (`~/.codex/config.toml`) and Antigravity (`mcp_config.json`) run the same launcher binary with `CHRONOLOG_MCP_IDENTITY` (and optional `CHRONOLOG_WORK_DIR`, `CHRONOLOG_CHRONICLE`, `CHRONOLOG_CLIENT_CONF`, `CHRONOLOG_PORTAL`, `CHRONOLOG_QUERY`). Pass `--transport http --host 127.0.0.1 --port 8000` for streamable HTTP.

## Tools

Seventeen tools are registered in `chronomcp.server`: fifteen context tools and two instance tools. Integers that can exceed 2^53 are returned as decimal strings.

Every tool returns compact JSON starting with `verdict`, `answer_complete`, `has_more` and `next_cursor`.
For search, `next_cursor` is always null. Continue with `until`.

### Context tools

| Tool | Parameters | Behaviour |
| --- | --- | --- |
| `context_open` | `name`, `ref_token`, `agent="self"`, `create=false`, `access="read_write"`, `resume=false`, `checkpoint_id` | Creates the chronicle and story when `create=true`. Acquires the story for both `read_write` and `read_only` (`read_only` refuses writes). Labels match `[A-Za-z0-9][A-Za-z0-9._-]{0,63}`. Returns `session_handle`, `ref_token`, `unresolved_operation_ids`, `permanently_unknown_operation_ids`, and `processed`. Opening a context that is already open in this server returns its session; `resume=true` then moves it forward to the saved position, never back, and `checkpoint_id` is refused with `invalid_argument` (close the context first). |
| `context_remember` | `session_handle`, `operation_id`, `content`, `content_type`, `attributes`, `kind`, `links`, `durability="durable"`, `trace_id`, `span_id`, `resend_after_absent=false` | Stores one memory with two-point state fsync. Returns `operation_id`, `stored` (`durable`, `ram_only_may_vanish`, `rejected`, or `unknown`), `outcome`, and `receipt` (`{story, time, client_id, index}` when known, including on an unknown outcome). Check `stored` to learn whether the event was stored. Receipts from 3.10.0 have null `client_id` and `index`. |
| `context_recall` | `session_handle`, `cursor`, `start`, `end`, `since`, `until`, `max_events=50`, `max_json_bytes`, `max_read_calls=32`, `view="compact"` | Forward pages over `[start, end)` or `[since, until)`. `start` and `end` take the event token returned as `at`; an int64 or RFC 3339 string is refused. `start` also takes `"beginning"`, the default. Pass `since` and `until` as strings: a decimal string of int64 nanoseconds, or RFC 3339 writer time. A JSON integer above 2^53 is refused. Omitted `end`/`until` pins the first page to the frontier when that frontier is past 0 and the ingest window is on. Frontier 0 returns no events. Mode `off` reads through now and the events are not final. `until="now"` reads past the frontier. |
| `context_latest` | `session_handle`, `n=10`, `before`, `until`, `max_json_bytes`, `max_read_calls=32`, `view="compact"` | Last `n` events before a bound, oldest first, with `as_of` and `selection_complete`. Uses `playback(n)` and backward replays for both `read_write` and `read_only`. `before` takes the event token returned as `at`; an int64 or RFC 3339 string is refused. Pass `until` as a string: a decimal string of int64 nanoseconds, RFC 3339, or `"now"`. A JSON integer above 2^53 is refused. Omitting `until` and passing `"now"` both read up to now when `before` is absent. Passing `until`, including `"now"`, together with `before` is refused. |
| `context_reconcile` | `session_handle`, `operation_ids`, `max_read_calls=32` | Resolves `unknown` operations (given `operation_ids`, or all `unknown` ones if omitted) to `LANDED`, `ABSENT`, or `UNKNOWN`. |
| `context_search` | `chronicle`, `stories`, `kinds`, `actors`, `attributes`, `link_to`, `event_ids`, `since`, `until`, `max_results=20`, `max_json_bytes`, `view="compact"` | Searches every story in the chronicle when `stories` is omitted. Reads newest first. No session needed. |
| `context_close` | `session_handle` | Releases the story hold and (for `read_write`) fsyncs recovery state. |
| `context_list` | `chronicle` | Lists stories in a chronicle with a `ref_token` per story. Metadata only, no acquisition. |
| `context_status` | `session_handle`, `agent` | Open sessions, `unresolved_operation_ids`, `permanently_unknown_operation_ids`, `ingest_window_mode` (`not yet known`, `available`, or `off`), `endpoints`, `state_path`, `work_dir`, `identity`, and `deployment`. |
| `context_follow` | `subscriptions`, `timeout_s=10`, `max_events=50`, `max_json_bytes`, `view="compact"` | `subscriptions=[{session_handle, from}]`, `timeout_s` up to 60. `from` is `"now"` (the default), `"beginning"` or a `next_follow_token`; other fields are refused. `"now"` begins at the story's frontier, which trails the writers' clocks by some seconds: events with an earlier time are left out, also those that came after your last read, and an event written just before the call can still arrive. To miss nothing, pass `"beginning"` first and then each `next_follow_token`. `followed_from` in each page says where the wait began (`"0"` is the beginning). `max_events` applies to each subscription; `max_json_bytes` is one budget for the whole result. Calls `TailStory` per context until any has events or the deadline passes. New tails and capacity retries stop at the deadline. A tail already in flight can take up to about 5 s past `timeout_s`. Returns `next_follow_token` per context and never claims completeness. If the starting position for `from="now"` is unavailable, that page returns `start_unavailable: true` and `"now"` as its token. Pass it back to retry the start. Ingest window mode `off` returns verdict `frontier_unavailable`. |
| `context_checkpoint` | `session_handle` (optional), `processed` | Saves processed follow tokens in the state file (`session_handle` is optional) and returns a `checkpoint_id` for `context_open(resume=true)` or `context_open(checkpoint_id=...)`. |
| `context_task_claim` | `task` or `type`, `parameters`, `steps`; `minutes=10`, `note`, `after`, `agent="self"`, `chronicle` | Claims a task before expensive work. Start only on verdict `start`. Do not claim when the tool that starts the work does it. |
| `context_task_extend` | `task`, `number`, `minutes`, `note`, `agent="self"`, `chronicle` | Extends your own task claim to `minutes` from now. |
| `context_task_end` | `task`, `number`, `outcome`, `event_id`, `error_type`, `text`, `agent="self"`, `chronicle` | Ends your own task claim as `done` (needs `event_id`), `failed` or `released`. |
| `context_tasks` | `prefix`, `states`, `max_results=100`, `after`, `chronicle` | Lists the newest task claim of each task. Needs no identity. |

### Instance tools

| Tool | Parameters | Behaviour |
| --- | --- | --- |
| `instance_list` | `probe=false` | Reports the deployment in this server's `work_dir`: `state` (`ready`, `starting`, `partial`, `stopping`, `stopped`, `unknown`), daemons, endpoints, WAL and live-tail settings, attached MCP servers, `bound`, `connected`, and `lease_error`. `probe=true` also checks the visor portal port. |
| `instance_control` | `action`, `name="default"`, `create=false`, `keepers=1`, `groups=1`, `wal=true`, `live_tail=true`, `keeper`, `force=false`, `on_last_detach`, `idle_grace_s` | `action` is `up`, `down`, `restart_keeper`, `attach`, or `detach`. Only `name="default"` exists; `create` is ignored; `on_last_detach` and `idle_grace_s` return `unsupported`. |

## Rules for agents

1. **Start or attach when `unbound`.** The server starts without a running stack. If a context tool returns verdict `unbound`, call `instance_control(action="up")` to start the local deployment (defaults: 1 keeper, 1 recording group, `--wal`, `--live-tail`) and connect, or start it manually with `deploy_local.sh -d --wal --live-tail`.
2. **Do not stop a shared stack lightly.** `instance_control(action="down")` stops the ChronoLog stack for every agent on the host using that work directory. It returns `busy` while a context tool is running in the calling server (even with `force=true`), and `refused` while other MCP servers hold attach leases unless `force=true` (which bypasses foreign leases but still does not kill daemons; if the managed stop is refused, `still_running` lists the daemons that need `restart_keeper` or a manual stop). An admitted stop returns `stopping` while daemons are still shutting down; poll `instance_list` until `state` is `stopped` or shows a stop failure.
3. **Restart after `detach` or `down`.** One `chronolog-mcp` process makes one ChronoLog connection. After `instance_control(action="detach")` or `action="down"`, context tools, `up`, and `attach` answer `unbound`; restart the MCP server to connect again.
4. **Reuse `operation_id` on retry.** Pass a stable `operation_id` to `context_remember` and reuse the exact same `operation_id` when retrying after an error or timeout. Reusing an `operation_id` with different content is refused. Ids are retained for up to 10,000 operations per agent and story. Unresolved records are always kept; an id no longer retained is treated as new. A call with unknown arguments is refused and nothing is stored, so the corrected call can use the same `operation_id`; put extra facts in `attributes`.
5. **Trust `stored` and `receipt` for your own writes.** `context_remember` already confirms a write when `stored` is `"durable"` (or `"ram_only_may_vanish"` for `durability="accepted"`) and `receipt` is non-null. You do not need to recall immediately to verify your own write.
6. **Reconcile after errors or crashes.** If `context_remember` returns `stored: "unknown"` (e.g. `CL_ERR_DURABILITY_UNKNOWN`, `CL_ERR_OUTCOME_UNCONFIRMED`, or timeout) or if `context_open` / `context_status` lists `unresolved_operation_ids`, call `context_reconcile` before retrying. Only resend with `resend_after_absent=true` once reconcile reports `ABSENT`.
7. **Check coverage before trusting absence.** For search, check `verdict`, `answer_complete` and `not_covered`. For recall, latest and follow, check `holding_back` (`[{keeper, reason}]`) and the reported completeness (`selection_complete` on `context_latest`).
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
