# ChronoLog MCP server

The ChronoLog MCP server (`chronolog-mcp`) lets an MCP client write and read agent memory in a ChronoLog 3.x
deployment. A memory is one durable event in a story. A context is an open session on one story: a writer
label, a read-write or read-only access mode, and the cursors and follow positions of that session. The server
runs as a stdio process (or over streamable HTTP) and holds one connection to the deployment for its whole life.

Every tool returns compact JSON that starts with `verdict`, `answer_complete`, `has_more` and `next_cursor`.
Numbers that can exceed 2^53 are decimal strings. Cursors, `at` bounds, follow tokens, ref tokens and
checkpoint ids are opaque strings.

## Install

The MCP server needs the native client (`py_chronolog_client`) from the same build, and the MCP Python
packages. Install both with the deploy script:

```bash
. ~/pkg_src/spack-v1.2.2-env.sh
tools/deploy/local_single_user_deploy.sh -b
tools/deploy/local_single_user_deploy.sh -i --with-mcp
```

`--with-mcp` installs `chronolog-mcp` and its dependencies into the install tree (Python 3.10 or later, `mcp` 2.x).
It needs [`uv`](https://docs.astral.sh/uv/) on `PATH` or in `~/.local/bin`, and network access. `CHRONOLOG_MCP=1` does the same. The launcher is
`${CHRONOLOG_WORK_DIR:-$HOME/chronolog-install/chronolog}/bin/chronolog-mcp`. If the dependencies are missing,
the launcher prints `chronolog-mcp: MCP dependencies are not installed. Reinstall with local_single_user_deploy.sh --install --with-mcp` and exits with status 1.

The server is outside the CMake build and the Spack environment. Of what it uses, CMake installs only the
native client module (`py_chronolog_client`) and `bin/chronolog-instance`. The deploy script's install step runs `tools/deploy/install_chrono_mcp.sh`,
which writes the launcher on every install and creates `venv/` with the server and `mcp` only with `--with-mcp`.

## Run

The server starts with or without a running stack. A server that is not connected answers context tools with
the verdict `unbound`, which names `instance_control action=up` and the `deploy_local.sh` command.

Start a deployment from the install tree:

```bash
cd ~/chronolog-install/chronolog
tools/deploy/deploy_local.sh -d --wal --live-tail
```

Or let an agent start it with `instance_control(action="up")`, which runs `chronolog-instance up` with one keeper,
one recording group, `--wal` and `--live-tail` (the defaults). `chronolog-instance` also takes `-k N` and `-r N`
for more keepers and recording groups. `--live-tail` needs a build whose `deploy_local.sh` accepts that option.
Without `--wal`, a durable write (the default `durability="durable"`) is refused.

Server options. Five flags take their default from an environment variable, named in the table. The others have fixed defaults.

| Flag | Environment | Default | Meaning |
| --- | --- | --- | --- |
| `--client-conf` | `CHRONOLOG_CLIENT_CONF` | none in the server; the installed launcher sets `conf/default-chrono-client-conf.json` in the install tree | Client configuration file. `chronolog-instance up` generates `conf/chrono-client-conf.json` in the work directory. |
| `--work-dir` | `CHRONOLOG_WORK_DIR` | install tree | Deployment work directory (one per install tree). |
| `--chronicle` | `CHRONOLOG_CHRONICLE` | `chronolog` | Chronicle that story names resolve in. |
| `--identity` | `CHRONOLOG_MCP_IDENTITY` | none | Stable writer identity for recovery state, writable memory contexts, checkpoint resume and task claims. |
| `--timeout` | none | 10 s | Deadline of each tool's data calls (write, replay, tail, playback). `context_task_claim` has this time to get the task claim, then up to 30 s to look for an earlier outcome of the task and 5 s to end after that: 45 s in all with the default. It takes that long only when an earlier task claim on it ended a few seconds before, or when reads are not complete. `context_task_end` answers within this time, while its finish can go on; see its row under Tools. |
| `--max-json-bytes` | none | 24 KiB | Soft budget of JSON per result. 14336 suits clients with a 16 KiB visible result. |
| `--reconcile-margin-s` | none | 46 | Safety margin for reconciling ops that have no event time (`context_reconcile`). |
| `--idle-close-s` | none | 1800 | Close idle sessions after this many seconds. 0 disables it. |
| `--transport` | `MCP_TRANSPORT` | `stdio` | `stdio` or `http`. |
| `--host`, `--port`, `--allowed-host` | none | `127.0.0.1`, `8000` | HTTP transport only. `--allowed-host` may repeat. |

Two more environment variables override the client configuration file:

| Environment | Meaning |
| --- | --- |
| `CHRONOLOG_PORTAL` | Visor client portal, `[protocol://]host[:port][/provider_id]`. Parts left out keep the value from the client configuration (or the template default without one). |
| `CHRONOLOG_QUERY` | Player query service, in the same form. Parts left out keep the value from the client configuration, else `ofi+tcp://127.0.0.1:0/57`. |

The recovery state file is `$CHRONOLOG_HOME/mcp/<sha256 of the identity>/state.json`. `CHRONOLOG_HOME` defaults to
`${XDG_STATE_HOME:-~/.local/state}/chronolog`.

Each record in the state file carries the key of the deployment it was made against. When the server holds the
attach lease of its work directory, the key is the random id in `visor/deployment-id` there. `deploy_local.sh`
(which `chronolog-instance up` runs) writes that file on the first start, a restart keeps it, and `--clean` deletes
it after the keeper WAL check and before it deletes the WAL or the visor catalog, so the next start is a new
deployment, and a refused clean keeps it. A symlink at that path is replaced, never followed. The script refuses a
work directory whose path contains a newline. If the file is missing, is not a regular file, or holds anything but the id (32 lowercase hex digits and
an optional newline), the key is new for each connection and no saved outcome is reused. Without the lease (the
client configuration names another deployment, such as a remote cluster, or the work directory is on NFS) the key is
the visor portal, and a deployment recreated behind the same portal is not detected: after recreating it, use a new
identity or clear the state directory. A retried `operation_id` recorded under another key gets the verdict
`conflict` with `stored: "rejected"` and no receipt, and nothing is written; use a new `operation_id`.
`context_reconcile` does not resolve such ids. A checkpoint saved under another key is refused with
`invalid_argument`, and a frontier or `resume` position saved under another key is ignored. A state file written
before this release has no keys, so its records count as another deployment's. `context_status` shows the key in
use as `deployment`.

## Client configuration (Claude Code, Codex, Antigravity)

The installed launcher lives at `${CHRONOLOG_WORK_DIR:-$HOME/chronolog-install/chronolog}/bin/chronolog-mcp`. Set `CHRONOLOG_MCP_IDENTITY` for writable memory contexts, checkpoint resume and task claims; omitting it blocks writable memory contexts and checkpoint resume, and also `context_task_claim`, `context_task_extend` and `context_task_end`, and nothing else (it is not an access boundary: an agent without an identity can still call `instance_control` or create a story with `context_open(access="read_only", create=true)`).

### Claude Code

Register the launcher directly:

```bash
claude mcp add chronolog -e CHRONOLOG_MCP_IDENTITY=team/main -- \
  "$HOME/chronolog-install/chronolog/bin/chronolog-mcp"
```

Or load `plugins/chrono-mcp/` as a plugin (`.claude-plugin/plugin.json` and `.mcp.json` launch `bin/chronolog-mcp` from `CHRONOLOG_WORK_DIR` or `$HOME/chronolog-install/chronolog` and pass `CHRONOLOG_MCP_IDENTITY` through).

### Codex

Add to `~/.codex/config.toml` (or `.codex/config.toml`):

```toml
[mcp_servers.chronolog]
command = "sh"
args = ["-c", "if [ -n \"$CHRONOLOG_WORK_DIR\" ]; then exec \"$CHRONOLOG_WORK_DIR/bin/chronolog-mcp\"; else exec \"$HOME/chronolog-install/chronolog/bin/chronolog-mcp\"; fi"]
env_vars = ["CHRONOLOG_WORK_DIR"]

[mcp_servers.chronolog.env]
CHRONOLOG_MCP_IDENTITY = "team/main"
```

### Antigravity

Add to your Antigravity MCP configuration (`~/.gemini/antigravity/mcp_config.json`):

```json
{
  "mcpServers": {
    "chronolog": {
      "command": "sh",
      "args": [
        "-c",
        "if [ -n \"$CHRONOLOG_WORK_DIR\" ]; then exec \"$CHRONOLOG_WORK_DIR/bin/chronolog-mcp\"; else exec \"$HOME/chronolog-install/chronolog/bin/chronolog-mcp\"; fi"
      ],
      "env": {
        "CHRONOLOG_MCP_IDENTITY": "team/main"
      }
    }
  }
}
```

## Tools

The server registers seventeen tools. Fifteen are context tools and two are instance tools. Every name and argument
below is taken from `src/chronomcp/server.py`.

| Tool | Arguments | What it does |
| --- | --- | --- |
| `context_open` | `name` or `ref_token`, `agent="self"`, `create=false`, `access="read_write"`, `resume=false`, `checkpoint_id` | Opens a context on a story. `create=true` creates the chronicle and story. Both access modes acquire the story; `read_only` refuses writes. Returns `session_handle` and the operation ids this agent and story left unresolved. Opening a context that is already open in this server returns its session; `resume=true` then moves it forward to the saved position, never back, and `checkpoint_id` is refused with `invalid_argument` (close the context first). |
| `context_remember` | `session_handle`, `operation_id`, `content`, `content_type`, `attributes`, `kind`, `links`, `durability="durable"`, `trace_id`, `span_id`, `resend_after_absent=false` | Stores one memory. Returns `operation_id`, `stored` (`durable`, `ram_only_may_vanish`, `rejected` or `unknown`), `outcome` and `receipt` (`{story, time, client_id, index}` when known, including on an unknown outcome). Check `stored` to learn whether the event was stored. `time`, `client_id` and `index` are decimal strings for new writes. A receipt for an operation first written by the 3.10.0 server keeps `client_id` and `index` null. Reuse the `operation_id` when retrying; reusing it with other content is rejected before the write is sent. This server retains operation ids for up to 10,000 operations per agent and story. Unresolved records are always kept; an id no longer retained is treated as new and its write is sent. |
| `context_recall` | `session_handle`, `cursor`, `start`, `end`, `since`, `until` (also `"now"`), `max_events=50`, `max_json_bytes`, `max_read_calls=32`, `view="compact"` | Returns events in writer-time order, a page at a time, over `[start, end)` or `[since, until)`. `start` and `end` take the event token returned as `at`; an int64 or RFC 3339 string is refused. `start` also takes `"beginning"`, the default. `since` and `until` take writer time. With neither `end` nor `until`, a frontier past 0 pins the first page to that frontier. Frontier 0 returns no events. With the ingest window off, an omitted end means now. `until="now"` reads past the frontier. |
| `context_latest` | `session_handle`, `n=10`, `before`, `until`, `max_json_bytes`, `max_read_calls=32`, `view="compact"` | The last `n` events before a bound, oldest first, with `as_of` and `selection_complete`. `before` takes the event token returned as `at`; an int64 or RFC 3339 string is refused. `until` takes the same writer-time forms as in `context_recall`. Omitting `until` and passing `"now"` both read up to now when `before` is absent. Passing `until`, including `"now"`, together with `before` is refused. |
| `context_follow` | `subscriptions=[{session_handle, from}]`, `timeout_s=10` (at most 60), `max_events=50`, `max_json_bytes`, `view="compact"` | Waits on several contexts under one deadline and returns the events past each position, with a `next_follow_token` per context. `from` is `"now"` (the default), `"beginning"` or a `next_follow_token`; other fields are refused. `"now"` begins at the story's frontier, which trails the writers' clocks by some seconds: events with an earlier time are left out, also those that came after your last read, and an event written just before the call can still arrive. `followed_from` in each page says where the wait began; a page with `start_unavailable: true` has none. `max_events` applies to each subscription; `max_json_bytes` is one budget for the whole result, shared by the subscriptions in order. It never claims completeness. A tail call in flight at the deadline finishes first (up to 5 s on a stalled keeper), so a call can run up to about 5 s past `timeout_s`. |
| `context_reconcile` | `session_handle`, `operation_ids`, `max_read_calls=32` | Gives LANDED, ABSENT or UNKNOWN for each operation id. Pass every id whose outcome you have not seen. |
| `context_search` | `chronicle=None`, `stories=None`, `kinds=None`, `actors=None`, `attributes=None`, `link_to=None`, `event_ids=None`, `since=None`, `until=None`, `max_results=20`, `max_json_bytes=None`, `view="compact"` | Searches every story in the chronicle when `stories` is omitted. At least one field filter is required. Reads newest first; `since` narrows the range but is optional. Reports coverage and replacements. |
| `context_checkpoint` | `session_handle` (optional), `processed` | Saves processed follow tokens in the state file and returns a `checkpoint_id` for `context_open(resume=true)` or `context_open(checkpoint_id=...)`. |
| `context_close` | `session_handle` | Releases the story and writes the state already recorded. A `read_only` context writes nothing. A server with an identity keeps the story `task.outcomes`, see Guarantees and their limits. |
| `context_list` | `chronicle` (default `--chronicle`) | Lists the stories of a chronicle with a `ref_token` per story. Metadata only. |
| `context_status` | `session_handle` or `agent` | Sessions, unresolved and permanently unknown operation ids, `ingest_window_mode` (`not yet known`, `available` or `off`), endpoints, the state file path, the work directory, the identity and the deployment key (`deployment`). |
| `context_task_claim` | `task`, or `type` with `parameters` and `steps`; `minutes=10`, `note`, `after`, `agent="self"`, `chronicle` | Claims a task before expensive work and looks for an earlier outcome of it. Start only on verdict `start`. The other verdicts are `already_yours`, `held`, `done`, `failed_before` and `unknown`, each with the next step in `message`. Needs an identity. |
| `context_task_extend` | `task`, `number`, `minutes`, `note`, `agent="self"`, `chronicle` | Extends your own task claim to `minutes` from now. It never gets shorter. |
| `context_task_end` | `task`, `number`, `outcome`, `event_id`, `error_type`, `text`, `agent="self"`, `chronicle` | Ends your own task claim as `done` (needs `event_id`), `failed` or `released`. It answers within `--timeout` (10 s by default), while the finish can go on for about 15 s, or longer if a keeper does not answer. So `unknown` does not mean that it failed. Call again with the same arguments: if the claim has ended meanwhile, the answer is `refused` and says how it ended. |
| `context_tasks` | `prefix`, `states`, `max_results=100`, `after`, `chronicle` | Lists the newest task claim of each task. Needs no identity. |
| `instance_list` | `probe=false` | Verdict `ok` and one record in `instances`: this server's deployment. `instances[0].state` is `ready`, `starting`, `partial`, `stopping`, `stopped` or `unknown`. The record also has daemons, endpoints, WAL and live-tail settings, attached MCP servers, and `bound` and `connected`. `lease_error` is set when the server is not connected. `probe=true` also checks the visor's portal port. |
| `instance_control` | `action` (`up`, `down`, `restart_keeper`, `attach` or `detach`), `name="default"`, `create`, `keepers=1`, `groups=1`, `wal=true`, `live_tail=true`, `keeper`, `force=false`, `on_last_detach`, `idle_grace_s` | Starts, stops and attaches the deployment of the work directory. Only `name="default"` exists, and `create` is accepted and ignored. `on_last_detach` and `idle_grace_s` return `unsupported`. On success `down` waits until the session is released and chronolog-instance has answered, then returns verdict `stopping`. Its reason points to `instance_list` for `stopped`. A failed stop returns its own verdict. |

A claim number is a 16-digit integer such as `1798765432123456`. The holder of a claim is the actor value of the
agent's records. No tool takes a claim over; a person ends a claim that its holder left with
[`chronolog-claim free`](../../docs/versioned_docs/version-3.12.0/client/cli/chronolog-claim.md). Use these tools when the agent starts the work itself. If a tool that starts the
work claims the task, the agent does not claim as well.

`recall`, `latest` and `follow` results carry `holding_back` when a keeper or the archive holds the answer back.
Each entry is `{keeper, reason}`. The reasons are `no_answer`, `mode_off`, `restart_gate`, `no_roster`,
`archive_unreadable`, `claim` and `truncated`. The keeper whose bound sets the frontier is always listed with
reason `claim`; results leave `claim` entries out, so an entry that remains holds the read back. An entry names
its keeper, except `no_roster` and `archive_unreadable`, which have `keeper` null because no keeper is named.

For recall, latest and follow, the default JSON budget is 24 KiB. Recall and follow default to 50 events.
A single event larger than the budget is delivered whole and flagged `json_overrun`. The `compact` view
returns `id`, `at`, `content_type`, `content`, `kind`, `actor` and `links`. The `full` view adds `attributes`,
`trace_id`, `span_id`, `operation_id` and a per-event `follow_token`.
Arguments that are lists (`subscriptions`, `operation_ids`, `processed`) must be JSON arrays. A string that
contains a JSON array is refused.

`start`, `end` and `before` take the event token a result returns as `at`. The server decodes that
token and refuses an int64 or an RFC 3339 string. `since` and `until` are writer time, the `eventTime` that 3.x
stores, not acceptance time. Pass them as strings: a decimal string of int64 nanoseconds (an
optional `-` and digits, the form a receipt's `time` has), or an RFC 3339 string with a timezone and at most nine
fractional digits. `until` also takes `"now"`. The server still accepts a JSON integer whose magnitude is at most
2^53, and refuses a larger integer with `invalid_argument` naming the field. A JSON client may round an integer
above 2^53, and every current nanosecond time is above that. A time before 1970 is clamped to 0 only when
the value is inside int64; `1600-01-01T00:00:00Z` is rejected. `since` and `until` cannot be
combined with `start`, `end` or `cursor`.

### Search across stories

`context_search` opens stories read-only, never creates a story and needs no session or identity. Use it to find
records by their fields.
Use `context_recall` to read a known story and `context_follow` to wait for new records. Search defaults to all
stories in the server's chronicle. It reads newest first, from `until` (default now) back to `since` (default the
beginning). Pass `since` when you know the lower bound and want to read less. The search has a 10-second default
time limit. It defaults to 20 results and uses the server's JSON budget unless you pass `max_json_bytes`.
Events at the same time stay together when either limit is reached. The compact view includes `attributes`,
`story`, `final` and `replaced_by` along with the usual fields.

Give at least one of `kinds`, `actors`, `attributes`, `link_to` or `event_ids`. All filters given must hold.
`kinds`, `actors` and `event_ids` match any of their values. Every attribute and every `link_to` entry must match.
Pass `link_to` as `[{type, event_id}]`. Each entry gives a `type`, an `event_id` or both. If both are present,
the same link must match both. Matching uses whole values, with no word or substring search and no case folding.
On write and on search, the server converts non-text attributes to compact JSON text. For example, `137` becomes
`"137"`.
For `actors`, copy the whole `actor` value from a result. The server writes it as
`agent-context/v1:["<identity>","<agent>"]`.

Example call for a recorded solver failure.

```json
{
  "stories": ["jobs"],
  "kinds": ["failure"],
  "actors": ["agent-context/v1:[\"team/main\",\"self\"]"],
  "attributes": {"error.type": "out_of_memory", "exit_code": 137},
  "since": "108060000000000"
}
```

Answer from the test backend, with `next_cursor`, `json_bytes`, `at`, `content_type`, `links` and `story` omitted.

```json
{
  "verdict": "complete through 108104000000000",
  "answer_complete": false,
  "has_more": false,
  "searched_from": "108060000000000",
  "searched_through": "108104000000000",
  "replacements_checked_from": "108040000000000",
  "replacements_checked_through": "108104000000000",
  "not_covered": [],
  "events": [
    {
      "id": {"story": "jobs", "time": "108100000000000", "client_id": "1001", "index": "0"},
      "content": {
        "encoding": "utf8",
        "data": "Solver job 482 ran out of memory. It completed when rerun with --mem=64G."
      },
      "kind": "failure",
      "actor": "agent-context/v1:[\"team/main\",\"self\"]",
      "attributes": {
        "app": "solver", "partition": "gpu", "error.type": "out_of_memory", "fix": "--mem=64G", "exit_code": "137"
      },
      "final": true,
      "replaced_by": []
    }
  ]
}
```

- `complete` means no matching record in the requested range is missing. `answer_complete` is true only if
  `until` was given, every chosen story was read for the whole range, all of it is final, and nothing was cut off.
- `complete through <time>` means only records at or after that time may still appear. Without `until`, the
  newest seconds are still open and `answer_complete` stays false. An event marked `final` is below its story's
  frontier, so no earlier record can still appear there.
- `incomplete: ...` means the search left out stories or part of the requested time range. `not_covered` names
  each story that could not be covered and gives a reason. `searched_from` and `searched_through` bound coverage
  for the covered stories. An empty result says nothing about the stories or time left out.

When `has_more` is true, earlier time in the requested range remains to be searched. A result limit, JSON size
limit or the search deadline can cause this even when there are no older matches. Continue with exclusive
`until` set to the previous `searched_from`. A search always returns `next_cursor: null`.

To replace an outdated record, put a link of type `replaces` on the new record that points to the old one.
The old record stays unchanged. Search lists it after unreplaced results and gives the replacements' event ids
in `replaced_by`. Read a replacement with `event_ids`. `replacements_checked_from` and
`replacements_checked_through` give the range of time in which every story of the chronicle was checked for
replacements. Both are null if the check could not finish, for example because a story was deleted meanwhile.
They do not change `answer_complete`. The range is empty when `replacements_checked_through` is not later than
`replacements_checked_from`: for an answer without records, and when a keeper cannot yet vouch for the time
since `replacements_checked_from`.

Replacements are looked for from 60 s before the oldest listed record. With the default ingest window, keepers
refuse events more than 5 s behind or 30 s ahead of their clock, so a record written after its target has a time
at most 35 s, plus the difference between the keepers' clocks, before it. With the window off, or with larger
bounds, a replacement can have an earlier time and be missed.

The 3.10.0 server kept fields inside the record's text envelope. Use `context_recall` or search by `event_ids`
alone for those records. Filters on kind, actor, attributes or links exclude them even when an event id matches.

`context_remember` limits event fields to 64 bytes for kind, 256 bytes for actor, 64 attributes with keys of
1 to 256 bytes, and 16 links with types of 1 to 64 bytes. The encoded fields together can use at most 64 KiB.
A kind or link type starting with `chronolog.` is refused. The `trace_id` and `span_id` arguments become
searchable attributes of the same names and count toward the 64. If you also give one as an attribute, both
values must agree.

`context_remember` refuses a call with unknown arguments: nothing is stored, and the corrected call can use the
same `operation_id`. Put extra facts in `attributes`.

Write each link as `{type, event_id}`. The id is `{story, time, client_id, index}` and may include `chronicle`,
which defaults to the session's chronicle. The story must be nonempty and the time must be positive. Pass
`time`, `client_id` and `index` as decimal strings. The maximum is 2^32 - 1 for `index` and 2^64 - 1 for the
other two. Search includes `chronicle` in the ids it returns in `replaced_by`.

Use `kind="failure"` for a failure record. Set the `app`, `partition` and `error.type` attributes from what the
scheduler or program reported. Put the agent's proposed fix in the `fix` attribute. In the content, say what
ran, what happened and how you checked the fix. Set `error.type` to `out_of_memory`, `time_limit`,
`wrong_module`, `partition_limit`, `missing_file` or `other`. Optional attributes include `session_id`,
`campaign_id`, `workflow_id`, `task_id`, `slurm_job_id` and `git_commit`. The server does not enforce this
convention.

## Old tools and new tools

Version 3.x has no aliases for the old tool names. A client that calls an old name gets an unknown-tool error.

| Old tool | New tool | Change |
| --- | --- | --- |
| `start_chronolog` (`chronicle_name`, `story_name`) | `context_open` (`name`, `create=true`) | The chronicle is the server's `--chronicle`. `name` is the story. The result is a `session_handle`. `context_close`, `context_remember`, `context_recall`, `context_latest`, `context_reconcile`, and each `context_follow` subscription take it. `context_list` takes none. `context_status` and `context_checkpoint` may omit it. |
| `record_interaction` (`user_message`, `assistant_message`) | `context_remember` (`session_handle`, `operation_id`, `content`, ...) | One call stores one event. Each write needs its own `operation_id`. `stored` and `outcome` say whether the write is safe to rely on. |
| `retrieve_interaction` (`chronicle_name`, `story_name`, `start_time`, `end_time`) | `context_recall` (`session_handle`, `since`, `until`, ...) or `context_latest` (`n`) | Times are writer time, passed as strings: a decimal string of nanoseconds or RFC 3339. Results are paged JSON with `answer_complete`, not a text file. |
| `stop_chronolog` | `context_close` (`session_handle`) | Releases the story. The server keeps running; `instance_control` manages the deployment. |

The old text output file of `retrieve_interaction` has no 3.x counterpart. Write the paged results to a file in
the client if one is needed.

## Guarantees and their limits

These are the guarantees a client can rely on, and the cases where they do not hold.

**Completeness.** A recall result is complete (`answer_complete: true`) only when the keepers' frontier has passed
the end of the range. A latest result is complete when `selection_complete` is true, and its `answer_complete` has the
same value. The frontier trails the keepers' clocks by 5 to 16 s with the template (10 s chunks, 5 s late bound).
Until then, the result says `answer_complete: false`, and an event can appear in a later page. A page with neither
`end` nor `until` pins its range to the first page's frontier when that frontier is past 0, and the events it
delivers below that bound are final. The pin does not apply at frontier 0: the page returns
no events. It does not apply when `ingest_window_mode` is `off`: an omitted end is the current time, and those
events are not final. With `until="now"` the range runs past the frontier, so an event above the frontier can be
repeated in a later read.

**Writes.**
- With the keeper WAL on (`--wal`), `durable` means the event is on the keeper's disk. Without the WAL, a durable
  write returns `rejected` with "the keeper WAL is off". `durability="accepted"` returns `ram_only_may_vanish`, and a
  keeper crash can lose such an event.
- A write stamped outside the keeper's ingest window returns `rejected` (`CL_ERR_EVENT_TOO_LATE` or
  `CL_ERR_EVENT_TOO_EARLY`) and nothing is stored. The host clock must agree with the keeper clock within the window.
- A write whose outcome is unknown (a timeout, a crash, or an unanswered send) returns `unknown`. It becomes
  `absent` when the story's frontier passes the latest time the attempt could have stamped, and the write is not
  in the reply. `context_reconcile` gives that answer. Ops with no event time start their search at the frontier the
  server last saw, not at the host clock, so ABSENT can take 46 to 60 s after the reconcile starts.
- `resend_after_absent=true` resends an `absent` write under the same `operation_id`. Send it only after ABSENT.
- An op stays `unknown` for good only when no frontier can be read: `ingest_window_mode` is `off`, or the story has
  no roster. `context_status` lists those ids.

**Read-your-writes with the live tail.** The default (`live_tail_read` off, no `--live-tail`) returns an event
through recall or replay only after its chunk seals, which takes 5 to 16 s with the template. With `--live-tail`,
events in open chunks reach replays and `context_latest`, marked `answer_complete: false`. A replay can still miss
an acknowledged write for up to about 1 s, because the keeper's collection loop sleeps between passes. A write is
complete once the frontier passes it.

**Mode `off`.** When the keepers run with `ingest_window_mode` `off`, no frontier exists. Follow returns the verdict
`frontier_unavailable` and no events. Recall and latest still return events, with `answer_complete: false`.
Reconcile can give LANDED, never ABSENT. `context_status` reports mode `off` once a read has returned
`CL_ERR_FRONTIER_UNAVAILABLE`. Before any read it says `not yet known`.

**Restarts.**
- After a player restart, a story that nobody holds has no roster. Its frontier is 0 and follow stalls with the
  reason `no_roster` until someone acquires the story. Every context open acquires its story, so the gap lasts until
  the first `context_open` after the restart. A reader that is not an MCP server stays incomplete until it acquires
  the story.
- When a keeper and its grapher restart together, a completeness claim made just after the restart can omit events.
  The demo's full-restart step prints `FAIL known limit (keeper and grapher restarted together)`. It is a known limit of the deployment, not
  an MCP bug.
- A keeper that stops answering, or leaves its recording group, stalls follow and holds recall back. The result
  names it in `holding_back`.

**Outcomes of tasks.** A server with an identity that has opened the story `task.outcomes` keeps it until the server
stops, also after `context_close`, so nobody can destroy it before then. `context_open`, a task claim and a
`context_search` of all stories open it, and so does ending a task as `done` or `failed`. A server whose identity
another process holds cannot claim tasks and releases the story as any other.

**One connection per process.** The server connects once. After `instance_control down` or `detach`, the
server answers `unbound` and must be restarted before it connects again.

**Integer times from a model.** Pass `since` and `until` as strings. The published schema types them as strings.
A JSON integer above 2^53 is refused, because a JSON client may round it and a rounded bound can drop events from
a complete recall.

**Deployment limits.** One deployment per install tree and per work directory, with no named instances and no
attaching to another deployment. Nothing restarts a dead daemon unless an agent asks. Install trees on one host share
the template's ports, so `up` in a second work directory fails while the first one runs.

## Demos

The [failure memory demo](demo/failure_memory/README.md) compares agents
that can and cannot search shared ChronoLog memory while completing
simulated jobs.

The [copper melting point demo](demo/melting_point/README.md) lets three
agents share real LAMMPS runs and findings through ChronoLog.

`demo/agent_memory.py` runs on Linux against a local ChronoLog installation built with `--with-mcp`.
It uses the installed Python environment and runs without a model.

```bash
install="$HOME/chronolog-install/chronolog"
PATH="$install/bin:$PATH" "$install/venv/bin/python" -B \
  plugins/chrono-mcp/demo/agent_memory.py
```

The host must have no running ChronoLog daemons. The demo starts one keeper and one recording group
with WAL and live tail, then stops the deployment on exit. `--client-conf` defaults to the client
configuration generated by `chronolog-instance up` in the work directory.

With no `--work-dir`, the demo creates a fresh temporary directory, copies only `bin`, `lib`, `tools`,
and the two default configuration templates from the install, and prints the directory at start. When
the install has `venv/`, the scratch directory's `venv` is a symlink to that install venv, so
`bin/chronolog-mcp` can load the MCP packages. It does not copy generated configs, lifecycle records,
pid files, WAL, archives, logs, or monitor state; the install is left untouched. The scratch directory
is removed after a successful cleanup and kept if cleanup cannot acquire the deployment's
`instance.lock`. Removing the scratch directory unlinks the `venv` symlink and leaves the install
venv in place. An explicit `--work-dir` uses the given directory and its contents.

Unless the caller indicates it already holds the daemon lock, the demo waits up to 7200 seconds for
`/tmp/chronolog-daemons.lock` and holds it while daemons run. Set `DAEMONS_LOCK=` when the caller
already holds that lock; alternatively, `DAEMONS_LOCK=/path/to/lock` or `--daemon-lock /path/to/lock`
selects another lock path. To hold the default lock externally:

```bash
PATH="$install/bin:$PATH" flock -w 7200 /tmp/chronolog-daemons.lock \
  env DAEMONS_LOCK= "$install/venv/bin/python" -B \
  plugins/chrono-mcp/demo/agent_memory.py
```

`--daemon-lock ""` also skips the demo's lock acquisition for callers that already hold a daemon lock.

The planner stores five decisions and the observer checks a complete recall and a time window.
Each receipt must name the recalled event, and the text must match. The demo uses the full event ids from the
first complete recall to check the window, the full deployment restart, and recovery after the keeper restarts.

`since` and `until` are strings: a decimal string of int64 nanoseconds (the form a
receipt's `time` uses), or RFC 3339. `until` also takes `"now"`. A JSON integer above 2^53 is refused.

The last line is `PASS agent-memory` or `FAIL <reason>`. `FAIL known limit (keeper and grapher restarted together)` means the recall
after a full restart claimed completeness but omitted events. This can happen when the keeper and
grapher restart together and the grapher loses its in-memory frontier.

`demo/clio_memory.sh` runs the same deployment by hand through two headless Clio-coder sessions.
It is not part of CI; `demo/clio_memory_offline.sh` checks the script against stub tools, with no deployment
and no model, and CTest runs that as `Unit_ChronoMCP_ClioMemoryOffline`. The caller sets `CLIO_PROVIDER_URL` and `CLIO_MODEL`; if either is missing,
the script exits before it copies an install or starts a daemon. `clio-coder` is taken from
`PATH` or `~/.local/bin`. The model server is not started by the script.

If the server needs a key, set `CLIO_API_KEY_ENV` to the name of an exported variable that holds it,
not to the key itself. The scratch settings get only that name, as `auth.apiKeyEnvVar`, and neither
`chronolog-instance` nor the MCP server receives the variable. The script exits before deploying if
the name is not a variable name, or the variable is unset, unexported, or empty. With
`CLIO_API_KEY_ENV` unset the target sends `Authorization: Bearer` with no token, because Unsloth
Studio rejects the placeholder token clio-coder would otherwise send. The settings also cap a reply
at `maxTokens: 4096`, because a request for the 131072 tokens clio-coder asks for by default got no
completion. `CLIO_CODER_CONFIG_DIR`, `CLIO_CODER_DATA_DIR`, `CLIO_CODER_STATE_DIR`, and
`CLIO_CODER_CACHE_DIR` are cleared, so settings and transcripts stay in the run's own directory.

The demo registers the ChronoLog server with `actionClass: read` as a workaround. Contained yolo
admits `read` with no safety judge, while `execute` waits for one, and `mcp.yaml` rejects `write`.
The label is wrong for `context_remember`, which writes, and for `instance_control`, which runs
`chronolog-instance up`, `down`, and `restart-keeper`. Both sessions therefore pass `--allow-tools`
with only the gateway, `context_open`, `context_remember`, and `context_recall`. Use this class on
scratch deployments only; where the safety judge works, class the server `execute`.

Each run copies both sessions' terminal JSONL and nested transcripts, after the deployment stops,
into a new `run-*` directory under `--keep-sessions DIR` and prints its path. Without that flag the
directory is `<work-dir>/clio-sessions`. A run with neither `--keep-sessions` nor `--work-dir` uses a
scratch work directory that is removed, so it keeps no transcripts.

```bash
CLIO_PROVIDER_URL='http://HOST:PORT/v1' CLIO_MODEL='MODEL' \
  plugins/chrono-mcp/demo/clio_memory.sh --keep-sessions ./clio-sessions
```

The host must have no running ChronoLog daemons. The scratch work directory, daemon lock, and stop
behavior match `agent_memory.py`: an empty `DAEMONS_LOCK` means the caller already holds the lock.
The script deploys one keeper and one recording group with WAL and live tail, then registers
`bin/chronolog-mcp` with `CHRONOLOG_MCP_IDENTITY=clio/main` and `CHRONOLOG_CHRONICLE=agent-memory`.
Session 1 remembers three facts. Session 2 is a new process and only recalls, passing
`until` 1 ns past the last receipt. The script computes it as an RFC 3339 string with nine fractional digits,
because the published schema types `until` as a string and a JSON integer above 2^53 is refused. The script repeats that session until its recall has
`answer_complete` true. A new attempt starts only while the generated keeper chunk duration,
the late bound, and 5 seconds have not passed; each attempt keeps the normal session timeout.
The script prints the wait, the budget, and the number of attempts.

The checker reads both sessions' tool-result ledgers. Session 1 must store `clio-memory-1`,
`clio-memory-2`, and `clio-memory-3` durably, with distinct ids of the form
`{story, time, client_id, index}`. Session 2 must have one complete recall of those three texts.
The receipt ids must match the recalled ids, and the recalled texts must match the three facts.
The last line is `PASS clio-memory` or `FAIL <reason>`.
The deployment is stopped on every exit. Ctrl-C, SIGTERM, or SIGHUP, including during the stop,
lets the stop run to completion and ends with `FAIL` and the signal name. Ctrl-C during the
deploy takes effect when `chronolog-instance up` returns.

## Documentation

- Server reference for the release: [docs/versioned_docs/version-3.12.0/plugins/chrono-mcp.md](../../docs/versioned_docs/version-3.12.0/plugins/chrono-mcp.md)
- Agent skill: `skills/chronolog/SKILL.md`
