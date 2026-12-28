---
title: "Release notes"
---

# ChronoLog 3.10.0

3.10.0 adds a 3.x MCP server for agent memory with `chronolog-instance` to run a local
deployment, replay of events in a keeper's open chunks (with `live_tail_read`, off by default),
reader query ports chosen at bind time, and Python client calls that release the GIL. Client
protocol 7 and the stored formats do not change. See [Upgrade](#upgrade) before upgrading a
deployment.

## Replay reads open keeper chunks

With `live_tail_read` enabled on a keeper, C++ `ReplayStory` and Python
`ReplayStory` and `ReplayStoryInfo` can return events from its open chunks.
An acknowledged event can take up to about 1 s to reach an open chunk at the
keeper's next collection pass. Replay can then read the event before the chunk seals.
Open events leave `complete_through` unchanged. `TailStory` continues to read
sealed chunks. See [ReplayInfo](client/cpp/api.md#replayinfo) and
[Story Tail](client/cpp/api.md#story-tail).

## Python client calls release the GIL

Other Python threads can run while blocking client calls wait.
`Event.log_record_bytes()` returns the raw payload, including embedded NULs
and invalid UTF-8. An acquired `StoryHandle` keeps its `Client` alive. Calls
through a handle ended by `ReleaseStory` or `Disconnect` raise
`StoryReleasedError`. A native release or disconnect with an uncertain outcome
can also end handles. `DestroyStory` leaves their lifetime to `ReleaseStory`
and `Disconnect`.

A handle lock timeout returns `CL_ERR_DEADLINE_EXCEEDED`. The one-argument
`log_event` returns 0 and `append_event` returns an `AppendResult` with outcome
`NotSubmitted` and status `CL_ERR_DEADLINE_EXCEEDED`. `AcquireStory`,
`ReleaseStory`, `DestroyStory` and `Disconnect` can also return
`CL_ERR_DEADLINE_EXCEEDED` while waiting for the lock. See
[Python StoryHandle](client/python/api.md#storyhandle-class).

## Reader query ports can be chosen at bind time

Reader clients use port `0` for `ClientQueryService` by default. The operating system chooses an
available port when the client binds, and the client advertises that bound port for replay and tail
responses. A fixed port still works. This allows several reader processes to run on one host without
choosing a different port for each. Writer mode is unchanged.

If the query service cannot bind or start, `Connect()`, `ReplayStory` and `TailStory` return
`CL_ERR_QUERY_SERVICE_UNAVAILABLE` (`-32`) instead of crashing or returning an unrelated error. The
log names the requested address and the failing Margo call.

Readers use an ephemeral port by default. Sites with a firewall can configure a fixed port or open
the ephemeral range defined on Linux by `net.ipv4.ip_local_port_range` (`sysctl
net.ipv4.ip_local_port_range`). A third concurrent replay or tail can return `CL_ERR_RPC_CAPACITY`
(`-24`); retry after a short delay. The query was not run, and nothing is written to the output.

See [`ClientQueryService`](user-guide/configuration/client-configuration.md#clientqueryservice) and
[Client Error Codes](client/cpp/error-codes.md#client-error-codes).

## An MCP server lets agents write and read memory in ChronoLog

`chronolog-mcp` ships in 3.10.0 as a Python MCP server in `plugins/chrono-mcp` for clients such as
Claude Code, Codex and Antigravity. A memory is one event in a story, durable by default. A context
is an open session on one story. The server runs over stdio (the default) or streamable HTTP. To install
it, run `tools/deploy/local_single_user_deploy.sh -b`, then
`tools/deploy/local_single_user_deploy.sh -i --with-mcp` (or set `CHRONOLOG_MCP=1`). This needs `uv`,
Python 3.10 or later and network access, and writes the launcher to `bin/chronolog-mcp` in the
install tree. Register that launcher with your client, and set `CHRONOLOG_MCP_IDENTITY` if the agent
needs writable memory contexts or checkpoint resume.

The server has ten context tools, `context_open`, `context_close`, `context_list`, `context_status`,
`context_remember`, `context_recall`, `context_latest`, `context_follow`, `context_reconcile` and
`context_checkpoint`, and two instance tools, `instance_list` and `instance_control`. The 2.x tool
names `start_chronolog`, `record_interaction`, `retrieve_interaction` and `stop_chronolog` have no
aliases, so a client that calls one gets an unknown-tool error. Pass the `session_handle` from
`context_open` to `context_close`, `context_remember`, `context_recall`, `context_latest`,
`context_reconcile` and each `context_follow` subscription. `context_list` takes none.
`context_status` and `context_checkpoint` may omit it. Give each write its own `operation_id`
and reuse it on retry. `context_open` with a `checkpoint_id` is refused with `invalid_argument` while
the same context is open in that server; close it first.

See [Install](plugins/chrono-mcp.md#install),
[Client configuration](plugins/chrono-mcp.md#client-configuration-claude-code-codex-antigravity),
[Tools](plugins/chrono-mcp.md#tools) and
[Old tools and new tools](plugins/chrono-mcp.md#old-tools-and-new-tools).

## MCP results say whether a write is stored and a read is complete

`context_remember` returns `stored`: `durable`, `ram_only_may_vanish`, `rejected` or `unknown`. The
default, `durability="durable"`, needs the keeper WAL and is `rejected` without it.
`durability="accepted"` returns `ram_only_may_vanish` for a write that a keeper crash can lose. For
an `unknown` write, `context_reconcile` answers LANDED, ABSENT or UNKNOWN. A retried `operation_id`
that the recovery state recorded against another deployment (another work directory, or the same one
after `deploy_local.sh --clean`) returns `conflict` and writes nothing.

Read results carry `answer_complete`, and `holding_back` names what holds an answer back. With
`ingest_window_mode` `off`, `context_follow` returns the verdict `frontier_unavailable` and no
events, `context_recall` and `context_latest` return events with `answer_complete` false and the
reason `mode_off`, and `context_reconcile` never answers ABSENT.

`since` and `until` are event times, passed as strings: a decimal string of nanoseconds (the form a
write receipt's `time` has) or an RFC 3339 string with a timezone. `until="now"` reads past the point
up to which the answer can be complete. `start`, `end` and `before` take the `at` token of a returned
event. A JSON integer above 2^53 is refused, because a JSON client may round it.

See [Tools](plugins/chrono-mcp.md#tools) and
[Guarantees and their limits](plugins/chrono-mcp.md#guarantees-and-their-limits).

## `chronolog-instance` starts and stops a local deployment

The install tree has a new command, `bin/chronolog-instance`, with `up`, `status`, `down` and
`restart-keeper`. It prints one JSON object for each command, and `down` refuses while MCP servers
are attached unless you pass `--force`. `up` starts one keeper and one recording group unless `-k` or
`-r` says otherwise, and turns on the WAL and the live tail only with `--wal` and `--live-tail` (or
`WAL_ENABLED=1` and `LIVE_TAIL=1`). `instance_control action="up"` runs the same command with both on
by default.

See [Run](plugins/chrono-mcp.md#run).

## Limits of the MCP server

- A server process connects once. After `instance_control` with `down` or `detach`, restart the
  server before it connects again.
- There is one deployment for each install tree and work directory, and nothing restarts a dead
  daemon unless an agent or a user asks.
- After a player restart, a story that nobody holds has no roster, and its reads stay incomplete
  until a context opens it.
- After a keeper and its grapher restart together, a read can report itself complete and omit events.

See [Guarantees and their limits](plugins/chrono-mcp.md#guarantees-and-their-limits).

## Upgrade

Upgrade the visor, keepers, graphers, players and clients together, and install the Python client
built with them. `CLIENT_PROTOCOL_VERSION` stays 7.

3.10.0 changes the default reader query port and adds `CL_ERR_QUERY_SERVICE_UNAVAILABLE` (`-32`). A
client configuration that still sets `service_base_port` to `5557` keeps using that port. A client
that loads the shipped default, or that omits the port, now binds an ephemeral port. If a firewall
sits between readers and ChronoPlayer, either open the ephemeral range or set a fixed query port and
allow it. Client code that treated a failed reader `Connect` as `CL_ERR_UNKNOWN` now sees `-32` when
the query service cannot bind or start.

The internal `story_range_fetch` request between ChronoPlayer and ChronoKeeper now carries
`include_open`, so a player and its keepers must run the same version. To enable live replay, set
`live_tail_read` on the keepers, or start a local deployment with `deploy_local.sh --live-tail`
(`LIVE_TAIL=1` also works). The template defaults to off. In Python, acquire the story again before
using it through a handle ended by `ReleaseStory` or `Disconnect`.

To upgrade a 2.x MCP client configuration, register the installed `chronolog-mcp` launcher and
replace calls to the old tools using [Old tools and new tools](plugins/chrono-mcp.md#old-tools-and-new-tools).
