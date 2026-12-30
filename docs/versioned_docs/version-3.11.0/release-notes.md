---
title: "Release notes"
---

# ChronoLog 3.11.0

3.11.0 lets an event carry a kind, an actor, attributes and links, written and read from C++ and
Python. Replay and tail can filter events. See [Upgrade](#upgrade) before upgrading a deployment.

## Events carry fields

`StoryHandle::append_event(record, fields, options)` writes an event with its fields, Accepted or
Durable, and returns the timestamp and index that identify it, so a later event can link to it.
`Event::fields()` reads them back through `ReplayStory`, `TailStory` and `playback`. In Python,
`StoryHandle.append_event` takes `kind`, `actor`, `attributes` and `links`, `Event` has methods of
those names, and `Client.client_id()` is new. `actor` is what the writer says it is and is not
checked.

The fields are kept in the keeper WAL and in the archive. An archive file gets a sixth member,
`eventFields`, only when one of its events has fields; files of plain events keep their layout.
`log_event` and `append_event(record)` are unchanged.

See [Event Fields (C++)](client/cpp/api.md#event-fields),
[Event Fields (Python)](client/python/api.md#event-fields),
[HDF5 Archive](user-guide/architecture/hdf5-archive.md#events-in-a-file) and
[Keeper WAL](user-guide/architecture/keeper-wal.md).

## Filtered reads

C++ and Python can filter replay and tail by event fields or event identity. Use `FindLinksTo`
to look up direct replacements. For replay and link lookup, an empty result means no match in
the requested range only when the status is `CL_SUCCESS` and `complete_through` has reached `end`.
An empty tail page can advance. Always resume from the returned position. See [C++](client/cpp/api.md#eventpredicate),
[Python](client/python/api.md#event-predicate) and
[Filtered read limits](user-guide/architecture/on-demand-tail-read.md#filtered-read-limits).

## Open a story only if it exists

`AcquireExistingStory`, in C++ and Python, opens a story as `AcquireStory` does, but returns
`CL_ERR_NOT_EXIST` and creates nothing when the chronicle or the story does not exist.

## Archive reads start at once

A replay or tail that needs the archive no longer waits up to a second for its read to start (median
0.2 ms from queueing to the start of the read on an idle player, Debug build).

## MCP writes

`context_remember` now refuses a call with unknown arguments: the verdict is `invalid_argument` and nothing is
stored. 3.10.0 stored the record without them. Put extra facts in `attributes`.

## MCP reads

A subscription of `context_follow` may hold `session_handle` and `from` only; other fields are refused with
`invalid_argument`. 3.10.0 ignored them, so a client that passed its token as `next_follow_token` instead of `from`
began at the frontier on every call, as with `"now"`, and missed events with an earlier time. Each page now has
`followed_from`, the position where the wait began, and the tool description explains `from`.

`context_recall` takes `start="beginning"`, which reads like an omitted `start`.

## MCP server on `mcp` 2.x

`chronolog-mcp` now uses version 2 of the `mcp` package (2.3.0 in the install; 3.10.0 used 1.26.0). It still
needs Python 3.10 or later. The move does not change the tools, their arguments or their results. The server
now also accepts MCP protocol 2026-07-28, and clients that use 2024-11-05 to 2025-11-25 still work. Over
HTTP, requests of any size are still accepted.

Differences you may notice:

- The server needs about half a second longer to start.
- Over stdio, closing the server's input cancels calls that are still running, and they get error -32000.
  3.10.0 ran them to the end but lost their answers.
- Over HTTP, requests that are still running when the server is told to stop are cancelled within about a
  second.
- A request that the client cancelled gets no answer, except over HTTP with a protocol before 2026-07-28,
  where it gets error -32800. 3.10.0 answered with error 0.
- A protocol method that the server does not know gets error -32601 (method not found). 3.10.0 answered
  with -32602.

`tools/deploy/local_single_user_deploy.sh -i --with-mcp` installs the new server. A plain `-i` over an
existing install keeps the old one.

## Upgrade

3.11.0 uses client protocol 9 for event fields and for filters in replay and tail requests. The visor
rejects older clients at `Connect` with `CL_ERR_PROTOCOL_VERSION_MISMATCH`.

Upgrade the visor, keepers, graphers, players and clients together. Rebuild C++ applications and
install the Python client built with the servers. Downgrades are unsupported because older releases
cannot preserve event fields or read an archive file that contains them. 3.11.0 can read archives
and WALs written by 3.10.0.
