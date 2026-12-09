---
title: "Release notes"
---

# ChronoLog 3.8.0

## Events outside the ingest window are refused

A ChronoKeeper now refuses an event whose timestamp is more than `ingest_late_bound_secs` (5 s) behind
its clock, with `CL_ERR_EVENT_TOO_LATE` (-14), or more than `ingest_early_bound_secs` (30 s) ahead of
it, with `CL_ERR_EVENT_TOO_EARLY` (-15). The refused attempt stores nothing and the client does not retry. This covers
accepted and durable writes; for a retried durable write, see the error codes page. Up to 3.7.0 a late event got `CL_SUCCESS` and could be dropped or put in
a recovery chunk.

Keepers also seal a chunk once no older event can still arrive: about 15 s after the chunk starts with
the template, instead of 25 s. A released story stays on its keepers for about 35 s.

Before upgrading:

- Synchronize the clocks of all service and client hosts. A client more than 5 s behind a keeper has
  every event refused. `deploy_cluster.sh --start` warns about unsynchronized hosts.
- Handle -14 and -15 where your application checks write results.
- Review settings that depend on `acceptance_window_secs` on the keeper: with `reject` it no longer
  decides when a keeper chunk seals, and is only the minimum time a stopped story's pipeline is kept.

The default applies to configurations without the new keys. Set `ingest_window_mode` to `off` in
`chrono_keeper.DataStoreInternals` to keep the 3.7.0 behaviour.

See [Ingest Window](user-guide/architecture/chronokeeper.md#ingest-window) and
[the error codes](client/cpp/error-codes.md#ingest-window-codes).

## Keepers report a sealed frontier

Each reply to a replay range fetch now carries `final_below`: every event of the story in the fetched
range below it, that the keeper holds or will hold, is in the reply or already visible in the archive.
It never decreases while the keeper runs, keeps rising after the story is released, and is 0 when the
keeper makes no claim. A reply cut short by the fetch's event limit keeps the value, and its claim
covers only events up to the last one it served, in event order. The reply also carries
`frontier_state`: `claim`, or why there is none (`mode_off` for `ingest_window_mode` `off`,
`restart_gate` for the restart gate after a keeper starts, `none` otherwise). It is not a durability
promise: a keeper crash still loses accepted events of chunks ChronoGrapher has not confirmed.
ChronoPlayer does not use the values yet.

With the WAL on, a keeper also saves its admission floor in `<wal dir>/admission_floor` about once a
second, and a restarted keeper admits nothing below it, even with its clock stepped back.

The two fields change the `story_range_fetch` reply, so upgrade keepers and players together.

See [Sealed Frontier](user-guide/architecture/chronokeeper.md#sealed-frontier) and
[Floor reservation](user-guide/architecture/keeper-wal.md#floor-reservation).
