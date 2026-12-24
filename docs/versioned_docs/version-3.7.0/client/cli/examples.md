---
sidebar_position: 3
title: "Examples"
---

# CLI Examples

## 1. Interactive Session

From the ChronoLog installation directory, start the CLI with the installed client configuration.

```bash
tools/cli/chrono-client-cli -c conf/default-chrono-client-conf.json
```

Once the REPL is running, enter commands one at a time:

```
-c my_chronicle
-l -c
-a -s my_chronicle my_story
-w This is event 1
-w This is event 2
-q -s my_chronicle my_story
-l -s my_chronicle
-d -s my_chronicle my_story
-d -c my_chronicle
-disconnect
```

Each command prints a status message confirming the result. Use this mode when exploring a deployment or debugging Story state.

## 2. Scripted Workload

Save the same commands to a plain text file (`scripted_workload.txt`):

```text
-c my_chronicle
-a -s my_chronicle my_story
-w Event 1
-w Event 2
-w Event 3
-q -s my_chronicle my_story
-d -s my_chronicle my_story
-d -c my_chronicle
-disconnect
```

From the ChronoLog installation directory, pipe the file into the CLI.

```bash
tools/cli/chrono-client-cli -c conf/default-chrono-client-conf.json < scripted_workload.txt
```

Scripted runs are suitable for CI pipelines, synthetic workload generation, and automated integration testing.

## 3. Tail-Reading Recent Events

Use `-p` to play back the most recent $N$ Events of the acquired Story straight from ChronoKeeper memory.

Because `-p` reads the Story you already hold, it takes only a count:

```
-c my_chronicle
-a -s my_chronicle my_story
-w event one
-w event two
-w event three
```

Let the keeper partial chunk seal before entering `-p 2`. Output lists the newest Events in ascending order:

```text
Playback returned 2 event(s) of the last 2 requested
{Event: 1787092834174918027:9151315546987656785:1881171567:event two}
{Event: 1787092834175021654:9151315546987656785:1881171569:event three}
```

Two behaviours are worth knowing when you use this interactively:

- **Events are not immediately visible.** By default, playback reads sealed keeper partial chunks. With the shipped settings a chunk becomes eligible to seal 25 s after its time range starts. Wait for it to seal, or enable the keeper's `live_tail_read` to read events from open chunks.
- **Asking for more than exists is fine.** `-p 100` against a Story holding 8 retained Events returns all 8 and reports a complete result — it is not an error, and not a partial result.

On `CL_ERR_PARTIAL_RESULT`, the CLI prints what it retrieved and adds a note with the status.

## 4. Replaying Events

Use `-r` to replay events from an acquired Story over a time range `[start, end)`:

```
-a -s my_chronicle my_story
-r my_chronicle my_story 1 2000000000000000000
```

On success, events are printed to stdout in chronological order. A zero, non-numeric or out-of-range timestamp exits the whole CLI without `-disconnect`. Pair `-r` with `-w` in an interactive session to verify writes end-to-end.
