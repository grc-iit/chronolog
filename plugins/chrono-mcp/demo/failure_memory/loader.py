"""Write the demo's background records through MCP and log their receipts."""

import argparse
from collections import defaultdict
from contextlib import ExitStack, contextmanager
import json
import os
from pathlib import Path
import sys
import time

from . import background


def halves(seed, count):
    rows = list(background.records(seed, count))
    cut = (len(rows) + 1) // 2
    return rows[:cut], rows[cut:]


def open_writer(server, story):
    reply = server.call("context_open", name=story, create=True)
    if reply.get("verdict") != "open":
        raise RuntimeError(f"could not open {story}: {reply.get('message') or reply}")
    return reply["session_handle"]


def prepare(row, chronicle, identity, receipts):
    actor = "agent-context/v1:" + json.dumps([identity, "self"], separators=(",", ":"))
    record = dict(row, chronicle=chronicle, actor=actor)
    operation = record.pop("replaces_operation_id", None)
    if operation is not None:
        if operation not in receipts:
            raise RuntimeError(f"{row['operation_id']} replaces {operation}, which has no acknowledged receipt")
        link = {"type": "replaces", "event_id": dict(receipts[operation], chronicle=chronicle)}
        record["links"] = [*row["links"], link]
    return record


def load(rows, chronicle, path, writer):
    """Keep one write in flight per story and record each acknowledgement as it arrives."""
    by_story = defaultdict(list)
    for row in rows:
        by_story[row["story"]].append(row)

    receipts = {}
    if path.exists():
        with path.open(encoding="utf-8") as previous:
            for line in previous:
                entry = json.loads(line)
                if entry["record"]["chronicle"] != chronicle:
                    raise RuntimeError(f"loader log belongs to another chronicle: {path}")
                receipts[entry["record"]["operation_id"]] = entry["receipt"]

    with ExitStack() as stack, path.open("a", encoding="utf-8") as log:
        writers = []
        for story, story_rows in by_story.items():
            identity = f"sim-notes-{story}"
            server = stack.enter_context(writer(story, identity))
            writers.append((server, identity, open_writer(server, story), iter(story_rows)))

        while writers:
            pending = []
            active = []
            failure = None
            for server, identity, handle, story_rows in writers:
                row = next(story_rows, None)
                if row is None:
                    continue
                active.append((server, identity, handle, story_rows))
                try:
                    record = prepare(row, chronicle, identity, receipts)
                    args = {key: record[key] for key in ("operation_id", "content", "kind", "attributes", "links")}
                    request = server.begin("context_remember", session_handle=handle, **args)
                    pending.append((server, request, record))
                except (OSError, ValueError, RuntimeError) as error:
                    failure = RuntimeError(f"{row['operation_id']}: {error}")
                    break
            for server, request, record in pending:
                operation = record["operation_id"]
                try:
                    reply = server.finish(request, "context_remember", time.monotonic() + server.timeout)
                    acknowledged = time.time_ns()
                    receipt = reply.get("receipt")
                    if not (reply.get("original_ack_received") is True and reply.get("stored") == "durable"
                            and receipt and receipt.get("story") == record["story"]
                            and all(receipt.get(key) is not None for key in ("time", "client_id", "index"))):
                        detail = reply.get("message") or reply.get("verdict") or ""
                        raise RuntimeError(f"write was not acknowledged: {reply.get('stored')}: {detail}")
                    receipts[operation] = receipt
                    entry = {"record": record, "receipt": receipt, "acknowledged_at_ns": acknowledged}
                    log.write(json.dumps(entry) + "\n")
                    log.flush()
                except (OSError, ValueError, AssertionError, RuntimeError, EOFError) as error:
                    failure = failure or RuntimeError(f"{operation}: {error}")
            if failure is not None:
                raise failure
            writers = active


@contextmanager
def mcp_server(install, work, chronicle, identity, label):
    from mcp_probe import Mcp

    command = [
        install / "bin/chronolog-mcp", "--transport", "stdio", "--work-dir", work,
        "--client-conf", work / "conf/chrono-client-conf.json",
        "--chronicle", chronicle, "--identity", identity,
    ]
    server = Mcp(command, os.environ.copy(), work, label, 30)
    try:
        server.initialize()
        yield server
    finally:
        server.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--install", type=Path, required=True)
    parser.add_argument("--work", type=Path, required=True)
    parser.add_argument("--chronicle", required=True)
    parser.add_argument("--log", type=Path, required=True)
    parser.add_argument("--seed", type=int, required=True)
    parser.add_argument("--count", type=int, required=True)
    parser.add_argument("--phase", type=int, choices=(1, 2), required=True)
    args = parser.parse_args()

    def writer(story, identity):
        label = f"{args.chronicle}-{args.phase}-{story}"
        return mcp_server(args.install, args.work, args.chronicle, identity, label)

    rows = halves(args.seed, args.count)[args.phase - 1]
    began = time.monotonic()
    try:
        load(rows, args.chronicle, args.log, writer)
    except KeyboardInterrupt:
        print(f"Loader phase {args.phase} interrupted.", file=sys.stderr, flush=True)
        return 130
    except (OSError, ValueError, AssertionError, RuntimeError, EOFError) as error:
        print(f"Loader phase {args.phase}: {error}", file=sys.stderr, flush=True)
        return 1
    print(f"Loader phase {args.phase} acknowledged {len(rows)} records in {time.monotonic() - began:.2f}s", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
