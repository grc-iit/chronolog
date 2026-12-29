#!/usr/bin/python3
"""Run the failure memory demo with each agent's MCP server in a container of its own.

Only the MCP servers of the agents run in containers. The program that drives the agents, the simulated scheduler and
the model run on this host. No container needs a route to the model.

The cluster is the seven containers of docker/local_distributed_ci.sh: ChronoVisor on c1, keepers on c2 and c3,
graphers on c4 and c5, players on c6 and c7. The MCP servers of the agents run on c4 (A), c5 (B) and c1 (C), none of
them beside a keeper or a player. The loader's MCP servers run on c7. Each server keeps its state in its own container,
in a directory of its run.

Run everything from one checkout, whose directory name becomes the compose project's name. The first command opens a
shell that holds the daemon lock until the last one leaves it. IMAGE is a base image with the build dependencies;
without -i the cluster script takes its default. The rm removes the compose file that the cluster script leaves:

    flock -w 7200 /tmp/chronolog-daemons.lock bash
    docker/local_distributed_ci.sh --keep -i IMAGE
    docker exec --user grc-iit chronolog-c1 bash -c '
        cd ~/chronolog-repo && . ~/spack/share/spack/setup-env.sh && spack env activate -p . &&
        pip3 install --user --break-system-packages uv && export OMP_NUM_THREADS=4 &&
        tools/deploy/local_single_user_deploy.sh -b -t Debug -I ~/failure-memory-install &&
        tools/deploy/local_single_user_deploy.sh -i -t Debug -I ~/failure-memory-install --with-mcp'
    uv sync --frozen --project plugins/chrono-mcp
    plugins/chrono-mcp/demo/failure_memory/distributed.py
    docker compose -f dynamic-compose.local-ci.yaml down -v
    rm dynamic-compose.local-ci.yaml
    exit

The cluster script builds Release, which leaves out the log lines that name the player and the keepers of a read.
This script starts a deployment of the Debug build and stops it on every way out. It leaves the containers up.

The options for the model and the runs are those of demo.py. With --serve or --model-url they have the same defaults,
five runs per arm among them. Without a model the script plays the agents, in one run per arm unless --runs is given.
All runs use the same deployment. Each has its own chronicle, and its MCP servers are gone before the next run starts.

Every run must pass these checks, whatever the model does:
  - Each agent's MCP server ran on its assigned host.
  - One keeper logged each record that A stored as durable.
  - Acknowledged records read back as sent, and each extra record matches a different unanswered write.
  - No search said that its answer is complete when a matching record was missing.
At least one pair of runs must count too, by the rule of demo.py.
What the agents did is a result: the table shows it, and the lines below the table say how many searches B and C made,
how many of A's failures these returned, and which player and keepers answered B's first one if the logs show it. A run
without a search is no error. The scripted model does the same in every run, so there the script also demands that all
jobs are completed, that no known failure is repeated with search, that B and C find all three failures of A, and that
the logs show B's records coming from a keeper and from the archive.
"""

import argparse
import base64
from collections import Counter
from contextlib import contextmanager
import json
import os
from pathlib import Path
import re
import reprlib
import signal
import subprocess
import sys
import tempfile
import time

HERE = Path(__file__).resolve().parent
if __package__ in (None, ""):
    sys.dont_write_bytecode = True
    sys.path.insert(0, str(HERE.parent))

from failure_memory import demo
from failure_memory.audit import StoredRecord, load_records
from failure_memory.background import DEFAULT_COUNT


HOME = "/home/grc-iit"  # on the volume that all containers share, as nodes of a cluster share a file system
ROLES = {"visor": ["c1"], "keeper": ["c2", "c3"], "grapher": ["c4", "c5"], "player": ["c6", "c7"]}
HOSTS = sorted(host for hosts in ROLES.values() for host in hosts)
AGENTS = {"A": "c4", "B": "c5", "C": "c1"}
READER = "c7"  # runs the loader's MCP servers and reads the fields back, and runs no agent's MCP server
ARCHIVE_WAIT = 240
READ_WAIT = 60  # seconds until a read must cover the newest records. It trails them by 5 to 16.
ANSWER_WAIT = 30  # seconds that the cleanup waits for one container
FIELDS = ("kind", "actor", "attributes", "links", "content", "content_type")
SEARCH_HOUR = 3600 * 10**9  # context_search reads the newest hour first, then four times as much each time

DURABLE = re.compile(r"Recording durable event: Chronicle=([^,]*), Story=(.*), storyId=(\d+), time=(\d+), "
                     r"clientId=(\d+), index=(\d+)")
FREED = re.compile(r"freeing StoryId=(\d+) chunk (\d+)-(\d+) ")
FETCH = re.compile(r"story_range_fetch StoryId=(\d+) (\d+)-(\d+) [^>\n]*-> (\d+) confirmed, (\d+) unconfirmed")
QUERY = re.compile(r"\] query_id \d+ story_id (\d+) range (\d+)-(\d+) keepers \d+ hot_boundary (\d+) hot_events (\d+) ")
ARCHIVED = re.compile(r"Inserted a StoryChunk with ([\d,]+) events (\S+) range ([\d,]+)-([\d,]+) into list")

# Runs one identity's server in its container. The hostname comes from the process that becomes the server.
SERVER = """#!/bin/bash
# The runner and the loader start this on the host. The identity is the last argument.
identity="${{!#}}"
case "$identity" in
{cases}
    *) echo "no container for identity $identity" >&2; exit 2 ;;
esac
state="{local}/state/${{{tag}:?names the run}}"
exec docker exec --interactive --user grc-iit --env "CHRONOLOG_HOME=$state" "chronolog-$host" \\
    bash -c 'echo "$0 $(hostname)" >> {run}/servers && exec {install}/bin/chronolog-mcp "$@"' \\
    "$identity" "$@" --client-conf {run}/conf/default-chrono-client-conf.json --work-dir {local}
"""

WRITE_FILES = """
import json, pathlib, sys
for name, text in json.load(sys.stdin).items():
    path = pathlib.Path(sys.argv[1], name)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text)
"""

READ_EVENTS = """
import json, sys, time
import py_chronolog_client as chronolog
from chronomcp.backend import Event, EventKey, Fields, Link
from chronomcp.envelope import decode
conf = json.load(open(sys.argv[1]))["chrono_client"]
def rpc(name):
    block = conf[name]["rpc"]
    return (block["protocol_conf"], block["service_ip"], block["service_base_port"], block["service_provider_id"])
client = chronolog.Client(chronolog.ClientPortalServiceConf(*rpc("VisorClientPortalService")),
                          chronolog.ClientQueryServiceConf(*rpc("ClientQueryService")))
if int(client.Connect()) != 0:
    sys.exit("Connect failed")
chronicle, start, end = sys.argv[2], 0, int(sys.argv[3])
status, stories = client.ShowStories(chronicle)
if int(status) != 0:
    sys.exit(f"ShowStories returned {int(status)}")
rows, gaps, limit = [], [], time.monotonic() + float(sys.argv[4])
for story in stories:
    status, handle = client.AcquireStory(chronicle, story)
    if int(status) != 0:
        sys.exit(f"AcquireStory returned {int(status)}")
    # Wait for the replay frontier to cover the full interval.
    while True:
        status, events, through, holding_back = client.ReplayStoryInfo(chronicle, story, start, end)
        covered = int(status) == 0 and through >= end
        if covered or time.monotonic() > limit:
            break
        time.sleep(float(sys.argv[5]))
    if not covered:
        behind = ", ".join(f"{keeper or 'the archive'} ({reason})" for keeper, reason in holding_back) or "nobody"
        gaps.append(f"the read of {story} returned {int(status)} and covers {start}-{end} only to {through}, "
                    f"held back by {behind}")
    for native in events:
        links = tuple(Link(link.type, EventKey(link.target.chronicle, link.target.story, int(link.target.time),
                                               int(link.target.client_id), int(link.target.index)))
                      for link in native.links())
        fields = Fields(native.kind(), native.actor(), native.attributes(), links)
        event = Event(int(native.time()), int(native.client_id()), int(native.index()),
                      bytes(native.log_record_bytes()), fields)
        body = decode(event)
        rows.append({"id": [chronicle, story, event.time, event.client_id, event.index],
                     "kind": event.fields.kind, "actor": event.fields.actor, "attributes": event.fields.attributes,
                     "links": event.fields.links, "content": body.data, "content_encoding": body.encoding,
                     "content_type": body.content_type, "operation_id": body.op})
    client.ReleaseStory(chronicle, story)
client.Disconnect()
print(json.dumps([rows, gaps]))
"""


def in_container(host, *command, options=()):
    return ["docker", "exec", *options, "--user", "grc-iit", f"chronolog-{host}", *command]


def output(command, label, *, payload="", timeout=60):
    """Return what the command printed. An interrupt stops the wait."""
    with tempfile.TemporaryFile() as source, tempfile.TemporaryFile() as printed, tempfile.TemporaryFile() as errors:
        source.write(payload.encode())
        source.seek(0)
        with demo.child(command, stdin=source, stdout=printed, stderr=errors) as process:
            status = demo.wait_child(process, timeout)
        printed.seek(0)
        text = printed.read().decode(errors="replace")
        if status:
            errors.seek(0)
            detail = (text + errors.read().decode(errors="replace")).strip()
            raise RuntimeError(f"{label} exited {status}: {detail[-2000:]}")
    return text


def configure(conf):
    """Turn on live replay and keep every keeper and player log line of the run in one flushed file."""
    conf["chrono_keeper"]["DataStoreInternals"]["live_tail_read"] = True
    for component in ("chrono_keeper", "chrono_player"):
        conf[component]["Monitoring"]["monitor"].update(level="trace", flushlevel="trace", filesize=1 << 30)
    return conf


def server_script(run, local, install):
    places = [(f"failure-memory-*-{label}", host) for label, host in AGENTS.items()] + [("sim-notes-*", READER)]
    cases = "\n".join(f"    {pattern}) host={host} ;;" for pattern, host in places)
    return SERVER.format(cases=cases, run=run, local=local, install=install, tag=demo.CHILD_TAG)


class Cluster:
    """A private deployment in the containers. The run directory's name is in every command line it starts."""

    def __init__(self, install, work):
        self.install = install
        self.work = work
        self.tag = work.name
        self.run = f"{HOME}/{self.tag}"
        self.local = f"/tmp/{self.tag}"
        self.server = work / "bin/chronolog-mcp"
        self.server.parent.mkdir()
        self.server.write_text(server_script(self.run, self.local, install))
        self.server.chmod(0o700)

    def check(self):
        names = [f"chronolog-{host}" for host in HOSTS]
        label = '{{index .Config.Labels "com.docker.compose.project.working_dir"}}'
        owners = output(["docker", "inspect", "--type", "container", "--format", label, *names], "look for the cluster")
        for name, owner in zip(names, owners.splitlines()):
            if not owner or Path(owner).resolve() != HERE.parents[3]:
                raise RuntimeError(f"{name} belongs to {owner or 'no checkout'}, not to {HERE.parents[3]}")
        for host in HOSTS:
            running = output(in_container(host, "bash", "-c", "pgrep -a chrono- || true"), f"process list of {host}")
            if running:
                raise RuntimeError(f"ChronoLog already runs on {host}: {running.strip()}")
        found = output(in_container("c1", "bash", "-c", 'test -f "$0/venv/.chronolog-mcp-complete" && echo yes || true',
                                    self.install), "look for the installation")
        if not found:
            raise RuntimeError(f"{self.install} on c1 is no ChronoLog installation with MCP. See --help.")

    def start(self):
        conf = output(in_container("c1", "cat", f"{self.install}/conf/default-chrono-conf.json"), "read conf")
        client = output(in_container("c1", "cat", f"{self.install}/conf/default-chrono-client-conf.json"),
                        "read client conf")
        files = {f"conf/hosts_{role}": "".join(f"{host}\n" for host in hosts) for role, hosts in ROLES.items()}
        files["conf/default-chrono-conf.json"] = json.dumps(configure(json.loads(conf)), indent=2)
        files["conf/default-chrono-client-conf.json"] = client
        output(in_container("c1", "python3", "-c", WRITE_FILES, self.run, options=["--interactive"]),
               "write conf", payload=json.dumps(files))
        binaries = [part for flag, role in zip("-v -g -p -a".split(), ("visor", "grapher", "keeper", "player"))
                    for part in (flag, f"{self.install}/bin/chrono-{role}")]
        output(in_container("c1", f"{self.install}/tools/deploy/deploy_cluster.sh", "--start", "-w", self.run,
                            *binaries, "-r", str(len(ROLES["grapher"])), "--wal-dir", f"{self.local}/wal",
                            options=["--workdir", self.run]), "deployment", timeout=300)

    def daemons(self):
        """The host name of every daemon of this run, by role, as its container gives it."""
        found = {role: [] for role in ROLES}
        for host in HOSTS:
            name, *processes = output(in_container(host, "bash", "-c", "hostname; pgrep -a chrono- || true"),
                                      f"process list of {host}").splitlines()
            for process in processes:
                match = re.search(rf"/bin/chrono-(\w+) --config {re.escape(self.run)}/", process)
                if match:
                    found[match[1]].append(name)
        if found != ROLES:
            raise RuntimeError(f"daemons run on {found}, expected {ROLES}")
        return found

    def servers(self):
        """The host names that the MCP servers of each identity reported."""
        hosts = {}
        for line in output(in_container("c1", "cat", f"{self.run}/servers"), "read server hosts").splitlines():
            identity, host = line.split()
            hosts.setdefault(identity, set()).add(host)
        return hosts

    def logs(self, role):
        return {host: output(in_container("c1", "cat", f"{self.run}/monitor/chrono-{role}-{host}.log"), "read logs")
                for host in ROLES[role]}

    def wait_for_archive(self, records):
        """Wait until the archive alone holds the records."""
        started = time.monotonic()
        while not left_keepers(self.logs("keeper"), records):
            if time.monotonic() - started > ARCHIVE_WAIT:
                raise TimeoutError(f"the keepers still held the loader's failures after {ARCHIVE_WAIT} s")
            time.sleep(2)
            demo.check_interrupt()
        print(f"The keepers freed the loader's failure records after {time.monotonic() - started:.0f} s", flush=True)

    def read_back(self, chronicle):
        """Read every story up to the current time where no agent's MCP server ran.

        Return the records and a line for each story whose range the last read did not cover.
        """
        library = f"{self.install}/lib"
        text = output(in_container(
            READER, f"{self.install}/venv/bin/python", "-c", READ_EVENTS,
            f"{self.run}/conf/default-chrono-client-conf.json", chronicle, str(time.time_ns()), str(READ_WAIT), "1",
            options=["--env", f"PYTHONPATH={library}", "--env", f"LD_LIBRARY_PATH={library}"],
        ), "field reader", timeout=900)  # one read can block for 180 s
        return json.loads(text.splitlines()[-1])

    def save_logs(self, keep):
        subprocess.run(["docker", "cp", f"chronolog-c1:{self.run}/monitor", str(keep / "monitor")],
                       stdout=subprocess.DEVNULL, timeout=60, start_new_session=True)

    @staticmethod
    def done(host, script, hung):
        """Run a script in a container that has not hung yet, and say whether it succeeded.

        Only the word that a container prints shows this, because docker itself can end with any exit status.
        """
        if host in hung:
            return False
        try:
            # The script goes through stdin: pkill -f must not match the shell that runs it.
            reply = subprocess.run(in_container(host, "bash", "-s", options=["--interactive"]), capture_output=True,
                                   input=f"{script} && echo done", text=True, timeout=ANSWER_WAIT,
                                   start_new_session=True)
        except subprocess.TimeoutExpired:
            hung.add(host)
            return False
        except OSError:
            return False
        return reply.stdout.strip() == "done"

    def kill(self, name, hung):
        """Kill the processes with this name in their command line. Return the hosts on which one may still run.

        A container that hangs or fails does not keep the others from being cleaned.
        """
        for _ in range(20):
            # A deploy that was killed on c1 can leave a launch behind on another host, so look at all of them again.
            running = [host for host in HOSTS if not self.done(host, f"pkill -KILL -f {name}; test $? = 1", hung)]
            if hung.issuperset(running):
                break
            time.sleep(0.5)
        return running

    def retire(self, chronicle):
        """Stop the MCP servers that a run left behind. One of the loader would keep its identity locked."""
        running = self.kill(chronicle, set())
        if running:
            raise RuntimeError(f"MCP servers of {chronicle} may still run on {', '.join(running)}")

    def clear(self):
        """Stop everything this script started in the containers and remove its files, also after a second interrupt."""
        hung = set()
        running = self.kill(self.tag, hung)
        files = [host for host in HOSTS if not self.done(host, f"rm -rf {self.local} {self.run}", hung)]
        left = f"{self.local} or {self.run} may be left on {', '.join(files)}." if files else ""
        if running:
            raise demo.DaemonsLeft(f"Processes of {self.tag} may still run on {', '.join(running)}. {left} "
                                   f"Kept {self.work} on this host.")
        if files:
            raise RuntimeError(left)


@contextmanager
def deployment(install, work, keep):
    cluster = Cluster(install, work)
    cluster.check()
    try:
        cluster.start()
        yield cluster
    finally:
        try:
            if keep:
                cluster.save_logs(keep)
        finally:
            cluster.clear()


def run_trial(args, cluster, trial, url, arm, seed, chronicle):
    trial.mkdir()
    log, out = trial / "loader.jsonl", trial / "run.jsonl"
    env = dict(os.environ, PYTHONPATH=os.pathsep.join((str(HERE.parent), str(demo.PROBES))),
               PYTHONDONTWRITEBYTECODE="1", **{demo.CHILD_TAG: chronicle})
    loader = [sys.executable, "-m", "failure_memory.loader", "--install", str(cluster.work), "--work", str(trial),
              "--chronicle", chronicle, "--log", str(log), "--seed", str(seed), "--count", str(DEFAULT_COUNT),
              "--phase"]
    server = [str(cluster.server), "--transport", "stdio", "--chronicle", "{chronicle}", "--identity", "{identity}"]
    runner = demo.runner_command(args, args.python, url, arm, seed, chronicle, server, loader, log, out)
    print(f"{arm}, seed {seed}, chronicle {chronicle}", flush=True)
    try:
        demo.run_command([*loader, "1"], env, "first loader phase", 600)
        # The loader's failures then come from the archive, and A's new ones from the keepers.
        cluster.wait_for_archive([record for record in load_records(log) if record.failure()])
        demo.run_command(runner, env, f"{arm}, seed {seed}", args.trial_timeout)
    finally:
        demo.retire_run_children(chronicle)
    line, = out.read_text(encoding="utf-8").splitlines()
    return line


def transcript(trial, row, label):
    return json.loads((trial / row["agents"][label]["transcript"]).read_text(encoding="utf-8"))


def _session_actor(agent, session):
    identity = json.dumps([agent["identity"], session["agent"]], ensure_ascii=False, separators=(",", ":"))
    return f"agent-context/v1:{identity}"


def sent_records(agent):
    """The acknowledged records in an agent's transcript, as the server was asked to store them, and how it did."""
    sessions, records = {}, {}
    for call in agent["tool_calls"]:
        body = call.get("body") or {}
        if call["name"] == "context_open" and body.get("verdict") == "open":
            sessions[body["session_handle"]] = body
        elif call["name"] == "context_remember" and body.get("original_ack_received") is True and body.get("receipt"):
            session = sessions.get(call["arguments"].get("session_handle"))
            if session:
                record = dict(call["arguments"], chronicle=session["chronicle"], actor=_session_actor(agent, session))
                record = StoredRecord.from_receipt(record, body["receipt"], call["finished_at_ns"])
                records.setdefault(record.event_id, (record, body["stored"]))
    return list(records.values())


def unanswered_writes(agent):
    """Identify writes with an unknown outcome by chronicle, story, actor and operation id."""
    sessions, unknown, acknowledged = {}, set(), set()
    for call in agent["tool_calls"]:
        if call.get("wrong"):
            continue
        body = call.get("body") or {}
        if call["name"] == "context_open" and body.get("verdict") == "open":
            sessions[body["session_handle"]] = body
        elif call["name"] == "context_remember":
            args = call["arguments"]
            session = sessions.get(args.get("session_handle"))
            operation = args.get("operation_id")
            if not session or not isinstance(operation, str) or not operation:
                continue
            write = session["chronicle"], session["story"], _session_actor(agent, session), operation
            if body.get("original_ack_received"):
                acknowledged.add(write)
            elif not body or body.get("stored") == "unknown":
                unknown.add(write)
    return unknown - acknowledged


def matched_extras(sent, rows, unanswered):
    """Match at most one unacknowledged event to each write."""
    remaining = set(unanswered)
    wanted = {record.event_id for record in sent}
    read = {tuple(row["id"]): row for row in rows}
    matched = set()
    for key in sorted(read.keys() - wanted):
        row = read[key]
        write = (*key[:2], row["actor"], row.get("operation_id"))
        if write in remaining:
            remaining.remove(write)
            matched.add(key)
    return matched


def _show_field(name, value):
    if name == "content":
        try:
            value = value.decode("utf-8")
        except UnicodeDecodeError:
            pass
        return reprlib.repr(value)
    return repr(value)


def compare_fields(sent, rows, *, matched=frozenset()):
    """Name each missing, unexpected or changed record."""
    read = {tuple(row["id"]): row for row in rows}
    wanted = {record.event_id: record for record in sent}
    problems = [f"{len(rows) - len(read)} records were read twice"] if len(read) != len(rows) else []
    problems += [f"record {key} was not read back" for key in sorted(wanted.keys() - read.keys())]
    problems += [f"record {key} was read but not sent" for key in sorted(read.keys() - wanted.keys() - matched)]
    for key in sorted(wanted.keys() & read.keys()):
        row = dict(read[key], links=[(kind, tuple(target)) for kind, target in read[key]["links"]])
        content = row["content"]
        row["content"] = base64.b64decode(content) if row["content_encoding"] == "base64" else content.encode("utf-8")
        for name in FIELDS:
            expected = getattr(wanted[key], name)
            if row[name] != expected:
                problems.append(f"record {key}: {name} is {_show_field(name, row[name])}, "
                                f"sent {_show_field(name, expected)}")
    return problems


def durable_writes(keeper_logs):
    """The keepers that logged each durable write, by event id, and the id of each story."""
    takers, stories = {}, {}
    for host, text in keeper_logs.items():
        for chronicle, story, story_id, *event in DURABLE.findall(text):
            takers.setdefault((chronicle, story, *map(int, event)), set()).add(host)
            stories[chronicle, story] = int(story_id)
    return takers, stories


def left_keepers(keeper_logs, records):
    takers, stories = durable_writes(keeper_logs)
    freed = {host: [tuple(map(int, chunk)) for chunk in FREED.findall(text)] for host, text in keeper_logs.items()}
    return all(
        takers.get(record.event_id) and all(
            any(story_id == stories[record.event_id[:2]] and start <= record.event_id[2] < end
                for story_id, start, end in freed[host])
            for host in takers[record.event_id])
        for record in records
    )


def search_sources(call, chronicle, keeper_logs, player_logs):
    """Find the reads of one search in the logs and count what came from keepers and from the archive.

    A search reads each story in adjacent ranges, back from the time of its call to searched_from. For each range the
    player logs the time from which it used the keepers' records (hot_boundary) and how many it used (hot_events). The
    keepers log what they returned for that range, which can be more, and the archive what it read from the range's
    start to the boundary. Another search reads back from its own time. If its call overlaps this one, only one of the
    two may fit the answer.
    """
    def number(text):
        return int(text.replace(",", ""))

    queries, fetches, archived = {}, {}, Counter()
    for host, text in player_logs.items():
        for match in QUERY.findall(text):
            story_id, start, end, boundary, hot = map(int, match)
            queries[story_id, start, end] = host, boundary, hot
        for count, story, start, end in ARCHIVED.findall(text):  # one line for each archive file
            archived[host, story, number(start), number(end)] += number(count)
    for host, text in keeper_logs.items():
        for *read, confirmed, unconfirmed in FETCH.findall(text):
            fetches.setdefault(tuple(map(int, read)), {})[host] = int(confirmed) + int(unconfirmed)

    reply, named = call["body"], call["arguments"].get("stories")
    _, stories = durable_writes(keeper_logs)
    stories = {story: story_id for (owner, story), story_id in sorted(stories.items())
               if owner == chronicle and (named is None or story in named)}

    def reads_back_from(end_of_search):
        sources, problems = [], []
        for story, story_id in stories.items():
            times = [int(event["id"]["time"]) for event in reply["events"] if event["id"]["story"] == story]
            players, keepers, from_keepers, from_archive = set(), set(), 0, 0
            end, width = end_of_search, SEARCH_HOUR
            while end > int(reply["searched_from"]):
                start = max(int(reply["searched_from"]), end - width)
                logged = max(start, 1)  # the player reads a range from 0 as one from 1, and logs that
                if (story_id, logged, end) in queries:
                    host, boundary, hot = queries[story_id, logged, end]
                    returned = fetches.get((story_id, logged, end), {})
                    old = archived[host, f"{chronicle}-{story}", logged, min(boundary, end)]
                    wanted = (sum(max(start, boundary) <= stamp < end for stamp in times),
                              sum(start <= stamp < min(boundary, end) for stamp in times))
                    if not returned:
                        problems.append(f"{story}: no keeper logged a fetch of {start}-{end}")
                    elif sum(returned.values()) < hot:
                        problems.append(f"{story}: the keepers returned {sum(returned.values())} records, "
                                        f"the player used {hot}")
                    if (hot, old) != wanted:
                        problems.append(f"{story}: the player logged {hot} records from keepers and {old} from the "
                                        f"archive, the answer has {wanted[0]} and {wanted[1]}")
                    players.add(host)
                    keepers.update(returned)
                    from_keepers += hot
                    from_archive += old
                else:
                    problems.append(f"{story}: no player logged a read of {start}-{end}")
                end, width = start, 4 * width
            sources.append((story, sorted(players), sorted(keepers), from_keepers, from_archive))
        counted = sum(hot + old for *_, hot, old in sources)
        if counted != len(reply["events"]):
            problems.append(f"the logged reads account for {counted} of {len(reply['events'])} records")
        return sources, problems

    earliest = max(call["started_at_ns"], int(reply["searched_through"]))
    ends = {end for story_id, _, end in queries
            if story_id in stories.values() and earliest <= end <= call["finished_at_ns"]
            and end > int(reply["searched_from"])}
    if not ends:
        return [], ["no logged read fits the time of the search"]
    found = [reads_back_from(end) for end in sorted(ends)]
    fitting = sum(not problems for _, problems in found)
    if fitting > 1:
        return [], [f"the logged reads of {fitting} searches fit"]
    return min(found, key=lambda result: len(result[1]))


def run_problems(row, scripted):
    """The checks on one run line. A run without search may repeat failures, and another model may do so with it."""
    problems = [f"{row['wrong_complete_answers']} wrong complete answers"] if row["wrong_complete_answers"] else []
    if not scripted:
        return problems
    problems += demo.early_reasons(row, {})
    for label, agent in row["agents"].items():
        jobs = len(demo.JOBS[label])
        if agent["jobs_completed"] != jobs:
            problems.append(f"{label} completed {agent['jobs_completed']} of {jobs} jobs")
        if row["arm"] == "search" and label != "A" and agent["known_failures_repeated"]:
            problems.append(f"{label} repeated {agent['known_failures_repeated']} known failures")
    return problems


def host_lines(daemons, servers, rows):
    """The host names, and what is wrong with the places of the agents' MCP servers in these runs."""
    agents = {}
    for label in AGENTS:
        reported = [servers.get(row["agents"][label]["identity"], {"unknown"}) for row in rows]
        agents[label] = sorted(set().union(*reported))
    names = [host for hosts in agents.values() for host in hosts]
    problems = [f"agent {label}'s MCP server expected on {expected}, ran on {', '.join(agents[label]) or 'unknown'}"
                for label, expected in AGENTS.items() if agents[label] != [expected]]
    beside = sorted({*ROLES["keeper"], *ROLES["player"]} & set(names))
    if beside:
        problems.append(f"an agent's MCP server ran beside a keeper or a player on {', '.join(beside)}")
    lines = ["Host names"]
    lines += [f"  {role} {', '.join(hosts)}" for role, hosts in daemons.items()]
    lines += [f"  MCP server of agent {label} {', '.join(hosts)}" for label, hosts in agents.items()]
    return lines, problems


def proof(trial, row, chronicle, cluster, servers, scripted):
    """Show from the logs where the records of a run went, and check that all of them arrived as they were sent.

    What the agents stored and found is a result, which only the scripted model has to repeat in every run.
    """
    agents = {label: transcript(trial, row, label) for label in AGENTS}
    stored = {label: sent_records(agent) for label, agent in agents.items()}
    learned = [record for record, _ in stored["A"] if record.failure()]
    keeper_logs, player_logs = cluster.logs("keeper"), cluster.logs("player")
    takers, _ = durable_writes(keeper_logs)
    origin = {label: ", ".join(sorted(servers.get(agents[label]["identity"], ["unknown"]))) for label in AGENTS}

    lines = [f"{row['arm']}, seed {row['seed']}: where the records went, from the logs of chronicle {chronicle}"]
    problems, unscripted = [], []
    if len(learned) != len(demo.JOBS["A"]):
        unscripted.append(f"A stored {len(learned)} failure records, expected {len(demo.JOBS['A'])}")
    for record, how in stored["A"]:
        keepers, durable = sorted(takers.get(record.event_id, ())), how == "durable"
        lines.append(f"  A's {' '.join(record.failure() or [record.kind or 'plain'])} record, sent from {origin['A']}: "
                     + (f"taken by keeper {', '.join(keepers) or 'unknown'}" if durable
                        else "accepted by a keeper, not asked to be durable"))
        if durable and len(keepers) != 1:
            problems.append(f"{len(keepers)} keepers logged A's record {record.event_id}")

    for label in "BC" if row["arm"] == "search" else "":
        # A refused search has a body, but it searched nothing.
        searches = [call for call in agents[label]["tool_calls"]
                    if call["name"] == "context_search" and (call.get("body") or {}).get("searched_from")]
        found = {(chronicle, event["id"]["story"], *(int(event["id"][key]) for key in ("time", "client_id", "index")))
                 for call in searches for event in call["body"].get("events") or ()}
        missed = sum(record.event_id not in found for record in learned)
        lines.append(f"  {label}'s answered searches: {len(searches)}, with {len(learned) - missed} of A's "
                     f"{len(learned)} failure records")
        if missed:
            unscripted.append(f"{label}'s searches did not return {missed} of A's failure records")
        if label == "B" and searches:
            sources, unproven = search_sources(searches[0], chronicle, keeper_logs, player_logs)
            unscripted += unproven
            if unproven:
                lines.append(f"  The logs do not show who answered B's first search: {unproven[0]}")
            else:
                lines.append(f"  B's first search, sent from {origin['B']}:")
                lines += [f"    {story}: player {', '.join(players)} and keeper {', '.join(keepers)} answered, "
                          f"{hot} records from the keeper and {old} from the archive"
                          for story, players, keepers, hot, old in sources]
                lines += ["  Checked for each story: the logged reads join from the start of the search to its end.",
                          "  For each of these ranges a keeper logged a fetch that returned at least the records the",
                          "  player used, and the archive logged as many older records as the answer has."]
            if not sum(source[3] for source in sources) or not sum(source[4] for source in sources):
                unscripted.append("B's search did not read records from both the keepers and the archive")

    sent = [record for records in stored.values() for record, _ in records] + load_records(trial / "loader.jsonl")
    rows, gaps = cluster.read_back(chronicle)
    unanswered = set().union(*(unanswered_writes(agent) for agent in agents.values()))
    matched = matched_extras(sent, rows, unanswered)
    if matched:
        lines.append(f"  {len(matched)} more came from a write without an answer")
    differences = compare_fields(sent, rows, matched=matched)
    lines.append(f"  Read back on {READER}: {len(sent)} records. "
                 f"{len(differences)} differences in {', '.join(FIELDS)}.")
    return lines, problems + gaps + differences + (unscripted if scripted else [])


def run_demo(args):
    started = time.monotonic()
    scripted = demo.is_scripted(args)
    seeds, planned = range(args.seed, args.seed + args.runs), args.runs * len(demo.ARMS)
    lines, details, checked, hosts, evidence, problems, misplaced = [], {}, [], [], [], [], []
    if not hasattr(os, "pidfd_open") or not hasattr(signal, "pidfd_send_signal"):
        raise RuntimeError("use a Linux Python with pidfd support, such as /usr/bin/python3")
    if not os.access(args.python, os.X_OK):
        raise RuntimeError(f"{args.python} is missing. The agent runner needs a Python with the mcp package. "
                           "See --help.")
    try:
        with demo.private_directory() as work:
            keep = args.keep / work.name if args.keep else None
            if keep:
                keep.mkdir(parents=True)
            with demo.started_model(args, work, keep) as url, deployment(args.install, work, keep) as cluster:
                daemons = cluster.daemons()
                print(f"ChronoLog started on {', '.join(HOSTS)} after {time.monotonic() - started:.0f} s", flush=True)
                for trial, row, chronicle in demo.finished_runs(
                        args, work, keep, lines, details,
                        lambda trial, *run: run_trial(args, cluster, trial, url, *run)):
                    cluster.retire(chronicle)
                    servers = cluster.servers()
                    shown, unproven = proof(trial, row, chronicle, cluster, servers, scripted)
                    evidence += ["", *shown]
                    problems += [f"{row['arm']}, seed {row['seed']}: {problem}"
                                 for problem in (*run_problems(row, scripted), *unproven)]
                    checked.append(row)
                    hosts, misplaced = host_lines(daemons, servers, checked)
        demo.check_interrupt()
        if not demo.compare_runs([json.loads(line) for line in lines], seeds)[0]:
            problems.append("no pair of runs counts")
    finally:
        if lines:
            text = [*hosts, "", demo.format_table(
                lines, seeds=seeds, model=demo.name_of_model(args), temperature=args.temperature, scripted=scripted,
                details=details), *evidence]
            text += [f"Check failed: {problem}" for problem in problems + misplaced]
            if len(checked) < planned:
                text.append(f"{planned - len(checked)} of {planned} planned runs were not checked.")
            elif not problems + misplaced:
                text.append("All checks passed.")
            demo.print_result("\n".join([*text, f"The demo took {time.monotonic() - started:.0f} s."]))
    return int(bool(problems or misplaced))


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--install", default=f"{HOME}/failure-memory-install/chronolog",
                        help="Debug installation with MCP, as a path in the containers")
    parser.add_argument("--python", type=Path, default=HERE.parents[1] / ".venv/bin/python",
                        help="Python on this host with the mcp package, for the agent runner")
    parser.add_argument("--keep", type=Path, metavar="DIR", help="save run lines, transcripts and the logs in DIR")
    demo.add_run_options(parser)
    runs = parser.get_default("runs")
    parser.set_defaults(runs=None)
    args = parser.parse_args(argv)
    if args.runs is None:
        args.runs = 1 if demo.is_scripted(args) else runs
    demo.check_run_options(parser, args)
    try:
        with demo.signal_handlers():
            return run_demo(args)
    except KeyboardInterrupt as error:
        demo.report_error(f"Demo interrupted by {error or 'SIGINT'}.")
        return 128 + (error.signum if isinstance(error, demo.Stopped) else signal.SIGINT)
    except (OSError, ValueError, KeyError, RuntimeError, subprocess.SubprocessError) as error:
        demo.report_error(f"Demo failed: {error}")
        return 1


if __name__ == "__main__":
    sys.exit(main())
