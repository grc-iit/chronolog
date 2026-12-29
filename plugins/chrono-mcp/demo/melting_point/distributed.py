#!/usr/bin/python3
"""Run the melting point demo with ChronoLog and the agents' MCP servers in containers.

The simulations, the agents and the model stay on this host. ChronoLog runs on the seven containers of
docker/local_distributed_ci.sh, as in failure_memory/distributed.py: ChronoVisor on c1, keepers on c2 and c3, graphers
on c4 and c5, players on c6 and c7. The MCP servers of the agents run on c4 (agent-a), c5 (agent-b) and c1 (agent-c),
the auditor's on c7. The simulations' data goes through a process on c1.

Start the containers and install ChronoLog in them as failure_memory/distributed.py --help says, from this checkout.
Run this script instead of that one, in the shell that holds the daemon lock. It starts a deployment of its own and
stops it on every way out. It leaves the containers up.
"""

from contextlib import contextmanager
import json
import os
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
if __package__ in (None, ""):
    sys.dont_write_bytecode = True
    sys.path.insert(0, str(HERE.parent))

from failure_memory import distributed as base
from failure_memory.demo import private_directory
from melting_point import demo


HOSTS = {"agent-a": "c4", "agent-b": "c5", "agent-c": "c1", "auditor": "c7"}
READER = "c7"
RECORDER = "c1"

# Docker does not pass a signal on to a program in a container. So this process, which stands for the server on this
# host, ends the server itself, and then waits until the server has written what it still had.
SERVER = """
container=$1 pid_file=$2; shift 2
trap 'docker exec --user grc-iit "$container" bash -c "kill \\$(cat $pid_file)"' TERM
docker exec --user grc-iit "$container" "$@" &
client=$!
until wait "$client"; status=$?; ! kill -0 "$client" 2>/dev/null; do :; done
exit "$status"
"""

# Runs in the container: notes where the server runs and how to end it, and becomes the server.
START = 'mkdir -p "${2%/*}" && echo $$ > "$2" && echo "$1 $(hostname)" >> "$3" && shift 3 && exec "$@"'


def addresses():
    """The address of each container that runs an MCP server."""
    hosts = sorted(set(HOSTS.values()))
    form = "{{range .NetworkSettings.Networks}}{{.IPAddress}} {{end}}"
    found = base.output(["docker", "inspect", "--format", form, *(f"chronolog-{host}" for host in hosts)],
                        "look for the containers' addresses").splitlines()
    return {host: line.split()[0] for host, line in zip(hosts, found, strict=True)}


class Containers:
    """How the programs that use ChronoLog start when it runs in containers. Compare demo.Host."""

    def __init__(self, cluster, python, addresses):
        self.cluster = cluster
        self.python = python  # for the programs that always run on this host
        self.addresses = addresses
        self.env = dict(os.environ)
        self.conf = f"{cluster.run}/conf/default-chrono-client-conf.json"

    def prepare(self):
        """Put the recorder where the containers can read it, so that it is the one of this checkout."""
        text = (HERE / "recorder.py").read_text(encoding="utf-8")
        base.output(base.in_container(RECORDER, "python3", "-c", base.WRITE_FILES, self.cluster.run,
                                      options=["--interactive"]),
                    "write the recorder", payload=json.dumps({"recorder.py": text}))

    def recorder(self, chronicle):
        library = f"{self.cluster.install}/lib"
        return base.in_container(
            RECORDER, "env", f"PYTHONPATH={library}", f"LD_LIBRARY_PATH={library}",
            f"{self.cluster.install}/venv/bin/python", f"{self.cluster.run}/recorder.py", "--client-conf", self.conf,
            "--chronicle", chronicle, options=["--interactive"])

    def _memory(self, state, chronicle, *options):
        return ["env", f"CHRONOLOG_HOME={state}", f"{self.cluster.install}/bin/chronolog-mcp", *options,
                "--client-conf", self.conf, "--work-dir", self.cluster.local, "--chronicle", chronicle]

    def memory(self, agent, chronicle, port, work):
        """The command and environment of an HTTP server, and the address where this host reaches it."""
        host = HOSTS[agent]
        address, state = self.addresses[host], f"{self.cluster.local}/state/{chronicle}/{agent}"
        command = self._memory(state, chronicle, "--transport", "http", "--host", "0.0.0.0", "--port", str(port),
                               "--allowed-host", f"{address}:{port}")
        pid_file = f"{state}.pid"
        return (["bash", "-c", SERVER, "server", f"chronolog-{host}", pid_file, "bash", "-c", START, "start", agent,
                 pid_file, f"{self.cluster.run}/servers", *command], self.env, address)

    def reader(self, chronicle, work):
        command = self._memory(f"{self.cluster.local}/state/{chronicle}/reader", chronicle, "--transport", "stdio")
        return base.in_container(READER, *command, options=["--interactive"]), self.env


@contextmanager
def in_containers(args):
    """A private deployment in the containers, and a directory for the campaigns on this host."""
    if not os.access(args.python, os.X_OK):
        raise RuntimeError(f"{args.python} is missing. The runners need a Python with the mcp package. "
                           "See failure_memory/distributed.py --help.")
    with private_directory("chronolog-melting-point-") as work:
        keep = args.keep / work.name if args.keep else None
        if keep:
            keep.mkdir(parents=True)
        with base.deployment(args.install, work, keep) as cluster:
            for role, hosts in cluster.daemons().items():
                print(f"{role}: {', '.join(hosts)}", flush=True)
            place = Containers(cluster, args.python, addresses())
            place.prepare()
            yield place, work
            for agent, hosts in sorted(cluster.servers().items()):
                print(f"The MCP server of {agent} ran on {', '.join(sorted(hosts))}", flush=True)


def main(argv=None):
    parser = demo.options(__doc__)
    parser.add_argument("--install", default=f"{base.HOME}/failure-memory-install/chronolog",
                        help="ChronoLog installation with MCP, as a path in the containers (default: %(default)s)")
    parser.add_argument("--python", type=Path, default=HERE.parents[1] / ".venv/bin/python",
                        help="Python on this host with the mcp package, for the runners and the scripted agents")
    args = parser.parse_args(argv)
    demo.check_options(parser, args)
    return demo.run(args, in_containers)


if __name__ == "__main__":
    sys.exit(main())
