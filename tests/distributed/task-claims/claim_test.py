#!/usr/bin/env python3
"""Stage 11e. Three containers race for task claims and the visor restarts."""

import argparse
import contextlib
import json
import os
from pathlib import Path
import queue
import shlex
import subprocess
import sys
import threading
import time

TASKS = 50
CLAIM_SECS = 600
CLAIMERS = ("c2", "c3", "c4")
# Between the last command of a round and the common start of its claims.
LEAD_NS = 100_000_000
# Containers that began before the first answer came; with fewer, a round was no race.
LEAST_CONTENDERS = 2
LIST_LIMIT = 1000
# A sleep may end this much late on a busy host, so the last part before a common start is spun.
SPIN_NS = 5_000_000
# Ends a worker that hangs. A sound stage is through in a few minutes; its longest wait is the 360 s for the restart.
WORKER_SECS = 900
KILL_SECS = 5
CLOSE_SECS = 10
SUCCESS = 0
CHRONICLE_EXISTS = -6
HELD = -33
# A claim sent again with the same request id is safe after these.
UNANSWERED = (-8, -22, -23)


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def winner_of(replies):
    """The (host, number) that was told to start, if every other host was refused and told who holds the task."""
    require(set(replies) == set(CLAIMERS), f"Not every container answered: {replies}")
    winners = [host for host, reply in replies.items() if reply["status"] == SUCCESS]
    require(len(winners) == 1, f"Expected one claim to succeed: {replies}")
    host = winners[0]
    number = replies[host]["number"]
    require(number > 0 and replies[host]["holder"] == host, f"The claim does not name its holder: {replies}")
    for other, reply in replies.items():
        if other != host:
            require((reply["status"], reply["number"], reply["holder"], reply["own"]) == (HELD, number, host, False),
                    f"{other} was not told that {host} holds claim {number}: {replies}")
    return host, number


def check_listed(listed, claims):
    """The visor's list holds exactly the claims that the winners were told about, all held."""
    require(listed["status"] == SUCCESS and not listed["more"], f"The list failed: {listed}")
    stored = {claim["task"]: claim for claim in listed["claims"]}
    require(set(stored) == set(claims),
            f"The visor lists {len(stored)} tasks, {len(set(claims) - set(stored))} of {len(claims)} are missing")
    for task, claim in claims.items():
        expected = dict(claim, task=task, state="Held")
        found = {name: stored[task][name] for name in expected}
        require(found == expected, f"The visor lists {found}, the claim was {expected}")


def check_after_restart(claim, other, again, repeated):
    """The answers to another container, to the holder with a new request id and with its old one."""
    held = (claim["number"], claim["holder"])
    require((other["status"], other["number"], other["holder"], other["own"]) == (HELD, *held, False),
            f"Another container was not refused while {claim['holder']} holds {claim['number']}: {other}")
    require((again["status"], again["number"], again["holder"], again["own"]) == (HELD, *held, True),
            f"A new request id of the holder was not refused as its own claim: {again}")
    require(repeated["status"] == SUCCESS and {name: repeated[name] for name in claim} == claim,
            f"The holder's request did not get its claim {claim} again: {repeated}")


def check_identities(before, after):
    """The visor is a new process and the other daemons are the old ones."""
    def daemons(records, visor):
        return sorted((r["component"], r["host"], r["pid"], r["start_ticks"], r["boot_id"])
                      for r in records if (r["component"] == "visor") == visor)
    require(daemons(before, False) == daemons(after, False), "The restart changed a daemon other than the visor")
    old, new = daemons(before, True), daemons(after, True)
    require(len(old) == 1 and len(new) == 1 and old != new, f"The visor was not restarted: {old}, then {new}")


def work(config, holder):
    """One claimer: a command per line on stdin, a JSON answer per line on stdout. It ends with its input."""
    import py_chronolog_client

    with open(config) as conf_file:
        rpc = json.load(conf_file)["chrono_client"]["VisorClientPortalService"]["rpc"]
    portal = py_chronolog_client.ClientPortalServiceConf(
        rpc["protocol_conf"], rpc["service_ip"], int(rpc["service_base_port"]), int(rpc["service_provider_id"]))
    client = py_chronolog_client.Client(portal)

    def answer(value):
        # The client library logs on stdout, so the answers are marked.
        print("\nANSWER " + json.dumps(value), flush=True)

    def claim_fields(claim):
        return {name: getattr(claim, name) for name in
                ("task", "holder", "request_id", "number", "claimed_at", "until")} | {"state": claim.state.name}

    answer({"status": client.Connect()})
    for line in sys.stdin:
        command = json.loads(line)
        if command["op"] == "create":
            answer({"status": client.CreateChronicle(command["chronicle"])})
        elif command["op"] == "claim":
            if command.get("at"):
                # The containers share CLOCK_MONOTONIC. Sleeps for most of the time and spins for the rest.
                time.sleep(max(0, command["at"] - time.monotonic_ns() - SPIN_NS) / 1e9)
                while time.monotonic_ns() < command["at"]:
                    pass
            start = time.monotonic_ns()
            reply = client.ClaimTask(command["chronicle"], command["task"], holder, CLAIM_SECS,
                                     request_id=command["request_id"])
            end = time.monotonic_ns()
            claim = claim_fields(reply.claim) if reply.claim else \
                {"number": 0, "holder": "", "request_id": "", "claimed_at": 0, "until": 0}
            answer(claim | {"status": reply.status, "own": reply.own, "start": start, "end": end})
        elif command["op"] == "list":
            reply = client.ListTaskClaims(command["chronicle"], limit=LIST_LIMIT)
            answer({"status": reply.status, "more": reply.more,
                    "claims": [claim_fields(claim) for claim in reply.claims]})
        else:
            raise ValueError(f"Unknown command: {command}")
    client.Disconnect()


class Claimer:
    def __init__(self, host, config, interface, lib_dir, log):
        self.host = host
        self.log = log.open("w")
        # Ending ssh closes the input of the worker, which then ends. `timeout` ends one that hangs, in its container.
        command = shlex.join([
            "timeout", "-k", str(KILL_SECS), str(WORKER_SECS), "env", f"FI_TCP_IFACE={interface}",
            f"LD_LIBRARY_PATH={lib_dir}", f"PYTHONPATH={lib_dir}", sys.executable, "-u",
            str(Path(__file__).resolve()), "--worker", "--config", str(config), "--holder", host,
        ])
        self.process = subprocess.Popen(["ssh", "-o", "BatchMode=yes", host, command], stdin=subprocess.PIPE,
                                        stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
        self.answers = queue.Queue()
        self.reader = threading.Thread(target=self._read, daemon=True)
        self.reader.start()

    def _read(self):
        try:
            with self.process.stdout as output:
                for line in output:
                    self.log.write(line)
                    self.log.flush()
                    if line.startswith("ANSWER "):
                        self.answers.put(json.loads(line[len("ANSWER "):]))
        finally:
            self.answers.put(None)

    def send(self, **command):
        self.process.stdin.write(json.dumps(command) + "\n")
        self.process.stdin.flush()

    def receive(self, timeout=30):
        try:
            reply = self.answers.get(timeout=timeout)
        except queue.Empty:
            reply = None
        require(reply is not None, f"{self.host}: no answer; see {self.log.name}")
        return reply

    def call(self, seconds=30, **command):
        """Sends a command again while it is not answered; a claim keeps its request id."""
        deadline = time.monotonic() + seconds
        while True:
            self.send(**command)
            reply = self.receive()
            if reply["status"] not in UNANSWERED or time.monotonic() >= deadline:
                return reply
            time.sleep(0.5)

    def claim(self, chronicle, task, request_id):
        return self.call(op="claim", chronicle=chronicle, task=task, request_id=request_id)

    def close(self):
        """Ends the input of the worker, then ssh if that does not end. Nothing is killed in the container."""
        try:
            with contextlib.suppress(OSError):  # ssh may be gone already
                self.process.stdin.close()
            try:
                self.process.wait(timeout=CLOSE_SECS)
            except subprocess.TimeoutExpired:
                self.process.kill()
                self.process.wait(timeout=CLOSE_SECS)
        finally:
            self.reader.join(timeout=5)
            if not self.reader.is_alive():  # else it still writes there
                self.log.close()


def close_all(claimers):
    failures = []
    for claimer in claimers:
        try:
            claimer.close()
        except Exception as error:
            failures.append(f"{claimer.host}: {error!r}")
    require(not failures, f"Claimers were not closed: {failures}")


def run(work_dir, repo, interface):
    monitor = work_dir / "monitor"
    monitor.mkdir(exist_ok=True)
    logs = monitor / f"task-claims-ci.{time.time_ns()}"
    logs.mkdir()
    print(f"Task claim stage evidence: {logs}", flush=True)
    deploy = repo / "tools/deploy/single_user_deploy.sh"
    manifest = monitor / "lifecycle/deployment.json"
    env = dict(os.environ, FI_TCP_IFACE=interface)

    def deployment(label, *arguments):
        with (logs / (label + ".out")).open("w") as output:
            subprocess.run([str(deploy), *arguments, "-w", str(work_dir)], cwd=repo, env=env,
                           stdout=output, stderr=subprocess.STDOUT, timeout=360, check=True)

    claimers = []
    can_stop = False
    try:
        if json.loads(manifest.read_text())["state"] != "stopped":
            deployment("stop-before-redeploy", "-s")
        deployment("deploy", "-d")
        can_stop = True
        for host in CLAIMERS:
            claimers.append(Claimer(host, work_dir / "conf/default-chrono-client-conf.json", interface,
                                    work_dir / "lib", logs / f"{host}.out"))
        for claimer in claimers:
            require(claimer.receive(60)["status"] == SUCCESS, f"{claimer.host} did not connect")
        by_host = {claimer.host: claimer for claimer in claimers}
        chronicle = f"TaskClaimCI{time.time_ns()}"
        claimers[0].send(op="create", chronicle=chronicle)
        require(claimers[0].receive()["status"] in (SUCCESS, CHRONICLE_EXISTS), "Cannot create the chronicle")

        claims, contested, uncontested = {}, 0, 0
        won = dict.fromkeys(CLAIMERS, 0)
        for index in range(2 * TASKS):
            if contested == TASKS:
                break
            task = f"race-{index}"
            # Every claimer is sent its command before any answer is read.
            at = time.monotonic_ns() + LEAD_NS
            for claimer in claimers:
                claimer.send(op="claim", chronicle=chronicle, task=task, request_id=f"{claimer.host}-{index}", at=at)
            replies = {claimer.host: claimer.receive() for claimer in claimers}
            host, number = winner_of(replies)
            claims[task] = {"holder": host, "number": number, "request_id": f"{host}-{index}",
                            "claimed_at": replies[host]["claimed_at"], "until": replies[host]["until"]}
            first_answer = min(reply["end"] for reply in replies.values())
            if sum(reply["start"] < first_answer for reply in replies.values()) >= LEAST_CONTENDERS:
                contested += 1
                won[host] += 1
            else:
                uncontested += 1
        print(f"{uncontested} rounds did not count: fewer than {LEAST_CONTENDERS} containers began before the "
              "first answer", flush=True)
        require(contested == TASKS, f"Only {contested} of {TASKS} rounds were a race: the host was too slow to "
                "start the claims of two containers together. This says nothing about the visor")
        require(len({claim["number"] for claim in claims.values()}) == len(claims), "Claim numbers repeat")
        check_listed(claimers[0].call(op="list", chronicle=chronicle), claims)
        print(f"PASS: {TASKS}/{TASKS} contested tasks went to exactly one of {len(CLAIMERS)} containers: {won}",
              flush=True)

        before = json.loads(manifest.read_text())["records"]
        can_stop = False
        deployment("restart", "--restart-visor")
        can_stop = True
        check_identities(before, json.loads(manifest.read_text())["records"])
        print("PASS: restarted the visor, the other daemons kept running", flush=True)

        # Read before any claim: a claim made now could not show what the catalog kept.
        check_listed(claimers[0].call(op="list", chronicle=chronicle), claims)
        print(f"PASS: the visor lists all {len(claims)} claims as before the restart", flush=True)
        for index, (task, claim) in enumerate(claims.items()):
            host = claim["holder"]
            other = CLAIMERS[(CLAIMERS.index(host) + 1) % len(CLAIMERS)]
            check_after_restart(claim,
                                by_host[other].claim(chronicle, task, f"{other}-after-{index}"),
                                by_host[host].claim(chronicle, task, f"{host}-after-{index}"),
                                by_host[host].claim(chronicle, task, claim["request_id"]))
        print(f"PASS: {len(claims)}/{len(claims)} claims refused others and were given again to their request",
              flush=True)
    finally:
        try:
            close_all(claimers)
        finally:
            if can_stop:
                deployment("stop", "-s")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--work-dir", type=Path)
    parser.add_argument("--repo-dir", type=Path)
    parser.add_argument("--tcp-iface", default="eth0")
    parser.add_argument("--worker", action="store_true")
    parser.add_argument("--config")
    parser.add_argument("--holder")
    args = parser.parse_args()
    if args.worker:
        work(args.config, args.holder)
    else:
        run(args.work_dir.resolve(), args.repo_dir.resolve(), args.tcp_iface)
