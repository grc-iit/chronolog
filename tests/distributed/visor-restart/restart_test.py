#!/usr/bin/env python3
"""Stage 11d. Restart the visor with two live writers on separate hosts."""

import argparse
import json
import os
from pathlib import Path
import shlex
import subprocess
import tempfile
import time


LEASE_SECS = 30
REGISTER_SECS = 15


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def wait_for(predicate, seconds, message):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        answer = predicate()
        if answer:
            return answer
        time.sleep(0.1)
    raise RuntimeError(message)


def read_json(path):
    return json.loads(path.read_text())


class Probe:
    def __init__(self, host, program, config, directory, label, interface, lib_dir):
        self.label = label
        self.log = directory / f"{label}.out"
        self.pid_file = directory / f"{label}.pid"
        self.host = host
        self.program = program
        self.sequence = 0
        command = shlex.join([
            "env", f"FI_TCP_IFACE={interface}", f"LD_LIBRARY_PATH={lib_dir}",
            str(program), "--config", str(config),
        ])
        script = f"echo $$ > {shlex.quote(str(self.pid_file))}; exec {command}"
        with self.log.open("w") as output:
            self.process = subprocess.Popen(
                ["ssh", "-o", "BatchMode=yes", host, "sh -c " + shlex.quote(script)],
                stdin=subprocess.PIPE, stdout=output, stderr=subprocess.STDOUT, text=True,
            )

    def rows(self):
        return [line.split() for line in self.log.read_text().splitlines()]

    def send(self, command, timeout=20):
        operation = command.split()[0].upper()
        expected = {"LOOP": "LOOP_STARTED", "STOP": "LOOP_STOPPED"}.get(operation, operation)
        self.sequence += 1
        tag = f"t{self.sequence}"
        self.process.stdin.write(f"{tag} {command}\n")
        self.process.stdin.flush()

        def result():
            for row in self.rows():
                if row[:2] == [tag, expected]:
                    return row
            require(self.process.poll() is None, f"{self.label} exited: {self.log}")
            return None

        return tag, wait_for(result, timeout, f"{self.label}: no reply for {command}; see {self.log}")

    def ok(self, command, timeout=20):
        tag, row = self.send(command, timeout)
        require(row[2:3] == ["CL_SUCCESS"], f"{self.label}: {command}: {row}")
        return tag, row

    def writes(self, chronicle):
        return [row for row in self.rows() if len(row) == 8 and row[1] == "EVENT" and row[2].startswith(chronicle + "/")]

    def kill(self):
        pid = int(self.pid_file.read_text())
        command = f'test "$(readlink /proc/{pid}/exe)" = {shlex.quote(str(self.program))} && kill -KILL {pid}'
        subprocess.run(["ssh", "-o", "BatchMode=yes", self.host, command], check=True, timeout=10)
        require(self.process.wait(timeout=10) != 0, f"{self.label} exited successfully after SIGKILL")

    def close(self):
        if self.process.poll() is None:
            try:
                self.send("quit", 4)
                self.process.wait(timeout=4)
            except (OSError, RuntimeError, subprocess.TimeoutExpired):
                if self.process.poll() is None and self.pid_file.exists():
                    self.kill()
        self.process.stdin.close()


def run(work, repo, interface, binary):
    monitor = work / "monitor"
    monitor.mkdir(exist_ok=True)
    logs = Path(tempfile.mkdtemp(prefix="visor-restart-ci.", dir=monitor))
    print(f"Visor restart stage evidence: {logs}", flush=True)
    template = work / "conf/default-chrono-conf.json"
    deployed = work / "conf/default-chrono-client-conf.json"
    deploy = repo / "tools/deploy/single_user_deploy.sh"
    require(os.access(binary, os.X_OK), f"Missing built probe {binary}; run without --skip-build")
    original = template.read_bytes()
    (logs / "original-template.json").write_bytes(original)
    settings = json.loads(original)
    settings["chrono_visor"]["acquisition_lease_secs"] = LEASE_SECS
    for kind in ("visor", "keeper", "grapher", "player"):
        settings["chrono_" + kind]["Monitoring"]["monitor"]["flushlevel"] = "info"
    grapher = settings["chrono_grapher"]["DataStoreInternals"]
    grapher["story_chunk_duration_secs"] = 10
    grapher["acceptance_window_secs"] = 20
    env = dict(os.environ, FI_TCP_IFACE=interface)
    manifest = monitor / "lifecycle/deployment.json"
    probes = []
    can_stop = False

    def deployment(label, *arguments):
        with (logs / (label + ".out")).open("w") as output:
            subprocess.run([str(deploy), *arguments, "-w", str(work)], cwd=repo, env=env,
                           stdout=output, stderr=subprocess.STDOUT, timeout=360, check=True)

    def client(label, hostname, port):
        config = read_json(deployed)
        endpoint = config["chrono_client"]["ClientQueryService"]["rpc"]
        endpoint["service_ip"] = subprocess.check_output(
            ["ssh", "-o", "BatchMode=yes", hostname, "hostname", "-I"], text=True, timeout=10).split()[0]
        endpoint["service_base_port"] = port
        config["chrono_client"]["RpcPolicy"]["control_ms"] = 15000
        config["chrono_client"]["Monitoring"]["monitor"]["file"] = str(logs / f"{label}.log")
        path = logs / f"{label}.json"
        path.write_text(json.dumps(config))
        probe = Probe(hostname, binary, path, logs, label, interface, work / "lib")
        probes.append(probe)
        probe.ok("connect")
        return probe

    try:
        if read_json(manifest)["state"] != "stopped":
            deployment("stop-before-redeploy", "-s")
        template.write_text(json.dumps(settings))
        deployment("deploy", "-d")
        can_stop = True
        original_records = read_json(manifest)["records"]
        services = [record for record in original_records if record["component"] != "visor"]
        visor = next(record for record in original_records if record["component"] == "visor")
        require(len(services) == 6, "The test requires the seven-container deployment")
        for component in ("keeper", "grapher", "player"):
            require(sum(r["component"] == component for r in services) == 2, f"Expected two {component}s")
        tracked_logs = {}
        for record in services:
            name = record["component"]
            cfg = read_json(Path(record["config"]))
            log = Path(cfg[f"chrono_{name}"]["Monitoring"]["monitor"]["file"])
            tracked_logs[log] = log.stat().st_size if log.exists() else 0
        chronicle = "VisorRestartCI" + str(time.time_ns())
        stories = ("HeldA1", "HeldA2")
        expired = "Expiring"
        a = client("writer-a", "c2", 5571)
        b = client("writer-b", "c3", 5572)
        idle = client("idle-before-restart", "c3", 5573)
        a.ok(f"create {chronicle}")
        starts = [a.ok(f"acquire {chronicle} {story}")[1] for story in stories]
        b.ok(f"acquire {chronicle} {expired}")
        for probe, held in ((a, stories), (b, (expired,))):
            _, row = probe.send("loop 100 " + " ".join(f"{chronicle}/{story}" for story in held))
            require(len(row) == 2, f"{probe.label} did not start writing: {row}")
        wait_for(lambda: len(a.writes(chronicle)) >= 10 and len(b.writes(chronicle)) >= 5, 10,
                 "Writers did not produce the pre-restart burst")
        require(all(row[3] == "CL_SUCCESS" for row in a.writes(chronicle) + b.writes(chronicle)),
                "A write failed before restart")
        print("PASS: two remote writers acquired stories and wrote, idle client connected", flush=True)

        require(Path(f"/proc/{visor['pid']}/exe").resolve(strict=True) == Path(visor["executable"]),
                "The visor PID no longer belongs to the recorded executable")
        subprocess.run(["kill", "-KILL", str(visor["pid"])], check=True)
        can_stop = False
        killed = time.time_ns()
        b.kill()
        wait_for(lambda: not Path(f"/proc/{visor['pid']}/exe").exists(), 5, "Old visor still running")
        print("PASS: killed the visor and writer B", flush=True)
        time.sleep(15)
        restart_started = time.monotonic()
        deployment("restart", "--restart-visor")
        can_stop = True
        restarted = time.time_ns()
        restart_done = time.monotonic()
        records = read_json(manifest)["records"]
        def key(record):
            return (record["component"], record["host"], record["pid"], record["start_ticks"], record["boot_id"])
        require({key(r) for r in services} == {key(r) for r in records if r["component"] != "visor"},
                "Restart changed a daemon identity outside the visor")
        require(any(r["component"] == "visor" and key(r) != key(visor) for r in records),
                "The visor identity did not change")
        during = [row for row in a.writes(chronicle) if killed < int(row[7]) < restarted]
        require(during and all(row[3] == "CL_SUCCESS" for row in during), "Writer A did not survive the outage")
        print(f"PASS: writer A acknowledged {len(during)} writes during the outage", flush=True)

        def registered():
            messages = []
            for logfile, offset in tracked_logs.items():
                with logfile.open() as source:
                    source.seek(offset)
                    messages.append(source.read())
            return all("does not know this process" in text and "Registered again" in text for text in messages)

        wait_for(registered, max(0, restart_done + REGISTER_SECS - time.monotonic()),
                 "A daemon did not log successful re-registration")
        print("PASS: all six remote daemons registered again", flush=True)
        idle.ok(f"acquire {chronicle} IdleBeforeRestart")
        idle.ok(f"release {chronicle} IdleBeforeRestart")
        idle.ok("disconnect")
        print("PASS: pre-restart idle client acquired, released and disconnected", flush=True)

        observer = client("observer", "c3", 5574)
        saw_held = False
        deadline = restart_done + LEASE_SECS + 8
        while time.monotonic() < deadline:
            _, row = observer.send(f"destroy {chronicle} {expired}", timeout=10)
            if row[2] == "CL_SUCCESS":
                require(saw_held and time.monotonic() + 2 >= restart_started + LEASE_SECS,
                        "Writer B's hold expired too early")
                break
            require(row[2] == "CL_ERR_ACQUIRED", f"Unexpected expired-story destroy result: {row}")
            saw_held = True
            time.sleep(1)
        else:
            raise RuntimeError("Writer B's hold did not expire")
        print("PASS: writer B's story stayed held and then expired", flush=True)

        a.send("stop")
        writes = a.writes(chronicle)
        require(all(row[3] == "CL_SUCCESS" for row in writes), "Writer A had failed calls")
        for story, row in zip(stories, starts):
            a.ok(f"release {chronicle} {story}")
            story_id = row[3]
            wait_for(lambda: any(
                f"Stopping Story Recording: StoryID={story_id}" in log.read_text()
                for log in monitor.glob("chrono-keeper-*.log")), 10, f"Keeper did not log stop for {story}")
        print("PASS: writer A released both stories and both stops reached keepers", flush=True)

        for story in stories:
            expected = sorted(tuple(row[4:7]) for row in writes if row[2] == f"{chronicle}/{story}")
            observer.ok(f"acquire {chronicle} {story}")
            deadline = time.monotonic() + 180
            while time.monotonic() < deadline:
                tag, row = observer.send(f"replay {chronicle} {story}", timeout=185)
                actual = sorted(tuple(event[2:5]) for event in observer.rows() if event[:2] == [tag, "REPLAYED"])
                if row[2] == "CL_SUCCESS" and expected == actual:
                    break
                time.sleep(2)
            else:
                raise RuntimeError(f"Replay did not return exactly the acknowledged identities for {story}")
            observer.ok(f"release {chronicle} {story}")
        observer.ok("disconnect")
        a.ok("disconnect")
        print("PASS: replay returned every acknowledged identity exactly once", flush=True)
    finally:
        try:
            for probe in reversed(probes):
                probe.close()
        finally:
            try:
                # The cluster runs the visor from this template. Managed stop
                # checks that its bytes still match the launch record.
                if can_stop:
                    deployment("stop", "-s")
            finally:
                template.write_bytes(original)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--work-dir", required=True, type=Path)
    parser.add_argument("--repo-dir", required=True, type=Path)
    parser.add_argument("--tcp-iface", default="eth0")
    parser.add_argument("--probe", required=True, type=Path)
    args = parser.parse_args()
    run(args.work_dir.resolve(), args.repo_dir.resolve(), args.tcp_iface, args.probe.resolve())
