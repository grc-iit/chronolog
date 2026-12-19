"""Stands in for deploy_local.sh in test_instance.py; the fake tree's deploy_local.sh execs it.

It launches "daemons" (copies of bash that only wait) and leaves the files deploy_local.sh and the daemons
leave: generated configs, lifecycle records through deployment_lifecycle.record_process, the manifest, each
daemon's <config>.lifecycle.json, and launch logs. `<work_dir>/stub.json` scripts what goes wrong:

  start            "ok", "exit" (the visor logs an error and exits), "never_ready", "dies" (a keeper is gone
                   after the script succeeded), "half" (exits after the visor and the grapher)
  stop             0, 27 (incomplete, every daemon left), 1 (stopped, unconfirmed WAL events), "busy" (refused
                   before the manifest changes, as when control.lock is held) or "vanish" (the daemons are gone
                   and the stop is still refused with -27)
  restart          "ok" or "exit"
  hold             a path; the command waits (at most 20 s) until that file exists
  linger           when true, each daemon is a child of a process that does not reap it, so a test can
                   leave that daemon as a zombie
"""
import contextlib
import json
import os
import pathlib
import signal
import subprocess
import sys
import time

LAUNCH_LOG_LINES = 60


def main() -> int:
    argv = sys.argv[1:]
    work = pathlib.Path(argv[argv.index("-w") + 1])
    sys.path.insert(0, str(work / "tools/deploy"))
    import deployment_lifecycle as lifecycle

    script = json.loads((work / "stub.json").read_text())
    with open(work / "calls.jsonl", "a") as calls:
        calls.write(json.dumps({"argv": argv, "env": {key: os.environ.get(key) for key in
                                                      ("PYTHONPATH", "LD_LIBRARY_PATH", "WAL_ENABLED")}}) + "\n")
    conf, monitor = work / "conf", work / "monitor"
    manifest_path = lifecycle.manifest_path(work)

    def hold():
        deadline = time.monotonic() + 20
        while script.get("hold") and not pathlib.Path(script["hold"]).exists() and time.monotonic() < deadline:
            time.sleep(0.001)

    def publish(record, state, **rest):
        fields = {key: record[key] for key in (*lifecycle.IDENTITY, "deployment_id")}
        lifecycle.atomic_json(record["status_file"], {**fields, "state": state, "status": 0, **rest})

    def launch(component, config, deployment, ready=True):
        log = monitor / f"{config.name.replace('-conf', '').removesuffix('.json')}.launch.log"
        log.write_text("".join(f"line {n}\n" for n in range(LAUNCH_LOG_LINES)))
        os.environ["CHRONOLOG_DEPLOYMENT_ID"] = deployment
        binary = work / "bin" / f"chrono-{component}"
        command = [str(binary), "-c", f"read -t 60 _ <> {work / 'fifo'}", "daemon", "--config", str(config)]
        if script.get("linger"):
            # The parent sleeps and does not wait, so killing the child leaves a zombie of that pid.
            holder_src = (
                "import os, sys, time\n"
                "pid = os.fork()\n"
                "if pid == 0:\n"
                "    os.execv(sys.argv[1], sys.argv[1:])\n"
                "    os._exit(127)\n"
                "os.write(1, b'%d\\n' % pid)\n"
                "time.sleep(60)\n"
            )
            holder = subprocess.Popen([sys.executable, "-c", holder_src, *command], stdin=subprocess.DEVNULL,
                                      stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, start_new_session=True)
            with (monitor / "holders").open("a") as handle:
                handle.write(f"{holder.pid}\n")
            child_pid = int(holder.stdout.readline())
        else:
            # Waits for input that never comes; the 60 s bound ends it if a test is killed.
            child = subprocess.Popen(command, stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
                                     stderr=subprocess.DEVNULL, start_new_session=True)
            child_pid = child.pid
        # Poll quickly, but keep the old ~5 s window for the process identity to show up.
        identity_deadline = time.monotonic() + 5
        while time.monotonic() < identity_deadline:
            observed = lifecycle.process_identity(child_pid)
            if observed and observed.get("executable") == str(binary) and observed.get("argv"):
                break
            time.sleep(0.001)
        record = lifecycle.record_process(work, child_pid, binary, config, component)
        if ready:
            publish(record, "Running")
        return record

    def kill(record):
        with contextlib.suppress(ProcessLookupError):
            os.kill(record["pid"], signal.SIGKILL)
        try:
            os.waitpid(record["pid"], 0)  # a child of this process stays a zombie otherwise
        except ChildProcessError:
            pass
        gone_deadline = time.monotonic() + 5
        while time.monotonic() < gone_deadline:
            if lifecycle.proved_gone(record):
                return
            time.sleep(0.001)

    if "-d" in argv:
        hold()
        if script["start"] == "exit":
            (monitor / "chrono-visor.launch.log").write_text(
                "".join(f"line {n}\n" for n in range(LAUNCH_LOG_LINES)) + "Could not initialize hg_class\n")
            print(json.dumps({"status": -27, "exited": True, "reason": "launched service exited during startup"}))
            return 27
        manifest_path.parent.mkdir(parents=True, exist_ok=True)
        for path in manifest_path.parent.glob("*.json"):
            path.unlink()
        for path in conf.glob("chrono-*-conf-*.json"):
            path.unlink()
        keepers, groups = int(argv[argv.index("-k") + 1]), int(argv[argv.index("-r") + 1])
        template = json.loads((conf / "default-chrono-conf.json").read_text())
        if "--wal" in argv:
            template["chrono_keeper"]["WAL"]["enabled"] = True
        if "--live-tail" in argv:
            template["chrono_keeper"]["DataStoreInternals"]["live_tail_read"] = True
        (conf / "chrono-client-conf.json").write_text((conf / "default-chrono-client-conf.json").read_text())
        deployment = f"deployment-{time.time_ns()}"
        manifest = {"id": deployment, "state": "starting", "records": [], "keepers": []}
        lifecycle.atomic_json(manifest_path, manifest)
        plan = [("visor", "chrono-visor-conf.json")]
        plan += [(kind, f"chrono-{kind}-conf-{n}.json") for kind, count in
                 (("grapher", groups), ("player", groups), ("keeper", keepers)) for n in range(1, count + 1)]
        if script["start"] == "half":
            plan = plan[:2]
        for component, name in plan:
            (conf / name).write_text(json.dumps(template))
            ready = script["start"] != "never_ready" or component != "keeper"
            manifest["records"].append(launch(component, conf / name, deployment, ready))
            lifecycle.atomic_json(manifest_path, manifest)
        if script["start"] == "half":
            return 27
        if script["start"] == "dies":
            kill(manifest["records"][-1])
        manifest["state"] = "running"
        lifecycle.atomic_json(manifest_path, manifest)
        return 0

    manifest = json.loads(manifest_path.read_text()) if manifest_path.exists() else None
    if "-s" in argv:
        hold()
        if script["stop"] == "busy":
            print(json.dumps({"operation": "stop", "aggregate": True, "status": -27, "reason": "control.lock is held"}))
            return 27
        if script["stop"] == "vanish":
            # Refused, and nothing is left for a later status to point at. These processes are not
            # children of this command, so signal them together instead of kill()'s 5 s wait each.
            for record in manifest["records"]:
                with contextlib.suppress(ProcessLookupError):
                    os.kill(record["pid"], signal.SIGKILL)
            deadline = time.monotonic() + 1
            pending = list(manifest["records"])
            while pending and time.monotonic() < deadline:
                pending = [record for record in pending if not lifecycle.proved_gone(record)]
                time.sleep(0.001)
            manifest["state"] = "stopped"
            lifecycle.atomic_json(manifest_path, manifest)
            print(json.dumps({"operation": "stop", "aggregate": True, "status": -27, "reason": "budget expired"}))
            return 27
        manifest["state"] = "stopping"
        lifecycle.atomic_json(manifest_path, manifest)
        if script["stop"] == 27:
            print(json.dumps({"operation": "stop", "aggregate": True, "status": -27, "reason": "budget expired"}))
            return 27
        for record in manifest["records"]:
            kill(record)
            publish(record, "Stopped", native_proof={"complete": True, "abt_uninitialized": True,
                                                     "application_handles": 0})
        manifest["state"] = "stopped"
        lifecycle.atomic_json(manifest_path, manifest)
        print(json.dumps({"operation": "stop", "aggregate": True, "status": 0, "reason": "done"}))
        return script["stop"]

    index = argv[argv.index("--restart-keeper") + 1]
    config = conf / f"chrono-keeper-conf-{index}.json"
    if script["restart"] == "exit":
        (monitor / f"chrono-keeper-{index}.launch.log").write_text("cannot recover the WAL\n")
        print(json.dumps({"operation": "restart-keeper", "status": -27, "exited": True, "reason": "keeper exited"}))
        return 3
    record = launch("keeper", config, manifest["id"])
    manifest["records"] = [old for old in manifest["records"] if old["config"] != str(config)] + [record]
    lifecycle.atomic_json(manifest_path, manifest)
    return 0


if __name__ == "__main__":
    sys.exit(main())
