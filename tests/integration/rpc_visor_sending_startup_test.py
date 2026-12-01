#!/usr/bin/env python3
"""Check installed visor startup and retirement with a test-only Margo probe.

Set WORK_DIR to the ChronoLog install and BUILD_DIR to its build tree.
Run with the shared test host available and pass a new --logs directory.
"""
import argparse
import contextlib
import json
import os
from pathlib import Path
import socket
import subprocess
import time

def available_ports():
    with contextlib.ExitStack() as stack:
        sockets = [stack.enter_context(socket.socket()) for _ in range(4)]
        for listener in sockets:
            listener.bind(("127.0.0.1", 0))
        return [listener.getsockname()[1] for listener in sockets]


def run(transport, installed, probe, directory):
    directory.mkdir(parents=True)
    old, fresh, registry, portal = available_ports()
    catalog = directory / "catalog.sqlite"
    history = catalog.with_suffix(".sqlite.sender-ports")
    config = directory / "config.json"
    state_path = directory / "config.json.lifecycle.json"
    raw = json.loads((installed / "conf/default-chrono-conf.json").read_text())
    visor = raw["chrono_visor"]
    visor["catalog_db_path"] = str(catalog)
    visor["Monitoring"]["monitor"]["file"] = str(directory / "visor.log")
    for field, port in (("VisorKeeperRegistryService", registry), ("VisorClientPortalService", portal)):
        visor[field]["rpc"].update(protocol_conf=transport, service_ip="127.0.0.1", service_base_port=port)
    config.write_text(json.dumps(raw))
    env = dict(os.environ, FI_TCP_IFACE="lo", FI_SOCKETS_IFACE="lo",
               LD_PRELOAD=str(probe))
    for key in ("NA_OFI_OP_RETRY_TIMEOUT", "FI_TCP_MAX_SAVED", "CHRONOLOG_DEPLOYMENT_ID",
                "CHRONOLOG_DEPLOYMENT_ROOT", "CHRONOLOG_DEPLOYMENT_GUARD",
                "CHRONOLOG_TEST_VISOR_SENDING_PORT", "CHRONOLOG_TEST_VISOR_SENDING_INIT_FAIL"):
        env.pop(key, None)

    def launch(name, **override):
        log = directory / f"{name}.log"
        state_path.unlink(missing_ok=True)
        with log.open("w") as output:
            process = subprocess.Popen([installed / "bin/chrono-visor", "--config", config],
                                       env=env | override, cwd=directory, stdout=output, stderr=subprocess.STDOUT)
        return process, log

    def await_exit(process, seconds=7):
        try:
            return process.wait(timeout=seconds)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait()
            raise

    # This port was superseded 60 seconds ago. A keeper can still send its
    # old reply because the keeper retains the default 120-second retry.
    record = f"{old} {int(time.time()) - 60}\n"
    history.write_text(record)
    process, log = launch("refused", CHRONOLOG_TEST_VISOR_SENDING_PORT=str(old),
                          CHRONOLOG_DEPLOYMENT_ID="visor-sending-startup-test")
    assert await_exit(process) == 1, log
    assert log.read_text().count("visor-init mode=") == 1, log
    assert "visor-init mode=client retry=10000 saved=1024" in log.read_text(), log
    terminal = json.loads(state_path.read_text())
    proof = terminal["native_proof"]
    assert terminal["state"] == "Stopped" and proof["complete"] and proof["abt_uninitialized"], terminal
    assert proof["initialized_mids"] == proof["finalized_mids"] == 1, proof
    assert history.read_text() == record

    process, log = launch("native-failed", CHRONOLOG_TEST_VISOR_SENDING_INIT_FAIL="1",
                          CHRONOLOG_DEPLOYMENT_ID="visor-sending-startup-test")
    assert await_exit(process) == 1, log
    assert log.read_text().count("visor-init mode=") == 1, log
    assert "Could not initialize the sending engine" in log.read_text(), log
    assert history.read_text() == record

    process, log = launch("fresh", CHRONOLOG_TEST_VISOR_SENDING_PORT=str(fresh),
                          NA_OFI_OP_RETRY_TIMEOUT="18000", FI_TCP_MAX_SAVED="96")
    try:
        until = time.monotonic() + 7
        while time.monotonic() < until and process.poll() is None:
            if state_path.exists():
                state = json.loads(state_path.read_text())
                if state["state"] == "Running":
                    assert state["native_proof"]["initialized_mids"] == 3, state
                    break
            time.sleep(.02)
        else:
            raise RuntimeError(f"Fresh process failed to start: {log}")
        observed = [line for line in log.read_text().splitlines() if line.startswith("visor-init ")]
        assert observed == [
            "visor-init mode=client retry=18000 saved=96",
            "visor-init mode=server retry=18000 saved=96",
            "visor-init mode=server retry=18000 saved=96",
        ], log
        assert f"{fresh} 0\n" in history.read_text()
        process.terminate()
        assert await_exit(process) == 0, log
        proof = json.loads(state_path.read_text())["native_proof"]
        assert proof["complete"] and proof["abt_uninitialized"], proof
        assert proof["initialized_mids"] == proof["finalized_mids"] == 3, proof
    finally:
        if process.poll() is None:
            process.kill()
            process.wait()

    print(f"{transport}: refused recent port and retired 1 MID, failed before serving on injected native error, "
          "preserved overrides, and retired all 3 MIDs after successful startup.", flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--logs", type=Path, required=True)
    parser.add_argument("--protocol", choices=("ofi+tcp", "ofi+sockets"))
    args = parser.parse_args()
    installed = Path(os.environ["WORK_DIR"]).resolve()
    probe = (Path(os.environ["BUILD_DIR"]) /
             "tests/integration/watermark-replay/librpc_visor_sending_init_probe.so").resolve()
    if not probe.is_file():
        parser.error(f"Cannot find the built startup probe at {probe}")
    logs = args.logs.resolve()
    logs.mkdir(parents=True)
    for protocol in (args.protocol,) if args.protocol else ("ofi+tcp", "ofi+sockets"):
        run(protocol, installed, probe, logs / protocol)
