"""Stand-ins for the programs and sessions of the melting point demo, without pytest, for its driver's Python."""

import os
import sys
from types import SimpleNamespace


# Stands in for chronolog-mcp and for the environment's Python, which starts the runners.
FAKE_SERVER = f"""#!{sys.executable}
import json, os, signal, socket, sys
arguments = sys.argv[1:]
value = lambda name: arguments[arguments.index(name) + 1]
signal.signal(signal.SIGTERM, lambda *_: sys.exit(0))
with open(os.environ["STARTED"], "a") as out:
    out.write(json.dumps({{"arguments": arguments, "environment": dict(os.environ), "pid": os.getpid()}}) + "\\n")
if "--directory" in arguments:
    os.makedirs(value("--directory"), exist_ok=True)
with socket.create_server(("127.0.0.1", int(value("--port")))) as server:
    while True:
        server.accept()[0].close()
"""


def fake_stack(directory):
    install = directory / "install"
    for name in ("bin/chronolog-mcp", "venv/bin/python"):
        (install / name).parent.mkdir(parents=True)
        (install / name).write_text(FAKE_SERVER)
        (install / name).chmod(0o755)
    (directory / "instance").mkdir()
    return SimpleNamespace(install=install, work=directory / "instance", client_conf=directory / "client.json",
                           env=dict(os.environ, STARTED=str(directory / "started.jsonl"), FI_TCP_IFACE="lo",
                                    CHRONOLOG_HOME=str(directory / "shared-state")))


class FakeSessions:
    """Each session runs for some polls, or until it is ended when it has none."""

    def __init__(self, polls=2, on_poll=lambda sessions, name: None):
        self.default, self.on_poll = polls, on_poll
        self.starts, self.left, self.ended, self.findings, self.reasons = [], {}, [], set(), {}

    def start(self, agent, servers, prompt):
        name = f"{agent}-session-{1 + sum(entry['agent'] == agent for entry in self.starts)}"
        self.starts.append({"agent": agent, "servers": servers, "prompt": prompt, "session": name})
        self.left[name] = self.default
        return name

    def running(self, session):
        if session in self.ended:
            return False
        self.on_poll(self, session)
        if self.left[session] is not None:
            self.left[session] -= 1
        return self.left[session] is None or self.left[session] > 0

    def end(self, session):
        self.ended.append(session)

    def calls(self, session):
        call = {"tool": "context_remember", "arguments": {"kind": "finding"}, "answer": {"verdict": "durable"}}
        return [call] if session in self.findings else []

    def answer(self, session):
        return f"answer of {session}"

    def tokens(self, session):
        return {"input": 3, "output": 1}

    def technical(self, session):
        return self.reasons.get(session, [])

    def close(self):
        pass
