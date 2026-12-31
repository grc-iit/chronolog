"""Write the runner's data to ChronoLog.

Recorder starts this module as a process of its own and exchanges one JSON line per record with it. The process holds
the only native ChronoLog client, so it can run where the client can reach the keepers.
"""

import argparse
import json
import os
from pathlib import Path
import select
import subprocess
import sys
import threading
import time


ACTOR = "runner"
ANSWER_SECONDS = 30
CLOSE_SECONDS = 20
WRITE_TIMEOUT_MS = 5000
WRITE_ATTEMPTS = 3
CHRONICLE_EXISTS = -6


class RecordError(RuntimeError):
    pass


class Recorder:
    """The runner's side. Threads may share one."""

    def __init__(self, command, env, log):
        self.log = Path(log)
        self._lock = threading.Lock()
        self._buffer = b""
        self._broken = None
        with self.log.open("ab") as errors:
            self.process = subprocess.Popen(command, env=env, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                            stderr=errors, start_new_session=True)

    def append(self, story, kind, content, attributes, *, durable=False, last=False):
        """Write one record and return its event id. last closes the story after it."""
        request = {"story": story, "kind": kind, "content": content, "attributes": attributes,
                   "durable": durable, "last": last}
        with self._lock:
            if self._broken is None:
                try:
                    self.process.stdin.write(json.dumps(request).encode() + b"\n")
                    self.process.stdin.flush()
                    answer = json.loads(self._line(time.monotonic() + ANSWER_SECONDS))
                except (OSError, EOFError, TimeoutError, ValueError) as error:
                    self._broken = str(error) or type(error).__name__
                    self.process.kill()
            if self._broken is not None:
                raise RecordError(f"{kind} of {story} was not written: {self._broken}; see {self.log}")
        if "error" in answer:
            raise RecordError(f"{kind} of {story} was not written: {answer['error']}")
        return answer["event"]

    def _line(self, deadline):
        while b"\n" not in self._buffer:
            if not select.select([self.process.stdout], [], [], max(0, deadline - time.monotonic()))[0]:
                raise TimeoutError(f"no answer from the recorder in {ANSWER_SECONDS:g} s")
            data = os.read(self.process.stdout.fileno(), 65536)
            if not data:
                raise EOFError("the recorder ended")
            self._buffer += data
        line, self._buffer = self._buffer.split(b"\n", 1)
        return line

    def close(self):
        """Let the process release its stories and end."""
        with self._lock:
            self._broken = self._broken or "the recorder was closed"
            for stream in (self.process.stdin, self.process.stdout):
                try:
                    stream.close()
                except OSError:
                    pass  # The process is gone and left unread input behind.
            try:
                self.process.wait(CLOSE_SECONDS)
            except subprocess.TimeoutExpired:
                self.process.kill()
                self.process.wait()


class Writer:
    """The process's side: one client and the stories it has open."""

    def __init__(self, conf, chronicle):
        import py_chronolog_client as chronolog

        def endpoint(service):
            rpc = service["rpc"]
            return (rpc["protocol_conf"], rpc["service_ip"], int(rpc["service_base_port"]),
                    int(rpc["service_provider_id"]))

        services = json.loads(Path(conf).read_text(encoding="utf-8"))["chrono_client"]
        self.chronolog = chronolog
        self.chronicle = chronicle
        self.stories = {}
        self.client = chronolog.Client(
            chronolog.ClientPortalServiceConf(*endpoint(services["VisorClientPortalService"])),
            chronolog.ClientQueryServiceConf(*endpoint(services["ClientQueryService"])))
        self._require(self.client.Connect(), "connect")
        status = int(self.client.CreateChronicle(chronicle))
        if status != CHRONICLE_EXISTS:
            self._require(status, f"create chronicle {chronicle}")

    @staticmethod
    def _require(status, action):
        if int(status) != 0:
            raise RecordError(f"ChronoLog refused to {action}: status {int(status)}")

    def write(self, request):
        story = request["story"]
        if story not in self.stories:
            status, handle = self.client.AcquireStory(self.chronicle, story)
            self._require(status, f"acquire {story}")
            self.stories[story] = handle
        options = self.chronolog.LogEventOptions()
        options.durability = (self.chronolog.Durability.Durable if request["durable"]
                              else self.chronolog.Durability.Accepted)
        options.timeout_ms, options.attempts = WRITE_TIMEOUT_MS, WRITE_ATTEMPTS
        try:
            result = self.stories[story].append_event(
                json.dumps(request["content"]), kind=request["kind"], actor=ACTOR,
                attributes=request["attributes"], options=options)
        finally:
            if request["last"]:
                self.release(story)
        self._require(result.status, "store it")
        return {"chronicle": self.chronicle, "story": story, "time": str(result.timestamp),
                "client_id": str(self.client.client_id()), "index": str(result.event_index)}

    def release(self, story):
        del self.stories[story]
        self.client.ReleaseStory(self.chronicle, story)

    def close(self):
        for story in list(self.stories):
            self.release(story)
        self.client.Disconnect()


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--client-conf", type=Path, required=True)
    parser.add_argument("--chronicle", required=True)
    args = parser.parse_args(argv)
    # The native client may print to standard output, which carries the answers.
    answers = os.fdopen(os.dup(1), "w", encoding="utf-8")
    os.dup2(2, 1)
    writer = Writer(args.client_conf, args.chronicle)
    try:
        for line in sys.stdin:
            try:
                answer = {"event": writer.write(json.loads(line))}
            except Exception as error:  # The runner decides what a record that was not written means.
                answer = {"error": f"{type(error).__name__}: {error}" if not isinstance(error, RecordError)
                          else str(error)}
            print(json.dumps(answer), file=answers, flush=True)
    finally:
        writer.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
