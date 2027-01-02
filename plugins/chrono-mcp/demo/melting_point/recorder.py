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
CLAIM_ANSWER_SECONDS = 60
CLOSE_SECONDS = 20
WRITE_TIMEOUT_MS = 5000
WRITE_ATTEMPTS = 3
CLAIM_ASK_FOR_MS = 10000
CLAIM_LOOK_UP_FOR_MS = 20000
CHRONICLE_EXISTS = -6

TASK_ANSWERS = {
    "Start": "start",
    "StartUnconfirmed": "start_unconfirmed",
    "AlreadyYours": "already_yours",
    "Held": "held",
    "Done": "done",
    "FailedBefore": "failed_before",
    "Lost": "lost",
    "Unknown": "unknown",
    "Refused": "refused",
}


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

    @property
    def broken(self):
        with self._lock:
            return self._broken is not None

    def _exchange(self, request, timeout_seconds):
        with self._lock:
            if self._broken is None:
                try:
                    self.process.stdin.write(json.dumps(request).encode() + b"\n")
                    self.process.stdin.flush()
                    return json.loads(self._line(time.monotonic() + timeout_seconds, timeout_seconds)), None
                except (OSError, EOFError, TimeoutError, ValueError) as error:
                    self._broken = str(error) or type(error).__name__
                    self.process.kill()
            return None, f"{self._broken}; see {self.log}"

    def append(self, story, kind, content, attributes, *, durable=False, last=False):
        """Write one record and return its event id. last closes the story after it."""
        request = {"story": story, "kind": kind, "content": content, "attributes": attributes,
                   "durable": durable, "last": last}
        answer, broken = self._exchange(request, ANSWER_SECONDS)
        if broken is not None:
            raise RecordError(f"{kind} of {story} was not written: {broken}")
        if "error" in answer:
            raise RecordError(f"{kind} of {story} was not written: {answer['error']}")
        return answer["event"]

    def start_task(self, task_type, parameters, steps, holder, seconds, note="", after=0):
        """Claim a task through the recorder. Missing answers count as unknown."""
        request = {"op": "start_task", "type": task_type, "parameters": parameters, "steps": steps,
                   "holder": holder, "seconds": seconds, "note": note, "after": after}
        answer, broken = self._exchange(request, CLAIM_ANSWER_SECONDS)
        if broken is not None:
            return {"answer": "unknown", "reason": f"no answer from the recorder: {broken}", "recorder_gone": True}
        if "error" in answer:
            return {"answer": "unknown", "reason": answer["error"]}
        return answer

    def finish_task(self, task, number, outcome, result=None, text="", error_type=""):
        """Finish a task claim through the recorder."""
        request = {"op": "finish_task", "task": task, "number": number, "outcome": outcome,
                   "result": result, "text": text, "error_type": error_type}
        answer, broken = self._exchange(request, CLAIM_ANSWER_SECONDS)
        if broken is not None:
            return {"answer": "unknown", "reason": f"no answer from the recorder: {broken}", "recorder_gone": True}
        if "error" in answer:
            return {"answer": "unknown", "reason": answer["error"]}
        return answer

    def release_task(self, task, number):
        """Release a task claim through the recorder."""
        request = {"op": "release_task", "task": task, "number": number}
        answer, broken = self._exchange(request, CLAIM_ANSWER_SECONDS)
        if broken is not None:
            return {"status": -1, "error": broken}
        return answer

    def _line(self, deadline, timeout_seconds):
        while b"\n" not in self._buffer:
            if not select.select([self.process.stdout], [], [], max(0, deadline - time.monotonic()))[0]:
                raise TimeoutError(f"no answer from the recorder in {timeout_seconds:g} s")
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
        self._claims = None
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

    def _task_claims(self):
        if self._claims is None:
            self._claims = self.chronolog.TaskClaims(
                self.client, self.chronicle, ask_for_ms=CLAIM_ASK_FOR_MS, look_up_for_ms=CLAIM_LOOK_UP_FOR_MS)
        return self._claims

    @staticmethod
    def _event_dict(event_id):
        if event_id is None:
            return None
        return {"chronicle": event_id.chronicle, "story": event_id.story, "time": str(event_id.time),
                "client_id": str(event_id.client_id), "index": str(event_id.index)}

    @classmethod
    def _claim_dict(cls, claim):
        if claim is None:
            return None
        return {
            "chronicle": claim.chronicle, "task": claim.task, "holder": claim.holder, "note": claim.note,
            "request_id": claim.request_id, "number": int(claim.number), "claimed_at": int(claim.claimed_at),
            "until": int(claim.until), "state": claim.state.name.lower(), "result": cls._event_dict(claim.result),
        }

    @classmethod
    def _result_dict(cls, result, rounded=()):
        answer = TASK_ANSWERS.get(result.answer.name, result.answer.name.lower())
        return {
            "answer": answer, "status": int(result.status), "task": result.task,
            "rounded": [list(item) for item in rounded], "reason": result.reason, "now": int(result.now),
            "claim": cls._claim_dict(result.claim), "previous": cls._claim_dict(result.previous),
            "outcome_record": cls._event_dict(result.outcome_record), "record_missing": bool(result.record_missing),
        }

    def start_task(self, request):
        named = self.chronolog.task_name(request["type"], request.get("parameters"), request.get("steps"))
        result = self._task_claims().start(
            named.name, request["holder"], seconds=int(request["seconds"]),
            note=request.get("note", ""), after=int(request.get("after", 0)))
        return self._result_dict(result, named.rounded)

    def finish_task(self, request):
        state = (self.chronolog.TaskClaimState.Failed if request["outcome"] == "failed"
                 else self.chronolog.TaskClaimState.Done)
        ev = request.get("result")
        event_id = (self.chronolog.EventId(ev["chronicle"], ev["story"], int(ev["time"]),
                                           int(ev["client_id"]), int(ev["index"]))
                    if ev is not None else None)
        result = self._task_claims().finish(
            request["task"], int(request["number"]), state, result=event_id,
            text=request.get("text", ""), error_type=request.get("error_type", ""))
        return self._result_dict(result)

    def release_task(self, request):
        reply = self.client.ReleaseTaskClaim(self.chronicle, request["task"], int(request["number"]))
        return {"status": int(reply.status), "claim": self._claim_dict(reply.claim)}

    def handle(self, request):
        op = request.get("op")
        if op is None:
            return {"event": self.write(request)}
        if op == "start_task":
            return self.start_task(request)
        if op == "finish_task":
            return self.finish_task(request)
        if op == "release_task":
            return self.release_task(request)
        raise RecordError(f"unknown recorder operation: {op}")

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
                answer = writer.handle(json.loads(line))
            except Exception as error:  # The runner decides what a record that was not written means.
                answer = {"error": f"{type(error).__name__}: {error}" if not isinstance(error, RecordError)
                          else str(error)}
            print(json.dumps(answer), file=answers, flush=True)
    finally:
        writer.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
