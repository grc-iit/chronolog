"""Play the demo from the returned tools and scheduler messages."""

from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
import sys

from .background import ERROR_ATTRIBUTE, TOPICS


JOBS = json.loads(Path(__file__).with_name("jobs.json").read_text(encoding="utf-8"))
# Each rule starts with a symptom from submit_job and names the change to try.
SYMPTOMS = (
    ("out of memory", "out_of_memory", "--mem=64G"),
    ("libmpi.so.40", "wrong_module", "module load openmpi/4.1"),
    ("time limit is invalid", "partition_limit", "--time=30"),
)
FIXES = {
    "--mem=64G": ("memory_gb", 64),
    "--mem=48G": ("memory_gb", 48),
    "module load openmpi/4.1": ("mpi_module", "openmpi/4.1"),
    "--time=30": ("time_minutes", 30),
}


def answered_calls(messages):
    pending = {}
    for message in messages:
        for call in message.get("tool_calls") or ():
            function = call["function"]
            pending[call["id"]] = (function["name"], json.loads(function["arguments"]))
        if message["role"] == "tool":
            try:
                answer = json.loads(message["content"])
            except ValueError:
                answer = {}
            name, arguments = pending.pop(message["tool_call_id"])
            yield name, arguments, answer


def reason(answer):
    message = answer.get("message", "")
    return next(((error, fix) for symptom, error, fix in SYMPTOMS if symptom in message), (None, None))


def memory_fixes(calls):
    fixes = {}
    for name, _, answer in calls:
        if name not in ("context_search", "context_latest"):
            continue
        events = answer.get("events") or ()
        for event in reversed(events) if name == "context_search" else events:
            if event.get("kind") != "failure" or event.get("replaced_by"):
                continue
            attributes = event.get("attributes") or {}
            fix = attributes.get("fix")
            if fix in FIXES:
                fixes[attributes.get("app"), attributes.get("partition")] = fix
    return fixes


def next_calls(request):
    messages = request["messages"]
    jobs = json.loads(messages[1]["content"])
    tools = {tool["function"]["name"] for tool in request["tools"]}
    calls = list(answered_calls(messages))
    names = {name for name, _, _ in calls}
    opened = {arguments["name"]: result["session_handle"] for name, arguments, result in calls
              if name == "context_open" and result.get("verdict") == "open"}

    # A produces the failures. B and C consult shared memory before submitting.
    if jobs != JOBS["A"] and "submit_job" not in names:
        if "context_search" in tools:
            if "context_search" not in names:
                since = (datetime.now(timezone.utc) - timedelta(hours=1)).isoformat()
                return [("context_search", {"kinds": ["failure"], "since": since})]
        else:
            if "context_open" not in names:
                return [("context_open", {"name": story, "access": "read_only"}) for story in TOPICS]
            if opened and "context_latest" not in names:
                return [("context_latest", {"session_handle": handle, "n": 3, "until": "now"})
                        for handle in opened.values()]
            if "context_close" not in names and opened:
                return [("context_close", {"session_handle": handle}) for handle in opened.values()]

    fixes = memory_fixes(calls)
    notes = []
    for job in jobs:
        attempts = [(arguments, answer) for name, arguments, answer in calls
                    if name == "submit_job" and arguments["name"] == job["name"]]
        if not attempts:
            fix = fixes.get((job["app"], job["partition"]))
            candidate = dict(job)
            if fix:
                field, value = FIXES[fix]
                candidate[field] = value
            return [("submit_job", candidate)]
        last_job, last_reply = attempts[-1]
        if last_reply.get("outcome") == "completed":
            if len(attempts) > 1:
                failed_job, failure = attempts[-2]
                error, fix = reason(failure)
                if error:
                    notes.append((job, failed_job, failure, error, fix))
            continue
        _, fix = reason(last_reply)
        if not fix:
            return []
        field, value = FIXES[fix]
        if last_job[field] == value:
            return []
        return [("submit_job", dict(last_job, **{field: value}))]

    if notes and "context_remember" not in names:
        write = next((result for name, arguments, result in calls
                      if name == "context_open" and arguments.get("create")), None)
        if write is None:
            return [("context_open", {"name": "run-notes", "create": True})]
        if write.get("verdict") != "open":
            return []
        write_handle = write["session_handle"]
        return [
            ("context_remember", {
                "session_handle": write_handle, "operation_id": f"failure-{job['name']}",
                "kind": "failure",
                "attributes": {"app": job["app"], "partition": job["partition"], ERROR_ATTRIBUTE: error, "fix": fix},
                "content": (f"Submitted {json.dumps(failed_job)}. {failure['message']} Retried with {fix}; "
                            "the simulated scheduler confirmed that the job completed."),
            })
            for job, failed_job, failure, error, fix in notes
        ]
    return []


def completion(request):
    calls = next_calls(request)
    message = {"role": "assistant", "content": "Finished the scripted steps."}
    if calls:
        turn = len(request["messages"])
        message = {"role": "assistant", "content": None, "tool_calls": [
            {"id": f"call-{turn}-{index}", "type": "function",
             "function": {"name": name, "arguments": json.dumps(arguments)}}
            for index, (name, arguments) in enumerate(calls)
        ]}
    # The stand-in reports UTF-8 bytes divided by four as an estimate of model token counts.
    usage = {
        "prompt_tokens": (len(json.dumps([request["messages"], request["tools"]]).encode()) + 3) // 4,
        "completion_tokens": (len(json.dumps(message).encode()) + 3) // 4,
    }
    return {"choices": [{"message": message}], "usage": usage}


class Handler(BaseHTTPRequestHandler):
    def do_POST(self):
        if self.path != "/v1/chat/completions":
            self.send_error(404)
            return
        request = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        answer = json.dumps(completion(request)).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(answer)))
        self.end_headers()
        self.wfile.write(answer)

    def log_message(self, *_args):
        pass


def main():
    address = Path(sys.argv[1])
    with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
        temporary = address.with_suffix(".tmp")
        temporary.write_text(str(server.server_port))
        temporary.rename(address)
        server.serve_forever()


if __name__ == "__main__":
    main()
