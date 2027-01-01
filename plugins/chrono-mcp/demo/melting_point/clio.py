"""Run the agents in a CLIO server of the demo's own, apart from the user's."""

import gzip
import json
from pathlib import Path
import subprocess
import time
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

from failure_memory.audit import _time_ns
from failure_memory.demo import CHILD_TAG, check_interrupt, free_port, stop_child, wait_child


PYTHON = Path("/usr/lib/CLIO Desktop/gact-runtime/python/bin/python3.14")
HOME = Path("~/.cache/chronolog-melting-demo/clio").expanduser()
TRUST = "import sys; from clio_agent.ui.cli import main; sys.argv[0] = 'clio-agent'; sys.exit(main())"
SERVER_SECONDS = 120
# A new home first downloads CLIO's plugin catalog. Until then the first message is refused.
NEW_HOME_SECONDS = 240
BUSY_SECONDS = 10
CANCEL_SECONDS = 60
STOP_SECONDS = 20
POLL_SECONDS = 1
OVER = ("idle", "cancelled", "error")

# What an agent needs from each server. Without these a campaign says nothing about the model.
NEEDED = {
    "chronolog": tuple(f"chronolog_context_{name}" for name in ("open", "remember", "search", "recall", "follow")),
    "lammps": tuple(f"lammps_{name}" for name in ("submit_run", "run_status", "stop_run", "list_my_runs")),
}
ALLOWED_TOOLS = frozenset((
    "write_todos", "search_tools", "submit", "wait_tasks", "plan_enter", "plan_exit", "plan_update",
    "create_artifact", "show_in_workbench", "create_a2ui_surface", "update_a2ui_components",
    "update_a2ui_data_model",
))
# Tools of CLIO 0.9.7.8 through which an agent could look up copper's melting point, read other agents' work past
# ChronoLog, start more agents or stop ChronoLog. A tool that is in neither list makes a campaign technical.
DENIED_TOOLS = tuple("""
    ask_user browser_act browser_close browser_evaluate browser_navigate browser_open browser_pages browser_read
    browser_screenshot browser_snapshot browser_wait cancel_tasks capture_a2ui_surface chronolog_instance_control
    chronolog_instance_list connected_data_connect connected_data_download connected_data_index connected_data_open
    connected_data_release connected_data_status connected_data_write create_memory cron_create cron_delete
    cron_list delete_a2ui_surface draft_alternatives export_measurements forget_memory fork fs_edit_file
    fs_git_commit fs_glob fs_list_directory fs_read_file fs_search_text fs_write_file get_task_result goal_status
    inspect_a2ui_surface knowledge_create knowledge_edit knowledge_open knowledge_related knowledge_search
    latex_build latex_locate latex_outline link list_models literature_lookup literature_search load_skill log_entry
    look_at_view loop_wakeup make_plugin manage_runtime_package memory_read memory_search observe_tasks offer_plugin
    open_stream optimize_report_shown optimize_scope pause_agent prepare_document prepare_document_runtime
    prepare_execution_runtime publish_dashboard_report query_log query_tasks raise_alert_card read_stream
    recall_context refresh_provider_models restart_agent resume_agent run_flow run_python run_workflow
    send_agent_message session_read_context_frame session_read_summary session_record session_search
    set_connector_value set_goal set_loop set_status shell_bash spawn_agent_task spawn_agents_parallel
    spawn_skill_task stop_stream update_memory usage view_image view_pdf wait_for web_fetch web_search
    workspace_resource_inspect workspace_resource_list workspace_resource_read workspace_resource_search
    workspace_resource_structure workspace_resource_wait
""".split())
# The task claim tools of chronolog-mcp. Agents get them only in the arm in which they claim, so that the other arms
# offer the model the same tools as before.
TASK_TOOLS = tuple(f"chronolog_context_{name}" for name in ("task_claim", "task_extend", "task_end", "tasks"))


def allowed(name, servers, *, agent_claims=False):
    """Whether an agent with these MCP servers may be offered a tool."""
    return (name in ALLOWED_TOOLS or name.startswith("chronolog_context_") and (agent_claims or name not in TASK_TOOLS)
            or "lammps" in servers and name in NEEDED["lammps"])


def _events(export, *types):
    return [event for event in export.get("semantic_events") or () if event["event_type"] in types]


def tool_calls(export, agent):
    """The finished tool calls of a session, with the names and answers that the servers know."""
    at = {event["event_id"]: _time_ns(event["occurred_at"])
          for event in _events(export, "tool.call.started", "tool.call.completed")}
    calls = []
    for record in export.get("tool_records") or ():
        times = [at[event] for event in record.get("event_ids") or () if event in at]
        if len(times) < 2:
            continue  # There is no answer yet, or the session was ended before it came.
        # A call that CLIO refused itself has an error, and may lack an output and the tool's name.
        answer = record.get("output") or record.get("error") or ""
        if isinstance(answer, dict) and answer.get("content"):
            answer = answer["content"][0].get("text", "")
        if isinstance(answer, str):
            try:
                answer = json.loads(answer)
            except ValueError:
                pass
        calls.append({
            "agent": agent, "tool": (record.get("tool") or "").removeprefix("chronolog_").removeprefix("lammps_"),
            "started_at_ns": min(times), "finished_at_ns": max(times), "arguments": record.get("input") or {},
            "answer": answer})
    return calls


def toolset_problems(export, servers, *, agent_claims=False):
    """What was wrong with the tools that the model was offered, over all its calls."""
    offers = []
    for event in _events(export, "lm.call"):
        tools = (event["payload"].get("prompt_shape") or {}).get("tools") or ()
        offers.append({tool["name"] if isinstance(tool, dict) else tool if isinstance(tool, str) else tool[0]
                       for tool in tools})
    if not offers:
        return ["the model was never asked"]
    # CLIO also asks the model for things like a title, without any tools.
    working = [offer for offer in offers if offer] or [set()]
    needed = [name for server in servers for name in NEEDED[server]]
    # Only an agent that has a runner starts work. The auditor has none and no identity to claim with.
    if agent_claims and "lammps" in servers:
        needed += TASK_TOOLS
    found = [f"{name} was not offered" for name in needed if any(name not in offer for offer in working)]
    return found + [f"{name} was offered" for name in sorted(set().union(*working)) if not allowed(name, servers,
                                                                                agent_claims=agent_claims)]


class ClioSessions:
    """Agents as conversations of one CLIO server. The server's home is kept, because a new one takes minutes."""

    def __init__(self, python, home, work, *, model_url, model, context_window, tag, thinking=None,
                 agent_claims=False):
        self.python = python
        self.work = Path(work)
        self.agent_claims = agent_claims
        self._servers, self._ids, self._problems, self._ended, self._exports = {}, {}, {}, set(), {}
        temporary = self.work / "clio-tmp"
        temporary.mkdir()
        home = Path(home)
        home.mkdir(parents=True, exist_ok=True)
        home.chmod(0o700)
        for name in ("user", "clio"):
            (home / name).mkdir(exist_ok=True)
        self.env = {
            "PATH": "/usr/bin:/bin", "HOME": str(home / "user"), "CLIO_AGENT_HOME": str(home / "clio"),
            "TMPDIR": str(temporary), "LANG": "C.UTF-8", "CLIO_LM_PROVIDER": "llama_cpp",
            "CLIO_LM_API_BASE": model_url, "CLIO_LM_MODEL": model, "CLIO_LM_CONTEXT_WINDOW": str(context_window),
            "CLIO_TOOLS_PERMISSIONS": json.dumps(dict.fromkeys(
                DENIED_TOOLS if agent_claims else DENIED_TOOLS + TASK_TOOLS, "deny")),
            "CLIO_MCP_INSTALL_PREBUILD": "0", "CLIO_BROWSER_PREPARE_AT_START": "0",
            # Otherwise CLIO may offer a search for tools in place of the servers' tools.
            "CLIO_TOOLS_DEFERRAL": "false", CHILD_TAG: tag,
        }
        if thinking:
            self.env["CLIO_LM_THINKING_LEVEL"] = thinking
        port = free_port()
        self.url = f"http://127.0.0.1:{port}"
        self.log = self.work / "clio-server.log"
        with self.log.open("wb") as out:
            self._process = subprocess.Popen(
                [python, "-I", "-B", "-m", "clio_agent.gact", "--host", "127.0.0.1", "--port", str(port)],
                cwd=self.work, env=self.env, stdin=subprocess.DEVNULL, stdout=out, stderr=subprocess.STDOUT,
                start_new_session=True)
        try:
            self._await_server()
        except BaseException:
            self.close()
            raise

    def _await_server(self):
        deadline = time.monotonic() + SERVER_SECONDS
        while True:
            check_interrupt()
            if self._process.poll() is not None:
                raise RuntimeError(f"CLIO ended with status {self._process.returncode} when it started; see {self.log}:"
                                   f"\n{self.log.read_text(errors='replace')[-2000:]}")
            try:
                self._call("GET", "/v1/workspaces")
                return
            except (URLError, OSError):
                if time.monotonic() >= deadline:
                    raise RuntimeError(f"CLIO did not answer in {SERVER_SECONDS} s; see {self.log}") from None
                time.sleep(0.1)

    def _call(self, method, path, body=None, timeout=60):
        request = Request(self.url + path, method=method, data=None if body is None else json.dumps(body).encode(),
                          headers={"Content-Type": "application/json", "Accept": "application/json"})
        with urlopen(request, timeout=timeout) as reply:
            return json.loads(reply.read() or b"null")

    def start(self, agent, servers, prompt):
        session = f"{agent}-session-{1 + sum(name.startswith(agent) for name in self._servers)}"
        self._servers[session] = servers
        # CLIO keeps a workspace's servers alive when their file changes, so every session gets a new workspace.
        root = self.work / f"clio-{session}"
        shared = root / ".clio-agent/shared"
        shared.mkdir(parents=True)
        shared.joinpath("mcp.yaml").write_text("mcp_servers:\n" + "".join(
            f"  {name}:\n    url: {url}\n    always_load: true\n" for name, url in servers.items()), encoding="utf-8")
        trust = subprocess.run([self.python, "-I", "-B", "-c", TRUST, "mcp", "trust", "--yes"], cwd=root, env=self.env,
                               stdin=subprocess.DEVNULL, capture_output=True, text=True, timeout=120)
        if trust.returncode:
            raise RuntimeError(f"CLIO did not trust the servers of {session}: {trust.stdout}{trust.stderr}")
        workspace = self._call("POST", "/v1/workspaces", {"name": session, "root_path": str(root)})["id"]
        self._ids[session] = self._call("POST", "/v1/sessions", {
            "workspace_id": workspace, "title": session, "approval_mode": "bypass"})["id"]
        problem = self._send(session, prompt)
        if problem:
            self._problems[session] = f"{session} did not start: {problem}"
        return session

    def _send(self, session, prompt):
        """Give the prompt to the agent once its tools are there. Returns what went wrong, or None."""
        sid = self._ids[session]
        deadline = time.monotonic() + NEW_HOME_SECONDS
        problem = "its MCP servers were not ready"
        while time.monotonic() < deadline:
            check_interrupt()
            ready = {row["name"] for row in self._call("GET", f"/v1/mcp/servers?session_id={sid}").get("servers", ())
                     if row.get("status") == "ready" and row.get("tools_count")}
            if ready >= set(self._servers[session]):
                try:
                    self._call("POST", f"/v1/sessions/{sid}/messages",
                               {"parts": [{"type": "text", "text": prompt}], "delivery": "start"})
                    break
                except HTTPError as error:
                    problem = error.read().decode(errors="replace")[:500]
                    if error.code != 503 or not any(
                            name in problem for name in ("agent_bootstrap_syncing", "agent_not_available")):
                        return problem
            time.sleep(POLL_SECONDS)
        else:
            return problem
        # The turn begins a moment after the message is accepted.
        self._wait(session, lambda status: status != "idle", BUSY_SECONDS)
        return None

    def _status(self, session):
        return self._call("GET", f"/v1/sessions/{self._ids[session]}")["status"]

    def _wait(self, session, reached, seconds):
        deadline = time.monotonic() + seconds
        while not reached(self._status(session)) and time.monotonic() < deadline:
            time.sleep(min(POLL_SECONDS, 0.2))

    def running(self, session):
        if session in self._problems or session in self._ended:
            return False
        try:
            return self._status(session) not in OVER
        except (URLError, OSError) as error:
            if self._process.poll() is None:
                return True  # Busy. The campaign has its own time limit.
            self._problems[session] = f"CLIO ended with status {self._process.returncode} during {session}: {error}"
            return False

    def end(self, session):
        if self.running(session):
            self._ended.add(session)
            self._call("POST", f"/v1/sessions/{self._ids[session]}/cancel", {"children": "stop"})
            self._wait(session, lambda status: status in OVER, CANCEL_SECONDS)

    def close(self):
        if self._process.poll() is None:
            self._process.terminate()
            try:
                wait_child(self._process, STOP_SECONDS)
            except (subprocess.TimeoutExpired, KeyboardInterrupt):
                pass
        stop_child(self._process, 15)

    def _export(self, session):
        """Everything CLIO kept of a session. It does not change any more once the session is over."""
        if session in self._problems:
            return {}
        if session not in self._exports:
            over = not self.running(session)
            try:
                export = self._call("GET", f"/v1/sessions/{self._ids[session]}/export", timeout=120)
            except (URLError, OSError) as error:
                try:
                    status = self._process.wait(1)
                except subprocess.TimeoutExpired:
                    raise error from None
                self._problems[session] = f"CLIO ended with status {status} before {session} was saved: {error}"
                return {}
            if not over:
                return export
            self._exports[session] = export
            with gzip.open(self.work / f"{session}.json.gz", "wt", encoding="utf-8") as out:
                json.dump(export, out)
        return self._exports[session]

    def calls(self, session):
        agent = session.rsplit("-session-", 1)[0]
        return [{**call, "session": session} for call in tool_calls(self._export(session), agent)]

    def answer(self, session):
        messages = self._export(session).get("messages") or [{}]
        texts = [part["text"] for part in messages[-1].get("parts") or () if part.get("type") == "text"]
        return texts[-1] if texts else ""

    def tokens(self, session):
        """Over all model calls, because CLIO's own sum is 0 when the session was ended."""
        used = [event["payload"].get("usage") or {} for event in _events(self._export(session), "lm.call")]
        return {name: sum(usage.get(f"{name}_tokens") or 0 for usage in used) for name in ("input", "output")}

    def technical(self, session):
        export = self._export(session)
        if session in self._problems:
            return [self._problems[session]]
        found = toolset_problems(export, self._servers[session], agent_claims=self.agent_claims)
        if session not in self._ended:
            found += [event.get("summary") or "the turn failed" for event in _events(export, "turn.failed")]
        return [f"{session}: {text}" for text in found]
