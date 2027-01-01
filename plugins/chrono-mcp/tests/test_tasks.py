"""The task claim tools: verdicts and their texts, who may change a claim, the time limit, and the outcome story."""
from __future__ import annotations

import asyncio
from concurrent.futures import ThreadPoolExecutor
import json
import re
import threading
import time
from types import SimpleNamespace

import pytest

from chronomcp import server, tasks
from chronomcp.backend import (
    CL_ERR_DEADLINE_EXCEEDED,
    CL_ERR_DESTROY_PENDING,
    CL_ERR_NOT_EXIST,
    CL_ERR_OUTCOME_UNCONFIRMED,
    CL_ERR_RPC_CAPACITY,
    CL_ERR_TASK_CLAIM_LOST,
    CL_SUCCESS,
    EventKey,
    TaskReply,
    TaskStart,
)
from chronomcp.results import json_size, result
from chronomcp.server import ChronologApp
from chronomcp.tasks import TaskService
from tests.fake_backend import FakeBackend, FakeCluster

TASK = "melt/temperature_k=1350"
OUTCOMES = "task.outcomes"
ME = 'agent-context/v1:["writer-a","self"]'
RESULT = {"story": "runs", "time": "77", "client_id": "5", "index": "3"}
RESULT_KEY = EventKey("chronolog", "runs", 77, 5, 3)


def _app(tmp_path, cluster, identity="writer-a", look_up_s=None, **kwargs):
    """look_up_s: the time of the lookup after --timeout, and as much again to end the claim after it."""
    kwargs.setdefault("timeout_s", 5.0)
    backend = FakeBackend(cluster)
    if look_up_s is not None:
        backend.task_lookup_s = backend.task_answer_s = look_up_s
    return ChronologApp(backend, identity=identity, chronicle="chronolog", home=tmp_path / (identity or "none"),
                        idle_close_s=0, work_dir=str(tmp_path / "work"), **kwargs)


def _sent(cluster, *calls):
    return [call for call in cluster.task_calls if call[0] in calls]


_TOO_SHORT = "A longer task claim gives the lookup more time. "


def _sentences(message):
    return message.count(". ") + 1


async def _call(app, tool, *args, **kwargs):
    body = json.loads(await getattr(app, tool)(*args, **kwargs))
    assert list(body)[:4] == ["verdict", "answer_complete", "has_more", "next_cursor"]
    if tool.startswith("context_task") and body["verdict"] not in ("ok", "invalid_argument"):
        # One more says that the claim was too short for the lookup.
        assert _sentences(body["message"]) <= 4 + (_TOO_SHORT in body["message"]), body["message"]
        assert re.search(r"\blease\b|(?<!identity )\block\b", body["message"]) is None, body["message"]
    return body


async def _started(app, **kwargs):
    body = await _call(app, "context_task_claim", TASK, **kwargs)
    assert body["verdict"] == "start", body
    return body


async def test_start_claims_for_the_agents_actor_and_creates_the_chronicle(tmp_path):
    cluster = FakeCluster()
    app = _app(tmp_path, cluster)
    body = await _started(app, minutes=10, note="slurm 1", agent="melter")
    assert body["answer_complete"] is True
    assert body["left_s"] == 600
    assert (body["task"], body["chronicle"]) == (TASK, "chronolog")
    claim = body["claim"]
    assert claim["holder"] == 'agent-context/v1:["writer-a","melter"]'
    assert (claim["number"], claim["note"], claim["state"]) == (body["number"], "slurm 1", "held")
    assert claim["until"] == str(cluster.clock.now_ns() + 600 * 10**9)
    for said in (TASK, str(body["number"]), "Start the work", "context_task_extend", "context_task_end"):
        assert said in body["message"]
    assert cluster.create_chronicle_statuses == [CL_SUCCESS]
    # A chronicle that exists costs no metadata call, which could wait behind a slow acquire.
    await _call(app, "context_task_claim", "other")
    assert len(cluster.create_chronicle_statuses) == 1


async def test_a_claim_does_not_wait_behind_a_story_acquire(tmp_path):
    cluster = FakeCluster()
    app = _app(tmp_path, cluster)
    await _started(app)
    cluster.gate_metadata()
    opening = asyncio.create_task(app.context_open(name="slow", create=True))
    try:
        while not cluster.metadata_waiting:
            await asyncio.sleep(0.005)
        body = await asyncio.wait_for(_call(app, "context_task_claim", TASK), 2)
        assert body["verdict"] == "already_yours"
    finally:
        cluster.open_metadata()
    assert json.loads(await opening)["verdict"] == "open"


async def test_already_yours_gives_the_number(tmp_path):
    cluster = FakeCluster()
    app = _app(tmp_path, cluster)
    first = await _started(app, note="slurm 7")
    cluster.clock.advance(60)
    again = await _call(app, "context_task_claim", TASK)
    assert (again["verdict"], again["number"], again["left_s"]) == ("already_yours", first["number"], 540)
    for said in (str(first["number"]), "slurm 7", "is running", "context_task_extend"):
        assert said in again["message"]


async def test_held_names_holder_time_note_and_the_way_out(tmp_path):
    cluster = FakeCluster()
    first = await _started(_app(tmp_path, cluster), note="slurm 48213")
    cluster.clock.advance(60)
    body = await _call(_app(tmp_path, cluster, "writer-b"), "context_task_claim", TASK)
    assert (body["verdict"], body["left_s"]) == ("held", 540)
    for said in (ME, "9 min", "2023-11-14T22:23:20Z", "slurm 48213", "Do not start", "other work",
                 "chronolog-claim free"):
        assert said in body["message"], (said, body["message"])
    assert body["claim"]["number"] == first["number"]


async def test_done_and_failed_before_point_to_the_result_and_to_after(tmp_path):
    cluster = FakeCluster()
    mine, other = _app(tmp_path, cluster), _app(tmp_path, cluster, "writer-b")
    number = (await _started(mine))["number"]
    ended = await _call(mine, "context_task_end", TASK, number, "done", event_id=RESULT)
    assert ended["verdict"] == "ended" and ended["claim"]["state"] == "done"
    assert ended["outcome_record"]["story"] == OUTCOMES
    for app in (mine, other):
        body = await _call(app, "context_task_claim", TASK)
        assert body["verdict"] == "done"
        assert body["claim"]["result"] == {"chronicle": "chronolog", **RESULT}
        for said in (ME, "Do not start", "context_search", 'chronicle="chronolog"', f"after={number}"):
            assert said in body["message"], (said, body["message"])
    redone = await _call(other, "context_task_claim", TASK, after=number)
    assert redone["verdict"] == "start" and redone["number"] > number
    failed = await _call(other, "context_task_end", TASK, redone["number"], "failed", error_type="time_limit",
                         text="stopped at step 7")
    assert failed["verdict"] == "ended" and failed["claim"]["state"] == "failed"
    record = cluster.stored("chronolog", OUTCOMES)[-1]
    assert (record.record, record.fields.kind) == (b"stopped at step 7", "task.failed")
    assert record.fields.attributes["error.type"] == "time_limit"
    body = await _call(mine, "context_task_claim", TASK)
    assert body["verdict"] == "failed_before"
    assert body["claim"]["result"]["story"] == OUTCOMES
    for said in ("Do not start", "context_search", f"after={redone['number']}"):
        assert said in body["message"]


async def test_a_new_catalog_answers_done_from_the_record(tmp_path):
    cluster = FakeCluster()
    app = _app(tmp_path, cluster)
    number = (await _started(app))["number"]
    await _call(app, "context_task_end", TASK, number, "done", event_id=RESULT)
    cluster._claims.clear()
    asker = _app(tmp_path, cluster, "writer-b")
    body = await _call(asker, "context_task_claim", TASK)
    assert body["verdict"] == "done" and body["claim"]["number"] > number
    # The holder of the new claim is the asker, who did not do the work.
    assert "writer-b" not in body["message"]
    assert f"after={body['claim']['number']}" in body["message"]
    assert "writer-b" not in (await _call(app, "context_task_claim", TASK))["message"]


@pytest.mark.parametrize("outcome, verdict", [("done", "done"), ("failed", "failed_before")])
async def test_only_a_result_known_from_a_record_says_to_open_the_story_of_the_result(tmp_path, outcome, verdict):
    """A search looks only at stories in the catalog, and a new catalog does not have the story of an old result."""
    cluster = FakeCluster()
    app = _app(tmp_path, cluster)
    await _call(app, "context_task_end", TASK, (await _started(app))["number"], outcome, event_id=RESULT)
    body = await _call(app, "context_task_claim", TASK)
    assert (body["verdict"], body["outcome_record"]) == (verdict, None)
    assert "context_search" in body["message"] and "context_open" not in body["message"]
    cluster._claims.clear()
    body = await _call(_app(tmp_path, cluster, "writer-b"), "context_task_claim", TASK)
    assert body["verdict"] == verdict and body["outcome_record"]["story"] == OUTCOMES
    for said in ("if that finds nothing", "context_open", "create=true", 'access="read_only"'):
        assert said in body["message"], (said, body["message"])
    # The catalog answers a later ask from the claim that was closed with the record. The story is still not open.
    later = await _call(app, "context_task_claim", TASK)
    assert (later["verdict"], later["outcome_record"]) == (verdict, None)
    assert "context_open" in later["message"], later["message"]


async def test_done_whose_claim_could_not_be_closed(tmp_path):
    """The record is known but the visor did not save it: the claim is still held, so after= would not work."""
    cluster = FakeCluster()
    app = _app(tmp_path, cluster)
    await _call(app, "context_task_end", TASK, (await _started(app))["number"], "done", event_id=RESULT)
    cluster._claims.clear()
    cluster.task_statuses["finish"].append(CL_ERR_DEADLINE_EXCEEDED)
    body = await _call(app, "context_task_claim", TASK)
    assert body["verdict"] == "done" and body["claim"]["state"] == "held"
    assert "after=" not in body["message"]
    assert "context_task_end" in body["message"] and str(body["number"]) in body["message"]
    assert body["outcome_record"]["story"] == OUTCOMES


async def test_unknown_when_the_lookup_is_not_complete(tmp_path):
    cluster = FakeCluster()
    app = _app(tmp_path, cluster, look_up_s=0.3)
    cluster.set_keeper("keeper-1", "no_answer")
    body = await _call(app, "context_task_claim", TASK)
    assert (body["verdict"], body["answer_complete"]) == ("unknown", False)
    assert "Do not start" in body["message"] and "Ask again" in body["message"]
    assert body["claim"]["state"] == "released" and "given back" in body["message"]
    cluster.set_keeper("keeper-1", "claim")
    app.backend.task_lookup_s = 30
    await _started(app)


async def test_unknown_with_a_claim_that_may_still_be_held(tmp_path):
    cluster = FakeCluster()
    app = _app(tmp_path, cluster, look_up_s=0.3)
    cluster.set_keeper("keeper-1", "no_answer")
    cluster.task_statuses["release"].append(CL_ERR_DEADLINE_EXCEEDED)
    body = await _call(app, "context_task_claim", TASK)
    assert body["verdict"] == "unknown" and body["claim"]["state"] == "held"
    # The earlier outcome was not looked up, so going on with the number would skip that check.
    for said in ("Do not start", str(body["number"]), 'outcome="released"'):
        assert said in body["message"], (said, body["message"])


async def test_unknown_when_the_visor_does_not_answer(tmp_path):
    cluster = FakeCluster()
    app = _app(tmp_path, cluster)
    await _started(app)
    cluster.task_statuses["claim"].append(CL_ERR_OUTCOME_UNCONFIRMED)
    body = await _call(app, "context_task_claim", "other")
    assert (body["verdict"], body["claim"]) == ("unknown", None)
    assert "Do not start" in body["message"] and "already_yours" in body["message"]


@pytest.mark.parametrize("where", ["claim", "lookup"])
async def test_the_call_ends_at_its_time_limit_and_the_task_can_be_claimed_again(tmp_path, where):
    cluster = FakeCluster()
    app = _app(tmp_path, cluster, timeout_s=0.4, look_up_s=0.2)
    cluster.create_chronicle("chronolog")
    await _call(app, "context_tasks")
    gate = cluster.task_gate if where == "claim" else cluster.lookup_gate
    gate.clear()
    try:
        began = time.monotonic()
        body = await _call(app, "context_task_claim", TASK)
        assert time.monotonic() - began < 1.0
        assert body["verdict"] == "unknown" and "Do not start" in body["message"]
        assert (body["number"] is None) == (where == "claim")
    finally:
        gate.set()
    await _no_start_runs()
    # Nobody was told of the claim that the late call made, so it was given back.
    assert cluster._claims["chronolog", TASK][-1].state == "released"
    app.backend.task_lookup_s = 30
    body = await _call(app, "context_task_claim", TASK)
    assert body["verdict"] == "start" and _looked_up(cluster, body)


async def _wait_until(reached, calling=None):
    """Waits for ``reached()``. Fails after some seconds, or when the call has ended without getting there."""
    until = time.monotonic() + 5
    while not reached():
        if calling is not None and calling.done():
            raise AssertionError(f"the call ended first: {calling.result()}")
        assert time.monotonic() < until, "waited for too long"
        await asyncio.sleep(0.005)


async def _no_start_runs():
    await _wait_until(lambda: not any(
        thread.name == "chronolog-mcp-task-start" for thread in threading.enumerate()))


async def _follow(app, body):
    """Do what the text of already_yours says when no work is running."""
    assert body["verdict"] == "already_yours"
    for said in ("If its work is running", "in another conversation", "go on with this number",
                 'outcome="released"', "claim again"):
        assert said in body["message"], body["message"]
    assert (await _call(app, "context_task_end", TASK, body["number"], "released"))["verdict"] == "ended"
    return await _call(app, "context_task_claim", TASK)


def _looked_up(cluster, body):
    """Whether the outcome story was read completely for this very claim."""
    return body["number"] in cluster.looked_up


async def test_no_work_after_a_server_killed_during_its_lookup(tmp_path):
    cluster = FakeCluster()
    app = _app(tmp_path, cluster, timeout_s=0.4)
    cluster.create_chronicle("chronolog")
    cluster.claim_task("chronolog", TASK, ME, 600, "", 0)  # all that the killed server got done
    body = await _follow(app, await _call(app, "context_task_claim", TASK))
    assert body["verdict"] == "start" and _looked_up(cluster, body)


@pytest.mark.parametrize("change", ["release", "finish"])
async def test_no_work_after_a_late_start_that_could_not_give_its_claim_back(tmp_path, change):
    """The lookup ends after the tool's limit, and the visor confirms neither what ends the claim then nor the release
    that follows when nobody waits for the answer."""
    cluster = FakeCluster()
    app = _app(tmp_path, cluster, look_up_s=0.2)
    if change == "finish":
        await _call(app, "context_task_end", TASK, (await _started(app))["number"], "done", event_id=RESULT)
        cluster._claims.clear()  # a new catalog; the outcome record is still there
    else:
        cluster.create_chronicle("chronolog")
        cluster.set_keeper("keeper-1", "no_answer")
    cluster.task_statuses[change].append(CL_ERR_DEADLINE_EXCEEDED)
    cluster.task_statuses["release"].append(CL_ERR_DEADLINE_EXCEEDED)
    cluster.lookup_gate.clear()
    try:
        assert (await _call(app, "context_task_claim", TASK))["verdict"] == "unknown"
    finally:
        cluster.lookup_gate.set()
    await _no_start_runs()
    assert not cluster.task_statuses[change] and not cluster.task_statuses["release"]
    cluster.set_keeper("keeper-1", "claim")
    app.backend.task_lookup_s = 30
    body = await _follow(app, await _call(app, "context_task_claim", TASK))
    assert body["verdict"] == ("done" if change == "finish" else "start") and _looked_up(cluster, body)


async def test_no_work_after_a_finish_that_was_not_saved(tmp_path):
    cluster = FakeCluster()
    app = _app(tmp_path, cluster)
    number = (await _started(app))["number"]
    cluster.task_statuses["finish"].append(CL_ERR_DEADLINE_EXCEEDED)
    assert (await _call(app, "context_task_end", TASK, number, "done", event_id=RESULT))["verdict"] == "unknown"
    body = await _follow(app, await _call(app, "context_task_claim", TASK))
    assert body["verdict"] == "done" and body["claim"]["result"]["story"] == "runs"


@pytest.mark.parametrize("where", ["connect", "check"])
async def test_nothing_is_changed_after_the_caller_cancelled(tmp_path, where):
    cluster = FakeCluster()
    app = _app(tmp_path, cluster)
    if where == "check":
        number = (await _started(app))["number"]
        cluster.task_gate.clear()
        calling = asyncio.create_task(app.context_task_end(TASK, number, "released"))
    else:
        cluster.gate_metadata()
        calling = asyncio.create_task(app.context_task_claim(TASK))
    await asyncio.sleep(0.05)
    calling.cancel()
    with pytest.raises(asyncio.CancelledError):
        await calling
    cluster.open_metadata()
    cluster.task_gate.set()
    await asyncio.sleep(0.2)
    assert _sent(cluster, "release") == []
    assert [rows[-1].state for rows in cluster._claims.values()] == (["held"] if where == "check" else [])


async def test_no_chronicle_is_created_after_the_time_limit(tmp_path):
    cluster = FakeCluster()
    app = _app(tmp_path, cluster, timeout_s=0.2)
    await _call(app, "context_tasks")
    cluster.task_gate.clear()
    try:
        assert (await _call(app, "context_task_claim", TASK))["verdict"] == "unknown"
    finally:
        cluster.task_gate.set()
    await asyncio.sleep(0.1)
    assert cluster._chronicles == {}


async def test_only_the_server_that_may_write_for_the_identity_changes_task_claims(tmp_path):
    cluster = FakeCluster()
    number = (await _started(_app(tmp_path, cluster)))["number"]
    second = _app(tmp_path, cluster)
    refusal = json.loads(await second.context_open(name="notes", create=True, access="read_write"))["verdict"]
    assert "read-only" in refusal
    sent = list(cluster.task_calls)
    for tool, args in (("context_task_claim", (TASK,)), ("context_task_extend", (TASK, number, 5)),
                       ("context_task_end", (TASK, number, "released"))):
        assert (await _call(second, tool, *args))["verdict"] == refusal
    assert cluster.task_calls == sent
    assert (await _call(second, "context_tasks"))["verdict"] == "ok"


async def test_asking_stays_in_the_tools_limit_and_the_lookup_has_its_own(tmp_path):
    cluster = FakeCluster()
    app = _app(tmp_path, cluster, timeout_s=2.0)
    cluster.metadata_delay_s = 0.25  # connecting and creating the chronicle use up part of the time
    await _started(app)
    starts = _sent(cluster, "start")
    assert [look_up for _, look_up, _, _ in starts] == [False, False, True]  # the first found no chronicle
    assert 0 < starts[1][2] < starts[0][2] < 800
    assert starts[2][3] == 30000
    # Both steps of a start are one task claim.
    assert [len(rows) for rows in cluster._claims.values()] == [1]


async def _reads_complete_later(cluster, seconds):
    cluster.set_keeper("keeper-1", "no_answer")
    await asyncio.sleep(seconds)
    cluster.set_keeper("keeper-1", "claim")


async def test_the_lookup_goes_on_after_the_tools_limit(tmp_path):
    cluster = FakeCluster()
    app = _app(tmp_path, cluster, timeout_s=0.2)
    cluster.create_chronicle("chronolog")
    began = time.monotonic()
    body, _ = await asyncio.gather(_call(app, "context_task_claim", TASK), _reads_complete_later(cluster, 0.6))
    assert body["verdict"] == "start" and _looked_up(cluster, body), body
    assert time.monotonic() - began > 0.6
    assert [claim.number for claim in cluster._claims["chronolog", TASK]] == [body["number"]]


@pytest.mark.parametrize("how", ["expired", "released"])
async def test_one_call_starts_after_a_claim_that_has_just_ended(tmp_path, how):
    """Its lookup waits until reads are complete to the end of the claim before it."""
    cluster = FakeCluster()
    app = _app(tmp_path, cluster)
    first = await _started(app, minutes=1)
    if how == "expired":
        cluster.clock.advance(60)
        ended_at = int(first["claim"]["until"])
    else:
        assert (await _call(app, "context_task_end", TASK, first["number"], "released"))["verdict"] == "ended"
        ended_at = cluster.clock.now_ns()
    assert cluster.frontier("chronolog", OUTCOMES) < ended_at
    body = await _started(app)
    assert body["previous"]["state"] == how and cluster.frontier("chronolog", OUTCOMES) >= ended_at


async def test_a_short_claim_ends_the_lookup(tmp_path):
    cluster = FakeCluster()
    app = _app(tmp_path, cluster)
    cluster.set_keeper("keeper-1", "no_answer")
    began = time.monotonic()
    body = await _call(app, "context_task_claim", TASK, minutes=1 / 60)
    assert body["verdict"] == "unknown" and 0.8 < time.monotonic() - began < 3
    assert _TOO_SHORT in body["message"] and _sentences(body["message"]) == 5, body["message"]
    for said in ("Do not start", "given back", "Ask again"):
        assert said in body["message"], body["message"]


@pytest.mark.parametrize("seconds, lookup_s, status", [
    (600, 0.2, None),  # the claim is long enough
    (1, 1.5, None),  # a longer one would not leave time for one more read
    (1, 30, CL_ERR_DESTROY_PENDING),  # this error is not repeated
])
async def test_no_longer_claim_is_suggested_when_it_would_not_help(tmp_path, seconds, lookup_s, status):
    cluster = FakeCluster()
    app = _app(tmp_path, cluster)
    cluster.create_chronicle("chronolog")
    app.backend.task_lookup_s = lookup_s
    if status is None:
        cluster.set_keeper("keeper-1", "no_answer")
    else:
        cluster.acquire_statuses.append(status)
    body = await _call(app, "context_task_claim", TASK, minutes=seconds / 60)
    assert body["verdict"] == "unknown" and "given back" in body["message"]
    assert _TOO_SHORT not in body["message"]


async def test_a_visor_that_stops_answering_after_the_claim_leaves_its_number(tmp_path):
    """The lookup step repeats the request. Without an answer to it the claim is known from the first step."""
    cluster = FakeCluster()
    app = _app(tmp_path, cluster)
    claim = cluster.claim_task

    def once(*args):
        cluster.claim_task = claim
        reply = claim(*args)
        cluster.task_statuses["claim"].append(CL_ERR_DEADLINE_EXCEEDED)
        return reply

    cluster.create_chronicle("chronolog")
    cluster.claim_task = once
    body = await _call(app, "context_task_claim", TASK)
    assert (body["verdict"], body["claim"]["state"]) == ("unknown", "held")
    for said in ("Do not start", str(body["number"]), 'outcome="released"'):
        assert said in body["message"], body["message"]


async def _released(cluster, number):
    """Waits until the visor has the claim as released."""
    until = time.monotonic() + 5
    while cluster._claims["chronolog", TASK][-1].state == "held" and time.monotonic() < until:
        await asyncio.sleep(0.005)
    assert [(claim.number, claim.state) for claim in cluster._claims["chronolog", TASK]] == [(number, "released")]


def _cancel_after_step(monkeypatch, step, taken):
    """Cancel the calling task when the thread of this step of a start (1 or 2) has ended: before the step's caller has
    its answer, or right after it (`taken`)."""
    in_thread, steps = server._in_daemon_thread, []

    async def cancelled(name, call):
        answer = await in_thread(name, call)
        if name == "chronolog-mcp-task-start":
            steps.append(answer)
            if len(steps) == step:
                asyncio.current_task().cancel()
                if not taken:
                    await asyncio.sleep(0)
        return answer

    monkeypatch.setattr(server, "_in_daemon_thread", cancelled)


# Nothing waits between the second step's answer and the tool's, so no cancel can come there.
@pytest.mark.parametrize("step, taken", [(1, False), (1, True), (2, False)])
async def test_a_cancel_at_the_end_of_a_step_gives_the_claim_back(tmp_path, monkeypatch, step, taken):
    cluster = FakeCluster()
    app = _app(tmp_path, cluster)
    cluster.create_chronicle("chronolog")
    _cancel_after_step(monkeypatch, step, taken)
    with pytest.raises(asyncio.CancelledError):
        await asyncio.create_task(app.context_task_claim(TASK))
    await _released(cluster, cluster._claims["chronolog", TASK][0].number)


async def test_a_cancel_during_the_question_after_the_lookup_gives_the_claim_back(tmp_path):
    cluster = FakeCluster()
    app = _app(tmp_path, cluster)
    cluster.create_chronicle("chronolog")
    listed, reached, go_on = cluster.list_tasks, threading.Event(), threading.Event()

    def slow(*args):
        reached.set()
        go_on.wait()
        return listed(*args)

    cluster.list_tasks = slow
    calling = asyncio.create_task(app.context_task_claim(TASK))
    while not reached.is_set():
        await asyncio.sleep(0.005)
    calling.cancel()
    try:
        with pytest.raises(asyncio.CancelledError):
            await calling
    finally:
        go_on.set()
    await _released(cluster, cluster._claims["chronolog", TASK][0].number)


async def test_a_claim_the_agent_was_told_of_is_never_given_back(tmp_path, monkeypatch):
    cluster = FakeCluster()
    app = _app(tmp_path, cluster)
    calling = asyncio.create_task(_started(app))
    number = (await calling)["number"]
    assert not calling.cancel()
    # A second call that is cancelled got no claim of its own.
    _cancel_after_step(monkeypatch, 1, False)
    with pytest.raises(asyncio.CancelledError):
        await asyncio.create_task(app.context_task_claim(TASK))
    await _no_start_runs()
    await asyncio.sleep(0.05)
    assert _sent(cluster, "release") == []
    assert [(claim.number, claim.state) for claim in cluster._claims["chronolog", TASK]] == [(number, "held")]


async def test_a_lookup_shorter_than_the_lag_of_reads_does_not_start(tmp_path):
    cluster = FakeCluster(lag_s=16)
    app = _app(tmp_path, cluster)
    first = await _started(app)
    await _call(app, "context_task_end", TASK, first["number"], "released")
    app.backend.task_lookup_s = 4.0
    body = await _call(app, "context_task_claim", TASK)
    assert (body["verdict"], body["claim"]["state"]) == ("unknown", "released")
    assert _TOO_SHORT not in body["message"]


async def test_a_claim_shorter_than_the_lag_of_reads_does_not_start(tmp_path):
    cluster = FakeCluster(lag_s=16)
    app = _app(tmp_path, cluster)
    first = await _started(app)
    await _call(app, "context_task_end", TASK, first["number"], "released")
    body = await _call(app, "context_task_claim", TASK, minutes=5 / 60)
    assert (body["verdict"], body["claim"]["state"]) == ("unknown", "released")
    assert _TOO_SHORT in body["message"] and not _looked_up(cluster, body)


async def test_a_claim_taken_over_and_freed_before_its_lookup_is_not_made_again(tmp_path):
    """The visor knows the request id of the first step and makes no second claim from it."""
    cluster = FakeCluster()
    app = _app(tmp_path, cluster)
    cluster.create_chronicle("chronolog")
    claim = cluster.claim_task

    def once(*args):
        cluster.claim_task = claim
        reply = claim(*args)
        taken = cluster.take_over("chronolog", TASK, "kun")
        cluster.change_task("release", "chronolog", TASK, taken.number)
        return reply

    cluster.claim_task = once
    body = await _call(app, "context_task_claim", TASK)
    assert body["verdict"] == "unknown" and "Do not start" in body["message"]
    assert [claim.state for claim in cluster._claims["chronolog", TASK]] == ["replaced", "released"]


@pytest.mark.parametrize("how", ["ran out", "taken over"])
async def test_a_claim_that_ended_before_its_lookup_is_not_a_start(tmp_path, how):
    cluster = FakeCluster()
    app = _app(tmp_path, cluster)
    cluster.create_chronicle("chronolog")
    claim = cluster.claim_task

    def once(*args):
        cluster.claim_task = claim
        reply = claim(*args)
        if how == "ran out":
            cluster.clock.advance(601)
        else:
            cluster.take_over("chronolog", TASK, "kun")
        return reply

    cluster.claim_task = once
    body = await _call(app, "context_task_claim", TASK)
    if how == "ran out":
        assert (body["verdict"], body["claim"]) == ("unknown", None)
        assert "was ended while the lookup ran" in body["message"] and "already_yours" not in body["message"]
    else:
        assert (body["verdict"], body["claim"]["holder"]) == ("held", "kun")
    assert "Do not start" in body["message"] and cluster.lookups == 0


async def test_other_tools_answer_while_claims_look_up(tmp_path):
    """More claims than the pool of worker threads has places, in one server and one session."""
    cluster = FakeCluster()
    app = _app(tmp_path, cluster)
    handle = (await _call(app, "context_open", name="runs", create=True))["session_handle"]
    pool = ThreadPoolExecutor(2)
    asyncio.get_running_loop().set_default_executor(pool)
    cluster.lookup_gate.clear()
    try:
        claims = [asyncio.create_task(_call(app, "context_task_claim", f"{TASK}/{n}")) for n in range(6)]
        while len(cluster._claims) < 6:
            await asyncio.sleep(0.005)
        began = time.monotonic()
        stored = await _call(app, "context_remember", handle, "op-1", "a note")
        assert stored["stored"] == "durable", stored
        assert len((await _call(app, "context_tasks"))["tasks"]) == 6
        assert "events" in await _call(app, "context_recall", handle)
        assert time.monotonic() - began < 2 and not any(claim.done() for claim in claims)
    finally:
        cluster.lookup_gate.set()
    assert [(await claim)["verdict"] for claim in claims] == ["start"] * 6


async def test_a_cancel_during_the_lookup_gives_the_claim_back(tmp_path):
    cluster = FakeCluster()
    app = _app(tmp_path, cluster)
    cluster.create_chronicle("chronolog")
    cluster.lookup_gate.clear()
    calling = asyncio.create_task(app.context_task_claim(TASK))
    while not cluster.lookups:
        await asyncio.sleep(0.005)
    calling.cancel()
    with pytest.raises(asyncio.CancelledError):
        await calling
    sent = len(cluster.task_calls)
    cluster.lookup_gate.set()
    await _no_start_runs()
    assert {call[0] for call in cluster.task_calls[sent:]} <= {"claim", "list", "release"}
    assert [claim.state for claim in cluster._claims["chronolog", TASK]] == ["released"]


async def test_nothing_is_claimed_after_the_time_limit(tmp_path):
    """A connect that outlives the call must not go on to claim a task nobody asks for any more."""
    cluster = FakeCluster()
    app = _app(tmp_path, cluster, timeout_s=0.2)
    cluster.gate_metadata()
    try:
        assert (await _call(app, "context_task_claim", TASK))["verdict"] == "unknown"
    finally:
        cluster.open_metadata()
    while app.backend.state != "connected":
        await asyncio.sleep(0.01)
    await asyncio.sleep(0.1)
    assert cluster.task_calls == []


async def test_a_repeated_call_is_a_new_claim(tmp_path):
    cluster = FakeCluster()
    app = _app(tmp_path, cluster)
    first = await _started(app)
    await _call(app, "context_task_end", TASK, first["number"], "released")
    second = await _started(app)
    assert second["number"] > first["number"]


async def test_start_after_a_claim_that_ran_out_shows_the_old_one(tmp_path):
    cluster = FakeCluster()
    first = await _started(_app(tmp_path, cluster), note="slurm 9")
    cluster.clock.advance(601)
    body = await _started(_app(tmp_path, cluster, "writer-b"))
    assert body["previous"]["number"] == first["number"] and body["previous"]["state"] == "expired"
    for said in (ME, "slurm 9", "not still running"):
        assert said in body["message"]


async def test_a_rounded_parameter_is_named_with_both_values(tmp_path):
    cluster = FakeCluster()
    app = _app(tmp_path, cluster)
    named = {"type": "melt", "parameters": {"temperature_k": 1348}, "steps": {"temperature_k": 5}}
    for verdict in ("start", "already_yours"):
        body = await _call(app, "context_task_claim", **named)
        assert (body["verdict"], body["task"]) == (verdict, TASK)
        assert "1348" in body["message"] and "1350" in body["message"]
        assert body["rounded"] == [{"parameter": "temperature_k", "asked": "1348", "used": "1350"}]
    cluster.task_statuses["claim"].append(CL_ERR_OUTCOME_UNCONFIRMED)
    body = await _call(app, "context_task_claim", **named)
    assert "1348" in body["message"] and body["rounded"]


async def test_without_an_identity_only_the_list_works(tmp_path):
    cluster = FakeCluster()
    number = (await _started(_app(tmp_path, cluster)))["number"]
    sent = list(cluster.task_calls)
    app = _app(tmp_path, cluster, None)
    for tool, args in (("context_task_claim", (TASK,)), ("context_task_extend", (TASK, number, 5)),
                       ("context_task_end", (TASK, number, "released"))):
        body = await _call(app, tool, *args)
        assert "identity" in body["verdict"] and "--identity" in body["message"], body
    assert cluster.task_calls == sent
    listed = await _call(app, "context_tasks")
    assert [task["task"] for task in listed["tasks"]] == [TASK]


async def test_another_agents_number_is_refused_and_nothing_is_sent(tmp_path):
    cluster = FakeCluster()
    app = _app(tmp_path, cluster)
    number = (await _started(app))["number"]
    others = ((_app(tmp_path, cluster, "writer-b"), {}), (app, {"agent": "colleague"}))
    for asker, agent in others:
        for tool, args in (("context_task_extend", (TASK, number, 5)),
                           ("context_task_end", (TASK, number, "done", RESULT)),
                           ("context_task_end", (TASK, number, "released"))):
            body = await _call(asker, tool, *args, **agent)
            assert body["verdict"] == "refused" and ME in body["message"], body
            assert "chronolog-claim free" in body["message"]
    assert _sent(cluster, "extend", "finish", "release") == []


async def test_wrong_number_lost_and_ended_claims_are_refused_with_the_reason(tmp_path):
    cluster = FakeCluster()
    app = _app(tmp_path, cluster)
    unknown = await _call(app, "context_task_extend", TASK, 5, 5)
    assert unknown["verdict"] == "refused" and "no task claim 5" in unknown["message"]
    number = (await _started(app))["number"]
    assert (await _call(app, "context_task_end", TASK, 5, "released"))["verdict"] == "refused"

    taken = cluster.take_over("chronolog", TASK, "kun")
    for tool, args in (("context_task_extend", (TASK, number, 5)), ("context_task_end", (TASK, number, "released"))):
        body = await _call(app, tool, *args)
        assert body["verdict"] == "lost" and "kun" in body["message"] and str(taken.number) in body["message"]
        assert "Stop" in body["message"]
    assert _sent(cluster, "extend", "finish", "release") == []

    for outcome, extra in (("done", {"event_id": RESULT}), ("failed", {}), ("released", {})):
        name = f"task-{outcome}"
        mine = (await _call(app, "context_task_claim", name))["number"]
        await _call(app, "context_task_end", name, mine, outcome, **extra)
        sent = len(_sent(cluster, "extend", "finish", "release"))
        for tool, args in (("context_task_extend", (name, mine, 5)), ("context_task_end", (name, mine, "failed"))):
            body = await _call(app, tool, *args)
            assert body["verdict"] == "refused" and outcome in body["message"], body
            assert body["claim"]["state"] == outcome
        assert len(_sent(cluster, "extend", "finish", "release")) == sent


async def test_a_claim_lost_between_the_check_and_the_change(tmp_path):
    cluster = FakeCluster()
    app = _app(tmp_path, cluster)
    for tool, args in (("context_task_extend", (5,)), ("context_task_end", ("done", RESULT)),
                       ("context_task_end", ("released",))):
        name = f"{tool}-{len(args)}"
        number = (await _call(app, "context_task_claim", name))["number"]
        listed = cluster.list_tasks

        def list_then_take(*query, name=name, listed=listed):
            answer = listed(*query)
            cluster.take_over("chronolog", name, "kun")
            return answer

        cluster.list_tasks = list_then_take
        body = await _call(app, tool, name, number, *args)
        cluster.list_tasks = listed
        assert body["verdict"] == "lost" and "kun" in body["message"], body


async def test_a_claim_that_has_just_run_out_can_be_ended_and_extended(tmp_path):
    cluster = FakeCluster()
    app = _app(tmp_path, cluster)
    number = (await _started(app))["number"]
    cluster.clock.advance(700)
    extended = await _call(app, "context_task_extend", TASK, number, 5, note="slurm 3")
    assert (extended["verdict"], extended["left_s"], extended["claim"]["note"]) == ("extended", 300, "slurm 3")
    # None keeps the note.
    assert (await _call(app, "context_task_extend", TASK, number, 6))["claim"]["note"] == "slurm 3"
    cluster.clock.advance(700)
    ended = await _call(app, "context_task_end", TASK, number, "done", event_id=RESULT)
    assert ended["verdict"] == "ended"


async def test_a_new_session_goes_on_with_the_number(tmp_path):
    cluster = FakeCluster()
    app = _app(tmp_path, cluster)
    number = (await _started(app, note="slurm 5"))["number"]
    await app.shutdown()
    assert app.backend.teardown_settled
    resumed = _app(tmp_path, cluster)
    body = await _call(resumed, "context_task_claim", TASK)
    assert (body["verdict"], body["number"]) == ("already_yours", number)
    assert (await _call(resumed, "context_task_extend", TASK, number, 30))["verdict"] == "extended"
    assert (await _call(resumed, "context_task_end", TASK, number, "done", event_id=RESULT))["verdict"] == "ended"


async def test_end_uses_finish_with_the_result_and_release_for_released(tmp_path):
    cluster = FakeCluster()
    app = _app(tmp_path, cluster)
    number = (await _started(app))["number"]
    await _call(app, "context_task_end", TASK, number, "done", event_id=RESULT, text="out.log")
    assert _sent(cluster, "finish") == [("finish", "chronolog", TASK, number, "done", RESULT_KEY)]
    record, = cluster.stored("chronolog", OUTCOMES)
    assert (record.record, record.fields.actor) == (b"out.log", ME)
    other = (await _call(app, "context_task_claim", "other"))["number"]
    released = await _call(app, "context_task_end", "other", other, "released")
    assert released["verdict"] == "ended" and "free" in released["message"]
    assert _sent(cluster, "release") == [("release", "chronolog", "other", other)]
    assert len(cluster.stored("chronolog", OUTCOMES)) == 1


async def test_end_says_that_the_outcome_record_is_missing(tmp_path):
    cluster = FakeCluster()
    app = _app(tmp_path, cluster)
    number = (await _started(app))["number"]
    cluster.script_write(CL_ERR_RPC_CAPACITY)
    body = await _call(app, "context_task_end", TASK, number, "done", event_id=RESULT)
    assert body["verdict"] == "ended" and body["record_missing"] is True
    assert "outcome record" in body["message"]


async def test_unanswered_extend_and_end(tmp_path):
    cluster = FakeCluster()
    app = _app(tmp_path, cluster)
    number = (await _started(app))["number"]
    for call, tool, args in (("extend", "context_task_extend", (5,)), ("finish", "context_task_end", ("done", RESULT)),
                             ("release", "context_task_end", ("released",)), ("list", "context_task_extend", (5,)),
                             ("list", "context_task_end", ("released",))):
        cluster.task_statuses[call].append(CL_ERR_DEADLINE_EXCEEDED)
        body = await _call(app, tool, TASK, number, *args)
        assert (body["verdict"], body["answer_complete"]) == ("unknown", False), (call, body)
        assert str(number) in body["message"] and "gain" in body["message"]
    # A call that was refused for want of a slot was not sent, so it is repeated.
    cluster.task_statuses["extend"].append(CL_ERR_RPC_CAPACITY)
    assert (await _call(app, "context_task_extend", TASK, number, 5))["verdict"] == "extended"


async def test_a_refused_claim_says_why(tmp_path):
    cluster = FakeCluster()
    app = _app(tmp_path, cluster)
    await _started(app)
    too_long = await _call(app, "context_task_claim", "other", minutes=60 * 24 * 30)
    assert too_long["verdict"] == "invalid_argument" and "minutes" in too_long["message"]
    native = app.backend._native_start_task
    app.backend._native_start_task = lambda *args: native(*args)._replace(
        status=CL_ERR_DESTROY_PENDING, answer="refused", claim=None)
    pending = await _call(app, "context_task_claim", "third")
    assert pending["verdict"] == "unavailable" and "destroy" in pending["message"]
    assert "Do not start" in pending["message"]


@pytest.mark.parametrize("tool, arguments, named", [
    ("context_task_claim", {}, "task or type"),
    ("context_task_claim", {"task": "a", "type": "b"}, "task or type"),
    ("context_task_claim", {"task": "a", "parameters": {"t": 1}}, "parameters"),
    ("context_task_claim", {"task": "a", "steps": {"t": 1}}, "steps"),
    ("context_task_claim", {"type": "melt", "parameters": {"t": None}}, "'t'"),
    ("context_task_claim", {"task": ""}, "task"),
    ("context_task_claim", {"task": "é" * 513}, "task"),
    ("context_task_claim", {"task": "\ud800"}, "task"),
    ("context_task_claim", {"task": "a", "note": "x" * 257}, "note"),
    ("context_task_claim", {"task": "a", "minutes": 0}, "minutes"),
    ("context_task_claim", {"task": "a", "minutes": float("nan")}, "minutes"),
    ("context_task_claim", {"task": "a", "minutes": 1e308}, "minutes"),
    ("context_task_claim", {"task": "a", "after": 0}, "after"),
    ("context_task_claim", {"task": "a", "after": 1 << 64}, "after"),
    ("context_task_claim", {"task": "a", "agent": "bad label"}, "agent"),
    ("context_task_claim", {"task": "a", "chronicle": "bad label"}, "chronicle"),
    ("context_task_extend", {"task": "a", "number": 0, "minutes": 1}, "number"),
    ("context_task_extend", {"task": "a", "number": 1, "minutes": -1}, "minutes"),
    ("context_task_end", {"task": "a", "number": 1, "outcome": "over"}, "outcome"),
    ("context_task_end", {"task": "a", "number": 1, "outcome": "done"}, "event_id"),
    ("context_task_end", {"task": "a", "number": 1, "outcome": "done", "event_id": {"story": "s"}}, "event_id"),
    ("context_task_end", {"task": "a", "number": 1, "outcome": "released", "event_id": RESULT}, "event_id"),
    ("context_task_end", {"task": "a", "number": 1, "outcome": "released", "text": "x"}, "text"),
    ("context_task_end", {"task": "a", "number": 1, "outcome": "done", "event_id": RESULT, "error_type": "x"},
     "error_type"),
    ("context_task_end", {"task": "a", "number": 1, "outcome": "failed", "error_type": "x" * 65537}, "error_type"),
    ("context_tasks", {"states": ["running"]}, "states"),
    ("context_tasks", {"max_results": 0}, "max_results"),
    ("context_tasks", {"max_results": 1001}, "max_results"),
    ("context_tasks", {"prefix": "x" * 1025}, "prefix"),
])
async def test_wrong_arguments_send_nothing(tmp_path, tool, arguments, named):
    cluster = FakeCluster()
    body = await _call(_app(tmp_path, cluster), tool, **arguments)
    assert body["verdict"] == "invalid_argument" and named in body["message"], body
    assert cluster.task_calls == []


async def test_list_pages_by_name_and_filters(tmp_path):
    cluster = FakeCluster()
    app = _app(tmp_path, cluster)
    for name in ("melt/a", "melt/b", "melt/c", "other"):
        await _call(app, "context_task_claim", name, note="n-" + name)
    first = await _call(app, "context_tasks", "melt/", max_results=2)
    assert [task["task"] for task in first["tasks"]] == ["melt/a", "melt/b"]
    assert (first["has_more"], first["next_cursor"], first["answer_complete"]) == (True, "melt/b", False)
    rest = await _call(app, "context_tasks", "melt/", after=first["next_cursor"])
    assert [task["task"] for task in rest["tasks"]] == ["melt/c"] and rest["has_more"] is False
    assert rest["answer_complete"] is True and rest["next_cursor"] is None
    row = rest["tasks"][0]
    assert (row["holder"], row["note"], row["state"], row["left_s"]) == (ME, "n-melt/c", "held", 600)
    cluster.clock.advance(601)
    assert len((await _call(app, "context_tasks", states=["expired"]))["tasks"]) == 4
    assert (await _call(app, "context_tasks", states=["held"]))["tasks"] == []
    missing = await _call(app, "context_tasks", chronicle="nowhere")
    assert missing["verdict"] == "not_found" and "nowhere" in missing["message"]


async def test_list_is_cut_to_the_byte_limit_and_can_be_continued(tmp_path):
    cluster = FakeCluster()
    app = _app(tmp_path, cluster, max_json_bytes=2048)
    names = [f"task-{n:02}" for n in range(20)]
    for name in names:
        await _call(app, "context_task_claim", name, note="n" * 200)
    seen, after = [], None
    while True:
        body = await _call(app, "context_tasks", after=after)
        assert body["json_bytes"] <= 2048 and body["tasks"]
        seen += [task["task"] for task in body["tasks"]]
        after = body["next_cursor"]
        if not body["has_more"]:
            break
    assert seen == names


async def test_client_library_without_task_claims(tmp_path):
    cluster = FakeCluster()
    cluster.task_support = False
    app = _app(tmp_path, cluster)
    for tool, args in (("context_task_claim", (TASK,)), ("context_task_claim", (None, "melt")),
                       ("context_task_extend", (TASK, 1, 5)), ("context_task_end", (TASK, 1, "released")),
                       ("context_tasks", ())):
        body = await _call(app, tool, *args)
        assert body["verdict"] == "unavailable" and _sentences(body["message"]) == 1
        assert "task claims" in body["message"]
    assert cluster.task_calls == []
    assert (await _call(app, "context_open", name="notes", create=True))["verdict"] == "open"


async def test_without_a_stack_the_tools_answer_unbound(tmp_path):
    app = _app(tmp_path, FakeCluster(portal_up=False))
    for tool, args in (("context_task_claim", (TASK,)), ("context_task_extend", (TASK, 1, 5)),
                       ("context_task_end", (TASK, 1, "released")), ("context_tasks", ())):
        assert (await _call(app, tool, *args))["verdict"] == "unbound"


# The outcome story, which the helper acquires beside the backend's table of holds


async def test_closing_the_outcome_story_leaves_it_to_the_helper(tmp_path):
    cluster = FakeCluster()
    app = _app(tmp_path, cluster)
    number = (await _started(app))["number"]
    handle = json.loads(await app.context_open(name=OUTCOMES))["session_handle"]
    other = json.loads(await app.context_open(name="notes", create=True))["session_handle"]
    assert json.loads(await app.context_close(handle))["verdict"] == "closed"
    assert app.backend.held() == {("chronolog", "notes"): 1}
    assert cluster.releases == 0 and cluster.holders("chronolog", OUTCOMES) == {app.backend.client_id}
    assert json.loads(await app.context_close(other))["verdict"] == "closed"
    assert cluster.releases == 1
    assert (await _call(app, "context_task_end", TASK, number, "done", event_id=RESULT))["record_missing"] is False
    reopened = json.loads(await app.context_open(name=OUTCOMES))
    assert reopened["verdict"] == "open"
    await app.shutdown()
    assert cluster.holders("chronolog", OUTCOMES) == set() and app.backend.teardown_settled


async def test_an_idle_close_of_the_outcome_story_does_not_release_it(tmp_path):
    cluster, now = FakeCluster(), [0.0]
    app = _app(tmp_path, cluster, monotonic=lambda: now[0])
    app.idle_close_s = 10.0
    await _started(app)
    await app.context_open(name=OUTCOMES)
    now[0] = 11.0
    await app.close_idle()
    assert app.backend.held() == {} and cluster.releases == 0


async def test_an_unconfirmed_open_of_the_outcome_story_never_releases_it(tmp_path):
    """The client refuses an acquire beside the helper's own as unconfirmed. The next one must not clean up."""
    cluster = FakeCluster()
    app = _app(tmp_path, cluster)
    await _started(app)
    cluster.acquire_statuses.append(CL_ERR_OUTCOME_UNCONFIRMED)
    assert json.loads(await app.context_open(name=OUTCOMES))["verdict"] == "unknown"
    assert json.loads(await app.context_open(name=OUTCOMES))["verdict"] == "open"
    assert cluster.releases == 0


async def test_a_metadata_call_refused_beside_a_task_start_is_repeated(tmp_path):
    """The client refuses CreateChronicle while the helper's first acquire in that chronicle is on its way."""
    cluster = FakeCluster()
    app = _app(tmp_path, cluster)
    await _call(app, "context_tasks")
    cluster.create_chronicle("chronolog")
    refusals = [CL_ERR_OUTCOME_UNCONFIRMED, CL_ERR_OUTCOME_UNCONFIRMED]
    create = cluster.create_chronicle
    cluster.create_chronicle = lambda name: refusals.pop() if refusals else create(name)
    cluster.lookup_gate.clear()
    try:
        starting = asyncio.create_task(app.context_task_claim(TASK))
        while not _sent(cluster, "claim"):
            await asyncio.sleep(0.005)
        assert json.loads(await app.context_open(name="notes", create=True))["verdict"] == "open"
    finally:
        cluster.lookup_gate.set()
    assert json.loads(await starting)["verdict"] == "start"
    # With no task call running the outcome really is unknown and is reported.
    refusals.append(CL_ERR_OUTCOME_UNCONFIRMED)
    assert json.loads(await app.context_open(name="more", create=True))["verdict"] == "unknown"


async def test_disconnect_waits_for_a_finish(tmp_path):
    cluster = FakeCluster()
    app = _app(tmp_path, cluster)
    number = (await _started(app))["number"]
    cluster.gate_writes()
    ending = asyncio.create_task(app.context_task_end(TASK, number, "done", RESULT))
    while not cluster.writes_waiting:
        await asyncio.sleep(0.005)
    stopping = asyncio.create_task(app.shutdown())
    await asyncio.sleep(0.2)
    assert cluster.disconnects == 0
    cluster.open_writes()
    assert json.loads(await ending)["verdict"] == "ended"
    await stopping
    assert cluster.log[-2:] == [("write", CL_SUCCESS), ("disconnect", CL_SUCCESS)]


async def test_two_calls_of_one_agent_get_one_start(tmp_path):
    cluster = FakeCluster()
    app = _app(tmp_path, cluster)
    bodies = await asyncio.gather(*(_call(app, "context_task_claim", TASK) for _ in range(4)))
    assert sorted(body["verdict"] for body in bodies) == ["already_yours"] * 3 + ["start"]
    assert len({body["number"] for body in bodies}) == 1


async def test_shutdown_does_not_wait_for_a_start(tmp_path):
    """Disconnect beside a start is safe. One that the client refuses during the helper's acquire is repeated."""
    cluster = FakeCluster()
    app = _app(tmp_path, cluster)
    cluster.create_chronicle("chronolog")
    cluster.lookup_gate.clear()
    cluster.disconnect_statuses.append(CL_ERR_OUTCOME_UNCONFIRMED)
    starting = asyncio.create_task(app.context_task_claim(TASK))
    try:
        while not cluster._claims:
            await asyncio.sleep(0.005)
        began = time.monotonic()
        await app.shutdown(budget_s=2.0)
        assert time.monotonic() - began < 1.0
        assert cluster.disconnects == 2 and app.backend.teardown_settled
        looking = [thread for thread in threading.enumerate() if thread.name == "chronolog-mcp-task-start"]
        assert looking and all(thread.daemon for thread in looking)
    finally:
        cluster.lookup_gate.set()
    assert json.loads(await starting)["verdict"] == "unknown"


async def _claim_with_a_lookup(cluster, app, during):
    """context_task_claim, with `during()` run after the claim was made and before its lookup reads."""
    cluster.lookup_gate.clear()
    try:
        starting = asyncio.create_task(_call(app, "context_task_claim", TASK))
        while not cluster.lookups:
            await asyncio.sleep(0.005)
        during()
    finally:
        cluster.lookup_gate.set()
    return await starting


@pytest.mark.parametrize("how", ["release", "take over", "free", "ran out", "gone"])
async def test_a_claim_that_ended_during_its_lookup_is_not_a_start(tmp_path, how):
    cluster = FakeCluster()
    app = _app(tmp_path, cluster)

    def end():
        if how == "release":
            number = cluster._claims["chronolog", TASK][-1].number
            assert cluster.change_task("release", "chronolog", TASK, number).status == CL_SUCCESS
        elif how == "ran out":
            cluster.clock.advance(601)
        elif how == "gone":
            cluster.task_statuses["list"].append(CL_ERR_NOT_EXIST)
        else:
            taken = cluster.take_over("chronolog", TASK, "kun")
            if how == "free":
                cluster.change_task("release", "chronolog", TASK, taken.number)

    body = await _claim_with_a_lookup(cluster, app, end)
    assert (body["verdict"], body["answer_complete"], body["claim"]) == ("unknown", False, None)
    for said in ("was ended while the lookup ran", "Do not start", "Ask again"):
        assert said in body["message"], body["message"]
    assert "already_yours" not in body["message"]


@pytest.mark.parametrize("status", [CL_ERR_DEADLINE_EXCEEDED, CL_ERR_RPC_CAPACITY, CL_ERR_DESTROY_PENDING])
async def test_a_question_without_an_answer_leaves_the_start(tmp_path, status):
    cluster = FakeCluster()
    app = _app(tmp_path, cluster)
    body = await _claim_with_a_lookup(cluster, app, lambda: cluster.task_statuses["list"].append(status))
    assert body["verdict"] == "start" and body["claim"]["state"] == "held"
    assert len(_sent(cluster, "list")) == 1


@pytest.mark.parametrize("number, state, claim_is_told", [
    (None, None, False), (0, "expired", False), (1, "held", False), (1, "released", False),  # 1: somebody else's claim
    (0, "held", True), (0, "released", True),
])
async def test_a_lost_claim_is_told_only_when_this_call_held_it(tmp_path, number, state, claim_is_told):
    """The helper's answer to a claim that was lost during the lookup, whichever claim it names."""
    cluster = FakeCluster()
    app = _app(tmp_path, cluster)
    cluster.create_chronicle("chronolog")
    start = app.backend._native_start_task

    def lost(*args):
        reply = start(*args)
        if not args[7]:  # the step before the lookup
            return reply
        claim = None
        if number is not None:
            claim = reply.claim._replace(number=reply.claim.number + number, state=state)
        return reply._replace(status=CL_ERR_TASK_CLAIM_LOST, answer="unknown", claim=claim, reason="Lost.")

    app.backend._native_start_task = lost
    body = await _call(app, "context_task_claim", TASK)
    assert body["verdict"] == "unknown" and "Do not start" in body["message"]
    assert (body["claim"] is not None) == claim_is_told
    assert ("was ended while the lookup ran" in body["message"]) != claim_is_told


async def test_a_start_without_a_lookup_is_not_checked_again(tmp_path):
    cluster = FakeCluster()
    app = _app(tmp_path, cluster)
    number = (await _started(app))["number"]
    assert len(_sent(cluster, "list")) == 1
    await _call(app, "context_task_end", TASK, number, "failed")
    lists = len(_sent(cluster, "list"))
    await _started(app, after=number)
    assert len(_sent(cluster, "list")) == lists


async def test_a_start_cancelled_before_its_thread_sent_the_claim_sends_nothing(tmp_path):
    cluster = FakeCluster()
    app = _app(tmp_path, cluster)
    dispatch, reached, go_on = app.backend._dispatch, threading.Event(), threading.Event()

    def late_dispatch(*args, drained=True, **kwargs):
        if not drained:
            reached.set()
            go_on.wait()
        return dispatch(*args, drained=drained, **kwargs)

    app.backend._dispatch = late_dispatch
    calling = asyncio.create_task(app.context_task_claim(TASK))
    while not reached.is_set():
        await asyncio.sleep(0.005)
    calling.cancel()
    with pytest.raises(asyncio.CancelledError):
        await calling
    go_on.set()
    await _no_start_runs()
    assert cluster.task_calls == []


async def _cancelled_in_its_lookup(cluster, app, **kwargs):
    """Cancel context_task_claim while its lookup runs, then let the lookup end with "start"."""
    cluster.lookup_gate.clear()
    calling = asyncio.create_task(app.context_task_claim(TASK, **kwargs))
    try:
        await _wait_until(lambda: cluster.lookups, calling)
        calling.cancel()
        with pytest.raises(asyncio.CancelledError):
            await calling
    finally:
        cluster.lookup_gate.set()


async def test_a_claim_is_given_back_when_the_client_has_room_again(tmp_path):
    """Two other task calls of the client can be on their way, so that the release is refused and not sent."""
    cluster = FakeCluster()
    app = _app(tmp_path, cluster)
    cluster.create_chronicle("chronolog")
    cluster.task_statuses["release"].extend([CL_ERR_RPC_CAPACITY] * 3)
    await _cancelled_in_its_lookup(cluster, app)
    await _released(cluster, cluster._claims["chronolog", TASK][0].number)
    await _no_start_runs()
    assert len(_sent(cluster, "release")) == 4


@pytest.mark.parametrize("how", ["the claim ends", "the server stops", "the time is over"])
async def test_a_refused_release_is_not_repeated_for_ever(tmp_path, monkeypatch, how):
    cluster = FakeCluster()
    app = _app(tmp_path, cluster)
    cluster.create_chronicle("chronolog")
    cluster.task_statuses["release"].extend([CL_ERR_RPC_CAPACITY] * 1000)
    if how == "the time is over":
        monkeypatch.setattr("chronomcp.backend.GIVE_BACK_S", 0.5)
    began = time.monotonic()
    await _cancelled_in_its_lookup(cluster, app, minutes=1 / 60 if how == "the claim ends" else 10)
    while len(_sent(cluster, "release")) < 3:
        assert time.monotonic() - began < 1, _sent(cluster, "release")
        await asyncio.sleep(0.005)
    if how == "the server stops":
        await app.shutdown()
    await asyncio.wait_for(_no_start_runs(), 5)
    assert time.monotonic() - began < 2
    sent = len(_sent(cluster, "release"))
    await asyncio.sleep(0.15)
    assert len(_sent(cluster, "release")) == sent


@pytest.mark.parametrize("when", ["before the first release", "during a pause"])
async def test_nothing_is_released_once_the_claim_is_over(tmp_path, monkeypatch, when):
    cluster, passed = FakeCluster(), [0.0]
    app = _app(tmp_path, cluster)
    app.backend._monotonic = lambda: time.monotonic() + passed[0]
    cluster.create_chronicle("chronolog")
    cluster.task_statuses["release"].extend([CL_ERR_RPC_CAPACITY] * 1000)
    sleep = time.sleep

    def late_wakeup(seconds):
        if threading.current_thread().name == "chronolog-mcp-task-start":
            passed[0] = 100.0
        sleep(seconds)

    if when == "during a pause":
        monkeypatch.setattr("chronomcp.backend.time.sleep", late_wakeup)
    cluster.lookup_gate.clear()
    calling = asyncio.create_task(app.context_task_claim(TASK, minutes=1))
    try:
        await _wait_until(lambda: cluster.lookups, calling)
        if when == "before the first release":
            passed[0] = 100.0
        calling.cancel()
        with pytest.raises(asyncio.CancelledError):
            await calling
    finally:
        cluster.lookup_gate.set()
    await _no_start_runs()
    assert len(_sent(cluster, "release")) == (0 if when == "before the first release" else 1)


async def test_the_claim_of_a_chronicle_made_again_is_given_back(tmp_path):
    """After a destroy the visor does not know the request id of the first step, so the lookup gets another number."""
    cluster = FakeCluster()
    app = _app(tmp_path, cluster)
    cluster.create_chronicle("chronolog")
    claim = cluster.claim_task

    def once(*args):
        cluster.claim_task = claim
        reply = claim(*args)
        cluster._claims.clear()
        cluster._task_requests.clear()
        return reply

    cluster.claim_task = once
    await _cancelled_in_its_lookup(cluster, app)
    await _released(cluster, 1_700_000_002)


@pytest.mark.parametrize("how", ["cancel", "time limit"])
async def test_no_chronicle_is_created_by_a_call_that_ended_while_it_waited(tmp_path, how):
    """A slow acquire of another tool holds the metadata calls back."""
    cluster = FakeCluster()
    app = _app(tmp_path, cluster, timeout_s=0.3)
    await _call(app, "context_tasks")
    with app.backend._metadata:
        calling = asyncio.create_task(app.context_task_claim(TASK))
        await _wait_until(lambda: _sent(cluster, "claim"), calling)
        await asyncio.sleep(0.05)
        if how == "cancel":
            calling.cancel()
            with pytest.raises(asyncio.CancelledError):
                await calling
        else:
            assert json.loads(await calling)["verdict"] == "unknown"
    await asyncio.sleep(0.1)
    assert cluster._chronicles == {} and len(_sent(cluster, "claim")) == 1


async def test_no_chronicle_is_created_again_after_a_cancel(tmp_path):
    cluster = FakeCluster()
    app = _app(tmp_path, cluster)
    await _call(app, "context_tasks")
    tries, go_on = [], threading.Event()

    def refused(chronicle):
        tries.append(chronicle)
        go_on.wait()
        return CL_ERR_RPC_CAPACITY

    cluster.create_chronicle = refused
    calling = asyncio.create_task(app.context_task_claim(TASK))
    try:
        await _wait_until(lambda: tries, calling)
        calling.cancel()
        with pytest.raises(asyncio.CancelledError):
            await calling
    finally:
        go_on.set()
    await asyncio.sleep(0.3)
    assert tries == ["chronolog"]


@pytest.mark.parametrize("how", ["start", "not released", "no answer", "time limit"])
async def test_the_time_left_counts_from_the_answer_and_not_from_the_claim(tmp_path, how):
    """The lookup takes ten seconds of a claim of one minute."""
    cluster, passed = FakeCluster(), [0.0]
    app = _app(tmp_path, cluster, look_up_s=0.2 if how == "time limit" else None)
    app.backend._monotonic = lambda: time.monotonic() + passed[0]
    cluster.create_chronicle("chronolog")

    def ten_seconds():
        cluster.clock.advance(10)
        passed[0] = 10.0

    if how in ("start", "not released"):
        if how == "not released":
            cluster.set_keeper("keeper-1", "no_answer")
            cluster.task_statuses["release"].append(CL_ERR_DEADLINE_EXCEEDED)
            app.backend.task_lookup_s = 0.3
        cluster.lookup_gate.clear()
        calling = asyncio.create_task(_call(app, "context_task_claim", TASK, minutes=1))
        try:
            await _wait_until(lambda: cluster.lookups, calling)
            ten_seconds()
        finally:
            cluster.lookup_gate.set()
        body = await calling
    elif how == "no answer":
        claim = cluster.claim_task

        def unanswered(*args):
            ten_seconds()
            return claim(*args)._replace(now=0)  # the client has no time of the visor without an answer

        def first(*args):
            reply = claim(*args)
            cluster.task_statuses["claim"].append(CL_ERR_DEADLINE_EXCEEDED)
            cluster.claim_task = unanswered
            return reply

        cluster.claim_task = first
        body = await _call(app, "context_task_claim", TASK, minutes=1)
    else:
        cluster.lookup_gate.clear()
        calling = asyncio.create_task(_call(app, "context_task_claim", TASK, minutes=1))
        try:
            await _wait_until(lambda: cluster.lookups, calling)
            ten_seconds()
            body = await calling
        finally:
            cluster.lookup_gate.set()
    assert (body["verdict"], body["claim"]["state"]) == ("start" if how == "start" else "unknown", "held")
    assert 48 <= body["left_s"] <= 50
    if how == "start":
        assert f"({body['left_s']} s from now)" in body["message"]


async def test_a_start_knows_the_visors_time_only_from_an_answer(tmp_path):
    cluster = FakeCluster()
    app = _app(tmp_path, cluster)
    start = TaskStart(app.backend, "chronolog", TASK, ME, 60)
    assert start.now() == 0
    claim, calls = cluster.claim_task, []

    def second_unanswered(*args):
        calls.append(args)
        return claim(*args) if len(calls) == 1 else TaskReply(CL_ERR_DEADLINE_EXCEEDED)

    cluster.claim_task = second_unanswered  # the first answer is that the chronicle does not exist
    reply = await start.claim(deadline=time.monotonic() + 5)
    assert (reply.status, len(calls)) == (CL_ERR_DEADLINE_EXCEEDED, 2)
    assert cluster.clock.now_ns() < start.now() < cluster.clock.now_ns() + 5 * 10**9


def _page_of(budget, rows, more):
    service = TaskService(SimpleNamespace(max_json_bytes=budget))
    return json.loads(service._page("chronolog", rows, more))


def _rows(count, size):
    return [{"task": f"é{n:04}" + "n" * (size + n * 7 % 31), "left_s": n} for n in range(count)]


@pytest.mark.parametrize("more", [False, True])
def test_a_page_has_as_many_rows_as_fit(more):
    rows = _rows(12, 20)
    for budget in range(100, 1200):
        body = _page_of(budget, rows, more)
        kept = len(body["tasks"])
        cut = more or kept < len(rows)
        assert body["tasks"] == rows[:kept] and kept >= 1
        assert (body["has_more"], body["next_cursor"]) == (cut, rows[kept - 1]["task"] if cut else None)

        def size(keep):
            cut = more or keep < len(rows)
            return json_size(result("ok", not cut, cut, rows[keep - 1]["task"] if cut else None,
                                    chronicle="chronolog", tasks=rows[:keep])) + 32

        assert kept == max([keep for keep in range(2, len(rows) + 1) if size(keep) <= budget], default=1)
    assert _page_of(1200, [], False)["tasks"] == []


def test_a_long_page_is_measured_once(monkeypatch):
    """The event loop, and with it every other tool, waits for this."""
    measured = []
    monkeypatch.setattr(tasks, "json_size", lambda value: measured.append(json_size(value)) or measured[-1])
    rows = _rows(1000, 1000)
    assert _page_of(24 << 10, rows, False)["has_more"] is True
    assert sum(measured) < 3 * json_size(rows)


async def test_a_server_that_cannot_claim_releases_the_outcome_story(tmp_path):
    cluster = FakeCluster()
    writer, reader = _app(tmp_path, cluster), _app(tmp_path, cluster, None)
    assert json.loads(await writer.context_open(name=OUTCOMES, create=True))["verdict"] == "open"
    opened = json.loads(await reader.context_open(name=OUTCOMES, access="read_only"))
    assert opened["verdict"] == "open", opened
    assert json.loads(await reader.context_close(opened["session_handle"]))["verdict"] == "closed"
    assert cluster.holders("chronolog", OUTCOMES) == {writer.backend.client_id} and cluster.releases == 1


def _later(app):
    """Stop the backend's steady clock, so that a slow host changes nothing. It goes on by the number in this list.
    It stops at a whole second, because the sum with a fraction can be rounded."""
    began, passed = time.monotonic() // 1, [0.0]
    app.backend._monotonic = lambda: began + passed[0]
    return passed


def _pass_time_after(monkeypatch, app, seconds, moment):
    """Let time pass in the event loop: after the thread of this step of a start (1 or 2) has its answer, or after the
    last wait of the tool ("wait")."""
    passed, in_thread, wait_for = _later(app), server._in_daemon_thread, asyncio.wait_for
    steps = []

    async def after_thread(name, call):
        answer = await in_thread(name, call)
        if name == "chronolog-mcp-task-start":
            steps.append(answer)
            if len(steps) == moment:
                passed[0] = seconds
        return answer

    async def after_wait(work, limit):
        answer = await wait_for(work, limit)
        if moment == "wait" and not isinstance(answer, tasks._LookUp):
            passed[0] = seconds
        return answer

    monkeypatch.setattr(server, "_in_daemon_thread", after_thread)
    monkeypatch.setattr(tasks.asyncio, "wait_for", after_wait)


async def _late(monkeypatch, app, seconds, tool, *args, moment="wait", **kwargs):
    """Call a tool and let time pass before it answers, see _pass_time_after."""
    with monkeypatch.context() as patched:
        _pass_time_after(patched, app, seconds, moment)
        return await _call(app, tool, *args, **kwargs)


@pytest.mark.parametrize("look_up", [True, False])
@pytest.mark.parametrize("moment", ["thread", "wait"])
@pytest.mark.parametrize("passed, verdict", [(59.5, "start"), (60.0, "unknown"), (61.0, "unknown")])
async def test_no_start_once_the_time_of_the_claim_is_over(tmp_path, monkeypatch, look_up, moment, passed, verdict):
    """The event loop can come back to the call long after the visor answered, and another agent has the task then."""
    cluster = FakeCluster()
    app = _app(tmp_path, cluster)
    cluster.create_chronicle("chronolog")
    again = {}
    if not look_up:
        again["after"] = (await _started(app))["number"]
        await _call(app, "context_task_end", TASK, again["after"], "failed")
    last_step = 2 if look_up else 1
    body = await _late(monkeypatch, app, passed, "context_task_claim", TASK, minutes=1,
                       moment=last_step if moment == "thread" else moment, **again)
    assert body["verdict"] == verdict, body
    if verdict == "start":
        assert body["left_s"] == 1 and "(1 s from now)" in body["message"]
        return
    assert (body["answer_complete"], body["claim"], body["left_s"]) == (False, None, 0)
    assert body["status"] == "CL_ERR_TASK_CLAIM_LOST"
    for said in ("was over before this answer", "Do not start", "Ask again with the same arguments."):
        assert said in body["message"], body["message"]
    assert "released" not in body["message"] and "already_yours" not in body["message"]


@pytest.mark.parametrize("passed, verdict", [(59.3, "start"), (59.7, "unknown")])
async def test_a_part_of_a_second_counts_at_the_end_of_a_claim(tmp_path, monkeypatch, passed, verdict):
    """Half a second of the claim is over on the visor's clock when the lookup begins."""
    cluster = FakeCluster()
    app = _app(tmp_path, cluster)
    cluster.create_chronicle("chronolog")
    claim = cluster.claim_task

    def half_a_second(*args):
        reply = claim(*args)
        cluster.clock.advance(0.5)
        return reply

    cluster.claim_task = half_a_second
    body = await _late(monkeypatch, app, passed, "context_task_claim", TASK, minutes=1)
    assert body["verdict"] == verdict, body


async def test_two_agents_are_not_told_to_start_when_the_first_answer_comes_late(tmp_path, monkeypatch):
    cluster = FakeCluster()
    first, second = _app(tmp_path, cluster), _app(tmp_path, cluster, "writer-b")
    passed, wait_for, others = _later(first), asyncio.wait_for, []

    async def late(work, limit):
        answer = await wait_for(work, limit)
        if not others and not isinstance(answer, tasks._LookUp):
            others.append(None)
            passed[0] = 61.0
            cluster.clock.advance(61)
            others[0] = await _call(second, "context_task_claim", TASK, minutes=1)
        return answer

    monkeypatch.setattr(tasks.asyncio, "wait_for", late)
    body = await _call(first, "context_task_claim", TASK, minutes=1)
    assert [body["verdict"], others[0]["verdict"]] == ["unknown", "start"]


async def test_the_time_of_a_claim_counts_from_before_the_request(tmp_path):
    """The answer of the visor is on its way for the whole time of the claim."""
    cluster = FakeCluster()
    app = _app(tmp_path, cluster, timeout_s=100)
    cluster.create_chronicle("chronolog")
    number = (await _started(app))["number"]
    await _call(app, "context_task_end", TASK, number, "failed")
    passed, start = _later(app), app.backend._native_start_task

    def slow(*args):
        reply = start(*args)
        passed[0] += 61
        return reply

    app.backend._native_start_task = slow
    body = await _call(app, "context_task_claim", TASK, minutes=1, after=number)
    assert (body["verdict"], body["claim"]) == ("unknown", None)


async def test_the_client_librarys_answer_after_the_time_of_the_claim_names_no_claim_to_release(tmp_path):
    """The library compares the time itself when it has the GIL back. It gives the claim as held, without time left."""
    cluster = FakeCluster()
    app = _app(tmp_path, cluster)
    cluster.create_chronicle("chronolog")
    start = app.backend._native_start_task
    for step in (False, True):  # without and with the lookup
        def late(*args, step=step):
            reply = start(*args)
            return reply if args[7] != step else reply._replace(
                status=CL_ERR_TASK_CLAIM_LOST, answer="unknown", now=reply.claim.until,
                reason="The time of the task claim was over before this answer.")

        app.backend._native_start_task = late
        body = await _call(app, "context_task_claim", f"{TASK}/{step}")
        assert (body["verdict"], body["claim"], body["left_s"]) == ("unknown", None, 0)
        assert body["message"].endswith("Do not start the work. Ask again with the same arguments."), body["message"]


async def test_the_time_limit_after_the_end_of_the_claim_names_no_claim_to_release(tmp_path):
    cluster = FakeCluster()
    app = _app(tmp_path, cluster, look_up_s=0.1)
    cluster.create_chronicle("chronolog")
    passed = _later(app)
    cluster.lookup_gate.clear()
    calling = asyncio.create_task(_call(app, "context_task_claim", TASK, minutes=1))
    try:
        await _wait_until(lambda: cluster.lookups, calling)
        passed[0] = 60
        body = await calling
    finally:
        cluster.lookup_gate.set()
    assert (body["verdict"], body["claim"]) == ("unknown", None)
    assert body["message"].endswith("Ask again with the same arguments."), body["message"]


async def test_already_yours_and_extended_are_not_told_once_the_time_is_over(tmp_path, monkeypatch):
    cluster = FakeCluster()
    app = _app(tmp_path, cluster)
    number = (await _started(app, minutes=1))["number"]
    body = await _late(monkeypatch, app, 20, "context_task_claim", TASK)
    assert (body["verdict"], body["left_s"]) == ("already_yours", 40)
    body = await _late(monkeypatch, app, 60, "context_task_claim", TASK)
    assert (body["verdict"], body["claim"]) == ("unknown", None)
    assert "Do not start" in body["message"] and "Ask again with the same arguments." in body["message"]
    body = await _late(monkeypatch, app, 20, "context_task_extend", TASK, number, 2)
    assert (body["verdict"], body["left_s"]) == ("extended", 100)
    body = await _late(monkeypatch, app, 120, "context_task_extend", TASK, number, 2)
    assert (body["verdict"], body["answer_complete"], body["left_s"]) == ("unknown", False, 0)
    assert "over before this answer" in body["message"] and "Ask again" in body["message"]
    assert [row["left_s"] for row in (await _late(monkeypatch, app, 20, "context_tasks"))["tasks"]] == [100]


async def test_an_unanswered_change_counts_the_time_it_took(tmp_path):
    cluster = FakeCluster()
    app = _app(tmp_path, cluster)
    number = (await _started(app, minutes=1))["number"]
    passed = _later(app)
    for tool, args in (("context_task_extend", (5,)), ("context_task_end", ("released",))):
        passed[0] = 0.0

        def unanswered(*_args, **_kwargs):
            passed[0] = 2.0
            return TaskReply(CL_ERR_DEADLINE_EXCEEDED)

        cluster.change_task = unanswered
        body = await _call(app, tool, TASK, number, *args)
        assert (body["verdict"], body["left_s"]) == ("unknown", 58)


async def test_done_whose_claim_ran_out_names_no_open_claim(tmp_path, monkeypatch):
    """As test_done_whose_claim_could_not_be_closed, but the answer comes after the time of the claim."""
    cluster = FakeCluster()
    app = _app(tmp_path, cluster)
    await _call(app, "context_task_end", TASK, (await _started(app))["number"], "done", event_id=RESULT)
    cluster._claims.clear()
    cluster.task_statuses["finish"].append(CL_ERR_DEADLINE_EXCEEDED)
    body = await _late(monkeypatch, app, 60, "context_task_claim", TASK, minutes=1)
    assert (body["verdict"], body["claim"]) == ("done", None) and body["outcome_record"]["story"] == OUTCOMES
    assert "Do not start it" in body["message"] and "context_task_end" not in body["message"]


@pytest.mark.parametrize("why", ["another server has the identity", "the state cannot be read"])
async def test_a_server_whose_identity_is_read_only_releases_the_outcome_story(tmp_path, monkeypatch, why):
    cluster = FakeCluster()
    writer = _app(tmp_path, cluster)
    assert json.loads(await writer.context_open(name=OUTCOMES, create=True))["verdict"] == "open"
    if why == "the state cannot be read":
        def broken(*_args, **_kwargs):
            raise server.StateError("the state is broken")

        monkeypatch.setattr(server.State, "open", broken)
    reader = _app(tmp_path, cluster)
    assert (await _call(reader, "context_task_claim", TASK))["verdict"] not in ("start", "unknown")
    opened = json.loads(await reader.context_open(name=OUTCOMES, access="read_only"))
    assert opened["verdict"] == "open", opened
    assert json.loads(await reader.context_close(opened["session_handle"]))["verdict"] == "closed"
    assert cluster.holders("chronolog", OUTCOMES) == {writer.backend.client_id} and cluster.releases == 1
