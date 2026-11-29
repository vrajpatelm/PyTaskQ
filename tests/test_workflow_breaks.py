"""
Workflows on real worker processes and a real redis-server, attacked on purpose: a wide group finishing
on several workers at once, a worker killed with SIGKILL mid-group (restarted, or replaced by another
worker), and a workflow cancelled while its steps run.

Each test checks the end state in Redis, not only the workflow's status: every step counted once, the
next stage started once, nothing left in a processing list, a queue or the running-workflows set.
"""

import asyncio
import json
import signal
import sys
from unittest.mock import patch

import pytest

from pytaskq import chain, group, workflows
from pytaskq.core import queueing
from pytaskq.core.keys import k as rkey
from tests import workflow_tasks as t
from tests.test_v060 import _until, fleet, needs_redis, redis_url  # noqa: F401  (fixtures)

APP = "tests.workflow_tasks:queue"

pytestmark = [needs_redis, pytest.mark.skipif(sys.platform == "win32", reason="needs SIGKILL and redis-server")]


def _ids(w, word):
    return [int(ln[1]) for ln in w.lines(word)]


async def _start_workflow(r, *stages):
    with patch("pytaskq.app._redis", lambda: r):
        return (await t.queue.workflow(chain(*stages)))["workflow_id"]


async def _wait(r, wf_id, timeout=60):
    with patch("pytaskq.app._redis", lambda: r):
        return await t.queue.wait_workflow(wf_id, timeout=timeout)


async def _assert_nothing_left(r, wf_id):
    """No job held by any worker, waiting in a queue or the delayed set, and the workflow isn't 'running'."""
    held = {k: v async for k in r.scan_iter(match=rkey("processing_queue:*")) if (v := await r.lrange(k, 0, -1))}
    assert held == {}, "jobs still in a processing list"
    for key in queueing.queue_keys("default"):
        assert await r.llen(key) == 0, f"{key} still holds jobs"
    assert not [x for x in await r.zrange(rkey("delayed_tasks"), 0, -1) if wf_id in x]
    assert await r.zscore(workflows.RUNNING_KEY, wf_id) is None


async def test_a_wide_group_on_three_workers_starts_the_next_stage_exactly_once(fleet):
    r, start = fleet
    w = start(app=APP)
    start(app=APP)
    start(app=APP)
    n = 40
    wf_id = await _start_workflow(r, group(t.wf_step.si(i, 0.1) for i in range(n)), t.wf_collect.s())
    info = await _wait(r, wf_id)

    assert info["status"] == "Succeeded", info
    assert info["done_steps"] == info["total_steps"] == n + 1 and info["failed_steps"] == 0
    assert sorted(_ids(w, "step_end")) == list(range(n)), "every step ran once"
    assert len({ln[-1] for ln in w.lines("step_start")}) >= 2, "the group really ran on several workers"
    assert len(w.lines("collect")) == 1, "the next stage started once"
    assert json.loads(await r.hget(queueing.task_key(f"{wf_id}.1.0"), "result")) == list(range(n)), \
        "results reach the next stage complete and in the group's order"
    await _assert_nothing_left(r, wf_id)


async def test_a_worker_killed_mid_group_and_restarted_still_finishes_with_exact_counts(fleet):
    r, start = fleet
    w1 = start(app=APP, name="w1", io=4)
    wf_id = await _start_workflow(r, group(t.wf_step.si(i, 2.0) for i in range(6)), t.wf_collect.s())

    async def four_running():
        return len(w1.lines("step_start")) >= 4
    assert await _until(four_running, 20)
    w1.stop(signal.SIGKILL)
    killed = set(_ids(w1, "step_start")) - set(_ids(w1, "step_end"))
    assert killed, "the kill landed mid-step"

    start(app=APP, name="w1", io=4)                     # the same worker comes back and puts its jobs back
    info = await _wait(r, wf_id)

    assert info["status"] == "Succeeded", info
    assert info["done_steps"] == info["total_steps"] == 7 and info["failed_steps"] == 0
    starts = _ids(w1, "step_start")
    for i in range(6):
        assert starts.count(i) == (2 if i in killed else 1), f"step {i}: at-least-once, and only a killed step twice"
        if i in killed:
            assert await r.hget(queueing.task_key(f"{wf_id}.0.{i}"), "recoveries") == "1"
    assert len(w1.lines("collect")) == 1
    assert json.loads(await r.hget(queueing.task_key(f"{wf_id}.1.0"), "result")) == list(range(6))
    await _assert_nothing_left(r, wf_id)


async def test_another_worker_takes_over_the_steps_of_a_worker_killed_mid_group(fleet):
    r, start = fleet
    fast_ttl = {"WORKER_HEARTBEAT_TTL": "3"}
    start(app=APP, name="lead", io=1, env=fast_ttl)

    async def lead_is_leader():
        return await r.get(rkey("pytaskq:leader_lock")) == "lead"
    assert await _until(lead_is_leader, 20)              # the survivor runs the sweeper
    victim = start(app=APP, name="victim", io=4, env=fast_ttl)
    wf_id = await _start_workflow(r, group(t.wf_step.si(i, 2.0) for i in range(6)), t.wf_collect.s())

    async def victim_holds_two():
        return await r.llen(rkey("processing_queue:victim")) >= 2
    assert await _until(victim_holds_two, 20)
    victim.stop(signal.SIGKILL)
    # Read once it's dead, so the list can't change. It may hold jobs taken but not yet started:
    # those are put back without counting a recovery (only a running job counts one).
    held = {json.loads(x)["task_id"] for x in await r.lrange(rkey("processing_queue:victim"), 0, -1)}
    running = {f"{wf_id}.0.{i}" for i in set(_ids(victim, "step_start")) - set(_ids(victim, "step_end"))}
    assert held, "the kill left jobs behind"
    info = await _wait(r, wf_id, timeout=60)

    assert info["status"] == "Succeeded", info
    assert info["done_steps"] == info["total_steps"] == 7 and info["failed_steps"] == 0
    for tid in held:
        rec = await r.hgetall(queueing.task_key(tid))
        assert rec["status"] == "Success", rec
        assert rec.get("recoveries") == ("1" if tid in running else None), (tid in running, rec)
        assert "victim" in rec.get("note", ""), "the record says where it was recovered from"
    assert sorted(set(_ids(victim, "step_end"))) == list(range(6))
    assert len(victim.lines("collect")) == 1
    await _assert_nothing_left(r, wf_id)


async def test_cancelling_a_workflow_while_its_group_runs_stops_everything(fleet):
    r, start = fleet
    w = start(app=APP, io=3)
    start(app=APP, io=3)
    n = 12
    wf_id = await _start_workflow(r, group(t.wf_step.si(i, 2.0) for i in range(n)), t.wf_collect.s())

    async def six_running():
        return len(w.lines("step_start")) >= 6
    assert await _until(six_running, 20)
    with patch("pytaskq.app._redis", lambda: r):
        assert await t.queue.cancel_workflow(wf_id) is True
    started_before = set(_ids(w, "step_start"))
    steps = [f"{wf_id}.0.{i}" for i in range(n)]

    async def all_final():
        statuses = [await r.hget(queueing.task_key(s), "status") for s in steps]
        held = [k async for k in r.scan_iter(match=rkey("processing_queue:*")) if await r.llen(k)]
        return all(st in queueing.FINAL_STATES for st in statuses) and not held
    assert await _until(all_final, 30)
    await asyncio.sleep(1.0)                            # time for anything that would wrongly start

    info = await _wait(r, wf_id, timeout=5)
    assert info["status"] == "Cancelled", info
    assert set(_ids(w, "step_start")) == started_before, "no step started after the cancel"
    assert w.lines("collect") == [], "the next stage never ran"
    statuses = {s: await r.hget(queueing.task_key(s), "status") for s in steps}
    assert set(statuses.values()) == {"Cancelled"}, statuses
    later = await r.hget(queueing.task_key(f"{wf_id}.1.0"), "status")
    assert later in (None, "Cancelled")
    await _assert_nothing_left(r, wf_id)
