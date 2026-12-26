"""
A job id used again must start clean: nothing an earlier job with that id left in Redis may stop, cancel or
delete the new one. And a job Redis lost while a worker held it still runs and is recorded.
"""
import json
import time
from unittest.mock import patch

import pytest

import pytaskq.worker as worker
from pytaskq import workflows
from pytaskq.core import queueing
from pytaskq.core.config import settings
from tests.test_v050 import env, pop, run_one  # noqa: F401  (fixtures)
from tests.test_v070 import _running_on

TASKS = {"ok": {"handler": lambda n=0: n, "type": "io", "max_retries": 0}}


async def _expire(r, task_id):
    """What RESULT_TTL (or FINISHED_JOBS_KEPT) does: the record goes, whatever else the job left stays."""
    assert await r.delete(queueing.task_key(task_id)) == 1


async def test_an_id_whose_earlier_job_was_recovered_runs_again_after_its_record_expired(env):
    r = env
    await queueing.enqueue(r, queueing.new_payload("ok", [1], task_id="report"))
    await _running_on(r, "dead", "report")
    assert await worker.recovery.recover_worker("dead", "recovered", count=True) == 1
    await run_one(r, TASKS)
    assert await r.hget("task:report", "status") == "Success" and await r.exists("fence:report")
    await _expire(r, "report")
    await queueing.enqueue(r, queueing.new_payload("ok", [2], task_id="report"))
    await run_one(r, TASKS)
    record = await r.hgetall("task:report")
    assert (record["status"], record["result"]) == ("Success", "2")
    assert (await r.lrange(queueing.RECENT_KEY, 0, -1)).count("report") == 1, "listed once in the dashboard"


async def test_trimming_old_jobs_never_deletes_a_waiting_job_that_reuses_an_id(env):
    r = env
    await queueing.enqueue(r, queueing.new_payload("ok", task_id="again"))
    await run_one(r, TASKS)
    await _expire(r, "again")
    await queueing.enqueue(r, queueing.new_payload("ok", task_id="again", queue="held"))
    with patch.object(settings, "FINISHED_JOBS_KEPT", 2):
        for n in range(4):
            await queueing.enqueue(r, queueing.new_payload("ok", task_id=f"other-{n}"))
            await run_one(r, TASKS)
    assert await r.hget("task:again", "status") == "Queued"
    assert await queueing.cancel(r, "again") == (True, "Cancelled")


@pytest.mark.parametrize("status, kept", [("Queued", True), ("Processing", True), ("RetryScheduled", True),
                                          ("Success", False), ("DeadLetter", False), ("Cancelled", False)])
async def test_the_history_limit_deletes_only_finished_records(env, status, kept):
    """Also when a worker of an older version left a live job's id in the history."""
    r = env
    await r.hset("task:old", "status", status)
    await r.zadd(queueing.FINISHED_KEY, {"old": 1})
    with patch.object(settings, "FINISHED_JOBS_KEPT", 1):
        await queueing.enqueue(r, queueing.new_payload("ok", task_id="new"))
        await run_one(r, TASKS)
    assert await r.exists("task:old") == kept
    assert await r.zscore(queueing.FINISHED_KEY, "old") is None


async def test_a_cancel_request_ends_with_a_job_that_hit_the_crash_limit(env):
    r = env
    await queueing.enqueue(r, queueing.new_payload("ok", task_id="c1"))
    await _running_on(r, "dead", "c1")
    assert await queueing.cancel(r, "c1") == (True, queueing.STOPPING)
    with patch.object(worker.conf, "MAX_RECOVERIES", 1):
        await worker.recovery.recover_worker("dead", "recovered", count=True)
    assert await r.hget("task:c1", "status") == "DeadLetter"
    await _expire(r, "c1")
    await queueing.enqueue(r, queueing.new_payload("ok", [5], task_id="c1"))
    await run_one(r, TASKS)
    assert await r.hget("task:c1", "status") == "Success", "nobody cancelled this one"


async def test_a_workflow_id_used_again_after_a_cancel_runs_every_step(env):
    r = env
    plan = [[{"task": "ok", "args": [n], "kwargs": {}, "immutable": True}] for n in (1, 2)]
    await workflows.start(r, plan, workflow_id="daily")
    await workflows.cancel(r, "daily", by="ops")
    await r.delete("wf:daily", "task:daily.0.0")                # both expired
    await workflows.start(r, plan, workflow_id="daily")
    await run_one(r, TASKS)
    await run_one(r, TASKS)
    assert (await r.hgetall("wf:daily"))["status"] == "Succeeded"


async def test_a_job_redis_lost_while_it_waited_in_a_worker_runs_and_is_recorded(env):
    r = env
    await queueing.enqueue(r, queueing.new_payload("ok", [7], task_id="w1", priority="high"))
    real_pop = pop

    async def pop_then_lose_everything(r, queues):
        raw = await real_pop(r, queues)
        await r.flushall()
        return raw
    with patch("tests.test_v050.pop", pop_then_lose_everything):
        await run_one(r, TASKS)
    record = await r.hgetall("task:w1")
    assert (record["status"], record["result"], record["task_name"], record["priority"]) == ("Success", "7", "ok", "high")
    assert "Redis lost its data" in record["note"] and json.loads(record["payload"])["args"] == [7]
    assert await r.ttl("task:w1") > 0 and await r.llen(worker.conf.processing_key()) == 0


async def test_a_lost_job_that_started_is_recovered_when_its_worker_dies(env):
    """It's listed under its worker again before its code runs, so a crash doesn't lose it a second time."""
    r = env
    listed = {}

    async def look():
        listed["jobs"] = await r.lrange(worker.conf.processing_key(), 0, -1)
        listed["status"] = await r.hget("task:w2", "status")
    await queueing.enqueue(r, queueing.new_payload("look", task_id="w2"))
    real_pop = pop

    async def pop_then_lose_everything(r, queues):
        raw = await real_pop(r, queues)
        await r.flushall()
        return raw
    with patch("tests.test_v050.pop", pop_then_lose_everything):
        await run_one(r, {"look": {"handler": look, "type": "async", "max_retries": 0}})
    assert [json.loads(j)["task_id"] for j in listed["jobs"]] == ["w2"] and listed["status"] == "Processing"
