"""
Jobs that don't run now (a Defer) go where they belong, without using a retry.

Covers the two paths no other test reached: a CPU pool that broke while a job waited for it, and a
rate_limit job that lost its turn while it waited for a thread.
"""
import json
import time

import pytest

from pytaskq import worker
from pytaskq.core import queueing
from tests import brk_tasks
from tests.test_break_fixes import handle, queue_and_pop
from tests.test_v050 import cpu_pool, env  # noqa: F401  (fixtures)


async def test_a_job_whose_cpu_pool_broke_goes_back_to_the_front_of_its_queue_unretried(env, cpu_pool):
    r = env
    pool = await cpu_pool(1)
    pool.broken_reason = "The worker couldn't start new CPU processes."
    pool.broken.set()
    raw = await queue_and_pop(r, queueing.new_payload("double", [1], task_id="cpu1"))
    await queueing.enqueue(r, queueing.new_payload("double", [2], task_id="later"))
    await handle(r, raw, {"double": {"handler": brk_tasks.double, "type": "cpu"}}, process_pool=pool)
    assert await r.llen("processing_queue:test-worker") == 0
    first_in_line = json.loads((await r.lrange("queue:default", -1, -1))[0])
    assert first_in_line["task_id"] == "cpu1", "put back at the front, ahead of later jobs"
    meta = await r.hgetall("task:cpu1")
    assert meta["status"] == "Queued" and "couldn't run CPU tasks" in meta["note"]
    assert first_in_line.get("retry_count", 0) == 0, "not the job's fault: no retry used"


async def test_a_rate_limited_job_that_lost_its_turn_while_waiting_for_a_thread_waits_for_the_next(env):
    r = env
    turns, started = worker.admission.limit_key("turns", "call"), worker.admission.limit_key("started", "call")
    worker.run.rate_go["late"] = (time.monotonic() - 0.5, 1.0, "call", "1/s")    # its "go" came 0.5 s ago
    # Meanwhile another job really started: the 1/s limit now counts from that start.
    assert await r.eval(worker.RATE_SCRIPT, 3, turns, started, worker.admission.limit_key("started_by", "call"), "", "1.0", "other", "", "confirm") == "go"
    with pytest.raises(worker.admission.WaitInDelayedSet) as waits:
        await worker.admission.confirm_turn(r, "late")
    wait = waits.value
    assert 0.5 <= wait.due - time.time() <= 1.05, "its new turn is a full gap after the other start"
    assert wait.changes == {"rate_slot": wait.due} and "rate_limit=1/s" in wait.note
    assert "late" not in worker.run.rate_go, "its old 'go' is used up"
