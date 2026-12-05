"""
Where the worker's run state, its "not now" paths (Defer) and the task limits meet.

Each test sets up one clash between a newer part of the worker and an older feature, and checks the
guarantee that must survive it: no max_concurrency place leaks, no job runs twice or gets lost, and a
second run in the same process starts clean.
"""
import asyncio
import json
import threading
import time
from unittest.mock import patch

import pytest

from pytaskq import worker
from pytaskq.core import clock, queueing
from pytaskq.core.throttle import Throttle
from tests import brk_tasks
from tests.test_break_fixes import _noop, cpu_pool, handle, queue_and_pop, twin  # noqa: F401  (fixtures)
from tests.test_v050 import env  # noqa: F401  (fixture)

LIMITED = {"call": {"handler": brk_tasks.quick, "type": "io", "max_retries": 0, "max_concurrency": 1,
                    "rate_limit": "1/s", "rate_interval": 1.0}}


async def _places_taken(r, name="call"):
    return await r.zcard(worker.admission.limit_key("running", name))


async def test_a_job_that_loses_its_rate_turn_at_start_gives_its_max_concurrency_place_back(env):
    r = env
    raw = await queue_and_pop(r, queueing.new_payload("call", [0.01, 1], task_id="lost-turn"))

    async def lost_turn(_r, task_id):
        raise worker.admission._rate_turn(clock.now() + 5, "1/s")

    with patch.object(worker.admission, "confirm_turn", lost_turn):
        await handle(r, raw, LIMITED)
    assert await _places_taken(r) == 0, "its place is free for the next job"
    assert not worker.run.lease_of and not worker.run.leases
    assert await r.zscore("delayed_tasks", raw) is None, "the old copy isn't kept"
    assert await r.zcard("delayed_tasks") == 1 and await r.hget("task:lost-turn", "status") == "Queued"
    assert await r.llen(worker.conf.processing_key()) == 0


async def test_a_job_whose_cpu_pool_broke_gives_its_max_concurrency_place_back(env, cpu_pool):
    r = env
    pool = await cpu_pool(1)
    pool.broken_reason = "test"
    pool.broken.set()
    tasks = {"double": {"handler": brk_tasks.double, "type": "cpu", "max_concurrency": 1}}
    raw = await queue_and_pop(r, queueing.new_payload("double", [1], task_id="broken-pool"))
    await handle(r, raw, tasks, process_pool=pool)
    assert await _places_taken(r, "double") == 0
    assert await r.llen("queue:default") == 1, "back on its queue for a healthy worker"


async def test_a_job_handed_over_while_it_waited_to_start_gives_its_place_back_and_leaves_the_live_copy(env):
    r = env
    raw = await queue_and_pop(r, queueing.new_payload("call", [0.01, 1], task_id="moved"))
    await r.set("fence:moved", 7)              # another worker took it over meanwhile (its fence moved on)
    await r.hset("task:moved", mapping={"status": "Processing", "worker_id": "other-worker"})
    with patch.object(worker.admission, "confirm_turn", _noop):
        await handle(r, raw, LIMITED)
    assert await _places_taken(r) == 0
    assert await r.llen(worker.conf.processing_key()) == 0, "this worker's stale copy is dropped"
    meta = await r.hgetall("task:moved")
    assert meta["worker_id"] == "other-worker" and meta["status"] == "Processing", "the live copy is untouched"


async def test_a_job_cancelled_while_it_waits_for_its_rate_turn_never_runs(env):
    r = env
    ran = []
    tasks = {"call": {**LIMITED["call"], "handler": lambda *a: ran.append(a)}}
    raw = await queue_and_pop(r, queueing.new_payload("call", [0.01, 1], task_id="wait-then-cancel"))

    async def lost_turn(_r, task_id):
        raise worker.admission._rate_turn(clock.now() + 0.2, "1/s")

    with patch.object(worker.admission, "confirm_turn", lost_turn):
        await handle(r, raw, tasks)
    assert (await queueing.cancel(r, "wait-then-cancel"))[0]
    await asyncio.sleep(0.3)
    await worker.leader._promote_due_tasks(clock.now())
    assert await r.llen("queue:default") == 0, "a cancelled job isn't moved onto its queue"
    assert await r.hget("task:wait-then-cancel", "status") == "Cancelled" and not ran


def test_one_warning_per_period_even_when_the_loop_and_the_heartbeat_ask_at_once():
    say, said, start = Throttle(), [], threading.Barrier(16)

    def ask():
        start.wait()
        for _ in range(200):
            if say.ready("blocked", 60):
                said.append(1)

    threads = [threading.Thread(target=ask) for _ in range(16)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert len(said) == 1


async def test_a_second_worker_run_in_the_same_process_starts_clean_and_runs_jobs(twin):
    r = twin
    from pytaskq import PyTaskQ
    app = PyTaskQ()

    @app.task(type="io")
    def echo(n=0):
        return n

    async def one_run(task_id):
        await echo.delay(task_id, task_id=task_id)
        runner = asyncio.create_task(worker.consumer_task())
        for _ in range(200):
            if await r.hget(f"task:{task_id}", "status") == "Success":
                break
            await asyncio.sleep(0.05)
        worker.state.shutdown_event.set()
        await asyncio.wait_for(runner, 20)
        worker.state.shutdown_event.clear()
        return await r.hget(f"task:{task_id}", "status")

    with patch.object(worker.conf, "TASKS", dict(app.TASKS)), patch.object(r, "aclose", _noop), \
            patch.object(worker.conf, "SHUTDOWN_GRACE", 2):
        assert await one_run("first") == "Success"
        # What a first run can leave behind that would stop a second one taking jobs:
        worker.run.pause_popping_until = time.monotonic() + 3600     # "take no jobs for an hour"
        worker.run.hard_stop.set()                                    # "the grace period is over"
        assert await one_run("second") == "Success", "the new run doesn't inherit the old run's state"
    assert worker.run.exit_code == 0


async def test_an_idle_worker_never_leaks_a_job_slot(twin):
    """Many empty polls in a row, then more jobs than slots: every job still runs (a leaked slot would stall it)."""
    r = twin
    from pytaskq import PyTaskQ
    app = PyTaskQ()

    @app.task(type="io")
    def echo(n=0):
        return n

    with patch.object(worker.conf, "TASKS", dict(app.TASKS)), patch.object(r, "aclose", _noop), \
            patch.object(worker.conf, "SHUTDOWN_GRACE", 2), patch.object(worker.conf, "IO_WORKERS", 2), \
            patch.object(worker.conf, "CPU_WORKERS", 0), patch.object(worker.lifecycle, "IDLE_WAIT", 0.02):
        runner = asyncio.create_task(worker.consumer_task())
        await asyncio.sleep(1.0)                                  # ~50 empty polls with 2 slots
        ids = [(await echo.delay(i))["task_id"] for i in range(6)]
        for _ in range(200):
            done = [await r.hget(f"task:{i}", "status") for i in ids]
            if done == ["Success"] * 6:
                break
            await asyncio.sleep(0.05)
        worker.state.shutdown_event.set()
        await asyncio.wait_for(runner, 20)
    assert done == ["Success"] * 6


# ── After Redis itself stalls, live workers aren't swept as dead ─────────────

async def _listed_running(r, worker_id, task_id):
    """A job `worker_id` is running: on its processing list, status Processing, its heartbeat expired."""
    raw = json.dumps(queueing.new_payload("call", task_id=task_id))
    await r.lpush(worker.conf.processing_key(worker_id), raw)
    await r.hset(f"task:{task_id}", mapping={"status": "Processing", "worker_id": worker_id})
    await r.zadd("active_workers", {worker_id: clock.now() - 1})
    await r.sadd(worker.conf.WORKERS_KEY, worker_id)
    return raw


async def test_after_redis_stalls_the_sweeper_waits_a_heartbeat_period_before_judging_workers_dead(env):
    """Redis was busy longer than WORKER_HEARTBEAT_TTL: every heartbeat expired at once, the workers are fine."""
    r = env
    await _listed_running(r, "alive-w", "j1")
    real_sleep = asyncio.sleep

    async def leader_rounds(n):
        with patch.object(worker.leader, "is_leader", _yes), patch.object(asyncio, "sleep", lambda s: real_sleep(0)):
            sweeper = asyncio.create_task(worker.leader.zombie_sweeper())
            for _ in range(n):
                await real_sleep(0.01)
            sweeper.cancel()
            await asyncio.gather(sweeper, return_exceptions=True)

    worker.run.beats_ok_since = time.monotonic()              # this worker's own heartbeat only just came back
    await leader_rounds(5)
    assert await r.llen(worker.conf.processing_key("alive-w")) == 1, "not swept while live workers can't beat yet"
    assert await r.hget("task:j1", "recoveries") is None
    worker.run.beats_ok_since = time.monotonic() - worker.conf.HEARTBEAT_TTL - 0.1     # a full period later
    await leader_rounds(5)
    assert await r.llen(worker.conf.processing_key("alive-w")) == 0, "a worker still silent after that is gone"
    assert await r.hget("task:j1", "recoveries") == "1"


async def _yes():
    return True


async def test_a_sweep_never_chases_jobs_a_live_worker_takes_meanwhile(env):
    """The sweep puts back what was listed when it began; a job the worker takes again isn't counted again."""
    r = env
    raw = await _listed_running(r, "busy-w", "j2")
    real_put_back = worker.recovery.put_back
    queue = queueing.queue_key("default", "default")

    async def put_back_then_worker_takes_it_again(r_, worker_id, raw_, *a, **k):
        result = await real_put_back(r_, worker_id, raw_, *a, **k)
        taken = await r.rpoplpush(queue, worker.conf.processing_key(worker_id))   # the live worker takes it again
        await r.hset("task:j2", "status", "Processing")
        assert taken
        return result

    with patch.object(worker.recovery, "put_back", put_back_then_worker_takes_it_again):
        assert await worker.recovery.recover_worker("busy-w", "swept", count=True) == 1
    assert await r.hget("task:j2", "recoveries") == "1", "one sweep counts one recovery"
    assert await r.hget("task:j2", "status") != "DeadLetter"
    assert await r.llen(worker.conf.processing_key("busy-w")) == 1, "the job it took again is left to it"
    assert raw


# ── cancel() said "stopping": the job ends Cancelled, even if its code got to the end first ──

async def test_a_job_cancelled_while_running_ends_cancelled_even_if_its_code_finishes_first(env):
    """The cancel request arrives mid-run; the code returns before the worker's next look for requests."""
    r = env
    answers = []

    def finishes_quickly(n):
        loop = asyncio.run_coroutine_threadsafe(queueing.cancel(r, "c-race"), main_loop)
        answers.append(loop.result(5))
        return n * 2

    main_loop = asyncio.get_running_loop()
    raw = await queue_and_pop(r, queueing.new_payload("work", [21], task_id="c-race"))
    await handle(r, raw, {"work": {"handler": finishes_quickly, "type": "io", "max_retries": 0}})
    assert answers == [(True, queueing.STOPPING)], "it was running: cancel() answered stopping"
    meta = await r.hgetall("task:c-race")
    assert meta["status"] == "Cancelled", "cancel() said stopping: it never ends Success"
    assert "result" not in meta and "discarded" in meta["note"]
    assert not await r.exists("cancel:c-race"), "the request is used up"
    assert await r.llen(worker.conf.processing_key()) == 0
