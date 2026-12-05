"""
test_v071.py — rules that must hold for every path, not one case each:
an attempt that no longer holds its job changes nothing; work run off the caller's
event loop keeps the caller's context and leaks nothing; every way of giving up on
running code keeps its max_concurrency place until the code really stops.
"""

import asyncio
import json
from unittest.mock import patch

import pytest

import pytaskq.worker as worker
from pytaskq import context, current_task_id
from pytaskq.core import queueing
from tests.test_v050 import env, run_one  # noqa: F401  (fixtures)


# ═════════════════════════════════════════════════════════════════════════════
# An attempt that no longer holds its job changes nothing
# ═════════════════════════════════════════════════════════════════════════════

async def _take_away(r, how):
    """What the leader's sweeper does to a job whose worker looked dead, while that worker still runs it."""
    raw = (await r.lrange(worker.conf.processing_key(), 0, -1))[0]
    if how == "recovered":
        assert await worker.recovery.put_back(r, worker.conf.WORKER_ID, raw, "recovered", count=False) == worker.PutBack.DONE
    else:                                                   # its worker "died" MAX_RECOVERIES times
        with patch.object(worker.conf, "MAX_RECOVERIES", 1):
            assert await worker.recovery.put_back(r, worker.conf.WORKER_ID, raw, "recovered", count=True) == worker.PutBack.DEAD_LETTERED


def _late_attempt(r, how, outcome):
    async def job():
        await _take_away(r, how)
        if outcome == "cancel":
            worker.run.jobs[current_task_id()].cancel.set()
            return "stopped late"
        if outcome == "succeed":
            return "late result"
        raise RuntimeError("late failure")
    return job


@pytest.mark.parametrize("how", ["recovered", "dead-lettered"])
@pytest.mark.parametrize("outcome", ["succeed", "fail-retry", "fail-dead", "cancel"])
async def test_an_attempt_that_lost_its_job_changes_nothing(env, how, outcome):
    r = env
    retries = 2 if outcome == "fail-retry" else 0
    tasks = {"job": {"handler": _late_attempt(r, how, outcome), "type": "async", "max_retries": retries}}
    await queueing.enqueue(r, queueing.new_payload("job", task_id="j1", max_retries=retries))
    await run_one(r, tasks)

    meta = await r.hgetall("task:j1")
    completed, failed = int(await r.get("stats:completed") or 0), int(await r.get("stats:failed") or 0)
    if how == "recovered":
        assert meta["status"] == "Queued", "the job is back on its queue for another worker"
        assert await r.llen("queue:default") == 1 and await r.llen("dlq") == 0
        assert await r.zcard("delayed_tasks") == 0, "no retry scheduled by the attempt that lost it"
        assert (completed, failed) == (0, 0)
    else:
        assert meta["status"] == "DeadLetter", "dead-lettered by the recovery limit, and it stays that way"
        assert await r.llen("dlq") == 1, "one dead letter"
        assert await r.zcard("delayed_tasks") == 0 and await r.llen("queue:default") == 0
        assert (completed, failed) == (0, 1)
    assert "result" not in meta or meta["result"] != "late result"
    assert await r.llen(worker.conf.processing_key()) == 0


# ═════════════════════════════════════════════════════════════════════════════
# Code left running after a timeout keeps its max_concurrency place until it stops
# ═════════════════════════════════════════════════════════════════════════════

def _stubborn(kind):
    """A task that outlives its timeout: an IO thread can't be stopped; this async one ignores the cancel."""
    if kind == "io":
        def job():
            import time
            time.sleep(0.8)
        return job

    async def job():
        try:
            await asyncio.sleep(10)
        except asyncio.CancelledError:
            await asyncio.sleep(0.8)            # swallows the cancel and keeps going
    return job


@pytest.mark.parametrize("kind", ["io", "async"])
async def test_code_left_running_keeps_its_place_until_it_stops(env, kind):
    r = env
    tasks = {"job": {"handler": _stubborn(kind), "type": kind, "max_retries": 1, "timeout": 0.2,
                     "max_concurrency": 1}}
    await queueing.enqueue(r, queueing.new_payload("job", task_id="s1", max_retries=1, timeout=0.2))
    with patch.object(worker.conf, "CANCEL_GRACE", 0.1):
        await run_one(r, tasks)
        assert await r.hget("task:s1", "status") == "RetryScheduled", "it timed out"
        assert await r.zcard(worker.admission.limit_key("running", "job")) == 1, "its place is kept while its code runs"
        assert await r.exists(worker.recovery.still_running_key("s1")), "its retry waits for it"
        await asyncio.sleep(1.2)
    assert await r.zcard(worker.admission.limit_key("running", "job")) == 0, "given back once the code stopped"
    assert not await r.exists(worker.recovery.still_running_key("s1"))


# ═════════════════════════════════════════════════════════════════════════════
# "Retrying can't help" means the same on every path, including from a CPU process
# ═════════════════════════════════════════════════════════════════════════════

from tests import v071_tasks  # noqa: E402
from tests.test_v050 import cpu_pool  # noqa: E402,F401  (fixture)


async def _nothing():
    return None


@pytest.mark.parametrize("where", ["in this process", "cpu process"])
@pytest.mark.parametrize("func, permanent", [(v071_tasks.reject, True), (v071_tasks.plain_failure, False)])
async def test_unrecoverable_is_recognised_wherever_it_is_raised(cpu_pool, where, func, permanent):
    from pytaskq import context
    if where == "cpu process":
        pool = await cpu_pool(1)
        with pytest.raises(Exception) as caught:
            await pool.execute(func, (), {}, 10, _nothing)
    else:
        with pytest.raises(Exception) as caught:
            func()
    assert context.is_permanent(caught.value) is permanent


# ═════════════════════════════════════════════════════════════════════════════
# A workflow that can't be started leaves nothing behind
# ═════════════════════════════════════════════════════════════════════════════

from pytaskq import workflows  # noqa: E402

TEN_STAGES = [[{"task": "t", "args": [], "kwargs": {}, "immutable": True}] for _ in range(11)]


@pytest.mark.parametrize("wf_id, plan", [
    ("x" * (queueing.TASK_ID_MAX - 3), TEN_STAGES[:1]),          # its first step's id is already too long
    ("x" * (queueing.TASK_ID_MAX - 4), TEN_STAGES),              # only stage 10's step ids are too long
    ("bad\nid", TEN_STAGES[:1]),
])
async def test_a_workflow_that_cant_start_leaves_nothing_behind(env, wf_id, plan):
    r = env
    with pytest.raises(ValueError):
        await workflows.start(r, json.loads(json.dumps(plan)), workflow_id=wf_id, idempotency_key="k1")
    assert not await r.exists(workflows.wf_key(wf_id))
    assert await r.zcard(workflows.INDEX_KEY) == 0 and await r.zcard(workflows.RUNNING_KEY) == 0
    assert await r.llen("queue:default") == 0 and await r.llen("tasks:recent") == 0
    assert not [k async for k in r.scan_iter(match="idem:wf:*")], "a retry with the same key can still start it"


# ═════════════════════════════════════════════════════════════════════════════
# SDK calls from other event loops or sync code: one client per process, the caller's context
# ═════════════════════════════════════════════════════════════════════════════

import contextvars  # noqa: E402
import gc  # noqa: E402
import weakref  # noqa: E402

from pytaskq import PyTaskQ, app as app_module  # noqa: E402
from pytaskq.core import redis_client  # noqa: E402

CALLER = contextvars.ContextVar("caller", default="none")


@pytest.fixture
async def default_client():
    """The SDK's real client logic (not a patched client), on a fake server; counts the clients it creates."""
    import fakeredis
    server = fakeredis.FakeServer()
    made = []

    def make():
        c = fakeredis.aioredis.FakeRedis(server=server, decode_responses=True)
        made.append(weakref.ref(c))
        return c
    home = make()
    with patch.object(redis_client, "r", home), patch.object(redis_client, "_default", home), \
            patch.object(redis_client, "_home", None), patch.object(redis_client, "make_client", make), \
            patch.object(app_module, "_bridge", app_module._SyncBridge()):
        redis_client.claim()                    # this test's loop owns the shared client
        yield made


async def test_many_event_loops_share_one_extra_client(default_client):
    app = PyTaskQ()

    @app.task(type="io")
    def job(n=0):
        return n

    def from_fresh_loops():
        for i in range(30):
            asyncio.run(job.delay(i))           # a new event loop every time
    await asyncio.get_running_loop().run_in_executor(None, from_fresh_loops)
    gc.collect()
    alive = [ref for ref in default_client[1:] if ref() is not None]
    assert len(alive) <= 1, f"{len(alive)} clients kept for 30 short-lived loops (should be the bridge's one)"


async def test_work_run_for_a_caller_sees_its_context(default_client):
    app = PyTaskQ()

    @app.task(type="io")
    def job(n=0):
        return n

    seen = []
    real = queueing.enqueue

    async def spy(r, payload, **kw):
        seen.append(CALLER.get())
        return await real(r, payload, **kw)

    def sync_caller():
        CALLER.set("sync caller")
        job.delay_sync(1)

    def other_loop_caller():
        CALLER.set("other loop")
        asyncio.run(job.delay(2))

    with patch.object(queueing, "enqueue", spy):
        loop = asyncio.get_running_loop()
        await loop.run_in_executor(None, sync_caller)
        await loop.run_in_executor(None, other_loop_caller)
    assert seen == ["sync caller", "other loop"]


# ═════════════════════════════════════════════════════════════════════════════
# A worker claims its name in the heartbeat itself (which works when Redis is full)
# ═════════════════════════════════════════════════════════════════════════════

from tests.test_break_fixes import twin  # noqa: E402,F401  (fixture)


async def test_the_first_heartbeat_claims_the_name_even_if_startup_couldnt_write(twin):
    r = twin
    # A restart while Redis was full: startup couldn't overwrite the previous run's record.
    await r.hset(f"worker:{worker.conf.WORKER_ID}", mapping={"boot_id": "previous-run", "pid": "1"})
    await worker.lifecycle._claim_name(r)                          # the previous run is gone (no live heartbeat)
    heart = worker.heartbeat.Heartbeat()
    loop = asyncio.get_running_loop()
    with patch.object(worker.run, "event_loop", None):
        await loop.run_in_executor(None, heart.beat)
        assert not worker.run.name_lost, "this process is the name's owner now"
        assert await r.hget(f"worker:{worker.conf.WORKER_ID}", "boot_id") == worker.conf.BOOT_ID
        await loop.run_in_executor(None, heart.beat)
        assert not worker.run.name_lost
        # Someone else really takes the name later: the next heartbeat notices.
        await r.hset(f"worker:{worker.conf.WORKER_ID}", "boot_id", "another-process")
        await loop.run_in_executor(None, heart.beat)
        assert worker.run.name_lost


# ═════════════════════════════════════════════════════════════════════════════
# A blocked event loop is told apart from a frozen process
# ═════════════════════════════════════════════════════════════════════════════

def _watch(heart, waited, loop_ticked):
    if loop_ticked:
        worker.run.loop_tick = heart._seen_tick + 1.0 if heart._seen_tick is not None else 1.0
    heart.observe(waited)


def test_a_paused_process_isnt_a_blocked_loop():
    heart = worker.heartbeat.Heartbeat()
    gave_up = []
    with patch.object(worker.conf, "LOOP_BLOCK_GIVE_UP", 60), patch.object(worker.heartbeat, "_give_up_blocked",
                                                                      lambda s: gave_up.append(s)):
        _watch(heart, 1.0, loop_ticked=True)
        heart.observe(90.0)                                 # the whole process was paused 90 s (VM pause, SIGSTOP)
        assert heart.loop_blocked < 2 and not gave_up, "a pause isn't the event loop being blocked"
        for _ in range(65):                                 # now the loop really is blocked while the thread runs
            heart.observe(1.0)
        assert heart.loop_blocked >= 60 and gave_up, "a really blocked loop still stops the worker"


def test_a_slow_heartbeat_isnt_a_freeze():
    heart = worker.heartbeat.Heartbeat()
    with patch.object(heart, "frozen") as frozen:
        heart.observe(1.0, worked=6.0)                      # the beat itself took 6 s (Redis slow): not a freeze
        assert not frozen.called
        heart.observe(30.0)                                 # the thread itself didn't run for 30 s
        assert frozen.called


async def test_waiting_inside_a_job_warns_once_per_job(env, caplog):
    from pytaskq import context
    r = env
    app = PyTaskQ()

    @app.task(type="io")
    def job(n=0):
        return n

    done = (await job.delay(1))["task_id"]
    await r.hset(f"task:{done}", "status", "Success")
    with patch.object(app_module, "_redis", lambda: r):
        for task_id in ("outer-1", "outer-2"):
            token = context._current.set(context.Job(task_id, lambda *a: None))
            try:
                for _ in range(3):
                    await app.wait(done, timeout=1)
            finally:
                context._current.reset(token)
    warnings = [m for m in caplog.messages if "from inside a job" in m]
    assert len(warnings) == 2, warnings


# ═════════════════════════════════════════════════════════════════════════════
# Every piece of a run's state is reset (new state can't be forgotten)
# ═════════════════════════════════════════════════════════════════════════════

def test_a_new_run_starts_with_every_piece_of_state_back_at_its_default():
    """Run state is fields of one object, so a reset can't forget one (it used to be ~25 module globals)."""
    import dataclasses
    from pytaskq.core.throttle import Throttle
    run = worker.run
    for f in dataclasses.fields(run):                       # leave something in each
        value = getattr(run, f.name)
        if isinstance(value, (dict, set)):
            value.update({"leftover": 1}) if isinstance(value, dict) else value.add("leftover")
        elif isinstance(value, asyncio.Event):
            value.set()
        elif isinstance(value, Throttle):
            value.mark("leftover")
        elif isinstance(value, context.Latest):
            value.put("leftover", 1.0, None)
        else:
            setattr(run, f.name, "leftover")
    same = run
    run.reset()
    assert worker.run is same, "the same object: code holding a reference sees the new run"
    fresh = worker.state.WorkerRun()
    for f in dataclasses.fields(run):
        now, default = getattr(run, f.name), getattr(fresh, f.name)
        if isinstance(now, asyncio.Event):
            assert not now.is_set(), f.name
        elif isinstance(now, Throttle):
            assert now.ready("leftover", 3600), f.name
        elif isinstance(now, context.Latest):
            assert not now.take(), f.name
        elif f.name in ("loop_tick", "redis_ok_at"):
            assert isinstance(now, float), f.name
        else:
            assert now == default, f.name


# ═════════════════════════════════════════════════════════════════════════════
# Production describes the API to nobody
# ═════════════════════════════════════════════════════════════════════════════

_DOC_PATHS = ("/openapi.json", "/docs", "/redoc")
_PROBE = (
    "import json; from fastapi.testclient import TestClient; from pytaskq.main import app; "
    "c = TestClient(app); print(json.dumps({p: c.get(p).status_code for p in %r}))" % (_DOC_PATHS,)
)


def _doc_status(environment: str) -> dict:
    import os
    import subprocess
    import sys
    from pathlib import Path
    env = {**os.environ, "ENVIRONMENT": environment, "PYTASKQ_AUTH": "off"}
    out = subprocess.run([sys.executable, "-c", _PROBE], env=env, capture_output=True, text=True, timeout=60,
                         cwd=Path(__file__).resolve().parents[1], check=True)
    return json.loads(out.stdout.strip().splitlines()[-1])


def test_production_serves_no_api_schema_or_docs():
    assert _doc_status("production") == {p: 404 for p in _DOC_PATHS}


def test_development_still_serves_the_api_schema_and_docs():
    assert _doc_status("development") == {p: 200 for p in _DOC_PATHS}
