"""
A burst of 5,000 mixed jobs on three real workers and a real redis-server, with one worker killed
(SIGKILL) mid-burst and its jobs recovered by another. Afterwards nothing may be lost or counted
twice: every job has exactly one final state, the counters match the records, and no job is left in
a processing list, a queue or the delayed set.
"""

import asyncio
import json
import signal
import sys
from collections import Counter

import pytest

from pytaskq.core import queueing
from pytaskq.core.keys import k as rkey
from tests.test_v060 import _until, fleet, needs_redis, redis_url  # noqa: F401  (fixtures)

APP = "tests.burst_tasks:queue"
OK, FLAKY, BAD, CANCELLED = 3000, 1000, 500, 500
IO = 8
WORKER_SLOTS = IO + 1  # fleet workers also have one CPU slot in their overall concurrency limit

pytestmark = [needs_redis, pytest.mark.skipif(sys.platform == "win32", reason="needs SIGKILL and redis-server")]


async def _queue_all(r) -> dict:
    """Queue the burst; returns {task_id: kind}. The jobs to cancel wait an hour, so cancelling them is certain."""
    kinds = {}
    plan = [("b_ok", OK, 0), ("b_flaky", FLAKY, 0), ("b_bad", BAD, 0), ("b_ok", CANCELLED, 3600)]
    for name, n, delay in plan:
        for i in range(n):
            res = await queueing.enqueue(r, queueing.new_payload(name, [i]), delay_seconds=delay)
            kinds[res["task_id"]] = "cancel" if delay else name
    for tid, kind in kinds.items():
        if kind == "cancel":
            assert (await queueing.cancel(r, tid, by="burst"))[0]
    return kinds


async def _statuses(r, ids) -> dict:
    out = {}
    ids = list(ids)
    for chunk in range(0, len(ids), 500):
        async with r.pipeline(transaction=False) as pipe:
            for tid in ids[chunk:chunk + 500]:
                pipe.hmget(queueing.task_key(tid), "status", "recoveries")
            for tid, (status, rec) in zip(ids[chunk:chunk + 500], await pipe.execute()):
                out[tid] = (status, rec)
    return out


async def test_a_burst_with_a_killed_worker_loses_and_double_counts_nothing(fleet):
    r, start = fleet
    fast = {"WORKER_HEARTBEAT_TTL": "3"}
    lead = start(app=APP, name="lead", io=IO, env=fast)

    async def lead_is_leader():
        return await r.get(rkey("pytaskq:leader_lock")) == "lead"
    assert await _until(lead_is_leader, 20)          # the survivor runs the sweeper
    start(app=APP, name="other", io=IO, env=fast)
    victim = start(app=APP, name="victim", io=IO, env=fast)

    # Queue the whole burst while the queue is paused: on a loaded machine queuing one by one is slower than
    # three workers drain it, and there would be no "mid-burst" left to kill the victim in.
    await queueing.pause_queue(r, "default")
    kinds = await _queue_all(r)
    assert len(kinds) == OK + FLAKY + BAD + CANCELLED
    await queueing.resume_queue(r, "default")

    async def busy_victim():
        done = int(await r.get(rkey("stats:completed")) or 0)
        return done >= 1000 and await r.llen(rkey("processing_queue:victim")) > 0
    assert await _until(busy_victim, 60), "the victim never held a job mid-burst"
    victim.stop(signal.SIGKILL)
    # Read once it's dead, so the list can't change. It may hold jobs taken but not yet started:
    # those are put back without counting a recovery (only a running job counts one).
    victim_jobs = {json.loads(x)["task_id"] for x in await r.lrange(rkey("processing_queue:victim"), 0, -1)}
    assert victim_jobs, "the kill left jobs behind"

    async def all_final():
        statuses = await _statuses(r, kinds)
        return all(s in queueing.FINAL_STATES for s, _ in statuses.values())
    assert await _until(all_final, 180, every=1.0), Counter(s for s, _ in (await _statuses(r, kinds)).values())
    await asyncio.sleep(1.0)                         # anything that would wrongly run again would by now

    # One final state per job, the right one for its kind.
    statuses = await _statuses(r, kinds)
    expected = {"b_ok": "Success", "b_flaky": "Success", "b_bad": "DeadLetter", "cancel": "Cancelled"}
    wrong = {tid: (kinds[tid], s) for tid, (s, _) in statuses.items() if s != expected[kinds[tid]]}
    assert wrong == {}, f"{len(wrong)} job(s) ended wrong, e.g. {list(wrong.items())[:5]}"

    # Counters match the records exactly: each job's outcome counted once.
    assert int(await r.get(rkey("stats:completed"))) == OK + FLAKY
    assert int(await r.get(rkey("stats:failed"))) == BAD + FLAKY      # every flaky job failed its first attempt once
    dlq = [json.loads(x) for x in await r.lrange(rkey("dlq"), 0, -1)]
    dead_ids = [d.get("task_id") or d.get("payload", {}).get("task_id") for d in dlq]
    assert len(dead_ids) == len(set(dead_ids)) == BAD
    assert {kinds[t] for t in dead_ids} == {"b_bad"}
    assert await r.zcard(queueing.FINISHED_KEY) == len(kinds), "each finished job is listed once"

    # Nothing held, waiting or left over.
    held = {k: n async for k in r.scan_iter(match=rkey("processing_queue:*")) if (n := await r.llen(k))}
    assert held == {}
    for key in queueing.queue_keys("default"):
        assert await r.llen(key) == 0
    assert await r.zcard(rkey("delayed_tasks")) == 0
    assert [k async for k in r.scan_iter(match=rkey("cancel:*"))] == [], "cancel requests left behind"

    # Only jobs held by the killed worker were recovered, once each, within its slot limit.
    recovered = {tid for tid, (_, rec) in statuses.items() if rec}
    assert recovered <= victim_jobs, "a job the killed worker didn't hold counts a recovery"
    assert len(recovered) <= WORKER_SLOTS and all(statuses[t][1] == "1" for t in recovered)
    runs = Counter(ln[0] for ln in (ln.split() for ln in lead.runlog.read_text().splitlines()))
    assert OK <= runs["ok"] <= OK + WORKER_SLOTS, "an ok job runs once, or twice if it was running when its worker died"
    assert 2 * FLAKY <= runs["flaky"] <= 2 * FLAKY + WORKER_SLOTS
    assert BAD <= runs["bad"] <= BAD + WORKER_SLOTS
