"""
Direct tests of the Lua scripts that are otherwise only run through the worker.

Each script gets every return code from its contract comment, a re-sent call (as after a lost reply),
and a check of the end state in Redis, not just the reply.
"""

import pytest
from redis.exceptions import ResponseError

from pytaskq import worker, workflows
from pytaskq.core import queueing


async def ev(r, script, keys, args):
    return await r.eval(script, len(keys), *keys, *args)


# ── CANCELLED_RUN_SCRIPT ──────────────────────────────────────────────────────

PROC, FENCE, TASK, DONE, CANCEL = "proc:w1", "fence:t1", "task:t1", "finished", "cancel:t1"
PAYLOAD = '{"task_id": "t1"}'


def _cancelled_run_args(token="5", strict="0", attempt="a1"):
    return [PAYLOAD, token, strict, "t1", "100.0", "3600", "0", "task:", "Stopped by request.", "42", attempt]


async def _running_job(r, token="5"):
    await r.rpush(PROC, PAYLOAD)
    await r.set(FENCE, token)
    await r.hset(TASK, mapping={"task_id": "t1", "status": "Processing"})
    await r.set(CANCEL, "alice")


async def test_cancelled_run_records_the_cancel_and_clears_the_request(r):
    await _running_job(r)
    assert await ev(r, worker.CANCELLED_RUN_SCRIPT, [PROC, FENCE, TASK, DONE, CANCEL], _cancelled_run_args()) == 1
    rec = await r.hgetall(TASK)
    assert rec["status"] == "Cancelled" and rec["cancelled_by"] == "alice" and rec["outcome_of"] == "a1"
    assert rec["duration_ms"] == "42" and rec["finished_at"] == "100.0"
    assert await r.llen(PROC) == 0
    assert not await r.exists(CANCEL)
    assert await r.zscore(DONE, "t1") == 100.0
    assert 0 < await r.ttl(TASK) <= 3600


async def test_cancelled_run_resent_after_a_lost_reply_is_recognised(r):
    await _running_job(r)
    keys = [PROC, FENCE, TASK, DONE, CANCEL]
    assert await ev(r, worker.CANCELLED_RUN_SCRIPT, keys, _cancelled_run_args()) == 1
    before = await r.hgetall(TASK)
    assert await ev(r, worker.CANCELLED_RUN_SCRIPT, keys, _cancelled_run_args()) == -1
    assert await r.hgetall(TASK) == before


async def test_cancelled_run_resent_by_an_old_caller_uses_the_strict_flag(r):
    await _running_job(r)
    keys = [PROC, FENCE, TASK, DONE, CANCEL]
    assert await ev(r, worker.CANCELLED_RUN_SCRIPT, keys, _cancelled_run_args(attempt="")) == 1
    assert await ev(r, worker.CANCELLED_RUN_SCRIPT, keys, _cancelled_run_args(strict="1", attempt="")) == -1


async def test_cancelled_run_with_a_stale_fence_leaves_the_record_alone(r):
    await _running_job(r, token="6")            # the job was handed to another attempt
    assert await ev(r, worker.CANCELLED_RUN_SCRIPT, [PROC, FENCE, TASK, DONE, CANCEL], _cancelled_run_args()) == 0
    assert await r.hget(TASK, "status") == "Processing"
    assert await r.exists(CANCEL)
    assert await r.zcard(DONE) == 0


async def test_cancelled_run_for_a_job_taken_away_leaves_the_record_alone(r):
    await r.set(FENCE, "6")
    await r.hset(TASK, mapping={"status": "Queued", "outcome_of": "other"})
    assert await ev(r, worker.CANCELLED_RUN_SCRIPT, [PROC, FENCE, TASK, DONE, CANCEL], _cancelled_run_args()) == 0
    assert await r.hget(TASK, "status") == "Queued"


async def test_cancelled_run_refuses_a_key_of_the_wrong_type_before_writing(r):
    await _running_job(r)
    await r.delete(TASK)
    await r.set(TASK, "not a hash")
    with pytest.raises(ResponseError, match="PYTASKQ_WRONGTYPE"):
        await ev(r, worker.CANCELLED_RUN_SCRIPT, [PROC, FENCE, TASK, DONE, CANCEL], _cancelled_run_args())
    assert await r.lrange(PROC, 0, -1) == [PAYLOAD]     # the job wasn't taken off its list


# ── PROGRESS_SCRIPT ───────────────────────────────────────────────────────────

async def test_progress_is_saved_while_the_job_runs_on_this_worker(r):
    await r.hset(TASK, mapping={"status": "Processing", "worker_id": "w1"})
    assert await ev(r, worker.PROGRESS_SCRIPT, [TASK], ["w1", "40", "halfway", "10.0"]) == 1
    rec = await r.hgetall(TASK)
    assert (rec["progress"], rec["progress_message"], rec["progress_at"]) == ("40", "halfway", "10.0")


async def test_progress_empty_values_leave_the_old_ones(r):
    await r.hset(TASK, mapping={"status": "Processing", "worker_id": "w1", "progress": "40",
                                "progress_message": "halfway"})
    assert await ev(r, worker.PROGRESS_SCRIPT, [TASK], ["w1", "", "", "11.0"]) == 1
    rec = await r.hgetall(TASK)
    assert (rec["progress"], rec["progress_message"], rec["progress_at"]) == ("40", "halfway", "11.0")


@pytest.mark.parametrize("fields", [
    {"status": "Processing", "worker_id": "w2"},        # handed to another worker
    {"status": "Success", "worker_id": "w1"},           # already finished
])
async def test_progress_from_an_attempt_that_no_longer_runs_the_job_is_ignored(r, fields):
    await r.hset(TASK, mapping=fields)
    assert await ev(r, worker.PROGRESS_SCRIPT, [TASK], ["w1", "90", "late", "12.0"]) == 0
    assert not await r.hexists(TASK, "progress")


async def test_progress_for_a_missing_record_creates_nothing(r):
    assert await ev(r, worker.PROGRESS_SCRIPT, [TASK], ["w1", "10", "", "1.0"]) == 0
    assert not await r.exists(TASK)


# ── LEASE_SCRIPT ──────────────────────────────────────────────────────────────

LEASES, WAITING = "leases:send", "waiting:send"


def _lease_args(lease, now=100.0, limit=2, entry="", task_id="t9"):
    return [lease, repr(now), repr(now + 30), str(limit), "60000", entry, f"{task_id}@promoted"]


async def test_a_lease_is_granted_below_the_limit(r):
    assert await ev(r, worker.LEASE_SCRIPT, [LEASES, WAITING], _lease_args("l1")) == 1
    assert await r.zscore(LEASES, "l1") == 130.0
    assert 0 < await r.pttl(LEASES) <= 60000


async def test_a_lease_is_refused_at_the_limit(r):
    await r.zadd(LEASES, {"l1": 130, "l2": 130})
    assert await ev(r, worker.LEASE_SCRIPT, [LEASES, WAITING], _lease_args("l3")) == 0
    assert await r.zcard(LEASES) == 2


async def test_expired_leases_free_their_places(r):
    await r.zadd(LEASES, {"dead1": 50, "dead2": 99})       # their workers died
    assert await ev(r, worker.LEASE_SCRIPT, [LEASES, WAITING], _lease_args("l3")) == 1
    assert await r.zrange(LEASES, 0, -1) == ["l3"]


async def test_a_held_lease_is_renewed_even_at_the_limit(r):
    await r.zadd(LEASES, {"l1": 120, "l2": 120})
    assert await ev(r, worker.LEASE_SCRIPT, [LEASES, WAITING], _lease_args("l1")) == 1
    assert await r.zscore(LEASES, "l1") == 130.0


async def test_a_promoted_job_takes_over_the_place_kept_for_it(r):
    await r.zadd(LEASES, {"l1": 130, "t9@promoted": 130})
    await r.zadd(WAITING, {"entry-t9": 1})
    assert await ev(r, worker.LEASE_SCRIPT, [LEASES, WAITING], _lease_args("l3", entry="entry-t9")) == 1
    assert sorted(await r.zrange(LEASES, 0, -1)) == ["l1", "l3"]
    assert await r.zcard(WAITING) == 0


async def test_a_promoted_job_goes_even_when_the_others_already_fill_the_limit(r):
    await r.zadd(LEASES, {"l1": 130, "l2": 130, "t9@promoted": 130})     # another job slipped in meanwhile
    assert await ev(r, worker.LEASE_SCRIPT, [LEASES, WAITING], _lease_args("l3")) == 1
    assert "t9@promoted" not in await r.zrange(LEASES, 0, -1)


async def test_a_refused_lease_keeps_the_job_in_the_waiting_list(r):
    await r.zadd(LEASES, {"l1": 130, "l2": 130})
    await r.zadd(WAITING, {"entry-t9": 1})
    assert await ev(r, worker.LEASE_SCRIPT, [LEASES, WAITING], _lease_args("l3", entry="entry-t9")) == 0
    assert await r.zcard(WAITING) == 1


# ── WAIT_FOR_LEASE_SCRIPT ─────────────────────────────────────────────────────

DELAYED = "delayed"


async def test_a_waiting_job_moves_to_the_delayed_set_and_the_waiting_list(r):
    await r.rpush(PROC, PAYLOAD)
    await r.hset(TASK, mapping={"status": "Processing"})
    await r.expire(TASK, 100)
    args = [PAYLOAD, '{"task_id": "t1", "n": 2}', "500", "max_concurrency", "entry-t1", "100"]
    assert await ev(r, worker.WAIT_FOR_LEASE_SCRIPT, [PROC, DELAYED, TASK, WAITING], args) == 1
    assert await r.llen(PROC) == 0
    assert await r.zscore(DELAYED, '{"task_id": "t1", "n": 2}') == 500
    assert await r.zscore(WAITING, "entry-t1") == 100
    rec = await r.hgetall(TASK)
    assert rec["status"] == "Queued" and rec["waiting_for"] == "max_concurrency"
    assert await r.ttl(TASK) == -1


async def test_wait_for_lease_on_a_job_no_longer_held_writes_nothing(r):
    args = [PAYLOAD, PAYLOAD, "500", "max_concurrency", "entry-t1", "100"]
    assert await ev(r, worker.WAIT_FOR_LEASE_SCRIPT, [PROC, DELAYED, TASK, WAITING], args) == 0
    assert not await r.exists(DELAYED) and not await r.exists(WAITING) and not await r.exists(TASK)


# ── RELEASE_SCRIPT ────────────────────────────────────────────────────────────

def _entry(task_id, payload, qlist="queue:default", wake="wake:default"):
    return f"{qlist}\n{wake}\n{task_id}\n{payload}"


async def test_release_with_nobody_waiting_only_frees_the_lease(r):
    await r.zadd(LEASES, {"l1": 130})
    assert await ev(r, worker.RELEASE_SCRIPT, [LEASES, WAITING, DELAYED], ["l1", "100", "5"]) == 0
    assert await r.zcard(LEASES) == 0


async def test_release_promotes_the_longest_waiting_job_and_keeps_its_place(r):
    await r.zadd(LEASES, {"l1": 130})
    await r.zadd(DELAYED, {"p-old": 900, "p-new": 900})
    await r.zadd(WAITING, {_entry("old", "p-old"): 1, _entry("new", "p-new"): 2})
    assert await ev(r, worker.RELEASE_SCRIPT, [LEASES, WAITING, DELAYED], ["l1", "100", "5"]) == 1
    assert await r.lrange("queue:default", 0, -1) == ["p-old"]
    assert await r.zrange(DELAYED, 0, -1) == ["p-new"]
    assert await r.zrange(LEASES, 0, -1, withscores=True) == [("old@promoted", 105.0)]
    assert await r.llen("wake:default") == 1
    assert await r.zcard(WAITING) == 1


async def test_release_skips_waiters_whose_job_already_left_the_delayed_set(r):
    await r.zadd(DELAYED, {"p-live": 900})
    await r.zadd(WAITING, {"no newlines": 0, _entry("gone", "p-gone"): 1, _entry("live", "p-live"): 2})
    assert await ev(r, worker.RELEASE_SCRIPT, [LEASES, WAITING, DELAYED], ["l1", "100", "5"]) == 1
    assert await r.lrange("queue:default", 0, -1) == ["p-live"]      # pushed once, not for the stale ones
    assert await r.zcard(WAITING) == 0


async def test_release_looks_at_most_twenty_waiters_per_call(r):
    await r.zadd(DELAYED, {"p-live": 900})
    await r.zadd(WAITING, {**{_entry(f"gone{i}", f"p{i}"): i for i in range(25)}, _entry("live", "p-live"): 99})
    assert await ev(r, worker.RELEASE_SCRIPT, [LEASES, WAITING, DELAYED], ["l1", "100", "5"]) == 0
    assert await r.zcard(WAITING) == 6
    assert await ev(r, worker.RELEASE_SCRIPT, [LEASES, WAITING, DELAYED], ["l2", "100", "5"]) == 1
    assert await r.lrange("queue:default", 0, -1) == ["p-live"]


# ── PROMOTE_SCRIPT ────────────────────────────────────────────────────────────

QLISTS = ["q:high", "q:default", "q:low"]


async def _promote(r, jobs, cap=0):
    """jobs: [(payload, target list, task hash)], all on the one queue "default"."""
    keys = [DELAYED, "queues", *QLISTS, "wake:default"]
    argv = [str(cap), "1", "default"]
    for payload, target, task in jobs:
        keys += [target, task]
        argv += [payload, "1"]
    return await ev(r, worker.PROMOTE_SCRIPT, keys, argv)


async def test_promote_moves_due_jobs_and_marks_them_queued(r):
    await r.zadd(DELAYED, {"j1": 1, "j2": 1, "j3": 1})
    await r.hset("task:j1", "status", "Scheduled")
    await r.hset("task:j2", "status", "RetryScheduled")
    await r.hset("task:j3", "status", "Queued")         # a max_concurrency waiter keeps its status
    reply = await _promote(r, [("j1", "q:high", "task:j1"), ("j2", "q:default", "task:j2"),
                               ("j3", "q:low", "task:j3")])
    assert reply == [3, 0, []]
    assert (await r.lrange("q:high", 0, -1), await r.lrange("q:default", 0, -1), await r.lrange("q:low", 0, -1)) \
        == (["j1"], ["j2"], ["j3"])
    assert [await r.hget(f"task:j{i}", "status") for i in (1, 2, 3)] == ["Queued"] * 3
    assert await r.zcard(DELAYED) == 0
    assert await r.smembers("queues") == {"default"}
    assert await r.llen("wake:default") == 1


async def test_promote_resent_does_not_queue_a_job_twice(r):
    await r.zadd(DELAYED, {"j1": 1})
    jobs = [("j1", "q:default", "task:j1")]
    assert await _promote(r, jobs) == [1, 0, []]
    assert await _promote(r, jobs) == [0, 0, []]
    assert await r.lrange("q:default", 0, -1) == ["j1"]


async def test_promote_stops_at_the_queue_capacity(r):
    await r.rpush("q:low", "already-there")
    await r.zadd(DELAYED, {"j1": 1, "j2": 1})
    reply = await _promote(r, [("j1", "q:default", "task:j1"), ("j2", "q:default", "task:j2")], cap=2)
    assert reply == [1, 1, [1]]
    assert await r.lrange("q:default", 0, -1) == ["j1"]
    assert await r.zrange(DELAYED, 0, -1) == ["j2"]         # waits for room, isn't dropped


async def test_promote_with_nothing_moved_publishes_and_wakes_nothing(r):
    assert await _promote(r, [("missing", "q:default", "task:missing")]) == [0, 0, []]
    assert not await r.exists("wake:default") and not await r.exists("queues")


# ── LEADER_SCRIPT / LEADER_RELEASE_SCRIPT ─────────────────────────────────────

LOCK = "leader_lock"


async def test_leader_lock_is_taken_when_free_and_renewed_by_its_holder(r):
    assert await ev(r, worker.LEADER_SCRIPT, [LOCK], ["w1", "10"]) == 1
    await r.expire(LOCK, 2)
    assert await ev(r, worker.LEADER_SCRIPT, [LOCK], ["w1", "10"]) == 1
    assert await r.ttl(LOCK) > 2


async def test_leader_lock_is_refused_while_another_worker_holds_it(r):
    await r.set(LOCK, "w1", ex=10)
    assert await ev(r, worker.LEADER_SCRIPT, [LOCK], ["w2", "10"]) == 0
    assert await r.get(LOCK) == "w1"


async def test_leader_release_drops_only_its_own_lock(r):
    await r.set(LOCK, "w1", ex=10)
    assert await ev(r, worker.LEADER_RELEASE_SCRIPT, [LOCK], ["w2"]) == 0
    assert await r.get(LOCK) == "w1"
    assert await ev(r, worker.LEADER_RELEASE_SCRIPT, [LOCK], ["w1"]) == 1
    assert not await r.exists(LOCK)
    assert await ev(r, worker.LEADER_RELEASE_SCRIPT, [LOCK], ["w1"]) == 0    # re-sent


# ── CANCEL_SCRIPT ─────────────────────────────────────────────────────────────

def _cancel_keys(turns=None):
    return [*QLISTS, DELAYED, TASK, DONE] + ([turns] if turns else [])


def _cancel_args():
    return [PAYLOAD, "100.0", "3600", "t1", "0", "task:"]


@pytest.mark.parametrize("where", ["q:high", "q:default", "q:low", DELAYED])
async def test_cancel_takes_a_waiting_job_from_any_list_or_the_delayed_set(r, where):
    if where == DELAYED:
        await r.zadd(DELAYED, {PAYLOAD: 1})
    else:
        await r.rpush(where, PAYLOAD)
    await r.hset(TASK, "status", "Queued")
    assert await ev(r, queueing.CANCEL_SCRIPT, _cancel_keys(), _cancel_args()) == 1
    assert all([await r.llen(k) == 0 for k in QLISTS]) and await r.zcard(DELAYED) == 0
    assert await r.hget(TASK, "status") == "Cancelled"
    assert await r.zscore(DONE, "t1") == 100.0


async def test_cancel_resent_or_for_a_job_already_taken_changes_nothing(r):
    await r.hset(TASK, "status", "Processing")
    assert await ev(r, queueing.CANCEL_SCRIPT, _cancel_keys(), _cancel_args()) == 0
    assert await r.hget(TASK, "status") == "Processing"
    assert await r.zcard(DONE) == 0


async def test_cancel_gives_back_the_jobs_rate_limit_turn(r):
    await r.rpush("q:default", PAYLOAD)
    await r.zadd("turns", {"t1": 200, "t2": 201})
    assert await ev(r, queueing.CANCEL_SCRIPT, _cancel_keys("turns"), _cancel_args()) == 1
    assert await r.zrange("turns", 0, -1) == ["t2"]


async def test_cancel_removes_only_one_copy_of_a_duplicated_payload(r):
    await r.rpush("q:default", PAYLOAD, PAYLOAD)
    assert await ev(r, queueing.CANCEL_SCRIPT, _cancel_keys(), _cancel_args()) == 1
    assert await r.llen("q:default") == 1


# ── CANCEL_REQUEST_SCRIPT ─────────────────────────────────────────────────────

async def test_cancel_request_on_a_running_job_asks_its_worker_to_stop(r):
    await r.hset(TASK, "status", "Processing")
    assert await ev(r, queueing.CANCEL_REQUEST_SCRIPT, [TASK, CANCEL], ["alice", "100.0", "60"]) == "Stopping"
    assert await r.get(CANCEL) == "alice" and 0 < await r.ttl(CANCEL) <= 60
    rec = await r.hgetall(TASK)
    assert rec["cancel_requested_by"] == "alice" and rec["cancel_requested_at"] == "100.0"


@pytest.mark.parametrize("status", ["Success", "Failed", "DeadLetter", "Cancelled"])
async def test_cancel_request_on_a_finished_job_returns_its_status_and_writes_nothing(r, status):
    await r.hset(TASK, "status", status)
    assert await ev(r, queueing.CANCEL_REQUEST_SCRIPT, [TASK, CANCEL], ["alice", "1", "60"]) == status
    assert not await r.exists(CANCEL)
    assert not await r.hexists(TASK, "cancel_requested_by")


async def test_cancel_request_for_an_unknown_job_is_not_found(r):
    assert await ev(r, queueing.CANCEL_REQUEST_SCRIPT, [TASK, CANCEL], ["alice", "1", "60"]) == "NotFound"
    assert not await r.exists(CANCEL) and not await r.exists(TASK)


# ── PRUNE_QUEUE_SCRIPT ────────────────────────────────────────────────────────

async def test_prune_forgets_an_empty_queue(r):
    await r.sadd("queues", "emails", "default")
    assert await ev(r, queueing.PRUNE_QUEUE_SCRIPT, ["queues", *QLISTS], ["emails"]) == 1
    assert await r.smembers("queues") == {"default"}


@pytest.mark.parametrize("busy", QLISTS)
async def test_prune_keeps_a_queue_with_any_job_waiting(r, busy):
    await r.sadd("queues", "emails")
    await r.rpush(busy, "job")
    assert await ev(r, queueing.PRUNE_QUEUE_SCRIPT, ["queues", *QLISTS], ["emails"]) == 0
    assert await r.smembers("queues") == {"emails"}


# ── STEP_DONE_SCRIPT ──────────────────────────────────────────────────────────

WF, RUNNING = "wf:w1", "wf_running"


def _res(stage):
    return f"wf:w1:results:{stage}"


async def _workflow(r, sizes=(2, 1), on_failure="stop"):
    await r.hset(WF, mapping={"status": "Running", "stage": 0, "stages": len(sizes), "left": sizes[0],
                              "on_failure": on_failure, "done_steps": 0, "failed_steps": 0,
                              **{f"size:{i}": n for i, n in enumerate(sizes)}})
    await r.zadd(RUNNING, {"w1": 1})


async def step(r, stage, idx, ok="1", result='"r"', error="", now="50.0"):
    reply = await ev(r, workflows.STEP_DONE_SCRIPT, [WF, _res(stage), RUNNING],
                     [str(stage), str(idx), result, ok, now, error, f"w1:{stage}:{idx}", "w1"])
    return [int(x) for x in reply]


async def test_a_group_starts_the_next_stage_exactly_once(r):
    await _workflow(r)
    assert await step(r, 0, 0) == [1, 0, 0]
    assert await step(r, 0, 1) == [4, 1, 0]
    wf = await r.hgetall(WF)
    assert (wf["stage"], wf["left"], wf["done_steps"]) == ("1", "1", "2")
    assert await r.hgetall(_res(0)) == {"0": '"r"', "1": '"r"'}


async def test_a_resent_step_is_counted_once(r):
    await _workflow(r)
    assert await step(r, 0, 0) == [1, 0, 0]
    assert await step(r, 0, 0) == [0, 0, 0]
    assert await r.hget(WF, "left") == "1"
    assert await r.hget(WF, "done_steps") == "1"


async def test_the_last_step_finishes_the_workflow(r):
    await _workflow(r, sizes=(1,))
    assert await step(r, 0, 0) == [3, 0, 0]
    assert await r.hget(WF, "status") == "Succeeded"
    assert await r.zcard(RUNNING) == 0


async def test_a_failed_step_stops_the_workflow_in_stop_mode(r):
    await _workflow(r)
    assert await step(r, 0, 0, ok="0", error="boom") == [2, 0, 0]
    wf = await r.hgetall(WF)
    assert wf["status"] == "Failed" and "boom" in wf["reason"] and wf["failed_steps"] == "1"
    assert await r.zcard(RUNNING) == 0
    assert await step(r, 0, 0, ok="0", error="boom") == [0, 0, 0]     # re-sent
    assert await r.hget(WF, "failed_steps") == "1"


async def test_a_sibling_finishing_after_a_failure_does_not_advance(r):
    await _workflow(r)
    await step(r, 0, 0, ok="0", error="boom")
    assert await step(r, 0, 1) == [1, 0, 0]
    assert await r.hget(WF, "status") == "Failed" and await r.hget(WF, "stage") == "0"


async def test_a_retried_failed_step_revives_the_workflow_and_advances(r):
    await _workflow(r)
    await step(r, 0, 0, ok="0", error="boom")
    await step(r, 0, 1)
    assert await step(r, 0, 0) == [4, 1, 1]
    wf = await r.hgetall(WF)
    assert wf["status"] == "Running" and wf["failed_steps"] == "0" and "reason" not in wf
    assert await r.zcard(RUNNING) == 1


async def test_two_failed_siblings_revive_only_when_both_succeed(r):
    await _workflow(r)
    await step(r, 0, 0, ok="0", error="a")
    assert await step(r, 0, 1, ok="0", error="b") == [2, 0, 0]
    assert await r.hget(WF, "failed_steps") == "2"
    assert await step(r, 0, 0) == [1, 0, 0]
    assert await r.hget(WF, "status") == "Failed"
    assert await step(r, 0, 1) == [4, 1, 1]


async def test_continue_mode_counts_a_failed_step_as_done(r):
    await _workflow(r, sizes=(2,), on_failure="continue")
    assert await step(r, 0, 0, ok="0", error="boom") == [1, 0, 0]
    assert await r.hget(_res(0), "0") == "null"
    assert await step(r, 0, 0) == [0, 0, 0]          # its retry can't count it twice
    assert await step(r, 0, 1) == [3, 0, 0]
    assert await r.hget(WF, "status") == "PartlySucceeded"


async def test_a_cancelled_step_cancels_the_workflow(r):
    await _workflow(r, on_failure="continue")
    assert await step(r, 0, 0, ok="c") == [2, 0, 0]
    assert await r.hget(WF, "status") == "Cancelled"
    assert await step(r, 0, 1) == [0, 0, 0]           # nothing more is counted
    assert await r.hget(WF, "done_steps") == "0"


async def test_a_step_of_a_missing_workflow_does_nothing(r):
    assert await step(r, 0, 0) == [0, 0, 0]
    assert not await r.exists(WF) and not await r.exists(_res(0))


# ── CANCEL_WORKFLOW_SCRIPT ────────────────────────────────────────────────────

@pytest.mark.parametrize("status", ["Running", "Failed"])
async def test_cancel_workflow_stops_a_running_or_failed_workflow(r, status):
    await _workflow(r)
    await r.hset(WF, "status", status)
    assert await ev(r, workflows.CANCEL_WORKFLOW_SCRIPT, [WF, RUNNING], ["9.0", "by alice", "w1"]) == status
    wf = await r.hgetall(WF)
    assert wf["status"] == "Cancelled" and wf["reason"] == "by alice"
    assert await r.zcard(RUNNING) == 0


@pytest.mark.parametrize("status", ["Succeeded", "PartlySucceeded", "Cancelled"])
async def test_cancel_workflow_leaves_a_finished_one_alone(r, status):
    await _workflow(r)
    await r.hset(WF, "status", status)
    assert await ev(r, workflows.CANCEL_WORKFLOW_SCRIPT, [WF, RUNNING], ["9.0", "late", "w1"]) == status
    assert await r.hget(WF, "status") == status


async def test_cancel_workflow_for_an_unknown_id_returns_nothing(r):
    assert await ev(r, workflows.CANCEL_WORKFLOW_SCRIPT, [WF, RUNNING], ["9.0", "x", "w1"]) is None
    assert not await r.exists(WF)


# ── Every literal code an outcome script returns has a name in Python ─────────

@pytest.mark.parametrize("script, codes", [
    ("COMPLETE_SCRIPT", "Recorded"), ("FAIL_SCRIPT", "Recorded"), ("CANCELLED_RUN_SCRIPT", "Recorded"),
    ("PUT_BACK_SCRIPT", "PutBack"), ("STARTED_SCRIPT", "Started"),
])
def test_every_code_an_outcome_script_returns_is_named(script, codes):
    import re
    from pytaskq import worker_scripts
    returned = {int(n) for n in re.findall(r"return (-?\d+)\b", getattr(worker_scripts, script))}
    named = {int(c) for c in getattr(worker_scripts, codes)}
    assert returned and returned <= named, f"{script} returns {sorted(returned - named)} with no name in {codes}"


# ── PRIORITY_POP_MANY_SCRIPT: taking jobs ─────────────────────────────────────

async def test_taking_a_job_moves_it_to_the_processing_list_in_priority_order(r):
    """The job leaves its queue and lands on the worker's list in one step: high, then default, then low."""
    from tests.popping import pop_one
    proc, keys = "processing_queue:atomic-w1", ("queue:high", "queue:default", "queue:low")
    await r.lpush("queue:low", '{"task_id": "low"}')
    await r.lpush("queue:default", '{"task_id": "default"}')
    assert await pop_one(r, proc, *keys) == '{"task_id": "default"}'
    assert await r.llen(proc) == 1 and await r.llen("queue:default") == 0 and await r.llen("queue:low") == 1
    assert await pop_one(r, proc, *keys) == '{"task_id": "low"}'
    assert await r.llen(proc) == 2 and await r.llen("queue:low") == 0
    assert await pop_one(r, proc, *keys) is None, "nothing left: nothing moves"


# ── RATE_SCRIPT: "the latest start" is a job, not a time ──────────────────────

async def test_a_job_whose_turn_shares_the_latest_starts_time_cant_start_on_confirm(r):
    """B really starts at 100.05; C's reserved turn is also 100.05. C confirming must wait a whole gap."""
    def ask(now, job, slot="", mode=""):
        return r.eval(worker.RATE_SCRIPT, 3, "turns", "started", "started_by", repr(now), "0.05", job, slot, mode)
    assert await ask(100.0, "A") == "go"
    assert await ask(100.01, "B") == "100.050000"
    await r.zadd("turns", {"C": 100.05})                    # a due turn kept at the same time
    assert await ask(100.05, "B", "100.050000") == "go"
    answer = await ask(100.06, "C", "", "confirm")
    assert answer != "go" and float(answer) >= 100.1 - 1e-6, "two starts 10 ms apart under a 50 ms gap"
    assert await ask(100.07, "B", "", "confirm") == "go", "the job that really started last may confirm"


async def test_a_worker_of_an_older_version_starting_a_job_never_lets_a_newer_one_skip_the_gap(r):
    """Rolling upgrade: an older worker writes only the start time; a stale "who started last" must not count."""
    def ask(now, job, slot="", mode=""):
        return r.eval(worker.RATE_SCRIPT, 3, "turns", "started", "started_by", repr(now), "0.05", job, slot, mode)
    assert await ask(100.0, "A") == "go"                        # a newer worker: A started (both keys written)
    await r.set("started", "100.040000")                          # an older worker started another job at 100.04
    answer = await ask(100.05, "A", "", "confirm")
    assert answer != "go" and float(answer) >= 100.09 - 1e-6, "A must wait a gap after the older worker's start"
    assert float(await r.get("started")) == 100.04, "the older worker can still read the start time"
