"""
Whether a popped job may start now. Every check that says "not now" raises a Defer saying where the job
goes instead; the runner applies it in one place. Also the task limits it checks: rate_limit turns and
max_concurrency leases.
"""
from __future__ import annotations

import asyncio
import json
import logging
import random
import time
import uuid
from datetime import datetime, timezone
from typing import Optional

from pytaskq import context
from pytaskq.core import clock, pressure, queueing, redis_client
from pytaskq.core.keys import k as rkey
from pytaskq.worker import conf, recovery, retry, runner
from pytaskq.worker.attempt import MustNotRun
from pytaskq.worker.state import run
from pytaskq.worker_scripts import (
    HAND_BACK_SCRIPT,
    LEASE_SCRIPT,
    RATE_SCRIPT,
    RELEASE_SCRIPT,
    WAIT_FOR_LEASE_SCRIPT,
)

logger = logging.getLogger("worker")


class Defer(MustNotRun):
    """The job doesn't run now. `apply` moves it where it belongs; `status` is for the trace."""
    status = "Waiting"

    async def apply(self, r, tasks, task_json: str) -> None:
        raise NotImplementedError


class WaitInDelayedSet(Defer):
    """Back to the delayed set until `due`; why goes in `field` (see _wait_in_delayed_set)."""

    def __init__(self, due: float, note: str, changes: Optional[dict] = None, field: str = "waiting_for",
                 status: str = "Waiting"):
        super().__init__(note)
        self.due, self.note, self.changes, self.field, self.status = due, note, changes or {}, field, status

    async def apply(self, r, tasks, task_json: str) -> None:
        await _wait_in_delayed_set(r, tasks, task_json, self.due, self.changes, self.note, self.field)


class HandBack(WaitInDelayedSet):
    """This worker lacks the job's task: back through the delayed set for a worker that has it."""

    async def apply(self, r, tasks, task_json: str) -> None:
        await super().apply(r, tasks, task_json)
        pressure.record("handed_back", f"'{tasks.task_name}' on queue '{tasks.queue}' (worker {conf.WORKER_ID} lacks it)")


class WaitForLease(Defer):
    """max_concurrency is full: in line in the task's waiting list (a finishing job wakes the oldest)."""

    def __init__(self, raw: str, due: float, note: str, waiting_since: float):
        super().__init__(note)
        self.raw, self.due, self.note, self.waiting_since = raw, due, note, waiting_since

    async def apply(self, r, tasks, task_json: str) -> None:
        await retry.with_retries(
            lambda _: r.eval(WAIT_FOR_LEASE_SCRIPT, 4, conf.processing_key(), rkey("delayed_tasks"),
                             queueing.task_key(tasks.task_id), limit_key("waiting", tasks.task_name), task_json,
                             self.raw, repr(self.due), self.note, _waiting_entry(self.raw), repr(self.waiting_since)),
            "put a job in line for max_concurrency", tasks.task_id)


class LeaveForOtherWorkers(Defer):
    """This worker can't run it now: back on its queue for any worker (`pause`: stop taking jobs briefly)."""
    status = "PutBack"

    def __init__(self, note: str, side: str = "front", pause: float = 0.0):
        super().__init__(note)
        self.note, self.side, self.pause = note, side, pause

    async def apply(self, r, tasks, task_json: str) -> None:
        await retry.with_retries(lambda _: recovery.put_back(r, conf.WORKER_ID, task_json, self.note, side=self.side),
                            "put a job back", tasks.task_id)
        if self.pause:
            run.pause_popping_until = time.monotonic() + self.pause


class DropStaleCopy(Defer):
    """The job went to another worker while this one waited to start it: drop this worker's stale copy."""
    status = "HandedOver"

    async def apply(self, r, tasks, task_json: str) -> None:
        await retry.with_retries(lambda _: r.lrem(conf.processing_key(), 1, task_json), "drop a stale job", tasks.task_id)
        logger.warning(f"Task {tasks.task_id} ({tasks.task_name}) went to another worker while this one waited to "
                       f"start it (this worker's heartbeat ran out, e.g. Redis was unreachable). Not running it here.")


def _rate_turn(slot: float, rate) -> WaitInDelayedSet:
    when = datetime.fromtimestamp(slot, timezone.utc).strftime("%H:%M:%S UTC")
    return WaitInDelayedSet(slot, f"Waiting for its turn under rate_limit={rate}: starts at {when}.",
                            {"rate_slot": slot})


async def not_here(r, tasks) -> Exception:
    """
    This worker lacks the job's task. A HandBack for a worker that has it: when a live worker
    advertises the task it comes back within seconds; when none does (a rolling deploy where the web
    app went first), it checks again less and less often. After UNKNOWN_TASK_WAIT seconds, the
    UnknownTaskError to fail with, so it can't wait forever.
    """
    now = clock.now()
    since = tasks.handed_back_since or now
    if now - since >= conf.HAND_BACK_FOR:
        known = ", ".join(sorted(t for t in conf.TASKS if not t.startswith("_"))) or "none"
        return runner.UnknownTaskError(f"Task '{tasks.task_name}' is not registered on worker {conf.WORKER_ID}. "
                                f"Registered tasks: {known}")
    changes = {"bounces": tasks.bounces + 1, "handed_back_since": since}
    if await queueing.worker_has_task(r, tasks.task_name):
        due = now + random.uniform(0.5, 2.0)    # via the delayed set, so it doesn't bounce straight back here
        note = (f"Waiting for a worker that has task '{tasks.task_name}' (worker {conf.WORKER_ID} serves queue "
                f"'{tasks.queue}' but doesn't have it: a deploy in progress, or two apps sharing a queue).")
    else:
        due = now + min(30.0, 2.0 * (tasks.bounces + 1))
        left = max(0, round(since + conf.HAND_BACK_FOR - now))
        note = (f"No running worker has task '{tasks.task_name}' yet (a deploy in progress? deploy workers first "
                f"when adding a task). It waits up to {left}s more (UNKNOWN_TASK_WAIT), then fails.")
    return HandBack(due, note, changes, field="note", status="HandedBack")


RATE_HOLD = 0.5                    # a rate_limit turn closer than this is waited for in place (seconds)


async def confirm_turn(r, task_id: str) -> None:
    """
    Right before a rate_limit job really starts (it has its thread or process): if it waited for
    one longer than the gap, other jobs may have started meanwhile, so it takes its turn again.
    Starts are what the limit spaces out, not the decisions.
    """
    go = run.rate_go.pop(task_id, None)
    if go is None:
        return
    since, gap, name, rate = go
    if time.monotonic() - since < 0.002:
        return                             # it got its thread at once: its "go" is its start
    slot = None
    for _ in range(RATE_HOLD_TRIES + 1):
        now = clock.now()
        answer = await retry.with_retries(
            lambda _: r.eval(RATE_SCRIPT, 3, limit_key("turns", name), limit_key("started", name), limit_key("started_by", name), "",
                             repr(gap), task_id, "" if slot is None else repr(slot), "confirm"),
            "check a rate limit", task_id)
        if answer == "go":
            return
        slot = float(answer)
        if slot - now >= RATE_HOLD:
            raise _rate_turn(slot, rate)
        await asyncio.sleep(max(0.0, slot - now))
    raise _rate_turn(slot or clock.now(), rate)


RATE_HOLD_TRIES = 2                # …at most this many times per pop, then the job waits in the delayed set


LEASE_TTL = conf.HEARTBEAT_TTL * 2      # seconds a max_concurrency lease lasts; the heartbeat renews it while the job runs


WAIT_MAX = 30.0                    # longest fallback wait of a max_concurrency job (normally a finishing job wakes it)


PROMOTED_HOLD = 30                 # seconds a place is kept for the waiting job a finishing job woke


def limit_key(kind: str, task_name: str) -> str:
    """
    Redis key of a task's max_concurrency leases ("running"), the jobs waiting for one
    ("waiting"), or its rate_limit turns ("turns").
    """
    return rkey(f"limit:{kind}:{task_name}")


def _waiting_entry(payload_json: str) -> str:
    """A waiting-list entry: where the job goes when promoted, which wake list to poke, the payload."""
    try:
        data = json.loads(payload_json)
    except ValueError:
        data = {}
    queue = queueing.payload_queue(data)
    return (f"{queueing.queue_key(data.get('priority', 'default'), queue)}\n{queueing.wake_key(queue)}\n"
            f"{data.get('task_id', '')}\n{payload_json}")


async def _wait_in_delayed_set(r, tasks, task_json, due: float, changes: dict, note: str,
                               field: str = "waiting_for") -> None:
    """
    Put a popped job back in the delayed set until `due`, without counting a retry.
    Why it waits goes in `field`: `waiting_for` is cleared when the job starts; `note` stays.
    """
    payload = json.loads(task_json)
    payload.update(changes)
    raw = json.dumps(payload)
    await retry.with_retries(lambda _: r.eval(HAND_BACK_SCRIPT, 3, conf.processing_key(), rkey("delayed_tasks"),
                                         queueing.task_key(tasks.task_id), task_json, raw, repr(due), note,
                                         field),
                        "put a job back to wait", tasks.task_id)


async def admit(r, tasks, task_json, entry: dict) -> None:
    """
    The task's fleet-wide rate_limit and max_concurrency. Returns when the job may start now (holding
    a lease if the task has max_concurrency); raises a Defer when it must wait for its turn.
    """
    gap, cap = entry.get("rate_interval"), entry.get("max_concurrency")
    if not gap and not cap:
        return
    task_id, name = tasks.task_id, tasks.task_name
    now = clock.now()
    slot = tasks.rate_slot
    if gap:
        for attempt in range(RATE_HOLD_TRIES + 1):
            answer = await retry.with_retries(
                lambda _: r.eval(RATE_SCRIPT, 3, limit_key("turns", name), limit_key("started", name), limit_key("started_by", name), "",
                                 repr(float(gap)), task_id, "" if slot is None else repr(float(slot))),
                "check a rate limit", task_id)
            slot = now if answer == "go" else float(answer)
            wait = slot - now
            if (answer == "go" or attempt >= RATE_HOLD_TRIES or wait >= RATE_HOLD
                    or tasks.queue in run.paused):
                break
            # The turn is moments away: wait here rather than via the delayed set.
            await asyncio.sleep(max(0.0, wait))
            now = clock.now()
        if answer == "go":
            run.rate_go[task_id] = (time.monotonic(), float(gap), name, entry.get("rate_limit"))
        if answer != "go":
            raise _rate_turn(slot, entry.get("rate_limit"))
    if cap:
        key, lease = limit_key("running", name), f"{task_id}@{uuid.uuid4().hex[:12]}"
        run.leases[lease] = key          # before asking, so a lease granted just as Redis fails is still renewed
        run.lease_of[task_id] = lease
        mine = _waiting_entry(task_json) if tasks.waits else ""
        got = int(await retry.with_retries(
            lambda _: r.eval(LEASE_SCRIPT, 2, key, limit_key("waiting", name), lease, repr(now),
                             repr(now + LEASE_TTL), int(cap), int(LEASE_TTL * 2000), mine, f"{task_id}@promoted"),
            "check max_concurrency", task_id))
        if not got:
            run.leases.pop(lease, None)
            run.lease_of.pop(task_id, None)
            waits = tasks.waits + 1
            payload = json.loads(task_json)
            payload.update(waits=waits, rate_slot=slot)
            if "waiting_since" not in payload:
                # Its place in line is when it was queued, so a job put back after its worker died
                # (it held a place and never waited) keeps its turn ahead of later ones.
                created = await r.hget(queueing.task_key(task_id), "created_at")
                try:
                    payload["waiting_since"] = min(now, float(created)) if created else now
                except ValueError:
                    payload["waiting_since"] = now
            # Fallback only: normally a finishing job wakes the one that waited longest.
            due = now + min(WAIT_MAX, 5 * 1.5 ** min(waits, 10)) * random.uniform(0.9, 1.1)
            raise WaitForLease(json.dumps(payload), due,
                               f"Waiting: {cap} '{name}' job(s) are already running (max_concurrency={cap}). "
                               f"It starts when one finishes, oldest first.", float(payload["waiting_since"]))


async def release_lease(r, task_id: str, ctx: Optional[context.Job] = None) -> None:
    """
    Give a max_concurrency place back and start the job that waited longest. Code still running
    after a timeout or cancel (`ctx.left_running`) keeps its place until it stops.
    """
    lease = run.lease_of.pop(task_id, None)
    if not lease:
        return
    running = getattr(ctx, "left_running", None)
    if running is not None and not running.done():
        loop = asyncio.get_running_loop()

        def later(_):
            try:
                loop.call_soon_threadsafe(lambda: asyncio.ensure_future(_give_back(lease)))
            except RuntimeError:
                pass                   # the worker has stopped; the lease runs out by itself
        running.add_done_callback(later)
        return
    await _give_back(lease)


async def _give_back(lease: str) -> None:
    key = run.leases.pop(lease, None)
    if not key:
        return
    name = key[len(rkey("limit:running:")):]
    try:
        await redis_client.r.eval(RELEASE_SCRIPT, 3, key, limit_key("waiting", name), rkey("delayed_tasks"), lease,
                                  repr(clock.now()), PROMOTED_HOLD)
    except Exception as e:
        logger.debug(f"[Limits] Couldn't give a max_concurrency place back ({e}); it runs out by itself.")


def renew_leases(c, now: float) -> None:
    """Heartbeat thread: keep the leases of jobs still running here alive."""
    held = list(run.leases.items())
    if not held:
        return
    pipe = c.pipeline(transaction=False)
    for lease, key in held:
        pipe.zadd(key, {lease: now + LEASE_TTL}, xx=True)
        pipe.pexpire(key, int(LEASE_TTL * 2000))
    pipe.execute()
