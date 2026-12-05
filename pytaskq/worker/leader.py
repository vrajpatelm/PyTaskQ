"""
Leader election and the leader's background loops: cron, moving due delayed jobs and retries onto their
queues, and recovering the jobs of workers that stopped.
"""
from __future__ import annotations

import asyncio
import json
import logging
import time
from datetime import datetime
from typing import Optional

import croniter

from pytaskq import workflows
from pytaskq.core import clock, queueing, redis_client, redis_health
from pytaskq.core.config import settings
from pytaskq.core.keys import k as rkey
from pytaskq.core.keys import strip as strip_prefix
from pytaskq.worker import conf, recovery, runner, state
from pytaskq.worker.state import run
from pytaskq.worker_scripts import (
    FORGET_WORKER_SCRIPT,
    LEADER_RELEASE_SCRIPT,
    LEADER_SCRIPT,
    PROMOTE_SCRIPT,
)

logger = logging.getLogger("worker")


LEADER_TTL = 10                 # seconds; the leader renews it every second while it leads


async def is_leader() -> bool:
    if state.shutdown_event.is_set():
        return False                   # stopping: the lock was handed over; don't take it back
    try:
        return bool(await redis_client.r.eval(LEADER_SCRIPT, 1, rkey("pytaskq:leader_lock"), conf.WORKER_ID, LEADER_TTL))
    except Exception as e:
        if run.say.ready("leader_error", 30):      # several loops ask at once: say it once
            logger.warning(f"[Leader Election] Couldn't reach Redis ({redis_health.explain(e)}). "
                           f"Scheduling, cron and recovery wait until it answers.")
        return False


async def release_leader() -> None:
    """On a clean stop: hand the lock over at once instead of leaving the fleet without a leader for LEADER_TTL."""
    try:
        await redis_client.r.eval(LEADER_RELEASE_SCRIPT, 1, rkey("pytaskq:leader_lock"), conf.WORKER_ID)
    except Exception:
        pass


async def cron_scheduler():
    while True:
        if not await is_leader():
            await asyncio.sleep(10)
            continue

        await run_due_cron_jobs()

        await asyncio.sleep(10)


CRON_LOCK_TTL = 3 * 3600


CRON_STATE_KEY = rkey("pytaskq:cron")          # HASH task → the latest tick handled (Unix time)


CRON_MISSED_KEY = rkey("pytaskq:cron:missed")       # HASH task → missed ticks; "task:at" → when last noticed


CRON_SKIPPED_KEY = rkey("pytaskq:cron:skipped")      # HASH task → ticks skipped (queue paused, or overlap=False)


CRON_LAST_KEY = rkey("pytaskq:cron:last")            # HASH task → id of the job its latest tick queued


MISSED_COUNT_LIMIT = 10_000


def _missed_ticks(cron_expr: str, zone, after: float, until: datetime) -> int:
    """How many ticks fell after `after` (exclusive) and up to `until` (inclusive)."""
    it = croniter.croniter(cron_expr, datetime.fromtimestamp(after, zone))
    count = 0
    while count < MISSED_COUNT_LIMIT:
        tick = it.get_next(datetime)
        if tick > until:
            break
        count += 1
    return count


async def run_due_cron_jobs(now: Optional[float] = None) -> int:
    """Queue every cron task whose latest tick is due (once per tick, fleet-wide).

    Schedules are read in the task's `tz` (else CRON_TIMEZONE), so every worker
    computes the same tick. The tick lock, the record and the push are one
    atomic step. Ticks missed while no worker led are logged and counted; with
    catch_up the latest one runs once now.
    """
    r = redis_client.r
    now = clock.now() if now is None else now
    queued = 0
    cron_tasks = [(n, i) for n, i in list(conf.TASKS.items()) if i.get("cron")]
    if not cron_tasks:
        return 0
    handled = await r.hmget(CRON_STATE_KEY, [n for n, _ in cron_tasks])
    paused = set(await r.hkeys(queueing.PAUSED_KEY))
    for (task_name, task_info), last in zip(cron_tasks, handled):
        cron_expr = task_info["cron"]
        try:
            zone_name = task_info.get("tz") or settings.CRON_TIMEZONE
            zone = conf.cron_zone(zone_name)
            local_now = datetime.fromtimestamp(now, zone)
            prev_tick = croniter.croniter(cron_expr, local_now).get_prev(datetime)
            tick_at = prev_tick.timestamp()
            last_at = float(last) if last else None
            if last_at is not None and tick_at <= last_at:
                continue                                    # this tick was handled already
            late = now - tick_at
            note = ""
            if late >= 60:
                if last_at is None:
                    # First time this task is seen: no record of what ran before, so nothing to call missed.
                    await r.hset(CRON_STATE_KEY, task_name, repr(tick_at))
                    continue
                missed = _missed_ticks(cron_expr, zone, last_at, prev_tick)
                catch_up = task_info.get("catch_up")
                catch_up = settings.CRON_CATCH_UP if catch_up is None else catch_up
                await r.hincrby(CRON_MISSED_KEY, task_name, missed)
                await r.hset(CRON_MISSED_KEY, f"{task_name}:at", repr(now))
                logger.warning(
                    f"[Cron] {task_name} missed {missed} run(s) between "
                    f"{datetime.fromtimestamp(last_at, zone).isoformat()} and {prev_tick.isoformat()}: no worker "
                    f"was running the schedule then. "
                    + ("Running the latest one now (catch_up)." if catch_up else "Not catching up (catch_up=False).")
                )
                if not catch_up:
                    await r.hset(CRON_STATE_KEY, task_name, repr(tick_at))
                    continue
                note = f"Late run for the {prev_tick.isoformat()} tick, which was missed (catch_up)."
            # One run per local clock time: when clocks go back, the repeated time finds the first lock.
            lock = rkey(f"cron_lock:{task_name}:{zone_name}:{prev_tick.strftime('%Y-%m-%dT%H:%M')}")
            queue = task_info.get("queue") or queueing.DEFAULT_QUEUE
            if queue in paused:
                # Skip (and count) the tick, so a paused queue doesn't pile up runs for its resume.
                if await r.set(lock, "skipped", nx=True, ex=CRON_LOCK_TTL):
                    await r.hincrby(CRON_SKIPPED_KEY, task_name, 1)
                    logger.info(f"[Cron] Skipped {task_name} for {prev_tick.isoformat()}: queue '{queue}' is paused.")
                await r.hset(CRON_STATE_KEY, task_name, repr(tick_at))
                continue
            previous = await r.hget(CRON_LAST_KEY, task_name)
            still = (await r.hget(queueing.task_key(previous), "status")) if previous else None
            busy = still in (queueing.QUEUED, queueing.PROCESSING, "Scheduled", "RetryScheduled")
            if busy and task_info.get("overlap") is False:
                if await r.set(lock, "skipped", nx=True, ex=CRON_LOCK_TTL):
                    await r.hincrby(CRON_SKIPPED_KEY, task_name, 1)
                    logger.info(f"[Cron] Skipped {task_name} for {prev_tick.isoformat()}: its previous run "
                                f"({previous}) is still {str(still).lower()} (overlap=False).")
                await r.hset(CRON_STATE_KEY, task_name, repr(tick_at))
                continue
            if busy and run.say.ready(("cron_overlap", task_name), 3600):
                logger.warning(f"[Cron] {task_name}: queuing the {prev_tick.isoformat()} run while the previous one "
                               f"({previous}) is still {str(still).lower()}, so runs overlap. Set overlap=False on the "
                               f"task to skip a tick instead.")
            payload = queueing.new_payload(task_name, priority=task_info.get("priority") or "default", queue=queue)
            # The lock only has to outlive the tick and a clock going back an hour.
            if await queueing.enqueue(redis_client.r, payload, lock=lock, lock_ttl=CRON_LOCK_TTL,
                                      max_bytes=0, note=note or None) is not None:
                queued += 1
                await r.hset(CRON_LAST_KEY, task_name, payload["task_id"])
                logger.info(f"[Cron] Queued {task_name} for {prev_tick.isoformat()}" + (" (late)" if note else ""))
            await r.hset(CRON_STATE_KEY, task_name, repr(tick_at))
        except Exception as e:
            logger.error(f"[Cron] Could not schedule {task_name}: {e}")
    return queued


PROMOTE_IDLE = 1.0          # longest the leader waits between two looks at the delayed set (seconds)


PROMOTE_MIN = 0.005         # shortest wait, so a stream of due jobs can't make it spin


async def retry_scheduler():
    """Leader: move delayed jobs and retries onto their queues, waking when the next one is due."""
    leader_until = 0.0
    while True:
        if time.monotonic() >= leader_until:
            if not await is_leader():
                await asyncio.sleep(2)              # take over soon after a leader stops
                continue
            leader_until = time.monotonic() + 1.0   # renewed every second; the lock lasts LEADER_TTL
        try:
            moved = await _promote_due_tasks()
            wait = await _next_promotion_in(redis_client.r, moved)
        except Exception as e:
            logger.error(f"[Retry Scheduler] Couldn't move due jobs: {redis_health.explain(e)}")
            wait = PROMOTE_IDLE
        await asyncio.sleep(wait)


async def _next_promotion_in(r, moved: int) -> float:
    """Seconds until the next delayed job is due (PROMOTE_MIN … PROMOTE_IDLE)."""
    first = await r.zrange(rkey("delayed_tasks"), 0, 0, withscores=True)
    if not first:
        return PROMOTE_IDLE
    wait = float(first[0][1]) - clock.now()
    if wait <= 0:
        # Due already: just became due (look again now), or its queue is full (try again in a second).
        return PROMOTE_MIN if moved else PROMOTE_IDLE
    return min(PROMOTE_IDLE, max(PROMOTE_MIN, wait))


PROMOTE_BATCH = 500


PROMOTE_BUDGET = 0.25          # seconds per pass, so the leader's other loops keep running


async def _promote_due_tasks(now: Optional[float] = None) -> int:
    """
    Move due delayed jobs and retries onto their queues, in batches of 500 and only while a
    queue is below QUEUE_CAPACITY, so a big backlog drains as workers keep up.

    Jobs for a full queue stay due; the pass reads past them, so one backed-up queue never holds
    up another queue's scheduled jobs and retries. A pass that runs out of time carries on from
    there next time (and starts from the front again after reaching the end).
    """
    r = redis_client.r
    now = clock.now() if now is None else now
    began = time.monotonic()
    moved_total, offset = 0, run.promote_from
    full_queues: set[str] = set()
    held: dict[str, int] = {}
    reached_end = False
    while True:
        raws = await r.zrangebyscore(rkey("delayed_tasks"), "-inf", now, start=offset, num=PROMOTE_BATCH)
        if not raws:
            reached_end = True
            break
        queues: list[str] = []
        items: list[tuple[str, int, str, str]] = []
        skipped = 0
        for raw in raws:
            try:
                data = json.loads(raw)
            except ValueError:
                data = None
            if not isinstance(data, dict) or not isinstance(data.get("task_id"), str):
                await runner.dead_letter_invalid(r, raw, "not a JSON object with a task_id", source=rkey("delayed_tasks"))
                continue
            queue = queueing.payload_queue(data)
            if queue in full_queues:          # known full this pass: stays due, no need to ask Redis again
                skipped += 1
                held[queue] = held.get(queue, 0) + 1
                continue
            if queue not in queues:
                queues.append(queue)
            items.append((raw, queues.index(queue) + 1,
                          queueing.queue_key(conf.priority_of(data), queue), queueing.task_key(data["task_id"])))
        if items:
            keys = ([rkey("delayed_tasks"), queueing.QUEUES_KEY] + [k for q in queues for k in queueing.queue_keys(q)]
                    + [queueing.wake_key(q) for q in queues])
            argv: list = [max(0, settings.QUEUE_CAPACITY), len(queues), *queues]
            for raw, qi, target, hash_key in items:
                keys += [target, hash_key]
                argv += [raw, qi]
            reply = await r.eval(PROMOTE_SCRIPT, len(keys), *keys, *argv)
            moved, full = int(reply[0]), int(reply[1])
            newly_full = {queues[int(i) - 1] for i in (reply[2] if len(reply) > 2 else [])}
            full_queues |= newly_full
            for q in newly_full:                # roughly: the ones in this batch that didn't fit
                held[q] = held.get(q, 0) + sum(1 for _, qi, _, _ in items if queues[qi - 1] == q)
            moved_total += moved
            skipped += full
        offset += skipped                   # jobs for full queues stay due; look past them
        if len(raws) < PROMOTE_BATCH:
            reached_end = True
            break
        if time.monotonic() - began > PROMOTE_BUDGET or not await is_leader():
            break
    run.promote_from = 0 if reached_end else offset
    if moved_total:
        logger.info(f"[Scheduler] Moved {moved_total} due job(s) onto their queues")
    if held and run.say.ready("held_back", 60):
        parts = ", ".join(f"'{q}' ({n:,})" for q, n in sorted(held.items(), key=lambda x: -x[1])[:5])
        logger.warning(f"[Scheduler] Due jobs are waiting because their queue is full (QUEUE_CAPACITY="
                       f"{settings.QUEUE_CAPACITY}): {parts}. They move as workers make room; other queues' "
                       f"jobs aren't held up.")
    return moved_total


async def zombie_sweeper():
    rounds = 0
    while True:
        if not await is_leader():
            await asyncio.sleep(5)
            continue
        try:
            if _sweep_is_safe():
                await _sweep_dead_workers()
            await workflows.sweep(redis_client.r)  # stuck workflow stages
            if rounds % 30 == 0:                   # every ~5 minutes
                dropped = await queueing.prune_queues(redis_client.r)
                if dropped:
                    logger.info(f"[Sweeper] Forgot {len(dropped)} unused queue name(s): {', '.join(dropped[:10])}")
            rounds += 1
        except Exception as e:
            logger.error(f"[Sweeper] Redis error: {e}. Retrying in 5s...")
            await asyncio.sleep(5)
        await asyncio.sleep(10)


_scanned_legacy = False


def _sweep_is_safe() -> bool:
    """
    Judge other workers dead only once this worker's own heartbeat has worked for a whole
    WORKER_HEARTBEAT_TTL. When Redis itself stalls (a long script, a failover, a restart), every
    heartbeat expires at once; live workers need that long after it comes back to beat again, and
    sweeping them earlier would run their jobs twice and count crashes that never happened.
    """
    since = run.beats_ok_since
    if since is not None and time.monotonic() - since >= conf.HEARTBEAT_TTL:
        return True
    if run.say.ready("sweep_waits", 60):
        logger.info(f"[Sweeper] Redis was unreachable just now: waiting {conf.HEARTBEAT_TTL}s (WORKER_HEARTBEAT_TTL) "
                    f"for live workers to send a heartbeat before treating any worker as stopped.")
    return False


async def _sweep_dead_workers() -> int:
    """
    Put back the in-flight jobs of workers that are gone.

    "Gone" means its heartbeat expired, or it isn't sending heartbeats at all
    but still has jobs listed (a worker that stopped in the middle of saving).
    """
    global _scanned_legacy
    r = redis_client.r
    now = await clock.sync(r)
    async with r.pipeline(transaction=False) as pipe:
        pipe.zrangebyscore(rkey("active_workers"), "-inf", now)
        pipe.zrange(rkey("active_workers"), 0, -1)
        pipe.smembers(conf.WORKERS_KEY)
        expired, listed, known = await pipe.execute()
    alive = set(listed) - set(expired)
    gone = list(dict.fromkeys(list(expired) + [w for w in known if w not in alive]))
    if not _scanned_legacy:
        # Once per leader: processing lists of workers missing from WORKERS_KEY (older versions).
        _scanned_legacy = True
        async for key in r.scan_iter(match=rkey("processing_queue:*"), count=500):
            worker_id = strip_prefix(key).split(":", 1)[1]
            if worker_id not in alive and worker_id not in gone:
                gone.append(worker_id)
    total = 0
    for worker_id in gone:
        if worker_id == conf.WORKER_ID:
            continue          # never take jobs from ourselves (our heartbeat thread may just be late)
        beat = await r.zscore(rkey("active_workers"), worker_id)
        if beat is not None and float(beat) > clock.now():
            continue          # it sent a heartbeat since the list was read: alive
        recovered = await recovery.recover_worker(worker_id, f"Recovered from worker {worker_id}, which stopped "
                                                     f"(or froze) while running it", count=True)
        await r.eval(FORGET_WORKER_SCRIPT, 3, rkey("active_workers"), rkey(f"worker:{worker_id}"), conf.WORKERS_KEY,
                     worker_id, repr(clock.now()))
        total += recovered
        if recovered:
            logger.info(f"[Sweeper] Recovered {recovered} task(s) from dead worker: {worker_id}")
    return total
