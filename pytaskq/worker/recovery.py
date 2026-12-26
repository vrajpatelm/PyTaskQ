"""
Putting jobs back on their queues: a dead worker's jobs, this worker's own unfinished jobs at a stop,
and entries Redis listed under this worker that never reached it.
"""
from __future__ import annotations

import asyncio
import json
import logging

from pytaskq import workflows
from pytaskq.core import clock, queueing, redis_client
from pytaskq.core.config import settings
from pytaskq.core.keys import k as rkey
from pytaskq.worker import conf, leader, runner
from pytaskq.worker.state import run
from pytaskq.worker_scripts import (
    PUT_BACK_SCRIPT,
    PutBack,
)

logger = logging.getLogger("worker")


def still_running_key(task_id: str) -> str:
    return rkey(f"running:{task_id}")


async def mark_still_running(r, task_id: str, running, timeout: float) -> None:
    """Note that a timed-out attempt's thread still runs (cleared when it returns, or after a cap)."""
    key, cap = still_running_key(task_id), int(max(60.0, 4 * float(timeout or 0)))
    try:
        await r.set(key, conf.WORKER_ID, ex=cap)
    except Exception:
        return                                  # best effort: the retry then simply doesn't wait
    loop = asyncio.get_running_loop()

    def returned(_):
        try:
            loop.call_soon_threadsafe(lambda: asyncio.ensure_future(_forget(key)))
        except RuntimeError:
            pass                                # the worker stopped; the key runs out by itself
    running.add_done_callback(returned)


async def _forget(key: str) -> None:
    try:
        await redis_client.r.delete(key)
    except Exception:
        pass


def _recovery_error(n: int) -> str:
    return (f"The worker running this job stopped {n} time(s) while running it (a crash, an out-of-memory kill, a "
            f"segfault in a C extension, or code holding Python's GIL longer than WORKER_HEARTBEAT_TTL). It was "
            f"moved to dead letters instead of being handed to another worker (MAX_RECOVERIES={n}). If the task "
            f"runs native code, give it type=\"cpu\": a crash there only fails the job.")


async def put_back(r, worker_id: str, raw: str, note: str, side: str = "front", count: bool = False) -> PutBack:
    """
    Move one job from a processing list back onto its queue (see PUT_BACK_SCRIPT). Returns its result.

    count: the job's worker died while running it, so this is a recovery; at MAX_RECOVERIES the job is
    dead-lettered instead (DEAD_LETTERED), so one job that crashes every worker can't take the fleet down.
    """
    try:
        data = json.loads(raw)
    except ValueError:
        data = None
    if not isinstance(data, dict) or not isinstance(data.get("task_id"), str):
        await runner.dead_letter_invalid(r, raw, "not a JSON object with a task_id", source=conf.processing_key(worker_id))
        return PutBack.DROPPED
    task_id = data["task_id"]
    for _ in range(5):
        current = await r.get(rkey(f"fence:{task_id}"))
        token = max(conf.as_int(current), conf.as_int(data.get("fence_token"))) + 1
        new_raw = json.dumps({**data, "fence_token": token})
        queue = queueing.payload_queue(data)
        keys = [conf.processing_key(worker_id), rkey(f"fence:{task_id}"),
                queueing.queue_key(conf.priority_of(data), queue), queueing.task_key(task_id), queueing.QUEUES_KEY,
                queueing.wake_key(queue)]
        argv = [raw, new_raw, current or "", str(token), note, side, queue]
        if count and conf.MAX_RECOVERIES > 0:
            error = _recovery_error(conf.MAX_RECOVERIES)
            entry = json.dumps({**data, "error": error, "failed_at": clock.now()})
            keys += [rkey("dlq"), queueing.FINISHED_KEY, rkey("stats:failed"), rkey(f"cancel:{task_id}")]
            argv += [conf.MAX_RECOVERIES, entry, repr(clock.now()), int(settings.RESULT_TTL), max(0, settings.DLQ_LIMIT),
                     *queueing.keep_args(), error]
        result = PutBack(int(await r.eval(PUT_BACK_SCRIPT, len(keys), *keys, *argv)))
        if result == PutBack.DEAD_LETTERED:
            logger.error(f"[Recovery] Task {task_id} ({data.get('task_name')}): its worker stopped "
                         f"{conf.MAX_RECOVERIES} times while running it. Moved to dead letters instead of handing it to "
                         f"another worker. Replay it from the dashboard once the cause is fixed.")
            if isinstance(data.get("workflow"), dict):
                try:
                    await workflows.step_finished(r, data["workflow"], "failed", error=error)
                except Exception as e:
                    logger.error(f"[Workflow] Couldn't record step {task_id} ({queueing.error_text(e)}).")
        if result != PutBack.FENCE_MOVED:
            return result
    return PutBack.FENCE_MOVED


# This worker's own processing list. If Redis moves a job into it but its reply is lost (restart,
# failover, dropped connection), the worker never receives the job, and the sweeper only recovers dead
# workers' lists. So the worker tracks the entries it holds (run.held) and puts back any entry it doesn't
# hold at two checks in a row.
RECONCILE_EVERY = 30.0                 # seconds between two checks of this worker's own list


def note_held(raw: str) -> None:
    run.held[raw] = run.held.get(raw, 0) + 1


def note_released(raw: str) -> None:
    n = run.held.get(raw, 0)
    if n <= 1:
        run.held.pop(raw, None)
    else:
        run.held[raw] = n - 1


async def _reconcile_own_list() -> int:
    """Put back jobs listed under this worker that it doesn't hold (lost pop replies). Returns how many."""
    r = redis_client.r
    listed = await r.lrange(conf.processing_key(), 0, -1)
    seen: dict[str, int] = {}
    unheld = set()
    for raw in listed:
        seen[raw] = seen.get(raw, 0) + 1
        if seen[raw] > run.held.get(raw, 0):
            unheld.add(raw)
    orphans = unheld & run.suspects
    run.suspects = unheld - orphans
    returned = 0
    for raw in orphans:
        if raw in run.held:                  # taken after the check started: it's ours now
            continue
        result = await put_back(r, conf.WORKER_ID, raw,
                                 f"Put back by worker {conf.WORKER_ID}: it was listed under this worker but never "
                                 f"reached it (Redis's reply to taking it was lost).", side="front")
        if result == PutBack.DONE:
            returned += 1
    if returned:
        logger.warning(f"[Reconcile] Put back {returned} job(s) listed under this worker that it never received "
                       f"(a lost reply from Redis while taking them). They run again on any worker.")
    return returned


async def reconciler():
    while True:
        await asyncio.sleep(RECONCILE_EVERY)
        try:
            await _reconcile_own_list()
        except Exception as e:
            logger.debug(f"[Reconcile] Couldn't check this worker's own list ({e})")


async def recover_worker(worker_id: str, note: str, count: bool = False) -> int:
    """
    Put every job in `worker_id`'s processing list back at the front of its queue.
    count: the worker died (not a clean stop): jobs it was running count a recovery (MAX_RECOVERIES).
    """
    r = redis_client.r
    key = conf.processing_key(worker_id)
    recovered = 0
    # Only the jobs listed now: one that appears meanwhile means the worker is alive and took it, so a
    # sweep never chases a live worker's new jobs (and never counts crashes that didn't happen).
    for raw in await r.lrange(key, 0, -1):     # newest first, so the oldest ends up first in line
        result = await put_back(r, worker_id, raw, note, side="front", count=count)
        if result == PutBack.FENCE_MOVED:
            logger.warning(f"[Sweeper] Job in {key} keeps changing; will try again next round.")
            break
        if result == PutBack.DONE:
            recovered += 1
            if recovered % 100 == 0 and worker_id != conf.WORKER_ID and not await leader.is_leader():
                break
    return recovered
