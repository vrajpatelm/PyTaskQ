"""
Running one job: from a popped payload to its recorded outcome (success, failure, cancel), on the right
pool, with its timeout, cancel requests and progress.
"""
from __future__ import annotations

import asyncio
import json
import logging
import random
import time
import uuid
from typing import Optional

from opentelemetry import trace
from redis import exceptions as redis_errors

from pytaskq import context, workflows
from pytaskq.core import clock, queueing, redis_client
from pytaskq.core.config import settings
from pytaskq.core.keys import k as rkey
from pytaskq.pools import CpuPool, IoPool, PoolBroken, TaskTimeoutError
from pytaskq.schemas.requests import Taskloader
from pytaskq.tracing import extract_trace_context, init_tracer
from pytaskq.worker import admission, conf, recovery, retry, state
from pytaskq.worker.state import run
from pytaskq.worker_scripts import (
    CANCELLED_RUN_SCRIPT,
    COMPLETE_SCRIPT,
    FAIL_SCRIPT,
    INVALID_SCRIPT,
    PROGRESS_SCRIPT,
    STARTED_SCRIPT,
    TIMEOUT_FENCE_SCRIPT,
    Recorded,
    Started,
)

logger = logging.getLogger("worker")


class JobCancelled(Exception):
    """Someone cancelled the job while this worker was running it."""


class UnknownTaskError(Exception):
    """Raised when a payload names a task this worker does not know."""


tracer = init_tracer("pytaskq-worker")


def _resolve(value, entry, key, default):
    if value is not None:
        return value
    if entry and entry.get(key) is not None:
        return entry[key]
    return default


INVALID_KEEP_BYTES = 65536


async def dead_letter_invalid(r, raw: str, error: str, *, source: str) -> bool:
    """Keep something that isn't a valid job as a dead letter (with its text), so it isn't lost silently."""
    task_id = f"invalid-{uuid.uuid4().hex[:12]}"
    now = clock.now()
    text = raw if isinstance(raw, str) else str(raw)
    entry = {"task_id": task_id, "task_name": "(invalid job)", "args": [], "kwargs": {}, "invalid": True,
             "error": f"Invalid job: {error}", "failed_at": now, "found_in": source,
             "raw": text[:INVALID_KEEP_BYTES]}
    if len(text) > INVALID_KEEP_BYTES:
        entry["raw_truncated_from"] = len(text)
    done = await r.eval(
        INVALID_SCRIPT, 6,
        source, rkey("dlq"), queueing.task_key(task_id), queueing.RECENT_KEY, rkey("stats:failed"), queueing.FINISHED_KEY,
        raw, "zset" if source == rkey("delayed_tasks") else "list", json.dumps(entry), task_id,
        f"Invalid job: {error}", repr(now), int(settings.RESULT_TTL), max(1, settings.HISTORY_LIMIT),
        max(0, settings.DLQ_LIMIT), *queueing.keep_args(),
    )
    if done:
        logger.error(f"[Invalid job] Found in {source} and moved to dead letters as {task_id}: {error}")
    return bool(done)


def _validation_summary(e: Exception) -> str:
    errors = getattr(e, "errors", None)
    if callable(errors):
        try:
            parts = [f"{'.'.join(str(x) for x in err.get('loc', ())) or 'payload'}: {err.get('msg')}"
                     for err in errors()[:3]]
            return "; ".join(parts)[:500]
        except Exception:
            pass
    return str(e).splitlines()[0][:500] if str(e) else type(e).__name__


async def _record_failure(r, tasks, task_json, task_id, error, max_retries, permanent: bool = False) -> str:
    """
    Schedule a retry or dead-letter a failed attempt, unless it's stale (its fence token was
    bumped because the job went to another worker). One Lua script does the fence check,
    the retry or dead letter, and the removal from the processing list.
    """
    finished_at = clock.now()
    dead = permanent or tasks.retry_count >= max_retries
    if dead:
        dlq_entry = json.loads(task_json)
        dlq_entry["fence_token"] = tasks.fence_token
        dlq_entry["error"] = error
        dlq_entry["failed_at"] = finished_at
        entry, due, ttl = json.dumps(dlq_entry), "0", str(int(settings.RESULT_TTL))
        fields = {"task_id": task_id, "status": queueing.DEAD_LETTER, "finished_at": finished_at,
                  "error": (f"Failed, not retried (retrying can't help): {error}" if permanent
                            else f"Failed after {tasks.retry_count} retries. Last error: {error}")}
        target = rkey("dlq")
    else:
        tasks.retry_count += 1
        tasks.rate_slot, tasks.waits = None, 0     # the retry takes a new turn under the task's limits
        base, max_delay = 1.0, 30.0
        delay = min(max_delay, random.uniform(base, (tasks.prev_delay or base) * 3))
        tasks.prev_delay = delay
        entry, due, ttl = json.dumps(tasks.model_dump()), repr(finished_at + delay), ""
        fields = {"task_id": task_id, "status": queueing.RETRY_SCHEDULED, "retry_count": tasks.retry_count,
                  "next_retry_at": finished_at + delay, "payload": entry, "finished_at": finished_at,
                  "error": f"{error}. Retry {tasks.retry_count}/{max_retries} in {delay:.1f}s."}
        target = rkey("delayed_tasks")
    fields["outcome_of"] = tasks.attempt
    flat = [str(x) for kv in fields.items() for x in kv]

    async def save(attempt):
        return Recorded(int(await r.eval(
            FAIL_SCRIPT, 8,
            conf.processing_key(), rkey(f"fence:{task_id}"), queueing.task_key(task_id), target,
            rkey(f"worker:{conf.WORKER_ID}"), rkey("stats:failed"), queueing.FINISHED_KEY, cancel_key(task_id),
            task_json, str(tasks.fence_token), "1" if attempt else "0", "dead" if dead else "retry",
            entry, due, ttl, max(0, settings.DLQ_LIMIT), task_id, repr(finished_at), *queueing.keep_args(),
            *flat,
        )))

    outcome = await retry.with_retries(save, "record a failure", task_id)
    if outcome == Recorded.STALE:
        logger.warning(f"Task {task_id}: failure ignored ({error}). This attempt no longer holds the job (it was "
                       f"handed to another worker or dead-lettered while this one ran).")
        return "Discarded"
    if dead:
        if tasks.workflow:
            await _workflow_step(r, tasks, "failed", error=error)
        if outcome == Recorded.TRIMMED:
            logger.warning(f"[DLQ] More than DLQ_LIMIT ({settings.DLQ_LIMIT}) dead letters; the oldest was dropped.")
        if permanent:
            logger.error(f"[DLQ] Task {task_id} failed and isn't retried (retrying can't help). Moving to DLQ. ({error})")
        else:
            logger.error(f"[DLQ] Task {task_id} failed after {tasks.retry_count} retries. Moving to DLQ. ({error})")
        return "DeadLetter"
    logger.error(f"Task {task_id} failed: {error.rstrip('.')}. Retry {tasks.retry_count}/{max_retries} scheduled.")
    return "RetryScheduled"


def _storable_result(result) -> tuple[str, str]:
    """(what to store as the result, why it was dropped or "").

    Results over MAX_RESULT_BYTES aren't stored; the job still succeeds and the reason is recorded.
    """
    encoded, notes = queueing.encode_result_noted(result)
    if notes:
        what = {"nan": "NaN or Infinity, which JSON can't hold: stored as null",
                "text": "values JSON can't hold (a set, bytes, an object…): stored as their text"}
        logger.warning(f"A result contained {'; and '.join(what[n] for n in notes)}. "
                       f"Return plain JSON types (dict, list, str, int, float, bool, None) to keep it exact.")
    limit = settings.MAX_RESULT_BYTES
    if limit and limit > 0:
        size = len(encoded.encode("utf-8", "replace"))
        if size > limit:
            return "", (f"The result was {size:,} bytes, over MAX_RESULT_BYTES ({limit:,}), so it wasn't stored. "
                        f"Save large output elsewhere (a file, S3) and return its location instead.")
    return encoded, ""


CANCEL_CHECK = 1.0                     # seconds between two checks for cancel requests of running jobs


def cancel_key(task_id: str) -> str:
    """A request to stop a job: checked by its worker while it runs and before it starts."""
    return rkey(f"cancel:{task_id}")


async def _stoppable(execute, ctx: context.Job):
    """
    Run a job so a cancel request can stop it: an async task is cancelled, a CPU process is
    replaced, an IO thread is left to finish (its `cancelled()` returns True) and its result ignored.
    """
    job = asyncio.ensure_future(execute)
    ctx.stop = job.cancel
    if ctx.cancel.is_set():
        job.cancel()
    try:
        await asyncio.wait({job})
    except asyncio.CancelledError:      # the worker is stopping: the job goes back on its queue
        job.cancel()
        await asyncio.gather(job, return_exceptions=True)
        raise
    finally:
        ctx.stop = None
    if ctx.cancel.is_set():
        # Asked to stop: whatever it returned or raised afterwards is ignored (an async task that
        # swallowed the cancel, or an IO thread that ran to its end), so `cancel()` keeps its word.
        if not job.cancelled():
            job.exception()                 # retrieved, so asyncio doesn't log it
        raise JobCancelled()
    if job.cancelled():
        raise RuntimeError("The task was cancelled from inside (asyncio.CancelledError).")
    return job.result()


async def _record_cancelled(r, tasks, task_json, started_at) -> None:
    task_id = tasks.task_id
    finished_at = clock.now()
    duration = repr(round((finished_at - started_at) * 1000, 1)) if started_at else ""
    note = "Stopped while running: someone cancelled it." if started_at else "Cancelled before it started."

    async def save(attempt):
        return Recorded(int(await r.eval(
            CANCELLED_RUN_SCRIPT, 5,
            conf.processing_key(), rkey(f"fence:{task_id}"), queueing.task_key(task_id), queueing.FINISHED_KEY,
            cancel_key(task_id),
            task_json, str(tasks.fence_token), "1" if attempt else "0", task_id, repr(finished_at),
            int(settings.RESULT_TTL), *queueing.keep_args(), note, duration, tasks.attempt,
        )))
    if await retry.with_retries(save, "record a cancelled job", task_id) != Recorded.STALE:
        logger.info(f"Task {task_id} ({tasks.task_name}) cancelled{' while running' if started_at else ''}.")
        if tasks.workflow:
            await _workflow_step(r, tasks, "cancelled", error="cancelled")


async def _workflow_step(r, tasks, outcome: str, value=None, error: str = "") -> None:
    """Tell the job's workflow that this step is done (and start the next stage when it's the last one)."""
    try:
        await retry.with_retries(lambda _: workflows.step_finished(r, tasks.workflow, outcome, value, error),
                            "advance a workflow", tasks.task_id)
    except Exception as e:
        # The leader's workflow sweep queues a stage's missing steps later.
        logger.error(f"[Workflow] Couldn't record step {tasks.task_id} ({queueing.error_text(e)}).")


async def _check_cancel_requests() -> int:
    """Stop running jobs that someone cancelled (one MGET, only while jobs are running here)."""
    ids = [t for t, ctx in list(run.jobs.items()) if not ctx.cancel.is_set()]
    if not ids:
        return 0
    found = await redis_client.r.mget([cancel_key(t) for t in ids])
    stopped = 0
    for task_id, by in zip(ids, found):
        ctx = run.jobs.get(task_id)
        if by is None or ctx is None:
            continue
        ctx.cancel.set()
        stopped += 1
        logger.info(f"Cancel requested for running task {task_id} (by {by}); stopping it.")
        if ctx.stop is not None:
            ctx.stop()
    return stopped


async def cancel_watcher():
    while True:
        await asyncio.sleep(CANCEL_CHECK)
        try:
            await _check_cancel_requests()
        except Exception as e:
            logger.debug(f"[Cancel] Couldn't check for cancel requests ({e})")


PROGRESS_EVERY = 1.0                   # seconds between two progress writes


async def _flush_progress() -> int:
    """Write the latest progress of running jobs (one script per job, one round trip)."""
    pending = run.progress.take()
    if not pending:
        return 0
    r = redis_client.r
    try:
        async with r.pipeline(transaction=False) as pipe:
            for task_id, (percent, message, at) in pending.items():
                pipe.eval(PROGRESS_SCRIPT, 1, queueing.task_key(task_id), conf.WORKER_ID,
                          "" if percent is None else repr(percent), message or "", repr(at))
            written = sum(int(x or 0) for x in await pipe.execute())
        if written:
            await r.publish(queueing.EVENTS_CHANNEL, "update")
        return written
    except Exception as e:
        # Progress is only informative: never let it disturb the job. Newer values come in a second.
        logger.debug(f"[Progress] Couldn't write progress ({e})")
        return 0


async def _flush_progress_of(task_id: str) -> None:
    pending = run.progress.take_one(task_id)
    if pending is None:
        return
    percent, message, at = pending
    try:
        await redis_client.r.eval(PROGRESS_SCRIPT, 1, queueing.task_key(task_id), conf.WORKER_ID,
                                  "" if percent is None else repr(percent), message or "", repr(at))
    except Exception as e:
        logger.debug(f"[Progress] Couldn't write the last progress of {task_id} ({e})")


async def progress_writer():
    while True:
        await asyncio.sleep(PROGRESS_EVERY)
        await _flush_progress()


def _all_threads_stuck() -> admission.LeaveForOtherWorkers:
    """Every IO thread is stuck in a timed-out task: leave IO jobs for other workers (pausing briefly)."""
    io_pool = state.pools.get("io")
    names = sorted({name for _, name, _ in io_pool.stuck.values()}) if io_pool else []
    if run.say.ready("io_all_stuck", 30):
        logger.error(
            f"[IO pool] All {io_pool.size if io_pool else '?'} IO threads are still running tasks that timed out "
            f"or were cancelled "
            f"({', '.join(names) or 'unknown'}); Python can't stop them. IO jobs are left for other workers until "
            f"one finishes. Give the network calls in these tasks their own timeouts, or restart this worker."
        )
    return admission.LeaveForOtherWorkers(f"Put back by worker {conf.WORKER_ID}: all its IO threads are busy with timed-out or "
                                f"cancelled tasks.", side="back", pause=1.0)


def _pool_for(task_type: str, process_pool, thread_pool):
    """The pool a job runs in: CPU processes for type='cpu' (when there are any), threads otherwise."""
    io = thread_pool if isinstance(thread_pool, IoPool) else _wrap_executor(thread_pool)
    if task_type == "cpu" and process_pool is not None:
        return process_pool if isinstance(process_pool, CpuPool) else _wrap_executor(process_pool)
    return io


def _wrap_executor(executor):
    """Accept a plain concurrent.futures executor (tests, embedding) as a thread pool."""
    if executor is None:
        return None
    pool = state.wrapped.get(id(executor))
    if pool is None or pool.executor is not executor:
        pool = IoPool(getattr(executor, "_max_workers", 4) or 4, executor=executor)
        state.wrapped[id(executor)] = pool
    return pool


async def _stop_async(job: "asyncio.Future", task_id: str, task_name: str, why: str,
                      ctx: Optional[context.Job] = None) -> bool:
    """
    Cancel an async task and wait up to CANCEL_GRACE for it to stop. A task that catches
    asyncio.CancelledError and carries on is left running in the background (its slot is freed and
    its result ignored), so it can't hold the worker. Returns True if it stopped.
    Like an IO thread, code left running keeps its max_concurrency place and holds back its retry.
    """
    job.cancel()
    try:
        done, _ = await asyncio.wait({job}, timeout=conf.CANCEL_GRACE)
    except asyncio.CancelledError:
        done = set()
    if done:
        return True
    run.abandoned_async[task_id] = (task_name, job)
    job.add_done_callback(lambda _: run.abandoned_async.pop(task_id, None))
    if ctx is not None:
        ctx.left_running = job
    logger.warning(f"Task {task_id} ({task_name}) ignored being cancelled ({why}) for {conf.CANCEL_GRACE:g}s: it catches "
                   f"asyncio.CancelledError (a bare `except:`, `except BaseException`, or a retry helper) and keeps "
                   f"going. Its slot is freed and whatever it does from now on is ignored. Re-raise CancelledError "
                   f"in async tasks.")
    return False


async def _run_async(func, args, kwargs, timeout, task_id, task_name, started, ctx=None):
    await started()
    run.running_async[task_id] = task_name
    began = time.monotonic()
    token = context._current.set(ctx)       # the task (and anything it starts) sees its own job
    try:
        job = asyncio.ensure_future(context.acall_task(ctx, func, args, kwargs))
    finally:
        context._current.reset(token)
    try:
        try:
            done, _ = await asyncio.wait({job}, timeout=timeout if timeout and timeout > 0 else None)
        except asyncio.CancelledError:
            # Cancelled (by a user, or the worker stopping): make sure the task really stops.
            await _stop_async(job, task_id, task_name, "a cancel or the worker stopping", ctx)
            raise
        if not done:
            if await _stop_async(job, task_id, task_name, f"its {timeout:g}s timeout", ctx):
                raise TaskTimeoutError(f"Task exceeded {timeout:g}s limit. Execution was cancelled.")
            raise TaskTimeoutError(f"Task exceeded {timeout:g}s limit. It ignored the cancel (it catches "
                                   f"asyncio.CancelledError), so it may still be running; its result is ignored.")
        took = time.monotonic() - began
        if timeout and timeout > 0 and took > timeout + 1:
            # It finished, so it counts; blocking code stopped the timeout from firing.
            logger.warning(f"Task {task_id} ({task_name}) finished after {took:.0f}s, over its {timeout:g}s "
                           f"timeout: it blocked the event loop, so the timeout couldn't fire.")
        if job.cancelled():
            raise asyncio.CancelledError()
        return job.result()
    finally:
        run.running_async.pop(task_id, None)


async def handle_task(task_json, sem, loop, process_pool, thread_pool):
    """Run one popped job and record its outcome. `sem` (the worker's job limit) is released at the end."""
    r = redis_client.r
    tasks = None
    try:
        try:
            tasks = Taskloader.model_validate_json(task_json)
        except Exception as e:
            reason = _validation_summary(e)
            await retry.with_retries(lambda _: dead_letter_invalid(r, task_json, reason, source=conf.processing_key()),
                                "move an invalid job to dead letters")
            return
        run.running[tasks.task_id] = tasks.task_name
        run.jobs[tasks.task_id] = context.Job(tasks.task_id, run.progress.put, task_name=tasks.task_name)
        try:
            await _run(r, tasks, task_json, process_pool, thread_pool)
        finally:
            run.running.pop(tasks.task_id, None)
            run.finishing.discard(tasks.task_id)
            run.rate_go.pop(tasks.task_id, None)
            ctx = run.jobs.pop(tasks.task_id, None)
            if ctx is not None:
                ctx.finished = True                # progress() from code it left running is ignored
            run.progress.drop(tasks.task_id)
            await admission.release_lease(r, tasks.task_id, ctx)
    except asyncio.CancelledError:
        # The shutdown grace period ran out. The job stays in this worker's
        # processing list, and the shutdown puts it back on its queue.
        raise
    except (Exception, SystemExit, KeyboardInterrupt) as e:
        if tasks is not None and not isinstance(e, redis_errors.RedisError):
            # The outcome can't be saved (not a Redis outage): dead-letter it with the reason rather than
            # put it back, which would rerun it on every restart.
            reason = (f"PyTaskQ couldn't save this job's outcome ({queueing.error_text(e)}). "
                      f"It was moved to dead letters instead of being run again.")
            try:
                await _record_failure(r, tasks, task_json, tasks.task_id, queueing.cut_text(reason, 4096), 0)
                logger.error(f"Task {tasks.task_id}: {reason}")
                return
            except Exception:
                pass
        # Redis stayed down through shutdown, or a bug: the job stays listed and is put back later.
        logger.error(f"Could not finish handling a job ({queueing.error_text(e)}). It stays listed under "
                     f"this worker and is put back on its queue within a minute, or when the worker stops.")
    finally:
        recovery.note_released(task_json)
        sem.release()


async def _run(r, tasks, task_json, process_pool, thread_pool) -> None:
    task_id = tasks.task_id
    entry = conf.TASKS.get(tasks.task_name)
    max_retries = int(_resolve(tasks.max_retries, entry, "max_retries", settings.MAX_RETRIES))
    timeout = float(_resolve(tasks.timeout, entry, "timeout", conf.TASK_TIMEOUT))

    parent_ctx = extract_trace_context(getattr(tasks, "trace_carrier", {}))
    with tracer.start_as_current_span(
        f"run {tasks.task_name}",
        context=parent_ctx,
        kind=trace.SpanKind.CONSUMER,
        attributes={
            "task.id": task_id,
            "task.name": tasks.task_name,
            "task.retry_count": tasks.retry_count,
            "task.priority": tasks.priority,
            "worker.id": conf.WORKER_ID,
        },
    ) as span:
        started_at = None

        async def started():
            # Called when the job gets a process/thread, so waiting for a slot doesn't count toward its timeout.
            nonlocal started_at
            await admission.confirm_turn(r, task_id)
            started_at = clock.now()

            async def write(_):
                return Started(int(await r.eval(STARTED_SCRIPT, 3, queueing.task_key(task_id), cancel_key(task_id),
                                        rkey(f"fence:{task_id}"),
                                        "task_id", task_id, "task_name", tasks.task_name,
                                        "status", queueing.PROCESSING, "started_at", repr(started_at),
                                        "worker_id", conf.WORKER_ID, "retry_count", tasks.retry_count,
                                        str(tasks.fence_token))))
            outcome = await retry.with_retries(write, "mark a job as started", task_id)
            if outcome == Started.STALE:
                started_at = None
                raise admission.DropStaleCopy()
            if outcome == Started.CANCELLED:
                started_at = None
                raise JobCancelled()
            logger.info(f"Executing task {task_id} ({tasks.task_name})")

        try:
            if entry is None:
                raise await admission.not_here(r, tasks)
            if tasks.after_timeout and await r.exists(recovery.still_running_key(task_id)):
                raise admission.WaitInDelayedSet(
                    clock.now() + 2.0,
                    "Waiting for its previous attempt to finish: that attempt timed out, but Python can't stop a "
                    "running thread, so its code is still running. This retry starts once it returns.")
            await admission.admit(r, tasks, task_json, entry)
            func = entry["handler"]
            task_type = entry.get("type", "cpu")
            args, kwargs = tasks.args, tasks.kwargs
            if tasks.workflow and tasks.workflow.get("input"):
                # A workflow step gets the previous stage's result first, read from the workflow now.
                previous = await workflows.stage_input(r, tasks.workflow["id"], int(tasks.workflow.get("stage", 0)))
                args = [previous, *args]
            ctx = run.jobs.get(task_id) or context.Job(task_id, run.progress.put, task_name=tasks.task_name)

            if context.is_async_callable(func) or task_type == "async":
                execute = _run_async(func, args, kwargs, timeout, task_id, tasks.task_name, started, ctx)
            else:
                pool = _pool_for(task_type, process_pool, thread_pool)
                if not pool.can_take:
                    raise _all_threads_stuck()
                execute = pool.execute(func, args, kwargs, timeout, started, job=ctx)
            try:
                result = await _stoppable(execute, ctx)
            except PoolBroken as e:     # not the job's fault: leave it for a healthy worker (this one is stopping)
                logger.error(f"Task {task_id} couldn't run: {str(e).rstrip('.')}. Putting it back on its queue.")
                raise admission.LeaveForOtherWorkers(f"Put back: worker {conf.WORKER_ID} couldn't run CPU tasks.") from e

        except admission.Defer as d:
            await d.apply(r, tasks, task_json)
            span.set_attribute("task.status", d.status)
            return

        except JobCancelled:
            await _record_cancelled(r, tasks, task_json, started_at)
            span.set_attribute("task.status", "Cancelled")
            return

        except Exception as e:
            if isinstance(e, TaskTimeoutError):
                await _timed_out(r, tasks, timeout)
            error = queueing.error_text(e)
            span.set_status(trace.StatusCode.ERROR, error[:1000])
            span.record_exception(e)
            _trace_status(span, await _record_failure(r, tasks, task_json, task_id, error, max_retries,
                                                      context.is_permanent(e)))
            return

        _trace_status(span, await _record_success(r, tasks, task_json, result, started_at))


def _trace_status(span, status: str) -> None:
    span.set_attribute("task.status", status)
    if status == "Discarded":
        span.set_attribute("task.discard_reason", "no_longer_held")


async def _timed_out(r, tasks, timeout: float) -> None:
    """
    After a timeout: invalidate this attempt (only the retry's outcome is accepted), and if its code
    is still running (an IO thread, or an async task that ignored the cancel), make the retry wait
    until it stops, so two copies never run at once.
    """
    task_id = tasks.task_id
    new_token = int(await retry.with_retries(
        lambda _: r.eval(TIMEOUT_FENCE_SCRIPT, 1, rkey(f"fence:{task_id}"), str(tasks.fence_token)),
        "record a timeout", task_id))
    if new_token >= 0:
        tasks.fence_token = new_token
    running = getattr(run.jobs.get(task_id), "left_running", None)
    if running is not None and not running.done():
        await recovery.mark_still_running(r, task_id, running, timeout)
        tasks.after_timeout = True


async def _record_success(r, tasks, task_json: str, result, started_at: Optional[float]) -> str:
    """Save a successful attempt's result: "Success", or "Discarded" when it no longer holds the job."""
    task_id = tasks.task_id
    run.finishing.add(task_id)
    await _flush_progress_of(task_id)       # the last progress() before it returned isn't lost
    encoded, dropped = _storable_result(result)
    if tasks.workflow:
        # Kept with the job, so the leader's sweep can pass it on if this worker stops before
        # telling the workflow.
        wf_result = workflows.result_json(result)
        if not settings.MAX_RESULT_BYTES or len(wf_result) <= settings.MAX_RESULT_BYTES:
            await retry.with_retries(lambda _: r.hset(queueing.task_key(task_id), "wf_result", wf_result),
                                "keep a workflow step's result", task_id)
    finished_at = clock.now()
    duration_ms = round((finished_at - (started_at or finished_at)) * 1000, 1)

    async def save(attempt):
        return Recorded(int(await r.eval(
            COMPLETE_SCRIPT, 7,
            conf.processing_key(), rkey(f"fence:{task_id}"), queueing.task_key(task_id),
            rkey(f"worker:{conf.WORKER_ID}"), rkey("stats:completed"), queueing.FINISHED_KEY, cancel_key(task_id),
            task_json, str(tasks.fence_token), "1" if attempt else "0", task_id, encoded,
            repr(finished_at), repr(duration_ms), dropped, int(settings.RESULT_TTL), *queueing.keep_args(),
            tasks.attempt,
        )))

    saved = await retry.with_retries(save, "save a result", task_id)
    if saved == Recorded.STALE:
        logger.warning(f"Task {task_id}: result ignored. This attempt no longer holds the job (it was handed "
                       f"to another worker or dead-lettered while this one ran).")
        return "Discarded"
    if saved == Recorded.CANCELLED:
        logger.info(f"Task {task_id} ({tasks.task_name}) cancelled while running: its code finished before it was "
                    f"stopped, so its result was discarded.")
        if tasks.workflow:
            await _workflow_step(r, tasks, "cancelled", error="cancelled")
        return "Cancelled"

    logger.info(f"Task {task_id} completed successfully.")
    if tasks.workflow:
        await _workflow_step(r, tasks, "ok", result)
    if dropped:
        logger.warning(f"Task {task_id} succeeded but its result wasn't stored: {dropped}")
    # Webhook delivery is a queued job, so it gets retries.
    if tasks.on_success_url:
        webhook = queueing.new_payload(
            "_deliver_webhook",
            [tasks.on_success_url, task_id, tasks.task_name, encoded] + ([dropped] if dropped else []),
            queue=tasks.queue,   # a worker serving this queue certainly has the built-in task
        )
        await retry.with_retries(lambda _: queueing.enqueue(r, webhook, max_bytes=0, oom_ok=True),
                            "queue a webhook", task_id)
        logger.info(f"Enqueued webhook delivery for task {task_id} → {tasks.on_success_url}")
    return "Success"
