"""
One attempt at a job: run its code and hand back a finished outcome.

Task code runs in three places: a CPU process, an IO thread, or the event loop. `run()` picks the place,
runs the code with its timeout and cancel requests, and turns whatever it did into an `Outcome`: how it
ended, the result as it will be stored, or the error as text and whether a retry can help. The runner only
saves the outcome; it never touches what the task returned or raised.

Nothing here reads or writes Redis.
"""
from __future__ import annotations

import asyncio
import enum
import logging
import time
from dataclasses import dataclass
from typing import Any, Awaitable, Callable, Optional, Protocol

from pytaskq import context, packing
from pytaskq.core.config import settings
from pytaskq.pools import CpuPool, IoPool, PoolBroken, TaskTimeoutError
from pytaskq.worker import conf, state
from pytaskq.worker.state import run as worker_run

logger = logging.getLogger("worker")


class Ended(enum.Enum):
    SUCCEEDED = "succeeded"
    FAILED = "failed"            # the task raised, or its CPU process died
    TIMED_OUT = "timed out"
    CANCELLED = "cancelled"      # someone cancelled the job, before or while it ran


@dataclass(frozen=True)
class Outcome:
    """How an attempt ended, ready to save."""
    ended: Ended
    result: str = ""                                    # succeeded: as stored ("" when it was dropped)
    dropped: str = ""                                   # succeeded: why the result isn't stored, or ""
    next_input: Optional[str] = None                    # succeeded, workflow steps: the result for the next stage
    error: str = ""                                     # failed or timed out: "Type: message"
    permanent: bool = False                             # failed: retrying can't help
    error_type: str = ""                                # failed or timed out, for the trace
    traceback: str = ""                                 # the same
    left_running: Optional[asyncio.Future] = None       # timed out: its code, when it couldn't be stopped


class MustNotRun(Exception):
    """Raised by `started()` when the job must not run after all: `run()` lets it through as it is."""


class AllThreadsStuck(Exception):
    """Every IO thread is still running code that timed out or was cancelled."""


class JobCancelled(Exception):
    """Someone cancelled the job: before it started (raised by `started()`) or while it ran."""


async def run(entry: dict, args, kwargs, timeout: float, started: Callable[[], Awaitable[None]], job: context.Job,
              *, cpu=None, io=None, workflow_step: bool = False) -> Outcome:
    """
    Run a task's code once. `entry` is its registration; `started()` is awaited once the job has its
    process or thread, right before its code is called, so waiting for one doesn't use up the timeout.

    Raises only when the code didn't get to run and that isn't the job's fault: MustNotRun (from
    `started()`), AllThreadsStuck or PoolBroken. Being cancelled itself (the worker is stopping) stops the
    job's code and raises CancelledError.
    """
    func = entry["handler"]
    place = _place_for(func, entry.get("type", "cpu"), cpu, io)
    if not place.can_take:
        raise AllThreadsStuck()
    packed = packing.Packed(func, max(0, int(settings.MAX_RESULT_BYTES or 0)), workflow_step)
    try:
        did = await _stoppable(place.execute(packed, args, kwargs, timeout, started, job=job), job)
    except (MustNotRun, PoolBroken):
        raise
    except JobCancelled:
        return Outcome(Ended.CANCELLED)
    except Exception as e:                  # its place: a timeout, a dead process, a job that can't be sent to it
        return failed(e, job)
    if isinstance(did, packing.Raised):
        return Outcome(Ended.FAILED, error=did.error, permanent=did.permanent, error_type=did.type_name,
                       traceback=did.traceback)
    if did.changed:
        _warn_changed(job, did.changed)
    return Outcome(Ended.SUCCEEDED, result=did.result, dropped=did.dropped, next_input=did.next_input)


def failed(exc: Exception, job: Optional[context.Job] = None) -> Outcome:
    """The outcome when PyTaskQ's own code raised `exc`: running the job, or preparing to."""
    timed_out = isinstance(exc, TaskTimeoutError)
    what = packing.raised(exc)
    return Outcome(Ended.TIMED_OUT if timed_out else Ended.FAILED, error=what.error, permanent=what.permanent,
                   error_type=what.type_name, traceback=what.traceback,
                   left_running=getattr(job, "left_running", None) if timed_out else None)


def _warn_changed(job: context.Job, changed) -> None:
    what = {"nan": "NaN or Infinity, which JSON can't hold: stored as null",
            "text": "values JSON can't hold (a set, bytes, an object…): stored as their text"}
    logger.warning(f"The result of {job.task_name} ({job.task_id}) contained {'; and '.join(what[c] for c in changed)}. "
                   f"Return plain JSON types (dict, list, str, int, float, bool, None) to keep it exact.")


async def _stoppable(execute, job: context.Job):
    """
    Run a job so a cancel request can stop it: an async task is cancelled, a CPU process is
    replaced, an IO thread is left to finish (its `cancelled()` returns True) and its result ignored.
    """
    running = asyncio.ensure_future(execute)
    job.stop = running.cancel
    if job.cancel.is_set():
        running.cancel()
    try:
        await asyncio.wait({running})
    except asyncio.CancelledError:      # the worker is stopping: the job goes back on its queue
        running.cancel()
        await asyncio.gather(running, return_exceptions=True)
        raise
    finally:
        job.stop = None
    if job.cancel.is_set():
        # Asked to stop: whatever it returned or raised afterwards is ignored (an async task that
        # swallowed the cancel, or an IO thread that ran to its end), so `cancel()` keeps its word.
        if not running.cancelled():
            running.exception()             # retrieved, so asyncio doesn't log it
        raise JobCancelled()
    if running.cancelled():
        raise RuntimeError("The task was cancelled from inside (asyncio.CancelledError).")
    return running.result()


# ─────────────────────────────────────────────────────────────────────────────
# The three places
# ─────────────────────────────────────────────────────────────────────────────

class Place(Protocol):
    """Somewhere task code runs: CpuPool, IoPool (pytaskq.pools) or OnTheLoop."""

    @property
    def can_take(self) -> bool: ...

    async def execute(self, func: packing.Packed, args, kwargs, timeout: float,
                      started: Callable[[], Awaitable[None]], job=None) -> Any: ...


def _place_for(func, task_type: str, cpu, io) -> Place:
    """`async def` tasks run on the loop, type="cpu" in a process (when there are any), the rest in threads."""
    if context.is_async_callable(func) or task_type == "async":
        return ON_THE_LOOP
    if task_type == "cpu" and cpu is not None:
        return cpu if isinstance(cpu, CpuPool) else _wrap_executor(cpu)
    return io if isinstance(io, IoPool) else _wrap_executor(io)


def _wrap_executor(executor) -> IoPool:
    """Accept a plain concurrent.futures executor (tests, embedding) as a thread pool."""
    pool = state.wrapped.get(id(executor))
    if pool is None or pool.executor is not executor:
        pool = IoPool(getattr(executor, "_max_workers", 4) or 4, executor=executor)
        state.wrapped[id(executor)] = pool
    return pool


class OnTheLoop:
    """Runs `async def` tasks on the worker's event loop, and packs what they did in a thread."""

    can_take = True

    async def execute(self, func: packing.Packed, args, kwargs, timeout: float,
                      started: Callable[[], Awaitable[None]], job=None) -> Any:
        task_id, task_name = job.task_id, job.task_name
        await started()
        worker_run.running_async[task_id] = task_name
        began = time.monotonic()
        token = context._current.set(job)       # the task (and anything it starts) sees its own job
        try:
            running = asyncio.ensure_future(context.acall_task(job, func.func, args, kwargs))
        finally:
            context._current.reset(token)
        try:
            try:
                done, _ = await asyncio.wait({running}, timeout=timeout if timeout and timeout > 0 else None)
            except asyncio.CancelledError:
                # Cancelled (by a user, or the worker stopping): make sure the task really stops.
                await self._stop(running, job, "a cancel or the worker stopping")
                raise
            if not done:
                if await self._stop(running, job, f"its {timeout:g}s timeout"):
                    raise TaskTimeoutError(f"Task exceeded {timeout:g}s limit. Execution was cancelled.")
                raise TaskTimeoutError(f"Task exceeded {timeout:g}s limit. It ignored the cancel (it catches "
                                       f"asyncio.CancelledError), so it may still be running; its result is ignored.")
            took = time.monotonic() - began
            if timeout and timeout > 0 and took > timeout + 1:
                # It finished, so it counts; blocking code stopped the timeout from firing.
                logger.warning(f"Task {task_id} ({task_name}) finished after {took:.0f}s, over its {timeout:g}s "
                               f"timeout: it blocked the event loop, so the timeout couldn't fire.")
            if running.cancelled():
                raise asyncio.CancelledError()
            try:
                value = running.result()
            except BaseException as e:
                return await packing.off_the_loop(packing.raised, e)
        finally:
            worker_run.running_async.pop(task_id, None)
        if packing.is_small(value):
            return func.returned(value)
        return await packing.off_the_loop(func.returned, value)

    @staticmethod
    async def _stop(running: asyncio.Future, job: context.Job, why: str) -> bool:
        """
        Cancel an async task and wait up to CANCEL_GRACE for it to stop. A task that catches
        asyncio.CancelledError and carries on is left running in the background (its slot is freed and
        its result ignored), so it can't hold the worker. Returns True if it stopped.
        Like an IO thread, code left running keeps its max_concurrency place and holds back its retry.
        """
        running.cancel()
        try:
            done, _ = await asyncio.wait({running}, timeout=conf.CANCEL_GRACE)
        except asyncio.CancelledError:
            done = set()
        if done:
            return True
        task_id, task_name = job.task_id, job.task_name
        worker_run.abandoned_async[task_id] = (task_name, running)
        running.add_done_callback(lambda _: worker_run.abandoned_async.pop(task_id, None))
        job.left_running = running
        logger.warning(f"Task {task_id} ({task_name}) ignored being cancelled ({why}) for {conf.CANCEL_GRACE:g}s: it "
                       f"catches asyncio.CancelledError (a bare `except:`, `except BaseException`, or a retry helper) "
                       f"and keeps going. Its slot is freed and whatever it does from now on is ignored. Re-raise "
                       f"CancelledError in async tasks.")
        return False


ON_THE_LOOP = OnTheLoop()
