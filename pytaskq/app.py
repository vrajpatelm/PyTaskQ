"""
pytaskq.app — the PyTaskQ SDK
==============================

    from pytaskq import PyTaskQ

    queue = PyTaskQ()

    @queue.task                                  # plain decorator works
    def send_welcome_email(user_id): ...

    @queue.task(type="cpu", max_retries=5, timeout=60, priority="high")
    def render_report(report_id, fmt="pdf"): ...

    @queue.task                                  # async def is detected automatically
    async def call_api(url): ...

    @queue.task(cron="*/5 * * * *")              # runs every 5 minutes on the fleet
    def cleanup(): ...

    @queue.task(cron="0 9 * * 1-5", tz="Asia/Kolkata")   # 09:00 India time (default: UTC)
    def morning_digest(): ...

    @queue.task(queue="images", type="cpu")      # only workers serving "images" run it
    def resize(path): ...

    # Enqueue from async code
    await render_report.delay(42, fmt="csv")
    await render_report.delay(42, idempotency_key=f"report-42")   # safe to retry: queued once
    await render_report.apply_async(args=[42], priority="low", countdown=30)

    # …or from plain sync code (scripts, Django/Flask views)
    render_report.delay_sync(42)

    # Inspect results
    await queue.status(task_id)
    await queue.wait(task_id, timeout=30)
"""

from __future__ import annotations

import asyncio
import concurrent.futures
import hashlib
import hmac
import inspect
import json
import os
import logging
import re
import threading
import time
from typing import Any, Callable, Optional, cast

from pytaskq import context
from pytaskq.core import queueing
from pytaskq.core.config import settings
from pytaskq.net import SAFE_OPENER, assert_safe_url

logger = logging.getLogger("pytaskq")

TASK_TYPES = ("cpu", "io", "async")
TASK_NAME_RE = re.compile(r"^[^\W\d][\w.:-]{0,199}$")

# Option names `delay()` treats as queue options rather than task kwargs —
# unless the task function itself declares a parameter with that name.
_DELAY_OPTIONS = ("priority", "queue", "on_success_url", "idempotency_key", "countdown", "task_id")


def _redis():
    """The shared client if the running event loop may use it, else None. Tests replace this."""
    from pytaskq.core import redis_client
    return redis_client.for_this_loop()


async def _call(work: Callable[[Any], Any]) -> Any:
    """
    Run `work(client)`: directly in the loop that owns the shared client, otherwise on the bridge
    loop (one client per process, with the caller's context), so no event loop creates a client.
    """
    client = _redis()
    if client is not None:
        return await work(client)
    return await _bridge.run_async(work)


def _describe_params(func: Callable) -> list[dict]:
    """JSON-able description of the task's parameters (drives dashboard forms)."""
    params: list[dict] = []
    try:
        sig = inspect.signature(func)
    except (TypeError, ValueError):
        return params
    for p in sig.parameters.values():
        if p.kind in (p.VAR_POSITIONAL, p.VAR_KEYWORD):
            params.append({"name": p.name, "kind": "var_positional" if p.kind == p.VAR_POSITIONAL else "var_keyword",
                           "required": False})
            continue
        info: dict[str, Any] = {"name": p.name, "required": p.default is p.empty}
        if p.kind == p.POSITIONAL_ONLY:
            info["kind"] = "positional_only"
        elif p.kind == p.KEYWORD_ONLY:
            info["kind"] = "keyword_only"
        if p.default is not p.empty:
            try:
                json.dumps(p.default)
                info["default"] = p.default
            except (TypeError, ValueError):
                info["default"] = repr(p.default)
        if p.annotation is not p.empty:
            ann = p.annotation
            info["annotation"] = ann if isinstance(ann, str) else getattr(ann, "__name__", str(ann))
        params.append(info)
    return params


_KINDS = {
    "positional_only": inspect.Parameter.POSITIONAL_ONLY,
    "keyword_only": inspect.Parameter.KEYWORD_ONLY,
    "var_positional": inspect.Parameter.VAR_POSITIONAL,
    "var_keyword": inspect.Parameter.VAR_KEYWORD,
}


def argument_error(params: Any, args: list, kwargs: dict) -> Optional[str]:
    """
    Why these arguments can't call a task described by `params` (from the
    registry), or None if they can, or if the description isn't enough to tell.
    Lets the API refuse a bad call at once (422) instead of the job failing
    every retry in a worker.
    """
    if not isinstance(params, list):
        return None
    try:
        sig = inspect.Signature([
            inspect.Parameter(
                p["name"], _KINDS.get(p.get("kind"), inspect.Parameter.POSITIONAL_OR_KEYWORD),
                **({} if p.get("required") or p.get("kind") in ("var_positional", "var_keyword")
                   else {"default": None}),
            )
            for p in params
        ])
    except (KeyError, TypeError, ValueError):
        return None       # a description from an older worker that can't be rebuilt: don't guess
    try:
        sig.bind(*args, **kwargs)
    except TypeError as e:
        return str(e)
    return None


def describe_tasks(tasks: dict[str, dict]) -> dict[str, dict]:
    """JSON-able description of a TASKS registry dict."""
    out = {}
    for task_name, entry in tasks.items():
        fn = entry["handler"]
        doc = inspect.getdoc(fn) or ""
        out[task_name] = {
            "type": entry.get("type", "cpu"),
            "cron": entry.get("cron"),
            "tz": (entry.get("tz") or settings.CRON_TIMEZONE) if entry.get("cron") else None,
            "priority": entry.get("priority", "default"),
            "queue": entry.get("queue") or queueing.DEFAULT_QUEUE,
            "max_retries": entry.get("max_retries") if entry.get("max_retries") is not None else settings.MAX_RETRIES,
            "timeout": entry.get("timeout") if entry.get("timeout") is not None else settings.TASK_TIMEOUT,
            "max_concurrency": entry.get("max_concurrency"),
            "rate_limit": entry.get("rate_limit"),
            "doc": doc.split("\n\n")[0].strip(),
            "params": _describe_params(fn),
            "internal": task_name.startswith("_"),
        }
    return out


class PyTaskQ:
    """A registry of background tasks plus the helpers to enqueue them."""

    def __init__(
        self,
        name: str = "pytaskq",
        *,
        default_priority: str = "default",
        default_queue: str = queueing.DEFAULT_QUEUE,
        max_retries: Optional[int] = None,
        timeout: Optional[float] = None,
        include_builtins: bool = True,
    ):
        if default_priority not in queueing.PRIORITIES:
            raise ValueError(f"default_priority must be one of {queueing.PRIORITIES}")
        self.name = name
        self.default_priority = default_priority
        self.default_queue = queueing.check_queue_name(default_queue)
        self.max_retries = max_retries
        self.timeout = timeout
        self.TASKS: dict[str, dict] = {}
        if include_builtins:
            self.task(name="_deliver_webhook", type="io")(_deliver_webhook)

    # ── registration ─────────────────────────────────────────────────────────
    def task(
        self,
        func: Optional[Callable] = None,
        *,
        name: Optional[str] = None,
        type: Optional[str] = None,
        cron: Optional[str] = None,
        priority: Optional[str] = None,
        queue: Optional[str] = None,
        tz: Optional[str] = None,
        catch_up: Optional[bool] = None,
        overlap: Optional[bool] = None,
        max_retries: Optional[int] = None,
        timeout: Optional[float] = None,
        max_concurrency: Optional[int] = None,
        rate_limit: Optional[str] = None,
    ):
        """
        Register a function as a background task. Usable as `@queue.task` or
        `@queue.task(...)`.

        type        "cpu" (process pool), "io" (thread pool) or "async" (event loop).
                    Defaults to "async" for `async def`, otherwise "cpu".
        cron        Standard 5-field cron expression; the fleet enqueues it on schedule.
        tz          Time zone the cron expression is read in, e.g. "Europe/London"
                    (default: the CRON_TIMEZONE setting, which is UTC).
        catch_up    For cron tasks: after an outage (no worker running when a tick was
                    due), run the latest missed tick once when workers are back
                    (default: the CRON_CATCH_UP setting, True). Missed runs are always logged.
        overlap     For cron tasks: False skips a tick while the previous run is still
                    waiting or running (for syncs and reports that sometimes run long).
                    Default True: every tick runs, and a warning says when runs overlap.
        priority    "high", "default" or "low" within its queue.
        queue       Named queue (default "default", or the app's default_queue). Only
                    workers serving this queue run the task: use it to give a kind of
                    work its own workers (e.g. heavy jobs on a big machine).
        max_retries Attempts after the first failure before dead-lettering (default 3).
        timeout     Seconds before the attempt is abandoned (default TASK_TIMEOUT).
        max_concurrency  At most this many jobs of this task run at once, across every
                    worker (e.g. 2 for a task that logs in to an account that allows two
                    sessions). Extra jobs wait, without using retries.
        rate_limit  At most this many starts per second/minute/hour across every worker,
                    e.g. "10/s", "100/m", "1000/h". Starts are spread evenly ("60/m" =
                    one a second). Extra jobs wait for their turn, without using retries.
        """

        if isinstance(func, str):  # legacy positional form: @queue.task("io")
            type, func = func, None

        def decorator(fn: Callable) -> Callable:
            is_async = context.is_async_callable(fn)       # also behind decorators
            task_type = type or ("async" if is_async else "cpu")
            if task_type not in TASK_TYPES:
                raise ValueError(f"type must be one of {TASK_TYPES}, got {task_type!r}")
            if is_async and task_type != "async":
                fn_name = getattr(fn, "__name__", repr(fn))
                if inspect.iscoroutinefunction(fn):
                    raise ValueError(f"{fn_name} is `async def`; use type='async' (or leave type unset)")
                logger.warning(f"Task {fn_name}: an `async def` behind a decorator, registered with type={task_type!r}. "
                               f"It runs as an async task (on the event loop), which is what its code needs.")
                task_type = "async"
            if task_type == "async" and not is_async:
                raise ValueError(f"{fn.__name__} has type='async' but is not an `async def` function")
            prio = priority or self.default_priority
            if prio not in queueing.PRIORITIES:
                raise ValueError(f"priority must be one of {queueing.PRIORITIES}, got {prio!r}")
            if cron is not None:
                import croniter
                if not croniter.croniter.is_valid(cron):
                    raise ValueError(f"Invalid cron expression for {fn.__name__}: {cron!r}")
            if tz is not None:
                if cron is None:
                    raise ValueError(f"{fn.__name__}: tz= only applies to cron tasks")
                _check_time_zone(tz)
            if catch_up is not None and cron is None:
                raise ValueError(f"{fn.__name__}: catch_up= only applies to cron tasks")
            if overlap is not None and cron is None:
                raise ValueError(f"{fn.__name__}: overlap= only applies to cron tasks")
            task_queue = queueing.check_queue_name(self.default_queue if queue is None else queue)
            if max_retries is not None and max_retries < 0:
                raise ValueError("max_retries must be >= 0")
            if max_concurrency is not None and (isinstance(max_concurrency, bool)
                                                or not isinstance(max_concurrency, int) or max_concurrency < 1):
                raise ValueError(f"{fn.__name__}: max_concurrency must be a whole number >= 1")
            rate_interval = parse_rate_limit(rate_limit) if rate_limit is not None else None

            task_name = name or fn.__name__
            if not isinstance(task_name, str) or not TASK_NAME_RE.match(task_name):
                raise ValueError(f"Task name {task_name!r} isn't valid: use 1–200 letters, digits, '_', '.', ':' or "
                                 f"'-', starting with a letter or '_' (it appears in logs, URLs and Redis keys)")
            if task_name in self.TASKS and self.TASKS[task_name]["handler"] is not fn:
                raise ValueError(f"A task named {task_name!r} is already registered")

            retries = max_retries if max_retries is not None else self.max_retries
            limit = timeout if timeout is not None else self.timeout
            self.TASKS[task_name] = {
                "handler": fn,
                "type": task_type,
                "cron": cron,
                "tz": tz,
                "catch_up": catch_up,
                "overlap": overlap,
                "priority": prio,
                "queue": task_queue,
                "max_retries": retries,
                "timeout": limit,
                "max_concurrency": max_concurrency,
                "rate_limit": rate_limit.strip() if rate_limit else None,
                "rate_interval": rate_interval,
            }
            signature = inspect.signature(fn)
            own_params = set(signature.parameters)

            def _split(kwargs: dict) -> tuple[dict, dict]:
                opts = {k: kwargs.pop(k) for k in _DELAY_OPTIONS if k in kwargs and k not in own_params}
                return kwargs, opts

            def _check_arguments(args, kwargs) -> None:
                # The same check the API does (422): a call that can't work fails now, not in a worker.
                try:
                    signature.bind(*(args or ()), **(kwargs or {}))
                except TypeError as e:
                    raise TypeError(f"{task_name}: {e} (the job wasn't queued)") from None

            def _payload(args, kwargs, priority, queue, on_success_url, task_id):
                _check_arguments(args, kwargs)
                return queueing.new_payload(
                    task_name, args, kwargs,
                    priority=priority or prio,
                    queue=task_queue if queue is None else queue,
                    on_success_url=on_success_url,
                    max_retries=retries,
                    timeout=limit,
                    task_id=task_id,
                )

            async def apply_async(args=None, kwargs=None, *, priority: Optional[str] = None,
                                  queue: Optional[str] = None,
                                  countdown: float = 0, on_success_url: Optional[str] = None,
                                  task_id: Optional[str] = None, idempotency_key: Optional[str] = None) -> dict:
                payload = _payload(args, kwargs, priority, queue, on_success_url, task_id)
                result = await _call(lambda r: queueing.enqueue(r, payload, delay_seconds=countdown,
                                                                  idempotency_key=idempotency_key))
                return cast(dict, result)                # None only for a cron lock

            async def delay(*args, **kwargs) -> dict:
                kwargs, opts = _split(kwargs)
                return await apply_async(args, kwargs, **opts)

            async def schedule(*args, **kwargs) -> dict:
                # `delay_seconds=` is the delay, unless the task has a parameter with that name
                # (then it's the task's, and the delay is `countdown=`, else 60 s).
                delay_seconds = 60.0 if "delay_seconds" in own_params else kwargs.pop("delay_seconds", 60.0)
                kwargs, opts = _split(kwargs)
                opts.setdefault("countdown", delay_seconds)
                return await apply_async(args, kwargs, **opts)

            def delay_sync(*args, **kwargs) -> dict:
                """Enqueue from synchronous code (no running event loop). Takes the same options as delay()."""
                kwargs, opts = _split(kwargs)
                payload = _payload(args, kwargs, opts.get("priority"), opts.get("queue"),
                                   opts.get("on_success_url"), opts.get("task_id"))
                return _run_sync(lambda r: queueing.enqueue(
                    r, payload, delay_seconds=opts.get("countdown") or 0,
                    idempotency_key=opts.get("idempotency_key"),
                ))

            def s(*args, **kwargs):
                """A workflow step that receives the previous stage's result as its first argument."""
                from pytaskq.workflows import Step
                return Step(task_name, args, kwargs)

            def si(*args, **kwargs):
                """A workflow step that doesn't receive the previous stage's result."""
                from pytaskq.workflows import Step
                return Step(task_name, args, kwargs, immutable=True)

            task: Any = fn
            task.s, task.si = s, si
            task.delay = delay
            task.schedule = schedule
            task.apply_async = apply_async
            task.delay_sync = delay_sync
            task.task_name = task_name
            task.queue = task_queue
            return fn

        if func is not None and callable(func):
            return decorator(func)
        return decorator

    # ── introspection ────────────────────────────────────────────────────────
    def specs(self) -> dict[str, dict]:
        """Describe registered tasks (published to Redis for the dashboard)."""
        return describe_tasks(self.TASKS)

    async def publish(self) -> None:
        """Advertise this app's tasks so the dashboard and API can see them."""
        await _call(lambda r: queueing.publish_registry(r, self.specs()))

    # ── results ──────────────────────────────────────────────────────────────
    async def status(self, task_id: str) -> Optional[dict]:
        """Current status hash of a task (None if unknown or expired)."""
        meta = await _call(lambda r: r.hgetall(queueing.task_key(task_id)))
        return queueing.public_view(meta) if meta else None

    async def wait(self, task_id: str, timeout: float = 30, poll_interval: float = 0.25) -> dict:
        """Wait until the task reaches a final state; raises TimeoutError otherwise (LookupError for an unknown id).

        Checks often at first (every 20 ms) and less often as time passes (up to
        `poll_interval`), so a quick job's result comes back quickly without a
        long wait hammering Redis.
        """
        job = context._current.get()
        if job is not None and not job.warned_wait:
            job.warned_wait = True                 # once per job; the flag goes away with the job
            logger.warning(f"Job {job.task_id} is waiting for job {task_id} from inside a job. That holds a worker slot "
                           f"while the other job needs one: when every slot holds a waiting job, nothing moves "
                           f"(they time out, or wait forever). Use a workflow (chain/group) to run jobs one after "
                           f"another, or put the waited-for job on a queue served by other workers.")
        deadline = time.monotonic() + timeout
        delay = min(0.02, poll_interval)
        while True:
            info = await self.status(task_id)
            if info is None:
                # Every queued job has a record: none means a wrong id, or a finished job whose record expired.
                raise LookupError(f"No job with id {task_id!r}: the id is wrong, or the job finished and its "
                                  f"record is gone (RESULT_TTL / FINISHED_JOBS_KEPT).")
            if info.get("status") in queueing.FINAL_STATES:
                return info
            if time.monotonic() >= deadline:
                raise TimeoutError(f"Task {task_id} did not finish within {timeout}s")
            await asyncio.sleep(min(delay, max(0.0, deadline - time.monotonic())))
            delay = min(delay * 1.5, poll_interval)

    async def cancel(self, task_id: str):
        """
        Cancel a job. Returns:

        - "cancelled": it was waiting, and won't run;
        - "stopping": it's running, and its worker stops it within about a second. Its status
          becomes Cancelled, and whatever it does after that is ignored (an IO thread can't be
          stopped, so its code may still run to the end);
        - False: it already finished, or there's no such job.

        Both strings are truthy, so `if await app.cancel(id):` keeps working.
        """
        ok, what = await _call(lambda r: queueing.cancel(r, task_id))
        if not ok:
            return False
        return "stopping" if str(what).lower() in ("stopping", "processing", "running") else "cancelled"

    # ── workflows ────────────────────────────────────────────────────────────
    async def workflow(self, flow, *, name: Optional[str] = None, on_failure: str = "stop",
                       workflow_id: Optional[str] = None, idempotency_key: Optional[str] = None) -> dict:
        """
        Start a workflow: `chain(a.s(), group(b.s(1), b.s(2)), c.s())`. Stages run one
        after another; a group's steps run at the same time. Each step gets the
        previous stage's result first (`.si()` to opt out). See pytaskq.workflows.
        on_failure: "stop" (the workflow is Failed when a step fails for good) or
        "continue" (that step's result is None and the workflow goes on).
        Each step runs on its task's queue and priority unless `.set()` says otherwise.
        idempotency_key: the same key (within IDEMPOTENCY_TTL) returns the first workflow
        with "duplicate": True instead of starting a second one.
        """
        from pytaskq import workflows
        plan = workflows.plan_of(flow)
        workflows.remember_queues(self.TASKS)
        return await _call(lambda r: workflows.start(r, plan, name=name, on_failure=on_failure, registry=self.TASKS,
                                                     workflow_id=workflow_id, idempotency_key=idempotency_key))

    async def workflow_status(self, workflow_id: str) -> Optional[dict]:
        """The workflow and each step's state (None if unknown)."""
        from pytaskq import workflows
        return await _call(lambda r: workflows.status(r, workflow_id))

    async def wait_workflow(self, workflow_id: str, timeout: float = 60, poll_interval: float = 0.5) -> dict:
        """Wait until the workflow finishes (Succeeded, PartlySucceeded, Failed or Cancelled)."""
        from pytaskq import workflows
        deadline = time.monotonic() + timeout
        delay = 0.05
        while True:
            info = await _call(lambda r: workflows.status(r, workflow_id))
            if info is None:
                raise LookupError(f"No workflow with id {workflow_id!r}")
            if info["status"] in workflows.FINAL:
                return info
            if time.monotonic() >= deadline:
                raise TimeoutError(f"Workflow {workflow_id} did not finish within {timeout}s")
            await asyncio.sleep(min(delay, max(0.0, deadline - time.monotonic())))
            delay = min(delay * 1.5, poll_interval)

    async def cancel_workflow(self, workflow_id: str) -> bool:
        """
        Cancel a running or failed workflow: waiting steps won't run, running ones are
        stopped, later stages never start. False if it had already finished.
        """
        from pytaskq import workflows
        before = await _call(lambda r: workflows.cancel(r, workflow_id))
        return before in (workflows.RUNNING, workflows.FAILED)

    async def retry_workflow(self, workflow_id: str) -> int:
        """
        Run a Failed workflow's failed steps again; it carries on when they succeed. Returns
        how many (0 for a workflow that isn't Failed, e.g. one that used on_failure="continue").
        """
        from pytaskq import workflows
        workflows.remember_queues(self.TASKS)
        return await _call(lambda r: workflows.retry_failed(r, workflow_id))

    async def pause_queue(self, queue: str) -> bool:
        """
        Stop workers from starting new jobs from `queue`, at once.
        Running jobs finish; new jobs still queue up. False if it was already paused.
        """
        return await _call(lambda r: queueing.pause_queue(r, queue))

    async def resume_queue(self, queue: str) -> bool:
        """Let workers take jobs from `queue` again. False if it wasn't paused."""
        return await _call(lambda r: queueing.resume_queue(r, queue))

    def __repr__(self) -> str:
        return f"<PyTaskQ {self.name!r} tasks={sorted(self.TASKS)}>"


_RATE_RE = re.compile(r"^\s*(\d+(?:\.\d+)?)\s*/\s*(\d*(?:\.\d+)?)\s*"
                      r"(s|sec|secs|second|seconds|m|min|mins|minute|minutes|h|hr|hour|hours)\s*$", re.I)
_RATE_UNITS = {"s": 1, "m": 60, "h": 3600}


def parse_rate_limit(text: str) -> float:
    """
    Seconds between two starts for a rate limit like "10/s", "100/m", "1000/h"
    or "5/10s" (5 every 10 seconds). Raises ValueError otherwise.
    """
    m = _RATE_RE.match(text) if isinstance(text, str) else None
    if not m:
        raise ValueError(f"rate_limit {text!r} isn't valid: use a count per second, minute or hour, "
                         f"like '10/s', '100/m' or '1000/h'")
    count, every, unit = float(m.group(1)), float(m.group(2) or 1), m.group(3)[0].lower()
    if count <= 0 or every <= 0:
        raise ValueError(f"rate_limit {text!r} must allow at least some jobs")
    return every * _RATE_UNITS[unit] / count


def _check_time_zone(name: str) -> None:
    if not isinstance(name, str) or not name.strip():
        raise ValueError("tz must be a time zone name such as 'UTC' or 'Europe/London'")
    if name.strip().upper() == "UTC":
        return
    try:
        from zoneinfo import ZoneInfo
        ZoneInfo(name.strip())
    except Exception:
        raise ValueError(f"Unknown time zone {name!r}. Use a name like 'UTC', 'Europe/London' "
                         f"or 'Asia/Kolkata'.") from None


class _SyncBridge:
    """
    One background event loop per process for delay_sync(), with its own connection pool that
    stays open: a sync enqueue costs one round trip, not a new connection and event loop each time.
    """

    def __init__(self):
        self._lock = threading.Lock()
        self._loop: Optional[asyncio.AbstractEventLoop] = None
        self._thread: Optional[threading.Thread] = None
        self._pid = 0
        self._clients: dict = {}

    def _ensure(self) -> asyncio.AbstractEventLoop:
        with self._lock:
            if self._pid != os.getpid() or self._loop is None or self._thread is None or not self._thread.is_alive():
                self._loop, self._clients, self._pid = asyncio.new_event_loop(), {}, os.getpid()
                self._thread = threading.Thread(target=self._loop.run_forever, name="pytaskq-sync", daemon=True)
                self._thread.start()
            return self._loop

    def submit(self, coro_factory) -> "concurrent.futures.Future":
        """
        Run `coro_factory(client)` on the bridge loop. It starts in the caller's context
        (call_soon_threadsafe copies it), so contextvars such as the current trace span carry over.
        """
        loop = self._ensure()

        async def go():
            return await coro_factory(self._client_here())
        return asyncio.run_coroutine_threadsafe(go(), loop)

    def run(self, coro_factory):
        """Run `coro_factory(client)` on the bridge loop and wait for it (sync callers)."""
        if threading.current_thread() is self._thread:
            raise RuntimeError("delay_sync() can't be called from inside PyTaskQ's own event loop")
        return self.submit(coro_factory).result()

    async def run_async(self, coro_factory):
        """Run `coro_factory(client)` on the bridge loop and await it (another event loop)."""
        if threading.current_thread() is self._thread:
            return await coro_factory(self._client_here())
        return await asyncio.wrap_future(self.submit(coro_factory))

    def _client_here(self):
        """The bridge loop's client (one per settings, kept open). Call only on the bridge loop."""
        from pytaskq.core import redis_client
        key = (redis_client.make_client, settings.REDIS_URL, settings.REDIS_SENTINELS, settings.REDIS_HOST,
               settings.REDIS_PORT, settings.REDIS_DB, settings.REDIS_PASSWORD)
        client = self._clients.get(key)
        if client is None:
            client = self._clients[key] = redis_client.make_client()
        return client


_bridge = _SyncBridge()


def _run_sync(coro_factory):
    try:
        asyncio.get_running_loop()
    except RuntimeError:
        pass
    else:
        raise RuntimeError("delay_sync() was called inside a running event loop; use `await task.delay(...)` instead")
    return _bridge.run(coro_factory)


# ── Built-in task: webhook delivery ─────────────────────────────────────────────
# Queued by the worker after a task with `on_success_url` succeeds, so it gets retries and the DLQ.
def _deliver_webhook(url: str, task_id: str, task_name: str, result: str, result_dropped: str = ""):
    """Deliver a signed POST to a task's on_success_url."""
    assert_safe_url(url)

    body = {
        "event": "task.success",
        "task_id": task_id,
        "task_name": task_name,
        "result": result,
    }
    if result_dropped:
        body["result_dropped"] = result_dropped   # the result was over MAX_RESULT_BYTES
    payload = json.dumps(body).encode("utf-8")

    # Optional HMAC-SHA256 signing if WEBHOOK_SECRET is set
    secret = os.environ.get("WEBHOOK_SECRET", "")
    signature = hmac.new(secret.encode(), payload, hashlib.sha256).hexdigest() if secret else "unsigned"

    import urllib.request
    req = urllib.request.Request(
        url,
        data=payload,
        headers={
            "Content-Type": "application/json",
            "User-Agent": "PyTaskQ-Webhook/1.0",
            "X-PyTaskQ-Signature": f"sha256={signature}",
            "X-PyTaskQ-Task-ID": task_id,
        },
        method="POST",
    )
    with SAFE_OPENER.open(req, timeout=10) as resp:
        status = resp.status
        if status < 200 or status >= 300:
            raise RuntimeError(f"Webhook delivery failed: target returned HTTP {status}")
    return {"delivered_to": url, "status_code": status}
