"""
pytaskq.worker — the task-executing process
============================================

Start one (or many, on many machines) with:

    pytaskq worker --app myproject.tasks:queue

Each worker serves a set of named queues (its tasks' queues, or `--queues a,b`).
It pops jobs by weighted priority (PRIORITY_WEIGHTS), runs them in a process
pool (type="cpu"), a thread pool (type="io") or on the event loop (async def),
and records the outcome in Redis. Background loops on the elected leader handle
cron, delayed jobs and recovery from crashed workers.

How a job is kept safe:
  * A popped job stays in this worker's `processing_queue` until its outcome is
    written; the outcome and the removal are one Lua script. If Redis is down
    then, the outcome is kept in memory and retried.
  * The heartbeat runs in its own thread with its own connection, so a blocked
    event loop doesn't make a healthy worker look dead.
  * Times compared across machines use Redis's clock.

The modules:
  conf       this worker's configuration (tasks, queues, name, limits)
  state      the run's state, in one object (`run`)
  lifecycle  start, the main loop that takes jobs, stop
  runner     one job, from popped to its recorded outcome
  attempt    running a job's code once, wherever it runs, and what came of it
  admission  whether a job may start now (rate_limit, max_concurrency…); Defer when not
  recovery   putting jobs back on their queues
  heartbeat  the heartbeat thread and its watchdogs
  leader     leader election, cron, delayed jobs, dead-worker recovery
  retry      retrying outcome writes until Redis answers
"""
import logging

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] [%(processName)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)

from pytaskq.core import (
    redis_client,  # noqa: E402,F401  (tests patch worker.redis_client.r)
)
from pytaskq.worker import (  # noqa: E402,F401  # noqa: E402,F401
    admission,
    attempt,
    conf,
    heartbeat,
    leader,
    lifecycle,
    recovery,
    retry,
    runner,
    state,
)
from pytaskq.worker.attempt import JobCancelled  # noqa: E402,F401
from pytaskq.worker.conf import (  # noqa: E402,F401  (the worker's public functions)
    check_cron_zones,
    cron_zone,
    pop_keys,
    pop_many_call,
    priority_schedule,
    resolve_queues,
    set_tasks,
    worker_name,
)
from pytaskq.worker.lifecycle import consumer_task  # noqa: E402,F401
from pytaskq.worker.runner import (  # noqa: E402,F401
    UnknownTaskError,
    handle_task,
)
from pytaskq.worker.state import run  # noqa: E402,F401
from pytaskq.worker_scripts import (  # noqa: E402,F401  (worker.X_SCRIPT)
    ADOPT_SCRIPT,
    CANCELLED_RUN_SCRIPT,
    COMPLETE_SCRIPT,
    FAIL_SCRIPT,
    FENCE_SCRIPT,
    FORGET_WORKER_SCRIPT,
    HAND_BACK_SCRIPT,
    HEARTBEAT_SCRIPT,
    INVALID_SCRIPT,
    LEADER_RELEASE_SCRIPT,
    LEADER_SCRIPT,
    LEASE_SCRIPT,
    PRIORITY_POP_MANY_SCRIPT,
    PROGRESS_SCRIPT,
    PROMOTE_SCRIPT,
    PUT_BACK_SCRIPT,
    RATE_SCRIPT,
    RELEASE_SCRIPT,
    STARTED_SCRIPT,
    TIMEOUT_FENCE_SCRIPT,
    WAIT_FOR_LEASE_SCRIPT,
    PutBack,
    Recorded,
    Started,
)
# Importable from pytaskq.worker before it became a package; kept so existing imports keep working.
from pytaskq.pools import CpuPool, IoPool, PoolBroken, ProcessCrashed, TaskTimeoutError  # noqa: E402,F401
from pytaskq.schemas.requests import Taskloader, Taskresult  # noqa: E402,F401
from pytaskq.tracing import extract_trace_context, init_tracer, inject_trace_context  # noqa: E402,F401
