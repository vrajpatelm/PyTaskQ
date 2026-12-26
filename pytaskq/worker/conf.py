"""
This worker's configuration: its tasks, queues, name and limits. Set once per process (the CLI, tests);
every module reads it at call time (`conf.X`), so a changed value applies everywhere.
"""
from __future__ import annotations

import logging
import os
import re
import socket
import uuid
from datetime import timezone
from typing import Optional

from pytaskq.app import _deliver_webhook
from pytaskq.core import queueing
from pytaskq.core.config import settings
from pytaskq.core.keys import k as rkey

logger = logging.getLogger("worker")


TASKS: dict[str, dict] = {}


APP_NAME = ""


QUEUES: list[str] = []          # the queues this worker serves (set at startup)


QUEUES_OVERRIDE = ""            # `pytaskq worker --queues a,b` (else WORKER_QUEUES, else its tasks' queues)


NAME_OVERRIDE = ""              # `pytaskq worker --name x` (else WORKER_NAME, else a random id)


HAND_BACK_FOR = float(settings.UNKNOWN_TASK_WAIT)   # seconds a job waits for a worker that has its task


WORKERS_KEY = rkey("pytaskq:workers")  # SET of every worker id that may own a processing_queue


def set_tasks(tasks_dict, app_name: str = ""):
    """Register the tasks this worker may execute (called by the CLI)."""
    global APP_NAME
    TASKS.update(tasks_dict)
    if "_deliver_webhook" not in TASKS:
        # Webhooks must work for every app, even one built from a plain dict.
        TASKS["_deliver_webhook"] = {"handler": _deliver_webhook, "type": "io"}
    if app_name:
        APP_NAME = app_name


HOSTNAME = socket.gethostname()


BOOT_ID = uuid.uuid4().hex          # this run of this worker process


WORKER_ID = f"{HOSTNAME}-{os.getpid()}-{uuid.uuid4().hex[:6]}"


TASK_TIMEOUT = float(os.getenv("TASK_TIMEOUT", str(settings.TASK_TIMEOUT)))


HEARTBEAT_TTL = max(3, int(settings.WORKER_HEARTBEAT_TTL))


SHUTDOWN_GRACE = float(settings.WORKER_SHUTDOWN_GRACE)


LOOP_BLOCKED_WARN = 5           # seconds the event loop may be blocked before the watchdog warns


def _env_count(name: str, default: str) -> int:
    """A count from the environment; a clear error (not a traceback later) for a value that can't work."""
    raw = os.getenv(name, default).strip() or default
    try:
        value = int(raw)
    except ValueError:
        raise SystemExit(f"{name} must be a whole number, got {raw!r}.") from None
    if value < 0:
        raise SystemExit(f"{name} can't be negative (got {value}); 0 means \"choose for me\".")
    return value


TOTAL_CORES = os.cpu_count() or 1


_RESERVED_CORES = _env_count("WORKER_RESERVED_CORES", "1")


CPU_WORKERS = _env_count("WORKER_CPU_WORKERS", "0") or max(1, TOTAL_CORES - _RESERVED_CORES)


IO_WORKERS = _env_count("WORKER_IO_WORKERS", "0") or max(4, TOTAL_CORES * 4)


MAX_RECOVERIES = int(settings.MAX_RECOVERIES)


CANCEL_GRACE = float(settings.CANCEL_GRACE)


LOOP_BLOCK_GIVE_UP = float(settings.LOOP_BLOCK_GIVE_UP)


EXIT_WHEN_STUCK = False         # the CLI sets this: exit without waiting for task code that won't stop


CONCURRENCY = CPU_WORKERS + IO_WORKERS


def resolve_queues(explicit: str = "") -> list[str]:
    """
    The queues this worker serves, in order.

    `--queues` / WORKER_QUEUES when given; otherwise every queue one of this
    worker's own tasks lives on (so it never takes jobs it can't run), or just
    "default" for an app without tasks.
    """
    raw = explicit or settings.WORKER_QUEUES
    if raw.strip():
        names = [queueing.check_queue_name(n.strip()) for n in raw.split(",") if n.strip()]
    else:
        names = sorted({(entry.get("queue") or queueing.DEFAULT_QUEUE)
                        for name, entry in TASKS.items() if not name.startswith("_")},
                       key=lambda n: (n != queueing.DEFAULT_QUEUE, n)) or [queueing.DEFAULT_QUEUE]
    return list(dict.fromkeys(names))


def priority_schedule(setting: Optional[str] = None) -> list[str]:
    """
    Which priority each pop prefers, in turn: the PRIORITY_WEIGHTS cycle.

    "6,3,1" (the default) gives a cycle of 10 where 6 pops prefer high, 3
    default and 1 low, spread out (smooth weighted round-robin:
    high, default, high, low, high, default, high, high, default, high…).
    A pop whose preferred priority is empty takes the next one. "strict" always
    prefers high, which can starve default and low.
    """
    raw = (settings.PRIORITY_WEIGHTS if setting is None else setting).strip().lower()
    if raw == "strict":
        return ["high"]
    try:
        weights = [int(x) for x in raw.split(",")]
    except ValueError:
        weights = []
    if len(weights) != 3 or any(w < 0 for w in weights) or sum(weights) == 0 or sum(weights) > 1000:
        raise SystemExit(f"PRIORITY_WEIGHTS={raw!r} isn't valid: use three whole numbers for high,default,low "
                         f"(like 6,3,1), or 'strict' to always take high-priority jobs first.")
    current = [0, 0, 0]
    cycle = []
    for _ in range(sum(weights)):
        current = [c + w for c, w in zip(current, weights)]
        best = max(range(3), key=lambda i: current[i])
        current[best] -= sum(weights)
        cycle.append(queueing.PRIORITIES[best])
    return cycle


SCHEDULE: list[str] = []


def _rotation(queues: list[str], turn: int) -> tuple[str, list[str]]:
    """
    The priority this pop prefers, and the queues in the order to try. Queues rotate separately
    for each priority (counting the pops that preferred it), so every queue gets the first pick
    of every priority in turn, whatever the number of queues.
    """
    global SCHEDULE
    if not SCHEDULE:
        SCHEDULE = priority_schedule()
    size = len(SCHEDULE)
    pos = turn % size
    first = SCHEDULE[pos]
    times = (turn // size) * SCHEDULE.count(first) + SCHEDULE[:pos].count(first)
    start = (times + queueing.PRIORITIES.index(first)) % len(queues)   # offset per priority: queues alternate
    return first, queues[start:] + queues[:start]


def pop_keys(queues: list[str], turn: int = 0) -> list[str]:
    """
    The lists to pop from, in order.

    The preferred priority comes from the PRIORITY_WEIGHTS cycle; after it, the
    others in the usual order (high, default, low). Within one priority the
    starting queue rotates, so a busy queue can't starve the others.
    """
    if not queues:
        return []
    first, rotated = _rotation(queues, turn)
    order = [first] + [p for p in queueing.PRIORITIES if p != first]
    return [queueing.queue_key(p, q) for p in order for q in rotated]


POP_BATCH = 8                   # at most this many jobs taken in one round trip (when that many slots are free)


def pop_many_call(queues: list[str], turn: int, count: int) -> list:
    """Arguments for PRIORITY_POP_MANY_SCRIPT: numkeys, keys…, count, names…."""
    keys = pop_keys(queues, turn)
    if not keys:
        return [1, processing_key(), count]
    _, rotated = _rotation(queues, turn)
    names = rotated * (len(keys) // len(rotated))      # pop_keys lists each priority over `rotated`
    return [len(keys) + 2, processing_key(), *keys, queueing.PAUSED_KEY, count, *names]


def cron_zone(name: Optional[str]):
    """A tzinfo for a cron time zone name ("UTC" works even without a time zone database)."""
    if not name or name.strip().upper() == "UTC":
        return timezone.utc
    from zoneinfo import ZoneInfo
    return ZoneInfo(name.strip())


WORKER_NAME_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._@:-]{0,99}$")


def worker_name(raw: str) -> str:
    """A WORKER_NAME with "{hostname}" filled in, checked."""
    name = raw.replace("{hostname}", HOSTNAME).strip()
    if not WORKER_NAME_RE.match(name):
        raise SystemExit(f"WORKER_NAME {raw!r} isn't valid: use up to 100 letters, digits, '.', '_', '-', '@' or ':' "
                         f"(\"{{hostname}}\" is replaced by this machine's name).")
    return name


def processing_key(worker_id: Optional[str] = None) -> str:
    return rkey(f"processing_queue:{worker_id or WORKER_ID}")


def priority_of(payload: dict) -> str:
    p = payload.get("priority") if isinstance(payload, dict) else None
    return p if p in queueing.PRIORITIES else "default"


def as_int(value, default: int = 0) -> int:
    try:
        return int(value)
    except (TypeError, ValueError):
        return default


def check_cron_zones() -> None:
    """Fail at startup (not silently every 10 s) when a cron time zone doesn't exist."""
    names = {settings.CRON_TIMEZONE} | {e.get("tz") for e in TASKS.values() if e.get("cron") and e.get("tz")}
    for name in names:
        try:
            cron_zone(name)
        except Exception:
            raise SystemExit(f"Unknown time zone {name!r} for cron schedules. Use a name like 'UTC', "
                             f"'Europe/London' or 'Asia/Kolkata' (CRON_TIMEZONE or the task's tz=).") from None
