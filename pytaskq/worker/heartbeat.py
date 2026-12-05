"""
The heartbeat (its own thread and connection, so a blocked event loop doesn't make a healthy worker look
dead) and the watchdogs it runs: a blocked or frozen event loop, hung Redis connections.
"""
from __future__ import annotations

import asyncio
import logging
import os
import threading
import time
from typing import Optional

from pytaskq.core import clock, fleet, queueing, redis_client, redis_health
from pytaskq.core.keys import k as rkey
from pytaskq.core.throttle import Throttle
from pytaskq.worker import admission, conf, state
from pytaskq.worker.state import run
from pytaskq.worker_scripts import (
    HEARTBEAT_SCRIPT,
)

logger = logging.getLogger("worker")


def worker_info() -> dict:
    return {
        "worker_id": conf.WORKER_ID,
        "hostname": conf.HOSTNAME,
        "pid": os.getpid(),
        "boot_id": conf.BOOT_ID,
        "app": conf.APP_NAME,
        "cpu_workers": conf.CPU_WORKERS,
        "io_workers": conf.IO_WORKERS,
        "tasks": len([t for t in conf.TASKS if not t.startswith("_")]),
        "queues": ",".join(conf.QUEUES),
        "heartbeat_ttl": conf.HEARTBEAT_TTL,
        **fleet.advertised(),                 # version + shared settings, compared by the dashboard
    }


def _health() -> dict:
    """Live numbers for the dashboard (read from the heartbeat thread; plain reads are safe)."""
    io_pool, cpu_pool = state.pools.get("io"), state.pools.get("cpu")
    return {
        "active": len(run.active_tasks),
        "queues": ",".join(conf.QUEUES),
        "stuck_io": len(io_pool.stuck) if io_pool is not None else 0,
        "cpu_restarts": cpu_pool.restarts if cpu_pool is not None else 0,
    }


class Heartbeat(threading.Thread):
    """
    Tells Redis "this worker is alive" every HEARTBEAT_TTL/3 seconds, from its own thread and
    connection, so a blocked event loop doesn't make the worker look dead. Also warns when the
    event loop is blocked, naming the task.
    """

    def __init__(self):
        super().__init__(name="pytaskq-heartbeat", daemon=True)
        self.stop_event = threading.Event()
        self._client = None
        self._say = Throttle()
        self.gave_up = False
        self.blocked_for = 0.0
        self.claiming = True              # the first beat takes the name over from `_claim_from`
        self.loop_blocked = 0.0           # seconds the event loop hasn't ticked while this thread was running
        self._seen_tick: Optional[float] = None

    def _redis(self):
        if self._client is None:
            self._client = redis_client.make_sync_client()
        return self._client

    def beat(self) -> None:
        """Send one heartbeat. `run.beats_ok_since` says since when they've all worked (None: the last failed)."""
        try:
            self._beat()
        except Exception:
            run.beats_ok_since = None
            raise
        if run.beats_ok_since is None:
            run.beats_ok_since = time.monotonic()

    def _beat(self) -> None:
        c = self._redis()
        clock.update(c.time())
        now = clock.now()
        self.blocked_for = self.loop_blocked
        info = {**worker_info(), **_health(), "last_seen": now, "started_at": run.started_at or now,
                "loop_blocked_seconds": round(self.blocked_for) if self.blocked_for >= conf.LOOP_BLOCKED_WARN else 0}
        fields = [str(x) for kv in info.items() for x in kv]
        mine = c.eval(HEARTBEAT_SCRIPT, 4, rkey("active_workers"), rkey(f"worker:{conf.WORKER_ID}"), conf.WORKERS_KEY,
                      queueing.QUEUES_KEY, conf.WORKER_ID, repr(now + conf.HEARTBEAT_TTL), conf.HEARTBEAT_TTL * 4,
                      f"from:{run.claim_from or ''}" if self.claiming else "", len(conf.QUEUES), *conf.QUEUES, *fields)
        if not int(mine):
            self.name_taken()
            return
        self.claiming = False
        admission.renew_leases(c, now)

    def name_taken(self) -> None:
        """Another process took this worker's name while this one was frozen: leave without touching its jobs."""
        if run.name_lost:
            return
        run.name_lost = True
        run.exit_code = 1
        self.stop_event.set()
        logger.critical(f"[Heartbeat] Another worker took the name {conf.WORKER_ID!r} while this one was paused or frozen "
                        f"(longer than WORKER_HEARTBEAT_TTL={conf.HEARTBEAT_TTL}s). Stopping now (exit code 1) without "
                        f"touching the jobs listed under that name: they belong to the other worker.")
        if run.event_loop is not None:
            run.event_loop.call_soon_threadsafe(_stop_now)

    def _redis_watchdog(self) -> bool:
        """
        False when the event loop's Redis connections hang while this thread reaches Redis.
        First reopen them; if that fails, stop heartbeating and stop the worker (exit code 1).
        """
        stalled = time.monotonic() - run.redis_ok_at
        if stalled < REDIS_STALL or time.monotonic() - run.loop_tick > conf.LOOP_BLOCKED_WARN or run.event_loop is None:
            return True
        if stalled < REDIS_STALL * 3:
            if self._say.ready("redis_stall", 30):
                logger.error(f"[Watchdog] No answer from Redis on the event loop's connections for {stalled:.0f}s, "
                             f"while the heartbeat's own connection works. Reopening them.")
                run.event_loop.call_soon_threadsafe(reopen_connections)
            return True
        if not self.gave_up:
            self.gave_up = True
            logger.critical(f"[Watchdog] Still no answer from Redis after {stalled:.0f}s. Stopping this worker "
                            f"(exit code 1) so its jobs go to other workers and it can be restarted.")
            run.event_loop.call_soon_threadsafe(_stop_stalled_worker)
        return False

    def frozen(self, gap: float) -> None:
        """This thread itself didn't run for `gap` seconds: the whole process was frozen."""
        running = ", ".join(f"{name} ({tid})" for tid, name in list(run.running.items())[:5]) or "none"
        logger.warning(
            f"[Watchdog] This whole worker was frozen for {gap:.0f}s: even its heartbeat thread couldn't run. "
            f"Either a task held Python's GIL (C code such as a catastrophic regex, sorting or deduplicating "
            f"millions of items, json or pickle of a huge object, a C extension), or the process was paused "
            f"(SIGSTOP, a VM pause, heavy swapping). Jobs running then: {running}. "
            + (f"That was longer than WORKER_HEARTBEAT_TTL ({conf.HEARTBEAT_TTL}s), so other workers may have taken "
               f"over its jobs (each such takeover counts toward MAX_RECOVERIES). " if gap >= conf.HEARTBEAT_TTL else "")
            + "Run code like that as type=\"cpu\": it gets its own process."
        )
        self._say.mark("loop_blocked")         # the frozen warning covers the blocked loop

    def observe(self, waited: float, worked: float = 0.0) -> None:
        """
        One look at the process: this thread slept `waited` seconds (asked for 1) after `worked`
        seconds of its own work. Only time this thread was running counts toward a blocked event loop;
        a longer sleep means the whole process was frozen (GIL held in C code, SIGSTOP, a VM pause).
        """
        frozen = waited > max(conf.LOOP_BLOCKED_WARN, 5)
        if frozen:
            self.frozen(waited)
        if run.loop_tick != self._seen_tick:
            self._seen_tick, self.loop_blocked = run.loop_tick, 0.0
        elif not frozen:
            self.loop_blocked += waited + worked
        self._watchdog(self.loop_blocked)

    def _watchdog(self, blocked: float) -> None:
        if conf.LOOP_BLOCK_GIVE_UP > 0 and blocked >= conf.LOOP_BLOCK_GIVE_UP and not self.gave_up:
            self.gave_up = True
            _give_up_blocked(blocked)
            return
        if blocked < conf.LOOP_BLOCKED_WARN or not self._say.ready("loop_blocked", 30):
            return
        names = ", ".join(f"{name} ({tid})" for tid, name in list(run.running_async.items())[:5])
        if names:
            logger.warning(
                f"[Watchdog] The event loop has been blocked for {blocked:.0f}s. Async tasks running now: {names}. "
                f"An `async def` task is probably calling blocking code (time.sleep, requests, a sync database "
                f"driver). Use `await asyncio.sleep()` / an async client, or make it a type='io' task. Timeouts "
                f"can't fire while the loop is blocked; the heartbeat keeps going, so its jobs aren't run twice."
            )
        else:
            logger.warning(
                f"[Watchdog] The event loop has been blocked for {blocked:.0f}s, with no async task running. "
                f"Something in this process holds it up (a task holding Python's GIL in C code, or a blocking "
                f"call in PyTaskQ's own code). The heartbeat thread is still running."
            )

    def run(self) -> None:
        interval = max(1.0, conf.HEARTBEAT_TTL / 3)
        next_beat = time.monotonic() + interval
        worked = 0.0                       # this thread's own work since its last sleep (a slow beat)
        while True:
            asleep = time.monotonic()
            if self.stop_event.wait(1.0):
                break
            awake = time.monotonic()
            self.observe(awake - asleep, worked)
            try:
                if time.monotonic() < next_beat or not self._redis_watchdog():
                    continue
                try:
                    self.beat()
                    next_beat = time.monotonic() + interval
                except Exception as e:
                    next_beat = time.monotonic() + min(5.0, interval)
                    if self._say.ready("heartbeat_error", 30):
                        logger.warning(f"[Heartbeat] Couldn't send a heartbeat ({redis_health.explain(e)}). "
                                       f"Retrying every {min(5.0, interval):g}s")
            finally:
                worked = time.monotonic() - awake
        try:
            if self._client is not None:
                self._client.close()
        except Exception:
            pass

    def stop(self) -> None:
        self.stop_event.set()


# Is the event loop's Redis connection alive? The event loop marks every Redis answer (run.redis_ok_at);
# the heartbeat thread checks it, so hung loop connections aren't hidden by a healthy heartbeat.
REDIS_STALL = 60.0          # seconds without any Redis answer on the event loop → reopen connections


def mark_redis_ok() -> None:
    run.redis_ok_at = time.monotonic()


def reopen_connections() -> None:
    """(In the event loop) drop every pooled connection, so hanging commands fail and new ones reconnect."""
    try:
        asyncio.ensure_future(redis_client.r.connection_pool.disconnect(inuse_connections=True))
    except Exception:
        pass


def _give_up_blocked(blocked: float) -> None:
    """The event loop stayed blocked for LOOP_BLOCK_GIVE_UP seconds: stop at once (exit code 1)."""
    names = ", ".join(f"{name} ({tid})" for tid, name in list(run.running_async.items())[:5]) or "unknown"
    logger.critical(f"[Watchdog] The event loop has been blocked for {blocked:.0f}s (LOOP_BLOCK_GIVE_UP="
                    f"{conf.LOOP_BLOCK_GIVE_UP:g}). Async tasks running: {names}. Stopping this worker now "
                    f"(exit code 1): its jobs go to other workers, and a job that keeps doing this is "
                    f"dead-lettered after MAX_RECOVERIES.")
    logging.shutdown()
    os._exit(1)


def _stop_stalled_worker() -> None:
    run.exit_code = 1
    state.shutdown_event.set()


def _stop_now() -> None:
    """(In the event loop) stop at once: no grace period, running jobs are abandoned (they aren't ours)."""
    run.hard_stop.set()
    state.shutdown_event.set()
    for t in list(run.active_tasks):
        t.cancel()


async def loop_ticker():
    """Proves to the watchdog that the event loop is running."""
    while True:
        run.loop_tick = time.monotonic()
        await asyncio.sleep(1)
