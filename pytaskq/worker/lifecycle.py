"""
Starting and stopping a worker, and its main loop: startup checks, taking jobs, and the shutdown that
puts unfinished jobs back.
"""
from __future__ import annotations

import asyncio
import faulthandler
import logging
import os
import re
import signal
import sys
import tempfile
import time
from typing import Any, Optional

from opentelemetry import trace
from redis import exceptions as redis_errors
from redis.exceptions import TimeoutError as RedisTimeoutError

from pytaskq import context
from pytaskq.app import describe_tasks
from pytaskq.core import clock, fleet, pressure, queueing, redis_client, redis_health
from pytaskq.core.config import settings
from pytaskq.core.keys import k as rkey
from pytaskq.pools import CpuPool, IoPool, PoolBroken
from pytaskq.worker import conf, heartbeat, leader, recovery, retry, runner, state
from pytaskq.worker.state import run
from pytaskq.worker_scripts import (
    PRIORITY_POP_MANY_SCRIPT,
)

logger = logging.getLogger("worker")


async def _publish_registry():
    if conf.TASKS:
        await queueing.publish_registry(redis_client.r, describe_tasks(conf.TASKS), worker=True)


async def _periodic():
    """
    Advertise this worker's tasks every minute and flush its counters every 10 s. The leader
    also checks once a minute that Redis hasn't started evicting keys and that no data sits under
    another REDIS_KEY_PREFIX.
    """
    last_registry = time.monotonic()
    last_health = float("-inf")
    while True:
        if time.monotonic() - last_health >= 60:
            last_health = time.monotonic()
            try:
                if await leader.is_leader():
                    await redis_health.check_eviction(redis_client.r, "Worker")
                    await _warn_other_prefix(redis_client.r)
            except Exception:
                pass
        try:
            await redis_health.check_data(redis_client.r, "Worker")
        except Exception:
            pass                                   # Redis down or full: nothing to compare
        await asyncio.sleep(10)
        try:
            if time.monotonic() - last_registry > 60:
                await _publish_registry()
                last_registry = time.monotonic()
            await pressure.flush(redis_client.r)    # hand-backs counted here show in Settings → Performance
        except Exception as e:
            logger.warning(f"[Registry] Couldn't update ({'Redis is out of memory' if redis_health.is_oom(e) else e})")


def _pid_alive(pid: int) -> Optional[bool]:
    """Whether a process exists on this machine (None = can't tell)."""
    if pid <= 0:
        return False
    if sys.platform == "win32":
        try:
            import ctypes
            kernel32 = ctypes.windll.kernel32
            handle = kernel32.OpenProcess(0x1000 | 0x00100000, False, pid)   # query info | synchronize
            if not handle:
                return False if kernel32.GetLastError() == 87 else None      # 87: no such process
            try:
                return kernel32.WaitForSingleObject(handle, 0) == 0x102      # still running
            finally:
                kernel32.CloseHandle(handle)
        except Exception:
            return None
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    except OSError:
        return None
    return True


def _boot_file() -> str:
    safe = re.sub(r"[^A-Za-z0-9_.-]", "_", conf.WORKER_ID)[:100]
    return os.path.join(tempfile.gettempdir(), f"pytaskq-worker-{safe}.boot")


def _swap_boot_file() -> str:
    """Read the boot id this machine's previous run of this named worker wrote, and write ours."""
    path, previous = _boot_file(), ""
    try:
        with open(path) as f:
            previous = f.read().strip()
    except OSError:
        pass
    try:
        with open(path, "w") as f:
            f.write(conf.BOOT_ID)
    except OSError:
        pass
    return previous


async def _claim_name(r) -> None:
    """
    With a fixed WORKER_NAME, make sure no other live worker uses it. A restart of the same
    worker continues at once; otherwise wait for the old heartbeat to run out, or refuse to start.
    The owner judged gone is kept in `_claim_from`: the first heartbeat takes the name over from it only.
    """
    previous_boot = _swap_boot_file()
    run.claim_from = await r.hget(rkey(f"worker:{conf.WORKER_ID}"), "boot_id")
    score = await r.zscore(rkey("active_workers"), conf.WORKER_ID)
    if score is None or score < clock.now():
        return
    info = await r.hgetall(rkey(f"worker:{conf.WORKER_ID}"))
    pid = conf.as_int(info.get("pid"))
    if info.get("hostname") == conf.HOSTNAME:
        # The record is our own previous run only if its boot id matches the one this machine wrote:
        # hostname and pid alone aren't proof (containers share pid 1 and can share a hostname).
        mine_before = bool(previous_boot) and info.get("boot_id") == previous_boot
        if pid != os.getpid() and _pid_alive(pid) is False:
            return                              # same machine, that process is gone
        if mine_before and (pid == os.getpid() or _pid_alive(pid) is not True):
            return                              # this container/machine restarted
    logger.warning(f"A worker named {conf.WORKER_ID!r} (host {info.get('hostname')}, pid {pid}) was alive moments ago. "
                   f"Waiting up to {conf.HEARTBEAT_TTL}s for its heartbeat to run out…")
    deadline = time.monotonic() + conf.HEARTBEAT_TTL + 5
    while time.monotonic() < deadline:
        await asyncio.sleep(2)
        latest = await r.zscore(rkey("active_workers"), conf.WORKER_ID)
        if latest is None or latest < clock.now():
            run.claim_from = await r.hget(rkey(f"worker:{conf.WORKER_ID}"), "boot_id")
            return
        if latest > score + 0.5:
            raise SystemExit(f"Another worker named {conf.WORKER_ID!r} is running (host {info.get('hostname')}, pid {pid}). "
                             f"Give each worker its own WORKER_NAME, or leave it empty for a random id.")


async def _watch_cpu_pool(cpu_pool: CpuPool):
    await cpu_pool.broken.wait()
    logger.critical(f"[CPU pool] {cpu_pool.broken_reason} Stopping this worker (exit code 1) so it can be "
                    f"restarted; its jobs go back on their queues.")
    run.exit_code = 1
    state.shutdown_event.set()


async def _startup(named: str) -> bool:
    """
    Connect, recover, announce. Returns False if the worker must not start.

    Bookkeeping writes are best-effort, so a worker still starts when Redis is full (taking
    jobs frees memory). Configuration errors (a wrong password) stop it with exit code 1.
    """
    r = redis_client.r
    while not state.shutdown_event.is_set():
        try:
            await clock.sync(r, force=True)
            await r.ping()
            if named:
                await _claim_name(r)
                recovered = await recovery.recover_worker(conf.WORKER_ID, f"Put back after worker {conf.WORKER_ID} restarted",
                                                  count=True)
                if recovered:
                    logger.info(f"Put back {recovered} job(s) this worker was running before it restarted.")
            break
        except Exception as e:
            if redis_health.is_config_error(e):
                logger.critical(f"[Startup] Redis refused this worker: {e}. Check REDIS_URL / REDIS_PASSWORD "
                                f"(`pytaskq ping` tests them). Stopping with exit code 1.")
                run.exit_code = 1
                return False
            if not isinstance(e, retry.REDIS_DOWN):
                raise
            logger.error(f"[Startup] Redis unavailable ({e.__class__.__name__}: {e}). Retrying in 5s...")
            try:
                await asyncio.wait_for(state.shutdown_event.wait(), timeout=5)
            except asyncio.TimeoutError:
                pass
    if state.shutdown_event.is_set():
        return False

    run.started_at = clock.now()
    try:
        await r.hset(rkey(f"worker:{conf.WORKER_ID}"), mapping={**heartbeat.worker_info(), "started_at": run.started_at})
        await r.sadd(queueing.QUEUES_KEY, *conf.QUEUES)
        await _publish_registry()
    except Exception as e:
        if not (redis_health.is_oom(e) or isinstance(e, retry.REDIS_DOWN)):
            raise
        mem = await redis_health.memory(r)
        logger.error(f"[Startup] {redis_health.describe_oom(mem) if redis_health.is_oom(e) else e}. Starting "
                     f"anyway: taking and finishing waiting jobs frees memory. New jobs are refused meanwhile.")
    await _check_redis_setup(r)
    if not await _check_key_types(r):
        run.exit_code = 1
        return False
    await _check_fleet(r)
    try:
        await _refresh_paused()
    except Exception:
        pass                                   # the pause watcher tries again in a moment
    return True


def _fixed_keys() -> dict:
    """PyTaskQ's own keys with fixed names, and the type each must have."""
    out = {rkey("active_workers"): "zset", conf.WORKERS_KEY: "set", rkey("dlq"): "list", rkey("delayed_tasks"): "zset",
           rkey("stats:completed"): "string", rkey("stats:failed"): "string", queueing.FINISHED_KEY: "zset",
           queueing.QUEUES_KEY: "set", rkey("tasks:recent"): "list", queueing.PAUSED_KEY: "hash",
           rkey("pytaskq:leader_lock"): "string"}
    for q in conf.QUEUES:
        for key in queueing.queue_keys(q):
            out[key] = "list"
    return out


async def _check_key_types(r) -> bool:
    """
    Say clearly which key holds the wrong type (another app sharing this Redis, a hand edit),
    instead of failing later with a bare WRONGTYPE. False when this worker can't run at all.
    """
    expected = _fixed_keys()
    try:
        async with r.pipeline(transaction=False) as pipe:
            for key in expected:
                pipe.type(key)
            found = await pipe.execute()
    except Exception:
        return True                            # can't tell (a restricted Redis user): carry on
    wrong = {key: (kind, have) for (key, kind), have in zip(expected.items(), found)
             if have not in ("none", kind)}
    if not wrong:
        return True
    listing = "; ".join(f"{key} is a {have}, should be a {kind}" for key, (kind, have) in wrong.items())
    essential = {rkey("active_workers"), conf.WORKERS_KEY} & set(wrong)
    advice = ("Another app (or a hand edit) is using PyTaskQ's key names. Rename or delete those keys, or give "
              "PyTaskQ its own keys with REDIS_KEY_PREFIX (see docs/REDIS.md).")
    if essential:
        logger.critical(f"[Startup] Redis keys of the wrong type: {listing}. A worker can't run like this. "
                        f"{advice} Stopping with exit code 1.")
        return False
    logger.error(f"[Startup] Redis keys of the wrong type: {listing}. Jobs that need them wait (none are lost) "
                 f"until they're fixed. {advice}")
    return True


async def _check_fleet(r) -> None:
    """Warn at startup when this worker's version or shared settings differ from the other live workers'."""
    try:
        others = await fleet.live_workers(r, exclude=conf.WORKER_ID)
    except Exception:
        return
    for problem in fleet.compare(others):
        logger.warning(f"[Fleet] {problem['title'].replace('the dashboard', 'this worker')}. "
                       f"{problem['detail'].replace('The dashboard uses', 'This worker uses')}")


async def _check_redis_setup(r) -> None:
    """Warn loudly when Redis is set up to delete keys, or nearly full, or holds data under another prefix."""
    for problem in redis_health.problems(await redis_health.memory(r)):
        log = logger.error if problem["level"] == "critical" else logger.warning
        log(f"[Redis] {problem['title']}. {problem['detail']}")
    await redis_health.check_eviction(r, "Worker")       # the baseline later checks compare with
    await _warn_other_prefix(r)


async def _warn_other_prefix(r) -> None:
    other = await redis_health.other_prefix_data(r)
    if other:
        logger.warning(f"[Redis] {other}. The web app and every worker must use the same REDIS_KEY_PREFIX, or "
                       f"they don't see each other's jobs (docs/REDIS.md).")


def _cpu_modules() -> tuple:
    mods = []
    for name, entry in conf.TASKS.items():
        if entry.get("type", "cpu") == "cpu" and not name.startswith("_"):
            mod = getattr(entry.get("handler"), "__module__", None)
            if mod and mod not in mods:
                mods.append(mod)
    return tuple(mods)


async def consumer_task():
    run.reset()
    try:
        faulthandler.enable()           # a segfault in task code leaves a Python stack in the log
    except Exception:
        pass
    concurrency = conf.CPU_WORKERS + conf.IO_WORKERS
    conf.QUEUES = conf.resolve_queues(conf.QUEUES_OVERRIDE)
    conf.SCHEDULE = conf.priority_schedule()          # checked here: a bad value stops the worker at startup
    conf.check_cron_zones()
    named = conf.NAME_OVERRIDE or settings.WORKER_NAME
    if named:
        conf.WORKER_ID = conf.worker_name(named)
    needs_processes = any(e.get("type", "cpu") == "cpu" and not context.is_async_callable(e.get("handler"))
                          for n, e in conf.TASKS.items() if not n.startswith("_"))
    logger.info(
        f"Worker {conf.WORKER_ID}: {conf.TOTAL_CORES} CPU cores detected. "
        f"CPU processes={conf.CPU_WORKERS if needs_processes else 0}, IO threads={conf.IO_WORKERS}, "
        f"max concurrent tasks={concurrency}"
    )
    user_tasks = sorted(t for t in conf.TASKS if not t.startswith("_"))
    logger.info(f"Registered tasks ({len(user_tasks)}): {', '.join(user_tasks) or 'none'}")
    logger.info(f"Serving queues: {', '.join(conf.QUEUES)}")
    elsewhere = sorted({e.get("queue") or queueing.DEFAULT_QUEUE for n, e in conf.TASKS.items()
                        if not n.startswith("_")} - set(conf.QUEUES))
    if elsewhere:
        logger.warning(f"This worker has tasks on queues it doesn't serve ({', '.join(elsewhere)}); "
                       f"another worker must serve them, or their jobs will wait.")

    loop = asyncio.get_running_loop()
    redis_client.claim(loop)           # the SDK inside tasks shares this loop's pool
    sem = asyncio.Semaphore(concurrency)

    def _signal_handler():
        if run.hard_stop.is_set():
            return
        if state.shutdown_event.is_set():
            n = len(run.active_tasks)
            logger.warning(f"Second stop signal: stopping now. {n} running job(s) go back on their queues"
                           + (" and run again on a worker." if n else "."))
            run.skip_grace.set()
            return
        logger.info(f"Shutdown signal received. Finishing running tasks (up to {conf.SHUTDOWN_GRACE:g}s); "
                    f"press Ctrl+C again to stop now...")
        state.shutdown_event.set()

    stop_signals = [signal.SIGINT, signal.SIGTERM]
    if hasattr(signal, "SIGHUP"):
        stop_signals.append(signal.SIGHUP)       # the terminal or SSH session running the worker closed
    try:
        for sig in stop_signals:
            loop.add_signal_handler(sig, _signal_handler)
    except NotImplementedError:  # Windows
        signal.signal(signal.SIGINT, lambda s, f: loop.call_soon_threadsafe(_signal_handler))
        signal.signal(signal.SIGTERM, lambda s, f: loop.call_soon_threadsafe(_signal_handler))

    ready = await _startup(named)
    if not ready:
        if not run.exit_code:
            logger.info(f"Worker {conf.WORKER_ID} stopped before it started.")
        try:
            await redis_client.r.aclose()
        except Exception:
            pass
        return

    cpu_pool = None
    if needs_processes:
        cpu_pool = CpuPool(conf.CPU_WORKERS, modules=_cpu_modules())
        try:
            await cpu_pool.start()
        except PoolBroken as e:
            logger.critical(f"[CPU pool] Couldn't start CPU processes: {e}")
            run.exit_code = 1
            return
    io_pool = IoPool(conf.IO_WORKERS)
    state.pools["cpu"], state.pools["io"] = cpu_pool, io_pool

    heart = heartbeat.Heartbeat()
    run.loop_tick = time.monotonic()
    run.event_loop = loop
    heartbeat.mark_redis_ok()
    try:
        await loop.run_in_executor(None, heart.beat)   # alive before the first job is taken
    except Exception as e:
        logger.warning(f"[Heartbeat] First heartbeat failed ({e}); retrying in the background.")
    heart.start()

    background = [
        asyncio.create_task(leader.cron_scheduler()),
        asyncio.create_task(leader.retry_scheduler()),
        asyncio.create_task(leader.zombie_sweeper()),
        asyncio.create_task(heartbeat.loop_ticker()),
        asyncio.create_task(_periodic()),
        asyncio.create_task(runner.progress_writer()),
        asyncio.create_task(runner.cancel_watcher()),
        asyncio.create_task(_pause_watcher()),
        asyncio.create_task(recovery.reconciler()),
    ]
    if cpu_pool is not None:
        background.append(asyncio.create_task(_watch_cpu_pool(cpu_pool)))

    logger.info(f"Worker {conf.WORKER_ID} started and ready to process tasks.")

    turn = 0
    _last_quick_retry = float("-inf")

    while not state.shutdown_event.is_set():
        slots = 0
        try:
            await sem.acquire()
            slots = 1
            if state.shutdown_event.is_set():     # stopping: don't start another job
                sem.release()
                break
            pause = run.pause_popping_until - time.monotonic()
            if pause > 0:
                sem.release()
                try:
                    await asyncio.wait_for(state.shutdown_event.wait(), timeout=pause)
                except asyncio.TimeoutError:
                    pass
                continue
            serving = [q for q in conf.QUEUES if q not in run.paused] if run.paused else conf.QUEUES
            if not serving:                 # every queue this worker serves is paused
                sem.release()
                await _wait_for_work([])
                continue
            while slots < conf.POP_BATCH and not sem.locked():
                await sem.acquire()         # free slots: take them without waiting
                slots += 1
            reply = await redis_client.r.eval(PRIORITY_POP_MANY_SCRIPT, *conf.pop_many_call(serving, turn, slots))
            turn += 1
            got = int(reply[0])
            jobs, bad = reply[1:1 + got], reply[1 + got:]
            for raw in jobs:
                recovery.note_held(raw)                  # before any other await: the reconciler must see them as ours
            heartbeat.mark_redis_ok()
            if bad and not jobs:
                _report_bad_lists(bad)
            for _ in range(slots - got):
                sem.release()
            slots = got
            if not jobs:
                await _wait_for_work(serving)
                continue
        except Exception as e:
            for _ in range(slots):
                sem.release()
            now_m = time.monotonic()
            quick = isinstance(e, redis_errors.ConnectionError) and now_m - _last_quick_retry > 5
            if quick:
                # A single dropped connection (Redis restarted it, an idle timeout): reconnect at once.
                _last_quick_retry = now_m
                await asyncio.sleep(0.2)
                continue
            if run.say.ready(("main_loop_error", type(e).__name__), 30):
                logger.error(f"[Main loop] Can't take jobs: {redis_health.explain(e)}. Retrying every 5s...")
            await asyncio.sleep(5)
            continue

        for task_json in jobs:
            task = asyncio.create_task(runner.handle_task(task_json, sem, loop, cpu_pool, io_pool))
            run.active_tasks.add(task)
            task.add_done_callback(run.active_tasks.discard)

    await _shutdown(background, heart, cpu_pool, io_pool)


def _report_bad_lists(keys: list) -> None:
    """A queue list holds another type (another app's key, a hand edit): it's skipped; say so once a minute."""
    if not run.say.ready("bad_lists", 60):
        return
    logger.error(f"[Main loop] Skipping Redis key(s) that should be queue lists but hold another type: "
                 f"{', '.join(map(str, keys))}. Jobs on the other queues still run. Rename or delete those keys "
                 f"(another app or a hand edit wrote them), or give PyTaskQ its own keys with REDIS_KEY_PREFIX.")


# Seconds an idle worker blocks before checking its queues anyway; catches jobs from versions that
# don't send wake-up tokens. Always below the connection's read timeout.
IDLE_WAIT = redis_client.idle_wait()


async def _wait_for_work(queues: list[str]) -> None:
    """Idle: block until a wake-up token arrives on one of our queues, IDLE_WAIT passes, or the worker stops."""
    keys = [queueing.wake_key(q) for q in queues]
    waiting: asyncio.Future[Any]
    if keys:
        waiting = asyncio.ensure_future(redis_client.r.blpop(keys, timeout=IDLE_WAIT))
    else:
        waiting = asyncio.ensure_future(asyncio.sleep(IDLE_WAIT))
    stopping = asyncio.ensure_future(state.shutdown_event.wait())
    paused_or_resumed = asyncio.ensure_future(run.pause_changed.wait())
    try:
        await asyncio.wait({waiting, stopping, paused_or_resumed}, return_when=asyncio.FIRST_COMPLETED)
    finally:
        stopping.cancel()
        paused_or_resumed.cancel()
        run.pause_changed.clear()
        if not waiting.done():
            waiting.cancel()                   # stopping: redis-py drops that connection
            await asyncio.gather(waiting, return_exceptions=True)
    if waiting.done() and not waiting.cancelled():
        try:
            waiting.result()                   # a Redis error: the main loop backs off
        except RedisTimeoutError:
            # The wait itself timed out: no work yet, not a failure.
            pass
        heartbeat.mark_redis_ok()


async def _refresh_paused() -> bool:
    """Read which queues are paused; True if that changed for a queue this worker serves."""
    now = set(await redis_client.r.hkeys(queueing.PAUSED_KEY))
    changed = (now ^ run.paused) & set(conf.QUEUES)
    for q in sorted(changed):
        logger.info(f"Queue '{q}' was {'paused: no new jobs are started from it' if q in now else 'resumed'}.")
    run.paused = now
    if changed:
        run.pause_changed.set()
    return bool(changed)


async def _pause_watcher():
    while True:
        await asyncio.sleep(queueing.PAUSE_CHECK)
        try:
            await _refresh_paused()
            heartbeat.mark_redis_ok()
        except Exception as e:
            logger.debug(f"[Pause] Couldn't read paused queues ({e})")


async def _shutdown(background, heart, cpu_pool, io_pool):
    """Finish (or stop) running jobs, put back anything left, and leave the fleet cleanly."""
    r = redis_client.r
    if cpu_pool is not None:
        cpu_pool.draining = True      # a process stopped from now on isn't replaced
    await leader.release_leader()            # another worker leads at once (scheduling, cron, recovery)
    if run.active_tasks:
        grace = conf.SHUTDOWN_GRACE if conf.SHUTDOWN_GRACE > 0 else None
        logger.info(f"Waiting for {len(run.active_tasks)} active tasks to complete...")
        jobs = asyncio.ensure_future(asyncio.wait(set(run.active_tasks), timeout=grace))
        skip = asyncio.ensure_future(run.skip_grace.wait())      # a second Ctrl+C ends the grace period
        await asyncio.wait({jobs, skip}, return_when=asyncio.FIRST_COMPLETED)
        jobs.cancel()
        skip.cancel()
        pending = {t for t in run.active_tasks if not t.done()}
        if pending:
            saving = [t for t, n in run.running.items() if t in run.finishing]
            running = [f"{n} ({t})" for t, n in list(run.running.items())[:10] if t not in run.finishing]
            if running:
                logger.warning(f"{len(running)} job(s) still running: {', '.join(running)}. Stopping them; they go "
                               f"back on their queues and run again on a worker.")
            if saving:
                logger.warning(f"{len(saving)} job(s) finished but their outcome couldn't be saved (Redis unreachable): "
                               f"{', '.join(saving[:10])}. They go back on their queues and run again.")
            run.hard_stop.set()
            for t in pending:
                t.cancel()
            await asyncio.wait(pending, timeout=10)

    for bg in background:
        bg.cancel()
    await asyncio.gather(*background, return_exceptions=True)

    if run.name_lost:
        logger.warning(f"Left the jobs listed under {conf.WORKER_ID!r} to the worker that now has that name.")
    else:
        try:
            left = await asyncio.wait_for(
                recovery.recover_worker(conf.WORKER_ID, f"Put back: worker {conf.WORKER_ID} stopped before it finished"), 15)
            if left:
                logger.info(f"Put {left} unfinished job(s) back on their queues.")
        except Exception as e:
            logger.error(f"Couldn't put unfinished jobs back ({redis_health.explain(e)}); another worker will "
                         f"recover them once this worker's heartbeat runs out.")

    heart.stop()
    await asyncio.get_running_loop().run_in_executor(None, heart.join, 6)   # a beat in flight can't re-add us
    try:
        if not run.name_lost and not await r.exists(conf.processing_key()):
            # Only leave the fleet with nothing listed; otherwise the leader recovers what's left.
            await r.zrem(rkey("active_workers"), conf.WORKER_ID)
            await r.srem(conf.WORKERS_KEY, conf.WORKER_ID)
            await r.delete(rkey(f"worker:{conf.WORKER_ID}"))
    except Exception:
        pass

    if cpu_pool is not None:
        await cpu_pool.close(grace=2)
    threads = len(io_pool.stuck) + len([t for t in run.running if t not in run.running_async])
    stubborn = len(run.abandoned_async) + len(run.running_async)
    run.threads_left_running = threads + stubborn
    io_pool.close()
    if threads:
        logger.warning(f"{threads} IO thread(s) are still running task code; exiting without waiting for them.")
    if stubborn:
        logger.warning(f"{stubborn} async task(s) ignored being cancelled and are still running; exiting without "
                       f"waiting for them.")
    state.pools["cpu"] = state.pools["io"] = None
    try:
        await r.aclose()
    except Exception:
        pass

    provider = trace.get_tracer_provider()
    if hasattr(provider, "force_flush"):
        provider.force_flush()
    logger.info(f"Worker {conf.WORKER_ID} stopped" + (" (exit code 1)." if run.exit_code else " cleanly."))
    if conf.EXIT_WHEN_STUCK and (stubborn or run.name_lost):
        # asyncio.run() would wait forever for a task that ignores cancellation: leave now.
        logging.shutdown()
        os._exit(run.exit_code)
