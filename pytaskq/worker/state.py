"""
A worker run's state, in one object.

Everything a run of the worker keeps in memory (jobs it holds, leases, timers, flags) is a field of
`run`. A new run starts from `run.reset()`, which rebuilds every field from its default, so state
added later can't be forgotten by the reset. Configuration lives in `conf`; the few things that
belong to the whole process (the stop signal, the pools) are module attributes here.
"""
from __future__ import annotations

import asyncio
import time
from dataclasses import dataclass, field, fields
from typing import Optional

from pytaskq import context
from pytaskq.core.throttle import Throttle


@dataclass(eq=False)
class WorkerRun:
    # Jobs
    active_tasks: set = field(default_factory=set)              # the asyncio task running each popped job
    running: dict = field(default_factory=dict)                 # task id → task name, jobs running right now
    running_async: dict = field(default_factory=dict)           # the same, for async tasks (on the event loop)
    jobs: dict = field(default_factory=dict)                    # task id → context.Job of each popped job
    finishing: set = field(default_factory=set)                 # ids of jobs whose outcome is being saved
    abandoned_async: dict = field(default_factory=dict)         # task id → (name, task) of async tasks that ignored a cancel
    progress: context.Latest = field(default_factory=context.Latest)   # newest progress() per job, not yet written
    # This worker's own processing list
    held: dict = field(default_factory=dict)                    # raw job (as listed) → copies this worker holds
    suspects: set = field(default_factory=set)                  # listed but not held at the previous check
    # Task limits
    rate_go: dict = field(default_factory=dict)                 # task id → (when "go", gap, name, rate_limit) until it starts
    leases: dict = field(default_factory=dict)                  # max_concurrency lease id → lease set key (renewed by the heartbeat)
    lease_of: dict = field(default_factory=dict)                # task id → its current attempt's lease id
    # Queues
    paused: set = field(default_factory=set)                    # paused queues (refreshed regularly)
    pause_changed: asyncio.Event = field(default_factory=asyncio.Event)   # a queue was paused or resumed
    pause_popping_until: float = 0.0                            # monotonic time: take no jobs before it
    promote_from: int = 0                                       # where the leader's last promote pass stopped
    # Stopping
    skip_grace: asyncio.Event = field(default_factory=asyncio.Event)      # a second stop signal: don't wait for jobs
    hard_stop: asyncio.Event = field(default_factory=asyncio.Event)       # the grace period is over: stop retrying
    name_lost: bool = False                                     # another live process took this worker's name
    claim_from: Optional[str] = None                            # the owner of the name that the startup judged gone
    exit_code: int = 0                                          # non-zero: stopped because it couldn't work any more
    threads_left_running: int = 0                               # task threads still busy at exit (the CLI doesn't wait)
    # Liveness (watchdogs)
    started_at: float = 0.0
    loop_tick: float = field(default_factory=time.monotonic)    # updated every second by the event loop
    redis_ok_at: float = field(default_factory=time.monotonic)  # the event loop's last answer from Redis
    beats_ok_since: Optional[float] = None                      # since when this worker's heartbeats keep working
    event_loop: Optional[asyncio.AbstractEventLoop] = None
    say: Throttle = field(default_factory=Throttle)             # repeated warnings: at most one per key every so often

    def reset(self) -> None:
        """Start a new run: every field back to its default (this object stays the same, so references hold)."""
        fresh = WorkerRun()
        for f in fields(self):
            setattr(self, f.name, getattr(fresh, f.name))


run = WorkerRun()

shutdown_event = asyncio.Event()                # set by a stop signal (owned by the caller, not reset per run)
pools: dict = {"cpu": None, "io": None}         # the running worker's pools (the watchdog reads them)
wrapped: dict = {}                              # plain executors wrapped as IoPool (tests, embedding)
