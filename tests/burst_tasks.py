"""Tasks for test_burst_accounting.py, run by real worker processes. Each run is logged to RUNLOG."""

import os
import time

import redis

from pytaskq import PyTaskQ, current_task_id
from pytaskq.core import queueing

queue = PyTaskQ()
RUNLOG = os.environ.get("RUNLOG", "")


def log(*parts):
    if RUNLOG:
        with open(RUNLOG, "a") as f:
            f.write(" ".join(map(str, parts)) + f" {time.time():.3f} {os.getpid()}\n")


@queue.task(type="io", max_retries=0)
def b_ok(i):
    log("ok", i)
    time.sleep(0.01)
    return i


@queue.task(type="io", max_retries=1)
def b_flaky(i):
    """Fails its first attempt and succeeds on its retry, decided by the job's retry count, not by
    how many times it ran: a run cut short by a killed worker doesn't change the outcome."""
    log("flaky", i)
    client = redis.Redis.from_url(os.environ["REDIS_URL"], decode_responses=True)
    try:
        retries = int(client.hget(queueing.task_key(current_task_id()), "retry_count") or 0)
    finally:
        client.close()
    if retries == 0:
        raise ValueError("first attempt fails")
    return i


@queue.task(type="io", max_retries=0)
def b_bad(i):
    log("bad", i)
    raise ValueError("always fails")
