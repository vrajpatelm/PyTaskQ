"""
Writes that record a job's outcome are retried until Redis answers: giving up would leave the job
"Processing" forever.
"""
from __future__ import annotations

import asyncio
import logging

from redis import exceptions as redis_errors

from pytaskq.core import redis_health
from pytaskq.worker import heartbeat
from pytaskq.worker.state import run

logger = logging.getLogger("worker")


REDIS_DOWN = (redis_errors.ConnectionError, redis_errors.TimeoutError, ConnectionError, OSError)


async def with_retries(op, what: str, task_id: str = ""):
    """
    Run `op(attempt)` until Redis answers. Used for writes that record a job's outcome:
    giving up would leave the job "Processing" forever.
    """
    attempt, delay = 0, 0.5
    while True:
        try:
            result = await op(attempt)
            if attempt:
                logger.info(f"[Redis] Back again: {what}" + (f" for task {task_id}" if task_id else "") + " done.")
            return result
        except (*REDIS_DOWN, redis_errors.OutOfMemoryError, redis_errors.ResponseError) as e:
            temporary = isinstance(e, (*REDIS_DOWN, redis_errors.OutOfMemoryError)) or redis_health.is_temporary(e)
            wrong_type = redis_health.is_wrong_type(e)
            if run.hard_stop.is_set() or not (temporary or wrong_type):
                raise
            if isinstance(e, redis_errors.ReadOnlyError) and attempt == 0:
                heartbeat.reopen_connections()          # a failover behind a DNS name: the next try reaches the new primary
            if attempt == 0 or (wrong_type and attempt % 60 == 0):
                log = logger.error if wrong_type else logger.warning
                log(f"[Redis] Couldn't {what}" + (f" for task {task_id}" if task_id else "")
                    + f" ({redis_health.explain(e)}). Retrying until Redis is back; nothing is lost.")
            attempt += 1
            await asyncio.sleep(delay)
            delay = min(delay * 2, 5)
