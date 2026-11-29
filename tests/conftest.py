"""
conftest.py — Shared fixtures for the entire PyTaskQ test suite
===============================================================

WHY:
    - Provides a single fake-redis instance that every test file can use
      without touching a real Redis server.
    - fakeredis[lua] supports Lua scripting (eval/evalsha), which we need
      for FENCE_SCRIPT, REQUEUE_SCRIPT, and CRON_ENQUEUE_SCRIPT.
    - Each test gets a clean, flushed Redis state via autouse fixtures.

USAGE:
    Any test that declares `r` as a parameter gets the patched fake client.
    Any test that imports from pytaskq.worker automatically uses the patched
    redis_client because we patch it at the module level.
"""

import pytest
import pytest_asyncio
import fakeredis.aioredis as fakeredis
from unittest.mock import patch


@pytest_asyncio.fixture
async def r():
    """
    A fully isolated fake Redis client per test.
    Supports Lua scripts (eval) via fakeredis[lua].
    """
    client = fakeredis.FakeRedis(decode_responses=True)
    yield client
    await client.flushall()
    await client.aclose()


@pytest_asyncio.fixture(autouse=True)
async def reset_worker_globals():
    """Start every test with a clean worker: the same reset the worker does when it starts."""
    import asyncio
    import pytaskq.worker as worker
    from pytaskq.core import pressure
    worker.reset_run_state()
    worker.shutdown_event = asyncio.Event()    # owned by the caller (signals), so not part of a run's state
    pressure._pending.clear()
    yield
    pressure._pending.clear()
    worker.shutdown_event.clear()
    worker._hard_stop.clear()
    worker.active_tasks.clear()
    worker.EXIT_CODE = worker.THREADS_LEFT_RUNNING = 0
