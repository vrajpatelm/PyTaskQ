"""
conftest.py — Shared fixtures for the entire PyTaskQ test suite
===============================================================

WHY:
    - Provides a single fake-redis instance that every test file can use
      without touching a real Redis server.
    - fakeredis[lua] supports Lua scripting (eval/evalsha), which every
      worker and queueing script needs.
    - Each test gets a clean, flushed Redis state via autouse fixtures.

USAGE:
    Any test that declares `r` as a parameter gets the patched fake client.
    Every test starts with a fresh worker run (worker.run.reset()), as a
    worker does when it starts.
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
async def reset_worker_run():
    """Start every test with a clean worker: the same reset the worker does when it starts."""
    import asyncio
    import pytaskq.worker as worker
    from pytaskq.core import pressure
    worker.run.reset()
    worker.state.shutdown_event = asyncio.Event()    # owned by the caller (signals), so not part of a run's state
    pressure._pending.clear()
    yield
    pressure._pending.clear()
    worker.state.shutdown_event.clear()
    worker.run.reset()
