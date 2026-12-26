import asyncio

from pytaskq.worker.lifecycle import consumer_task

asyncio.run(consumer_task())
