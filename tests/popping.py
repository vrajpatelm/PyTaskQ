"""Take jobs in tests the way a worker does."""
from pytaskq import worker


async def pop_one(r, processing_key, *queue_keys):
    """Move one job onto `processing_key` with the worker's pop script (room for one job): the job, or None."""
    reply = await r.eval(worker.PRIORITY_POP_MANY_SCRIPT, 1 + len(queue_keys), processing_key, *queue_keys, 1)
    return reply[1] if int(reply[0]) else None
