"""
One attempt at a job, tested at its interface: the same table of tasks runs in a CPU process, an IO thread
and on the event loop, and must end the same way in all three. No Redis.
"""
import asyncio
import sys
import time

import pytest

from pytaskq import context
from pytaskq.pools import CpuPool, IoPool, PoolBroken
from pytaskq.worker import attempt
from pytaskq.worker.attempt import Ended


class NeedsTwo(Exception):
    """Pickles, but can't be rebuilt from its message alone."""

    def __init__(self, a, b):
        super().__init__(f"{a} and {b}")


def returns_dict():
    return {"a": [1, 2]}


def returns_nothing():
    return None


def yields():
    yield 1
    yield 2


def returns_too_much():
    return "x" * 2_000_000


def raises():
    raise ValueError("bad email")


def raises_two_arguments():
    raise NeedsTwo("this", "that")


def raises_unrecoverable():
    raise context.Unrecoverable("no such user")


def exits():
    sys.exit(3)


def raises_its_own_timeout():
    raise TimeoutError("the server didn't answer")


def sleeps():
    time.sleep(1)


async def sleeps_async():
    await asyncio.sleep(1)


def _as_async(func):
    async def task():
        return func()
    return task


class PermanentRaises(Exception):
    @property
    def permanent(self):
        raise RuntimeError("not today")


class PermanentMeansSomethingElse(Exception):
    permanent = "a string from another library"


class PermanentIsTrue(Exception):
    permanent = True


def raises_unreadable_flag():
    raise PermanentRaises("boom")


def raises_other_flag():
    raise PermanentMeansSomethingElse("boom")


def raises_permanent():
    raise PermanentIsTrue("boom")


def reports_quickly():
    for i in range(50):
        context.progress(i, f"step {i}")
    context.progress(99, "almost")


def reports_quickly_then_fails():
    reports_quickly()
    raise ValueError("bad row")


def reports_the_number_then_the_words():
    context.progress(5)
    context.progress(40)
    context.progress(message="sorting")


async def _started():
    pass


@pytest.fixture(params=["cpu", "io", "async"])
async def place(request):
    """Run a function in one of the three places."""
    kind = request.param
    cpu = CpuPool(1) if kind == "cpu" else None
    if cpu:
        await cpu.start()
    io = IoPool(2)

    async def go(func, *, timeout=10, started=_started, job=None, **kw):
        if kind == "async":
            func = sleeps_async if func is sleeps else _as_async(func)
        return await attempt.run({"handler": func, "type": kind}, [], {}, timeout, started,
                                 job or context.Job("a1", lambda *_: None, task_name="t"), cpu=cpu, io=io, **kw)
    go.kind = kind
    yield go
    if cpu:
        await cpu.close(grace=0)
    io.close()


@pytest.mark.parametrize("func, stored", [
    (returns_dict, '{"a": [1, 2]}'), (returns_nothing, "null"), (yields, "[1, 2]")])
async def test_a_result_comes_back_as_it_will_be_stored(place, func, stored):
    outcome = await place(func)
    assert (outcome.ended, outcome.result, outcome.dropped) == (Ended.SUCCEEDED, stored, "")


async def test_a_result_over_the_limit_is_dropped_with_the_reason(place):
    outcome = await place(returns_too_much)
    assert outcome.ended is Ended.SUCCEEDED and outcome.result == ""
    assert "MAX_RESULT_BYTES" in outcome.dropped


async def test_only_a_workflow_step_gets_the_input_of_the_next_stage(place):
    assert (await place(returns_dict)).next_input == "null"
    assert (await place(returns_dict, workflow_step=True)).next_input == '{"a": [1, 2]}'


@pytest.mark.parametrize("func, error, permanent", [
    (raises, "ValueError: bad email", False),
    (raises_two_arguments, "NeedsTwo: this and that", False),
    (raises_unrecoverable, "Unrecoverable: no such user", True),
    (exits, "TaskExited: The task called sys.exit(3)", False),
    (raises_its_own_timeout, "TimeoutError: the server didn't answer", False)])
async def test_an_error_comes_back_as_text_with_whether_a_retry_can_help(place, func, error, permanent):
    outcome = await place(func)
    assert outcome.ended is Ended.FAILED, "a TimeoutError the task raised itself isn't the job's timeout"
    assert outcome.error.startswith(error) and outcome.permanent is permanent


async def test_a_timeout_says_so_and_reports_code_it_could_not_stop(place):
    outcome = await place(sleeps, timeout=0.2)
    assert outcome.ended is Ended.TIMED_OUT and "exceeded 0.2s limit" in outcome.error
    assert (outcome.left_running is not None) == (place.kind == "io"), "only a thread can't be stopped"


async def test_a_cancel_request_while_running_ends_it_cancelled(place):
    job = context.Job("a1", lambda *_: None, task_name="t")
    running = asyncio.ensure_future(place(sleeps, job=job))
    await asyncio.sleep(0.2)
    job.cancel.set()
    job.stop()
    assert (await asyncio.wait_for(running, 5)).ended is Ended.CANCELLED


async def test_a_cancel_noticed_at_the_start_never_calls_the_task(place):
    async def cancelled_already():
        raise attempt.JobCancelled()
    assert (await place(raises, started=cancelled_already)).ended is Ended.CANCELLED


async def test_must_not_run_passes_through_instead_of_failing_the_job(place):
    class GoneElsewhere(attempt.MustNotRun):
        pass

    async def gone():
        raise GoneElsewhere()
    with pytest.raises(GoneElsewhere):
        await place(raises, started=gone)
    assert (await place(returns_nothing)).ended is Ended.SUCCEEDED, "its process or thread is free again"


async def test_a_worker_without_room_raises_instead_of_failing_the_job():
    io, job = IoPool(1), context.Job("a1", lambda *_: None)
    await attempt.run({"handler": sleeps, "type": "io"}, [], {}, 0.1, _started, job, io=io)
    with pytest.raises(attempt.AllThreadsStuck):
        await attempt.run({"handler": returns_dict, "type": "io"}, [], {}, 1, _started, job, io=io)
    cpu = CpuPool(1)
    await cpu.start()
    cpu.broken.set()
    try:
        with pytest.raises(PoolBroken):
            await attempt.run({"handler": returns_dict, "type": "cpu"}, [], {}, 1, _started, job, cpu=cpu, io=io)
    finally:
        await cpu.close(grace=0)


@pytest.mark.parametrize("func, name, permanent", [
    (raises_unreadable_flag, "PermanentRaises", False),
    (raises_other_flag, "PermanentMeansSomethingElse", False),
    (raises_permanent, "PermanentIsTrue", True)])
async def test_only_permanent_set_to_true_stops_the_retries(place, func, name, permanent):
    outcome = await place(func)
    assert (outcome.error, outcome.permanent) == (f"{name}: boom", permanent)


@pytest.mark.parametrize("func", [reports_quickly, reports_quickly_then_fails])
async def test_the_last_progress_before_the_end_is_kept(place, func):
    seen = context.Latest()
    await place(func, job=context.Job("a1", seen.put, task_name="t"))
    assert seen.take_one("a1")[:2] == (99.0, "almost")


async def test_progress_waiting_to_be_sent_keeps_its_percentage(place):
    seen = context.Latest()
    await place(reports_the_number_then_the_words, job=context.Job("a1", seen.put, task_name="t"))
    assert seen.take_one("a1")[:2] == (40.0, "sorting")
