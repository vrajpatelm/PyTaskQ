"""
rate_limit's spacing holds for any order of requests: random sequences of jobs asking for their turn,
confirming a "go" after waiting for a thread, and sending a request again after a lost reply, with an
explicit clock. No two different jobs may start closer than the gap (minus the small allowance for a
turn that's due).
"""
import random

import pytest

from pytaskq import worker

GAP = 0.05
EARLY = min(0.05, GAP / 2)


async def _starts(r, seed, steps=300, jobs=6):
    rnd = random.Random(seed)
    now, slots, got_go, starts = 1000.0, {j: "" for j in range(jobs)}, set(), []
    for _ in range(steps):
        now += rnd.choice([0, 0.001, 0.002, 0.01, 0.02, 0.03, 0.05, 0.07])
        j = rnd.randrange(jobs)
        confirm = j in got_go and rnd.random() < 0.5
        args = [repr(now), repr(GAP), f"j{j}", "" if confirm else slots[j], "confirm" if confirm else ""]
        answer = await r.eval(worker.RATE_SCRIPT, 3, "turns", "started", "started_by", *args)
        if rnd.random() < 0.2:                       # the reply was lost: sent again with the same arguments
            answer = await r.eval(worker.RATE_SCRIPT, 3, "turns", "started", "started_by", *args)
        if answer != "go":
            slots[j] = answer
            continue
        slots[j] = ""
        if confirm or rnd.random() < 0.6:            # it got its thread at once, or it's confirming now
            starts.append((now, j))
            got_go.discard(j)
        else:
            got_go.add(j)
    return sorted(starts)


@pytest.mark.parametrize("seed", range(150))
async def test_no_two_jobs_start_closer_than_the_gap(r, seed):
    starts = await _starts(r, seed)
    close = [(a, b) for a, b in zip(starts, starts[1:]) if a[1] != b[1] and b[0] - a[0] < GAP - EARLY - 1e-9]
    assert not close, f"jobs started {(close[0][1][0] - close[0][0][0]) * 1000:.1f} ms apart: {close[0]}"
