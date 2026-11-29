"""Tasks for test_workflow_breaks.py, run by real worker processes. Each run is logged to RUNLOG."""

import os
import time

from pytaskq import PyTaskQ

queue = PyTaskQ()
RUNLOG = os.environ.get("RUNLOG", "")


def log(*parts):
    if RUNLOG:
        with open(RUNLOG, "a") as f:
            f.write(" ".join(map(str, parts)) + f" {time.time():.3f} {os.getpid()}\n")


@queue.task(type="io", max_retries=0)
def wf_step(i, sec=0.0):
    log("step_start", i)
    time.sleep(sec)
    log("step_end", i)
    return i


@queue.task(type="io", max_retries=0)
def wf_collect(results):
    log("collect", len(results))
    return results
