"""
Turning what a task did into plain data, in the place where the task ran.

`Packed(func)` is a task's function that never raises and never returns the task's own objects: it gives
back a `Returned` (the result as it will be stored) or a `Raised` (the error as text). Encoding a big
result or reading a slow error message then costs the task's own thread or process, not the worker's event
loop, and only small, picklable data crosses from a CPU process to the worker.
"""
from __future__ import annotations

import asyncio
import json
import traceback
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from typing import Any, Callable, Optional

from pytaskq import context, workflows
from pytaskq.core import queueing

MAX_TRACEBACK = 65_536      # bytes of a traceback kept for the trace


@dataclass(frozen=True)
class Returned:
    """The task returned."""
    result: str                             # as stored; "" when it isn't
    dropped: str = ""                       # why it isn't stored, or ""
    next_input: Optional[str] = None        # workflow steps: JSON for the next stage; None when it can't be passed on
    changed: tuple = ()                     # what had to change to store it: "nan", "text"


@dataclass(frozen=True)
class Raised:
    """The task raised."""
    error: str                              # "Type: message"
    permanent: bool = False                 # retrying can't help
    type_name: str = ""
    traceback: str = ""


@dataclass(frozen=True)
class Packed:
    """`func`, giving back a Returned or a Raised. Picklable when `func` is."""
    func: Callable
    max_bytes: int = 0                      # MAX_RESULT_BYTES (0: no limit)
    workflow_step: bool = False

    def __call__(self, *args, **kwargs):
        try:
            value = context.finish_value(self.func(*args, **kwargs))
        except BaseException as e:
            return raised(e)
        return self.returned(value)

    def returned(self, value: Any) -> Returned:
        """Never raises: the task's work is done, so a result that can't be stored doesn't fail (or rerun) it."""
        try:
            return self._encode(value)
        except BaseException as e:
            return Returned("", f"The result couldn't be stored ({_describe(e)}). The task itself finished.")

    def _encode(self, value: Any) -> Returned:
        limit = self.max_bytes
        if limit > 0 and isinstance(value, str) and len(value) > limit:
            return self._too_big(f"{len(value):,} characters, over MAX_RESULT_BYTES ({limit:,})")
        if limit > 0 and _over(value, limit):
            return self._too_big(f"over MAX_RESULT_BYTES ({limit:,} bytes)")
        encoded, changed = queueing.encode_result_noted(value)
        if limit > 0:
            size = len(encoded.encode("utf-8", "replace"))
            if size > limit:
                return self._too_big(f"{size:,} bytes, over MAX_RESULT_BYTES ({limit:,})")
        return Returned(encoded, next_input=workflows.result_json(value, encoded) if self.workflow_step else None,
                        changed=tuple(changed))

    @staticmethod
    def _too_big(size: str) -> Returned:
        return Returned("", f"The result was {size}, so it wasn't stored. Save large output elsewhere (a file, S3) "
                            f"and return its location instead.")


def raised(exc: BaseException) -> Raised:
    """An exception as text. Never raises, whatever the exception does when it's read."""
    if not isinstance(exc, Exception):
        exc = context.exited(exc)
    try:
        trace = "".join(traceback.format_exception(type(exc), exc, exc.__traceback__))
        trace = queueing.cut_text(queueing.clean_text(trace), MAX_TRACEBACK)
    except BaseException:
        trace = ""
    return Raised(_describe(exc), context.is_permanent(exc), type(exc).__name__, trace)


def _describe(exc: BaseException) -> str:
    try:
        return queueing.error_text(exc)
    except BaseException:
        return f"{type(exc).__name__}: (its message couldn't be read)"


# ── Size, without encoding everything ────────────────────────────────────────

FEW = 2_000                 # values in a result that's always cheap to encode in one go


def is_small(value: Any, max_chars: int = 100_000) -> bool:
    """Whether encoding `value` takes no noticeable time: a few plain values, not much text."""
    left, stack = FEW, [value]
    while stack:
        item = stack.pop()
        left -= 1
        kind = type(item)                   # exact types: a subclass may run the task's code when it's read
        if kind is str:
            max_chars -= len(item)
        elif kind in (dict, list, tuple):
            if len(item) > left:
                return False
            stack.extend(item)
            if kind is dict:
                stack.extend(item.values())
        elif not (item is None or kind in (bool, int, float)):
            return False
        if left < 0 or max_chars < 0:
            return False
    return True


def _over(value: Any, limit: int) -> bool:
    """
    Whether `value` takes more than `limit` bytes as JSON, found out by encoding it piece by piece and
    stopping at the limit. In pieces, so other threads (the event loop) keep running meanwhile.
    """
    if is_small(value, limit):
        return False
    size = 0
    try:
        for piece in json.JSONEncoder(default=queueing.safe_str).iterencode(value):
            size += len(piece)              # ASCII only: characters are bytes
            if size > limit:
                return True
    except Exception:
        pass                                # not JSON as it is: encode_result_noted() stores its text
    return False


async def off_the_loop(func: Callable, *args) -> Any:
    """Call `func` in a thread of its own pool (not the loop's default one, which task code can fill up)."""
    return await asyncio.get_running_loop().run_in_executor(_threads(), func, *args)


_pool: Optional[ThreadPoolExecutor] = None


def _threads() -> ThreadPoolExecutor:
    global _pool
    if _pool is None:
        _pool = ThreadPoolExecutor(4, thread_name_prefix="pytaskq-pack")
    return _pool
