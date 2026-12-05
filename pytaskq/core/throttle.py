"""Say something at most once every so often: one rule for every repeated warning."""
from __future__ import annotations

import threading
import time
from typing import Hashable


class Throttle:
    """
    `ready(key, every)` is True at most once every `every` seconds per key (the first call is True).
    Safe to share between the event loop and the heartbeat thread.
    """

    def __init__(self) -> None:
        self._last: dict[Hashable, float] = {}
        self._lock = threading.Lock()

    def ready(self, key: Hashable, every: float) -> bool:
        now = time.monotonic()
        with self._lock:
            if now - self._last.get(key, float("-inf")) < every:
                return False
            self._last[key] = now
            return True

    def mark(self, key: Hashable) -> None:
        """Count `key` as said just now (something else covered it)."""
        with self._lock:
            self._last[key] = time.monotonic()

    def clear(self) -> None:
        with self._lock:
            self._last.clear()
