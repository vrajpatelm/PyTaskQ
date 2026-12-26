"""The one rule for repeated warnings."""
import time
from unittest.mock import patch

from pytaskq.core.throttle import Throttle


def test_a_warning_is_said_once_per_period_and_again_after_it():
    say, now = Throttle(), [100.0]
    with patch.object(time, "monotonic", lambda: now[0]):
        assert say.ready("x", 30), "the first time is said"
        assert not say.ready("x", 30), "a repeat inside the period isn't"
        assert say.ready("y", 30), "another key has its own period"
        now[0] += 30
        assert say.ready("x", 30), "said again once the period has passed"


def test_mark_counts_as_said_and_clear_forgets_everything():
    say = Throttle()
    say.mark("blocked")
    assert not say.ready("blocked", 30), "something else already covered it"
    say.clear()
    assert say.ready("blocked", 30), "a new run starts fresh"
