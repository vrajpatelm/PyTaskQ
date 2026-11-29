"""Tasks for test_v071.py: module level, so CPU processes can import them."""

from pytaskq import Unrecoverable


class BadInput(Unrecoverable):
    """An Unrecoverable that can't be rebuilt from its pickled arguments (two required ones)."""

    def __init__(self, field, why):
        super().__init__(f"{field}: {why}")
        self.field = field


def reject(n=0):
    raise BadInput("n", "must be positive")


def plain_failure(n=0):
    raise ValueError("try again")
