import pytest

from task_queue import JobQueue


class FakeClock:
    """A clock the test drives by hand.

    Every durability property in this queue is a statement about time:
    "the job comes back after the visibility timeout", "the retry waits
    for the backoff". Sleeping for real would make the suite slow and
    flaky, so time is an injected dependency everywhere.
    """

    def __init__(self, start: float = 1_700_000_000.0) -> None:
        self.now = start

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> float:
        self.now += seconds
        return self.now


@pytest.fixture
def clock() -> FakeClock:
    return FakeClock()


@pytest.fixture
def q(clock):
    queue = JobQueue(clock=clock)
    yield queue
    queue.close()
