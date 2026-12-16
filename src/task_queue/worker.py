"""Worker loop and handler registry.

A worker is deliberately small: claim, run, ack or nack. Everything that
makes delivery reliable lives in the queue, so a worker crashing at any
point is safe — the visibility timeout returns the job.

The one thing a worker must get right is **not acking work it did not
finish**. That is why `run_once` acks only after the handler returns, and
treats any exception as a nack.
"""

from __future__ import annotations

import time
from collections.abc import Callable
from dataclasses import dataclass, field

from .queue import Job, JobQueue, Status

Handler = Callable[[Job], None]


class PermanentFailure(Exception):
    """Raised by a handler when retrying cannot help.

    A malformed payload will fail identically on every attempt, so
    burning five retries on it only delays the dead-letter and occupies a
    worker. Handlers raise this to skip straight to dead-letter.
    """


@dataclass
class WorkerStats:
    claimed: int = 0
    succeeded: int = 0
    retried: int = 0
    dead_lettered: int = 0
    handler_missing: int = 0
    durations: list[float] = field(default_factory=list)


class Worker:
    def __init__(self, queue: JobQueue, name: str = "worker",
                 visibility: float = 30.0,
                 clock: Callable[[], float] = time.time) -> None:
        self.queue = queue
        self.name = name
        self.visibility = visibility
        self._handlers: dict[str, Handler] = {}
        self._clock = clock
        self.stats = WorkerStats()

    def handler(self, task: str) -> Callable[[Handler], Handler]:
        def register(fn: Handler) -> Handler:
            self._handlers[task] = fn
            return fn
        return register

    def register(self, task: str, fn: Handler) -> None:
        self._handlers[task] = fn

    def run_once(self, queue_name: str) -> Job | None:
        """Claim and process a single job. Returns the job, or None."""
        job = self.queue.claim(queue_name, visibility=self.visibility)
        if job is None:
            return None
        self.stats.claimed += 1

        task = job.payload.get("task")
        fn = self._handlers.get(task)
        if fn is None:
            # An unroutable job is permanently unroutable for this
            # worker build; retrying wastes attempts.
            self.stats.handler_missing += 1
            self._fail(job, f"no handler for task {task!r}", permanent=True)
            return job

        started = self._clock()
        try:
            fn(job)
        except PermanentFailure as exc:
            self._fail(job, str(exc), permanent=True)
        except Exception as exc:  # noqa: BLE001 - worker must not die
            self._fail(job, f"{type(exc).__name__}: {exc}")
        else:
            self.queue.ack(job.id)
            self.stats.succeeded += 1
            self.stats.durations.append(self._clock() - started)
        return job

    def _fail(self, job: Job, error: str, *, permanent: bool = False) -> None:
        if permanent:
            self.queue.kill(job.id, error)
            self.stats.dead_lettered += 1
            return
        outcome = self.queue.nack(job.id, error)
        if outcome is Status.DEAD:
            self.stats.dead_lettered += 1
        else:
            self.stats.retried += 1

    def drain(self, queue_name: str, max_jobs: int = 1000) -> int:
        """Process until the queue yields nothing. Returns jobs handled."""
        handled = 0
        while handled < max_jobs:
            if self.run_once(queue_name) is None:
                break
            handled += 1
        return handled
