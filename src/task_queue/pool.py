"""Run several workers against one queue.

Threads, not processes, because the work this queue was built for is
I/O-bound (HTTP calls, database writes) and the GIL is released for all
of it. The pool exists mainly so the concurrency guarantees in
``JobQueue.claim`` are exercised by the test suite under real contention
rather than asserted in a docstring.
"""

from __future__ import annotations

import threading
import time
from collections.abc import Callable

from .queue import JobQueue
from .worker import Handler, Worker


class WorkerPool:
    def __init__(self, queue: JobQueue, queue_name: str, size: int = 4, *,
                 visibility: float = 30.0, poll_interval: float = 0.01,
                 clock: Callable[[], float] = time.time) -> None:
        self.queue = queue
        self.queue_name = queue_name
        self.poll_interval = poll_interval
        self._stop = threading.Event()
        self._threads: list[threading.Thread] = []
        self.workers = [
            Worker(queue, name=f"worker-{i}", visibility=visibility, clock=clock)
            for i in range(size)
        ]

    def register(self, task: str, fn: Handler) -> None:
        for w in self.workers:
            w.register(task, fn)

    def _loop(self, worker: Worker) -> None:
        idle = 0
        while not self._stop.is_set():
            if worker.run_once(self.queue_name) is None:
                idle += 1
                # Back off slightly when idle so an empty queue does not
                # spin the CPU, but stay responsive when work arrives.
                self._stop.wait(min(self.poll_interval * idle, 0.1))
            else:
                idle = 0

    def start(self) -> None:
        self._stop.clear()
        self._threads = [
            threading.Thread(target=self._loop, args=(w,), daemon=True)
            for w in self.workers
        ]
        for t in self._threads:
            t.start()

    def stop(self, timeout: float = 5.0) -> None:
        self._stop.set()
        for t in self._threads:
            t.join(timeout=timeout)
        self._threads = []

    def __enter__(self) -> WorkerPool:
        self.start()
        return self

    def __exit__(self, *exc: object) -> None:
        self.stop()

    @property
    def totals(self) -> dict[str, int]:
        return {
            "claimed": sum(w.stats.claimed for w in self.workers),
            "succeeded": sum(w.stats.succeeded for w in self.workers),
            "retried": sum(w.stats.retried for w in self.workers),
            "dead_lettered": sum(w.stats.dead_lettered for w in self.workers),
        }
