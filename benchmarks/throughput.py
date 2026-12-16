"""Measure what the queue actually does, not what the README hopes.

Four questions, in the order they came up while building this:

  1. How many jobs a second can one process push through it?
  2. Does adding workers help, given SQLite serialises writers?
  3. Under induced failures, does every job reach a terminal state --
     and does the at-least-once guarantee hold with no job lost?
  4. What does the retry schedule actually look like in wall-clock time?

Run: python benchmarks/throughput.py
"""
from __future__ import annotations

import os
import random
import statistics
import tempfile
import threading
import time

from task_queue import JobQueue, Worker, WorkerPool, backoff_delay

JOBS = 20_000


def _tmpdb(name: str) -> str:
    return os.path.join(tempfile.mkdtemp(prefix="tqbench-"), name)


def bench_single_thread() -> None:
    print("1. Single-process throughput (file-backed, WAL)")
    path = _tmpdb("a.db")
    q = JobQueue(path)

    t0 = time.perf_counter()
    for i in range(JOBS):
        q.enqueue("work", {"task": "noop", "i": i})
    enq = time.perf_counter() - t0

    w = Worker(q, visibility=300)
    w.register("noop", lambda job: None)
    t0 = time.perf_counter()
    done = w.drain("work", max_jobs=JOBS)
    deq = time.perf_counter() - t0

    assert done == JOBS
    print(f"   enqueue        {JOBS/enq:10,.0f} jobs/sec   ({JOBS:,} jobs in {enq:.2f}s)")
    print(f"   claim + ack    {JOBS/deq:10,.0f} jobs/sec   ({JOBS:,} jobs in {deq:.2f}s)")
    print(f"   round trip     {JOBS/(enq+deq):10,.0f} jobs/sec end to end")
    q.close()
    print()


def bench_contention() -> None:
    print("2. Does adding workers help? (5,000 jobs, shared database)")
    print("   workers   jobs/sec   vs 1 worker")
    base = None
    for size in (1, 2, 4, 8):
        path = _tmpdb(f"c{size}.db")
        q = JobQueue(path)
        n = 5_000
        for i in range(n):
            q.enqueue("work", {"task": "noop", "i": i})

        pool = WorkerPool(q, "work", size=size, poll_interval=0.0005)
        pool.register("noop", lambda job: None)
        t0 = time.perf_counter()
        with pool:
            deadline = time.time() + 120
            while q.counts("work")["done"] < n and time.time() < deadline:
                time.sleep(0.002)
        elapsed = time.perf_counter() - t0
        rate = n / elapsed
        base = base or rate
        print(f"   {size:>7}   {rate:8,.0f}   {rate/base:>6.2f}x")
        q.close()
    print("   SQLite serialises writers, so this measures contention cost,")
    print("   not parallel speedup. The pool exists for I/O-bound handlers.")
    print()


def bench_reliability() -> None:
    print("3. Reliability under a 30% transient failure rate")
    path = _tmpdb("r.db")
    q = JobQueue(path)
    n = 5_000
    rng = random.Random(20240517)
    for i in range(n):
        q.enqueue("work", {"task": "flaky", "i": i}, max_attempts=5)

    runs: dict[int, int] = {}
    guard = threading.Lock()

    def flaky(job):
        i = job.payload["i"]
        with guard:
            runs[i] = runs.get(i, 0) + 1
        if rng.random() < 0.30:
            raise RuntimeError("simulated upstream 503")

    # A short backoff keeps the benchmark to a few seconds; the schedule
    # itself is measured in section 4.
    import task_queue.queue as qmod
    original = qmod.backoff_delay
    qmod.backoff_delay = lambda attempt, base=0.002, cap=0.05, jitter=0.0: \
        min(cap, base * (2 ** max(0, attempt - 1)))
    try:
        pool = WorkerPool(q, "work", size=4, poll_interval=0.0005)
        pool.register("flaky", flaky)
        t0 = time.perf_counter()
        with pool:
            deadline = time.time() + 180
            while time.time() < deadline:
                c = q.counts("work")
                if c["done"] + c["dead"] >= n:
                    break
                time.sleep(0.002)
        elapsed = time.perf_counter() - t0
    finally:
        qmod.backoff_delay = original

    c = q.counts("work")
    attempts = sum(runs.values())
    print(f"   jobs submitted      {n:,}")
    print(f"   completed           {c['done']:,}")
    print(f"   dead-lettered       {c['dead']:,}")
    print(f"   lost                {n - c['done'] - c['dead']:,}")
    print(f"   handler invocations {attempts:,}  ({attempts/n:.2f} per job)")
    print(f"   max attempts seen   {max(runs.values())}")
    print(f"   wall clock          {elapsed:.2f}s")
    assert c["done"] + c["dead"] == n, "a job went missing"
    assert len(runs) == n, "a job was never delivered"
    q.close()
    print()


def bench_backoff() -> None:
    print("4. Retry schedule actually produced (base=1s, cap=300s)")
    cumulative = 0.0
    rows = []
    for attempt in range(1, 9):
        d = backoff_delay(attempt)
        cumulative += d
        rows.append((attempt, d, cumulative))
    print("   attempt   wait      total elapsed")
    for attempt, d, total in rows:
        print(f"   {attempt:>7}   {d:>6.0f}s   {total:>10.0f}s")
    print(f"   a job with max_attempts=5 is dead-lettered after "
          f"{rows[4][2]:.0f}s of retrying")
    spread = [backoff_delay(4, jitter=random.Random(s).uniform(-0.2, 0.2))
              for s in range(500)]
    print(f"   with +/-20% jitter, attempt 4 spreads over "
          f"{min(spread):.1f}s - {max(spread):.1f}s "
          f"(stdev {statistics.stdev(spread):.2f}s)")
    print()


if __name__ == "__main__":
    print("=" * 66)
    print("task-queue benchmarks")
    print("=" * 66)
    print()
    bench_single_thread()
    bench_contention()
    bench_reliability()
    bench_backoff()
