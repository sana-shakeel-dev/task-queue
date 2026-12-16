import threading
import time

from task_queue import JobQueue, WorkerPool


def test_a_job_is_handed_to_exactly_one_worker():
    """The claim race, run for real.

    Eight threads hammer a queue of 400 jobs. If ``claim`` had a
    read-then-write gap, two workers would see the same row and the
    recorded ids would contain duplicates.
    """
    q = JobQueue()
    try:
        for i in range(400):
            q.enqueue("work", {"task": "noop", "i": i})

        seen: list[str] = []
        guard = threading.Lock()

        def handler(job):
            with guard:
                seen.append(job.id)

        pool = WorkerPool(q, "work", size=8, poll_interval=0.001)
        pool.register("noop", handler)
        with pool:
            deadline = time.time() + 20
            while q.counts("work")["done"] < 400 and time.time() < deadline:
                time.sleep(0.01)

        assert len(seen) == 400
        assert len(set(seen)) == 400, "a job was delivered twice"
        assert q.counts("work") == {"pending": 0, "claimed": 0, "done": 400, "dead": 0}
    finally:
        q.close()


def test_pool_totals_add_up_across_workers():
    q = JobQueue()
    try:
        for i in range(60):
            q.enqueue("work", {"task": "noop" if i % 3 else "missing"})

        pool = WorkerPool(q, "work", size=4, poll_interval=0.001)
        pool.register("noop", lambda job: None)
        with pool:
            deadline = time.time() + 20
            while (q.counts("work")["done"] + q.counts("work")["dead"]) < 60 \
                    and time.time() < deadline:
                time.sleep(0.01)

        totals = pool.totals
        assert totals["succeeded"] == 40
        assert totals["dead_lettered"] == 20
        assert totals["claimed"] == 60
    finally:
        q.close()


def test_a_stopped_pool_claims_nothing_further():
    q = JobQueue()
    try:
        pool = WorkerPool(q, "work", size=2, poll_interval=0.001)
        pool.register("noop", lambda job: None)
        pool.start()
        time.sleep(0.05)
        pool.stop()

        q.enqueue("work", {"task": "noop"})
        time.sleep(0.1)
        assert q.counts("work")["pending"] == 1
    finally:
        q.close()
