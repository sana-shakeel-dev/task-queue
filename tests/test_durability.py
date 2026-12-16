"""Properties that only show up across connections, processes or restarts.

The tests above use a single in-memory queue, which hides the cases that
matter most in production: two API replicas writing the same database,
and a worker that is killed between claim and ack.
"""
import subprocess
import sys
import threading

from task_queue import JobQueue, Status


def _open(path, clock=None):
    return JobQueue(path, clock=clock) if clock else JobQueue(path)


def test_wal_is_enabled(tmp_path):
    """WAL is what lets a reader run while a writer holds the database.

    Without it, every ``counts()`` call from a metrics endpoint would
    block the workers.
    """
    q = _open(str(tmp_path / "j.db"))
    try:
        mode = q._db.execute("PRAGMA journal_mode").fetchone()[0]
        assert mode.lower() == "wal"
    finally:
        q.close()


def test_two_connections_cannot_both_win_an_idempotency_key(tmp_path):
    """Sixteen threads, eight connections, one key.

    The in-process SELECT guard cannot help here: each connection has its
    own lock. Exactly one row may exist, and every caller must be handed
    the same id.
    """
    path = str(tmp_path / "j.db")
    seed = _open(path)
    seed.close()

    results: list[str] = []
    errors: list[BaseException] = []
    guard = threading.Lock()
    start = threading.Barrier(16)

    def attempt():
        q = _open(path)
        try:
            start.wait(timeout=10)
            job_id = q.enqueue("orders", {"task": "charge"},
                               idempotency_key="order-42")
            with guard:
                results.append(job_id)
        except BaseException as exc:  # noqa: BLE001 - reported below
            with guard:
                errors.append(exc)
        finally:
            q.close()

    threads = [threading.Thread(target=attempt) for _ in range(16)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=20)

    assert not errors, f"enqueue raised: {errors[:3]}"
    assert len(set(results)) == 1, "the same key produced two different jobs"

    check = _open(path)
    try:
        assert check.counts("orders")["pending"] == 1
    finally:
        check.close()


def test_two_connections_cannot_both_claim_one_job(tmp_path):
    """Eight connections race for 200 jobs; nobody may be served twice."""
    path = str(tmp_path / "j.db")
    seed = _open(path)
    for i in range(200):
        seed.enqueue("work", {"task": "noop", "i": i})
    seed.close()

    claimed: list[str] = []
    guard = threading.Lock()
    start = threading.Barrier(8)

    def drain():
        q = _open(path)
        try:
            start.wait(timeout=10)
            while True:
                job = q.claim("work", visibility=300)
                if job is None:
                    break
                with guard:
                    claimed.append(job.id)
                q.ack(job.id)
        finally:
            q.close()

    threads = [threading.Thread(target=drain) for _ in range(8)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=60)

    assert len(claimed) == 200
    assert len(set(claimed)) == 200, "a job was claimed by two connections"


def test_state_survives_a_real_process_kill(tmp_path):
    """Kill a worker mid-job; the queue must still know the job is live.

    This is the one case a mocked clock cannot prove. A child process
    claims a job with a long visibility window and is terminated without
    cleanup. Back in the parent, the row is still ``claimed`` -- the data
    reached disk before the process died, which is the whole point of a
    durable queue.
    """
    path = str(tmp_path / "j.db")
    seed = _open(path)
    job_id = seed.enqueue("work", {"task": "charge"})
    seed.close()

    child = subprocess.run(
        [sys.executable, "-I", "-c",
         "import sys;from task_queue import JobQueue;"
         "q=JobQueue(sys.argv[1]);j=q.claim('work',visibility=600);"
         "print(j.id);sys.stdout.flush();import os;os._exit(9)",
         path],
        capture_output=True, text=True, timeout=60,
    )
    assert child.stdout.strip() == job_id
    assert child.returncode == 9, "the child was expected to die uncleanly"

    after = _open(path)
    try:
        job = after.get(job_id)
        assert job.status is Status.CLAIMED
        assert job.attempts == 1
        assert after.claim("work") is None, "still inside the visibility window"
    finally:
        after.close()


def test_a_dead_letter_survives_a_restart(tmp_path):
    path = str(tmp_path / "j.db")
    first = _open(path)
    job_id = first.enqueue("work", {"task": "charge"}, max_attempts=1)
    first.claim("work")
    first.nack(job_id, "card declined")
    first.close()

    second = _open(path)
    try:
        dead = second.dead_letters("work")
        assert [j.id for j in dead] == [job_id]
        assert dead[0].last_error == "card declined"
    finally:
        second.close()


def test_the_legacy_claim_path_behaves_identically(tmp_path):
    """Cover the pre-3.35 fallback on machines whose SQLite has RETURNING.

    CI runners and developer laptops ship different SQLite builds. Only
    one branch of ``claim`` would otherwise ever be executed, and it
    would not be the same branch everywhere.
    """
    path = str(tmp_path / "j.db")
    q = _open(path)
    try:
        q._returning = False
        ids = [q.enqueue("work", {"task": "noop", "i": i}) for i in range(5)]

        claimed = []
        for _ in range(5):
            job = q.claim("work", visibility=300)
            assert job is not None
            assert job.status is Status.CLAIMED
            assert job.attempts == 1
            claimed.append(job.id)

        assert sorted(claimed) == sorted(ids)
        assert q.claim("work") is None
    finally:
        q.close()
