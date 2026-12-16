import pytest

from task_queue import PermanentFailure, Status, Worker


def test_worker_runs_the_registered_handler(q):
    seen = []
    w = Worker(q)
    w.register("send", lambda job: seen.append(job.payload["to"]))
    q.enqueue("email", {"task": "send", "to": "a@example.com"})

    w.run_once("email")
    assert seen == ["a@example.com"]
    assert w.stats.succeeded == 1


def test_the_handler_decorator_registers_by_task_name(q):
    w = Worker(q)
    calls = []

    @w.handler("send")
    def _send(job):
        calls.append(job.id)

    q.enqueue("email", {"task": "send"})
    w.run_once("email")
    assert len(calls) == 1


def test_run_once_returns_none_when_there_is_nothing_to_do(q):
    assert Worker(q).run_once("email") is None


def test_a_successful_job_is_acked(q, clock):
    job_id = q.enqueue("email", {"task": "send"})
    w = Worker(q, visibility=5)
    w.register("send", lambda job: None)
    w.run_once("email")

    assert q.get(job_id).status is Status.DONE
    clock.advance(100)
    assert q.claim("email") is None


def test_a_raising_handler_leaves_the_job_for_retry(q, clock):
    job_id = q.enqueue("email", {"task": "send"})
    w = Worker(q)

    @w.handler("send")
    def _boom(job):
        raise RuntimeError("upstream timeout")

    w.run_once("email")
    assert w.stats.retried == 1
    job = q.get(job_id)
    assert job.status is Status.PENDING
    assert "RuntimeError: upstream timeout" == job.last_error


def test_a_worker_does_not_die_on_a_handler_exception(q):
    w = Worker(q)
    w.register("send", lambda job: 1 / 0)
    for _ in range(3):
        q.enqueue("email", {"task": "send"})
    # Three jobs, three failures, no exception escapes the loop.
    for _ in range(3):
        w.run_once("email")
    assert w.stats.retried == 3


def test_permanent_failure_skips_straight_to_dead_letter(q):
    job_id = q.enqueue("email", {"task": "send"}, max_attempts=10)
    w = Worker(q)

    @w.handler("send")
    def _bad(job):
        raise PermanentFailure("payload has no recipient")

    w.run_once("email")
    assert q.get(job_id).status is Status.DEAD
    assert q.get(job_id).attempts == 1, "the retry budget was not burned"
    assert w.stats.dead_lettered == 1


def test_an_unroutable_task_is_dead_lettered_not_retried(q):
    job_id = q.enqueue("email", {"task": "nobody-handles-this"})
    w = Worker(q)
    w.run_once("email")

    assert w.stats.handler_missing == 1
    job = q.get(job_id)
    assert job.status is Status.DEAD
    assert "no handler" in job.last_error


def test_exhausting_retries_counts_as_a_dead_letter(q, clock):
    q.enqueue("email", {"task": "send"}, max_attempts=2)
    w = Worker(q)
    w.register("send", lambda job: 1 / 0)

    w.run_once("email")
    clock.advance(1_000)
    w.run_once("email")

    assert w.stats.retried == 1
    assert w.stats.dead_lettered == 1


def test_a_crashed_worker_hands_its_job_to_the_next_one(q, clock):
    """The end-to-end at-least-once story.

    Worker A claims a job and is killed mid-handler, so it never acks.
    Worker B picks the job up once the visibility timeout lapses and
    completes it. The job runs twice in total, which is exactly what
    at-least-once promises -- and why handlers must be idempotent.
    """
    runs = []
    q.enqueue("email", {"task": "charge", "order": "o-1"})

    a = Worker(q, name="a", visibility=30)

    @a.handler("charge")
    def _crash(job):
        runs.append(("a", job.payload["order"]))
        raise SystemExit("process killed")

    with pytest.raises(SystemExit):
        a.run_once("email")

    assert q.claim("email") is None, "A's claim is still held"
    clock.advance(31)

    b = Worker(q, name="b", visibility=30)
    b.register("charge", lambda job: runs.append(("b", job.payload["order"])))
    b.run_once("email")

    assert runs == [("a", "o-1"), ("b", "o-1")]
    assert q.counts("email")["done"] == 1


def test_drain_processes_everything_then_stops(q):
    for i in range(7):
        q.enqueue("email", {"task": "send", "i": i})
    w = Worker(q)
    w.register("send", lambda job: None)

    assert w.drain("email") == 7
    assert q.counts("email")["done"] == 7


def test_drain_respects_its_ceiling(q):
    for i in range(10):
        q.enqueue("email", {"task": "send", "i": i})
    w = Worker(q)
    w.register("send", lambda job: None)
    assert w.drain("email", max_jobs=4) == 4
    assert q.counts("email")["pending"] == 6


def test_worker_records_handler_duration(q, clock):
    q.enqueue("email", {"task": "send"})
    w = Worker(q, clock=clock)
    w.register("send", lambda job: clock.advance(0.25))
    w.run_once("email")
    assert w.stats.durations == [pytest.approx(0.25)]
