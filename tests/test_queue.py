import pytest

from task_queue import JobQueue, Status, backoff_delay


def test_enqueue_then_claim_returns_the_payload(q):
    q.enqueue("email", {"task": "welcome", "to": "a@example.com"})
    job = q.claim("email")
    assert job is not None
    assert job.payload["to"] == "a@example.com"
    assert job.status is Status.CLAIMED
    assert job.attempts == 1


def test_claim_on_empty_queue_returns_none(q):
    assert q.claim("email") is None


def test_queues_are_isolated(q):
    q.enqueue("email", {"task": "a"})
    assert q.claim("sms") is None
    assert q.claim("email") is not None


def test_a_claimed_job_is_invisible_to_other_workers(q):
    q.enqueue("email", {"task": "a"})
    assert q.claim("email", visibility=30) is not None
    assert q.claim("email", visibility=30) is None


def test_visibility_timeout_returns_an_abandoned_job(q, clock):
    """The crash-recovery guarantee, stated as a test.

    A worker claims a job and dies without acking. Nothing runs any
    recovery process; the next claim after the deadline simply finds the
    row claimable again.
    """
    job_id = q.enqueue("email", {"task": "a"})
    first = q.claim("email", visibility=30)
    assert first.id == job_id

    clock.advance(29)
    assert q.claim("email") is None, "still inside the visibility window"

    clock.advance(2)
    second = q.claim("email")
    assert second is not None
    assert second.id == job_id
    assert second.attempts == 2, "the redelivery counts as an attempt"


def test_extend_keeps_a_long_job_from_being_redelivered(q, clock):
    q.enqueue("email", {"task": "a"})
    job = q.claim("email", visibility=30)
    clock.advance(25)
    q.extend(job.id, 60)
    clock.advance(20)  # past the original deadline, inside the extended one
    assert q.claim("email") is None


def test_ack_removes_the_job_for_good(q, clock):
    job_id = q.enqueue("email", {"task": "a"})
    job = q.claim("email", visibility=10)
    q.ack(job.id)
    clock.advance(1_000)
    assert q.claim("email") is None
    assert q.get(job_id).status is Status.DONE


def test_delayed_jobs_are_not_claimable_early(q, clock):
    q.enqueue("email", {"task": "a"}, delay=60)
    assert q.claim("email") is None
    clock.advance(61)
    assert q.claim("email") is not None


def test_claim_order_is_by_availability_not_insertion(q, clock):
    q.enqueue("email", {"task": "later"}, delay=10)
    q.enqueue("email", {"task": "now"})
    assert q.claim("email").payload["task"] == "now"
    clock.advance(11)
    assert q.claim("email").payload["task"] == "later"


# -- idempotency ------------------------------------------------------

def test_duplicate_idempotency_key_returns_the_same_job(q):
    a = q.enqueue("email", {"task": "a"}, idempotency_key="order-1")
    b = q.enqueue("email", {"task": "a"}, idempotency_key="order-1")
    assert a == b
    assert q.counts("email")["pending"] == 1


def test_idempotency_is_scoped_per_queue(q):
    a = q.enqueue("email", {"task": "a"}, idempotency_key="order-1")
    b = q.enqueue("sms", {"task": "a"}, idempotency_key="order-1")
    assert a != b


def test_idempotency_key_is_reusable_once_the_job_is_dead(q):
    first = q.enqueue("email", {"task": "a"}, idempotency_key="order-1")
    q.kill(first, "bad payload")
    second = q.enqueue("email", {"task": "a"}, idempotency_key="order-1")
    assert second != first


def test_a_null_idempotency_key_never_collides(q):
    ids = {q.enqueue("email", {"task": "a"}) for _ in range(5)}
    assert len(ids) == 5


# -- retries and dead-lettering ---------------------------------------

def test_nack_reschedules_with_backoff(q, clock):
    q.enqueue("email", {"task": "a"})
    job = q.claim("email")
    q.nack(job.id, "upstream 503")

    assert q.claim("email") is None, "backoff has not elapsed"
    clock.advance(backoff_delay(1) + 0.1)
    again = q.claim("email")
    assert again.id == job.id
    assert again.last_error == "upstream 503"


def test_repeated_failure_ends_in_the_dead_letter_queue(q, clock):
    job_id = q.enqueue("email", {"task": "a"}, max_attempts=3)
    for attempt in range(1, 4):
        clock.advance(1_000)
        job = q.claim("email")
        assert job is not None, f"attempt {attempt} should be claimable"
        outcome = q.nack(job.id, f"failure {attempt}")
    assert outcome is Status.DEAD
    assert q.get(job_id).status is Status.DEAD

    clock.advance(100_000)
    assert q.claim("email") is None, "a dead job is never redelivered"


def test_dead_letters_are_listed_with_the_final_error(q, clock):
    q.enqueue("email", {"task": "a"}, max_attempts=2)
    for i in range(2):
        clock.advance(1_000)
        q.nack(q.claim("email").id, f"boom {i}")
    dead = q.dead_letters("email")
    assert len(dead) == 1
    assert dead[0].last_error == "boom 1"


def test_replay_returns_a_dead_job_with_a_fresh_budget(q, clock):
    job_id = q.enqueue("email", {"task": "a"}, max_attempts=2)
    for _i in range(2):
        clock.advance(1_000)
        q.nack(q.claim("email").id, "boom")
    assert q.get(job_id).status is Status.DEAD

    q.replay(job_id)
    job = q.claim("email")
    assert job.id == job_id
    assert job.attempts == 1, "the attempt budget is reset"


def test_replay_ignores_a_job_that_is_not_dead(q):
    job_id = q.enqueue("email", {"task": "a"})
    q.replay(job_id)
    assert q.get(job_id).status is Status.PENDING


def test_kill_skips_the_remaining_retries(q):
    job_id = q.enqueue("email", {"task": "a"}, max_attempts=10)
    job = q.claim("email")
    q.kill(job.id, "unparseable")
    assert q.get(job_id).status is Status.DEAD
    assert q.get(job_id).attempts == 1


def test_nack_on_an_unknown_job_raises(q):
    with pytest.raises(KeyError):
        q.nack("no-such-job")


# -- backoff ----------------------------------------------------------

def test_backoff_doubles_then_stops_at_the_cap():
    assert [backoff_delay(n, base=1, cap=16) for n in range(1, 7)] == [
        1, 2, 4, 8, 16, 16
    ]


def test_backoff_jitter_spreads_the_retry():
    assert backoff_delay(3, base=1, jitter=0.5) == pytest.approx(6.0)


def test_backoff_handles_a_zeroth_attempt():
    assert backoff_delay(0, base=1) == 1.0


# -- bookkeeping ------------------------------------------------------

def test_counts_reports_every_status(q, clock):
    q.enqueue("email", {"task": "pending"})
    q.ack(q.claim("email").id)
    q.enqueue("email", {"task": "claimed"})
    q.claim("email")
    q.enqueue("email", {"task": "dead"}, max_attempts=1)
    clock.advance(1)
    q.nack(q.claim("email").id, "x")
    q.enqueue("email", {"task": "waiting"})

    counts = q.counts("email")
    assert counts == {"pending": 1, "claimed": 1, "done": 1, "dead": 1}


def test_get_returns_none_for_an_unknown_id(q):
    assert q.get("nope") is None


def test_payloads_survive_a_round_trip_through_storage(q):
    payload = {"task": "x", "nested": {"a": [1, 2, {"b": None}]}, "u": "ü"}
    q.enqueue("email", payload)
    assert q.claim("email").payload == payload


def test_a_file_backed_queue_survives_reopening(tmp_path, clock):
    path = str(tmp_path / "jobs.db")
    first = JobQueue(path, clock=clock)
    job_id = first.enqueue("email", {"task": "a"}, idempotency_key="k")
    first.close()

    second = JobQueue(path, clock=clock)
    try:
        assert second.get(job_id).payload["task"] == "a"
        # The uniqueness constraint is in the schema, not in memory.
        assert second.enqueue("email", {"task": "a"}, idempotency_key="k") == job_id
    finally:
        second.close()
