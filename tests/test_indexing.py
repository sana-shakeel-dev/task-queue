"""Guard the query plan, not just the answer.

A missing index does not fail a test -- it makes the queue quadratic and
everything still passes. These tests assert on EXPLAIN QUERY PLAN so a
schema change that reintroduces a full scan or a sort fails loudly.
"""
import time

import pytest

from task_queue import JobQueue


def plan(q: JobQueue, sql: str, params: tuple) -> str:
    rows = q._db.execute("EXPLAIN QUERY PLAN " + sql, params).fetchall()
    return "\n".join(r[-1] for r in rows)


CLAIM_SQL = (
    "SELECT id FROM jobs WHERE queue=? AND status IN ('pending','claimed') "
    "AND visible_at<=? ORDER BY visible_at LIMIT 1"
)


def test_claim_is_a_single_index_seek(q):
    p = plan(q, CLAIM_SQL, ("work", 0.0))
    assert "jobs_claimable" in p, p
    assert "SCAN" not in p, f"claim fell back to a table scan:\n{p}"
    assert "TEMP B-TREE" not in p, (
        "claim is sorting rows on every call -- this is the quadratic "
        f"drain bug:\n{p}"
    )


def test_dead_letter_listing_is_indexed(q):
    p = plan(
        q,
        "SELECT * FROM jobs WHERE queue=? AND status='dead' ORDER BY created_at",
        ("work",),
    )
    assert "TEMP B-TREE" not in p, p


def test_idempotency_lookup_is_indexed(q):
    p = plan(
        q,
        "SELECT id FROM jobs WHERE queue=? AND idempotency_key=? "
        "AND status != 'dead'",
        ("work", "k"),
    )
    assert "jobs_idem" in p, p


def test_visible_at_tracks_the_claim_deadline(q, clock):
    """visible_at is only correct if every writer maintains it."""
    job_id = q.enqueue("work", {"task": "a"}, delay=5)
    assert q._db.execute(
        "SELECT visible_at, available_at FROM jobs WHERE id=?", (job_id,)
    ).fetchone()[:] == (clock.now + 5, clock.now + 5)

    clock.advance(6)
    job = q.claim("work", visibility=30)
    row = q._db.execute(
        "SELECT visible_at, claimed_until FROM jobs WHERE id=?", (job_id,)
    ).fetchone()
    assert row["visible_at"] == row["claimed_until"] == clock.now + 30

    q.extend(job.id, 15)
    row = q._db.execute(
        "SELECT visible_at, claimed_until FROM jobs WHERE id=?", (job_id,)
    ).fetchone()
    assert row["visible_at"] == row["claimed_until"] == clock.now + 45

    clock.advance(1_000)
    q.nack(job.id, "x")
    row = q._db.execute(
        "SELECT visible_at, available_at FROM jobs WHERE id=?", (job_id,)
    ).fetchone()
    assert row["visible_at"] == row["available_at"]


def test_replay_resets_visibility(q, clock):
    job_id = q.enqueue("work", {"task": "a"}, max_attempts=1)
    q.claim("work")
    q.nack(job_id, "x")
    clock.advance(10)
    q.replay(job_id)
    row = q._db.execute(
        "SELECT visible_at FROM jobs WHERE id=?", (job_id,)
    ).fetchone()
    assert row["visible_at"] == clock.now
    assert q.claim("work") is not None


@pytest.mark.parametrize("n", [2_000, 8_000])
def test_draining_scales_linearly_not_quadratically(n):
    """The behavioural half of the plan assertion.

    If claim regresses to a sort per call, draining 4x the jobs takes
    ~16x the time. The ceiling here is deliberately loose -- it is there
    to catch a complexity change, not to police a few percent of noise.
    """
    q = JobQueue()
    try:
        for i in range(n):
            q.enqueue("work", {"task": "noop", "i": i})
        t0 = time.perf_counter()
        drained = 0
        while q.claim("work", visibility=600) is not None:
            drained += 1
        elapsed = time.perf_counter() - t0
    finally:
        q.close()

    assert drained == n
    per_job = elapsed / n
    assert per_job < 200e-6, (
        f"{per_job*1e6:.1f}us per claim at n={n} -- claim looks superlinear"
    )
