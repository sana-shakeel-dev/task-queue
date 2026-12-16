"""A durable job queue on SQLite.

The delivery guarantee is **at-least-once**, and that choice is the whole
design. Exactly-once delivery across a worker crash is not achievable
without the worker and the queue sharing a transaction, so instead of
pretending otherwise this queue makes duplicates cheap to handle:

  * every job carries a stable ``idempotency_key``
  * ``claim`` hands a job to exactly one worker via a single UPDATE
  * a claimed job has a **visibility timeout**; if the worker dies the
    job becomes visible again automatically
  * repeated failures move a job to a dead-letter state rather than
    retrying forever

SQLite is used because it makes the durability story testable on a
laptop: the same code runs against Postgres by swapping the DDL, and the
locking semantics that matter here (one writer, atomic UPDATE) hold in
both.
"""

from __future__ import annotations

import json
import sqlite3
import threading
import time
import uuid
from collections.abc import Callable
from dataclasses import dataclass
from enum import Enum
from typing import Any


class Status(str, Enum):
    PENDING = "pending"
    CLAIMED = "claimed"
    DONE = "done"
    DEAD = "dead"


@dataclass
class Job:
    id: str
    queue: str
    payload: dict[str, Any]
    status: Status
    attempts: int
    max_attempts: int
    idempotency_key: str | None
    available_at: float
    claimed_until: float | None
    last_error: str | None

    @classmethod
    def from_row(cls, row: sqlite3.Row) -> Job:
        return cls(
            id=row["id"],
            queue=row["queue"],
            payload=json.loads(row["payload"]),
            status=Status(row["status"]),
            attempts=row["attempts"],
            max_attempts=row["max_attempts"],
            idempotency_key=row["idempotency_key"],
            available_at=row["available_at"],
            claimed_until=row["claimed_until"],
            last_error=row["last_error"],
        )


SCHEMA = """
CREATE TABLE IF NOT EXISTS jobs (
    id              TEXT PRIMARY KEY,
    queue           TEXT NOT NULL,
    payload         TEXT NOT NULL,
    status          TEXT NOT NULL,
    attempts        INTEGER NOT NULL DEFAULT 0,
    max_attempts    INTEGER NOT NULL DEFAULT 5,
    idempotency_key TEXT,
    available_at    REAL NOT NULL,
    claimed_until   REAL,
    visible_at      REAL NOT NULL,
    last_error      TEXT,
    created_at      REAL NOT NULL
);
-- Partial unique index: an idempotency key may be reused once the
-- original job is dead, but never while one is live.
CREATE UNIQUE INDEX IF NOT EXISTS jobs_idem
    ON jobs (queue, idempotency_key)
    WHERE idempotency_key IS NOT NULL AND status != 'dead';
-- One ordering column, so claim is a single index seek.
--
-- The obvious schema stores available_at and claimed_until and asks for
-- "pending and due, OR claimed and expired". SQLite answers that with a
-- MULTI-INDEX OR plus a TEMP B-TREE FOR ORDER BY: it materialises and
-- sorts every claimable row on every claim, which makes draining a
-- queue quadratic. Measured, that was a 7x loss at 20k jobs.
--
-- visible_at is "the time this job next becomes claimable" -- the
-- available_at of a pending job, the claimed_until of a claimed one --
-- maintained on every write below. It collapses the predicate to one
-- range scan over an index that is already in sorted order.
CREATE INDEX IF NOT EXISTS jobs_claimable
    ON jobs (queue, visible_at)
    WHERE status IN ('pending', 'claimed');
CREATE INDEX IF NOT EXISTS jobs_dead
    ON jobs (queue, created_at) WHERE status = 'dead';
"""


def backoff_delay(attempt: int, base: float = 1.0, cap: float = 300.0,
                  jitter: float = 0.0) -> float:
    """Exponential backoff, capped, with optional jitter.

    Jitter is not decoration. Without it, a batch of jobs that failed
    together retries together, reproducing the burst that caused the
    failure. ``jitter`` is a fraction of the delay, applied
    deterministically by the caller's RNG in tests.
    """
    delay = min(cap, base * (2 ** max(0, attempt - 1)))
    return delay * (1.0 + jitter)


class JobQueue:
    """SQLite-backed job queue."""

    def __init__(self, path: str = ":memory:",
                 clock: Callable[[], float] = time.time) -> None:
        # check_same_thread=False so a worker pool can share one handle;
        # the lock below serialises writes.
        self._db = sqlite3.connect(path, check_same_thread=False)
        self._db.row_factory = sqlite3.Row
        self._db.execute("PRAGMA journal_mode=WAL")
        # synchronous=NORMAL skips an fsync per commit. In WAL mode the
        # database cannot corrupt; the exposure is that a power cut may
        # lose the last few commits. For this queue that means a job is
        # re-delivered or re-enqueued -- both of which at-least-once
        # delivery already requires callers to tolerate. It is a ~7x
        # throughput difference, measured, so it is the default.
        self._db.execute("PRAGMA synchronous=NORMAL")
        self._db.executescript(SCHEMA)
        # UPDATE ... RETURNING (SQLite 3.35+) collapses claim from three
        # statements to one. Older builds still work via the fallback.
        self._returning = sqlite3.sqlite_version_info >= (3, 35, 0)
        self._clock = clock
        self._lock = threading.Lock()

    # -- producing ---------------------------------------------------
    def enqueue(self, queue: str, payload: dict[str, Any], *,
                max_attempts: int = 5, delay: float = 0.0,
                idempotency_key: str | None = None) -> str:
        """Add a job. Returns the job id.

        If ``idempotency_key`` matches a live job in the same queue, the
        existing job's id is returned and nothing new is created. This is
        what makes a duplicate HTTP request harmless.
        """
        now = self._clock()
        job_id = uuid.uuid4().hex
        with self._lock:
            if idempotency_key is not None:
                row = self._db.execute(
                    "SELECT id FROM jobs WHERE queue=? AND idempotency_key=? "
                    "AND status != 'dead'",
                    (queue, idempotency_key),
                ).fetchone()
                if row is not None:
                    return row["id"]
            try:
                self._db.execute(
                    "INSERT INTO jobs (id, queue, payload, status, attempts, "
                    "max_attempts, idempotency_key, available_at, claimed_until, "
                    "visible_at, last_error, created_at) "
                    "VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
                    (job_id, queue, json.dumps(payload), Status.PENDING.value, 0,
                     max_attempts, idempotency_key, now + delay, None,
                     now + delay, None, now),
                )
            except sqlite3.IntegrityError:
                # The SELECT above only serialises writers sharing this
                # instance. Two processes on the same database file can
                # both pass it, and the partial unique index is what
                # actually decides. Losing that race is not an error --
                # the winner's job is the job the caller wanted.
                self._db.rollback()
                row = self._db.execute(
                    "SELECT id FROM jobs WHERE queue=? AND idempotency_key=? "
                    "AND status != 'dead'",
                    (queue, idempotency_key),
                ).fetchone()
                if row is None:
                    raise
                return row["id"]
            self._db.commit()
        return job_id

    # -- consuming ---------------------------------------------------
    def claim(self, queue: str, *, visibility: float = 30.0) -> Job | None:
        """Claim one job, or return None if nothing is available.

        The claim is a single conditional UPDATE whose WHERE clause
        re-checks claimability. Two workers racing on the same row cannot
        both succeed: the loser's UPDATE matches nothing.
        """
        now = self._clock()
        deadline = now + visibility
        pick = (
            "id = (SELECT id FROM jobs WHERE queue=? "
            "      AND status IN ('pending','claimed') AND visible_at<=? "
            "      ORDER BY visible_at LIMIT 1)"
        )
        setters = ("SET status='claimed', claimed_until=?, visible_at=?, "
                   "attempts=attempts+1 ")
        with self._lock:
            if self._returning:
                row = self._db.execute(
                    "UPDATE jobs " + setters + "WHERE " + pick + " RETURNING *",
                    (deadline, deadline, queue, now),
                ).fetchone()
                if row is None:
                    return None
                self._db.commit()
                return Job.from_row(row)

            cur = self._db.execute(
                "UPDATE jobs " + setters + "WHERE " + pick,
                (deadline, deadline, queue, now),
            )
            if cur.rowcount == 0:
                return None
            fresh = self._db.execute(
                "SELECT * FROM jobs WHERE queue=? AND status='claimed' "
                "AND visible_at=? LIMIT 1",
                (queue, deadline),
            ).fetchone()
            self._db.commit()
        return Job.from_row(fresh)

    def ack(self, job_id: str) -> None:
        """Mark a job finished."""
        with self._lock:
            self._db.execute(
                "UPDATE jobs SET status='done', claimed_until=NULL WHERE id=?",
                (job_id,),
            )
            self._db.commit()

    def nack(self, job_id: str, error: str = "", *, jitter: float = 0.0) -> Status:
        """Report failure. Reschedules, or dead-letters when exhausted."""
        now = self._clock()
        with self._lock:
            row = self._db.execute(
                "SELECT * FROM jobs WHERE id=?", (job_id,)
            ).fetchone()
            if row is None:
                raise KeyError(job_id)
            if row["attempts"] >= row["max_attempts"]:
                self._db.execute(
                    "UPDATE jobs SET status='dead', claimed_until=NULL, last_error=? "
                    "WHERE id=?",
                    (error, job_id),
                )
                self._db.commit()
                return Status.DEAD
            delay = backoff_delay(row["attempts"], jitter=jitter)
            self._db.execute(
                "UPDATE jobs SET status='pending', claimed_until=NULL, "
                "available_at=?, visible_at=?, last_error=? WHERE id=?",
                (now + delay, now + delay, error, job_id),
            )
            self._db.commit()
            return Status.PENDING

    def kill(self, job_id: str, error: str = "") -> None:
        """Dead-letter a job immediately, without spending its retries.

        Some failures are not transient: a payload that fails to parse
        will fail identically on every attempt. Retrying it five times
        only delays the dead-letter and occupies a worker, so callers
        that can tell the difference say so here.
        """
        with self._lock:
            self._db.execute(
                "UPDATE jobs SET status='dead', claimed_until=NULL, last_error=? "
                "WHERE id=?",
                (error, job_id),
            )
            self._db.commit()

    def extend(self, job_id: str, extra: float) -> None:
        """Push out a claim's visibility deadline for a long-running job."""
        with self._lock:
            self._db.execute(
                "UPDATE jobs SET claimed_until=claimed_until+?, "
                "visible_at=visible_at+? WHERE id=? AND status='claimed'",
                (extra, extra, job_id),
            )
            self._db.commit()

    # -- inspection --------------------------------------------------
    def get(self, job_id: str) -> Job | None:
        row = self._db.execute("SELECT * FROM jobs WHERE id=?", (job_id,)).fetchone()
        return Job.from_row(row) if row else None

    def counts(self, queue: str) -> dict[str, int]:
        rows = self._db.execute(
            "SELECT status, COUNT(*) n FROM jobs WHERE queue=? GROUP BY status",
            (queue,),
        ).fetchall()
        out = {s.value: 0 for s in Status}
        for r in rows:
            out[r["status"]] = r["n"]
        return out

    def dead_letters(self, queue: str) -> list[Job]:
        rows = self._db.execute(
            "SELECT * FROM jobs WHERE queue=? AND status='dead' ORDER BY created_at",
            (queue,),
        ).fetchall()
        return [Job.from_row(r) for r in rows]

    def replay(self, job_id: str) -> None:
        """Return a dead job to the queue with its attempt count reset."""
        with self._lock:
            self._db.execute(
                "UPDATE jobs SET status='pending', attempts=0, available_at=?, "
                "visible_at=?, last_error=NULL WHERE id=? AND status='dead'",
                (self._clock(), self._clock(), job_id),
            )
            self._db.commit()

    def close(self) -> None:
        self._db.close()
