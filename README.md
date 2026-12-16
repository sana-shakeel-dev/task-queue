# task-queue

A durable job queue on SQLite: at-least-once delivery, visibility timeouts,
idempotency keys, exponential backoff and a dead-letter queue — in about 400
lines, with no broker to run.

Most services do not need Celery and Redis. They need work to survive a
deploy, a crash and a flaky upstream, and they already have a database. This
is that queue, built so the durability claims are testable on a laptop rather
than asserted in a README.

```
56 tests · ruff clean · Python 3.10–3.12 · zero runtime dependencies
```

## The guarantee, stated honestly

**At-least-once.** Not exactly-once — and the distinction is the whole design.

Exactly-once delivery across a worker crash is not achievable unless the
worker's side effect and the queue's acknowledgement commit in the same
transaction. A queue that claims otherwise is either lying or quietly
assuming your handler is idempotent. This one assumes it out loud, and makes
it cheap:

| Mechanism | What it buys |
|---|---|
| Idempotency key on enqueue | A duplicate HTTP request produces one job, not two |
| Single-statement `claim` | Two workers racing a row — exactly one wins |
| Visibility timeout | A worker that dies mid-job releases it, with no reaper process |
| Capped exponential backoff + jitter | A failing upstream is not retried into the ground |
| Dead-letter queue | Poison messages stop, and stay inspectable |
| `kill()` | A malformed payload skips its five pointless retries |

## Usage

```python
from task_queue import JobQueue, Worker, PermanentFailure

q = JobQueue("jobs.db")

# Enqueueing twice with the same key returns the same job id.
q.enqueue("email", {"task": "welcome", "to": "a@example.com"},
          idempotency_key="signup-8842")

worker = Worker(q, visibility=30)

@worker.handler("welcome")
def send_welcome(job):
    if "to" not in job.payload:
        raise PermanentFailure("no recipient")   # straight to dead-letter
    smtp.send(job.payload["to"])                 # any other raise = retry

worker.drain("email")
```

Several workers against one database:

```python
from task_queue import WorkerPool

pool = WorkerPool(q, "email", size=8)
pool.register("welcome", send_welcome)
with pool:
    ...
```

## Measured

`python benchmarks/throughput.py` — Python 3.13.15, SQLite 3.50.4, Intel i7-8700,
NVMe SSD, WAL mode. Every number below is produced by that script.

**Throughput, single process, 20,000 jobs through a file-backed queue**

| Operation | Rate |
|---|---|
| `enqueue` | **10,885 jobs/sec** |
| `claim` + `ack` | **8,178 jobs/sec** |
| Round trip, end to end | **4,670 jobs/sec** |

**Adding workers (5,000 jobs, one shared database)**

| Workers | jobs/sec | vs 1 |
|---:|---:|---:|
| 1 | 6,170 | 1.00x |
| 2 | 5,264 | 0.85x |
| 4 | 4,938 | 0.80x |
| 8 | 3,921 | 0.64x |

This is the result worth being honest about: **more workers make a CPU-bound
pool slower, not faster.** SQLite serialises writers, so a pool of eight
spends its time contending for the write lock. The pool is there for
I/O-bound handlers — HTTP calls, SMTP, S3 — where the eight threads are
blocked on sockets and the queue is not the bottleneck. If your handler is
CPU-bound, run one worker per process and let the OS schedule them.

**Reliability under a 30% transient failure rate, 5,000 jobs**

```
completed            4,987
dead-lettered           13
lost                     0
handler invocations  7,097   (1.42 per job)
max attempts seen        5
```

13 dead letters is not a bug — it is 0.30⁵ × 5,000 ≈ 12 jobs that genuinely
failed five times in a row. The number that matters is **lost: 0**.

**Retry schedule (base 1s, cap 300s)**

| Attempt | Wait | Elapsed |
|---:|---:|---:|
| 1 | 1s | 1s |
| 2 | 2s | 3s |
| 3 | 4s | 7s |
| 4 | 8s | 15s |
| 5 | 16s | 31s |
| 8 | 128s | 255s |

A job with `max_attempts=5` is dead-lettered 31 seconds after its first
failure. With ±20% jitter, attempt 4 spreads over 6.4s–9.6s instead of
firing as one thundering herd.

## The bug the benchmark found

The first working version drained 20,000 jobs at **331 jobs/sec** — slower
than a four-worker pool managed on 5,000. The shape was wrong: four times the
jobs took far more than four times as long.

The original schema stored `available_at` and `claimed_until` separately, and
`claim` asked the natural question:

```sql
WHERE queue=? AND available_at<=?
  AND (status='pending' OR (status='claimed' AND claimed_until<=?))
ORDER BY available_at LIMIT 1
```

`EXPLAIN QUERY PLAN` gave the answer:

```
MULTI-INDEX OR
SEARCH jobs USING INDEX jobs_claimable (queue=? AND status=? AND available_at<?)
SEARCH jobs USING INDEX jobs_claimable (queue=? AND status=? AND available_at<?)
USE TEMP B-TREE FOR ORDER BY          <-- here
```

The `OR` splits into two index scans whose union is no longer in sorted
order, so SQLite materialises and sorts **every claimable row on every single
claim**. Draining the queue is quadratic.

The fix is a single maintained column, `visible_at` — "when this job next
becomes claimable", which is `available_at` for a pending job and
`claimed_until` for a claimed one — with a partial index over it:

```sql
CREATE INDEX jobs_claimable ON jobs (queue, visible_at)
    WHERE status IN ('pending', 'claimed');
```

```
SEARCH jobs USING INDEX jobs_claimable (queue=? AND visible_at<?)
```

**331 → 8,178 jobs/sec, a 24.8x improvement**, from deleting a condition
rather than adding anything.

Two things keep it fixed. `tests/test_indexing.py` asserts on the query plan
itself — a schema change that reintroduces `TEMP B-TREE` fails the build —
and a scaling test drains 2,000 and 8,000 jobs and fails if per-claim cost
grows. A missing index does not break a correctness test; it just makes
everything quietly quadratic, so it needs a test of its own.

`synchronous=NORMAL` accounts for a further 4.4x on enqueue. In WAL mode that
cannot corrupt the database; the exposure is losing the last few commits to a
power cut, which means a job is re-delivered — something at-least-once
delivery already requires callers to tolerate.

## Testing the hard parts

Durability claims are claims about time and crashes, so both are controlled
rather than hoped for.

**Time is injected.** Every component takes a `clock`, so a test can advance
29 seconds, assert the job is still invisible, advance 2 more, and assert it
came back — in microseconds, deterministically.

**Crashes are real.** `test_state_survives_a_real_process_kill` spawns a
child process, claims a job in it, and kills it with `os._exit(9)` — no
cleanup, no finally block. The parent then asserts the row is still `claimed`
with the visibility window intact.

**Races are run, not reasoned about.** `test_two_connections_cannot_both_claim_one_job`
puts eight separate SQLite connections on one file and drains 200 jobs
through a barrier; every id must appear exactly once.
`test_two_connections_cannot_both_win_an_idempotency_key` fires sixteen
threads at one key and requires a single job and a single id returned to all
sixteen. That test is what forced `enqueue` to handle losing the race: the
in-process `SELECT` guard only serialises writers sharing one instance, and
across processes the partial unique index is what actually decides.

**Both code paths are covered.** `claim` uses `UPDATE ... RETURNING` on SQLite
3.35+ and a two-statement fallback below it. CI runners and laptops ship
different builds, so a test forces the fallback explicitly — otherwise only
one branch would ever run, and never the same one everywhere.

## Design notes

**Why `attempts` increments on claim, not on nack.** A worker that is killed
never gets to nack. If the counter advanced on failure, a job that crashes
its worker every time would retry forever. Counting deliveries instead means
a crash loop is bounded by `max_attempts` like any other failure.

**Why an idempotency key is reusable after dead-lettering.** The index is
partial: `WHERE status != 'dead'`. A live job holds its key; a dead one
releases it, so a caller can resubmit a fixed payload under the same key
without inventing a new one.

**Why the worker is this small.** It claims, runs, acks or nacks. Everything
that makes delivery reliable lives in the queue, so there is no state in the
worker that a crash can corrupt — which is what makes the crash test a
three-line assertion instead of a recovery protocol.

## Layout

```
src/task_queue/
  queue.py     storage, claim/ack/nack, backoff, dead letters
  worker.py    handler registry, the run loop, failure classification
  pool.py      several workers over one queue
tests/
  test_queue.py        delivery, idempotency, retries, dead-lettering
  test_worker.py       handler dispatch, crash recovery, permanent failures
  test_pool.py         concurrent claims under real contention
  test_durability.py   restarts, separate connections, a real process kill
  test_indexing.py     query plans and scaling
benchmarks/
  throughput.py
```

## Running it

```bash
pip install -e ".[dev]"
pytest -q
ruff check .
python benchmarks/throughput.py
```

## License

MIT
