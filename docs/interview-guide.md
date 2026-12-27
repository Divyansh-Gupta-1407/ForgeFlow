# Defending ForgeFlow's design

Questions an interviewer is likely to ask about this system, with answers you
can back with this repository's code and measurements. Each answer gives the
decision, the reason, the trade-off, and the evidence. Numbers are from
[PROGRESS.md](../PROGRESS.md), measured on a 2-core VM.

## Architecture

**Why PostgreSQL as the queue, not Kafka, RabbitMQ or SQS?**
Every state change of a job (claim, retry, dead-letter, release a dependent,
record a step) must commit atomically with the facts it depends on. With one
database, that is a transaction. With a broker next to a database, each becomes
a dual write: the outbox pattern, reconciliation, or lost and duplicated
transitions. The cost is throughput: PostgreSQL CPU caps this design at about
1,000–1,400 noop jobs/s on 2 cores (~1.2 ms of database CPU per job). Most job
systems are bound by their handlers long before that. If not, the next step is
batching or partitioning, not a second source of truth.

**Then what is Redis for?**
Hints, never facts. Wake-ups (p50 pickup 2 ms instead of 275 ms polling), one
maintenance leader (8 idle workers: 6.6 database transactions/s instead of
21.2), fleet-wide rate limits. Remove Redis and the system still works:
workers poll, every worker does maintenance, limits stop. Phase 8 tested every
one of those degradations.

**Why a monolith-ish set of three binaries, not microservices?**
The API and workers share one data model and one database; splitting them
further would add network hops and deploy coordination without isolating
anything. They are separate processes because they scale differently
(stateless request handling versus slots of long-running work).

## Correctness

**How do you make sure two workers never run the same job?**
`SELECT … FOR UPDATE SKIP LOCKED` inside the claiming UPDATE: the row lock
makes the claim exclusive, and SKIP LOCKED sends the next claimer to the next
row instead of queueing behind this one. 20 claimers over 200 jobs: with no
lock, ~265 duplicate claims per run; with `FOR UPDATE`, none, but 2.14 s,
because everyone waits on the same row; with SKIP LOCKED, none, in 0.63 s.
Two concurrent *runs* of one job can still happen, after a lease expires. That
is the next question.

**What happens when a worker dies mid-job?**
Its lease (30 s, renewed every 10 s) expires; the maintenance sweep moves the
job to `retrying`, which counts as a failed try. Worst-case recovery is about
lease plus sweep interval. In the system test, real SIGKILLs recover 11–50
jobs per run with no job lost.

**And when a worker doesn't die but pauses (GC, VM migration) and comes back?**
That is the dangerous case: a zombie that still believes it owns the job.
Every claim increments `attempt`, the fencing token, and every write a worker
makes includes `WHERE attempt = <mine>`. After recovery the job's attempt is
higher, so the zombie's write matches nothing and is discarded. The system
test freezes workers with SIGSTOP for longer than the lease and checks that
their late results are fenced off (0–7 per run). Workers also stop on their
own when they can't renew in time ("self-fencing").

**Why not use the worker ID as the owner check?**
The same worker can claim the same job again in another slot after a
recovery. Only the attempt number distinguishes the old run from the new one.

**Is execution exactly-once?**
No, and no system that has external side effects and can crash can promise
it. If a worker charges a card and dies before recording it, nobody can know
whether the charge happened. ForgeFlow is at-least-once and makes repeats
harmless at three layers:
1. `Idempotency-Key` on submission;
2. idempotent outcome recording, so a lost reply doesn't produce a false
   "not owner";
3. `worker.Step` to record side effects, plus a stable
   `worker.IdempotencyKey` to pass to the external system for the one gap a
   step record can't close.

The system test kills workers exactly in that gap and still counts 70 charges
for 70 jobs; without the key, 81.

**Clocks?**
Every time comparison that matters (leases, backoff, queue wait) uses
PostgreSQL's `now()`; rate limits use Redis's clock. Worker clocks are never
compared with each other.

## Retries

**How are retries scheduled?**
Exponential backoff with equal jitter, `min(max, base·2^(n-1)) × U(0.5, 1)`,
computed in SQL. Equal jitter, not full jitter (0–1×): it spreads jobs that
failed together but keeps a minimum delay. With the jitter removed (a planted
bug), 100 retries bunched within 103 ms and the test failed. `retrying` is its
own status so claim indexes never contain waiting jobs.

**What is a poison pill and how do you handle it?**
A job that kills every worker that runs it. Because a lost lease counts as a
failed try, it exhausts `max_attempts` and lands in the dead-letter queue
instead of crashing the fleet forever. The DLQ is `status = 'failed'`, and
replay (`POST /jobs/{id}/retry`) gives it a fresh budget.

## Workflows

**How do you release a job when all its parents finished?**
With a counter (`pending_deps`) decremented in the same transaction as each
parent's success; the child becomes `pending` when it reaches 0. The obvious
alternative, asking "are all my parents succeeded?", is a race under READ
COMMITTED: two parents finishing together each see the other as unfinished,
and the child is stranded. 186 of 200 trials stranded it; the counter, 0.

**What happens downstream of a failure?**
Dead-lettering a job marks every descendant `skipped` (a recursive CTE) and
the workflow `failed`; unrelated branches continue. Replaying the job
un-skips its descendants layer by layer; jobs that succeeded aren't rerun.
Concurrent changes to one workflow serialize on its row lock, and several
workflows are always locked in id order, so there is no deadlock.

## Scheduling

**How does aging work without a full scan?**
The score `priority + wait / interval` changes every instant, so no index can
store it. But within one priority level the oldest job always wins, so the
best job is one of at most 10 candidates: one index probe per level, then
compare. Its cost doesn't grow with queue depth: at 1M pending jobs a claim
took 1.2 ms, against 1,668 ms for the naive ORDER BY over all jobs.

**How did the policies compare?**
Database-only, 16 clients: priority ~2,150 jobs/s, aging ~1,880 (13% for
starvation freedom), FIFO ~1,900 after the Phase 11 fix.

**What was the Phase 11 FIFO bug?**
With a backlog, PostgreSQL served FIFO's `ORDER BY id` from the primary key and
filtered on status, expecting a pending row within a few rows. But FIFO
finishes the oldest IDs first, so every finished job sat exactly where the scan
started: 61,878 rows stepped over per claim, and throughput fell 849 → 190 →
77 jobs/s across runs. A partial index holding only pending jobs fixed it
(~1,900, stable). The lesson: the planner assumed rows were distributed
independently of ID order, and the queue's access pattern broke that
assumption. Benchmarks on fresh tables can't see this; only long runs can.
A test now pins every policy's claim to a bounded number of pages.

## Performance

**Where is the bottleneck, and how did you find it?**
CPU per job by component: PostgreSQL ~1.2 ms, worker ~0.27 ms, API ~0. Then
`pg_stat_statements`: claim 0.76 ms, complete 0.46 ms. The first measurement
was wrong: the load generator's own progress poll scanned the table and cost
0.75 ms per job. Always check the instrument.

**What did you optimize, and what didn't you?**
- **Done**: the FIFO index, and completing a standalone job in one statement
  instead of BEGIN/UPDATE/COMMIT (+84% at 1 slot, +11% at 16, by alternating
  A/B runs).
- **Measured but not done**: batched claiming (~1.7× database capacity). A
  worker rarely has several free slots at once, so it would have to claim
  ahead, holding leases on jobs it isn't running and weakening priority order
  across workers.

**How do you benchmark on a noisy machine?**
The VM swapped heavily, and identical runs varied by 10×. So: alternating A/B
runs, page counts from EXPLAIN (deterministic), and `pgbench` replaying the
exact SQL to isolate the database.

## Operations

**How do deploys avoid losing or interrupting work?**
`migrate` runs to completion first; migrations stay compatible with the
running version. On SIGTERM a worker stops claiming, finishes running jobs
for up to 15 s, and releases the rest. The container's grace period (25 s) is
longer than that, because Docker's default 10 s would SIGKILL mid-drain.
Verified: scaling 5 → 2 workers under load, 3 workers drained cleanly, 300/300
jobs succeeded, none needed a retry.

**How do you add an index to a big live table?**
`CREATE INDEX CONCURRENTLY` in a no-transaction migration. Adding it
exposed a real deadlock: a second migrator waiting in `pg_advisory_lock` is
an open transaction that CONCURRENTLY waits for, while it waits for the
first migrator's lock. The fix: wait by polling `pg_try_advisory_lock`. The
existing concurrent-migration test is what caught it.

**How do you know it's working in production?**
Events are counted where they happen; queue state is read from PostgreSQL.
11 alerts are unit-tested with promtool, including "jobs pending for a type no
worker handles", the silent failure where nothing errors. Quantiles come from
native histograms: classic buckets put p95 80% off.

## Testing

**How do you test a distributed system?**
In layers:
1. Unit tests for logic.
2. Integration tests against real PostgreSQL and Redis, one throwaway
   database each, for SQL behavior a mock can't reproduce.
3. A system test that runs the real binaries, kills and freezes them, then
   checks invariants in SQL.
4. Planted bugs, to show each test can fail.

One planted bug was missed at first (the 2 ms crash window), which led to
targeting that window deliberately.

## What you would do next

- Batched claiming, if a real workload needs more than ~1,000 jobs/s per
  database CPU pair.
- A transactional outbox for handlers that write to the same database.
- Result passing between workflow jobs, job cancellation, per-type retry
  policies, multi-tenancy.
- Tracing (OpenTelemetry) across API → database → worker.
