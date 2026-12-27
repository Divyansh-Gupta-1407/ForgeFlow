# ForgeFlow architecture

How ForgeFlow is built and why. For running it, see [operations.md](operations.md);
for the API, see the [README](../README.md). Measurements quoted here come from
[PROGRESS.md](../PROGRESS.md), which has the full experiments.

## 1. The shape of the system

```
                 clients
                    │  HTTP (JSON)            Prometheus ── Grafana
                    ▼                            │ scrape /metrics
            ┌──────────────┐                     │
            │   api  (N)   │◄────────────────────┤
            └──────┬───────┘                     │
     INSERT jobs   │   PUBLISH wake-up           │
                   ▼        ╲                    │
   ┌──────────────────────┐  ╲   ┌─────────┐     │
   │      PostgreSQL      │   ──►│  Redis  │     │
   │  (source of truth)   │      │ (hints) │     │
   │ jobs, workflows,     │      └────┬────┘     │
   │ job_dependencies,    │  SUBSCRIBE│ leader   │
   │ job_steps, workers   │           │ lock,    │
   └──────────▲───────────┘           │ rate     │
              │ claim / heartbeat /   │ limits   │
              │ complete / recover    ▼          │
            ┌─┴────────────────────────────┐     │
            │  worker (M) × slots (C)      │◄────┘
            │  pool · leases · sweeper     │
            └──────────────────────────────┘
```

Three binaries, one image:

| Binary | Role | State |
|---|---|---|
| `api` | validates and stores jobs and workflows, answers queries, exports queue metrics | none: scale freely |
| `worker` | claims jobs, runs handlers, records outcomes; one elected worker also runs maintenance | only its in-flight jobs, each protected by a lease |
| `migrate` | applies schema migrations, then exits | none |

**PostgreSQL holds every fact.** A job exists once its row is committed, and its
state is whatever the row says. **Redis holds only hints**: a wake-up message,
who should run maintenance, how many jobs of a type started this second. Lose
Redis entirely and nothing is lost: workers fall back to polling, every
worker runs maintenance, and rate limits are not enforced until it returns.

Why one database and not a message broker: a job's state changes (claim,
retry, dead-letter, release a dependent) must commit atomically with the
facts they depend on. With a broker plus a database, every one of those becomes
a distributed-transaction problem (outbox, dual writes). With one database it
is a transaction. The cost is that PostgreSQL is the throughput ceiling: about
1,000–1,400 jobs/s on the 2-core development VM, ~1.2 ms of database CPU per
job (Phase 11). That is the trade this design makes on purpose.

## 2. A job's life

```
              submit                       claim (attempt+1, lease)
  (workflow) blocked ──deps done──► pending ─────────────► running
                 │                    ▲                     │ │ │
                 │ ancestor           │ backoff elapsed     │ │ └─ success ─► succeeded
                 │ dead-lettered      │ (promote)           │ │
                 ▼                    │                     │ └─ failure, budget left ─► retrying
              skipped              retrying ◄───────────────┘     (or lease expired)
                 ▲                                          │
                 │                                          └─ permanent / budget spent ─► failed (DLQ)
                 └──────── replay un-skips ◄──── POST /jobs/{id}/retry ◄─────────────────┘
```

Every arrow is one UPDATE with a `WHERE` clause naming the state it leaves, so a
transition either happens completely or not at all, and two processes can never
both make the same one. Constraints in the schema (`CHECK`) reject impossible
rows: a running job without an owner or a lease, a finished job without
`finished_at`, a retrying job without `run_after`.

### Claiming

```sql
WITH picked AS (
  SELECT id, updated_at FROM jobs
   WHERE status = 'pending' AND type = ANY($2)
   ORDER BY priority DESC, created_at, id      -- depends on the policy
   LIMIT 1 FOR UPDATE SKIP LOCKED)
UPDATE jobs j SET status = 'running', worker_id = $1, attempt = j.attempt + 1,
       started_at = now(), lease_expires_at = now() + make_interval(secs => $3)
  FROM picked p WHERE j.id = p.id
RETURNING ...
```

`FOR UPDATE` makes the pick exclusive; `SKIP LOCKED` makes the next claimer
take the next row instead of waiting for this one. Twenty concurrent claimers
over 200 jobs (Phase 3): without a lock, ~265 duplicate claims every run;
`FOR UPDATE`, none, but the claimers queue on one row (2.14 s); `FOR UPDATE
SKIP LOCKED`, none, in 0.63 s.

Each policy has an index that serves its `ORDER BY` from pending jobs only
(`jobs_pending_priority_idx`, `jobs_pending_fifo_idx`), so a claim's cost does
not grow with history. This matters more than it looks: before migration 0008,
the planner served FIFO from the primary key, and each claim stepped over every
finished job (77 jobs/s after 160k jobs, instead of ~1,900). A test now fails if
any policy's claim reads more than 300 pages (`TestClaimCostIgnoresFinishedJobs`).

### Scheduling policies

| Policy | Order | Cost (pgbench, 16 clients) |
|---|---|---|
| `fifo` | oldest first | ~1,900 jobs/s |
| `priority` | highest priority, then oldest; low priority can starve | ~2,150 jobs/s |
| `aging` (default) | highest `priority + wait / FORGEFLOW_AGING_INTERVAL` | ~1,880 jobs/s |

Aging's score changes every instant, so no index can store it. But within one
priority level the oldest job always scores highest, so the winner is among at
most ten candidates: one index probe per level, then compare them.

## 3. Failure handling

### At-least-once, and why not exactly-once

A worker can run a job's side effect and die before recording success. No
protocol between ForgeFlow and the outside world can tell "it did it" from "it
didn't" after such a crash, so the job must run again: execution is
**at-least-once**. ForgeFlow's job is to make the repeat harmless (§3.3) and to
make sure a job is never lost or finished twice.

### Leases and fencing

```
claim      attempt = 7, lease_expires_at = now() + 30s
heartbeat  every 10s: one UPDATE renews every hold of this worker
crash      no more heartbeats → lease expires
sweeper    lease_expires_at < now() → retrying (counts as a failed try)
zombie     the old worker wakes up: UPDATE ... WHERE id = $1 AND attempt = 7
           matches nothing (attempt is now 8) → its result is discarded
```

- The **lease** detects a dead worker. All lease times use the database clock
  (`now()`), so clock skew between machines does not matter.
- The **attempt number is the fencing token**. Every write a worker makes is
  conditioned on the attempt it claimed. A worker paused longer than its lease
  (GC, VM migration, `SIGSTOP` in the system test) cannot overwrite the newer
  attempt; it learns it lost the job and stops.
- A lost lease **counts as a failed try**, so a job that crashes every worker
  that runs it (a poison pill) ends in the dead-letter queue instead of
  killing the fleet forever.
- Workers also **self-fence**: a worker that cannot renew stops working on the
  job when its lease would have expired, measured from when the renewal was
  sent, so it is never still working after the database has given the job away.

### Making repeats harmless

1. **Submission**: `Idempotency-Key` on `POST /jobs` and `POST /workflows`.
   The key is unique in the database; a repeat with the same body returns the
   original job (`Idempotent-Replayed: true`), a different body is a 422.
2. **Outcome recording** is idempotent: if the database committed a
   completion but the reply was lost, the worker's retry sees "already done by
   this attempt" and treats it as success, not as a fencing error.
3. **Side effects** use `worker.Step`: the step's result is stored in
   `job_steps`, and later tries reuse it instead of running it again. The one
   gap, a crash between the effect and the record, is closed by passing
   `worker.IdempotencyKey(job, "step")`, identical on every try, to the
   external system. The system test kills workers exactly in that gap and
   checks that 70 charge jobs produce exactly 70 charges.

### Retries and the dead-letter queue

Backoff after the n-th failure: `min(max, base·2^(n-1)) × uniform(0.5, 1)`,
computed in SQL on the database clock. The jitter keeps a burst of jobs that
failed together from retrying together. `retrying` is a separate status (not
`pending` with a future `run_after`) so that claim queries and their indexes
never touch jobs that are waiting out a backoff. The dead-letter queue is just
`status = 'failed'`: no copying, and job references (workflow edges) stay valid.

## 4. Workflows (DAGs)

A workflow is a set of ordinary jobs plus edges in `job_dependencies`. A job
with unfinished dependencies is `blocked` and has `pending_deps > 0`.

- **Submission** checks the whole graph first (unknown names, duplicates,
  cycles, reported as the cycle itself) and inserts it in one transaction.
- **Release**: in the same transaction as a job's success, each child's
  `pending_deps` is decremented, and children reaching 0 become `pending`.
  A counter, not a query: "are all my parents done?" asked by two parents
  finishing at the same moment can be answered "no" by both (each sees the
  other as unfinished), stranding the child. Measured: 186/200 stranded with
  the query, 0/200 with the counter.
- **Failure** propagates: when a job is dead-lettered, a recursive query marks
  everything downstream `skipped` and the workflow `failed`. Independent
  branches keep running. A replay un-skips the descendants, layer by layer.
- Every change to a workflow's blocked/skipped jobs takes the workflow row's
  lock, and multiple workflows are always locked in id order (no deadlocks).

## 5. Coordination (Redis)

| Use | Mechanism | If Redis is down |
|---|---|---|
| Wake-ups | API publishes the job type; idle workers subscribed for that type claim at once (p50 pickup 2 ms, vs 275 ms polling) | workers poll (backing off to `FORGEFLOW_WORKER_MAX_POLL_INTERVAL`) |
| Maintenance leader | a key with a TTL, renewed by its holder; only the holder sweeps leases, promotes retries and prunes history | every worker does maintenance (safe: each step is a SKIP LOCKED update) |
| Fleet-wide rate limits | token buckets in a Lua script, on Redis's clock | limits not enforced |

Leader election here needs no fencing token because two leaders at once are
harmless: every maintenance query is safe to run concurrently. The lease
system is different: two owners of one job are not harmless, which is why job
ownership lives in PostgreSQL with a fencing token, not in Redis.

## 6. Observability

- **Events** (started, finished by outcome, execution time, queue wait,
  recoveries, retention deletes) are counted by the process where they happen.
- **State** (how many jobs are pending, oldest waiting job) is read from
  PostgreSQL by the API on each scrape, counting live statuses only.
- 11 alert rules with promtool unit tests: dead letters, crashes, lost or
  fenced results, backlog, no worker for a type, missing leader, pool
  exhaustion, saturation, high failure rate, stats unavailable.
- Native histograms give quantiles within ~10%; classic buckets were 80% off.

## 7. Deployment model

One image (distroless, non-root, static binaries), configured only through
`FORGEFLOW_*` variables. Start order: `migrate` runs to completion, then API
and workers start. Shutdown: on SIGTERM the API drains requests and workers
stop claiming, finish running jobs for up to `FORGEFLOW_SHUTDOWN_TIMEOUT`, and
release the rest; the container's stop grace period must be longer. See
[operations.md](operations.md).

## 8. Data model

| Table | Holds | Notes |
|---|---|---|
| `jobs` | every job: type, payload, status, priority, attempt (fencing token), lease, retry state, idempotency key, workflow link | partial indexes per claim policy and per maintenance query |
| `workflows` | DAG status and the counter of succeeded jobs | row lock serializes DAG changes |
| `job_dependencies` | edges `(job_id, depends_on)` | written once at submission |
| `job_steps` | recorded results of `worker.Step` | first recorded result wins |
| `workers` | registry: heartbeat, slots, status | for `GET /workers`; correctness does not depend on it |
| `schema_migrations` | applied migrations | |

## 9. What it deliberately does not do

- **Exactly-once execution**: impossible across a crash with external side
  effects (§3.1); at-least-once plus idempotency instead.
- **Batched claiming**: measured at ~1.7× database capacity, but a worker
  rarely has several free slots at once, so it would have to claim jobs before
  it can run them, holding leases on idle work and weakening priority order.
- **Multi-tenancy, per-type retry policies, job cancellation, result passing
  between workflow jobs, tracing**: listed in [PROGRESS.md](../PROGRESS.md)
  under each phase's known limitations.
