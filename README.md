# ForgeFlow

A distributed job and workflow execution engine in Go, with PostgreSQL as the
source of truth. Submit jobs or DAGs of jobs over HTTP; a fleet of workers
claims and runs them, surviving crashes, pauses and duplicate requests.

- **Atomic claiming** with `FOR UPDATE SKIP LOCKED`: a job is claimed by exactly one worker.
- **Leases and fencing tokens**: a crashed worker's jobs are recovered; a paused one can't overwrite its successor.
- **Retries** with exponential backoff and jitter, and a **dead-letter queue** with replay.
- **At-least-once execution made safe**: idempotency keys on submission, recorded steps and stable keys for side effects.
- **Workflows**: DAGs with parallel branches, failure propagation and resumable replay.
- **Scheduling**: FIFO, priority, or priority with aging (no starvation).
- **Redis coordination** (optional): instant wake-ups, one maintenance leader, fleet-wide rate limits.
- **Observability**: Prometheus metrics, 11 tested alert rules, a Grafana dashboard.
- **Tested under chaos**: a system test kills and freezes real worker processes and checks every guarantee.

```
clients ──HTTP──► api ──► PostgreSQL ◄── workers ×N (slots ×C)
                   └──► Redis (wake-ups, leader, rate limits) ◄──┘
           Prometheus ──► Grafana   (scrapes api and workers)
```

| Document | For |
|---|---|
| [docs/architecture.md](docs/architecture.md) | how it works and why: claiming, leases, fencing, retries, DAGs, coordination |
| [docs/operations.md](docs/operations.md) | deploying, configuration, security, scaling, upgrades, runbook for every alert |
| [docs/interview-guide.md](docs/interview-guide.md) | the design decisions as questions and answers, with evidence |
| [PROGRESS.md](PROGRESS.md) | phase-by-phase log: acceptance criteria, experiments, measurements, limitations |

## Quick start (everything in containers)

Needs Docker with the Compose plugin.

```bash
docker compose -f docker/docker-compose.yml --profile app up -d --build
curl -s localhost:8080/readyz                     # {"postgres":"ok","status":"ok"}
curl -s -X POST localhost:8080/jobs -d '{"type":"sleep","payload":{"duration_ms":1000}}'
curl -s 'localhost:8080/jobs?limit=5' | jq '.jobs[] | {id, type, status}'
```

Grafana's ForgeFlow dashboard: http://localhost:3000; Prometheus: http://localhost:9090.
Scale with `--scale worker=5`; stop with `docker compose -f docker/docker-compose.yml --profile app down`.
Production notes (API token, TLS, retention, grace periods) are in [docs/operations.md](docs/operations.md).

## Tech Stack

- Programming Language: Go
- Database: PostgreSQL (source of truth)
- Coordination: Redis
- Containerization: Docker (one distroless image for every binary)
- Metrics: Prometheus
- Dashboard: Grafana

## Layout

```
cmd/api/          HTTP API server binary
cmd/worker/       Worker process binary
cmd/migrate/      Applies database migrations
cmd/loadgen/      Load generator: end-to-end throughput and latency
cmd/probe/        Container health check (the image has no shell or curl)
internal/jobs/    Job and workflow domain model, validation, DAG checks
internal/worker/  Execution engine: worker pool, claim/execute/record loop
internal/config/  Environment-based configuration
internal/storage/ PostgreSQL access (the only package that imports pgx)
internal/api/     HTTP handlers
internal/scheduler/ Scheduling policy definitions (fifo, priority, aging)
internal/recovery/ Sweeper that requeues jobs with expired leases
internal/coord/   Redis coordination: wake-ups, leader election, rate limits
internal/metrics/ Prometheus metrics: HTTP, worker events, queue state from PostgreSQL
internal/buildinfo/ Build version, in logs and forgeflow_build_info
migrations/       SQL schema migrations (from Phase 2)
systemtest/       Whole-system test: real binaries, killed and frozen workers
docker/           docker-compose, Prometheus config and alert rules, Grafana dashboard
docs/             Architecture, operations runbook, interview guide
Dockerfile        Multi-stage build: static binaries on distroless, non-root
.github/workflows/ CI: vet, gofmt, tests with PostgreSQL and Redis, promtool, image build
config/           Example configuration files
```

## Prerequisites

- Go 1.27+
- Docker with the Compose plugin

## Running locally (development: binaries on the host)

```bash
# 1. Start PostgreSQL, Redis, Prometheus and Grafana (without --profile app:
#    infrastructure only)
docker compose -f docker/docker-compose.yml up -d

# 2. Apply database migrations
go run ./cmd/migrate

# 3. Run the API (defaults match the compose file)
go run ./cmd/api

# 4. In another terminal, run a worker (metrics on :9101)
go run ./cmd/worker
#    More workers on the same machine need their own metrics port; Prometheus
#    scrapes :9101-:9103:
FORGEFLOW_WORKER_METRICS_ADDR=:9102 go run ./cmd/worker

# 5. Health checks
curl -s localhost:8080/livez    # {"status":"ok"}
curl -s localhost:8080/readyz   # {"postgres":"ok","status":"ok"}
```

## Job API

If `FORGEFLOW_API_TOKEN` is set, every job, workflow and worker request needs
`-H "Authorization: Bearer $FORGEFLOW_API_TOKEN"` (else 401); `/livez`,
`/readyz` and `/metrics` stay open. With `FORGEFLOW_JOB_RETENTION` set,
succeeded jobs are deleted that long after finishing (see
[docs/operations.md](docs/operations.md)).

```bash
# Submit a job -> 202 Accepted, Location: /jobs/{id}
# "priority" is optional: 0 (lowest) to 9 (most urgent), default 5.
# "max_attempts" is optional: tries before the dead-letter queue, 1-25, default 3.
curl -si -X POST localhost:8080/jobs -d '{"type":"email.send","priority":7,"max_attempts":5,"payload":{"to":"a@b.c"}}'

# Safe to retry: with an Idempotency-Key (1-255 visible ASCII chars), repeating
# the same request returns the original job (Idempotent-Replayed: true) instead
# of creating another; reusing the key for a different body -> 422.
curl -si -X POST localhost:8080/jobs -H 'Idempotency-Key: order-42-receipt' -d '{"type":"email.send","payload":{"to":"a@b.c"}}'

# Fetch one job
curl -s localhost:8080/jobs/<id>

# List jobs, newest first; pass next_cursor back as ?before= for the next page
curl -s 'localhost:8080/jobs?status=pending&limit=20'

# Dead-letter queue: jobs that failed permanently or ran out of retries
curl -s 'localhost:8080/jobs?status=failed'
# Replay one from the DLQ with a fresh retry budget (409 if it is not failed)
curl -s -X POST localhost:8080/jobs/<id>/retry

# Workers: who is alive, busy or free
curl -s localhost:8080/workers | jq '.workers[] | {id, status, running_jobs, free_slots}'
```

## Workflows (DAGs of jobs)

A workflow is a set of jobs submitted together, where a job can wait for
others (`depends_on`, by name). Independent jobs run in parallel; a job runs
only after **all** of its dependencies succeeded.

```bash
# extract -> (left, right in parallel) -> merge. 202 Accepted, Location: /workflows/{id}
curl -s -X POST localhost:8080/workflows -d '{"name": "nightly", "jobs": [
  {"name": "extract", "type": "sleep", "payload": {"duration_ms": 300}},
  {"name": "left",    "type": "sleep", "payload": {"duration_ms": 300}, "depends_on": ["extract"]},
  {"name": "right",   "type": "sleep", "payload": {"duration_ms": 300}, "depends_on": ["extract"]},
  {"name": "merge",   "type": "noop",  "depends_on": ["left", "right"]}]}'

# Status, per-status counts, and every job with its dependencies
curl -s localhost:8080/workflows/<id> | jq '{status, job_counts, jobs: [.jobs[] | {name, status, depends_on}]}'
curl -s 'localhost:8080/workflows?status=failed'       # newest first, keyset pagination
curl -s -X POST localhost:8080/workflows/<id>/retry     # replay all its dead-lettered jobs
```

- Each job takes the usual `type`, `payload`, `priority` and `max_attempts`.
  Limits: 500 jobs per workflow, 50 dependencies per job, 1 MiB per request.
- The whole DAG is validated before anything is stored: unknown or duplicate
  names, self-dependencies and cycles are rejected with 422, a cycle as the
  cycle itself (`a → b → a`). Then it is stored in one transaction.
- Job states: `blocked` (waiting for dependencies) → `pending` → … as for any
  job. A job's `pending_deps` counts the dependencies still unfinished.
- **Failure policy:** when a job is dead-lettered, everything downstream of it
  becomes `skipped` and the workflow `failed`; independent branches keep
  running. Replaying the job (`POST /jobs/{id}/retry`, or `/workflows/{id}/retry`
  for all of them) un-skips its descendants and the workflow resumes; jobs
  that already succeeded are not run again. A transient failure with retries
  left changes nothing: dependents just keep waiting.
- `Idempotency-Key` works as for `POST /jobs`. A resubmission counts as the
  same request when it describes the same DAG (payload key order, spacing and
  `depends_on` order do not matter).
- Release is transactional: the success of a job and the release of the jobs
  it unblocked commit together, so no crash can lose a release. Measured on
  this VM: a dependent starts 6-16 ms after its last dependency finished.

## Workers

`cmd/worker` runs `FORGEFLOW_WORKER_CONCURRENCY` jobs at once. Start as many
worker processes as you like; each job is claimed by exactly one of them.

Demo job types registered by the worker:

| type | payload | behaviour |
|---|---|---|
| `noop` | – | succeeds immediately |
| `sleep` | `{"duration_ms": 2000}` | succeeds after the delay |
| `fail` | `{"message": "...", "permanent": false}` | fails (retried; `permanent: true` skips retries) |
| `flaky` | `{"fail_times": 2}` | fails the first N tries, then succeeds |
| `panic` | – | panics (recovered; counts as a transient failure) |
| `crash` | – | kills the worker process (poison pill; ends in the DLQ) |
| `charge` | `{"amount": 100}` (+ `fail_receipt`, `crash_after_charge`, `no_idempotency_key`) | charges a fake payment provider, then sends a receipt, as two `worker.Step`s |

### Leases and crash recovery

Each claimed job is leased to its worker for `FORGEFLOW_LEASE_DURATION` (30s)
and renewed every `FORGEFLOW_HEARTBEAT_INTERVAL` (10s). Every worker also
sweeps every `FORGEFLOW_RECOVERY_INTERVAL` (10s) and requeues jobs whose
lease expired, so a crashed worker's jobs run again within about 40s. Each
claim increments the job's `attempt`, and a worker whose lease was lost can
no longer change the job (fencing).

### Retries and the dead-letter queue

A failed try is retried after `min(FORGEFLOW_RETRY_MAX_DELAY, FORGEFLOW_RETRY_BASE_DELAY × 2^(n-1))`
with random jitter (waiting jobs have status `retrying`), until the job's
`max_attempts` is used up; then it is `failed`, which is the dead-letter
queue. A crashed worker's lost lease counts as a failed try. Handlers return
`worker.Permanent(err)` for errors not worth retrying.

### Side effects: `worker.Step` and `worker.IdempotencyKey`

Execution is at-least-once: a retried or recovered job runs its handler again
from the top. Wrap each side effect in a step, and pass the step's key to the
external system:

```go
chargeID, err := worker.Step(ctx, "charge", func(ctx context.Context) (string, error) {
    return payments.Charge(ctx, amount, worker.IdempotencyKey(job, "charge"))
})
```

A completed step is recorded in `job_steps`; later tries of the job (including
a replay from the DLQ) get the recorded result without running it again. If
the worker dies between the side effect and the record, the next try does run
it again, and the idempotency key (the same on every try) is what lets the
receiver recognise the repeat.

### Coordination through Redis (optional)

Set `FORGEFLOW_REDIS_URL` (the compose file runs Redis) and:

- **Wake-ups:** the API announces new jobs over pub/sub and idle workers
  claim at once (p50 pickup 2 ms, vs 275 ms polling), so the fallback poll
  can be slow (`FORGEFLOW_WORKER_MAX_POLL_INTERVAL=30s`).
- **One maintenance leader:** only the elected worker runs recovery and
  retry promotion (8 idle workers: 6.6 DB transactions/s, vs 21.2). A dead
  leader is replaced within `FORGEFLOW_LEADER_TTL`.
- **Rate limits:** `FORGEFLOW_RATE_LIMITS=email.send=10/s,report=100/m`
  caps how many jobs of a type start per period across the whole fleet.

PostgreSQL remains the source of truth. If Redis is down, workers poll,
every worker runs maintenance, and rate limits are not enforced; nothing is
lost, and everything resumes when Redis returns.

### Scheduling policies

| `FORGEFLOW_SCHEDULER_POLICY` | runs next |
|---|---|
| `fifo` | oldest job |
| `priority` | most urgent job (low priority can starve) |
| `aging` (default) | highest `priority + wait / FORGEFLOW_AGING_INTERVAL` (default 1m) |

```bash
FORGEFLOW_WORKER_ID=worker-A go run ./cmd/worker
curl -s -X POST localhost:8080/jobs -d '{"type":"sleep","payload":{"duration_ms":1000}}'
```

Configuration is read from `FORGEFLOW_*` environment variables; see
[config/forgeflow.env.example](config/forgeflow.env.example).

## Monitoring

| What | Where |
|---|---|
| Grafana dashboard "ForgeFlow" | http://localhost:3000 (anonymous view; admin/admin to edit) |
| Prometheus, alerts | http://localhost:9090, http://localhost:9090/alerts |
| API metrics | http://localhost:8080/metrics |
| Worker metrics | http://localhost:9101/metrics (`FORGEFLOW_WORKER_METRICS_ADDR`, `off` to disable) |

Two kinds of metric, from two places:

- **Events** (a job started, finished, waited, failed) are counted by the
  worker where they happen: `forgeflow_jobs_started_total`,
  `forgeflow_jobs_finished_total{outcome}`, `forgeflow_job_execution_seconds`,
  `forgeflow_job_queue_wait_seconds`, `forgeflow_worker_busy_slots`, lease
  recoveries, retries promoted, rate-limited claims.
- **State** (how many jobs are pending right now) is read from PostgreSQL, the
  source of truth, by the API on each scrape: `forgeflow_jobs{status,type}`,
  `forgeflow_jobs_oldest_seconds`, `forgeflow_workflows`. Only live statuses
  are counted, so the query's cost follows the queue, not the job history.

The questions from the project brief, in PromQL:

| Question | PromQL |
|---|---|
| How many jobs are pending / running / failed? | `max without (instance) (forgeflow_jobs)` |
| Which workers are busy or free? | `forgeflow_worker_busy_slots * on (instance) group_left (worker_id) forgeflow_worker_info` |
| Average execution time | `sum by (type) (rate(forgeflow_job_execution_seconds_sum[5m])) / sum by (type) (rate(forgeflow_job_execution_seconds_count[5m]))` |
| Throughput | `sum by (outcome) (rate(forgeflow_jobs_finished_total[5m]))` |
| Queue waiting time (p95) | `histogram_quantile(0.95, sum(rate(forgeflow_job_queue_wait_seconds[5m])))` |
| Success rate | `sum(rate(forgeflow_jobs_finished_total{outcome="succeeded"}[5m])) / sum(rate(forgeflow_jobs_finished_total[5m]))` |
| Retry rate | `sum(rate(forgeflow_jobs_finished_total{outcome="retry"}[5m])) / sum(rate(forgeflow_jobs_finished_total[5m]))` |
| Worker utilization | `sum(forgeflow_worker_busy_slots) / sum(forgeflow_worker_slots)` |
| Queue depth | `max without (instance) (forgeflow_jobs{status="pending"})` |

Histograms are exported as Prometheus native histograms (quantiles within
about 10%) and as classic buckets. Alert rules live in
[docker/prometheus/rules.yml](docker/prometheus/rules.yml) and are unit-tested:

```bash
docker run --rm -v $PWD/docker/prometheus:/etc/prometheus:ro --entrypoint promtool \
  prom/prometheus:v3.5.0 test rules /etc/prometheus/rules_test.yml
```

## Tests

```bash
go vet ./...
go test ./...      # unit tests only

# include PostgreSQL and Redis integration tests (each test uses a throwaway
# database / key prefix)
FORGEFLOW_TEST_DATABASE_URL='postgres://forgeflow:forgeflow@localhost:5432/forgeflow?sslmode=disable' \
FORGEFLOW_TEST_REDIS_URL=redis://localhost:6379/0 \
  go test -race ./...

# skip the ~80 s system test
go test -short ./...
```

The system test ([systemtest/](systemtest/)) builds the `api` and `worker`
binaries, runs them against a throwaway database, and SIGKILLs or freezes
(SIGSTOP longer than the lease) workers while about 400 jobs and 20
workflows drain. It then checks, in SQL: every job finished; only the jobs
meant to fail were dead-lettered; each `charge` job charged the fake provider
exactly once (including jobs that kill their worker between charging and
recording it); no workflow job started before its parents finished; 20
idempotent requests sent 3 times each made 20 jobs.

## Benchmarking

`cmd/loadgen` submits jobs through the API and reads their timings back from
PostgreSQL (database clock), tagged per run:

```bash
go run ./cmd/api & go run ./cmd/worker &
go run ./cmd/loadgen -jobs 10000 -concurrency 32            # noop jobs, as fast as possible
go run ./cmd/loadgen -jobs 5000 -rate 300 -priorities       # fixed rate, priorities 0-9
go run ./cmd/loadgen -jobs 2000 -type sleep -payload '{"duration_ms": 50}'
```

It reports submission rate, throughput (first created to last finished),
processing rate (first started to last finished; start the workers after
submitting to measure their capacity), and p50/p95/p99/max of queue wait,
execution and end-to-end time. Results from this project's machine are in
[PROGRESS.md](PROGRESS.md) (Phase 11).

To see where PostgreSQL spends its time, `pg_stat_statements` is loaded in the
compose database:

```bash
docker compose -f docker/docker-compose.yml exec postgres psql -U forgeflow -c "CREATE EXTENSION IF NOT EXISTS pg_stat_statements"
docker compose -f docker/docker-compose.yml exec postgres psql -U forgeflow -c \
  "SELECT calls, round(mean_exec_time::numeric, 3) AS mean_ms, left(query, 80) FROM pg_stat_statements ORDER BY total_exec_time DESC LIMIT 10"
```
