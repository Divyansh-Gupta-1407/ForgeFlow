# Operating ForgeFlow

Deploying, configuring, scaling, upgrading and debugging ForgeFlow. Design
background is in [architecture.md](architecture.md).

## 1. Deploying with Docker Compose

```bash
export FORGEFLOW_VERSION=$(git describe --always --dirty)   # image tag and version label
docker compose -f docker/docker-compose.yml --profile app up -d --build
docker compose -f docker/docker-compose.yml --profile app ps
```

What starts, in order:

1. `postgres`, `redis` (health-checked).
2. `migrate`: applies pending migrations, exits 0. Nothing else starts until it has.
3. `api` (port 8080 on localhost) and 3 `worker` replicas, health-checked
   with the image's `probe` binary (`/readyz` for the API, `/livez` for workers).
4. `prometheus` (finds every API and worker container through Docker DNS) and
   `grafana` (the ForgeFlow dashboard, http://localhost:3000).

```bash
curl -s localhost:8080/readyz                         # {"postgres":"ok","status":"ok"}
curl -s -X POST localhost:8080/jobs -d '{"type":"sleep","payload":{"duration_ms":500}}'
curl -s localhost:8080/workers | jq '.workers[] | {id, status, running_jobs}'
docker compose -f docker/docker-compose.yml --profile app logs -f worker
```

The compose file is a single-host deployment: good for development, demos and
small installations. The same image and variables carry over to an
orchestrator (Kubernetes, Nomad, ECS); the mapping is in §7.

## 2. Configuration

Every setting is a `FORGEFLOW_*` environment variable; all of them, with
defaults, are in [config/forgeflow.env.example](../config/forgeflow.env.example).
A process refuses to start on any invalid value and lists every problem at once.

| Setting | Default | Change it when |
|---|---|---|
| `FORGEFLOW_DATABASE_URL` | local compose DB | always, in production (TLS: `sslmode=verify-full`) |
| `FORGEFLOW_REDIS_URL` | empty (no Redis) | to get wake-ups, one maintenance leader, rate limits |
| `FORGEFLOW_API_TOKEN` | empty (open API) | **always, outside a private network** |
| `FORGEFLOW_WORKER_CONCURRENCY` | 4 | handlers are I/O-bound: more slots; CPU-bound: about one per core |
| `FORGEFLOW_DB_MAX_CONNS` | 10 | above `concurrency + 2` per worker, so slots never wait for a connection |
| `FORGEFLOW_SCHEDULER_POLICY` | `aging` | `priority` for strict order, `fifo` for submission order |
| `FORGEFLOW_LEASE_DURATION` / `HEARTBEAT_INTERVAL` | 30s / 10s | shorter lease: faster crash recovery, more sensitivity to pauses |
| `FORGEFLOW_JOB_TIMEOUT` | 5m | longer than your slowest handler |
| `FORGEFLOW_SHUTDOWN_TIMEOUT` | 15s | longer than a typical job, so deploys don't interrupt work |
| `FORGEFLOW_JOB_RETENTION` | 0 (keep forever) | set it (e.g. `168h`): `jobs` otherwise grows without bound |
| `FORGEFLOW_RATE_LIMITS` | empty | a downstream system can take only so much (`email.send=10/s`) |

### Security checklist

- Set `FORGEFLOW_API_TOKEN` (`openssl rand -hex 32`) and send
  `Authorization: Bearer <token>`. It protects every job, workflow and worker
  endpoint.
- `/livez`, `/readyz` and `/metrics` stay unauthenticated, for orchestrators
  and Prometheus. They expose no payloads or job IDs (only counts per type
  and status), but keep the API port on an internal network or behind a proxy
  that only forwards the job endpoints. Workers' metrics port (9101) should
  never be public.
- Terminate TLS at a proxy or load balancer in front of the API; use TLS to
  PostgreSQL (`sslmode=verify-full`) and Redis (`rediss://`) across machines.
- Replace the compose file's development passwords (`forgeflow`, Grafana's
  `admin/admin`); pass secrets through your platform's secret store, not
  committed files (`*.env` is git-ignored for this reason).
- The image runs as a non-root user (UID 65532) on distroless: no shell.

## 3. Scaling

```bash
docker compose -f docker/docker-compose.yml --profile app up -d --scale worker=6
```

New workers register, start claiming, and appear in Prometheus within one DNS
refresh (10 s); no configuration changes. Removed workers drain (§4).

- **Workers** scale horizontally until PostgreSQL saturates. On the 2-core
  development VM that was ~1,000–1,400 noop jobs/s, with PostgreSQL at
  ~1.2 ms CPU per job and the workers at ~0.2–0.3 ms. Real handlers are
  slower than noop, so a real fleet is usually bound by its handlers long
  before the database.
- **Slots per worker**: throughput grew to ~8 slots per process, then flattened
  (more contention on the same rows). Scale out with more processes before
  raising concurrency past that.
- **API** instances are stateless; put any number behind a load balancer.
  Every instance exports the same queue gauges: dashboards use
  `max without (instance)`.
- **PostgreSQL** is the ceiling. Before scaling it, check
  `pg_stat_statements` (loaded in compose; see the README) and the claim
  plans (§6.3).

## 4. Deploys and graceful shutdown

On SIGTERM:

- the **API** stops accepting connections and finishes in-flight requests
  for up to `FORGEFLOW_SHUTDOWN_TIMEOUT`;
- a **worker** stops claiming, lets running jobs finish for up to
  `FORGEFLOW_SHUTDOWN_TIMEOUT`, then cancels the rest and **releases** them
  (back to `pending` at once, not counted as a failure), and marks itself
  stopped in the registry.

The container's stop grace period must be **longer** than the shutdown
timeout: compose sets 20 s (API) and 25 s (workers) against 15 s. Docker's
default is 10 s, after which it sends SIGKILL; a killed worker's jobs are not
lost, but wait until their leases expire (~30 s) and count as a failed try.

Rolling upgrade:

1. Run the new `migrate` first. Migrations must be backward compatible with
   the running version (add columns and indexes; drop only in a later release).
2. Replace API instances, then workers, a few at a time. Old and new run side
   by side; `forgeflow_build_info{version}` shows which is where.

### Migrations

- Each migration runs in its own transaction with its bookkeeping row, so a
  failure leaves nothing half-applied; fix it and rerun.
- Several `migrate` processes may start at once: they serialize on an
  advisory lock (waiting by polling, see below).
- A migration whose first line is `-- forgeflow:no-transaction` runs outside a
  transaction, for `CREATE INDEX CONCURRENTLY`, which builds an index without
  blocking writes. Such a file holds one statement and must be safe to rerun
  (`IF NOT EXISTS`). Migrations 0009 and 0010 are examples.
- `CREATE INDEX CONCURRENTLY` waits for every transaction older than itself
  to finish: a long-running report query delays the migration. That is also
  why waiting migrators poll for the lock instead of blocking on it: a
  blocked migrator is such a transaction, which deadlocked the index build
  (found by `TestMigrateConcurrently`).
- If a concurrent index build fails or is interrupted, PostgreSQL leaves an
  **INVALID** index, which `IF NOT EXISTS` then skips. Find and drop it, then
  rerun `migrate`:

  ```sql
  SELECT indexrelid::regclass FROM pg_index WHERE NOT indisvalid;
  DROP INDEX CONCURRENTLY jobs_succeeded_finished_idx;
  ```

## 5. Data retention, backups, capacity

- With `FORGEFLOW_JOB_RETENTION=168h`, the maintenance leader deletes, once a
  minute in batches of 1,000, succeeded standalone jobs and succeeded
  workflows (with their jobs, edges and step records) that finished more than
  7 days ago. Dead-lettered jobs and failed workflows are never deleted
  automatically. Deleting a job frees its idempotency key.
  `forgeflow_jobs_deleted_total` counts deletions.
- **Back up PostgreSQL** (`pg_dump`, or continuous archiving for
  point-in-time recovery). It is the only stateful component. Redis needs no
  backup: compose runs it without persistence on purpose.
- Vacuum: every claim and completion rewrites the row (status is indexed, so
  updates are never HOT). Autovacuum's defaults kept up in every Phase 11
  benchmark; on a much busier system, lower `autovacuum_vacuum_scale_factor`
  for `jobs`.

## 6. Runbook

### 6.1 Alerts

Each alert below is defined in [docker/prometheus/rules.yml](../docker/prometheus/rules.yml).

| Alert | Means | Do |
|---|---|---|
| **ForgeFlowNoWorkers** | no worker target is up for 1 min | `docker compose ps worker`, worker logs; config errors print at start-up |
| **ForgeFlowQueueBacklog** | the oldest pending job of a type has waited > 5 min | not enough workers (scale), a rate limit holding it back, or a type nobody handles (next alert) |
| **ForgeFlowNoWorkerForType** | pending jobs of a type no running worker handles | deploy a worker with that handler, or fix the job type the submitter uses |
| **ForgeFlowDeadLetters** | jobs reached the DLQ in the last 10 min | `GET /jobs?status=failed`, read `last_error`; fix the cause, then `POST /jobs/{id}/retry` |
| **ForgeFlowHighFailureRate** | > 20% of a type's executions fail, for 5 min | usually a dependency of the handler is down; logs show `job failed, will retry` with the error |
| **ForgeFlowWorkerCrashes** | jobs were recovered from expired leases | workers died (OOM kill, `crash` jobs, node loss) or froze longer than the lease; `docker compose ps` restart counts |
| **ForgeFlowLostResults** | results discarded: lease lost, fenced, or not recorded | a worker paused past its lease (GC, CPU starvation) or lost the database; the job ran or will run again. Check DB reachability, CPU |
| **ForgeFlowWorkersSaturated** | > 90% of slots busy and jobs waiting, for 10 min | scale workers (§3) |
| **ForgeFlowNoMaintenanceLeader** | workers are up but none runs maintenance | Redis reachability; retries and lease recovery are stalled meanwhile |
| **ForgeFlowQueueStatsUnavailable** | the API cannot read queue state | API to PostgreSQL connectivity; `/readyz` |
| **ForgeFlowDBPoolExhausted** | most connection requests had to wait | raise `FORGEFLOW_DB_MAX_CONNS` (and PostgreSQL's `max_connections`) or reduce concurrency |

### 6.2 Useful queries

```sql
-- what is waiting, by type and status
SELECT status, type, count(*), max(now() - updated_at) AS oldest
  FROM jobs WHERE status IN ('blocked', 'pending', 'running', 'retrying', 'failed')
 GROUP BY 1, 2 ORDER BY 1, 2;

-- running jobs whose lease already expired (recovery should pick them up)
SELECT id, type, worker_id, attempt, now() - lease_expires_at AS overdue
  FROM jobs WHERE status = 'running' AND lease_expires_at < now();

-- why a job failed, try by try
SELECT attempt, failure_count, max_attempts, last_error FROM jobs WHERE id = '...';
```

### 6.3 Claims got slow

Every claim should read a handful of pages, however many jobs have finished.
If throughput drops as history grows, check the plan:

```sql
BEGIN;
EXPLAIN (ANALYZE, BUFFERS)
SELECT id FROM jobs WHERE status = 'pending' AND type = ANY('{noop}')
 ORDER BY id LIMIT 1 FOR UPDATE SKIP LOCKED;     -- the fifo pick; see storage/execution.go
ROLLBACK;
```

`Index Scan using jobs_pending_fifo_idx` (or `jobs_pending_priority_idx`) with
single-digit buffers is healthy. A scan of `jobs_pkey` with a large "Rows
Removed by Filter" is the Phase 11 bug; check that migration 0008 is applied
and the index is valid.

## 7. Mapping to an orchestrator

| Compose | Kubernetes (for example) |
|---|---|
| `migrate` with `service_completed_successfully` | a Job (or Helm pre-upgrade hook) before rolling the Deployments |
| `api` | Deployment + Service; readiness probe `/readyz`, liveness `/livez` |
| `worker` replicas | Deployment (or a HorizontalPodAutoscaler on queue wait); liveness `/livez` on 9101 |
| `stop_grace_period` | `terminationGracePeriodSeconds` > `FORGEFLOW_SHUTDOWN_TIMEOUT` |
| Prometheus `dns_sd_configs` | `kubernetes_sd_configs` (pod role) or a ServiceMonitor |
| environment | ConfigMap for settings, Secret for `DATABASE_URL`, `REDIS_URL`, `API_TOKEN` |

No manifests ship with ForgeFlow: they would be untested here. The table is
what they need to encode.
