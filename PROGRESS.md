# ForgeFlow Progress Log

## Current status

| Phase | Status |
|---|---|
| 1. Development Environment & Project Setup | ✅ Complete (2026-12-18) |
| 2. Job Management API | ✅ Complete (2026-12-18) |
| 3. Job Execution Engine | ✅ Complete (2026-12-26) |
| 4. Job Scheduling Engine | ✅ Complete (2026-12-27) |
| 5. Worker Management & Lease System | ✅ Complete (2026-12-27) |
| 6. Retry Mechanism & Dead Letter Queue | ✅ Complete (2026-12-27) |
| 7. Idempotency & Execution Reliability | ✅ Complete (2026-12-27) |
| 8. Redis Integration & Distributed Coordination | ✅ Complete (2026-12-27) |
| 9. DAG-Based Workflow Orchestration | ✅ Complete (2026-12-27) |
| 10. Monitoring & Observability | ✅ Complete (2026-12-27) |
| 11. Testing, Benchmarking & Optimization | ✅ Complete (2026-12-27) |
| 12. Containerization, Deployment & Documentation | ✅ Complete (2026-12-27) |

## How to run the tests

```bash
docker compose -f docker/docker-compose.yml up -d
go run ./cmd/migrate
FORGEFLOW_TEST_DATABASE_URL='postgres://forgeflow:forgeflow@localhost:5432/forgeflow?sslmode=disable' \
FORGEFLOW_TEST_REDIS_URL=redis://localhost:6379/0 \
  go test -race ./...
```
Without `FORGEFLOW_TEST_DATABASE_URL` / `FORGEFLOW_TEST_REDIS_URL`, the PostgreSQL / Redis integration tests are skipped.
Test count at end of Phase 12: 174 top-level tests (all pass with `-race`; `-short` skips the ~80 s system test), plus 5 promtool alert-rule test groups (`docker/prometheus/rules_test.yml`, see README) and `BenchmarkClaimDecision`:
`go test -run '^$' -bench BenchmarkClaimDecision -benchtime 50x ./internal/storage` (takes ~2 min; needs the test DB URL).

---

## Phase 12: Containerization, Deployment & Documentation ✅

### What ships
| Piece | Where | Notes |
|---|---|---|
| Image | `Dockerfile`, `.dockerignore` | multi-stage; static binaries (`api`, `worker`, `migrate`, `loadgen`, `probe`) on `distroless/static:nonroot`; 93 MB; version from `--build-arg VERSION` |
| Health check binary | `cmd/probe` | the image has no shell or curl; `probe <url>` exits 0 on 2xx |
| Build version | `internal/buildinfo` | in every log line (`"version"`) and `forgeflow_build_info{version}` (dashboard: processes by version) |
| Full stack in compose | `docker/docker-compose.yml`, profile `app` | `migrate` (one-shot) → `api` + 3 `worker` replicas, health-checked, stop grace periods 20 s / 25 s; infrastructure-only mode unchanged |
| Service discovery | `docker/prometheus/prometheus.yml` | `dns_sd_configs` on the service names, alongside the host targets, same job names |
| API authentication | `FORGEFLOW_API_TOKEN` | bearer token on job, workflow and worker endpoints; constant-time compare of SHA-256 digests; probes and `/metrics` open |
| Retention | `FORGEFLOW_JOB_RETENTION`, `storage/retention.go`, migrations 0009/0010 | the maintenance leader deletes succeeded jobs and succeeded workflows (cascade) past retention, 1,000 per statement; dead letters kept; `forgeflow_jobs_deleted_total` |
| Non-blocking index builds | migration runner | `-- forgeflow:no-transaction` first line: one statement, run outside a transaction (`CREATE INDEX CONCURRENTLY IF NOT EXISTS`) |
| CI | `.github/workflows/ci.yml` | gofmt, vet, `go test -race` with PostgreSQL and Redis services, promtool, compose config, image build and smoke test. **Not run yet** (no remote); its smoke-test commands were run locally against the image |
| Documentation | `docs/architecture.md`, `docs/operations.md`, `docs/interview-guide.md`, README | design and reasons; deploy, configure, secure, scale, upgrade, runbook per alert, orchestrator mapping; questions and answers with evidence |

### Evidence
| Check | Result |
|---|---|
| `docker compose --profile app up -d --build` | migrate exited 0 (applied 0009, 0010), API and 3 workers healthy |
| Prometheus discovery | 1 API and 3 worker containers found through DNS, all up; after `--scale worker=5` the new ones appear, after scaling down they go |
| Scale 5 → 2 under load (300 jobs of 2 s at 25/s) | the 3 removed workers each logged "no longer claiming", "all jobs finished", "stopped cleanly"; 300/300 succeeded, 0 jobs with more than one attempt, 0 failures |
| Steady load while scaling 3 → 5 → 2 (300 × 0.5 s) | 300/300 succeeded |
| API token in the container | no token 401, right token 200, `/readyz` and `/metrics` 200; loadgen with `-token`: 50/50 |
| Image | runs as `nonroot:nonroot`; `probe` and a worker config error behave as the CI smoke test expects |
| Concurrent migrations with a CONCURRENTLY migration | **deadlock** at first (see design decisions); fixed; `TestMigrateConcurrently` 3/3 |
| Retention (`TestDeleteFinished`) | deletes old succeeded jobs and succeeded workflows with their edges and steps; keeps recent successes, dead letters, live jobs, failed workflows; frees idempotency keys |

### Acceptance criteria
- [x] One container image for every binary, minimal and non-root
- [x] The whole system starts with one command, in dependency order, with health checks
- [x] Horizontal scaling of workers without configuration changes, including monitoring
- [x] Deploys don't interrupt or lose work (graceful drain verified while scaling down under load)
- [x] Items deferred to Phase 12 addressed: API authentication, service discovery, job retention, non-blocking index builds
- [x] Documentation: architecture, operations runbook, design defense, quick start
- [x] All tests pass with `-race`

### Design decisions
- **One image, role chosen by command**: what runs in CI is what deploys; no per-binary build drift.
- **Distroless static over Alpine**: no shell or package manager to patch or abuse; health checks via a 40-line Go probe.
- **`migrate` as a separate one-shot step**, not run by every API at startup: one place where schema changes happen, and API/workers start only after it succeeded.
- **Stop grace periods longer than the shutdown timeout**: Docker's 10 s default would SIGKILL a draining worker, turning a release into a lease expiry and a counted failure.
- **Migrators poll for the advisory lock.** A migrator blocked in `pg_advisory_lock` holds an open transaction, which `CREATE INDEX CONCURRENTLY` waits for while it holds the lock: PostgreSQL reported the deadlock in `TestMigrateConcurrently`. Polling `pg_try_advisory_lock` leaves no transaction open between attempts.
- **Retention deletes only success.** Dead letters are work someone still has to look at. Deleting releases idempotency keys: documented, and a key reused after retention creates a new job.
- **Probes and `/metrics` unauthenticated**: orchestrators and Prometheus must reach them; they reveal counts, not job data; network placement protects them (operations.md).
- **No Kubernetes manifests**: they could not be tested here; operations.md maps each compose setting to its orchestrator equivalent instead.

### Known limitations
- The CI workflow has never run on GitHub.
- Single-host compose only; no Kubernetes manifests, no Redis Sentinel/Cluster configuration.
- No TLS termination in the stack; credentials in the compose file are development defaults.
- A single shared token, not per-client credentials or scopes.
- Retention of dead letters is manual.

---

## Phase 11: Testing, Benchmarking & Optimization ✅

Machine: VMware VM, 2 vCPUs, 3.3 GB RAM shared with a desktop session (Firefox, VS Code); PostgreSQL, Redis, API, workers and the load generator all on it. Swap was ~3 GB in use during the runs, which made wall-clock throughput swing by up to 10× between identical runs. Decisions below rest on interleaved A/B runs, page counts and `pgbench`, not on single wall-clock numbers.

### Testing
| Added | What it proves |
|---|---|
| `systemtest/` (`TestSystemUnderChaos`) | Real `api` + 4 supervised `worker` binaries, Redis, throwaway DB; for 15 s workers are SIGKILLed or frozen (SIGSTOP 3 s > 2 s lease) at random. Afterwards, in SQL: 410 jobs succeeded, only the 10 permanent failures dead-lettered, 70 charge jobs = 70 provider charges (10 of them kill their worker between charging and recording the step), recorded step = provider charge, 20/20 workflows succeeded with no child started before a parent finished, 60 idempotent requests → 20 jobs. Fails if no job was actually recovered (so it can't pass vacuously). Typical run: 4–11 kills, 2–4 freezes, 11–50 recovered leases, 0–7 zombie results fenced |
| `TestClaimCostIgnoresFinishedJobs` | Each policy's claim reads a bounded number of pages with 20k finished jobs ahead of 20k pending (fifo 4, priority 4, aging 46); fails at > 300 |

| Planted bug | Caught by |
|---|---|
| Charge handler ignores the idempotency key | First version of the system test: **not caught** (the window between charge and step record is milliseconds; random kills missed it). Added `crash_after_charge` jobs that die exactly there: caught (81 charges for 70 jobs, 11 jobs charged twice) |
| Recovery sweeper never recovers expired leases | system test (4 jobs never finish) |
| Migration 0008 removed | claim-plan test (fifo: 424 pages, `jobs_pkey`) |
| Single-statement completion also taken by workflow jobs | 3 workflow tests (children never released) |

Coverage (unit + integration): 77.7% of statements overall; internal packages 79–98%. The `cmd/` binaries are covered by the system test, not by `-cover`.

### Benchmarking: where the time goes
`cmd/loadgen` drains pre-filled noop queues; `pg_stat_statements` (now loaded in compose) and the PostgreSQL container's cgroup CPU counter split the cost.

| Finding | Evidence |
|---|---|
| PostgreSQL is the bottleneck | per job: PostgreSQL ~1.2 ms CPU, worker ~0.27 ms, API ~0. 2 cores / 1.2 ms ≈ the ~1,000 jobs/s plateau |
| Slots help up to ~8 per worker, then plateau | 1 slot 465/s, 4: 802/s, 8: 1,012/s, 16: 998/s, 32: 823/s; 2 workers × 16: 1,091/s |
| Each job is 2 statements | 2.06 commits and 2.00 row updates per job; claim 0.76 ms + complete 0.46 ms (aging policy) |
| My first measurement was wrong | loadgen's own progress poll (`payload->>'run'`, full scan of 248k rows, 10×/s) cost ~0.75 ms PostgreSQL CPU per job. Fixed: poll through the status index, 4×/s |
| Status changes are never HOT updates | `status` is indexed, so every transition writes a new entry in every index on it; dead entries pile up until vacuum. Visible as claim page reads growing within a run (29 → 228 pages) |

### Scheduling policies compared (`pgbench`, claim + complete, 16 clients, 400k jobs, 3 interleaved runs)
| Policy | jobs/s | Notes |
|---|---|---|
| priority | 2,207 / 2,149 / 2,139 | one index walk |
| aging | 1,864 / 1,854 / 1,922 | ~13% slower: 10 probes and 10 row locks per claim, for starvation freedom |
| fifo (before) | 849 / 190 / 77 | **collapsing**: see below |
| fifo (with 0008) | 1,807 / 1,874 / 2,027 | on par with priority |
| priority, claiming 8 per statement | 3,636 / 3,571 | ~1.7×; not adopted, see decisions |

With `-priorities` (aging at 1 level/min, a 60 s backlog): p50 queue wait 5.9 s for priority 9, 61 s for priority 0: ordering is strict, and aging only reorders jobs that wait minutes, as configured.

### Optimizations made
| Change | Before → after |
|---|---|
| **FIFO claim index** (`migrations/0008`): partial index `(id) WHERE status = 'pending'`. The planner was serving `ORDER BY id` from the primary key and filtering status; FIFO finishes the oldest ids first, so each claim stepped over every finished job (61,878 rows, 30 ms) | pgbench 77 → ~1,900 jobs/s and stable; test case 424 → 4 pages. Rewriting the ORDER BY instead did not help (68–84/s) |
| **Single-statement completion** for jobs outside workflows: one fenced UPDATE instead of BEGIN/UPDATE/COMMIT; workflow jobs and lost ownership fall through to the old transaction | alternating runs, medians: 1 slot 404 → 744 jobs/s (+84%), 16 slots 1,246 → 1,389 jobs/s (+11%); worker CPU per job −25–40% |

### Acceptance criteria
- [x] The guarantees hold across real process crashes and pauses, checked end to end (system test, 3+ clean runs; can fail, as the planted bugs show)
- [x] Reproducible benchmark tool (`cmd/loadgen`) reporting throughput and latency percentiles from database timings
- [x] Bottleneck identified with measurements (PostgreSQL CPU, per statement), not guessed
- [x] Scheduling policies compared on performance (project brief: "Try different scheduling and compare performance")
- [x] Optimizations chosen from measurements, each with before/after numbers and a test that fails if it is undone
- [x] All 167 tests pass with `-race`

### Design decisions
- **Batched claiming measured, not built.** It nearly doubles database capacity in isolation, but a worker only has several free slots at once when jobs are very short; otherwise it must prefetch, holding leases on jobs that are not running yet (they wait, and other workers can't take them) and weakening priority order across workers. At ~1,000–1,400 jobs/s on 2 cores, the simpler design wins until a real workload needs more.
- **Single-statement completion keeps the store interface unchanged.** The database decides (`workflow_id IS NULL`), so no caller can pass a wrong hint; the cost is one extra primary-key lookup for workflow jobs.
- **Benchmarks on a dedicated database**, dropped afterwards; the dev database only received migration 0008.
- **The system test drives real binaries**, not the packages in-process: it is the only test that covers `cmd/`, process restarts and signals as deployed.

### Known limitations
- The race detector covers the system test's own process, not the binaries it runs (built without `-race` to keep the run near production speed).
- Absolute numbers are from a memory-starved 2-core VM; expect several times more on a dedicated machine. Relative comparisons were interleaved to cancel drift, but wall-clock runs here still vary widely.
- Not optimized (measured or noted): batched claiming; poll jitter (polling is only a fallback with Redis); workflow completion (~2× standalone, Phase 9); dead index entries from non-HOT status updates (vacuum keeps up at these rates).

---

## Phase 10: Monitoring & Observability ✅

### Where each metric comes from
| Kind | Source | Metrics | Why there |
|---|---|---|---|
| Events | the worker that saw them (`internal/metrics/worker.go`, via `worker.Observer` and `recovery.Recorder`) | `forgeflow_jobs_started_total{type}`, `forgeflow_jobs_finished_total{type,outcome}` (succeeded / retry / dead_lettered / released / lease_lost / fenced / unrecorded), `forgeflow_job_execution_seconds{type,result}`, `forgeflow_job_queue_wait_seconds{type}`, `forgeflow_worker_busy_slots` / `_slots` / `_info{worker_id}`, `forgeflow_worker_claim_errors_total`, `forgeflow_rate_limited_claims_total`, `forgeflow_leases_recovered_total{outcome}`, `forgeflow_retries_promoted_total`, `forgeflow_workers_marked_dead_total`, `forgeflow_maintenance_leader` | only the process that ran the job knows how long it took and how it ended |
| State | PostgreSQL, read by the API on each scrape (`internal/metrics/db.go`) | `forgeflow_jobs{status,type}`, `forgeflow_jobs_oldest_seconds{status,type}`, `forgeflow_workflows{status}`, `forgeflow_queue_stats_up`, `_duration_seconds`, `forgeflow_db_pool_*` | "how many are pending" is a fact about the database, not about any process; counting events would drift after every crash |
| HTTP | API middleware (`internal/metrics/http.go`) | `forgeflow_http_requests_total{route,code}`, `forgeflow_http_request_duration_seconds{route}`, in-flight | `route` is the mux pattern (`GET /jobs/{id}`), never the raw path |

Shipped with it: Prometheus v3.5.0 (scrapes every 5 s; 11 alert rules) and Grafana 12.1.0 (provisioned datasource and a 32-panel "ForgeFlow" dashboard), both in `docker/docker-compose.yml`.

### Design evidence
| Experiment | Result |
|---|---|
| Queue-state query, 1M succeeded + 100k pending jobs | counting every row: 264 ms; live statuses only (`status = ANY(...)`, indexed): **52 ms**. On the dev DB (~2k jobs) a scrape's query takes 7 ms |
| Claim latency with the queue-wait CTE (alternating runs) | no measurable change (difference within ±0.4 ms noise) |
| Queue wait, burst of 300 × 200 ms jobs, classic buckets only (each ~2.7× the last) | p95 2.77 s vs exact 1.54 s: **+80%** (linear interpolation inside one wide bucket). Offline simulation of other bucket layouts: still 14–54% off at p95 |
| Same question, native histograms (factor 1.1), burst of 120 × 1 s jobs | exact p50 / p95 / p99 4.06 / 8.12 / 8.26 s; native 4.00 / 8.23 / 8.62 s (≤ 4%). Classic happened to be close here too, because these waits spread across several buckets |
| Planted bug: queue wait measured from `created_at` | `TestClaimReportsQueueWait` fails (reports 1 h instead of 5 s; a released workflow job reports 1 h instead of ~0) |
| Raising the backlog alert threshold from 300 to 600 in a copy | promtool rule test fails |

### Evidence (real API + 3 supervised workers + Redis, Prometheus scraping)
| Check | Prometheus | PostgreSQL |
|---|---|---|
| Executions finished, no crashes (raw counters) | succeeded 160, retry 40, dead_lettered 10; started 210 | 160 succeeded, 10 failed, 50 failed tries, 210 executions (`sum(attempt)`) |
| Pending jobs, DLQ size (earlier run) | 7, 25 | 7, 25 |
| Average execution of `sleep` 1 s jobs | 1.001 s | (handler sleeps 1 s) |
| Utilization 4 s into a 120-job burst | 1.0; every worker 4/4 busy | 36 pending |
| Leader | W1 = 1, others 0 | |
| A worker crashed twice (`crash` job) | the crashed processes' counters restarted from 0; `forgeflow_leases_recovered_total` counts the recovery | job dead-lettered after 2 attempts |

Alerts seen firing in these runs: `ForgeFlowDeadLetters`, `ForgeFlowWorkerCrashes`, `ForgeFlowHighFailureRate` (the `fail` and `flaky` demo types); `ForgeFlowNoWorkerForType` and `ForgeFlowQueueBacklog` flagged the old `email.send`, `report.build`, `video.encode` jobs in the dev DB, which no handler exists for.

### Acceptance criteria
- [x] How many jobs are pending / running / failed: `forgeflow_jobs{status,type}`, read from PostgreSQL; matched the database in the end-to-end run
- [x] Which workers are busy or free: `forgeflow_worker_busy_slots` per worker, joined to worker IDs through `forgeflow_worker_info`
- [x] Average execution time: exact, from `_sum / _count`; quantiles from native histograms
- [x] Throughput, queue waiting time, execution latency, success rate, retry rate, worker utilization, queue depth: metrics, PromQL in the README, and dashboard panels
- [x] Prometheus scrapes the API and workers; Grafana dashboard provisioned from files in the repository
- [x] Failures are observable: dead letters, crashes, results lost to fencing, missing leader, stats query down, no worker for a type, pool exhaustion, backlog; each has an alert, and the alert rules have promtool tests
- [x] A down database does not break `/metrics`: queue series are dropped and `forgeflow_queue_stats_up` becomes 0 (`TestQueueCollectorDatabaseDown`)
- [x] Bounded label cardinality: route patterns, not paths; at most 50 job types from the database (the rest summed into `_other`); worker types come from registered handlers
- [x] All tests pass with `-race`

### Design decisions
- **The database answers "how many", events answer "how fast".** Event counters live in the process that saw the event. Queue state comes from one query on PostgreSQL, the source of truth, so it is right even after crashes.
- **Queue state is collected on scrape**, with a 5 s timeout and a REPEATABLE READ snapshot (so the counts agree with each other), and only by the API. Every API replica exports the same numbers; queries use `max without (instance)`.
- **Queue wait is measured on the database clock, from the moment the job became claimable** (`updated_at`), not from submission. A retried job's backoff and a workflow job's wait for its parents are not queue time. This also fixed the `queue_wait` log field, which used `created_at`.
- **Every outcome is a label value of one counter**, not a separate metric. Success and retry rates are one division, and "results lost" (`lease_lost`, `fenced`, `unrecorded`) is visible next to them.
- **Series are created at 0 at startup** for every registered type and outcome, so `rate()` and `increase()` see the first event, and the no-worker-for-type alert can tell which types a worker handles.
- **Native histograms, keeping classic buckets.** Native buckets adapt to the data (factor 1.1, ≤ 160 buckets), so quantiles stay accurate without guessing a range; classic buckets and `_sum`/`_count` keep working with any scraper. Prometheus needs `--enable-feature=native-histograms` (set in compose).
- **Workers bind their metrics port at startup and fail loudly if it is taken**, rather than running unobserved.

### Known limitations
- `/metrics` is unauthenticated on the API port (like the rest of the API; Phase 12).
- A worker that crashes loses events counted since its last scrape (up to 5 s); `rate()` handles the counter reset itself.
- Gauges are up to one scrape interval old (in one sample, Prometheus showed 72 pending while PostgreSQL already had 36).
- Scrape targets are static host ports (`:8080`, `:9101`-`:9103`); service discovery comes with containerization (Phase 12).
- No tracing, no Alertmanager (alerts are visible in Prometheus and Grafana but not sent anywhere), no log aggregation.
- Quantiles remain estimates (within about 10% with native histograms); averages are exact.

---

## Phase 9: DAG-Based Workflow Orchestration ✅

### Model
A workflow is a set of ordinary jobs (same claiming, leases, retries, idempotency) plus dependency edges:

| Piece | Where | Purpose |
|---|---|---|
| `workflows` row | status (`running`/`succeeded`/`failed`), `total_jobs`, `succeeded_jobs`, idempotency key + request hash | O(1) completion detection; the lock that serialises DAG changes within one workflow |
| `jobs.workflow_id`, `jobs.name` | unique per workflow | `depends_on` refers to names |
| `jobs.pending_deps` | counter of unfinished dependencies | `blocked` exactly while > 0 (CHECK constraint) |
| `job_dependencies(job_id, depends_on)` | edge table, indexed by `depends_on` | "children of the job that just succeeded"; written once, never changed, so acyclicity checked at submission holds forever |
| `blocked` / `skipped` statuses | kept out of `pending` | claim queries and their indexes never see a job that cannot run (same reason as `retrying`) |

| Event | Same transaction does |
|---|---|
| Job succeeds | workflow `succeeded_jobs + 1` (→ `succeeded` at total); children's `pending_deps - 1`; those reaching 0 → `pending`; their types returned so the worker publishes wake-ups |
| Job dead-lettered (by its worker **or** by lease recovery) | workflow → `failed`; recursive CTE skips every blocked job downstream |
| Job replayed (`POST /jobs/{id}/retry`, or all of them via `POST /workflows/{id}/retry`) | skipped jobs with no other dead ancestor → `blocked` with `pending_deps` recomputed, layer by layer; workflow back to `running` if nothing else is dead |
| Transient failure (retries left) | nothing: dependents keep waiting |

### Design evidence
| Experiment | Result |
|---|---|
| Fan-in release, 2 parents finishing at once (barrier between their updates and the check), 200 trials | naive "are all my parents succeeded?" check: **child stranded in 186/200**; atomic counter decrement: **0/200** |
| Same naive check inside the real code (mutation), 40-parent fan-in × 25 rounds | **not caught**: the workflow row lock already serialises completions. With the lock removed too: stranded in every round (`blocked:40`). Both protections are kept; the counter does not depend on the lock |
| Completion throughput, 16 goroutines, shuffled (medians of 5) | standalone ~1,500/s; 100 workflows × 4 jobs ~650/s; one workflow × 400 jobs ~510/s. The lock costs ~20%; most of the gap is the transaction (5 round trips, 2 extra row writes) |
| `Complete` latency, sequential | standalone p50 1.1 ms; workflow job p50 2.1 ms |
| Release query plan | 797 jobs, no stats on edges: seq scan (0.15 ms, cheapest at that size); 200k jobs after ANALYZE: index scans, 0.13 ms |

| Mutation | Caught by |
|---|---|
| M1 naive release check | `TestWorkflowRunsInDependencyOrder`, `TestRepeatedCompleteInWorkflowCountsOnce`, `TestReplayRacingCompletionNeverStrandsJob` (via the counter, see above) |
| M2 replay without the workflow lock | `TestReplayRacingCompletionNeverStrandsJob` (child left blocked on a finished parent) |
| M3 release also decrements skipped children | `TestReplayRacingCompletionNeverStrandsJob` |
| M4 un-skip ignores another dead ancestor | `TestReplayKeepsJobWithAnotherDeadParentSkipped` |
| M5 skip only direct children (no recursion) | 3 tests, incl. `TestRecoveryDeadLetterSkipsDownstream` |

### Evidence (real API + 2 supervised workers + Redis)
| Scenario | Result |
|---|---|
| Diamond extract(300) → left(300), right(300) → merge(100), 5 runs | left/right on **different workers, started ≤ 2 ms apart**; dependents started **6-16 ms** after their last dependency's `finished_at` (20 ms on a cold worker); wall 740-780 ms vs 700 ms critical path (serial: 1000 ms) |
| a (dies on attempt 1, budget 1) → b → c, plus x(300) → y | a `failed`, b/c `skipped` ("upstream job … failed"), x/y succeeded, workflow `failed`; `POST /jobs/{a}/retry` → a succeeded on attempt 2, b/c ran once, x/y **not re-run**; workflow `succeeded` |
| root(`crash`, budget 2) → child, plus sibling | worker killed twice, lease recovery dead-lettered root, **child skipped in the same transaction**, sibling succeeded, workflow `failed` |
| Cycle `a ↔ b` | 422 `jobs: dependency cycle (→ means depends on): a → b → a` |
| Same workflow twice with one `Idempotency-Key` | same id, second response `Idempotent-Replayed: true` |

### Acceptance criteria
- [x] Migration 0007: `workflows`, `job_dependencies`, `blocked`/`skipped`, `pending_deps`, constraints for every DAG invariant (tested by `TestWorkflowConstraints`)
- [x] `POST /workflows` validates names, references, self/duplicate deps, size limits and cycles (reported as the cycle), all before storing; stored atomically (`TestCreateWorkflowIsAtomic`)
- [x] Blocked jobs are never claimed; a job runs only after all dependencies succeeded; independent jobs run in parallel
- [x] Release happens in the success's transaction; concurrent parent completions release a child exactly once; a repeated `Complete` neither double-counts nor double-releases
- [x] Failure policy: dead-letter → downstream skipped (transitively), workflow failed, independent branches continue; also when the dead-lettering comes from lease recovery
- [x] Replay resumes the workflow without re-running succeeded jobs; jobs with another dead ancestor stay skipped; replay racing a completion never strands a job
- [x] `GET /workflows/{id}` (one snapshot), `GET /workflows` (keyset, status filter), `POST /workflows/{id}/retry`, `Idempotency-Key` on submission
- [x] Released dependents wake workers through Redis
- [x] `go vet` and `go test -race` pass (155 tests)

### Design decisions
| Decision | Choice | Why |
|---|---|---|
| Release mechanism | counter decremented in the parent's success transaction | Atomic under concurrency (row lock), O(1) per edge, and cannot be lost by a crash: no reconciler or outbox needed |
| Concurrency control | per-workflow row lock for every change to blocked/skipped jobs and counters; workflows locked in id order when several | Makes replay's recompute safe against concurrent completions; different workflows never contend; ordered locking prevents deadlock between recovery batches |
| Failure policy | skip downstream, keep independent branches running | Their work stays valid and is kept for the replay; fail-fast cancellation would waste it. Configurable trigger rules are future work |
| `skipped` vs `failed` | separate terminal status | A skipped job did not fail and is not in the DLQ; replaying the real failure un-skips it |
| Edges | table, not `uuid[]` on jobs | The hot lookup is by parent; a btree on `depends_on` serves it directly |
| Cycle detection | Kahn's algorithm, then walk parents of a left-over node to report one concrete cycle | O(V+E); clients get a fixable error, not just "cycle detected" |
| Bulk insert | `COPY` for jobs and edges | One round trip for up to 500 jobs + 25k edges |
| Idempotency for workflows | sha256 of the canonical request (payload keys sorted, numbers verbatim, `depends_on` sorted) | A DAG is too large to compare column by column |
| Read consistency | `GET /workflows/{id}` in one REPEATABLE READ read-only transaction | Counters and job list from the same snapshot |
| Scope of dependencies | within one workflow only | Cross-workflow edges would make failure propagation and replay span workflows |

### Known limitations
- No data passing between jobs: a job cannot read its parents' results (handlers can share data through external storage named in the payload).
- No cancellation of a workflow, no per-job trigger rules (e.g. "run even if a parent failed"), no conditional branches.
- Released jobs keep their submission time, so `fifo` and `aging` treat them as having waited since the workflow was submitted (they run ahead of newer standalone jobs).
- Completing a workflow job costs ~2× a standalone completion (transaction of ~5 round trips); within one workflow completions are serialised (~500/s measured). Candidate for Phase 11: a single-statement version with data-modifying CTEs.
- A `Complete` retried after a lost reply reports no released jobs, so their wake-up is skipped; the fallback poll picks them up.
- Workflows are limited to 500 jobs; larger pipelines need to be split.

---

## Phase 8: Redis Integration & Distributed Coordination ✅

### What Redis does, and what happens without it
| Feature | Mechanism | Redis down → |
|---|---|---|
| Wake-ups | API/promoter/release `PUBLISH jobs:ready <type>`; each worker process wakes one idle slot | Workers poll (fallback poll kept); after resubscribing, a `*` wake-up covers missed messages |
| Maintenance leader | `SET leader:maintenance <id> NX PX ttl`, renewed (Lua: only if still ours) every ttl/3; only the leader sweeps/promotes | `IsLeader` = true everywhere: every worker sweeps, exactly as in Phase 7 |
| Rate limits per type | Token bucket per type, Lua script on Redis's clock; take tokens before claiming, refund unused ones | Fail-open: no limits (logged); downstream errors fall to Phase 6 retries |

PostgreSQL remains the only source of truth; Redis runs with persistence disabled because nothing in it must survive a restart.

### Evidence (real processes)
| Measurement | Before (Phase 7) | With Redis |
|---|---|---|
| Pickup latency, idle system, 2 workers × 4 slots, 20 sparse jobs | p50 275 ms, p90 677 ms, max 1000 ms (poll ≤ 5 s) | **p50 2 ms, p90 4 ms, max 7 ms** (fallback poll 30 s) |
| Idle DB load, 2 workers | 5.9 tx/s | 3.1 tx/s |
| Idle DB load, 8 workers | 21.2 tx/s (~2.7 per worker; mostly everyone promoting/sweeping) | **6.6 tx/s** (~0.6 per extra worker) |

| Scenario | Result |
|---|---|
| `kill -9` the leader (TTL 3 s) | another worker became leader **2.9 s** later |
| Redis stopped | every worker logged "leadership unknown, every worker runs maintenance"; a `crash` job (budget 2) was recovered once and dead-lettered by sweeps from non-leaders; a new job still ran (polling) |
| Redis started again | election resumed (one leader), all workers resubscribed, next job's pickup **3 ms** |
| `sleep=5/s` limit, 60 jobs, 3 workers × 4 slots | **exactly 5 starts per second for 12 s**, spread 17/24/19 across workers; 10 unlimited `noop` jobs all ran within the first second |
| Limiter under 16 concurrent clients, 20/s for 1.5 s | 50 granted = burst 20 + 1.5 s × 20: never over |
| Mutations: elector renews any key / no `*` after resubscribe / no token refunds | each fails its test (5 leaders; resubscription never announced; limit starves). The refund test initially did **not** catch it — it never exercised refunds — and was fixed |
| Bug found | go-redis logged plain-text lines to stderr, breaking JSON logs; routed through slog (debug) |

### Acceptance criteria
- [x] Redis in compose (no persistence), `FORGEFLOW_REDIS_URL` optional; unreachable Redis at startup is a warning, not a failure
- [x] Wake-ups published only after commit (create, DLQ replay, release, promotion); one slot per process per wake-up
- [x] Subscriber reconnects/resubscribes by itself and announces `*` after each (re)subscribe
- [x] Leader election: exactly one leader under concurrent election; renewal keeps it; resign hands over at once; dead leader replaced after TTL; leader's local view expires from send time
- [x] Fail-open everywhere when Redis is down, verified with real processes
- [x] Fleet-wide token-bucket rate limits per type; never exceeded under concurrency; unused tokens refunded
- [x] Logs stay one JSON object per line
- [x] `go vet` and `go test -race` pass (129 tests)

### Design decisions
| Decision | Choice | Why |
|---|---|---|
| Client library | `github.com/redis/go-redis/v9` | Official Redis client; pooling, pub/sub with automatic resubscribe, Lua scripts via EVALSHA |
| Wake-up transport | Redis pub/sub, not Postgres LISTEN/NOTIFY | Spec puts coordination in Redis; LISTEN needs a dedicated DB connection per process and NOTIFY adds work to every committing transaction |
| Wake-ups as hints | fire-and-forget, fallback poll kept | Pub/sub drops messages while disconnected; correctness never depends on delivery |
| Thundering herd | one wake token per message per process | N processes, not N × slots, race for each job; SKIP LOCKED makes losers cheap |
| Leader lease safety | no fencing tokens | Two leaders at once is harmless (maintenance is idempotent, SKIP LOCKED). A correctness-critical leader would need fencing, as job attempts have |
| Leadership when Redis is down | everyone acts (fail-open) | Maintenance from all (safe) beats maintenance from none |
| Rate limit clock | Redis `TIME` in the script | Worker clocks may differ; same rule as using the DB clock for leases |
| Rate limit order | take, claim, refund unused | Never exceeds the limit; cost: tokens briefly held by other slots |
| Rate limit when Redis is down | fail-open | Stopping limited types entirely is worse for most workloads; downstream quota errors become retries |
| Poll interval with Redis | explicit setting (env example: 30 s), default unchanged | No hidden coupling between settings |

### Known limitations
- Wake-ups reach every worker process: with many processes per job type, N claim queries race for each new job (cheap, not free).
- Rate limits must be configured identically on every worker; the last caller's parameters shape the bucket.
- Rate limits count starts, not concurrency: a limit of 5/s with 60 s jobs still allows 300 concurrent jobs.
- During a Redis outage limits are not enforced.
- Single Redis node; no Sentinel/Cluster configuration yet (Phase 12).
- The API does not report Redis in `/readyz` (Redis is optional); it is visible in logs only (metrics in Phase 10).

---

## Phase 7: Idempotency & Execution Reliability ✅

### Why duplicates happen, and what each layer does about them
| Where a duplicate comes from | Defence | Guarantee |
|---|---|---|
| Client retries `POST /jobs` after a timeout (response lost) | `Idempotency-Key` header + unique partial index | One job per key; retries get the original back |
| Worker's write succeeded but its reply was lost, and it retries | Idempotent `Complete`/`Fail`/`Release` | Repeating a landed transition reports success, same outcome |
| Outcome write hits a DB blip after the job finished | Retry with backoff (100 ms → 2 s, up to one lease length), lease kept renewed | The finished job is not re-run |
| Job retried / recovered / zombie re-runs the handler | `worker.Step` checkpoints in `job_steps` | Completed steps are not executed again |
| Crash between a side effect and its checkpoint | `worker.IdempotencyKey(job, step)` passed to the receiver | Receiver deduplicates: effectively once |

Exactly-once *execution* is impossible here (the side effect and the record live in different systems and cannot commit together). What the layers give is **at-least-once execution with effectively-once effects**.

### Design evidence
| Experiment | Result |
|---|---|
| "Insert or return existing" as one CTE statement, 20×20 concurrent duplicate requests | **48 of 400 got no job back**: the CTE's snapshot predates the other request's commit |
| Two statements (INSERT … ON CONFLICT DO NOTHING, then SELECT), 50 concurrent, ×5 | every request got the one job; 1 row |
| Mutation: idempotent re-check removed from `finish` | `TestTransitionsAreIdempotent` fails (2nd Complete → ErrNotOwner) |
| Mutation: `Step` ignores the record | `TestStepRunsOnceAcrossTries` fails: charged 3 times over 3 tries |
| Mutation: no lease renewal while recording | `TestOutcomeWriteIsRetried` fails: 0 renewals during 700 ms of retries |

### Evidence (real processes; supervised workers restart after a crash; lease 3s)
| Scenario | Result (identical in 2 runs) |
|---|---|
| S1 `charge`, receipt fails twice | succeeded on try 3; `charge` step recorded by attempt 1, `receipt` by attempt 3; **1 charge** |
| S2 `charge`, worker crashes after charging, before the checkpoint | worker exited 3, job recovered; charge ran again but provider deduplicated by key: **1 charge** |
| S3 same crash, random key instead of `IdempotencyKey` | **2 charges** (600 for a 300 job): the duplicate the key prevents |
| S4 10 concurrent identical `POST /jobs` with one key | 10× 202, 9× `Idempotent-Replayed: true`, 1 job; same key + other body → 422 |
| S5 Postgres restarted as a job finishes | in 2 of 5 runs the restart hit the write: 2 failed tries, recorded on try 3, attempt stayed 1 (not re-run); in 3 runs the DB was back first |
| Bug found by S1–S3 | two workers starting together raced on the demo `CREATE TABLE IF NOT EXISTS`; fixed with an advisory lock (18 simultaneous starts, 0 failures) |

### Acceptance criteria
- [x] Migration 0006: `idempotency_key` (unique partial index), `job_steps` (PK job_id+name, FK cascade)
- [x] `POST /jobs` honours `Idempotency-Key`: replay → 202 + original job + `Idempotent-Replayed`; different body → 422; bad key → 400
- [x] Payloads compared as jsonb (whitespace/key order don't matter)
- [x] Concurrent duplicate submissions create exactly one job, and all get it back
- [x] `Complete`, `Fail`, `Release` idempotent per attempt; fencing still rejects stale attempts
- [x] Outcome writes retried on transient errors, bounded, with leases renewed meanwhile; fencing rejections not retried
- [x] `worker.Step` (generic, JSON results, first writer wins, recorded even after cancellation) and `worker.IdempotencyKey`
- [x] Steps survive a DLQ replay
- [x] `go vet` and `go test -race` pass (111 tests)

### Design decisions
| Decision | Choice | Why |
|---|---|---|
| Key scope and lifetime | global, kept as long as the job row | No tenants yet; retention arrives with job cleanup (Phase 12) |
| Replay response | 202 + the job's *current* state, `Idempotent-Replayed: true` | Client code needn't special-case it; the header tells those who care |
| Detecting a replay | returned ID ≠ generated ID | IDs are generated in Go, so no extra flag is needed through the store interface |
| Lookup after conflict | separate statement | Fresh READ COMMITTED snapshot sees the concurrent commit (see experiment) |
| Step records | first writer wins, **not fenced** | Fencing guards decisions about job state; a step record states a fact (the effect happened). Refusing it from a lapsed worker would only cause a repeat |
| Step record on cancellation | written with a detached context | Same reason: the effect already happened |
| Step results | JSON round trip, also on first run | Every try sees exactly what later tries will see |
| Outcome-write retry bound | one lease length, stop on lease loss | Long enough for a failover; past that, recovery owns the job anyway |
| Idempotency identity | `attempt` (not `worker_id`) | Same rule as fencing: the attempt is the owner's identity |

### Known limitations
- **A crash between a side effect and its checkpoint re-runs the effect.** Only a receiver that honours the idempotency key makes that harmless; effects on systems without such keys stay at-least-once.
- An idempotency key reused after a long time still returns the old job (keys never expire).
- A repeated `Fail` after the job's lease was recovered for the same attempt reports recovery's outcome (failure counted once either way).
- No transactional outbox: a handler cannot commit its own DB writes atomically with the job's completion (would give true exactly-once for DB-local effects).
- Step names are the handler's contract: renaming a step makes in-flight jobs run it again.

---

## Phase 6: Retry Mechanism & Dead Letter Queue ✅

### State machine
```
running ──success──────────────────────────────────────▶ succeeded
   │──transient error / timeout / panic / lost lease, budget left ─▶ retrying ──due (promoter)──▶ pending
   │──Permanent(err) or failure_count reaches max_attempts ───────▶ failed  (= dead-letter queue)
   └──graceful shutdown release (budget untouched) ──▶ pending          │
                                                     POST /jobs/{id}/retry ──▶ pending (fresh budget)
```
Backoff after the n-th failure: `min(max, base·2^(n-1)) × uniform(0.5, 1)` (equal jitter), computed in SQL on the DB clock.

### Design evidence: why a separate `retrying` status
100k jobs waiting out their backoff, ahead of 1 ready job (rolled-back transaction on the dev DB):
| Model | Rows filtered to claim 1 job | Buffers | Time |
|---|---|---|---|
| A: `pending` + `run_after <= now()` filter | 100,650 | 2,213 | 15.9 ms |
| B: separate `retrying` status (chosen) | 7 | 10 | 0.05 ms |

(One earlier B run showed 3,117 buffers that did not reproduce in two later runs; treated as noise.)

### Evidence (real processes; base 1s, lease 3s)
| Scenario | Result |
|---|---|
| flaky, fails 2× | succeeded on try 3; gaps 1.0 s and 2.0 s (within backoff windows plus 200 ms promotion granularity) |
| always fails, budget 3 | DLQ after 3; replay → 202, 3 more tries (attempt 4–6), DLQ again; replay of a non-failed job → 409 |
| permanent, budget 10 | DLQ after 1 |
| poison pill (`os.Exit` in the handler), budget 2 | crashed workers S1 and S2, then DLQ; S3 stayed up |
| Jitter removed (mutation) | jitter test failed: 100 retries bunched in 103 ms |

### Acceptance criteria
- [x] Migration 0005: `max_attempts` (1–25, default 3), `failure_count`, `run_after`, `retrying` status, constraints, promoter index
- [x] Transient failures retry with exponential backoff and equal jitter; bounds checked against `jobs.Backoff.Range`
- [x] `worker.Permanent(err)` (also when wrapped) skips retries; panics and timeouts are transient
- [x] Lost leases spend budget, so poison pills end in the DLQ (integration test + real crash loop)
- [x] Graceful releases don't spend budget
- [x] Promoter (every worker, every 1 s, SKIP LOCKED) makes due retries claimable
- [x] DLQ = `GET /jobs?status=failed`; replay `POST /jobs/{id}/retry` (202 / 409 / 404 / 400)
- [x] `max_attempts` settable per job on submit
- [x] `go vet` and `go test -race` pass

### Design decisions
| Decision | Choice | Why |
|---|---|---|
| Waiting retries | own status `retrying` + promoter | Claim queries and indexes only ever see ready jobs (see evidence) |
| DLQ storage | terminal `failed` status in `jobs`, not a separate table | No row moves; job references (Phase 9 DAGs) stay valid; partial indexes keep hot paths clean |
| Budget counter | `failure_count`, separate from `attempt` | `attempt` is a fencing token (never decreases); the budget resets on replay |
| What spends budget | handler errors, timeouts, panics, lost leases | A crash is a failure, otherwise poison pills loop; shutdown releases are not |
| Backoff location | one SQL expression shared by Fail and recovery | One implementation, DB clock, per-row `random()` jitter |
| Jitter | equal (`0.5–1 ×`) | Spreads synchronized failures but keeps a minimum delay, unlike full jitter |
| Fail decision | decided inside the fenced UPDATE (CASE) | No read-decide-write race on `failure_count` |
| Error classification | opt-in `Permanent` | Unknown errors are safer to retry than to drop |

### Known limitations
- Retry timing granularity = promote interval (1 s default): a retry can run up to 1 s late.
- One backoff policy per deployment; no per-type policy, `Retry-After` support or circuit breaker.
- Replay is one job at a time; no bulk replay by type or error.
- ~~Retries re-run side effects~~ — addressed in Phase 7 (`worker.Step` + `worker.IdempotencyKey`).
- ~~Each worker runs the promoter~~ — with Redis, only the elected leader does (Phase 8).
- `last_error` holds only the most recent failure; there's no per-attempt history table.

---

## Phase 5: Worker Management & Lease System ✅

### How it works
```
claim ──▶ attempt = attempt+1 (fencing token), lease_expires_at = now()+30s
  │
  ├─ heartbeat every 10s: ONE batched UPDATE renews all live holds (id, attempt)
  │     renewal rejected  ──▶ cancel handler (ErrLeaseLost), record nothing
  │     renewals failing  ──▶ self-fence after 30s from last successful send
  │
  ├─ complete/fail/release: WHERE id AND attempt AND worker_id AND status='running'
  │
recovery sweep (every worker, every 10s):
  running AND lease_expires_at < now()  ──▶ pending, last_error = why   (SKIP LOCKED)
  workers silent for > lease            ──▶ status 'dead'
```

### Evidence (real processes; demo timings lease 6s / heartbeat 2s / sweep 1s)
| Scenario | Result |
|---|---|
| `doomed` job stuck since Phase 3 | recovered on first sweep; finished as attempt 2 by `rescuer` |
| `kill -9` mid-job | B owned the job 6.1 s after the kill (about one lease); succeeded as attempt 2; A marked `dead` |
| `SIGSTOP` 10 s (zombie) | H took over as attempt 2; on waking, Z tried to **complete** attempt 1 and **fencing rejected it**; final row: H, attempt 2 |
| Removing `attempt = $2` from Complete | zombie test fails: stale attempt overwrote the running attempt 2 as `succeeded` |

### Acceptance criteria
- [x] Migration 0004: `attempt`, `lease_expires_at`, `jobs_running_has_lease`, recovery index, `workers` table; legacy running rows made recoverable
- [x] Claim issues a lease on the DB clock and increments `attempt`
- [x] Complete/Fail/Release/Renew fenced by attempt, including against the same worker id
- [x] Batched lease renewal; rejected renewal cancels the handler with `ErrLeaseLost`, nothing recorded
- [x] Self-fencing when renewals fail, measured from send time (unit test: cancels at about one lease)
- [x] Handlers stuck past their timeout stop being renewed
- [x] Recovery sweep in every worker: 8 concurrent sweepers × 200 jobs, each recovered exactly once
- [x] Worker registry: register/upsert, heartbeat, stopped on graceful exit, dead when silent; `GET /workers` with `free_slots`/`busy`
- [x] Config validated: lease ≥ 2 × heartbeat
- [x] `go vet` and `go test -race` pass

### Design decisions
| Decision | Choice | Why |
|---|---|---|
| Time source | Postgres `now()` for every lease | No clock skew between worker machines |
| Fencing token | monotonic `attempt` per job | `worker_id` alone can't tell a zombie slot from the same worker's new claim |
| Renewal granularity | per job, batched per worker | Per-job leases let one stuck handler expire alone; batching keeps it one query per tick |
| Who recovers | every worker, no leader | Atomic SKIP LOCKED update needs no election; recovery runs whenever any worker is up |
| Lease lapsed but not yet recovered | original holder may still complete | Its result is valid if nobody took over; fencing rejects it if someone did |
| Self-fence base | time the request was sent | Postgres computed expiry after that, so the local deadline is never later than the DB's |
| Registry | bookkeeping only | Correctness rests on the job row (attempt + lease), never on `workers` |
| Retry limits | not here | Recovery always requeues; limits, backoff and DLQ are Phase 6 |

### Known limitations
- ~~Poison jobs loop forever~~ — fixed in Phase 6 (lost leases spend the retry budget; real crash loop ends in the DLQ).
- **At-least-once:** in the zombie run, the work executed twice (Z#1 and H#2). Side effects need Phase 7 idempotency.
- Self-fencing is best-effort (a frozen process can't act on time). The DB fence is the guarantee, as the zombie run showed.
- Worst-case detection is about lease + sweep interval (40 s with defaults); shorter leases mean more heartbeat writes.
- Heartbeat writes are one UPDATE per worker per tick (plus one registry UPDATE); fine for hundreds of workers, worth batching beyond that.
- `last_error` keeps the recovery reason even after a later attempt succeeds (useful history, but possibly surprising).

---

## Phase 4: Job Scheduling Engine ✅

### Policies (`FORGEFLOW_SCHEDULER_POLICY`)
| Policy | Next job | Claim query |
|---|---|---|
| `fifo` | smallest id (submission order) | index scan on `jobs_status_id_idx` |
| `priority` | highest priority, then oldest | index scan on `jobs_pending_priority_idx` |
| `aging` (default) | highest `priority + wait / FORGEFLOW_AGING_INTERVAL` | oldest job of each of 10 levels (10 index probes), best of those |

Priority is 0–9 (default 5) and set per job with `"priority"` in `POST /jobs`.
Upper bound on starvation under aging: a priority-p job overtakes fresh p9 work after `(9 − p) × interval`.

### Evidence
**Cost of one claim decision** (`BenchmarkClaimDecision`; ~1 ms floor = BEGIN/query/ROLLBACK round trips):
| pending | fifo | priority | aging | aging_naive |
|---|---|---|---|---|
| 1k | 1.6 ms | 1.0 ms | 0.7 ms | 2.0 ms |
| 10k | 1.6 ms | 0.7 ms | 0.8 ms | 13.5 ms |
| 100k | 1.1 ms | 0.9 ms | 0.8 ms | 136 ms |
| 1M | 0.7 ms | 0.6 ms | 1.2 ms | **1,668 ms** |

At 1M pending: `aging` touched about 66 pages (10 index probes) in 0.6 ms; `aging_naive` scanned the full table and sorted it on disk (47 MB) in 1,657 ms.

**Scheduling quality** (1 worker slot, 10 p0 jobs then a stream of p9 jobs at about capacity for 8 s):
| policy | p0 max wait | p9 avg wait |
|---|---|---|
| fifo | 0.62 s | 0.48 s |
| priority | 7.75 s (starved until the stream stopped) | 0.04 s |
| aging, 500 ms | 4.96 s (predicted 4.5 s + p9 wait) | 0.20 s |

### Acceptance criteria
- [x] Migration 0003: `priority smallint 0–9 DEFAULT 5` (instant ADD COLUMN) + partial index on pending
- [x] API accepts optional `priority`; 0 is not confused with "omitted"; out-of-range → 422
- [x] Policy definitions in Go (`internal/scheduler`), unit tested, including the starvation boundary
- [x] SQL claim order equals the Go definition for all policies on randomised data (integration test); a broken aging rate is caught by the test
- [x] Starvation shown under `priority` and prevented under `aging` (deterministic test + real-process experiment)
- [x] No duplicate claims under 20-way contention for `priority` and `aging`
- [x] Benchmark: aging cost flat from 1k to 1M pending; naive version linear
- [x] Policy and aging interval configurable; workers log the policy and each job's queue wait
- [x] `go vet` and `go test -race` pass

### Design decisions
| Decision | Choice | Why |
|---|---|---|
| Priority range | 0–9 | Aging cost = number of levels; 10 is enough for real use |
| Aging algorithm | best of the oldest job per level | Within a level the oldest always scores highest; exact, works for any `a`, needs no background updates |
| Rejected: periodic re-scoring job | – | Rewrites every pending row each tick: write amplification, WAL churn, stale scores between ticks |
| Rejected: expression index on the score | – | Score depends on `now()` and on `a`; an index would fix `a` in the schema |
| Spec vs implementation | Go spec in `scheduler`, SQL in `storage`, test proves equal | Readable rules; efficient execution |
| Aging parameter | interval per level (`a = 1/interval`) | Easier to reason about than a raw rate |
| Index | partial `(priority DESC, created_at, id) WHERE status='pending'` | Serves priority and aging; finished jobs never bloat it |

### Known limitations
- Under contention, SKIP LOCKED gives "best *unlocked* job", so parallel claims are only approximately in policy order.
- Aging locks up to 10 candidate rows per claim (`dirtied=9` vs 1); they are released within the same statement.
- `type = ANY(...)` is applied as an index filter: a worker handling a rare type may step over many other-type rows.
- All workers should share one policy; mixed policies are allowed but make ordering hard to reason about.
- The plain `CREATE INDEX` in 0003 blocks writes while it builds; use `CONCURRENTLY` for large production tables (Phase 12).
- FIFO orders by API-stamped id; aging and priority by DB `created_at`. They agree for a single API instance.

---

## Phase 3: Job Execution Engine ✅

### How it works
```
worker process (cmd/worker)            PostgreSQL
 ├─ slot 0 ─┐
 ├─ slot 1 ─┼─ Claim ── UPDATE … WHERE id = (SELECT … FOR UPDATE SKIP LOCKED) ─▶ pending → running
 ├─ slot 2 ─┤   │
 └─ slot 3 ─┘   ├─ run handler (timeout, panic recovery)
                └─ Complete / Fail / Release ── WHERE id=$1 AND status='running' AND worker_id=$me
```

### Evidence for the claim query (20 claimers, 200 jobs)
| Query | Duplicate claims | Time with lock held 5 ms |
|---|---|---|
| no lock | ~265 (every run) | – |
| `FOR UPDATE` | 0 | 2.14 s (workers queue on one lock) |
| `FOR UPDATE SKIP LOCKED` | 0 | 0.63 s (limited by 4-connection test pool) |

### Acceptance criteria
- [x] Migration 0002: `worker_id`, `started_at`, `finished_at`, `last_error` + CHECK constraints
- [x] Atomic claim with `FOR UPDATE SKIP LOCKED`; FIFO by id; only registered types
- [x] 20 concurrent claimers × 300 jobs: every job claimed exactly once (integration test)
- [x] Ownership-guarded Complete/Fail/Release; late or foreign updates get `ErrNotOwner`
- [x] Worker pool with configurable concurrency; peak concurrency equals the limit (unit test)
- [x] Handler errors, panics and timeouts mark the job failed with `last_error`
- [x] Idle polling backs off exponentially (500 ms → 5 s); claim errors don't stop the loop
- [x] Graceful shutdown: stop claiming → drain → cancel and release after timeout
- [x] E2E: 2 worker processes, 227 jobs, 0 duplicate executions, ~50/50 split
- [x] Real-process checks: drain (A), forced release (B), kill -9 (C)
- [x] `go vet` and `go test -race` pass

### Design decisions
| Decision | Choice | Why |
|---|---|---|
| Claim vs. execute | claim in a one-statement transaction; execute outside it | Long transactions would hold a connection per job, hold locks and block VACUUM |
| Completion guard | `WHERE status='running' AND worker_id=$me` | A stale worker can't overwrite another worker's result; Phase 5 adds lease fencing |
| Shutdown context | claims and outcome writes ignore SIGTERM, with their own timeout | Avoids the "committed, but the client saw a cancel" ambiguous outcome |
| Forced-shutdown result | release to `pending`, not `failed` | The job didn't fail; the worker left |
| Unknown types | workers claim only types they handle | Lets specialised worker fleets share one table |
| Wake-up mechanism | polling with exponential backoff | Simple and robust; Redis wake-ups added in Phase 8 (polling kept as fallback) |
| Panics | recovered per job, stack logged, `panic: …` stored | One bad handler mustn't crash the process and its other jobs |

### Known limitations (handled by later phases)
- ~~A crashed worker's job stays `running` forever~~ — fixed in Phase 5 (the `doomed` row was recovered).
- A released or recovered job runs again: **at-least-once**. Handlers with side effects need Phase 7 idempotency.
- No retries: one failure is final (Phase 6).
- FIFO only; no priority (Phase 4).
- Handlers that ignore `ctx` can't be stopped (a Go limitation); Run reports them after the drain.
- One claim per job (one DB round trip each); batch claiming is an optimisation for Phase 11.
- Idle slots poll without jitter; with many processes their polls can line up.

---

## Phase 1: Development Environment & Project Setup ✅

### Acceptance criteria
- [x] Go toolchain installed (go1.27.5 at `~/.local/go`), gcc, git, Docker
- [x] Go module initialised (`module forgeflow`)
- [x] Configuration from environment, validated, unit tested
- [x] Structured JSON logging (`log/slog`)
- [x] PostgreSQL pool with bounded startup retry; exits 1 with a clear error when the DB is unreachable
- [x] `/livez` and `/readyz`; `/readyz` 200 → 503 → 200 as Postgres stops and restarts; `/livez` stays 200
- [x] Graceful shutdown on SIGINT/SIGTERM for api and worker (exit 0)
- [x] `go vet`, `go build`, `go test -race` pass
- [x] git repository initialised

### Design decisions
| Decision | Choice | Why |
|---|---|---|
| Postgres driver | `jackc/pgx/v5` + `pgxpool` | Native protocol, best-maintained Go driver; supports `SKIP LOCKED`, advisory locks, `LISTEN/NOTIFY` |
| HTTP router | stdlib `net/http` (method patterns) | No dependency needed |
| Logging | stdlib `log/slog`, JSON | Structured, zero dependencies |
| Config | env vars, injectable `getenv` | 12-factor; testable |
| Startup without DB | retry with backoff, then exit 1 | Handles compose startup order without hiding outages |
| Compose services | Postgres only | Redis added in Phase 8; Prometheus/Grafana arrive in Phase 10 |

---

## Phase 2: Job Management API ✅

### API contract
| Method & path | Success | Errors |
|---|---|---|
| `POST /jobs` `{"type": "...", "payload": {...}}` | **202** + `Location: /jobs/{id}` + job | 400 `invalid_json`, 413 `body_too_large`, 422 `validation_failed`, 500 `internal` |
| `GET /jobs/{id}` | 200 + job | 400 `invalid_id`, 404 `not_found` |
| `GET /jobs?status=&limit=&before=` | 200 `{"jobs": [...], "next_cursor": id \| null}` | 400 `invalid_status` / `invalid_limit` / `invalid_cursor` |

Errors are always `{"error": {"code": "...", "message": "..."}}`.

### Acceptance criteria
- [x] Migration runner: ordered, transactional, idempotent, safe under concurrency (advisory lock)
- [x] Concurrency test proven meaningful: fails with the lock removed
- [x] `jobs` table with status CHECK constraint and `(status, id)` index
- [x] Job IDs are UUIDv7 generated by the API; time-ordered (tested)
- [x] Validation: type format, payload must be a JSON object ≤ 64 KiB, unknown fields rejected, single JSON value
- [x] Job saved before the 202 response; checked with SQL
- [x] Keyset pagination with `next_cursor`; every job appears exactly once across pages (tested)
- [x] Database errors return a generic 500 (tested)
- [x] Index use confirmed with EXPLAIN ANALYZE at 200k rows (keyset 0.09 ms vs OFFSET 48 ms)
- [x] `go vet` and `go test -race` pass: 17 unit + 8 PostgreSQL integration tests

### Design decisions
| Decision | Choice | Why |
|---|---|---|
| Job ID | UUIDv7 via `google/uuid`, generated in Go | Created without the DB; time-ordered for index locality and keyset paging; PG17 has no `uuidv7()` |
| Status column | `text` + CHECK, not ENUM | Easy to extend in later phases |
| Submit response | 202 Accepted + Location | Job is stored, not executed |
| Validation errors | 422 (vs 400 for malformed JSON) | Separates "can't parse" from "parsed but invalid" |
| Pagination | keyset on `id`, fetch limit+1 | Constant cost per page, stable under inserts, no COUNT(*) |
| Migrations | small built-in runner + `go:embed`, explicit `cmd/migrate` | Few dependencies, teaches locking; schema changes are deliberate, not a side effect of API boot |
| Store interface | declared in `api` (consumer side) | API testable with an in-memory fake; no pgx import in HTTP layer |
| Deferred columns | priority, lease, attempts, idempotency key | Added by migrations in Phases 4–7 |

### Known limitations
- UUIDv7 is strictly increasing within one API process only; across several API replicas, jobs created in the same millisecond can order arbitrarily. That's acceptable for "newest first" and FIFO-ish scheduling; strict ordering would need a DB sequence.
- No job cancellation endpoint (it depends on execution semantics, Phase 3+).
- No authentication or rate limiting (out of scope for the current phases).
- `jobs.updated_at` is not changed automatically yet; Phase 3 updates it explicitly on each status change.
