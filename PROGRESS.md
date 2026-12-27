# ForgeFlow Progress Log

## Current status

| Phase | Status |
|---|---|
| 1. Development Environment & Project Setup | ✅ Complete (2026-12-18) |
| 2. Job Management API | ✅ Complete (2026-12-18) |
| 3. Job Execution Engine | ✅ Complete (2026-12-26) |
| 4. Job Scheduling Engine | Not started; waiting for explicit go-ahead |

## How to run the tests

```bash
docker compose -f docker/docker-compose.yml up -d
go run ./cmd/migrate
FORGEFLOW_TEST_DATABASE_URL='postgres://forgeflow:forgeflow@localhost:5432/forgeflow?sslmode=disable' \
  go test -race ./...
```
Without `FORGEFLOW_TEST_DATABASE_URL`, the PostgreSQL integration tests are skipped.
Test count at end of Phase 3: 28 unit + 16 PostgreSQL integration (44 total).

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
| Wake-up mechanism | polling with exponential backoff | Simple and robust; LISTEN/NOTIFY or Redis can come in Phase 8 |
| Panics | recovered per job, stack logged, `panic: …` stored | One bad handler mustn't crash the process and its other jobs |

### Known limitations (handled by later phases)
- **A crashed worker's job stays `running` forever** (seen in scenario C). Phase 5 adds leases, heartbeats and a recovery sweep. One such row (`type=sleep`, `worker_id=doomed`) was left in the dev database for Phase 5 to recover.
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
| Compose services | Postgres only | Redis/Prometheus/Grafana arrive in Phases 8/10 |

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
