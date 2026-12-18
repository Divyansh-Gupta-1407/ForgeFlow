# ForgeFlow

Distributed workflow & job execution engine.

## Tech Stack

- Programming Language: Go
- Database: PostgreSQL (source of truth)
- Coordination: Redis
- Containerization: Docker
- Metrics: Prometheus
- Dashboard: Grafana

## Layout

```
cmd/api/          HTTP API server binary
cmd/worker/       Worker process binary
cmd/migrate/      Applies database migrations
internal/jobs/    Job domain model and validation
internal/config/  Environment-based configuration
internal/storage/ PostgreSQL access (the only package that imports pgx)
internal/api/     HTTP handlers
internal/...      jobs, scheduler, worker, recovery (later phases)
migrations/       SQL schema migrations (from Phase 2)
docker/           docker-compose for local infrastructure
config/           Example configuration files
```

## Prerequisites

- Go 1.27+
- Docker with the Compose plugin

## Running locally

```bash
# 1. Start PostgreSQL
docker compose -f docker/docker-compose.yml up -d

# 2. Apply database migrations
go run ./cmd/migrate

# 3. Run the API (defaults match the compose file)
go run ./cmd/api

# 4. In another terminal, run a worker
go run ./cmd/worker

# 5. Health checks
curl -s localhost:8080/livez    # {"status":"ok"}
curl -s localhost:8080/readyz   # {"postgres":"ok","status":"ok"}
```

## Job API

```bash
# Submit a job -> 202 Accepted, Location: /jobs/{id}
curl -si -X POST localhost:8080/jobs -d '{"type":"email.send","payload":{"to":"a@b.c"}}'

# Fetch one job
curl -s localhost:8080/jobs/<id>

# List jobs, newest first; pass next_cursor back as ?before= for the next page
curl -s 'localhost:8080/jobs?status=pending&limit=20'
```

Configuration is read from `FORGEFLOW_*` environment variables; see
[config/forgeflow.env.example](config/forgeflow.env.example).

## Tests

```bash
go vet ./...
go test ./...      # unit tests only

# include PostgreSQL integration tests (each test uses a throwaway database)
FORGEFLOW_TEST_DATABASE_URL='postgres://forgeflow:forgeflow@localhost:5432/forgeflow?sslmode=disable' \
  go test -race ./...
```
