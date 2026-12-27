package storage

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"forgeflow/internal/jobs"
)

// JobStore persists jobs in PostgreSQL.
type JobStore struct {
	pool *pgxpool.Pool
}

func NewJobStore(pool *pgxpool.Pool) *JobStore {
	return &JobStore{pool: pool}
}

const jobColumns = "id, type, payload, status, priority, created_at, updated_at, worker_id, started_at, finished_at, last_error, attempt, lease_expires_at, max_attempts, failure_count, run_after"

// Create inserts a new job and returns it as stored, including the
// database-assigned timestamps.
//
// A single-row INSERT is atomic on its own; no explicit transaction is needed.
// When this returns nil the row is committed and durable (Postgres has flushed
// it to the WAL), which is exactly the guarantee "202 Accepted" promises.
func (s *JobStore) Create(ctx context.Context, j jobs.Job) (jobs.Job, error) {
	row := s.pool.QueryRow(ctx, `
		INSERT INTO jobs (id, type, payload, status, priority, max_attempts)
		VALUES ($1, $2, $3, $4, $5, $6)
		RETURNING `+jobColumns,
		j.ID, j.Type, j.Payload, j.Status, j.Priority, j.MaxAttempts)
	created, err := scanJob(row)
	if err != nil {
		return jobs.Job{}, fmt.Errorf("insert job: %w", err)
	}
	return created, nil
}

// Get returns the job with the given id, or jobs.ErrNotFound.
func (s *JobStore) Get(ctx context.Context, id uuid.UUID) (jobs.Job, error) {
	row := s.pool.QueryRow(ctx, "SELECT "+jobColumns+" FROM jobs WHERE id = $1", id)
	j, err := scanJob(row)
	if errors.Is(err, pgx.ErrNoRows) {
		return jobs.Job{}, jobs.ErrNotFound
	}
	if err != nil {
		return jobs.Job{}, fmt.Errorf("get job %s: %w", id, err)
	}
	return j, nil
}

// List returns up to f.Limit jobs, newest first, using keyset pagination.
//
// The WHERE clause is assembled from only the filters actually present,
// rather than the tempting `($1 IS NULL OR status = $1)` trick: with prepared
// statements Postgres may settle on one generic plan for all parameter
// values, and the OR form can stop it from using jobs_status_id_idx.
func (s *JobStore) List(ctx context.Context, f jobs.ListFilter) ([]jobs.Job, error) {
	if f.Limit <= 0 {
		return nil, fmt.Errorf("list jobs: limit must be positive, got %d", f.Limit)
	}

	var (
		conds []string
		args  []any
	)
	if f.Status != "" {
		args = append(args, f.Status)
		conds = append(conds, fmt.Sprintf("status = $%d", len(args)))
	}
	if f.Before != uuid.Nil {
		args = append(args, f.Before)
		conds = append(conds, fmt.Sprintf("id < $%d", len(args)))
	}
	query := "SELECT " + jobColumns + " FROM jobs"
	if len(conds) > 0 {
		query += " WHERE " + strings.Join(conds, " AND ")
	}
	args = append(args, f.Limit)
	query += fmt.Sprintf(" ORDER BY id DESC LIMIT $%d", len(args))

	rows, err := s.pool.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list jobs: %w", err)
	}
	// CollectRows always closes rows, returning the connection to the pool
	// even on error. Leaking rows would leak pooled connections.
	list, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (jobs.Job, error) { return scanJob(r) })
	if err != nil {
		return nil, fmt.Errorf("list jobs: %w", err)
	}
	return list, nil
}

func scanJob(row pgx.Row) (jobs.Job, error) {
	var j jobs.Job
	err := row.Scan(&j.ID, &j.Type, &j.Payload, &j.Status, &j.Priority, &j.CreatedAt, &j.UpdatedAt,
		&j.WorkerID, &j.StartedAt, &j.FinishedAt, &j.LastError, &j.Attempt, &j.LeaseExpiresAt,
		&j.MaxAttempts, &j.FailureCount, &j.RunAfter)
	return j, err
}
