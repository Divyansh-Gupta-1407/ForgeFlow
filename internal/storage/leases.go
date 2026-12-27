package storage

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"forgeflow/internal/jobs"
)

// RenewLeases extends the leases of every hold still valid for workerID, in
// one statement however many jobs the worker is running, and returns the
// holds it renewed. A hold missing from the result is LOST: the job was
// recovered (and maybe re-claimed) after its lease expired, so the caller
// must stop working on it.
//
// Concurrency with the recovery sweep is safe without extra locking. Both
// are single UPDATEs on the same row, so Postgres serialises them on the row
// lock, and whichever runs second re-checks its WHERE clause against the
// winner's result:
//   - renew first: the lease is in the future again; the sweep's
//     "lease_expires_at < now()" is now false, so it skips the job.
//   - sweep first: the job is 'pending' with no owner; the renewal's
//     "status = 'running' AND attempt = $n" is false, so it reports the
//     hold as lost.
func (s *JobStore) RenewLeases(ctx context.Context, workerID string, holds []jobs.LeaseHold, lease time.Duration) ([]jobs.LeaseHold, error) {
	if len(holds) == 0 {
		return nil, nil
	}
	ids := make([]uuid.UUID, len(holds))
	attempts := make([]int32, len(holds))
	for i, h := range holds {
		ids[i], attempts[i] = h.JobID, int32(h.Attempt)
	}
	// unnest turns the two parallel arrays into rows (id, attempt) that are
	// joined against jobs: a batched, fenced UPDATE in one round trip.
	rows, err := s.pool.Query(ctx, `
		UPDATE jobs j
		SET lease_expires_at = now() + make_interval(secs => $4)
		FROM unnest($2::uuid[], $3::int[]) AS h(id, attempt)
		WHERE j.id = h.id AND j.attempt = h.attempt
		  AND j.worker_id = $1 AND j.status = 'running'
		RETURNING j.id, j.attempt`,
		workerID, ids, attempts, lease.Seconds())
	if err != nil {
		return nil, fmt.Errorf("renew leases: %w", err)
	}
	renewed, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (jobs.LeaseHold, error) {
		var h jobs.LeaseHold
		err := r.Scan(&h.JobID, &h.Attempt)
		return h, err
	})
	if err != nil {
		return nil, fmt.Errorf("renew leases: %w", err)
	}
	return renewed, nil
}

// RecoverExpiredLeases requeues up to limit running jobs whose lease has
// expired: their worker crashed, hung, or lost contact with the database.
//
// Any number of sweepers (one per worker process) may run this at once.
// FOR UPDATE SKIP LOCKED makes concurrent sweeps split the work instead of
// blocking on each other, and the single-statement UPDATE means each job is
// recovered by exactly one of them.
//
// The job keeps its attempt count: the next claim issues attempt+1, which is
// what fences off the worker that lost it if that worker comes back.
func (s *JobStore) RecoverExpiredLeases(ctx context.Context, limit int) ([]jobs.RecoveredJob, error) {
	rows, err := s.pool.Query(ctx, `
		WITH expired AS (
			SELECT id, worker_id, attempt, lease_expires_at FROM jobs
			WHERE status = 'running' AND lease_expires_at < now()
			ORDER BY lease_expires_at
			LIMIT $1
			FOR UPDATE SKIP LOCKED
		)
		UPDATE jobs j
		SET status = 'pending', worker_id = NULL, started_at = NULL,
		    lease_expires_at = NULL, updated_at = now(),
		    last_error = format('attempt %s abandoned: lease expired at %s without renewal by worker %s',
		                        e.attempt, e.lease_expires_at, e.worker_id)
		FROM expired e
		WHERE j.id = e.id
		RETURNING j.id, j.type, e.worker_id, e.attempt, e.lease_expires_at`, limit)
	if err != nil {
		return nil, fmt.Errorf("recover expired leases: %w", err)
	}
	recovered, err := pgx.CollectRows(rows, pgx.RowToStructByPos[jobs.RecoveredJob])
	if err != nil {
		return nil, fmt.Errorf("recover expired leases: %w", err)
	}
	return recovered, nil
}
