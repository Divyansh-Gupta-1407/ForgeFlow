package storage

import (
	"context"
	"errors"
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

// RecoverExpiredLeases handles up to limit running jobs whose lease has
// expired: their worker crashed, hung, or lost contact with the database.
// A lost lease counts as a failed try, so a job that crashes every worker
// that runs it ("poison pill") ends up in the dead-letter queue instead of
// looping forever:
//
//   - budget left  -> 'retrying' with backoff, like any transient failure
//   - budget spent -> 'failed' (DLQ)
//
// Any number of sweepers (one per worker process) may run this at once.
// FOR UPDATE SKIP LOCKED makes concurrent sweeps split the work instead of
// blocking on each other, and the single-statement UPDATE means each job is
// recovered by exactly one of them.
//
// The job keeps its attempt count: the next claim issues attempt+1, which is
// what fences off the worker that lost it if that worker comes back.
func (s *JobStore) RecoverExpiredLeases(ctx context.Context, limit int, b jobs.Backoff) ([]jobs.RecoveredJob, error) {
	giveUp := "(j.failure_count + 1 >= j.max_attempts)"
	var recovered []jobs.RecoveredJob
	// One transaction: a job dead-lettered here must fail its workflow and
	// skip its downstream jobs atomically with it (see workflows.go).
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		rows, err := tx.Query(ctx, `
		WITH expired AS (
			SELECT id, worker_id, attempt, lease_expires_at FROM jobs
			WHERE status = 'running' AND lease_expires_at < now()
			ORDER BY lease_expires_at
			LIMIT $1
			FOR UPDATE SKIP LOCKED
		)
		UPDATE jobs j SET
			failure_count    = j.failure_count + 1,
			status           = CASE WHEN `+giveUp+` THEN 'failed' ELSE 'retrying' END,
			run_after        = CASE WHEN `+giveUp+` THEN NULL ELSE `+backoffSQL(2, 3)+` END,
			finished_at      = CASE WHEN `+giveUp+` THEN now() ELSE NULL END,
			worker_id        = CASE WHEN `+giveUp+` THEN j.worker_id ELSE NULL END,
			started_at       = CASE WHEN `+giveUp+` THEN j.started_at ELSE NULL END,
			lease_expires_at = NULL,
			updated_at       = now(),
			last_error       = format('attempt %s abandoned: lease expired at %s without renewal by worker %s',
			                          e.attempt, e.lease_expires_at, e.worker_id)
		FROM expired e
		WHERE j.id = e.id
		RETURNING j.id, j.type, e.worker_id, e.attempt, e.lease_expires_at, j.status, j.workflow_id`,
			limit, b.Base.Seconds(), b.Max.Seconds())
		if err != nil {
			return err
		}
		recovered, err = pgx.CollectRows(rows, pgx.RowToStructByPos[jobs.RecoveredJob])
		if err != nil {
			return err
		}
		var dead, workflows []uuid.UUID
		for _, r := range recovered {
			if r.Outcome == jobs.StatusFailed && r.WorkflowID != nil {
				dead = append(dead, r.ID)
				workflows = append(workflows, *r.WorkflowID)
			}
		}
		if len(dead) > 0 {
			_, err = propagateFailure(ctx, tx, dead, workflows)
		}
		return err
	})
	if err != nil {
		return nil, fmt.Errorf("recover expired leases: %w", err)
	}
	return recovered, nil
}

// PromoteDueRetries moves up to limit retrying jobs whose backoff has
// elapsed back to pending, where workers can claim them. Like recovery it
// is safe to run from every worker at once (SKIP LOCKED, single statement).
func (s *JobStore) PromoteDueRetries(ctx context.Context, limit int) (int, error) {
	tag, err := s.pool.Exec(ctx, `
		WITH due AS (
			SELECT id FROM jobs
			WHERE status = 'retrying' AND run_after <= now()
			ORDER BY run_after
			LIMIT $1
			FOR UPDATE SKIP LOCKED
		)
		UPDATE jobs j SET status = 'pending', run_after = NULL, updated_at = now()
		FROM due WHERE j.id = due.id`, limit)
	if err != nil {
		return 0, fmt.Errorf("promote due retries: %w", err)
	}
	return int(tag.RowsAffected()), nil
}

// RequeueFailed replays a job from the dead-letter queue: back to pending
// with a fresh retry budget. last_error is kept as history. attempt is
// untouched (fencing tokens only increase).
//
// For a job in a workflow, the same transaction un-skips its descendants
// (those with no other dead-lettered ancestor) and resumes the workflow.
func (s *JobStore) RequeueFailed(ctx context.Context, id uuid.UUID) (jobs.Job, error) {
	// workflow_id never changes, so reading it before the transaction is
	// safe; it is needed first to take the workflow lock before touching the
	// job (lock order, see workflows.go).
	var workflowID *uuid.UUID
	err := s.pool.QueryRow(ctx, "SELECT workflow_id FROM jobs WHERE id = $1", id).Scan(&workflowID)
	if errors.Is(err, pgx.ErrNoRows) {
		return jobs.Job{}, jobs.ErrNotFound
	}
	if err != nil {
		return jobs.Job{}, fmt.Errorf("requeue job %s: %w", id, err)
	}

	var j jobs.Job
	err = pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		if workflowID != nil {
			if err := lockWorkflow(ctx, tx, *workflowID); err != nil {
				return err
			}
		}
		var err error
		j, err = scanJob(tx.QueryRow(ctx,
			`UPDATE jobs SET `+requeueSet+` WHERE id = $1 AND status = 'failed' RETURNING `+jobColumns, id))
		if errors.Is(err, pgx.ErrNoRows) {
			return jobs.ErrNotRetryable // exists (checked above) but is not failed
		}
		if err != nil || workflowID == nil {
			return err
		}
		if _, err := unskip(ctx, tx, *workflowID); err != nil {
			return err
		}
		_, err = refreshWorkflowStatus(ctx, tx, *workflowID)
		return err
	})
	if errors.Is(err, jobs.ErrNotRetryable) {
		return jobs.Job{}, err
	}
	if err != nil {
		return jobs.Job{}, fmt.Errorf("requeue job %s: %w", id, err)
	}
	return j, nil
}
