package storage

import (
	"context"
	"errors"
	"fmt"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"

	"forgeflow/internal/jobs"
	"forgeflow/internal/scheduler"
)

// maxErrorBytes caps last_error. A handler might return a huge error (a whole
// HTTP response body, a stack trace); we keep enough to debug, not megabytes.
const maxErrorBytes = 4 << 10

// Claim atomically moves the best pending job (by policy) of one of the
// given types to running, owned by workerID. ok is false when no such job is
// available.
//
// How it stays correct with many workers claiming at once:
//
//   - The subquery locks the row it picks (FOR UPDATE). The lock lasts until
//     this statement's implicit transaction commits.
//   - SKIP LOCKED makes other workers pass over that row instead of waiting
//     for it, so they each lock a *different* pending row in parallel.
//   - If a row changed after this statement's snapshot was taken (another
//     worker claimed and committed it), Postgres re-checks the subquery's
//     WHERE against the newest row version before locking it; the row is no
//     longer 'pending', so it is skipped. That re-check is why the naive
//     version without FOR UPDATE double-claims and this one does not.
//
// The UPDATE and the lock happen in one statement, so the lock is held for
// microseconds, not for the duration of the job.
//
// Under contention, SKIP LOCKED means "the best job nobody else is claiming
// right now", so concurrent claims are only approximately in policy order.
// That is inherent to parallel dequeueing, not specific to ForgeFlow.
func (s *JobStore) Claim(ctx context.Context, req scheduler.ClaimRequest) (jobs.Job, bool, error) {
	if req.Lease <= 0 {
		return jobs.Job{}, false, fmt.Errorf("claim job: lease must be positive, got %s", req.Lease)
	}
	pick, policyArgs, err := pickQuery(req.Policy)
	if err != nil {
		return jobs.Job{}, false, err
	}
	args := append([]any{req.WorkerID, req.Types}, policyArgs...)
	args = append(args, req.Lease.Seconds())
	leaseParam := len(args)

	// attempt = attempt + 1 issues this claim's fencing token. The lease is
	// computed from the database clock, like every lease comparison.
	row := s.pool.QueryRow(ctx, fmt.Sprintf(`
		UPDATE jobs
		SET status = 'running', worker_id = $1, started_at = now(), updated_at = now(),
		    attempt = attempt + 1,
		    lease_expires_at = now() + make_interval(secs => $%d)
		WHERE id = (%s)
		RETURNING %s`, leaseParam, pick, jobColumns),
		args...)
	j, err := scanJob(row)
	if errors.Is(err, pgx.ErrNoRows) {
		return jobs.Job{}, false, nil
	}
	if err != nil {
		return jobs.Job{}, false, fmt.Errorf("claim job: %w", err)
	}
	return j, true, nil
}

// pickQuery returns the subquery that selects and locks the next job's id.
// $1 is the worker id and $2 the job types; extra parameters start at $3.
// The SQL text is fixed per policy (no user input is interpolated), so each
// variant becomes one cached prepared statement.
func pickQuery(p scheduler.Policy) (string, []any, error) {
	switch p.Kind {
	case scheduler.FIFO:
		// Walks jobs_status_id_idx (status, id) from the oldest id.
		return `SELECT id FROM jobs
			WHERE status = 'pending' AND type = ANY($2)
			ORDER BY id
			LIMIT 1 FOR UPDATE SKIP LOCKED`, nil, nil

	case scheduler.Priority:
		// Walks jobs_pending_priority_idx (priority DESC, created_at, id).
		return `SELECT id FROM jobs
			WHERE status = 'pending' AND type = ANY($2)
			ORDER BY priority DESC, created_at, id
			LIMIT 1 FOR UPDATE SKIP LOCKED`, nil, nil

	case scheduler.Aging:
		// effective = priority + a × wait changes every instant, so no index
		// can hold it. But within ONE priority level the oldest job always
		// has the highest effective priority (same base, longest wait). So
		// the winner is among the oldest job of each level: probe every
		// level once via jobs_pending_priority_idx (10 cheap index lookups,
		// whatever the queue depth), then compare those few candidates.
		//
		// FOR UPDATE SKIP LOCKED inside the LATERAL locks each level's
		// candidate; the losers are unlocked when this statement commits,
		// a few microseconds later.
		return fmt.Sprintf(`SELECT h.id
			FROM generate_series(%d, %d) AS lvl(p)
			CROSS JOIN LATERAL (
				SELECT id, created_at FROM jobs
				WHERE status = 'pending' AND priority = lvl.p AND type = ANY($2)
				ORDER BY created_at, id
				LIMIT 1 FOR UPDATE SKIP LOCKED
			) h
			ORDER BY lvl.p + $3::float8 * extract(epoch FROM now() - h.created_at)::float8 DESC,
			         h.created_at, h.id
			LIMIT 1`, jobs.MinPriority, jobs.MaxPriority), []any{p.AgingRate()}, nil
	}
	return "", nil, fmt.Errorf("claim job: unsupported scheduling policy %q", p.Kind)
}

// The transitions below are fenced: they apply only if the job is still
// running under this worker AND under the same attempt (fencing token) the
// worker was given when it claimed. See finish.

// Complete marks the held job as succeeded.
func (s *JobStore) Complete(ctx context.Context, h jobs.LeaseHold, workerID string) error {
	return s.finish(ctx, "complete", `
		UPDATE jobs SET status = 'succeeded', finished_at = now(), updated_at = now(),
		       lease_expires_at = NULL
		WHERE id = $1 AND attempt = $2 AND worker_id = $3 AND status = 'running'`,
		h.JobID, h.Attempt, workerID)
}

// Fail marks the held job as failed, recording why.
func (s *JobStore) Fail(ctx context.Context, h jobs.LeaseHold, workerID, reason string) error {
	return s.finish(ctx, "fail", `
		UPDATE jobs SET status = 'failed', finished_at = now(), updated_at = now(),
		       lease_expires_at = NULL, last_error = $4
		WHERE id = $1 AND attempt = $2 AND worker_id = $3 AND status = 'running'`,
		h.JobID, h.Attempt, workerID, truncate(reason, maxErrorBytes))
}

// Release hands the held job back to the queue untouched, e.g. when the
// worker is shutting down before the job could finish. attempt is NOT
// decremented: fencing tokens only ever increase.
func (s *JobStore) Release(ctx context.Context, h jobs.LeaseHold, workerID string) error {
	return s.finish(ctx, "release", `
		UPDATE jobs SET status = 'pending', worker_id = NULL, started_at = NULL,
		       lease_expires_at = NULL, updated_at = now()
		WHERE id = $1 AND attempt = $2 AND worker_id = $3 AND status = 'running'`,
		h.JobID, h.Attempt, workerID)
}

// finish runs one fenced transition. The WHERE clause is the guard: "only if
// the job is still running, still mine, and still the attempt I was given".
// If the lease expired and the job was recovered and re-claimed (by another
// worker, or by this same worker in another slot), the attempt no longer
// matches, zero rows are updated, and we report ErrNotOwner instead of
// overwriting the newer attempt's state.
//
// Note: an expired-but-not-yet-recovered lease still passes this guard. If
// nobody has taken the job over, the original holder's result is valid.
func (s *JobStore) finish(ctx context.Context, op, sql string, args ...any) error {
	tag, err := s.pool.Exec(ctx, sql, args...)
	if err != nil {
		return fmt.Errorf("%s job: %w", op, err)
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("%s job %v (attempt %v): %w", op, args[0], args[1], jobs.ErrNotOwner)
	}
	return nil
}

// truncate shortens s to at most n bytes without splitting a UTF-8 character
// (Postgres rejects invalid UTF-8 in text columns).
func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	s = s[:n]
	for len(s) > 0 && !utf8.ValidString(s) {
		s = s[:len(s)-1]
	}
	return s + "…[truncated]"
}
