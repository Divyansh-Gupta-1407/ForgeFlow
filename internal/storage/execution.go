package storage

import (
	"context"
	"errors"
	"fmt"
	"unicode/utf8"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"forgeflow/internal/jobs"
)

// maxErrorBytes caps last_error. A handler might return a huge error (a whole
// HTTP response body, a stack trace); we keep enough to debug, not megabytes.
const maxErrorBytes = 4 << 10

// Claim atomically moves the oldest pending job of one of the given types to
// running, owned by workerID. ok is false when no such job is available.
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
func (s *JobStore) Claim(ctx context.Context, workerID string, types []string) (jobs.Job, bool, error) {
	row := s.pool.QueryRow(ctx, `
		UPDATE jobs
		SET status = 'running', worker_id = $1, started_at = now(), updated_at = now()
		WHERE id = (
			SELECT id FROM jobs
			WHERE status = 'pending' AND type = ANY($2)
			ORDER BY id
			LIMIT 1
			FOR UPDATE SKIP LOCKED
		)
		RETURNING `+jobColumns,
		workerID, types)
	j, err := scanJob(row)
	if errors.Is(err, pgx.ErrNoRows) {
		return jobs.Job{}, false, nil
	}
	if err != nil {
		return jobs.Job{}, false, fmt.Errorf("claim job: %w", err)
	}
	return j, true, nil
}

// Complete marks a running job owned by workerID as succeeded.
func (s *JobStore) Complete(ctx context.Context, id uuid.UUID, workerID string) error {
	return s.finish(ctx, "complete", `
		UPDATE jobs SET status = 'succeeded', finished_at = now(), updated_at = now()
		WHERE id = $1 AND status = 'running' AND worker_id = $2`, id, workerID)
}

// Fail marks a running job owned by workerID as failed, recording why.
func (s *JobStore) Fail(ctx context.Context, id uuid.UUID, workerID, reason string) error {
	return s.finish(ctx, "fail", `
		UPDATE jobs SET status = 'failed', finished_at = now(), updated_at = now(), last_error = $3
		WHERE id = $1 AND status = 'running' AND worker_id = $2`, id, workerID, truncate(reason, maxErrorBytes))
}

// Release hands a running job owned by workerID back to the queue untouched,
// e.g. when the worker is shutting down before the job could finish.
func (s *JobStore) Release(ctx context.Context, id uuid.UUID, workerID string) error {
	return s.finish(ctx, "release", `
		UPDATE jobs SET status = 'pending', worker_id = NULL, started_at = NULL, updated_at = now()
		WHERE id = $1 AND status = 'running' AND worker_id = $2`, id, workerID)
}

// finish runs one ownership-guarded transition. The WHERE clause is the
// guard: "only if the job is still running and still mine". If anything else
// has happened to the row (finished, released, or, from Phase 5, reclaimed by
// another worker after our lease expired), zero rows match and we report
// ErrNotOwner instead of silently overwriting someone else's state.
func (s *JobStore) finish(ctx context.Context, op, sql string, args ...any) error {
	tag, err := s.pool.Exec(ctx, sql, args...)
	if err != nil {
		return fmt.Errorf("%s job: %w", op, err)
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("%s job %v: %w", op, args[0], jobs.ErrNotOwner)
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
