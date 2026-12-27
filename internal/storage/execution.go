package storage

import (
	"context"
	"errors"
	"fmt"
	"unicode/utf8"

	"github.com/google/uuid"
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
func (s *JobStore) Claim(ctx context.Context, workerID string, types []string, policy scheduler.Policy) (jobs.Job, bool, error) {
	pick, args, err := pickQuery(policy)
	if err != nil {
		return jobs.Job{}, false, err
	}
	row := s.pool.QueryRow(ctx, `
		UPDATE jobs
		SET status = 'running', worker_id = $1, started_at = now(), updated_at = now()
		WHERE id = (`+pick+`)
		RETURNING `+jobColumns,
		append([]any{workerID, types}, args...)...)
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
