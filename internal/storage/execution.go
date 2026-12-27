package storage

import (
	"context"
	"errors"
	"fmt"
	"time"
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
// The claimed job's QueueWait is now() - updated_at as of the pick: every
// transition into 'pending' (create, retry promotion, DLQ replay, workflow
// release, graceful release) sets updated_at, and nothing else touches a
// pending row, so updated_at is the moment it became claimable.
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
		WITH picked AS (%s)
		UPDATE jobs j
		SET status = 'running', worker_id = $1, started_at = now(), updated_at = now(),
		    attempt = j.attempt + 1,
		    lease_expires_at = now() + make_interval(secs => $%d)
		FROM picked p
		WHERE j.id = p.id
		RETURNING %s, extract(epoch FROM now() - p.updated_at)::float8`, pick, leaseParam, prefixed("j.", jobColumns)),
		args...)
	var waited float64
	j, err := scanJob(row, &waited)
	j.QueueWait = time.Duration(waited * float64(time.Second))
	if errors.Is(err, pgx.ErrNoRows) {
		return jobs.Job{}, false, nil
	}
	if err != nil {
		return jobs.Job{}, false, fmt.Errorf("claim job: %w", err)
	}
	return j, true, nil
}

// pickQuery returns the subquery that selects and locks the next job, as
// (id, updated_at).
// $1 is the worker id and $2 the job types; extra parameters start at $3.
// The SQL text is fixed per policy (no user input is interpolated), so each
// variant becomes one cached prepared statement.
func pickQuery(p scheduler.Policy) (string, []any, error) {
	switch p.Kind {
	case scheduler.FIFO:
		// Walks jobs_pending_fifo_idx (pending jobs only, by id) from the
		// oldest. Not jobs_status_id_idx or the primary key: see migration
		// 0008 for how the planner's choice of those collapsed throughput.
		return `SELECT id, updated_at FROM jobs
			WHERE status = 'pending' AND type = ANY($2)
			ORDER BY id
			LIMIT 1 FOR UPDATE SKIP LOCKED`, nil, nil

	case scheduler.Priority:
		// Walks jobs_pending_priority_idx (priority DESC, created_at, id).
		return `SELECT id, updated_at FROM jobs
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
		return fmt.Sprintf(`SELECT h.id, h.updated_at
			FROM generate_series(%d, %d) AS lvl(p)
			CROSS JOIN LATERAL (
				SELECT id, created_at, updated_at FROM jobs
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

// Complete marks the held job as succeeded. If the job belongs to a
// workflow, the same transaction counts the success on the workflow and
// releases the dependent jobs this success unblocked; Complete returns their
// types, so the caller can wake workers for them.
//
// Complete, Fail and Release are idempotent: repeating a call that already
// took effect returns success (and, for Fail, the same outcome) instead of
// ErrNotOwner. This matters when the database commits the UPDATE but the
// reply is lost (connection reset, timeout): the worker cannot tell that
// apart from a failed write, so it retries, and the retry must not report
// "someone else owns this job" about a job it just finished. A repeated
// Complete does not release children again: the fenced UPDATE matches no
// row the second time, so the workflow part does not run.
func (s *JobStore) Complete(ctx context.Context, h jobs.LeaseHold, workerID string) ([]string, error) {
	// Fast path: a job outside any workflow needs only the fenced UPDATE,
	// which is atomic on its own. One round trip instead of three (BEGIN,
	// UPDATE, COMMIT). Measured (Phase 11, alternating runs, noop jobs): one
	// slot 404 -> 744 jobs/s, 16 slots 1,246 -> 1,389 jobs/s.
	//
	// It matches no row for a workflow job (workflow_id never changes after
	// insert), and none for a job this attempt no longer owns; both go to
	// the transaction below, which handles them exactly as before. A
	// workflow job pays one extra primary-key lookup for this.
	tag, err := s.pool.Exec(ctx, `
		UPDATE jobs SET status = 'succeeded', finished_at = now(), updated_at = now(),
		       lease_expires_at = NULL
		WHERE id = $1 AND attempt = $2 AND worker_id = $3 AND status = 'running'
		  AND workflow_id IS NULL`,
		h.JobID, h.Attempt, workerID)
	if err != nil {
		return nil, fmt.Errorf("complete job: %w", err)
	}
	if tag.RowsAffected() == 1 {
		return nil, nil
	}

	var released []string
	done := false
	err = pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		var workflowID *uuid.UUID
		err := tx.QueryRow(ctx, `
			UPDATE jobs SET status = 'succeeded', finished_at = now(), updated_at = now(),
			       lease_expires_at = NULL
			WHERE id = $1 AND attempt = $2 AND worker_id = $3 AND status = 'running'
			RETURNING workflow_id`,
			h.JobID, h.Attempt, workerID).Scan(&workflowID)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		done = true
		if workflowID != nil {
			released, err = completeInWorkflow(ctx, tx, h.JobID, *workflowID)
		}
		return err
	})
	if err != nil {
		return nil, fmt.Errorf("complete job: %w", err)
	}
	if done {
		return released, nil
	}
	return nil, s.checkEarlierWrite(ctx, "complete", h, []jobs.Status{jobs.StatusSucceeded})
}

// Fail records a failed attempt of the held job and decides what happens
// next, atomically, in one fenced UPDATE:
//
//   - permanent failure, or this was the last allowed try -> 'failed' (DLQ)
//   - otherwise -> 'retrying', claimable again at run_after = now() + backoff
//
// Deciding in SQL (rather than reading the row, deciding in Go, then
// writing) means there is no window in which another process could change
// failure_count between the read and the write.
//
// If the job is dead-lettered and belongs to a workflow, the same
// transaction fails the workflow and skips everything downstream of the job.
func (s *JobStore) Fail(ctx context.Context, h jobs.LeaseHold, workerID string, f jobs.Failure, b jobs.Backoff) (jobs.FailOutcome, error) {
	giveUp := "($5::bool OR failure_count + 1 >= max_attempts)"
	var out jobs.FailOutcome
	found := false
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		var workflowID *uuid.UUID
		err := tx.QueryRow(ctx, `
		UPDATE jobs SET
			failure_count    = failure_count + 1,
			last_error       = $4,
			status           = CASE WHEN `+giveUp+` THEN 'failed' ELSE 'retrying' END,
			run_after        = CASE WHEN `+giveUp+` THEN NULL ELSE `+backoffSQL(6, 7)+` END,
			finished_at      = CASE WHEN `+giveUp+` THEN now() ELSE NULL END,
			-- a retrying job is unowned; a dead one remembers who ran it last
			worker_id        = CASE WHEN `+giveUp+` THEN worker_id ELSE NULL END,
			started_at       = CASE WHEN `+giveUp+` THEN started_at ELSE NULL END,
			lease_expires_at = NULL,
			updated_at       = now()
		WHERE id = $1 AND attempt = $2 AND worker_id = $3 AND status = 'running'
		RETURNING status, failure_count, max_attempts, run_after, workflow_id`,
			h.JobID, h.Attempt, workerID, truncate(f.Reason, maxErrorBytes), f.Permanent,
			b.Base.Seconds(), b.Max.Seconds()).
			Scan(&out.Status, &out.FailureCount, &out.MaxAttempts, &out.RunAfter, &workflowID)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		found = true
		if out.Status == jobs.StatusFailed && workflowID != nil {
			_, err = propagateFailure(ctx, tx, []uuid.UUID{h.JobID}, []uuid.UUID{*workflowID})
		}
		return err
	})
	if err == nil && !found {
		// Retry of a Fail that already landed? Then the job is still at our
		// attempt (nobody has claimed it since) in one of Fail's outcomes.
		// Recovery can produce the same state for the same attempt (our
		// lease expired first); either way the failure is counted once.
		err = s.pool.QueryRow(ctx, `
			SELECT status, failure_count, max_attempts, run_after FROM jobs
			WHERE id = $1 AND attempt = $2 AND status IN ('retrying', 'failed')`,
			h.JobID, h.Attempt).Scan(&out.Status, &out.FailureCount, &out.MaxAttempts, &out.RunAfter)
	}
	if errors.Is(err, pgx.ErrNoRows) {
		return out, fmt.Errorf("fail job %s (attempt %d): %w", h.JobID, h.Attempt, jobs.ErrNotOwner)
	}
	if err != nil {
		return out, fmt.Errorf("fail job: %w", err)
	}
	return out, nil
}

// backoffSQL is the one implementation of the retry delay (see jobs.Backoff
// for the definition). It reads failure_count BEFORE the increment, i.e.
// n-1 for the n-th failure, so the n-th failure waits Base × 2^(n-1).
// random() is evaluated per row, so jobs failing in the same statement get
// independent jitter. $base and $max are seconds.
func backoffSQL(baseParam, maxParam int) string {
	return fmt.Sprintf(
		"now() + make_interval(secs => least($%d::float8, $%d::float8 * power(2, failure_count)) * (0.5 + random() * 0.5))",
		maxParam, baseParam)
}

// Release hands the held job back to the queue untouched, e.g. when the
// worker is shutting down before the job could finish. attempt is NOT
// decremented: fencing tokens only ever increase.
func (s *JobStore) Release(ctx context.Context, h jobs.LeaseHold, workerID string) error {
	return s.finish(ctx, "release", h, []jobs.Status{jobs.StatusPending}, `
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
// Zero rows can also mean this exact transition already happened (a retry
// after a lost reply). The job then still carries our attempt (a newer
// claim would have incremented it) and is in the transition's target
// state; that is reported as success.
//
// Note: an expired-but-not-yet-recovered lease still passes the guard. If
// nobody has taken the job over, the original holder's result is valid.
func (s *JobStore) finish(ctx context.Context, op string, h jobs.LeaseHold, target []jobs.Status, sql string, args ...any) error {
	tag, err := s.pool.Exec(ctx, sql, args...)
	if err != nil {
		return fmt.Errorf("%s job: %w", op, err)
	}
	if tag.RowsAffected() > 0 {
		return nil
	}
	return s.checkEarlierWrite(ctx, op, h, target)
}

// checkEarlierWrite is called when a fenced transition matched no row. It
// reports success if the job is still at the hold's attempt and already in
// the transition's target state (an earlier try of this same write landed),
// and ErrNotOwner otherwise.
func (s *JobStore) checkEarlierWrite(ctx context.Context, op string, h jobs.LeaseHold, target []jobs.Status) error {
	var done bool
	err := s.pool.QueryRow(ctx,
		"SELECT EXISTS (SELECT 1 FROM jobs WHERE id = $1 AND attempt = $2 AND status = ANY($3))",
		h.JobID, h.Attempt, target).Scan(&done)
	if err != nil {
		return fmt.Errorf("%s job: check for earlier write: %w", op, err)
	}
	if done {
		return nil
	}
	return fmt.Errorf("%s job %s (attempt %d): %w", op, h.JobID, h.Attempt, jobs.ErrNotOwner)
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
