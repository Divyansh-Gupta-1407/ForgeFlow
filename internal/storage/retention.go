package storage

import (
	"context"
	"fmt"
	"time"
)

// DeleteFinished deletes up to limit succeeded standalone jobs, and up to
// limit/10 succeeded workflows (each with all of its jobs), that finished
// more than olderThan ago. It returns how many jobs it deleted in total.
// Call it repeatedly until it deletes nothing: short statements keep
// locks and WAL bursts small while a large backlog of history is removed.
//
// Only succeeded work is deleted. Dead-lettered jobs and failed workflows
// stay until someone replays or inspects them: they are the queue's to-do
// list, not its history. Deleting a job also frees its idempotency key: a
// request repeated after the retention period creates a new job.
//
// Safe to run concurrently (SKIP LOCKED) and alongside normal traffic:
// nothing else writes a succeeded job, and a succeeded workflow never
// changes again (only failed workflows are replayed).
func (s *JobStore) DeleteFinished(ctx context.Context, olderThan time.Duration, limit int) (int, error) {
	tag, err := s.pool.Exec(ctx, `
		DELETE FROM jobs j USING (
			SELECT id FROM jobs
			 WHERE status = 'succeeded' AND workflow_id IS NULL
			   AND finished_at < now() - make_interval(secs => $1)
			 ORDER BY finished_at
			 LIMIT $2
			   FOR UPDATE SKIP LOCKED) old
		WHERE j.id = old.id`, olderThan.Seconds(), limit)
	if err != nil {
		return 0, fmt.Errorf("delete finished jobs: %w", err)
	}
	deleted := int(tag.RowsAffected())

	var inWorkflows int
	err = s.pool.QueryRow(ctx, `
		WITH gone AS (
			DELETE FROM workflows w USING (
				SELECT id FROM workflows
				 WHERE status = 'succeeded'
				   AND finished_at < now() - make_interval(secs => $1)
				 ORDER BY finished_at
				 LIMIT $2
				   FOR UPDATE SKIP LOCKED) old
			WHERE w.id = old.id
			RETURNING w.total_jobs)
		SELECT coalesce(sum(total_jobs), 0) FROM gone`,
		olderThan.Seconds(), max(1, limit/10)).Scan(&inWorkflows)
	if err != nil {
		return deleted, fmt.Errorf("delete finished workflows: %w", err)
	}
	return deleted + inWorkflows, nil
}
