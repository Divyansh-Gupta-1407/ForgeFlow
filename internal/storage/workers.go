package storage

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"

	"forgeflow/internal/jobs"
)

// RegisterWorker records a starting worker process. Upsert, because a
// worker restarted under the same configured id (e.g. a Kubernetes pod name)
// should take over its registry row. That is safe for job ownership: the
// new process holds none of the old process's attempts, so it can neither
// renew nor complete them.
func (s *JobStore) RegisterWorker(ctx context.Context, w jobs.Worker) error {
	_, err := s.pool.Exec(ctx, `
		INSERT INTO workers (id, hostname, pid, concurrency, job_types, scheduler_policy)
		VALUES ($1, $2, $3, $4, $5, $6)
		ON CONFLICT (id) DO UPDATE SET
			hostname = EXCLUDED.hostname, pid = EXCLUDED.pid,
			concurrency = EXCLUDED.concurrency, job_types = EXCLUDED.job_types,
			scheduler_policy = EXCLUDED.scheduler_policy,
			status = 'active', started_at = now(), last_heartbeat_at = now(), stopped_at = NULL`,
		w.ID, w.Hostname, w.PID, w.Concurrency, w.JobTypes, w.SchedulerPolicy)
	if err != nil {
		return fmt.Errorf("register worker: %w", err)
	}
	return nil
}

// TouchWorker records a worker heartbeat in the registry. It also revives a
// worker that was marked dead (it was only paused or partitioned); its lost
// jobs stay lost, which RenewLeases reports separately.
func (s *JobStore) TouchWorker(ctx context.Context, workerID string) error {
	_, err := s.pool.Exec(ctx,
		"UPDATE workers SET last_heartbeat_at = now(), status = 'active' WHERE id = $1", workerID)
	if err != nil {
		return fmt.Errorf("worker heartbeat: %w", err)
	}
	return nil
}

// DeregisterWorker marks a worker as gracefully stopped.
func (s *JobStore) DeregisterWorker(ctx context.Context, workerID string) error {
	_, err := s.pool.Exec(ctx,
		"UPDATE workers SET status = 'stopped', stopped_at = now() WHERE id = $1", workerID)
	if err != nil {
		return fmt.Errorf("deregister worker: %w", err)
	}
	return nil
}

// MarkDeadWorkers flags active workers whose last heartbeat is older than
// staleAfter and returns their ids. Bookkeeping only: their jobs are
// recovered by lease expiry, not by this.
func (s *JobStore) MarkDeadWorkers(ctx context.Context, staleAfter time.Duration) ([]string, error) {
	rows, err := s.pool.Query(ctx, `
		UPDATE workers SET status = 'dead'
		WHERE status = 'active' AND last_heartbeat_at < now() - make_interval(secs => $1)
		RETURNING id`, staleAfter.Seconds())
	if err != nil {
		return nil, fmt.Errorf("mark dead workers: %w", err)
	}
	ids, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return nil, fmt.Errorf("mark dead workers: %w", err)
	}
	return ids, nil
}

// ListWorkers returns active workers first, then the most recently seen
// stopped/dead ones, each with its number of running jobs. "Busy" or "free"
// is Concurrency compared with RunningJobs.
func (s *JobStore) ListWorkers(ctx context.Context, limit int) ([]jobs.Worker, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT w.id, w.hostname, w.pid, w.concurrency, w.job_types, w.scheduler_policy, w.status,
		       w.started_at, w.last_heartbeat_at, w.stopped_at,
		       (SELECT count(*) FROM jobs j WHERE j.worker_id = w.id AND j.status = 'running')
		FROM workers w
		ORDER BY (w.status = 'active') DESC, w.last_heartbeat_at DESC
		LIMIT $1`, limit)
	if err != nil {
		return nil, fmt.Errorf("list workers: %w", err)
	}
	list, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (jobs.Worker, error) {
		var w jobs.Worker
		err := r.Scan(&w.ID, &w.Hostname, &w.PID, &w.Concurrency, &w.JobTypes, &w.SchedulerPolicy, &w.Status,
			&w.StartedAt, &w.LastHeartbeatAt, &w.StoppedAt, &w.RunningJobs)
		return w, err
	})
	if err != nil {
		return nil, fmt.Errorf("list workers: %w", err)
	}
	return list, nil
}
