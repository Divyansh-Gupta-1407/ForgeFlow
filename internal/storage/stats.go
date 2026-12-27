package storage

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"

	"forgeflow/internal/jobs"
)

// JobCount is the number of jobs of one type in one state, and how long the
// oldest of them has been in that state (since its last state change).
type JobCount struct {
	Status jobs.Status
	Type   string
	Count  int
	Oldest time.Duration
}

// QueueStats is a snapshot of the queue's live state, for monitoring.
type QueueStats struct {
	Jobs      []JobCount                  // live states only, see QueueStats
	Workflows map[jobs.WorkflowStatus]int // running and failed workflows
}

// LiveStatuses are the job states QueueStats counts: the ones that describe
// work in progress or needing attention. 'succeeded' and 'skipped' are
// history: their totals grow forever and are measured as rates instead
// (counters in the worker), never by counting rows.
var LiveStatuses = []jobs.Status{jobs.StatusBlocked, jobs.StatusPending, jobs.StatusRunning,
	jobs.StatusRetrying, jobs.StatusFailed}

// QueueStats counts jobs per (state, type) for the live states, and running
// and failed workflows. Both queries walk the (status, id) indexes, so their
// cost follows the size of the live queue, not of the job history (measured:
// 1M succeeded + 100k pending jobs: 52 ms, versus 264 ms counting all rows).
//
// One REPEATABLE READ snapshot, so job and workflow numbers agree.
func (s *JobStore) QueueStats(ctx context.Context) (QueueStats, error) {
	st := QueueStats{Workflows: map[jobs.WorkflowStatus]int{}}
	err := pgx.BeginTxFunc(ctx, s.pool, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly},
		func(tx pgx.Tx) error {
			rows, err := tx.Query(ctx, `
				SELECT status, type, count(*), extract(epoch FROM max(now() - updated_at))::float8
				FROM jobs WHERE status = ANY($1)
				GROUP BY status, type
				ORDER BY status, type`, LiveStatuses)
			if err != nil {
				return err
			}
			st.Jobs, err = pgx.CollectRows(rows, func(r pgx.CollectableRow) (JobCount, error) {
				var c JobCount
				var oldest float64
				err := r.Scan(&c.Status, &c.Type, &c.Count, &oldest)
				c.Oldest = time.Duration(oldest * float64(time.Second))
				return c, err
			})
			if err != nil {
				return err
			}
			rows, err = tx.Query(ctx, `
				SELECT status, count(*) FROM workflows
				WHERE status IN ('running', 'failed') GROUP BY status`)
			if err != nil {
				return err
			}
			var ws jobs.WorkflowStatus
			var n int
			_, err = pgx.ForEachRow(rows, []any{&ws, &n}, func() error {
				st.Workflows[ws] = n
				return nil
			})
			return err
		})
	if err != nil {
		return QueueStats{}, fmt.Errorf("queue stats: %w", err)
	}
	return st, nil
}

// PoolStats describes this process's database connection pool.
type PoolStats struct {
	Max, Total, Acquired, Idle int32
	// Cumulative: acquisitions, those that had to wait for a connection
	// (pool exhausted), and total time spent acquiring.
	Acquires, EmptyAcquires int64
	AcquireTime             time.Duration
}

// PoolStats reports the connection pool's state. A rising EmptyAcquires
// means callers are queueing for connections: the pool is too small for
// the process's concurrency, or queries are slow.
func (s *JobStore) PoolStats() PoolStats {
	st := s.pool.Stat()
	return PoolStats{
		Max: st.MaxConns(), Total: st.TotalConns(), Acquired: st.AcquiredConns(), Idle: st.IdleConns(),
		Acquires: st.AcquireCount(), EmptyAcquires: st.EmptyAcquireCount(), AcquireTime: st.AcquireDuration(),
	}
}
