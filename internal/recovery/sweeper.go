// Package recovery finds jobs whose worker stopped renewing their lease
// (crashed, hung, partitioned, paused) and puts them back in the queue.
//
// Every worker process runs a Sweeper. No leader election is needed: each
// recovery is one atomic, SKIP LOCKED update in PostgreSQL, so overlapping
// sweeps split the work and never recover a job twice. Running one per
// worker also means recovery keeps working for as long as any worker is up.
package recovery

import (
	"context"
	"log/slog"
	"time"

	"forgeflow/internal/jobs"
)

// Store is what the sweeper needs. *storage.JobStore implements it.
type Store interface {
	RecoverExpiredLeases(ctx context.Context, limit int) ([]jobs.RecoveredJob, error)
	MarkDeadWorkers(ctx context.Context, staleAfter time.Duration) ([]string, error)
}

type Config struct {
	// Interval between sweeps. Worst-case time to notice a dead worker is
	// about LeaseDuration + Interval.
	Interval time.Duration
	// WorkerStaleAfter marks a worker dead in the registry once its last
	// heartbeat is this old. Use the lease duration.
	WorkerStaleAfter time.Duration
	// BatchSize bounds how many jobs one statement recovers, so a mass
	// failure (a whole fleet dying) is recovered in short transactions
	// instead of one huge one.
	BatchSize int
}

type Sweeper struct {
	store Store
	cfg   Config
	log   *slog.Logger
}

func New(store Store, cfg Config, log *slog.Logger) *Sweeper {
	if cfg.BatchSize <= 0 {
		cfg.BatchSize = 100
	}
	return &Sweeper{store: store, cfg: cfg, log: log.With("component", "recovery")}
}

// Run sweeps immediately (so a restarted fleet recovers its predecessors'
// jobs at once), then every Interval, until ctx is cancelled.
func (s *Sweeper) Run(ctx context.Context) {
	t := time.NewTicker(s.cfg.Interval)
	defer t.Stop()
	for {
		s.SweepOnce(ctx)
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

// SweepOnce recovers every currently expired lease (in batches) and marks
// silent workers dead. It returns how many jobs were recovered. Errors are
// logged, not returned: the next sweep simply tries again.
func (s *Sweeper) SweepOnce(ctx context.Context) int {
	total := 0
	for ctx.Err() == nil {
		batch, err := s.store.RecoverExpiredLeases(ctx, s.cfg.BatchSize)
		if err != nil {
			if ctx.Err() == nil {
				s.log.Error("recovery sweep failed", "err", err)
			}
			break
		}
		for _, j := range batch {
			s.log.Warn("recovered job with expired lease",
				"job_id", j.ID, "type", j.Type, "lost_by", j.WorkerID, "attempt", j.Attempt,
				"lease_expired_at", j.LeaseExpiredAt, "expired_for", time.Since(j.LeaseExpiredAt).Round(time.Millisecond).String())
		}
		total += len(batch)
		if len(batch) < s.cfg.BatchSize {
			break
		}
	}

	if ctx.Err() == nil {
		dead, err := s.store.MarkDeadWorkers(ctx, s.cfg.WorkerStaleAfter)
		if err != nil {
			s.log.Error("marking dead workers failed", "err", err)
		}
		for _, id := range dead {
			s.log.Warn("worker stopped heartbeating, marked dead", "dead_worker", id)
		}
	}
	return total
}
