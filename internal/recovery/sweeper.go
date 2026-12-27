// Package recovery runs the background maintenance every worker process
// performs on the shared queue:
//
//   - lease recovery: jobs whose worker stopped renewing their lease
//     (crashed, hung, partitioned, paused) are retried or dead-lettered;
//   - retry promotion: 'retrying' jobs whose backoff has elapsed become
//     'pending' (claimable) again.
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
	RecoverExpiredLeases(ctx context.Context, limit int, b jobs.Backoff) ([]jobs.RecoveredJob, error)
	PromoteDueRetries(ctx context.Context, limit int) (int, error)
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

	// Backoff schedules the retry of a job whose lease expired.
	Backoff jobs.Backoff
	// PromoteInterval is how often due retries are made claimable. It is
	// the granularity of retry timing: a retry runs up to this much later
	// than its backoff says. Cheap (one indexed query), so it can be short.
	PromoteInterval time.Duration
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
	if cfg.PromoteInterval <= 0 {
		cfg.PromoteInterval = time.Second
	}
	return &Sweeper{store: store, cfg: cfg, log: log.With("component", "recovery")}
}

// Run sweeps and promotes immediately (so a restarted fleet picks up its
// predecessors' work at once), then each on its own interval, until ctx is
// cancelled.
func (s *Sweeper) Run(ctx context.Context) {
	sweep := time.NewTicker(s.cfg.Interval)
	defer sweep.Stop()
	promote := time.NewTicker(s.cfg.PromoteInterval)
	defer promote.Stop()
	s.SweepOnce(ctx)
	s.PromoteOnce(ctx)
	for {
		select {
		case <-ctx.Done():
			return
		case <-sweep.C:
			s.SweepOnce(ctx)
		case <-promote.C:
			s.PromoteOnce(ctx)
		}
	}
}

// PromoteOnce makes every due retry claimable, in batches, and returns how
// many it promoted.
func (s *Sweeper) PromoteOnce(ctx context.Context) int {
	total := 0
	for ctx.Err() == nil {
		n, err := s.store.PromoteDueRetries(ctx, s.cfg.BatchSize)
		if err != nil {
			if ctx.Err() == nil {
				s.log.Error("promoting due retries failed", "err", err)
			}
			break
		}
		total += n
		if n < s.cfg.BatchSize {
			break
		}
	}
	if total > 0 {
		s.log.Debug("promoted due retries", "count", total)
	}
	return total
}

// SweepOnce recovers every currently expired lease (in batches) and marks
// silent workers dead. It returns how many jobs were recovered. Errors are
// logged, not returned: the next sweep simply tries again.
func (s *Sweeper) SweepOnce(ctx context.Context) int {
	total := 0
	for ctx.Err() == nil {
		batch, err := s.store.RecoverExpiredLeases(ctx, s.cfg.BatchSize, s.cfg.Backoff)
		if err != nil {
			if ctx.Err() == nil {
				s.log.Error("recovery sweep failed", "err", err)
			}
			break
		}
		for _, j := range batch {
			attrs := []any{"job_id", j.ID, "type", j.Type, "lost_by", j.WorkerID, "attempt", j.Attempt,
				"lease_expired_at", j.LeaseExpiredAt, "expired_for", time.Since(j.LeaseExpiredAt).Round(time.Millisecond).String()}
			if j.Outcome == jobs.StatusFailed {
				s.log.Error("job lost its lease and has no retries left, moved to dead-letter queue", attrs...)
			} else {
				s.log.Warn("recovered job with expired lease, will retry", attrs...)
			}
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
