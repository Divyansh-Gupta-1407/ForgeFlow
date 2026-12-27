// Package recovery runs the background maintenance every worker process
// performs on the shared queue:
//
//   - lease recovery: jobs whose worker stopped renewing their lease
//     (crashed, hung, partitioned, paused) are retried or dead-lettered;
//   - retry promotion: 'retrying' jobs whose backoff has elapsed become
//     'pending' (claimable) again;
//   - retention (optional, Phase 12): succeeded jobs and workflows older
//     than the retention period are deleted.
//
// Every worker process runs a Sweeper. Correctness never needed a leader:
// each recovery is one atomic, SKIP LOCKED update in PostgreSQL, so
// overlapping sweeps split the work and never recover a job twice.
//
// It costs, though: N workers make N copies of every maintenance query
// (about 1.2 per second each with default intervals). With a Leader
// (Phase 8, Redis), only the elected worker runs them; the others skip their
// ticks. If the leader dies its lease lapses and another worker takes over;
// if Redis is unreachable, Leader reports true everywhere and every worker
// sweeps again, as before.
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

// Pruner deletes finished work past its retention period.
// *storage.JobStore implements it.
type Pruner interface {
	DeleteFinished(ctx context.Context, olderThan time.Duration, limit int) (int, error)
}

// Leader reports whether this process should run maintenance now.
// *coord.Elector implements it.
type Leader interface{ IsLeader() bool }

// Notifier announces that jobs became claimable. *coord.Notifier
// implements it.
type Notifier interface {
	Notify(ctx context.Context, jobType string)
}

// Recorder counts maintenance work, for metrics (Phase 10).
// *metrics.Worker implements it.
type Recorder interface {
	// LeasesRecovered: n expired leases were recovered into outcome
	// (StatusRetrying, or StatusFailed when the budget was spent).
	LeasesRecovered(outcome jobs.Status, n int)
	RetriesPromoted(n int)
	WorkersMarkedDead(n int)
	// JobsDeleted: n finished jobs were deleted by retention.
	JobsDeleted(n int)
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

	// Leader, if set, gates every tick: only the leader sweeps and promotes.
	Leader Leader
	// Notifier, if set, wakes idle workers after retries are promoted.
	Notifier Notifier
	// Metrics, if set, counts recoveries, promotions and dead workers.
	Metrics Recorder

	// Retention > 0 with a Pruner deletes succeeded jobs and workflows
	// that finished longer ago, every PruneInterval (default 1m).
	Retention     time.Duration
	Pruner        Pruner
	PruneInterval time.Duration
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
	if cfg.PruneInterval <= 0 {
		cfg.PruneInterval = time.Minute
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
	var prune <-chan time.Time // nil (never fires) without retention
	if s.pruning() {
		t := time.NewTicker(s.cfg.PruneInterval)
		defer t.Stop()
		prune = t.C
	}
	if s.leading() {
		s.SweepOnce(ctx)
		s.PromoteOnce(ctx)
	}
	for {
		select {
		case <-ctx.Done():
			return
		case <-sweep.C:
			if s.leading() {
				s.SweepOnce(ctx)
			}
		case <-promote.C:
			if s.leading() {
				s.PromoteOnce(ctx)
			}
		case <-prune:
			if s.leading() {
				s.PruneOnce(ctx)
			}
		}
	}
}

func (s *Sweeper) pruning() bool { return s.cfg.Retention > 0 && s.cfg.Pruner != nil }

// pruneBatch bounds one delete statement. Larger than BatchSize: deleting
// history is cheap per row, and there may be a lot of it the first time.
const pruneBatch = 1000

// PruneOnce deletes everything past retention, one batch per statement, and
// returns how many jobs it deleted. A no-op without retention.
func (s *Sweeper) PruneOnce(ctx context.Context) int {
	if !s.pruning() {
		return 0
	}
	total := 0
	for ctx.Err() == nil {
		n, err := s.cfg.Pruner.DeleteFinished(ctx, s.cfg.Retention, pruneBatch)
		total += n
		if err != nil {
			s.log.Error("retention: deleting old jobs failed", "err", err)
			break
		}
		if n == 0 {
			break
		}
	}
	if total > 0 {
		s.log.Info("retention: deleted finished jobs", "jobs", total, "older_than", s.cfg.Retention.String())
		if s.cfg.Metrics != nil {
			s.cfg.Metrics.JobsDeleted(total)
		}
	}
	return total
}

func (s *Sweeper) leading() bool { return s.cfg.Leader == nil || s.cfg.Leader.IsLeader() }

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
		if s.cfg.Metrics != nil {
			s.cfg.Metrics.RetriesPromoted(total)
		}
		s.log.Debug("promoted due retries", "count", total)
		if s.cfg.Notifier != nil {
			// Types are not tracked per promotion; "*" wakes one idle slot
			// per worker process, which then claims whatever is due.
			s.cfg.Notifier.Notify(ctx, "*")
		}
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
		counts := map[jobs.Status]int{}
		for _, j := range batch {
			counts[j.Outcome]++
			attrs := []any{"job_id", j.ID, "type", j.Type, "lost_by", j.WorkerID, "attempt", j.Attempt,
				"lease_expired_at", j.LeaseExpiredAt, "expired_for", time.Since(j.LeaseExpiredAt).Round(time.Millisecond).String()}
			if j.Outcome == jobs.StatusFailed {
				s.log.Error("job lost its lease and has no retries left, moved to dead-letter queue", attrs...)
			} else {
				s.log.Warn("recovered job with expired lease, will retry", attrs...)
			}
		}
		if s.cfg.Metrics != nil {
			for outcome, n := range counts {
				s.cfg.Metrics.LeasesRecovered(outcome, n)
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
		if len(dead) > 0 && s.cfg.Metrics != nil {
			s.cfg.Metrics.WorkersMarkedDead(len(dead))
		}
	}
	return total
}
