package worker

// Lease keeping for the jobs this pool holds.
//
// Every running job has a lease in the database (jobs.lease_expires_at).
// The heartbeat loop renews all of them in one batched UPDATE per tick. Two
// things end a hold early, and both cancel the handler's context with
// ErrLeaseLost so it stops working on a job it no longer owns:
//
//   - The database says no: a renewal comes back without this hold, because
//     recovery already requeued the job (we were too slow or presumed dead).
//   - Self-fencing: renewals have been failing (database unreachable, or
//     this process was paused) for so long that the lease has certainly
//     expired. The worker must assume the job is gone WITHOUT being told,
//     because "being told" requires the very connection that is broken.

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"

	"forgeflow/internal/jobs"
)

// ErrLeaseLost is the cancellation cause given to a handler whose job's
// lease was lost.
var ErrLeaseLost = errors.New("lease lost")

type flight struct {
	hold jobs.LeaseHold
	// ctx is the handler's context. Once it is done (timeout, shutdown,
	// lost lease) the job is no longer renewed: a handler that ignores
	// cancellation must not keep its lease alive forever.
	ctx    context.Context
	cancel context.CancelCauseFunc
	// fence fires when the lease has certainly expired by now, as measured
	// from the last moment we know the database extended it.
	fence *time.Timer
}

func (p *Pool) track(h jobs.LeaseHold, ctx context.Context, cancel context.CancelCauseFunc, leaseBase time.Time) {
	f := &flight{hold: h, ctx: ctx, cancel: cancel}
	f.fence = time.AfterFunc(p.cfg.LeaseDuration-time.Since(leaseBase), func() {
		cancel(fmt.Errorf("%w: not renewed within %s (self-fenced)", ErrLeaseLost, p.cfg.LeaseDuration))
	})
	p.mu.Lock()
	p.flights[h.JobID] = f
	p.mu.Unlock()
}

func (p *Pool) untrack(id uuid.UUID) {
	p.mu.Lock()
	if f, ok := p.flights[id]; ok {
		f.fence.Stop()
		delete(p.flights, id)
	}
	p.mu.Unlock()
}

func (p *Pool) inFlight() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.flights)
}

func (p *Pool) heartbeatLoop(stop <-chan struct{}) {
	t := time.NewTicker(p.cfg.HeartbeatInterval)
	defer t.Stop()
	for {
		select {
		case <-stop:
			return
		case <-t.C:
			p.heartbeat()
		}
	}
}

// heartbeat renews every live hold and records worker liveness.
func (p *Pool) heartbeat() {
	p.mu.Lock()
	holds := make([]jobs.LeaseHold, 0, len(p.flights))
	for _, f := range p.flights {
		if f.ctx.Err() == nil {
			holds = append(holds, f.hold)
		}
	}
	p.mu.Unlock()

	// Bound the call by the heartbeat interval: a renewal that takes longer
	// than that is overtaken by the next tick anyway.
	ctx, cancel := context.WithTimeout(context.Background(), min(storeTimeout, p.cfg.HeartbeatInterval))
	defer cancel()

	sent := time.Now() // the new expiry is computed by Postgres after this instant
	renewed, err := p.store.RenewLeases(ctx, p.cfg.WorkerID, holds, p.cfg.LeaseDuration)
	if err != nil {
		// Do nothing drastic: the fence timers decide when it is too late.
		p.log.Warn("lease renewal failed; jobs will self-fence if this persists",
			"err", err, "held", len(holds))
	} else {
		ok := make(map[jobs.LeaseHold]bool, len(renewed))
		for _, h := range renewed {
			ok[h] = true
		}
		p.mu.Lock()
		for _, h := range holds {
			f, still := p.flights[h.JobID]
			if !still || f.hold != h {
				continue // finished while we were renewing
			}
			if ok[h] {
				f.fence.Reset(p.cfg.LeaseDuration - time.Since(sent))
				continue
			}
			p.log.Warn("lease lost: job was recovered by another worker", "job_id", h.JobID, "attempt", h.Attempt)
			f.cancel(fmt.Errorf("%w: renewal rejected, job no longer held under attempt %d", ErrLeaseLost, h.Attempt))
		}
		p.mu.Unlock()
	}

	if err := p.store.TouchWorker(ctx, p.cfg.WorkerID); err != nil {
		p.log.Warn("worker heartbeat failed", "err", err)
	}
}
