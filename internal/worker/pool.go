// Package worker is ForgeFlow's job execution engine: a pool of goroutines
// that claim jobs from the store, run the handler registered for each job's
// type, and record the outcome.
//
// One Pool runs inside one worker process. Many processes (on many machines)
// can run Pools against the same database; the store's atomic Claim is what
// keeps them from running the same job twice.
package worker

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"runtime/debug"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"

	"forgeflow/internal/jobs"
	"forgeflow/internal/scheduler"
)

// Handler executes one job. It must respect ctx: when ctx is cancelled
// (job timeout or forced shutdown) it should stop and return promptly. Go
// cannot forcibly kill a goroutine, so a handler that ignores ctx keeps
// running until it returns on its own.
//
// Returning nil marks the job succeeded; returning an error marks it failed.
type Handler func(ctx context.Context, job jobs.Job) error

// Store is the persistence the pool needs. *storage.JobStore implements it.
type Store interface {
	Claim(ctx context.Context, workerID string, types []string, policy scheduler.Policy) (jobs.Job, bool, error)
	Complete(ctx context.Context, id uuid.UUID, workerID string) error
	Fail(ctx context.Context, id uuid.UUID, workerID, reason string) error
	Release(ctx context.Context, id uuid.UUID, workerID string) error
}

type Config struct {
	WorkerID        string
	Concurrency     int
	Policy          scheduler.Policy // which pending job to claim next
	PollInterval    time.Duration    // first idle wait
	MaxPollInterval time.Duration    // idle wait cap
	JobTimeout      time.Duration
	// DrainTimeout is how long Run waits, after shutdown starts, for
	// in-flight jobs to finish before cancelling them.
	DrainTimeout time.Duration
}

// storeTimeout bounds every individual store call. Store calls deliberately do
// not use the shutdown context: see claim().
const storeTimeout = 10 * time.Second

type Pool struct {
	store    Store
	cfg      Config
	log      *slog.Logger
	handlers map[string]Handler
	inFlight atomic.Int64
}

func New(store Store, cfg Config, log *slog.Logger) *Pool {
	return &Pool{
		store:    store,
		cfg:      cfg,
		log:      log.With("worker_id", cfg.WorkerID),
		handlers: map[string]Handler{},
	}
}

// Register adds the handler for a job type. Call it before Run. Like
// http.HandleFunc, it panics on programmer errors (duplicate or nil handler)
// so they surface at startup, not as stuck jobs later.
func (p *Pool) Register(jobType string, h Handler) {
	if h == nil {
		panic("worker: nil handler for " + jobType)
	}
	if _, dup := p.handlers[jobType]; dup {
		panic("worker: duplicate handler for " + jobType)
	}
	p.handlers[jobType] = h
}

// Run processes jobs until ctx is cancelled, then shuts down gracefully:
//
//  1. ctx cancelled: every slot stops claiming new jobs.
//  2. In-flight jobs keep running (their context is independent of ctx)
//     for up to DrainTimeout, and are recorded normally when they finish.
//  3. After DrainTimeout, still-running jobs are cancelled, and each one is
//     released back to pending so another worker can pick it up.
//
// Run returns nil once every slot has exited, or an error if some handlers
// ignored cancellation and could not be stopped.
func (p *Pool) Run(ctx context.Context) error {
	if len(p.handlers) == 0 {
		return errors.New("worker: no handlers registered")
	}
	types := make([]string, 0, len(p.handlers))
	for t := range p.handlers {
		types = append(types, t)
	}
	slices.Sort(types)

	// execCtx is what running jobs see. WithoutCancel detaches it from ctx so
	// a shutdown signal does not kill jobs mid-flight; abort() cancels it
	// explicitly once the drain period is over.
	execCtx, abort := context.WithCancel(context.WithoutCancel(ctx))
	defer abort()

	var wg sync.WaitGroup
	for slot := range p.cfg.Concurrency {
		wg.Go(func() { p.loop(ctx, execCtx, slot, types) })
	}
	p.log.Info("worker pool started", "concurrency", p.cfg.Concurrency, "job_types", types,
		"scheduling_policy", p.cfg.Policy.String())

	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()

	select {
	case <-done:
		return nil // only possible if ctx was already cancelled
	case <-ctx.Done():
	}
	p.log.Info("shutdown: no longer claiming jobs, draining in-flight jobs",
		"in_flight", p.inFlight.Load(), "drain_timeout", p.cfg.DrainTimeout.String())

	select {
	case <-done:
		p.log.Info("shutdown: all jobs finished")
		return nil
	case <-time.After(p.cfg.DrainTimeout):
	}

	p.log.Warn("shutdown: drain timeout reached, cancelling remaining jobs", "in_flight", p.inFlight.Load())
	abort()
	select {
	case <-done:
		return nil
	case <-time.After(storeTimeout):
		return fmt.Errorf("worker: %d job(s) ignored cancellation and are still running", p.inFlight.Load())
	}
}

// loop is one execution slot: claim, execute, repeat. Idle slots back off
// exponentially so an empty queue costs a few queries per second, not
// thousands.
func (p *Pool) loop(ctx, execCtx context.Context, slot int, types []string) {
	log := p.log.With("slot", slot)
	wait := p.cfg.PollInterval
	for ctx.Err() == nil {
		job, ok, err := p.claim(ctx, types)
		switch {
		case err != nil:
			log.Error("claim failed", "err", err, "retry_in", wait.String())
		case ok:
			wait = p.cfg.PollInterval
			p.execute(execCtx, log, job)
			continue
		}
		// Queue empty or database trouble: wait, then poll again.
		select {
		case <-ctx.Done():
		case <-time.After(wait):
		}
		wait = min(wait*2, p.cfg.MaxPollInterval)
	}
}

// claim deliberately does NOT pass the shutdown ctx to the store. If it did,
// a SIGTERM arriving mid-query could cancel the call after Postgres had
// already committed the claim: the job would be "running" under our name,
// but we would see an error and never run it. A short independent timeout
// keeps shutdown prompt without creating that ambiguous outcome. (A timeout
// can still race a commit; Phase 5 leases make such jobs recoverable.)
func (p *Pool) claim(ctx context.Context, types []string) (jobs.Job, bool, error) {
	cctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), storeTimeout)
	defer cancel()
	return p.store.Claim(cctx, p.cfg.WorkerID, types, p.cfg.Policy)
}

func (p *Pool) execute(execCtx context.Context, log *slog.Logger, job jobs.Job) {
	p.inFlight.Add(1)
	defer p.inFlight.Add(-1)

	log = log.With("job_id", job.ID, "type", job.Type, "priority", job.Priority)
	// Queue wait (submitted -> started) is the number scheduling policies
	// trade off; logging it per job makes their effect visible.
	var wait time.Duration
	if job.StartedAt != nil {
		wait = job.StartedAt.Sub(job.CreatedAt)
	}
	log.Info("job started", "queue_wait", wait.String())
	start := time.Now()

	jobCtx, cancel := context.WithTimeout(execCtx, p.cfg.JobTimeout)
	err := runHandler(jobCtx, p.handlers[job.Type], job, log)
	timedOut := errors.Is(jobCtx.Err(), context.DeadlineExceeded)
	cancel()
	elapsed := time.Since(start)

	// Record the outcome even if execCtx was just cancelled: the result
	// must reach the database.
	sctx, scancel := context.WithTimeout(context.WithoutCancel(execCtx), storeTimeout)
	defer scancel()

	var storeErr error
	switch {
	case err == nil:
		storeErr = p.store.Complete(sctx, job.ID, p.cfg.WorkerID)
		log.Info("job succeeded", "duration", elapsed.String())
	case execCtx.Err() != nil:
		// Cancelled by shutdown, not by its own failure: give it back.
		storeErr = p.store.Release(sctx, job.ID, p.cfg.WorkerID)
		log.Warn("job interrupted by shutdown, released to queue", "duration", elapsed.String())
	case timedOut:
		reason := fmt.Sprintf("timed out after %s: %v", p.cfg.JobTimeout, err)
		storeErr = p.store.Fail(sctx, job.ID, p.cfg.WorkerID, reason)
		log.Warn("job timed out", "duration", elapsed.String(), "err", err)
	default:
		storeErr = p.store.Fail(sctx, job.ID, p.cfg.WorkerID, err.Error())
		log.Warn("job failed", "duration", elapsed.String(), "err", err)
	}

	if errors.Is(storeErr, jobs.ErrNotOwner) {
		// Someone else changed the job while we ran it. Not ours to fix.
		log.Warn("job outcome discarded: worker no longer owns the job")
	} else if storeErr != nil {
		// The job ran but we could not record it; it stays 'running'.
		// Phase 5 lease expiry is what will eventually recover it.
		log.Error("failed to record job outcome", "err", storeErr)
	}
}

// runHandler converts a handler panic into an ordinary error. Without this,
// one buggy handler would crash the whole worker process, taking every other
// in-flight job down with it.
func runHandler(ctx context.Context, h Handler, job jobs.Job, log *slog.Logger) (err error) {
	defer func() {
		if r := recover(); r != nil {
			log.Error("handler panicked", "panic", fmt.Sprint(r), "stack", string(debug.Stack()))
			err = fmt.Errorf("panic: %v", r)
		}
	}()
	return h(ctx, job)
}
