// Package worker is ForgeFlow's job execution engine: a pool of goroutines
// that claim jobs from the store, run the handler registered for each job's
// type, and record the outcome.
//
// One Pool runs inside one worker process. Many processes (on many machines)
// can run Pools against the same database; the store's atomic Claim is what
// keeps them from running the same job twice, and leases (leases.go) are
// what let the system take a job back from a worker that died.
package worker

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"runtime/debug"
	"slices"
	"sync"
	"time"

	"github.com/google/uuid"

	"forgeflow/internal/jobs"
	"forgeflow/internal/scheduler"
)

// Handler executes one job. It must respect ctx: when ctx is cancelled (job
// timeout, forced shutdown, or lost lease) it should stop and return
// promptly. Go cannot forcibly kill a goroutine, so a handler that ignores
// ctx keeps running until it returns on its own.
//
// Returning nil marks the job succeeded. Returning an error is a failed try:
// it is retried with backoff while the job's budget lasts, then moved to the
// dead-letter queue. Wrap the error with Permanent to skip the retries.
type Handler func(ctx context.Context, job jobs.Job) error

// Permanent marks err as not worth retrying (bad input, unknown account,
// violated business rule): the job goes straight to the dead-letter queue.
// Everything else, including panics and timeouts, is treated as transient.
func Permanent(err error) error {
	if err == nil {
		return nil
	}
	return &permanentError{err}
}

type permanentError struct{ err error }

func (e *permanentError) Error() string { return e.err.Error() }
func (e *permanentError) Unwrap() error { return e.err }

// IsPermanent reports whether err, or any error it wraps, was marked Permanent.
func IsPermanent(err error) bool {
	var pe *permanentError
	return errors.As(err, &pe)
}

// Store is the persistence the pool needs. *storage.JobStore implements it.
type Store interface {
	StepStore

	Claim(ctx context.Context, req scheduler.ClaimRequest) (jobs.Job, bool, error)
	// Complete returns the types of workflow jobs its success released.
	Complete(ctx context.Context, h jobs.LeaseHold, workerID string) ([]string, error)
	Fail(ctx context.Context, h jobs.LeaseHold, workerID string, f jobs.Failure, b jobs.Backoff) (jobs.FailOutcome, error)
	Release(ctx context.Context, h jobs.LeaseHold, workerID string) error
	RenewLeases(ctx context.Context, workerID string, holds []jobs.LeaseHold, lease time.Duration) ([]jobs.LeaseHold, error)

	RegisterWorker(ctx context.Context, w jobs.Worker) error
	TouchWorker(ctx context.Context, workerID string) error
	DeregisterWorker(ctx context.Context, workerID string) error
}

// Limiter enforces fleet-wide rate limits per job type (Phase 8).
// *coord.Limiter implements it. See coord.Limiter.Acquire for the contract.
type Limiter interface {
	Acquire(ctx context.Context, types []string) (allowed, held []string, retryAfter time.Duration, err error)
	Refund(ctx context.Context, types []string) error
}

// Notifier announces that a job of a type became claimable (Phase 8).
// *coord.Notifier implements it. Best effort: it never returns an error.
type Notifier interface {
	Notify(ctx context.Context, jobType string)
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

	// LeaseDuration is how long a claim or renewal keeps a job ours.
	LeaseDuration time.Duration
	// HeartbeatInterval is how often leases are renewed. Must be well below
	// LeaseDuration so one slow or failed renewal does not lose every job.
	HeartbeatInterval time.Duration

	// Backoff schedules retries after transient failures.
	Backoff jobs.Backoff

	// Optional Redis-backed coordination (nil = off).
	Limiter  Limiter
	Notifier Notifier

	// Observer receives execution events for metrics (nil = off).
	Observer Observer
}

// Outcome is what became of one execution of a job, as recorded.
type Outcome string

const (
	OutcomeSucceeded    Outcome = "succeeded"
	OutcomeRetry        Outcome = "retry"         // failed; will be retried after backoff
	OutcomeDeadLettered Outcome = "dead_lettered" // failed for good; in the DLQ
	OutcomeReleased     Outcome = "released"      // handed back unfinished (shutdown)
	OutcomeLeaseLost    Outcome = "lease_lost"    // abandoned: the lease could not be renewed
	OutcomeFenced       Outcome = "fenced"        // result refused: a newer attempt owns the job
	OutcomeUnrecorded   Outcome = "unrecorded"    // result could not be written; recovery will retry the job
)

// Outcomes lists every Outcome.
var Outcomes = []Outcome{OutcomeSucceeded, OutcomeRetry, OutcomeDeadLettered, OutcomeReleased,
	OutcomeLeaseLost, OutcomeFenced, OutcomeUnrecorded}

// Observer is told what the pool does, for metrics (Phase 10).
// *metrics.Worker implements it. Calls are made inline on the job's
// goroutine, so they must be cheap and must not block.
type Observer interface {
	// JobStarted: a job was claimed after waiting queueWait as pending.
	JobStarted(jobType string, queueWait time.Duration)
	// JobFinished: the handler ran for took and returned an error or not
	// (handlerOK); outcome is what was then recorded.
	JobFinished(jobType string, handlerOK bool, took time.Duration, outcome Outcome)
	// ClaimFailed: a claim query failed (database trouble).
	ClaimFailed()
	// RateLimited: a claim skipped jobType because its rate limit was spent.
	RateLimited(jobType string)
}

type noopObserver struct{}

func (noopObserver) JobStarted(string, time.Duration)                 {}
func (noopObserver) JobFinished(string, bool, time.Duration, Outcome) {}
func (noopObserver) ClaimFailed()                                     {}
func (noopObserver) RateLimited(string)                               {}

// storeTimeout bounds every individual store call. Store calls deliberately do
// not use the shutdown context: see claim().
const storeTimeout = 10 * time.Second

type Pool struct {
	store    Store
	cfg      Config
	log      *slog.Logger
	handlers map[string]Handler

	mu      sync.Mutex
	flights map[uuid.UUID]*flight // jobs currently held by this pool

	// wake holds wake-up tokens for idle slots: one per Wake call, so one
	// announced job wakes one slot of this process, not all of them.
	wake chan struct{}
}

func New(store Store, cfg Config, log *slog.Logger) *Pool {
	if cfg.Observer == nil {
		cfg.Observer = noopObserver{}
	}
	return &Pool{
		store:    store,
		cfg:      cfg,
		log:      log.With("worker_id", cfg.WorkerID),
		handlers: map[string]Handler{},
		flights:  map[uuid.UUID]*flight{},
		wake:     make(chan struct{}, max(cfg.Concurrency, 1)),
	}
}

// Wake tells the pool that a job of jobType (or of any type, for "*") may
// have become claimable, so an idle slot should claim now instead of at its
// next poll. Safe to call from any goroutine once handlers are registered.
// If no slot is idle the token waits for the next slot to become idle,
// which then claims at once (there may be more work than slots).
func (p *Pool) Wake(jobType string) {
	if jobType != "*" {
		if _, ok := p.handlers[jobType]; !ok {
			return // not ours: another worker pool handles it
		}
	}
	select {
	case p.wake <- struct{}{}:
	default: // every slot already has a pending wake-up
	}
}

// Register adds the handler for a job type. Call it before Run. Like
// http.HandleFunc, it panics on programmer errors (duplicate or nil handler)
// so they surface at startup, not as stuck jobs later.
// Types returns the registered job types, sorted.
func (p *Pool) Types() []string {
	types := make([]string, 0, len(p.handlers))
	for t := range p.handlers {
		types = append(types, t)
	}
	slices.Sort(types)
	return types
}

func (p *Pool) Register(jobType string, h Handler) {
	if h == nil {
		panic("worker: nil handler for " + jobType)
	}
	if _, dup := p.handlers[jobType]; dup {
		panic("worker: duplicate handler for " + jobType)
	}
	p.handlers[jobType] = h
}

// Run registers the worker, processes jobs until ctx is cancelled, then
// shuts down gracefully:
//
//  1. ctx cancelled: every slot stops claiming new jobs.
//  2. In-flight jobs keep running (their context is independent of ctx)
//     for up to DrainTimeout, and are recorded normally when they finish.
//     Heartbeats continue throughout, so draining jobs keep their leases.
//  3. After DrainTimeout, still-running jobs are cancelled, and each one is
//     released back to pending so another worker can pick it up.
//  4. Heartbeats stop and the worker is marked stopped in the registry.
//
// Run returns nil once every slot has exited, or an error if some handlers
// ignored cancellation and could not be stopped (their leases then lapse and
// recovery requeues them).
func (p *Pool) Run(ctx context.Context) error {
	if len(p.handlers) == 0 {
		return errors.New("worker: no handlers registered")
	}
	if p.cfg.HeartbeatInterval <= 0 || p.cfg.LeaseDuration < 2*p.cfg.HeartbeatInterval {
		return fmt.Errorf("worker: lease (%s) must be at least twice the heartbeat interval (%s)",
			p.cfg.LeaseDuration, p.cfg.HeartbeatInterval)
	}
	types := p.Types()

	if err := p.register(types); err != nil {
		return err
	}
	defer p.deregister()

	// execCtx is what running jobs see. WithoutCancel detaches it from ctx so
	// a shutdown signal does not kill jobs mid-flight; abort() cancels it
	// explicitly once the drain period is over.
	execCtx, abort := context.WithCancel(context.WithoutCancel(ctx))
	defer abort()

	// Heartbeats must outlive the slots (draining jobs still need their
	// leases), so they stop only after every slot has returned. Deferred
	// last, so it runs first: stop heartbeats, then abort, then deregister.
	hbStop, hbDone := make(chan struct{}), make(chan struct{})
	go func() { p.heartbeatLoop(hbStop); close(hbDone) }()
	defer func() { close(hbStop); <-hbDone }()

	var wg sync.WaitGroup
	for slot := range p.cfg.Concurrency {
		wg.Go(func() { p.loop(ctx, execCtx, slot, types) })
	}
	p.log.Info("worker pool started", "concurrency", p.cfg.Concurrency, "job_types", types,
		"scheduling_policy", p.cfg.Policy.String(),
		"lease", p.cfg.LeaseDuration.String(), "heartbeat", p.cfg.HeartbeatInterval.String())

	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()

	select {
	case <-done:
		return nil // only possible if ctx was already cancelled
	case <-ctx.Done():
	}
	p.log.Info("shutdown: no longer claiming jobs, draining in-flight jobs",
		"in_flight", p.inFlight(), "drain_timeout", p.cfg.DrainTimeout.String())

	select {
	case <-done:
		p.log.Info("shutdown: all jobs finished")
		return nil
	case <-time.After(p.cfg.DrainTimeout):
	}

	p.log.Warn("shutdown: drain timeout reached, cancelling remaining jobs", "in_flight", p.inFlight())
	abort()
	select {
	case <-done:
		return nil
	case <-time.After(storeTimeout):
		return fmt.Errorf("worker: %d job(s) ignored cancellation and are still running", p.inFlight())
	}
}

func (p *Pool) register(types []string) error {
	host, _ := os.Hostname()
	ctx, cancel := context.WithTimeout(context.Background(), storeTimeout)
	defer cancel()
	err := p.store.RegisterWorker(ctx, jobs.Worker{
		ID: p.cfg.WorkerID, Hostname: host, PID: os.Getpid(), Concurrency: p.cfg.Concurrency,
		JobTypes: types, SchedulerPolicy: p.cfg.Policy.String(),
	})
	if err != nil {
		return fmt.Errorf("worker: %w", err)
	}
	return nil
}

func (p *Pool) deregister() {
	ctx, cancel := context.WithTimeout(context.Background(), storeTimeout)
	defer cancel()
	if err := p.store.DeregisterWorker(ctx, p.cfg.WorkerID); err != nil {
		p.log.Warn("could not mark worker stopped; recovery will mark it dead", "err", err)
	}
}

// loop is one execution slot: claim, execute, repeat. Idle slots back off
// exponentially so an empty queue costs a few queries per second, not
// thousands. A wake-up (Wake) cuts the wait short.
func (p *Pool) loop(ctx, execCtx context.Context, slot int, types []string) {
	log := p.log.With("slot", slot)
	wait := p.cfg.PollInterval
	for ctx.Err() == nil {
		job, leaseBase, ok, limited, err := p.claim(ctx, log, types)
		switch {
		case err != nil:
			p.cfg.Observer.ClaimFailed()
			log.Error("claim failed", "err", err, "retry_in", wait.String())
		case ok:
			wait = p.cfg.PollInterval
			p.execute(execCtx, log, job, leaseBase)
			continue
		}
		// Queue empty, rate limited, or database trouble: wait, then poll
		// again. A rate limit's refill time bounds the wait, so a limited
		// type resumes as soon as it may.
		sleep := wait
		if limited > 0 {
			sleep = min(sleep, limited)
		}
		select {
		case <-ctx.Done():
		case <-time.After(sleep):
		case <-p.wake:
		}
		wait = min(wait*2, p.cfg.MaxPollInterval)
	}
}

// claim deliberately does NOT pass the shutdown ctx to the store. If it did,
// a SIGTERM arriving mid-query could cancel the call after Postgres had
// already committed the claim: the job would be "running" under our name,
// but we would see an error and never run it. A short independent timeout
// keeps shutdown prompt; if a timeout still races a commit, the orphaned
// job's lease expires and recovery requeues it.
//
// leaseBase is when the request was SENT. Postgres set the lease's expiry
// at some moment after that, so "leaseBase + LeaseDuration" is never later
// than the database's expiry. Self-fencing (leases.go) counts from it.
//
// With a rate limiter, claim first takes a token for every limited type it
// may claim, claims among the types that got one, then refunds the tokens it
// did not use. limited > 0 means some types were held back for about that
// long. Taking before claiming means a limit is never exceeded, at the cost
// of tokens being briefly unavailable while other slots hold them.
func (p *Pool) claim(ctx context.Context, log *slog.Logger, types []string) (job jobs.Job, leaseBase time.Time, ok bool, limited time.Duration, err error) {
	cctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), storeTimeout)
	defer cancel()

	allowed, held := types, []string(nil)
	if p.cfg.Limiter != nil {
		var lerr error
		allowed, held, limited, lerr = p.cfg.Limiter.Acquire(cctx, types)
		if lerr != nil {
			log.Warn("rate limiter unavailable, claiming without limits", "err", lerr)
		}
		for _, t := range types {
			if !slices.Contains(allowed, t) {
				p.cfg.Observer.RateLimited(t)
			}
		}
		if len(allowed) == 0 {
			return job, leaseBase, false, limited, nil
		}
	}

	leaseBase = time.Now()
	job, ok, err = p.store.Claim(cctx, scheduler.ClaimRequest{
		WorkerID: p.cfg.WorkerID, Types: allowed, Policy: p.cfg.Policy, Lease: p.cfg.LeaseDuration,
	})

	if len(held) > 0 {
		unused := slices.DeleteFunc(slices.Clone(held), func(t string) bool { return ok && t == job.Type })
		if rerr := p.cfg.Limiter.Refund(cctx, unused); rerr != nil {
			log.Warn("rate limiter refund failed; limits are briefly stricter", "err", rerr)
		}
	}
	return job, leaseBase, ok, limited, err
}

func (p *Pool) execute(execCtx context.Context, log *slog.Logger, job jobs.Job, leaseBase time.Time) {
	hold := jobs.LeaseHold{JobID: job.ID, Attempt: job.Attempt}
	log = log.With("job_id", job.ID, "type", job.Type, "priority", job.Priority, "attempt", job.Attempt)
	// Queue wait (claimable -> claimed) is the number scheduling policies
	// trade off; logging it per job makes their effect visible. It is
	// measured from when the job became pending, not from submission: a
	// retry's backoff or a workflow job's wait for its dependencies is not
	// time spent queueing.
	log.Info("job started", "queue_wait", job.QueueWait.String())
	p.cfg.Observer.JobStarted(job.Type, job.QueueWait)
	start := time.Now()
	var (
		err     error
		elapsed time.Duration
		outcome = OutcomeUnrecorded
	)
	defer func() { p.cfg.Observer.JobFinished(job.Type, err == nil, elapsed, outcome) }()

	// Three ways the handler's context can end, distinguishable afterwards:
	//   execCtx cancelled        -> forced shutdown       (release)
	//   leaseCtx cause ErrLeaseLost -> lease lost         (abandon)
	//   jobCtx deadline          -> job timeout           (fail)
	leaseCtx, loseLease := context.WithCancelCause(execCtx)
	jobCtx, cancelTimeout := context.WithTimeout(leaseCtx, p.cfg.JobTimeout)
	f := p.track(hold, jobCtx, loseLease, leaseBase)
	// Stop renewing only once the outcome is recorded (or given up on).
	defer loseLease(nil)
	defer p.untrack(hold.JobID)

	err = runHandler(withExecution(jobCtx, p.store, job), p.handlers[job.Type], job, log)

	f.recording.Store(true)
	timedOut := errors.Is(jobCtx.Err(), context.DeadlineExceeded)
	leaseCause := context.Cause(leaseCtx)
	cancelTimeout()
	elapsed = time.Since(start)

	// Record the outcome even if execCtx was just cancelled: the result
	// must reach the database.
	var storeErr error
	switch {
	case err == nil:
		// Even if our lease lapsed meanwhile, try: the fenced UPDATE
		// succeeds if nobody took the job over, and is rejected if they did.
		var released []string
		storeErr = p.record(f, log, "complete", func(ctx context.Context) (err error) {
			released, err = p.store.Complete(ctx, hold, p.cfg.WorkerID)
			return err
		})
		if storeErr == nil {
			outcome = OutcomeSucceeded
			log.Info("job succeeded", "duration", elapsed.String())
			// Dependents this success unblocked (workflows, Phase 9) are
			// claimable now; wake workers for them instead of waiting for a
			// poll. (A retried write whose first try landed reports none: the
			// fallback poll covers that rare case.)
			if p.cfg.Notifier != nil {
				for _, t := range released {
					p.cfg.Notifier.Notify(execCtx, t)
				}
			}
		}
	case errors.Is(leaseCause, ErrLeaseLost):
		// We no longer own the job; another attempt may be running it.
		// Writing anything would be wrong, and fencing would refuse it.
		outcome = OutcomeLeaseLost
		log.Warn("job abandoned: lease lost", "duration", elapsed.String(), "cause", leaseCause.Error())
		return
	case execCtx.Err() != nil:
		// Cancelled by shutdown, not by its own failure: give it back.
		storeErr = p.record(f, log, "release", func(ctx context.Context) error {
			return p.store.Release(ctx, hold, p.cfg.WorkerID)
		})
		if storeErr == nil {
			outcome = OutcomeReleased
			if p.cfg.Notifier != nil {
				p.cfg.Notifier.Notify(execCtx, job.Type) // another worker can take it at once
			}
		}
		log.Warn("job interrupted by shutdown, released to queue", "duration", elapsed.String())
	default:
		fl := jobs.Failure{Reason: err.Error(), Permanent: IsPermanent(err)}
		if timedOut {
			fl.Reason = fmt.Sprintf("timed out after %s: %v", p.cfg.JobTimeout, err)
		}
		var out jobs.FailOutcome
		storeErr = p.record(f, log, "fail", func(ctx context.Context) (err error) {
			out, err = p.store.Fail(ctx, hold, p.cfg.WorkerID, fl, p.cfg.Backoff)
			return err
		})
		if storeErr == nil {
			outcome = OutcomeRetry
			if out.Status == jobs.StatusFailed {
				outcome = OutcomeDeadLettered
			}
			logFailure(log, out, fl, elapsed)
		}
	}

	if errors.Is(storeErr, jobs.ErrNotOwner) {
		outcome = OutcomeFenced
		// Fencing rejected the write: the job was recovered and re-claimed
		// as a newer attempt while we ran it. Not ours to record.
		log.Warn("job outcome discarded by fencing: a newer attempt owns the job", "duration", elapsed.String())
	} else if storeErr != nil {
		// The job ran but we could not record it; it stays 'running' until
		// its lease expires and recovery requeues it (at-least-once).
		log.Error("failed to record job outcome", "err", storeErr)
	}
}

// Outcome-write retry delays. A database failover or a connection reset
// typically heals within seconds; giving up on the first error would turn
// every such blip into a re-execution of a job that already finished.
const (
	recordRetryDelay    = 100 * time.Millisecond
	maxRecordRetryDelay = 2 * time.Second
)

// record writes a job's outcome, retrying transient errors with backoff. It
// stops when the write succeeds, when fencing rejects it (ErrNotOwner: the
// job is someone else's, retrying cannot help), when the lease is lost, or
// after LeaseDuration. Retrying is safe because the store's transitions are
// idempotent: a write whose reply was lost succeeds again on retry.
func (p *Pool) record(f *flight, log *slog.Logger, op string, write func(context.Context) error) error {
	giveUp := time.Now().Add(p.cfg.LeaseDuration)
	delay := recordRetryDelay
	for try := 1; ; try++ {
		ctx, cancel := context.WithTimeout(context.Background(), storeTimeout)
		err := write(ctx)
		cancel()
		if err == nil || errors.Is(err, jobs.ErrNotOwner) {
			if err == nil && try > 1 {
				log.Info("job outcome recorded after retrying", "op", op, "tries", try)
			}
			return err
		}
		if time.Now().Add(delay).After(giveUp) {
			return fmt.Errorf("%s: giving up after %d tries: %w", op, try, err)
		}
		log.Warn("could not record job outcome, retrying", "op", op, "try", try, "retry_in", delay.String(), "err", err)
		select {
		case <-time.After(delay):
		case <-f.lost:
			return fmt.Errorf("%s: lease lost after %d tries: %w", op, try, err)
		}
		delay = min(2*delay, maxRecordRetryDelay)
	}
}

func logFailure(log *slog.Logger, out jobs.FailOutcome, f jobs.Failure, elapsed time.Duration) {
	attrs := []any{"duration", elapsed.String(), "err", f.Reason,
		"failures", out.FailureCount, "max_attempts", out.MaxAttempts}
	switch {
	case out.Status == jobs.StatusRetrying && out.RunAfter != nil:
		log.Warn("job failed, will retry", append(attrs, "retry_in", time.Until(*out.RunAfter).Round(time.Millisecond).String())...)
	case f.Permanent:
		log.Error("job failed permanently, moved to dead-letter queue", attrs...)
	default:
		log.Error("job failed, retries exhausted, moved to dead-letter queue", attrs...)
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
