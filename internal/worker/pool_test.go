package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"

	"forgeflow/internal/jobs"
	"forgeflow/internal/scheduler"
)

var quiet = slog.New(slog.NewTextHandler(io.Discard, nil))

// fakeStore is an in-memory queue that records every outcome. Knobs let
// tests simulate a database that rejects renewals (lease recovered by
// someone else) or cannot be reached at all.
type fakeStore struct {
	mu        sync.Mutex
	queue     []jobs.Job
	claimErrs int // fail this many Claim calls first
	sawReq    scheduler.ClaimRequest
	completed []uuid.UUID
	failed    map[uuid.UUID]string
	permanent map[uuid.UUID]bool
	released  []uuid.UUID

	completeErrs int  // fail this many Complete calls first (transient)
	retryable    bool // Fail of a non-permanent error reports 'retrying' (default: dead-lettered)
	// releases: job types Complete reports as released by each job's
	// success (workflow dependents).
	releases      map[uuid.UUID][]string
	completeCalls int

	steps     map[string]json.RawMessage // "jobID/name" -> result
	stepSaves int

	renewErr  error // when set, RenewLeases fails
	rejectAll bool  // when set, RenewLeases renews nothing
	renewals  map[uuid.UUID][]time.Time

	registered   *jobs.Worker
	touches      int
	deregistered bool
}

func newFakeStore(js ...jobs.Job) *fakeStore {
	return &fakeStore{queue: js, failed: map[uuid.UUID]string{}, permanent: map[uuid.UUID]bool{},
		renewals: map[uuid.UUID][]time.Time{}, steps: map[string]json.RawMessage{}}
}

func (f *fakeStore) Claim(_ context.Context, req scheduler.ClaimRequest) (jobs.Job, bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.sawReq = req
	if f.claimErrs > 0 {
		f.claimErrs--
		return jobs.Job{}, false, errors.New("connection reset")
	}
	for i, j := range f.queue {
		if slices.Contains(req.Types, j.Type) {
			f.queue = slices.Delete(f.queue, i, i+1)
			j.Attempt++
			return j, true, nil
		}
	}
	return jobs.Job{}, false, nil
}

func (f *fakeStore) Complete(_ context.Context, h jobs.LeaseHold, _ string) ([]string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.completeCalls++
	if f.completeErrs > 0 {
		f.completeErrs--
		return nil, errors.New("conn reset by peer")
	}
	f.completed = append(f.completed, h.JobID)
	return f.releases[h.JobID], nil
}

func (f *fakeStore) LoadStep(_ context.Context, id uuid.UUID, name string) (json.RawMessage, bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	r, ok := f.steps[id.String()+"/"+name]
	return r, ok, nil
}

// SaveStep mimics first-writer-wins.
func (f *fakeStore) SaveStep(_ context.Context, id uuid.UUID, _ int, name string, result json.RawMessage) (json.RawMessage, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.stepSaves++
	k := id.String() + "/" + name
	if r, ok := f.steps[k]; ok {
		return r, nil
	}
	f.steps[k] = result
	return result, nil
}

func (f *fakeStore) Fail(_ context.Context, h jobs.LeaseHold, _ string, fl jobs.Failure, _ jobs.Backoff) (jobs.FailOutcome, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.failed[h.JobID] = fl.Reason
	f.permanent[h.JobID] = fl.Permanent
	if f.retryable && !fl.Permanent {
		return jobs.FailOutcome{Status: jobs.StatusRetrying, FailureCount: 1, MaxAttempts: 3}, nil
	}
	return jobs.FailOutcome{Status: jobs.StatusFailed, FailureCount: 1, MaxAttempts: 1}, nil
}

func (f *fakeStore) Release(_ context.Context, h jobs.LeaseHold, _ string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.released = append(f.released, h.JobID)
	return nil
}

func (f *fakeStore) RenewLeases(_ context.Context, _ string, holds []jobs.LeaseHold, _ time.Duration) ([]jobs.LeaseHold, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.renewErr != nil {
		return nil, f.renewErr
	}
	if f.rejectAll {
		return nil, nil
	}
	for _, h := range holds {
		f.renewals[h.JobID] = append(f.renewals[h.JobID], time.Now())
	}
	return holds, nil
}

func (f *fakeStore) RegisterWorker(_ context.Context, w jobs.Worker) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.registered = &w
	return nil
}

func (f *fakeStore) TouchWorker(context.Context, string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.touches++
	return nil
}

func (f *fakeStore) DeregisterWorker(context.Context, string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.deregistered = true
	return nil
}

// outcomes reports how many jobs have had an outcome recorded.
func (f *fakeStore) outcomes() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.completed) + len(f.failed) + len(f.released)
}

func job(t *testing.T, typ string) jobs.Job {
	t.Helper()
	j, err := jobs.New(typ, nil, jobs.DefaultPriority)
	if err != nil {
		t.Fatal(err)
	}
	return j
}

func testConfig() Config {
	return Config{
		WorkerID: "test-worker", Concurrency: 2,
		Policy:       scheduler.Policy{Kind: scheduler.Aging, AgingInterval: time.Minute},
		PollInterval: 5 * time.Millisecond, MaxPollInterval: 20 * time.Millisecond,
		JobTimeout: time.Second, DrainTimeout: time.Second,
		LeaseDuration: time.Second, HeartbeatInterval: 100 * time.Millisecond,
	}
}

// runUntil runs the pool until cond holds (or 5s pass), then stops it and
// returns Run's error.
func runUntil(t *testing.T, p *Pool, cond func() bool) error {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	errc := make(chan error, 1)
	go func() { errc <- p.Run(ctx) }()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			cancel()
			t.Fatal("condition not reached within 5s")
		}
		time.Sleep(2 * time.Millisecond)
	}
	cancel()
	return <-errc
}

func TestOutcomes(t *testing.T) {
	ok, bad, boom, slow := job(t, "ok"), job(t, "bad"), job(t, "boom"), job(t, "slow")
	store := newFakeStore(ok, bad, boom, slow)
	cfg := testConfig()
	cfg.JobTimeout = 50 * time.Millisecond
	p := New(store, cfg, quiet)
	p.Register("ok", func(context.Context, jobs.Job) error { return nil })
	p.Register("bad", func(context.Context, jobs.Job) error { return errors.New("smtp: 550 mailbox unavailable") })
	p.Register("boom", func(context.Context, jobs.Job) error { panic("nil map write") })
	p.Register("slow", func(ctx context.Context, _ jobs.Job) error { <-ctx.Done(); return ctx.Err() })

	if err := runUntil(t, p, func() bool { return store.outcomes() == 4 }); err != nil {
		t.Fatalf("Run: %v", err)
	}
	if !slices.Equal(store.completed, []uuid.UUID{ok.ID}) {
		t.Errorf("completed = %v, want only the ok job", store.completed)
	}
	for id, want := range map[uuid.UUID]string{
		bad.ID:  "smtp: 550 mailbox unavailable",
		boom.ID: "panic: nil map write",
		slow.ID: "timed out after 50ms",
	} {
		if got, found := store.failed[id]; !found || !strings.Contains(got, want) {
			t.Errorf("failure reason = %q, want it to contain %q", got, want)
		}
	}
	if len(store.released) != 0 {
		t.Errorf("released = %v, want none", store.released)
	}
}

// The pool asks the store only for job types it has handlers for.
func TestClaimsOnlyRegisteredTypes(t *testing.T) {
	store := newFakeStore(job(t, "video.encode"), job(t, "email.send"))
	p := New(store, testConfig(), quiet)
	p.Register("email.send", func(context.Context, jobs.Job) error { return nil })
	p.Register("sms.send", func(context.Context, jobs.Job) error { return nil })

	if err := runUntil(t, p, func() bool { return store.outcomes() == 1 }); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(store.sawReq.Types, []string{"email.send", "sms.send"}) {
		t.Errorf("claimed types = %v", store.sawReq.Types)
	}
	if store.sawReq.Policy != testConfig().Policy || store.sawReq.Lease != testConfig().LeaseDuration ||
		store.sawReq.WorkerID != "test-worker" {
		t.Errorf("claim request = %+v, want configured policy, lease and worker id", store.sawReq)
	}
	if len(store.queue) != 1 || store.queue[0].Type != "video.encode" {
		t.Errorf("video job should remain queued, queue = %v", store.queue)
	}
}

// With Concurrency N, up to N jobs run at the same time, and never more.
func TestConcurrencyLimit(t *testing.T) {
	var all []jobs.Job
	for range 12 {
		all = append(all, job(t, "work"))
	}
	store := newFakeStore(all...)
	cfg := testConfig()
	cfg.Concurrency = 4
	p := New(store, cfg, quiet)

	var running, peak atomic.Int64
	p.Register("work", func(context.Context, jobs.Job) error {
		n := running.Add(1)
		for {
			old := peak.Load()
			if n <= old || peak.CompareAndSwap(old, n) {
				break
			}
		}
		time.Sleep(30 * time.Millisecond)
		running.Add(-1)
		return nil
	})

	start := time.Now()
	if err := runUntil(t, p, func() bool { return store.outcomes() == 12 }); err != nil {
		t.Fatal(err)
	}
	if peak.Load() != 4 {
		t.Errorf("peak concurrency = %d, want 4", peak.Load())
	}
	// 12 jobs × 30ms serially would be 360ms; 4 in parallel is ~90ms.
	if el := time.Since(start); el > 300*time.Millisecond {
		t.Errorf("took %v; jobs do not seem to run in parallel", el)
	}
}

// Database errors while claiming must not kill the loop: it backs off and
// tries again.
func TestSurvivesClaimErrors(t *testing.T) {
	store := newFakeStore(job(t, "ok"))
	store.claimErrs = 3
	p := New(store, testConfig(), quiet)
	p.Register("ok", func(context.Context, jobs.Job) error { return nil })

	if err := runUntil(t, p, func() bool { return store.outcomes() == 1 }); err != nil {
		t.Fatal(err)
	}
}

// Graceful shutdown, case 1: an in-flight job that finishes within the drain
// timeout is completed normally, not interrupted.
func TestShutdownDrainsInFlightJobs(t *testing.T) {
	j := job(t, "slow")
	store := newFakeStore(j)
	p := New(store, testConfig(), quiet)
	started := make(chan struct{})
	p.Register("slow", func(ctx context.Context, _ jobs.Job) error {
		close(started)
		select {
		case <-time.After(150 * time.Millisecond):
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	})

	ctx, cancel := context.WithCancel(context.Background())
	errc := make(chan error, 1)
	go func() { errc <- p.Run(ctx) }()
	<-started
	cancel() // SIGTERM while the job is mid-flight
	if err := <-errc; err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(store.completed, []uuid.UUID{j.ID}) || len(store.released) != 0 {
		t.Errorf("completed=%v released=%v; want the job completed", store.completed, store.released)
	}
}

// Graceful shutdown, case 2: a job still running at the drain deadline is
// cancelled and released back to the queue, not marked failed.
func TestShutdownReleasesJobsPastDrainTimeout(t *testing.T) {
	j := job(t, "forever")
	store := newFakeStore(j)
	cfg := testConfig()
	cfg.DrainTimeout = 50 * time.Millisecond
	p := New(store, cfg, quiet)
	started := make(chan struct{})
	p.Register("forever", func(ctx context.Context, _ jobs.Job) error {
		close(started)
		<-ctx.Done()
		return ctx.Err()
	})

	ctx, cancel := context.WithCancel(context.Background())
	errc := make(chan error, 1)
	go func() { errc <- p.Run(ctx) }()
	<-started
	cancel()
	if err := <-errc; err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(store.released, []uuid.UUID{j.ID}) || len(store.failed) != 0 {
		t.Errorf("released=%v failed=%v; want the job released", store.released, store.failed)
	}
}

// After shutdown starts, no new jobs are claimed.
func TestShutdownStopsClaiming(t *testing.T) {
	first, second := job(t, "slow"), job(t, "slow")
	store := newFakeStore(first, second)
	cfg := testConfig()
	cfg.Concurrency = 1
	p := New(store, cfg, quiet)
	started := make(chan struct{}, 2)
	p.Register("slow", func(context.Context, jobs.Job) error {
		started <- struct{}{}
		time.Sleep(50 * time.Millisecond)
		return nil
	})

	ctx, cancel := context.WithCancel(context.Background())
	errc := make(chan error, 1)
	go func() { errc <- p.Run(ctx) }()
	<-started
	cancel()
	if err := <-errc; err != nil {
		t.Fatal(err)
	}
	if len(store.completed) != 1 || len(store.queue) != 1 || store.queue[0].ID != second.ID {
		t.Errorf("completed=%v queue=%v; second job must stay queued", store.completed, store.queue)
	}
}

func TestRunWithoutHandlers(t *testing.T) {
	if err := New(newFakeStore(), testConfig(), quiet).Run(context.Background()); err == nil {
		t.Error("expected error when no handlers are registered")
	}
}

func TestRegisterPanicsOnDuplicate(t *testing.T) {
	p := New(newFakeStore(), testConfig(), quiet)
	p.Register("x", func(context.Context, jobs.Job) error { return nil })
	defer func() {
		if recover() == nil {
			t.Error("expected panic on duplicate Register")
		}
	}()
	p.Register("x", func(context.Context, jobs.Job) error { return nil })
}

// Handlers choose whether a failure is worth retrying. Only errors wrapped
// with Permanent (directly or deeper in the chain) skip retries; panics and
// timeouts are transient.
func TestPermanentVersusTransientFailures(t *testing.T) {
	transient, permanent, wrapped, boom, slow :=
		job(t, "transient"), job(t, "permanent"), job(t, "wrapped"), job(t, "boom"), job(t, "slow")
	store := newFakeStore(transient, permanent, wrapped, boom, slow)
	cfg := testConfig()
	cfg.JobTimeout = 50 * time.Millisecond
	p := New(store, cfg, quiet)
	p.Register("transient", func(context.Context, jobs.Job) error { return errors.New("503") })
	p.Register("permanent", func(context.Context, jobs.Job) error { return Permanent(errors.New("bad payload")) })
	p.Register("wrapped", func(context.Context, jobs.Job) error {
		return fmt.Errorf("charging card: %w", Permanent(errors.New("card declined")))
	})
	p.Register("boom", func(context.Context, jobs.Job) error { panic("bug") })
	p.Register("slow", func(ctx context.Context, _ jobs.Job) error { <-ctx.Done(); return ctx.Err() })

	if err := runUntil(t, p, func() bool { return store.outcomes() == 5 }); err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		j    jobs.Job
		want bool
	}{{transient, false}, {permanent, true}, {wrapped, true}, {boom, false}, {slow, false}} {
		j, want := c.j, c.want
		if got := store.permanent[j.ID]; got != want {
			t.Errorf("%s: permanent = %v, want %v (reason %q)", j.Type, got, want, store.failed[j.ID])
		}
	}
	if store.failed[wrapped.ID] != "charging card: card declined" {
		t.Errorf("wrapped reason = %q; Permanent must not change the message", store.failed[wrapped.ID])
	}
}

func TestPermanentNil(t *testing.T) {
	if Permanent(nil) != nil {
		t.Error("Permanent(nil) must be nil, or a successful handler would look failed")
	}
}

// fakeLimiter allows each limited type `tokens` times.
type fakeLimiter struct {
	mu       sync.Mutex
	tokens   map[string]int
	err      error
	refunded []string
	retry    time.Duration
}

func (l *fakeLimiter) Acquire(_ context.Context, types []string) (allowed, held []string, retry time.Duration, err error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.err != nil {
		return types, nil, 0, l.err
	}
	for _, t := range types {
		n, limited := l.tokens[t]
		switch {
		case !limited:
			allowed = append(allowed, t)
		case n > 0:
			l.tokens[t]--
			allowed, held = append(allowed, t), append(held, t)
		default:
			retry = l.retry
		}
	}
	return allowed, held, retry, nil
}

func (l *fakeLimiter) Refund(_ context.Context, types []string) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, t := range types {
		l.tokens[t]++
		l.refunded = append(l.refunded, t)
	}
	return nil
}

// A rate-limited type is not claimed once its tokens run out, while other
// types keep flowing; tokens taken for types that were not claimed are
// given back.
func TestRateLimitedTypesAreHeldBack(t *testing.T) {
	// noops first: each noop claim takes an email token it does not use,
	// which must be refunded, or the limit would shrink to nothing.
	queue := []jobs.Job{job(t, "noop"), job(t, "noop")}
	for range 5 {
		queue = append(queue, job(t, "email"))
	}
	store := newFakeStore(slices.Clone(queue)...) // the fake edits its slice in place
	lim := &fakeLimiter{tokens: map[string]int{"email": 2}, retry: 20 * time.Millisecond}
	cfg := testConfig()
	cfg.Concurrency = 1
	cfg.Limiter = lim
	p := New(store, cfg, quiet)
	p.Register("email", func(context.Context, jobs.Job) error { return nil })
	p.Register("noop", func(context.Context, jobs.Job) error { return nil })

	if err := runUntil(t, p, func() bool { return store.outcomes() == 4 }); err != nil {
		t.Fatal(err)
	}
	time.Sleep(100 * time.Millisecond) // a limited claim would complete in this time
	types := map[string]int{}
	for _, id := range store.completed {
		for _, j := range queue {
			if j.ID == id {
				types[j.Type]++
			}
		}
	}
	if types["email"] != 2 || types["noop"] != 2 {
		t.Fatalf("completed %v; want 2 email (the limit) and both noop", types)
	}
	if lim.tokens["email"] != 0 || len(lim.refunded) < 2 {
		t.Fatalf("email tokens left = %d, refunds = %v; the noop claims must refund their email tokens",
			lim.tokens["email"], lim.refunded)
	}
}

// Redis down: the limiter errors, and the pool claims without limits
// rather than stopping.
func TestRateLimiterFailureFailsOpen(t *testing.T) {
	store := newFakeStore(job(t, "email"))
	cfg := testConfig()
	cfg.Limiter = &fakeLimiter{err: errors.New("redis: connection refused")}
	p := New(store, cfg, quiet)
	p.Register("email", func(context.Context, jobs.Job) error { return nil })
	if err := runUntil(t, p, func() bool { return store.outcomes() == 1 }); err != nil {
		t.Fatal(err)
	}
}

// A wake-up makes an idle slot claim at once, instead of at its next poll.
func TestWakeCutsPollWaitShort(t *testing.T) {
	store := newFakeStore()
	cfg := testConfig()
	cfg.PollInterval, cfg.MaxPollInterval = 10*time.Second, 10*time.Second
	p := New(store, cfg, quiet)
	p.Register("noop", func(context.Context, jobs.Job) error { return nil })

	ctx, cancel := context.WithCancel(context.Background())
	errc := make(chan error, 1)
	go func() { errc <- p.Run(ctx) }()
	time.Sleep(50 * time.Millisecond) // both slots polled once and are now idle for 10s

	store.mu.Lock()
	store.queue = append(store.queue, job(t, "noop"))
	store.mu.Unlock()
	start := time.Now()
	p.Wake("other.type") // not ours: must not wake anyone
	p.Wake("noop")
	for store.outcomes() == 0 {
		if time.Since(start) > 2*time.Second {
			t.Fatal("job not claimed within 2s of a wake-up (poll interval 10s)")
		}
		time.Sleep(time.Millisecond)
	}
	t.Logf("claimed %s after wake-up", time.Since(start).Round(time.Millisecond))
	cancel()
	if err := <-errc; err != nil {
		t.Fatal(err)
	}
}

// A wake-up for a type this pool does not handle is ignored.
func TestWakeIgnoresForeignTypes(t *testing.T) {
	p := New(newFakeStore(), testConfig(), quiet)
	p.Register("noop", func(context.Context, jobs.Job) error { return nil })
	p.Wake("video.encode")
	if len(p.wake) != 0 {
		t.Fatal("foreign wake-up queued")
	}
	for range 10 {
		p.Wake("*")
	}
	if len(p.wake) != cap(p.wake) {
		t.Fatalf("%d wake tokens, want them capped at %d", len(p.wake), cap(p.wake))
	}
}

type recordingNotifier struct {
	mu    sync.Mutex
	types []string
}

func (n *recordingNotifier) Notify(_ context.Context, t string) {
	n.mu.Lock()
	n.types = append(n.types, t)
	n.mu.Unlock()
}

func (n *recordingNotifier) seen() []string {
	n.mu.Lock()
	defer n.mu.Unlock()
	return slices.Clone(n.types)
}

// A success that unblocks workflow dependents (Phase 9) wakes workers for
// their types at once; a success that unblocks nothing announces nothing.
func TestCompletionWakesReleasedDependents(t *testing.T) {
	parent, loner := job(t, "etl.extract"), job(t, "noop")
	store := newFakeStore(parent, loner)
	store.releases = map[uuid.UUID][]string{parent.ID: {"etl.transform", "etl.load"}}
	n := &recordingNotifier{}
	cfg := testConfig()
	cfg.Notifier = n
	p := New(store, cfg, quiet)
	p.Register("etl.extract", func(context.Context, jobs.Job) error { return nil })
	p.Register("noop", func(context.Context, jobs.Job) error { return nil })

	if err := runUntil(t, p, func() bool { return store.outcomes() == 2 }); err != nil {
		t.Fatal(err)
	}
	if got := n.seen(); !slices.Equal(got, []string{"etl.transform", "etl.load"}) {
		t.Errorf("notified %v, want exactly the released dependents' types", got)
	}
}
