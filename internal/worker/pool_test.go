package worker

import (
	"context"
	"errors"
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

// fakeStore is an in-memory queue that records every outcome.
type fakeStore struct {
	mu        sync.Mutex
	queue     []jobs.Job
	claimErrs int // fail this many Claim calls first
	sawTypes  []string
	sawPolicy scheduler.Policy
	completed []uuid.UUID
	failed    map[uuid.UUID]string
	released  []uuid.UUID
}

func newFakeStore(js ...jobs.Job) *fakeStore {
	return &fakeStore{queue: js, failed: map[uuid.UUID]string{}}
}

func (f *fakeStore) Claim(_ context.Context, _ string, types []string, policy scheduler.Policy) (jobs.Job, bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.sawTypes = types
	f.sawPolicy = policy
	if f.claimErrs > 0 {
		f.claimErrs--
		return jobs.Job{}, false, errors.New("connection reset")
	}
	for i, j := range f.queue {
		if slices.Contains(types, j.Type) {
			f.queue = slices.Delete(f.queue, i, i+1)
			return j, true, nil
		}
	}
	return jobs.Job{}, false, nil
}

func (f *fakeStore) Complete(_ context.Context, id uuid.UUID, _ string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.completed = append(f.completed, id)
	return nil
}

func (f *fakeStore) Fail(_ context.Context, id uuid.UUID, _, reason string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.failed[id] = reason
	return nil
}

func (f *fakeStore) Release(_ context.Context, id uuid.UUID, _ string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.released = append(f.released, id)
	return nil
}

// finished reports how many jobs have reached any final outcome.
func (f *fakeStore) finished() int {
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

	if err := runUntil(t, p, func() bool { return store.finished() == 4 }); err != nil {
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

	if err := runUntil(t, p, func() bool { return store.finished() == 1 }); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(store.sawTypes, []string{"email.send", "sms.send"}) {
		t.Errorf("claimed types = %v", store.sawTypes)
	}
	if store.sawPolicy != testConfig().Policy {
		t.Errorf("claimed with policy %v, want the configured %v", store.sawPolicy, testConfig().Policy)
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
	if err := runUntil(t, p, func() bool { return store.finished() == 12 }); err != nil {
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

	if err := runUntil(t, p, func() bool { return store.finished() == 1 }); err != nil {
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
