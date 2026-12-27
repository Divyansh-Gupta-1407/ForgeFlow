package worker

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/google/uuid"

	"forgeflow/internal/jobs"
)

// fastLeases makes leases expire in milliseconds so lease behaviour can be
// tested quickly.
func fastLeases() Config {
	cfg := testConfig()
	cfg.LeaseDuration = 120 * time.Millisecond
	cfg.HeartbeatInterval = 20 * time.Millisecond
	cfg.JobTimeout = 5 * time.Second
	return cfg
}

// A job that runs for several lease lengths stays owned, because heartbeats
// keep renewing it, and completes normally.
func TestHeartbeatsKeepLongJobOwned(t *testing.T) {
	j := job(t, "long")
	store := newFakeStore(j)
	p := New(store, fastLeases(), quiet)
	p.Register("long", func(ctx context.Context, _ jobs.Job) error {
		select {
		case <-time.After(500 * time.Millisecond): // > 4 leases
			return nil
		case <-ctx.Done():
			return context.Cause(ctx)
		}
	})

	if err := runUntil(t, p, func() bool { return store.outcomes() == 1 }); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(store.completed, []uuid.UUID{j.ID}) {
		t.Fatalf("completed = %v, want the job", store.completed)
	}
	if n := len(store.renewals[j.ID]); n < 10 {
		t.Errorf("renewed %d times in 500ms at 20ms intervals, want >= 10", n)
	}
}

// The database rejects our renewal: recovery has requeued the job and it may
// already be running elsewhere. The handler must be cancelled with
// ErrLeaseLost, and the pool must record NOTHING for the job.
func TestRejectedRenewalCancelsJobAndRecordsNothing(t *testing.T) {
	j := job(t, "long")
	store := newFakeStore(j)
	store.rejectAll = true
	p := New(store, fastLeases(), quiet)

	cause := make(chan error, 1)
	p.Register("long", func(ctx context.Context, _ jobs.Job) error {
		<-ctx.Done()
		cause <- context.Cause(ctx)
		return ctx.Err()
	})

	ctx, cancel := context.WithCancel(context.Background())
	errc := make(chan error, 1)
	go func() { errc <- p.Run(ctx) }()
	var got error
	select {
	case got = <-cause:
	case <-time.After(2 * time.Second):
		t.Fatal("handler was not cancelled after its renewal was rejected")
	}
	cancel()
	if err := <-errc; err != nil {
		t.Fatal(err)
	}

	if !errors.Is(got, ErrLeaseLost) {
		t.Errorf("cancellation cause = %v, want ErrLeaseLost", got)
	}
	if store.outcomes() != 0 {
		t.Errorf("recorded completed=%v failed=%v released=%v for a job we no longer own",
			store.completed, store.failed, store.released)
	}
}

// The database is unreachable, so renewals error out. After one lease
// length (counted from when the claim was sent) the worker must give up the
// job on its own: self-fencing.
func TestSelfFencingWhenDatabaseUnreachable(t *testing.T) {
	j := job(t, "long")
	store := newFakeStore(j)
	store.renewErr = errors.New("dial tcp: connection refused")
	cfg := fastLeases()
	p := New(store, cfg, quiet)

	type result struct {
		cause   error
		elapsed time.Duration
	}
	res := make(chan result, 1)
	p.Register("long", func(ctx context.Context, _ jobs.Job) error {
		start := time.Now()
		<-ctx.Done()
		res <- result{context.Cause(ctx), time.Since(start)}
		return ctx.Err()
	})

	ctx, cancel := context.WithCancel(context.Background())
	errc := make(chan error, 1)
	go func() { errc <- p.Run(ctx) }()
	var r result
	select {
	case r = <-res:
	case <-time.After(2 * time.Second):
		t.Fatal("job was not self-fenced")
	}
	cancel()
	<-errc

	if !errors.Is(r.cause, ErrLeaseLost) {
		t.Errorf("cause = %v, want ErrLeaseLost", r.cause)
	}
	// Must stop no later than the lease (plus scheduling slack), and not
	// absurdly early.
	if r.elapsed > cfg.LeaseDuration+50*time.Millisecond || r.elapsed < cfg.LeaseDuration/2 {
		t.Errorf("self-fenced after %v, want about %v", r.elapsed, cfg.LeaseDuration)
	}
	if store.outcomes() != 0 {
		t.Error("self-fenced job must not record an outcome")
	}
}

// A handler that ignores cancellation past its timeout must stop being
// renewed, so its lease lapses and recovery can hand the job to a healthy
// worker. Otherwise one stuck goroutine would hold the job forever.
func TestStuckHandlerIsNotRenewedPastTimeout(t *testing.T) {
	j := job(t, "stuck")
	store := newFakeStore(j)
	cfg := fastLeases()
	cfg.JobTimeout = 60 * time.Millisecond
	p := New(store, cfg, quiet)
	release := make(chan struct{})
	p.Register("stuck", func(context.Context, jobs.Job) error {
		<-release // ignores ctx entirely
		return nil
	})

	ctx, cancel := context.WithCancel(context.Background())
	errc := make(chan error, 1)
	go func() { errc <- p.Run(ctx) }()
	time.Sleep(400 * time.Millisecond) // several leases
	store.mu.Lock()
	renewals := slices.Clone(store.renewals[j.ID])
	store.mu.Unlock()
	close(release)
	cancel()
	<-errc

	if len(renewals) == 0 {
		t.Fatal("job was never renewed, even before its timeout")
	}
	if last := renewals[len(renewals)-1]; last.Sub(renewals[0]) > cfg.JobTimeout+cfg.HeartbeatInterval {
		t.Errorf("still renewing %v after the first renewal; renewals must stop once the job times out",
			last.Sub(renewals[0]))
	}
}

func TestRegistersAndDeregisters(t *testing.T) {
	store := newFakeStore()
	p := New(store, fastLeases(), quiet)
	p.Register("b", func(context.Context, jobs.Job) error { return nil })
	p.Register("a", func(context.Context, jobs.Job) error { return nil })

	if err := runUntil(t, p, func() bool {
		store.mu.Lock()
		defer store.mu.Unlock()
		return store.touches >= 2
	}); err != nil {
		t.Fatal(err)
	}
	w := store.registered
	if w == nil || w.ID != "test-worker" || w.Concurrency != 2 || !slices.Equal(w.JobTypes, []string{"a", "b"}) || w.PID == 0 {
		t.Errorf("registered = %+v", w)
	}
	if !store.deregistered {
		t.Error("worker not deregistered on shutdown")
	}
}

func TestRunRejectsUnsafeLeaseTiming(t *testing.T) {
	cfg := testConfig()
	cfg.LeaseDuration = cfg.HeartbeatInterval // one missed beat would lose every job
	p := New(newFakeStore(), cfg, quiet)
	p.Register("x", func(context.Context, jobs.Job) error { return nil })
	if err := p.Run(context.Background()); err == nil {
		t.Error("expected error for lease < 2 × heartbeat")
	}
}
