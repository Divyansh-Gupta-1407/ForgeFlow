package worker

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"forgeflow/internal/jobs"
)

// recordingObserver records what the pool reports, for metrics tests.
type recordingObserver struct {
	mu          sync.Mutex
	started     int
	busy, peak  int
	waits       []time.Duration
	outcomes    map[string]Outcome // job type -> outcome
	handlerOK   map[string]bool
	claimErrors int
	limited     []string
}

func newRecordingObserver() *recordingObserver {
	return &recordingObserver{outcomes: map[string]Outcome{}, handlerOK: map[string]bool{}}
}

func (o *recordingObserver) JobStarted(_ string, wait time.Duration) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.started++
	o.busy++
	o.peak = max(o.peak, o.busy)
	o.waits = append(o.waits, wait)
}

func (o *recordingObserver) JobFinished(t string, ok bool, _ time.Duration, out Outcome) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.busy--
	o.outcomes[t], o.handlerOK[t] = out, ok
}

func (o *recordingObserver) ClaimFailed() {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.claimErrors++
}

func (o *recordingObserver) RateLimited(t string) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.limited = append(o.limited, t)
}

func (o *recordingObserver) finished() int {
	o.mu.Lock()
	defer o.mu.Unlock()
	return len(o.outcomes)
}

// Every execution is reported exactly once, with what was recorded, and
// busy slots return to zero.
func TestObserverReportsEveryOutcome(t *testing.T) {
	ok, retry, dead := job(t, "ok"), job(t, "flaky"), job(t, "bad")
	ok.QueueWait = 3 * time.Second
	store := newFakeStore(ok, retry, dead)
	store.retryable = true
	store.claimErrs = 1
	obs := newRecordingObserver()
	cfg := testConfig()
	cfg.Observer = obs
	p := New(store, cfg, quiet)
	p.Register("ok", func(context.Context, jobs.Job) error { return nil })
	p.Register("flaky", func(context.Context, jobs.Job) error { return errors.New("timeout talking to smtp") })
	p.Register("bad", func(context.Context, jobs.Job) error { return Permanent(errors.New("invalid address")) })

	if err := runUntil(t, p, func() bool { return obs.finished() == 3 }); err != nil {
		t.Fatal(err)
	}
	want := map[string]Outcome{"ok": OutcomeSucceeded, "flaky": OutcomeRetry, "bad": OutcomeDeadLettered}
	for typ, o := range want {
		if obs.outcomes[typ] != o {
			t.Errorf("%s: outcome %q, want %q", typ, obs.outcomes[typ], o)
		}
	}
	if !obs.handlerOK["ok"] || obs.handlerOK["flaky"] || obs.handlerOK["bad"] {
		t.Errorf("handler results = %v", obs.handlerOK)
	}
	if obs.started != 3 || obs.busy != 0 || obs.peak > cfg.Concurrency {
		t.Errorf("started %d, busy at end %d, peak %d (concurrency %d)", obs.started, obs.busy, obs.peak, cfg.Concurrency)
	}
	if obs.claimErrors != 1 {
		t.Errorf("claim errors = %d, want 1", obs.claimErrors)
	}
	found := false
	for _, w := range obs.waits {
		found = found || w == 3*time.Second
	}
	if !found {
		t.Errorf("queue waits %v do not include the claim's 3s", obs.waits)
	}
}

// The outcomes where nothing (or not ours) is recorded are reported too:
// they are the ones an operator most needs to see.
func TestObserverReportsAbnormalOutcomes(t *testing.T) {
	run := func(t *testing.T, store Store, cfg Config, handler Handler, stopEarly bool) Outcome {
		t.Helper()
		obs := newRecordingObserver()
		cfg.Observer = obs
		p := New(store, cfg, quiet)
		started := make(chan struct{}, 1)
		p.Register("x", func(ctx context.Context, j jobs.Job) error {
			started <- struct{}{}
			return handler(ctx, j)
		})
		ctx, cancel := context.WithCancel(context.Background())
		errc := make(chan error, 1)
		go func() { errc <- p.Run(ctx) }()
		<-started
		if stopEarly {
			cancel()
		}
		deadline := time.Now().Add(3 * time.Second)
		for obs.finished() == 0 && time.Now().Before(deadline) {
			time.Sleep(2 * time.Millisecond)
		}
		cancel()
		if err := <-errc; err != nil {
			t.Fatal(err)
		}
		return obs.outcomes["x"]
	}
	waitCtx := func(ctx context.Context, _ jobs.Job) error { <-ctx.Done(); return ctx.Err() }

	t.Run("fenced", func(t *testing.T) {
		store := &fencedStore{fakeStore: newFakeStore(job(t, "x"))}
		if o := run(t, store, testConfig(), func(context.Context, jobs.Job) error { return nil }, false); o != OutcomeFenced {
			t.Errorf("outcome %q, want fenced", o)
		}
	})
	t.Run("released on shutdown", func(t *testing.T) {
		cfg := testConfig()
		cfg.DrainTimeout = 30 * time.Millisecond
		if o := run(t, newFakeStore(job(t, "x")), cfg, waitCtx, true); o != OutcomeReleased {
			t.Errorf("outcome %q, want released", o)
		}
	})
	t.Run("lease lost", func(t *testing.T) {
		store := newFakeStore(job(t, "x"))
		store.rejectAll = true
		if o := run(t, store, fastLeases(), waitCtx, false); o != OutcomeLeaseLost {
			t.Errorf("outcome %q, want lease_lost", o)
		}
	})
	t.Run("unrecorded", func(t *testing.T) {
		store := newFakeStore(job(t, "x"))
		store.completeErrs = 1000 // the database never accepts the result
		cfg := testConfig()
		cfg.LeaseDuration = 300 * time.Millisecond // bounds the outcome-write retries
		cfg.HeartbeatInterval = 100 * time.Millisecond
		if o := run(t, store, cfg, func(context.Context, jobs.Job) error { return nil }, false); o != OutcomeUnrecorded {
			t.Errorf("outcome %q, want unrecorded", o)
		}
	})
}
