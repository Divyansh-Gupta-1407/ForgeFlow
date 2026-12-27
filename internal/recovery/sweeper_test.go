package recovery

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"

	"forgeflow/internal/jobs"
)

var quiet = slog.New(slog.NewTextHandler(io.Discard, nil))

// fakeStore hands out `expired` jobs in batches, like the real query.
type fakeStore struct {
	mu        sync.Mutex
	expired   int
	failNext  bool
	calls     int
	deadCalls int
	due       int // retries waiting for promotion
	promoted  int
}

func (f *fakeStore) PromoteDueRetries(_ context.Context, limit int) (int, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	n := min(limit, f.due)
	f.due -= n
	f.promoted += n
	return n, nil
}

func (f *fakeStore) RecoverExpiredLeases(_ context.Context, limit int, _ jobs.Backoff) ([]jobs.RecoveredJob, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	if f.failNext {
		f.failNext = false
		return nil, errors.New("connection refused")
	}
	n := min(limit, f.expired)
	f.expired -= n
	out := make([]jobs.RecoveredJob, n)
	for i := range out {
		out[i] = jobs.RecoveredJob{ID: uuid.Must(uuid.NewV7()), WorkerID: "w-dead", Attempt: 1, LeaseExpiredAt: time.Now()}
	}
	return out, nil
}

func (f *fakeStore) MarkDeadWorkers(context.Context, time.Duration) ([]string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.deadCalls++
	return []string{"w-dead"}, nil
}

// A mass failure is drained within one sweep, in bounded batches.
func TestSweepDrainsInBatches(t *testing.T) {
	store := &fakeStore{expired: 250}
	s := New(store, Config{Interval: time.Hour, BatchSize: 100}, quiet)
	if got := s.SweepOnce(context.Background()); got != 250 {
		t.Errorf("recovered %d, want 250", got)
	}
	if store.calls != 3 {
		t.Errorf("store calls = %d, want 3 batches (100+100+50)", store.calls)
	}
	if store.deadCalls != 1 {
		t.Errorf("MarkDeadWorkers calls = %d, want 1", store.deadCalls)
	}
}

// A failed sweep is logged and retried next interval; it must not kill the
// sweeper goroutine.
func TestSweeperSurvivesErrorsAndKeepsRunning(t *testing.T) {
	store := &fakeStore{expired: 5, failNext: true}
	s := New(store, Config{Interval: 10 * time.Millisecond, BatchSize: 100}, quiet)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { s.Run(ctx); close(done) }()

	deadline := time.Now().Add(2 * time.Second)
	for {
		store.mu.Lock()
		left := store.expired
		store.mu.Unlock()
		if left == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("sweeper did not recover after an error")
		}
		time.Sleep(5 * time.Millisecond)
	}
	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("Run did not return after cancellation")
	}
}

// Promotion runs on its own, shorter interval, and drains in batches.
func TestPromotesDueRetriesOnItsOwnInterval(t *testing.T) {
	store := &fakeStore{}
	s := New(store, Config{Interval: time.Hour, PromoteInterval: 10 * time.Millisecond, BatchSize: 100}, quiet)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { s.Run(ctx); close(done) }()

	time.Sleep(30 * time.Millisecond)
	store.mu.Lock()
	store.due = 250 // retries become due after the first round
	store.mu.Unlock()
	deadline := time.Now().Add(2 * time.Second)
	for {
		store.mu.Lock()
		p := store.promoted
		store.mu.Unlock()
		if p == 250 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("promoted %d of 250; the hourly sweep interval must not gate promotion", p)
		}
		time.Sleep(5 * time.Millisecond)
	}
	cancel()
	<-done
}

type fakeLeader struct{ v atomic.Bool }

func (l *fakeLeader) IsLeader() bool { return l.v.Load() }

type fakeNotifier struct{ types chan string }

func (n *fakeNotifier) Notify(_ context.Context, t string) { n.types <- t }

// Only the leader runs maintenance; followers skip their ticks entirely, so
// N workers cost one set of maintenance queries instead of N.
func TestOnlyLeaderSweeps(t *testing.T) {
	store := &fakeStore{expired: 3, due: 2}
	leader := &fakeLeader{}
	s := New(store, Config{Interval: 10 * time.Millisecond, PromoteInterval: 10 * time.Millisecond,
		WorkerStaleAfter: time.Minute, Leader: leader}, quiet)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { s.Run(ctx); close(done) }()

	time.Sleep(100 * time.Millisecond)
	store.mu.Lock()
	calls := store.calls + store.deadCalls + store.promoted
	store.mu.Unlock()
	if calls != 0 {
		t.Fatalf("follower made %d maintenance calls, want 0", calls)
	}

	leader.v.Store(true) // elected
	deadline := time.Now().Add(2 * time.Second)
	for {
		store.mu.Lock()
		ok := store.expired == 0 && store.promoted == 2
		store.mu.Unlock()
		if ok {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("leader did not sweep and promote")
		}
		time.Sleep(5 * time.Millisecond)
	}
	cancel()
	<-done
}

// Promoted retries are pending now: wake the workers.
func TestPromotionWakesWorkers(t *testing.T) {
	store := &fakeStore{due: 3}
	n := &fakeNotifier{types: make(chan string, 10)}
	s := New(store, Config{Interval: time.Minute, WorkerStaleAfter: time.Minute, Notifier: n}, quiet)
	if got := s.PromoteOnce(context.Background()); got != 3 {
		t.Fatalf("promoted %d", got)
	}
	select {
	case typ := <-n.types:
		if typ != "*" {
			t.Fatalf("notified %q, want *", typ)
		}
	default:
		t.Fatal("no wake-up after promoting retries")
	}
	// Nothing promoted: no wake-up.
	s.PromoteOnce(context.Background())
	if len(n.types) != 0 {
		t.Fatal("wake-up sent although nothing was promoted")
	}
}
