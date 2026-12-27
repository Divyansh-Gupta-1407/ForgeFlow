package worker

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"

	"forgeflow/internal/jobs"
)

// The core promise: a job retried from the top does not repeat a step that
// already completed; it gets the recorded result back.
func TestStepRunsOnceAcrossTries(t *testing.T) {
	store := newFakeStore()
	j := job(t, "charge")
	var charges atomic.Int32
	charge := func(ctx context.Context) (string, error) {
		charges.Add(1)
		return "ch_123", nil
	}

	for try := 1; try <= 3; try++ {
		j.Attempt = try
		ctx := withExecution(context.Background(), store, j)
		got, err := Step(ctx, "charge", charge)
		if err != nil || got != "ch_123" {
			t.Fatalf("try %d: Step = %q, %v", try, got, err)
		}
	}
	if n := charges.Load(); n != 1 {
		t.Fatalf("charged %d times over 3 tries, want 1", n)
	}
}

// A failed step is not recorded, so the next try runs it again.
func TestFailedStepIsNotRecorded(t *testing.T) {
	store := newFakeStore()
	ctx := withExecution(context.Background(), store, job(t, "x"))
	calls := 0
	fn := func(context.Context) (int, error) {
		calls++
		if calls == 1 {
			return 0, errors.New("gateway timeout")
		}
		return 42, nil
	}
	if _, err := Step(ctx, "s", fn); err == nil || err.Error() != "gateway timeout" {
		t.Fatalf("first Step err = %v, want the step's own error", err)
	}
	if v, err := Step(ctx, "s", fn); err != nil || v != 42 {
		t.Fatalf("second Step = %d, %v; want 42", v, err)
	}
	if calls != 2 || store.stepSaves != 1 {
		t.Fatalf("calls = %d, saves = %d; want 2 and 1", calls, store.stepSaves)
	}
}

// Two tries ran the step concurrently (a zombie and its successor). The one
// that recorded first wins, and the other proceeds with the winner's result,
// so the job's later steps all see one consistent value.
func TestStepFirstWriterWins(t *testing.T) {
	store := newFakeStore()
	j := job(t, "x")
	store.steps[j.ID.String()+"/charge"] = json.RawMessage(`"ch_from_other_try"`)
	// Simulate the race: our LoadStep missed the record, the other try wrote
	// it while our fn ran.
	racing := &racingStore{fakeStore: store}
	ctx := withExecution(context.Background(), racing, j)
	got, err := Step(ctx, "charge", func(context.Context) (string, error) { return "ch_ours", nil })
	if err != nil || got != "ch_from_other_try" {
		t.Fatalf("Step = %q, %v; want the first writer's result", got, err)
	}
}

type racingStore struct{ *fakeStore }

func (r *racingStore) LoadStep(context.Context, uuid.UUID, string) (json.RawMessage, bool, error) {
	return nil, false, nil
}

// The side effect happened, then the job's context was cancelled (timeout,
// lost lease, shutdown). The record must still be written: dropping it
// would only make the next try repeat the effect.
func TestStepRecordedAfterContextCancelled(t *testing.T) {
	store := newFakeStore()
	parent, cancel := context.WithCancel(context.Background())
	ctx := withExecution(parent, store, job(t, "x"))
	_, err := Step(ctx, "s", func(context.Context) (bool, error) {
		cancel() // e.g. the job timed out just as the effect completed
		return true, nil
	})
	if err != nil {
		t.Fatalf("Step: %v", err)
	}
	if store.stepSaves != 1 {
		t.Fatal("step was not recorded after cancellation")
	}
}

// Outside a pool, Step just calls fn, so handlers stay unit-testable.
func TestStepWithoutPool(t *testing.T) {
	v, err := Step(context.Background(), "s", func(context.Context) (int, error) { return 7, nil })
	if err != nil || v != 7 {
		t.Fatalf("Step = %d, %v", v, err)
	}
}

func TestStepRejectsBadInput(t *testing.T) {
	ctx := withExecution(context.Background(), newFakeStore(), job(t, "x"))
	if _, err := Step(ctx, "", func(context.Context) (int, error) { return 1, nil }); !IsPermanent(err) {
		t.Errorf("empty name: err = %v, want permanent", err)
	}
	_, err := Step(ctx, "ch", func(context.Context) (chan int, error) { return make(chan int), nil })
	if !IsPermanent(err) {
		t.Errorf("unencodable result: err = %v, want permanent", err)
	}
}

func TestIdempotencyKey(t *testing.T) {
	a, b := job(t, "x"), job(t, "x")
	k := IdempotencyKey(a, "charge")
	if k != "forgeflow:"+a.ID.String()+":charge" {
		t.Errorf("key = %q", k)
	}
	a.Attempt = 7 // same job, later try: same key
	if IdempotencyKey(a, "charge") != k {
		t.Error("key changed between tries of the same job")
	}
	if IdempotencyKey(b, "charge") == k || IdempotencyKey(a, "refund") == k {
		t.Error("key collides across jobs or steps")
	}
}

// Handlers running inside the pool get a context that Step can use.
func TestPoolProvidesStepContext(t *testing.T) {
	j := job(t, "steps")
	store := newFakeStore(j)
	p := New(store, testConfig(), quiet)
	p.Register("steps", func(ctx context.Context, _ jobs.Job) error {
		_, err := Step(ctx, "one", func(context.Context) (int, error) { return 1, nil })
		return err
	})
	if err := runUntil(t, p, func() bool { return store.outcomes() == 1 }); err != nil {
		t.Fatal(err)
	}
	if _, ok := store.steps[j.ID.String()+"/one"]; !ok {
		t.Fatal("step was not recorded through the pool")
	}
}

// A finished job whose Complete hits transient errors is not abandoned: the
// write is retried, and the lease keeps being renewed meanwhile so the job
// is not recovered and re-run while we retry.
func TestOutcomeWriteIsRetried(t *testing.T) {
	j := job(t, "ok")
	store := newFakeStore(j)
	store.completeErrs = 3 // retried after 100, 200, 400ms
	cfg := fastLeases()
	cfg.LeaseDuration = 2 * time.Second // retry window = one lease length
	p := New(store, cfg, quiet)
	p.Register("ok", func(context.Context, jobs.Job) error { return nil })

	if err := runUntil(t, p, func() bool { return store.outcomes() == 1 }); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(store.completed, []uuid.UUID{j.ID}) || store.completeCalls != 4 {
		t.Fatalf("completed = %v after %d calls; want the job after 4", store.completed, store.completeCalls)
	}
	// ~700ms of retrying at 20ms heartbeats: renewals continued after the
	// handler returned.
	if n := len(store.renewals[j.ID]); n < 10 {
		t.Errorf("lease renewed %d times while retrying, want >= 10", n)
	}
}

// Retries are bounded: if the write keeps failing, the pool gives up after
// about one lease length and leaves the job to recovery.
func TestOutcomeWriteGivesUp(t *testing.T) {
	j := job(t, "ok")
	store := newFakeStore(j)
	store.completeErrs = 1 << 30
	cfg := fastLeases()
	cfg.LeaseDuration = 400 * time.Millisecond
	p := New(store, cfg, quiet)
	p.Register("ok", func(context.Context, jobs.Job) error { return nil })

	start := time.Now()
	calls := func() int { store.mu.Lock(); defer store.mu.Unlock(); return store.completeCalls }
	// 100+200 ms of delays fit in 400ms; the next 400ms delay does not.
	if err := runUntil(t, p, func() bool { return calls() >= 3 && time.Since(start) > 800*time.Millisecond }); err != nil {
		t.Fatal(err)
	}
	if n := calls(); n != 3 {
		t.Errorf("Complete called %d times, want 3 before giving up", n)
	}
}

// Fencing rejections are final: retrying cannot make the job ours again.
func TestOutcomeWriteNotRetriedWhenFenced(t *testing.T) {
	j := job(t, "ok")
	store := &fencedStore{fakeStore: newFakeStore(j)}
	p := New(store, testConfig(), quiet)
	p.Register("ok", func(context.Context, jobs.Job) error { return nil })
	if err := runUntil(t, p, func() bool { return store.calls.Load() == 1 }); err != nil {
		t.Fatal(err)
	}
	time.Sleep(300 * time.Millisecond)
	if n := store.calls.Load(); n != 1 {
		t.Fatalf("Complete called %d times after ErrNotOwner, want 1", n)
	}
}

type fencedStore struct {
	*fakeStore
	calls atomic.Int32
}

func (f *fencedStore) Complete(context.Context, jobs.LeaseHold, string) ([]string, error) {
	f.calls.Add(1)
	return nil, jobs.ErrNotOwner
}
