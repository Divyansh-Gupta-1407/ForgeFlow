package storage

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"testing"

	"github.com/google/uuid"

	"forgeflow/internal/jobs"
)

func keyedJob(t *testing.T, key, payload string, priority int) jobs.Job {
	t.Helper()
	j, err := jobs.New("noop", json.RawMessage(payload), priority)
	if err != nil {
		t.Fatal(err)
	}
	if err := j.SetIdempotencyKey(key); err != nil {
		t.Fatal(err)
	}
	return j
}

func countJobs(t *testing.T, store *JobStore) int {
	t.Helper()
	var n int
	if err := store.pool.QueryRow(context.Background(), "SELECT count(*) FROM jobs").Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func TestCreateWithIdempotencyKey(t *testing.T) {
	store := NewJobStore(migratedDB(t))
	ctx := context.Background()

	first, err := store.Create(ctx, keyedJob(t, "order-42", `{"to":"a@b.c","n":1}`, 5))
	if err != nil {
		t.Fatal(err)
	}
	if first.IdempotencyKey == nil || *first.IdempotencyKey != "order-42" {
		t.Fatalf("stored key = %v", first.IdempotencyKey)
	}

	// The retry: same request, re-serialized with other whitespace and key
	// order (jsonb equality ignores both). Returns the original.
	retry := keyedJob(t, "order-42", `{ "n": 1, "to": "a@b.c" }`, 5)
	got, err := store.Create(ctx, retry)
	if err != nil {
		t.Fatalf("retry: %v", err)
	}
	if got.ID != first.ID || got.ID == retry.ID {
		t.Fatalf("retry returned %s, want the original %s", got.ID, first.ID)
	}

	// Same key, different request: refused, nothing created.
	for name, j := range map[string]jobs.Job{
		"payload":  keyedJob(t, "order-42", `{"to":"other@b.c","n":1}`, 5),
		"priority": keyedJob(t, "order-42", `{"to":"a@b.c","n":1}`, 9),
	} {
		if _, err := store.Create(ctx, j); !errors.Is(err, jobs.ErrIdempotencyConflict) {
			t.Errorf("different %s: err = %v, want ErrIdempotencyConflict", name, err)
		}
	}

	// Jobs without a key never collide with each other.
	for range 2 {
		j, _ := jobs.New("noop", nil, 5)
		if _, err := store.Create(ctx, j); err != nil {
			t.Fatal(err)
		}
	}
	if n := countJobs(t, store); n != 3 {
		t.Fatalf("%d jobs, want 3", n)
	}
}

// The case idempotency exists for: many copies of one request arriving at
// once (a client retrying aggressively, or several API replicas receiving
// the same retried request). Exactly one job may be created, and every
// caller must get that job back, not an error.
func TestCreateWithIdempotencyKeyConcurrently(t *testing.T) {
	store := NewJobStore(migratedDB(t))
	const n = 50
	ids := make([]uuid.UUID, n)
	errs := make([]error, n)
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := range n {
		wg.Add(1)
		go func() {
			defer wg.Done()
			j := keyedJob(t, "same-key", `{"x":1}`, 5)
			<-start
			got, err := store.Create(context.Background(), j)
			ids[i], errs[i] = got.ID, err
		}()
	}
	close(start)
	wg.Wait()

	for i := range n {
		if errs[i] != nil {
			t.Fatalf("request %d: %v", i, errs[i])
		}
		if ids[i] != ids[0] {
			t.Fatalf("request %d got job %s, request 0 got %s", i, ids[i], ids[0])
		}
	}
	if c := countJobs(t, store); c != 1 {
		t.Fatalf("%d jobs created from %d identical requests, want 1", c, n)
	}
}

// Worker writes are retried when the reply is lost, so repeating a
// transition that already happened must report success (with the same
// outcome) rather than ErrNotOwner. Fencing must still hold.
func TestTransitionsAreIdempotent(t *testing.T) {
	store := NewJobStore(migratedDB(t))
	ctx := context.Background()
	createJobs(t, store, "noop", 3)

	a := claimOne(t, store)
	for i := range 2 {
		if err := completeErr(store.Complete(ctx, holdOf(a), "w1")); err != nil {
			t.Fatalf("complete #%d: %v", i+1, err)
		}
	}

	b := claimOne(t, store)
	f := jobs.Failure{Reason: "smtp timeout"}
	out1, err1 := store.Fail(ctx, holdOf(b), "w1", f, testBackoff)
	out2, err2 := store.Fail(ctx, holdOf(b), "w1", f, testBackoff)
	if err1 != nil || err2 != nil {
		t.Fatalf("fail twice: %v, %v", err1, err2)
	}
	if out2.FailureCount != 1 || out1.Status != out2.Status || !out1.RunAfter.Equal(*out2.RunAfter) {
		t.Fatalf("repeated Fail changed the outcome: %+v then %+v", out1, out2)
	}

	c := claimOne(t, store)
	for i := range 2 {
		if err := store.Release(ctx, holdOf(c), "w1"); err != nil {
			t.Fatalf("release #%d: %v", i+1, err)
		}
	}

	// Fencing intact: once the job has moved on to a newer attempt, the old
	// attempt's repeated write is refused, and so is a transition to a
	// different outcome than the one that happened.
	c2 := claimOne(t, store)
	if c2.ID != c.ID || c2.Attempt != c.Attempt+1 {
		t.Fatalf("expected to re-claim the released job, got %s attempt %d", c2.ID, c2.Attempt)
	}
	if err := store.Release(ctx, holdOf(c), "w1"); !errors.Is(err, jobs.ErrNotOwner) {
		t.Errorf("stale release after re-claim: err = %v, want ErrNotOwner", err)
	}
	if err := failErr(store.Fail(ctx, holdOf(a), "w1", f, testBackoff)); !errors.Is(err, jobs.ErrNotOwner) {
		t.Errorf("fail after complete: err = %v, want ErrNotOwner", err)
	}
	if got, _ := store.Get(ctx, b.ID); got.FailureCount != 1 {
		t.Errorf("failure counted %d times, want once", got.FailureCount)
	}
}

func TestStepsFirstWriterWins(t *testing.T) {
	store := NewJobStore(migratedDB(t))
	ctx := context.Background()
	id := createJobs(t, store, "noop", 1)[0]

	if _, found, err := store.LoadStep(ctx, id, "charge"); err != nil || found {
		t.Fatalf("LoadStep before save: found=%v err=%v", found, err)
	}
	got, err := store.SaveStep(ctx, id, 1, "charge", json.RawMessage(`{"charge_id":"ch_1"}`))
	if err != nil || string(got) != `{"charge_id": "ch_1"}` {
		t.Fatalf("first save = %s, %v", got, err)
	}
	// A second try (e.g. a zombie finishing late) records a different
	// result: the first one stands, and is what the caller gets back.
	got, err = store.SaveStep(ctx, id, 2, "charge", json.RawMessage(`{"charge_id":"ch_2"}`))
	if err != nil || string(got) != `{"charge_id": "ch_1"}` {
		t.Fatalf("second save = %s, %v; want the first result", got, err)
	}
	r, found, err := store.LoadStep(ctx, id, "charge")
	if err != nil || !found || string(r) != `{"charge_id": "ch_1"}` {
		t.Fatalf("LoadStep = %s, %v, %v", r, found, err)
	}

	// Steps belong to a job: unknown jobs are rejected by the foreign key.
	if _, err := store.SaveStep(ctx, uuid.Must(uuid.NewV7()), 1, "charge", json.RawMessage(`1`)); err == nil {
		t.Error("SaveStep for a nonexistent job succeeded")
	}
}

// A job replayed from the dead-letter queue keeps its completed steps: the
// operator fixed whatever broke step 3, and steps 1-2 (the card charge)
// must not run again.
func TestStepsSurviveReplay(t *testing.T) {
	store := NewJobStore(migratedDB(t))
	ctx := context.Background()
	id := createWithBudget(t, store, 1)
	j := claimOne(t, store)
	if _, err := store.SaveStep(ctx, id, j.Attempt, "charge", json.RawMessage(`"ch_1"`)); err != nil {
		t.Fatal(err)
	}
	if err := failErr(store.Fail(ctx, holdOf(j), "w1", jobs.Failure{Reason: "receipt failed"}, testBackoff)); err != nil {
		t.Fatal(err)
	}
	if _, err := store.RequeueFailed(ctx, id); err != nil {
		t.Fatal(err)
	}
	if _, found, _ := store.LoadStep(ctx, id, "charge"); !found {
		t.Fatal("replay discarded the job's completed steps")
	}
}
