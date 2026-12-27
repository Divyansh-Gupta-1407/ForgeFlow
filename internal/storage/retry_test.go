package storage

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"forgeflow/internal/jobs"
)

// claimOne claims the next noop job as worker w1, failing the test if none.
func claimOne(t *testing.T, store *JobStore) jobs.Job {
	t.Helper()
	j, ok, err := store.Claim(context.Background(), claimReq("w1", []string{"noop"}, fifo))
	if err != nil || !ok {
		t.Fatalf("claim: ok=%v err=%v", ok, err)
	}
	return j
}

func createWithBudget(t *testing.T, store *JobStore, maxAttempts int) uuid.UUID {
	t.Helper()
	j, _ := jobs.New("noop", nil, jobs.DefaultPriority)
	if err := j.SetMaxAttempts(maxAttempts); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Create(context.Background(), j); err != nil {
		t.Fatal(err)
	}
	return j.ID
}

// dbNow reads the database clock: run_after is computed on it, so bounds
// must be checked against it, not against this machine's clock.
func dbNow(t *testing.T, pool *pgxpool.Pool) time.Time {
	t.Helper()
	var now time.Time
	if err := pool.QueryRow(context.Background(), "SELECT now()").Scan(&now); err != nil {
		t.Fatal(err)
	}
	return now
}

// A job with max_attempts=3 fails transiently three times: retrying with a
// growing backoff after failures 1 and 2, then the dead-letter queue.
func TestTransientFailuresRetryWithBackoffThenDeadLetter(t *testing.T) {
	pool := migratedDB(t)
	store := NewJobStore(pool)
	ctx := context.Background()
	id := createWithBudget(t, store, 3)

	for n := 1; n <= 3; n++ {
		j := claimOne(t, store)
		before := dbNow(t, pool)
		out, err := store.Fail(ctx, holdOf(j), "w1", jobs.Failure{Reason: "503 from upstream"}, testBackoff)
		if err != nil {
			t.Fatalf("failure %d: %v", n, err)
		}
		if out.FailureCount != n || out.MaxAttempts != 3 {
			t.Errorf("failure %d: outcome = %+v", n, out)
		}

		if n < 3 {
			lo, hi := testBackoff.Range(n)
			if out.Status != jobs.StatusRetrying || out.RunAfter == nil {
				t.Fatalf("failure %d: outcome = %+v, want retrying", n, out)
			}
			delay := out.RunAfter.Sub(before)
			if delay < lo-50*time.Millisecond || delay > hi+50*time.Millisecond {
				t.Errorf("failure %d: retry in %s, want within [%s, %s]", n, delay, lo, hi)
			}
			got, _ := store.Get(ctx, id)
			if got.WorkerID != nil || got.LeaseExpiresAt != nil || got.FinishedAt != nil {
				t.Errorf("retrying job should be unowned and unfinished: %+v", got)
			}
			// Not claimable until its backoff has elapsed and it is promoted.
			if _, ok, _ := store.Claim(ctx, claimReq("w1", []string{"noop"}, fifo)); ok {
				t.Fatal("job claimable during its backoff")
			}
			makeRetriesDue(t, pool)
			continue
		}

		if out.Status != jobs.StatusFailed || out.RunAfter != nil {
			t.Errorf("final failure: outcome = %+v, want failed", out)
		}
		got, _ := store.Get(ctx, id)
		if got.Status != jobs.StatusFailed || got.FinishedAt == nil || *got.LastError != "503 from upstream" ||
			got.WorkerID == nil || *got.WorkerID != "w1" {
			t.Errorf("dead-lettered job = %+v", got)
		}
	}
}

func TestPermanentFailureSkipsRetries(t *testing.T) {
	store := NewJobStore(migratedDB(t))
	id := createWithBudget(t, store, 10)
	out, err := store.Fail(context.Background(), holdOf(claimOne(t, store)), "w1",
		jobs.Failure{Reason: "invalid account id", Permanent: true}, testBackoff)
	if err != nil || out.Status != jobs.StatusFailed || out.FailureCount != 1 {
		t.Errorf("outcome = %+v, %v; want failed after 1 of 10 tries", out, err)
	}
	if got, _ := store.Get(context.Background(), id); got.Status != jobs.StatusFailed {
		t.Errorf("status = %s", got.Status)
	}
}

// Jobs that fail at the same moment must not all retry at the same moment.
func TestJitterSpreadsSimultaneousRetries(t *testing.T) {
	pool := migratedDB(t)
	store := NewJobStore(pool)
	ctx := context.Background()
	createJobs(t, store, "noop", 100)
	before := dbNow(t, pool)
	var delays []time.Duration
	for range 100 {
		out, err := store.Fail(ctx, holdOf(claimOne(t, store)), "w1", jobs.Failure{Reason: "outage"}, testBackoff)
		if err != nil {
			t.Fatal(err)
		}
		delays = append(delays, out.RunAfter.Sub(before))
	}
	slices.Sort(delays)
	lo, hi := testBackoff.Range(1) // [0.5s, 1s]
	spread := delays[len(delays)-1] - delays[0]
	if delays[0] < lo-time.Second/10 || delays[len(delays)-1] > hi+time.Second {
		t.Errorf("delays span [%s, %s], want within about [%s, %s]", delays[0], delays[len(delays)-1], lo, hi)
	}
	// Uniform over a 500ms window: 100 samples should cover most of it.
	if spread < 300*time.Millisecond {
		t.Errorf("retries spread over only %s; jitter is not spreading them", spread)
	}
	t.Logf("100 simultaneous failures retry spread over %s", spread.Round(time.Millisecond))
}

func TestPromoteOnlyDueRetries(t *testing.T) {
	pool := migratedDB(t)
	store := NewJobStore(pool)
	ctx := context.Background()
	due := createWithBudget(t, store, 3)
	later := createWithBudget(t, store, 3)
	for range 2 {
		if _, err := store.Fail(ctx, holdOf(claimOne(t, store)), "w1", jobs.Failure{Reason: "x"}, testBackoff); err != nil {
			t.Fatal(err)
		}
	}
	_, _ = pool.Exec(ctx, "UPDATE jobs SET run_after = now() - interval '1 second' WHERE id = $1", due)
	_, _ = pool.Exec(ctx, "UPDATE jobs SET run_after = now() + interval '1 hour' WHERE id = $1", later)

	n, err := store.PromoteDueRetries(ctx, 100)
	if err != nil || n != 1 {
		t.Fatalf("promoted %d, %v; want 1", n, err)
	}
	if got, _ := store.Get(ctx, due); got.Status != jobs.StatusPending || got.RunAfter != nil {
		t.Errorf("due job = %s, run_after %v", got.Status, got.RunAfter)
	}
	if got, _ := store.Get(ctx, later); got.Status != jobs.StatusRetrying {
		t.Errorf("not-yet-due job = %s, want retrying", got.Status)
	}
}

// Phase 5's open problem: a job that crashes every worker that runs it.
// Each crash is a lease expiry, which now counts against the budget, so the
// job ends in the DLQ instead of looping forever.
func TestPoisonPillEndsInDeadLetterQueue(t *testing.T) {
	pool := migratedDB(t)
	store := NewJobStore(pool)
	ctx := context.Background()
	id := createWithBudget(t, store, 2)

	var outcomes []jobs.Status
	for range 2 {
		j := claimOne(t, store)
		expireLease(t, pool, holdOf(j)) // the worker "crashed"
		r, err := store.RecoverExpiredLeases(ctx, 10, testBackoff)
		if err != nil || len(r) != 1 {
			t.Fatalf("recover: %v %v", r, err)
		}
		outcomes = append(outcomes, r[0].Outcome)
		makeRetriesDue(t, pool)
	}
	if !slices.Equal(outcomes, []jobs.Status{jobs.StatusRetrying, jobs.StatusFailed}) {
		t.Errorf("outcomes = %v, want [retrying failed]", outcomes)
	}
	got, _ := store.Get(ctx, id)
	if got.Status != jobs.StatusFailed || got.FailureCount != 2 || got.FinishedAt == nil ||
		!strings.Contains(*got.LastError, "lease expired") {
		t.Errorf("poison job = %+v", got)
	}
}

// Graceful shutdown hands a job back; that is not the job's fault and must
// not spend its retry budget.
func TestReleaseDoesNotSpendRetryBudget(t *testing.T) {
	store := NewJobStore(migratedDB(t))
	ctx := context.Background()
	id := createWithBudget(t, store, 1)
	for range 3 {
		if err := store.Release(ctx, holdOf(claimOne(t, store)), "w1"); err != nil {
			t.Fatal(err)
		}
	}
	got, _ := store.Get(ctx, id)
	if got.FailureCount != 0 || got.Attempt != 3 || got.Status != jobs.StatusPending {
		t.Errorf("after 3 releases: failure_count=%d attempt=%d status=%s; want 0, 3, pending",
			got.FailureCount, got.Attempt, got.Status)
	}
}

func TestRequeueFailedReplaysFromDLQ(t *testing.T) {
	pool := migratedDB(t)
	store := NewJobStore(pool)
	ctx := context.Background()
	id := createWithBudget(t, store, 1)
	first := claimOne(t, store)
	if _, err := store.Fail(ctx, holdOf(first), "w1", jobs.Failure{Reason: "bug in handler"}, testBackoff); err != nil {
		t.Fatal(err)
	}

	replayed, err := store.RequeueFailed(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	if replayed.Status != jobs.StatusPending || replayed.FailureCount != 0 || replayed.FinishedAt != nil ||
		replayed.WorkerID != nil || replayed.LastError == nil || replayed.Attempt != first.Attempt {
		t.Errorf("replayed = %+v; want pending, fresh budget, history kept, attempt unchanged", replayed)
	}
	again := claimOne(t, store)
	if again.ID != id || again.Attempt != first.Attempt+1 {
		t.Errorf("replayed job claimed as attempt %d, want %d", again.Attempt, first.Attempt+1)
	}

	// Only failed jobs can be replayed.
	if _, err := store.RequeueFailed(ctx, id); !errors.Is(err, jobs.ErrNotRetryable) {
		t.Errorf("replaying a running job: err = %v, want ErrNotRetryable", err)
	}
	if _, err := store.RequeueFailed(ctx, uuid.Must(uuid.NewV7())); !errors.Is(err, jobs.ErrNotFound) {
		t.Errorf("replaying a missing job: err = %v, want ErrNotFound", err)
	}
}

func TestRetryConstraints(t *testing.T) {
	pool := migratedDB(t)
	ctx := context.Background()
	for name, sql := range map[string]string{
		"retrying without run_after": "INSERT INTO jobs (id, type, status) VALUES ($1, 'noop', 'retrying')",
		"pending with run_after":     "INSERT INTO jobs (id, type, run_after) VALUES ($1, 'noop', now())",
		"max_attempts 0":             "INSERT INTO jobs (id, type, max_attempts) VALUES ($1, 'noop', 0)",
	} {
		if _, err := pool.Exec(ctx, sql, uuid.Must(uuid.NewV7())); err == nil {
			t.Errorf("%s: expected CHECK violation", name)
		}
	}
}
