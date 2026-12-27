package storage

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"

	"forgeflow/internal/jobs"
	"forgeflow/internal/scheduler"
)

// Phase 3 tests exercise claiming mechanics, which are policy-independent;
// they use FIFO. Policy ordering is tested in scheduling_test.go.
var fifo = scheduler.Policy{Kind: scheduler.FIFO}

// testLease is long enough that no lease expires during a test unless the
// test backdates it on purpose.
const testLease = time.Minute

func claimReq(workerID string, types []string, p scheduler.Policy) scheduler.ClaimRequest {
	return scheduler.ClaimRequest{WorkerID: workerID, Types: types, Policy: p, Lease: testLease}
}

// testBackoff keeps retry delays short and predictable in tests.
var testBackoff = jobs.Backoff{Base: time.Second, Max: time.Minute}

// failErr drops Fail's outcome where a test only cares about the error.
func failErr(_ jobs.FailOutcome, err error) error { return err }

// completeErr drops the released job types Complete returns.
func completeErr(_ []string, err error) error { return err }

// holdOf is the lease hold a successful claim returned.
func holdOf(j jobs.Job) jobs.LeaseHold { return jobs.LeaseHold{JobID: j.ID, Attempt: j.Attempt} }

func createJobs(t *testing.T, store *JobStore, typ string, n int) []uuid.UUID {
	t.Helper()
	ids := make([]uuid.UUID, 0, n)
	for range n {
		j, err := jobs.New(typ, nil, jobs.DefaultPriority)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := store.Create(context.Background(), j); err != nil {
			t.Fatal(err)
		}
		ids = append(ids, j.ID)
	}
	return ids
}

func TestClaimOldestFirst(t *testing.T) {
	store := NewJobStore(migratedDB(t))
	ctx := context.Background()
	ids := createJobs(t, store, "noop", 3)

	for i, want := range ids {
		j, ok, err := store.Claim(ctx, claimReq("w1", []string{"noop"}, fifo))
		if err != nil || !ok {
			t.Fatalf("claim %d: ok=%v err=%v", i, ok, err)
		}
		if j.ID != want {
			t.Errorf("claim %d got %s, want %s (FIFO)", i, j.ID, want)
		}
		if j.Status != jobs.StatusRunning || j.WorkerID == nil || *j.WorkerID != "w1" || j.StartedAt == nil {
			t.Errorf("claimed job not marked running by w1: %+v", j)
		}
	}
	if _, ok, err := store.Claim(ctx, claimReq("w1", []string{"noop"}, fifo)); ok || err != nil {
		t.Errorf("empty queue: ok=%v err=%v, want false, nil", ok, err)
	}
}

func TestClaimOnlyRequestedTypes(t *testing.T) {
	store := NewJobStore(migratedDB(t))
	ctx := context.Background()
	createJobs(t, store, "video.encode", 1)
	email := createJobs(t, store, "email.send", 1)

	j, ok, err := store.Claim(ctx, claimReq("w1", []string{"email.send", "sms.send"}, fifo))
	if err != nil || !ok || j.ID != email[0] {
		t.Fatalf("got %v ok=%v err=%v, want the email job", j.ID, ok, err)
	}
	if _, ok, _ := store.Claim(ctx, claimReq("w1", []string{"email.send"}, fifo)); ok {
		t.Error("claimed a job type this worker did not ask for")
	}
}

// The central guarantee of the execution engine: under contention, every job
// is claimed exactly once. 20 claimers race over 300 jobs.
func TestClaimConcurrentlyNoDuplicates(t *testing.T) {
	pool := migratedDB(t)
	store := NewJobStore(pool)
	const nJobs = 300
	createJobs(t, store, "noop", nJobs)

	var (
		mu     sync.Mutex
		claims = map[uuid.UUID]string{}
		dup    []uuid.UUID
		wg     sync.WaitGroup
	)
	for w := range 20 {
		worker := "w" + string(rune('a'+w))
		wg.Go(func() {
			for {
				j, ok, err := store.Claim(context.Background(), claimReq(worker, []string{"noop"}, fifo))
				if err != nil {
					t.Error(err)
					return
				}
				if !ok {
					return
				}
				mu.Lock()
				if _, seen := claims[j.ID]; seen {
					dup = append(dup, j.ID)
				}
				claims[j.ID] = worker
				mu.Unlock()
			}
		})
	}
	wg.Wait()

	if len(dup) > 0 {
		t.Fatalf("%d jobs claimed more than once, e.g. %s", len(dup), dup[0])
	}
	if len(claims) != nJobs {
		t.Fatalf("claimed %d distinct jobs, want %d", len(claims), nJobs)
	}
	// The database must agree with what the claimers saw.
	var running, owners int
	err := pool.QueryRow(context.Background(),
		"SELECT count(*), count(DISTINCT worker_id) FROM jobs WHERE status='running'").Scan(&running, &owners)
	if err != nil {
		t.Fatal(err)
	}
	if running != nJobs {
		t.Errorf("running rows = %d, want %d", running, nJobs)
	}
	t.Logf("%d jobs spread over %d claimers", running, owners)
}

func TestCompleteAndFail(t *testing.T) {
	store := NewJobStore(migratedDB(t))
	ctx := context.Background()
	createJobs(t, store, "noop", 2)

	a, _, _ := store.Claim(ctx, claimReq("w1", []string{"noop"}, fifo))
	b, _, _ := store.Claim(ctx, claimReq("w1", []string{"noop"}, fifo))

	if err := completeErr(store.Complete(ctx, holdOf(a), "w1")); err != nil {
		t.Fatalf("complete: %v", err)
	}
	// Permanent, so it is final now; retry paths are tested in retry_test.go.
	if err := failErr(store.Fail(ctx, holdOf(b), "w1", jobs.Failure{Reason: "smtp: connection refused", Permanent: true}, testBackoff)); err != nil {
		t.Fatalf("fail: %v", err)
	}

	got, _ := store.Get(ctx, a.ID)
	if got.Status != jobs.StatusSucceeded || got.FinishedAt == nil || got.LastError != nil {
		t.Errorf("completed job = %+v", got)
	}
	got, _ = store.Get(ctx, b.ID)
	if got.Status != jobs.StatusFailed || got.FinishedAt == nil || got.LastError == nil || *got.LastError != "smtp: connection refused" {
		t.Errorf("failed job = %+v", got)
	}
}

// Ownership guard: only the worker that holds a running job may change it,
// and a finished job can't be finished again.
func TestTransitionsRequireOwnership(t *testing.T) {
	store := NewJobStore(migratedDB(t))
	ctx := context.Background()
	createJobs(t, store, "noop", 1)
	j, _, _ := store.Claim(ctx, claimReq("w1", []string{"noop"}, fifo))

	for name, err := range map[string]error{
		"complete by other": completeErr(store.Complete(ctx, holdOf(j), "w2")),
		"fail by other":     failErr(store.Fail(ctx, holdOf(j), "w2", jobs.Failure{Reason: "x"}, testBackoff)),
		"release by other":  store.Release(ctx, holdOf(j), "w2"),
		"unknown job":       completeErr(store.Complete(ctx, jobs.LeaseHold{JobID: uuid.Must(uuid.NewV7()), Attempt: 1}, "w1")),
	} {
		if !errors.Is(err, jobs.ErrNotOwner) {
			t.Errorf("%s: err = %v, want ErrNotOwner", name, err)
		}
	}

	if err := completeErr(store.Complete(ctx, holdOf(j), "w1")); err != nil {
		t.Fatal(err)
	}
	if err := failErr(store.Fail(ctx, holdOf(j), "w1", jobs.Failure{Reason: "late"}, testBackoff)); !errors.Is(err, jobs.ErrNotOwner) {
		t.Errorf("fail after complete: err = %v, want ErrNotOwner", err)
	}
	if got, _ := store.Get(ctx, j.ID); got.Status != jobs.StatusSucceeded {
		t.Errorf("late Fail overwrote a finished job: %s", got.Status)
	}
}

func TestReleaseReturnsJobToQueue(t *testing.T) {
	store := NewJobStore(migratedDB(t))
	ctx := context.Background()
	createJobs(t, store, "noop", 1)
	j, _, _ := store.Claim(ctx, claimReq("w1", []string{"noop"}, fifo))

	if err := store.Release(ctx, holdOf(j), "w1"); err != nil {
		t.Fatal(err)
	}
	got, _ := store.Get(ctx, j.ID)
	if got.Status != jobs.StatusPending || got.WorkerID != nil || got.StartedAt != nil {
		t.Errorf("released job = %+v", got)
	}
	again, ok, _ := store.Claim(ctx, claimReq("w2", []string{"noop"}, fifo))
	if !ok || again.ID != j.ID {
		t.Error("released job could not be claimed again")
	}
}

func TestExecutionConstraints(t *testing.T) {
	pool := migratedDB(t)
	ctx := context.Background()
	bad := map[string]string{
		"running without owner":    "INSERT INTO jobs (id, type, status) VALUES ($1, 'noop', 'running')",
		"succeeded without finish": "INSERT INTO jobs (id, type, status) VALUES ($1, 'noop', 'succeeded')",
		"pending with finish":      "INSERT INTO jobs (id, type, status, finished_at) VALUES ($1, 'noop', 'pending', now())",
	}
	for name, sql := range bad {
		if _, err := pool.Exec(ctx, sql, uuid.Must(uuid.NewV7())); err == nil {
			t.Errorf("%s: expected CHECK violation", name)
		}
	}
}

func TestLongErrorIsTruncated(t *testing.T) {
	store := NewJobStore(migratedDB(t))
	ctx := context.Background()
	createJobs(t, store, "noop", 1)
	j, _, _ := store.Claim(ctx, claimReq("w1", []string{"noop"}, fifo))

	// Multi-byte characters so a naive byte cut would produce invalid UTF-8.
	huge := strings.Repeat("é", maxErrorBytes)
	if err := failErr(store.Fail(ctx, holdOf(j), "w1", jobs.Failure{Reason: huge}, testBackoff)); err != nil {
		t.Fatalf("fail with huge error: %v", err)
	}
	got, _ := store.Get(ctx, j.ID)
	if len(*got.LastError) > maxErrorBytes+len("…[truncated]") || !utf8.ValidString(*got.LastError) {
		t.Errorf("last_error not truncated safely: %d bytes", len(*got.LastError))
	}
}
