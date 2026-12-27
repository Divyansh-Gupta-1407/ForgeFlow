package storage

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"forgeflow/internal/jobs"
)

// expireLease backdates a job's lease, simulating a worker that stopped
// heartbeating long enough ago.
func expireLease(t *testing.T, pool *pgxpool.Pool, h jobs.LeaseHold) {
	t.Helper()
	_, err := pool.Exec(context.Background(),
		"UPDATE jobs SET lease_expires_at = now() - interval '1 second' WHERE id = $1", h.JobID)
	if err != nil {
		t.Fatal(err)
	}
}

// makeRetriesDue ends every backoff now and promotes those jobs to pending.
func makeRetriesDue(t *testing.T, pool *pgxpool.Pool) {
	t.Helper()
	ctx := context.Background()
	if _, err := pool.Exec(ctx, "UPDATE jobs SET run_after = now() - interval '1 second' WHERE status = 'retrying'"); err != nil {
		t.Fatal(err)
	}
	if _, err := NewJobStore(pool).PromoteDueRetries(ctx, 1000); err != nil {
		t.Fatal(err)
	}
}

func TestClaimIssuesAttemptAndLease(t *testing.T) {
	store := NewJobStore(migratedDB(t))
	ctx := context.Background()
	createJobs(t, store, "noop", 1)

	before := time.Now()
	j, _, err := store.Claim(ctx, claimReq("w1", []string{"noop"}, fifo))
	if err != nil {
		t.Fatal(err)
	}
	if j.Attempt != 1 {
		t.Errorf("attempt = %d, want 1", j.Attempt)
	}
	// Allow a little clock difference between this machine and Postgres.
	if j.LeaseExpiresAt == nil || j.LeaseExpiresAt.Before(before.Add(testLease-5*time.Second)) ||
		j.LeaseExpiresAt.After(before.Add(testLease+5*time.Second)) {
		t.Errorf("lease_expires_at = %v, want about now+%s", j.LeaseExpiresAt, testLease)
	}

	// A released job keeps its attempt count; the next claim is attempt 2.
	if err := store.Release(ctx, holdOf(j), "w1"); err != nil {
		t.Fatal(err)
	}
	again, _, _ := store.Claim(ctx, claimReq("w1", []string{"noop"}, fifo))
	if again.Attempt != 2 {
		t.Errorf("attempt after release + reclaim = %d, want 2 (fencing tokens never decrease)", again.Attempt)
	}
	if _, _, err := store.Claim(ctx, claimReq("w1", []string{"noop"}, fifo)); err != nil {
		t.Fatal(err)
	}
	req := claimReq("w1", []string{"noop"}, fifo)
	req.Lease = 0
	if _, _, err := store.Claim(ctx, req); err == nil {
		t.Error("claim with zero lease must be rejected")
	}
}

func TestRecoverExpiredLeases(t *testing.T) {
	pool := migratedDB(t)
	store := NewJobStore(pool)
	ctx := context.Background()
	createJobs(t, store, "noop", 3)
	dead, _, _ := store.Claim(ctx, claimReq("w-dead", []string{"noop"}, fifo))
	alive, _, _ := store.Claim(ctx, claimReq("w-alive", []string{"noop"}, fifo))
	expireLease(t, pool, holdOf(dead))

	recovered, err := store.RecoverExpiredLeases(ctx, 100, testBackoff)
	if err != nil {
		t.Fatal(err)
	}
	if len(recovered) != 1 || recovered[0].ID != dead.ID || recovered[0].WorkerID != "w-dead" || recovered[0].Attempt != 1 {
		t.Fatalf("recovered = %+v, want only the dead worker's job", recovered)
	}

	// A lost lease is a failed try (Phase 6): the job waits out a backoff
	// in 'retrying' before it can be claimed again.
	if recovered[0].Outcome != jobs.StatusRetrying {
		t.Errorf("outcome = %s, want retrying", recovered[0].Outcome)
	}
	got, _ := store.Get(ctx, dead.ID)
	if got.Status != jobs.StatusRetrying || got.WorkerID != nil || got.LeaseExpiresAt != nil ||
		got.RunAfter == nil || got.FailureCount != 1 {
		t.Errorf("recovered job not queued for retry cleanly: %+v", got)
	}
	if got.LastError == nil || !strings.Contains(*got.LastError, "lease expired") || !strings.Contains(*got.LastError, "w-dead") {
		t.Errorf("last_error = %v, want reason naming the worker", got.LastError)
	}
	if got, _ := store.Get(ctx, alive.ID); got.Status != jobs.StatusRunning {
		t.Errorf("job with a valid lease was touched: %s", got.Status)
	}
	if again, _ := store.RecoverExpiredLeases(ctx, 100, testBackoff); len(again) != 0 {
		t.Errorf("second sweep recovered %d jobs, want 0", len(again))
	}
}

// The zombie scenario, and the reason attempt exists.
//
// Worker w1 claims a job, then freezes (GC pause, VM suspended, network
// partition). Its lease expires; recovery requeues the job; w1's OWN other
// slot claims it again as attempt 2. Now the frozen slot wakes up and tries
// to report attempt 1. worker_id matches ("w1" both times), so only the
// attempt number can tell the two apart, and it must be rejected.
func TestFencingRejectsStaleAttemptFromSameWorker(t *testing.T) {
	pool := migratedDB(t)
	store := NewJobStore(pool)
	ctx := context.Background()
	createJobs(t, store, "noop", 1)

	first, _, _ := store.Claim(ctx, claimReq("w1", []string{"noop"}, fifo))
	expireLease(t, pool, holdOf(first))
	if r, _ := store.RecoverExpiredLeases(ctx, 10, testBackoff); len(r) != 1 {
		t.Fatal("job not recovered")
	}
	makeRetriesDue(t, pool)
	second, ok, _ := store.Claim(ctx, claimReq("w1", []string{"noop"}, fifo))
	if !ok || second.ID != first.ID || second.Attempt != 2 {
		t.Fatalf("re-claim = %+v, want same job as attempt 2", second)
	}

	stale := holdOf(first)
	for name, err := range map[string]error{
		"complete": completeErr(store.Complete(ctx, stale, "w1")),
		"fail":     failErr(store.Fail(ctx, stale, "w1", jobs.Failure{Reason: "zombie says it failed"}, testBackoff)),
		"release":  store.Release(ctx, stale, "w1"),
	} {
		if !errors.Is(err, jobs.ErrNotOwner) {
			t.Errorf("stale %s: err = %v, want ErrNotOwner", name, err)
		}
	}
	if renewed, _ := store.RenewLeases(ctx, "w1", []jobs.LeaseHold{stale}, testLease); len(renewed) != 0 {
		t.Error("stale attempt's lease was renewed")
	}

	// The current attempt is untouched and can still finish.
	if got, _ := store.Get(ctx, first.ID); got.Status != jobs.StatusRunning || got.Attempt != 2 {
		t.Errorf("current attempt disturbed: %+v", got)
	}
	if err := completeErr(store.Complete(ctx, holdOf(second), "w1")); err != nil {
		t.Errorf("current attempt could not complete: %v", err)
	}
}

func TestRenewLeases(t *testing.T) {
	pool := migratedDB(t)
	store := NewJobStore(pool)
	ctx := context.Background()
	createJobs(t, store, "noop", 3)
	a, _, _ := store.Claim(ctx, claimReq("w1", []string{"noop"}, fifo))
	b, _, _ := store.Claim(ctx, claimReq("w1", []string{"noop"}, fifo))
	other, _, _ := store.Claim(ctx, claimReq("w2", []string{"noop"}, fifo))
	expireLease(t, pool, holdOf(a)) // expired but not yet recovered: still ours

	holds := []jobs.LeaseHold{holdOf(a), holdOf(b), holdOf(other), {JobID: b.ID, Attempt: 99}}
	renewed, err := store.RenewLeases(ctx, "w1", holds, 2*time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	slices.SortFunc(renewed, func(x, y jobs.LeaseHold) int { return strings.Compare(x.JobID.String(), y.JobID.String()) })
	want := []jobs.LeaseHold{holdOf(a), holdOf(b)}
	slices.SortFunc(want, func(x, y jobs.LeaseHold) int { return strings.Compare(x.JobID.String(), y.JobID.String()) })
	if !slices.Equal(renewed, want) {
		t.Errorf("renewed = %v, want only w1's own current attempts %v", renewed, want)
	}

	got, _ := store.Get(ctx, a.ID)
	if got.LeaseExpiresAt == nil || time.Until(*got.LeaseExpiresAt) < 90*time.Second {
		t.Errorf("lease not extended: %v", got.LeaseExpiresAt)
	}
	if r, _ := store.RecoverExpiredLeases(ctx, 10, testBackoff); len(r) != 0 {
		t.Errorf("renewed job was recovered: %+v", r)
	}
	if renewed, err := store.RenewLeases(ctx, "w1", nil, testLease); err != nil || renewed != nil {
		t.Errorf("empty renew: %v %v", renewed, err)
	}
}

// Every worker process runs a sweeper, so sweeps overlap. Each expired job
// must be recovered by exactly one of them.
func TestConcurrentSweepersRecoverEachJobOnce(t *testing.T) {
	pool := migratedDB(t)
	store := NewJobStore(pool)
	ctx := context.Background()
	const n = 200
	createJobs(t, store, "noop", n)
	for range n {
		if _, _, err := store.Claim(ctx, claimReq("w-dead", []string{"noop"}, fifo)); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := pool.Exec(ctx, "UPDATE jobs SET lease_expires_at = now() - interval '1 second'"); err != nil {
		t.Fatal(err)
	}

	var (
		mu    sync.Mutex
		count = map[string]int{}
		wg    sync.WaitGroup
	)
	for range 8 {
		wg.Go(func() {
			for {
				r, err := store.RecoverExpiredLeases(ctx, 7, testBackoff) // small batches to force interleaving
				if err != nil {
					t.Error(err)
					return
				}
				if len(r) == 0 {
					return
				}
				mu.Lock()
				for _, j := range r {
					count[j.ID.String()]++
				}
				mu.Unlock()
			}
		})
	}
	wg.Wait()

	if len(count) != n {
		t.Errorf("recovered %d distinct jobs, want %d", len(count), n)
	}
	for id, c := range count {
		if c != 1 {
			t.Fatalf("job %s recovered %d times", id, c)
		}
	}
}

func TestRunningRequiresLease(t *testing.T) {
	pool := migratedDB(t)
	_, err := pool.Exec(context.Background(), `
		INSERT INTO jobs (id, type, status, worker_id, started_at, attempt)
		VALUES (gen_random_uuid(), 'noop', 'running', 'w1', now(), 1)`)
	if err == nil {
		t.Error("running job without a lease must violate jobs_running_has_lease")
	}
}

func TestWorkerRegistry(t *testing.T) {
	pool := migratedDB(t)
	store := NewJobStore(pool)
	ctx := context.Background()
	reg := func(id string) {
		t.Helper()
		err := store.RegisterWorker(ctx, jobs.Worker{ID: id, Hostname: "box", PID: 42, Concurrency: 4,
			JobTypes: []string{"noop"}, SchedulerPolicy: "fifo"})
		if err != nil {
			t.Fatal(err)
		}
	}
	reg("w-busy")
	reg("w-stale")
	reg("w-stopping")

	createJobs(t, store, "noop", 2)
	for range 2 {
		_, _, _ = store.Claim(ctx, claimReq("w-busy", []string{"noop"}, fifo))
	}
	_, _ = pool.Exec(ctx, "UPDATE workers SET last_heartbeat_at = now() - interval '5 minutes' WHERE id = 'w-stale'")
	if err := store.DeregisterWorker(ctx, "w-stopping"); err != nil {
		t.Fatal(err)
	}

	dead, err := store.MarkDeadWorkers(ctx, time.Minute)
	if err != nil || !slices.Equal(dead, []string{"w-stale"}) {
		t.Fatalf("dead = %v, %v; want [w-stale]", dead, err)
	}

	list, err := store.ListWorkers(ctx, 10)
	if err != nil {
		t.Fatal(err)
	}
	byID := map[string]jobs.Worker{}
	for _, w := range list {
		byID[w.ID] = w
	}
	if w := byID["w-busy"]; w.Status != jobs.WorkerActive || w.RunningJobs != 2 || w.Concurrency != 4 {
		t.Errorf("w-busy = %+v, want active with 2 of 4 slots busy", w)
	}
	if byID["w-stale"].Status != jobs.WorkerDead || byID["w-stopping"].Status != jobs.WorkerStopped || byID["w-stopping"].StoppedAt == nil {
		t.Errorf("statuses: stale=%s stopping=%s", byID["w-stale"].Status, byID["w-stopping"].Status)
	}
	if list[0].Status != jobs.WorkerActive {
		t.Errorf("active workers must be listed first, got %s first", list[0].Status)
	}

	// A heartbeat revives a worker wrongly presumed dead (it was only paused).
	if err := store.TouchWorker(ctx, "w-stale"); err != nil {
		t.Fatal(err)
	}
	list, _ = store.ListWorkers(ctx, 10)
	for _, w := range list {
		if w.ID == "w-stale" && w.Status != jobs.WorkerActive {
			t.Errorf("w-stale after heartbeat = %s, want active", w.Status)
		}
	}
	// Re-registering an existing id (restart with a fixed pod name) is an upsert.
	reg("w-stopping")
	list, _ = store.ListWorkers(ctx, 10)
	for _, w := range list {
		if w.ID == "w-stopping" && (w.Status != jobs.WorkerActive || w.StoppedAt != nil) {
			t.Errorf("re-registered worker = %+v, want active", w)
		}
	}
}
