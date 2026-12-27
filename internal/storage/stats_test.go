package storage

import (
	"context"
	"testing"
	"time"

	"forgeflow/internal/jobs"
	"forgeflow/internal/scheduler"
)

// Queue wait counts from when the job became claimable, not from when it
// was submitted: a retry's backoff and a workflow job's wait for its
// dependencies are not time spent in the queue.
func TestClaimReportsQueueWait(t *testing.T) {
	pool := migratedDB(t)
	store := NewJobStore(pool)
	ctx := context.Background()

	id := createJobs(t, store, "noop", 1)[0]
	// Submitted an hour ago, claimable (again) since 5 s ago, e.g. promoted
	// from a retry.
	if _, err := pool.Exec(ctx, `UPDATE jobs SET created_at = now() - interval '1 hour',
		updated_at = now() - interval '5 seconds' WHERE id = $1`, id); err != nil {
		t.Fatal(err)
	}
	for _, pol := range []scheduler.Policy{fifo, agingPerMinute} { // different pick queries
		j, ok, err := store.Claim(ctx, claimReq("w1", []string{"noop"}, pol))
		if err != nil || !ok {
			t.Fatalf("%s: claim: %v", pol.Kind, err)
		}
		if j.QueueWait < 5*time.Second || j.QueueWait > 6*time.Second {
			t.Errorf("%s: queue wait %s, want ~5s (not the hour since submission)", pol.Kind, j.QueueWait)
		}
		// Put it back as claimable since 5 s for the next policy.
		if _, err := pool.Exec(ctx, `UPDATE jobs SET status = 'pending', worker_id = NULL, started_at = NULL,
			lease_expires_at = NULL, updated_at = now() - interval '5 seconds' WHERE id = $1`, id); err != nil {
			t.Fatal(err)
		}
	}

	// A workflow job released just now waited ~0 in the queue, though its
	// workflow was submitted long ago.
	_, ids := newWorkflow(t, store, dep("a", "etl.extract"), dep("b", "etl.load", "a"))
	if _, err := pool.Exec(ctx, "UPDATE jobs SET created_at = now() - interval '1 hour' WHERE workflow_id IS NOT NULL"); err != nil {
		t.Fatal(err)
	}
	a, _, _ := store.Claim(ctx, claimReq("w1", []string{"etl.extract"}, fifo))
	_ = completeErr(store.Complete(ctx, holdOf(a), "w1"))
	b, ok, _ := store.Claim(ctx, claimReq("w1", []string{"etl.load"}, fifo))
	if !ok || b.ID != ids["b"] || b.QueueWait > time.Second {
		t.Errorf("released workflow job: queue wait %s, want ~0", b.QueueWait)
	}
}

func TestQueueStats(t *testing.T) {
	pool := migratedDB(t)
	store := NewJobStore(pool)
	ctx := context.Background()
	createJobs(t, store, "email.send", 3)
	createJobs(t, store, "report", 1)
	createJobs(t, store, "noop", 2) // will succeed: history, not counted
	for range 2 {
		j, _, _ := store.Claim(ctx, claimReq("w1", []string{"noop"}, fifo))
		_ = completeErr(store.Complete(ctx, holdOf(j), "w1"))
	}
	_, _, _ = store.Claim(ctx, claimReq("w1", []string{"report"}, fifo)) // running
	if _, err := pool.Exec(ctx, "UPDATE jobs SET updated_at = now() - interval '90 seconds' WHERE type = 'email.send'"); err != nil {
		t.Fatal(err)
	}
	newWorkflow(t, store, dep("a", "etl.extract"), dep("b", "etl.load", "a"))

	st, err := store.QueueStats(ctx)
	if err != nil {
		t.Fatal(err)
	}
	got := map[string]int{}
	for _, c := range st.Jobs {
		got[string(c.Status)+"/"+c.Type] = c.Count
		if c.Status == jobs.StatusPending && c.Type == "email.send" && (c.Oldest < 90*time.Second || c.Oldest > 95*time.Second) {
			t.Errorf("oldest pending email.send = %s, want ~90s", c.Oldest)
		}
	}
	want := map[string]int{"pending/email.send": 3, "running/report": 1, "pending/etl.extract": 1, "blocked/etl.load": 1}
	if len(got) != len(want) {
		t.Errorf("stats = %v, want %v (succeeded jobs must not be counted)", got, want)
	}
	for k, n := range want {
		if got[k] != n {
			t.Errorf("%s = %d, want %d", k, got[k], n)
		}
	}
	if st.Workflows[jobs.WorkflowRunning] != 1 || st.Workflows[jobs.WorkflowFailed] != 0 {
		t.Errorf("workflows = %v", st.Workflows)
	}
	if ps := store.PoolStats(); ps.Max <= 0 || ps.Acquires == 0 {
		t.Errorf("pool stats = %+v", ps)
	}
}
