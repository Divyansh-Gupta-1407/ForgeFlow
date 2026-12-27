package storage

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"forgeflow/internal/jobs"
)

var allTypes = []string{"noop", "etl.extract", "etl.transform", "etl.load"}

func dep(name, typ string, deps ...string) jobs.NodeSpec {
	return jobs.NodeSpec{Name: name, Type: typ, DependsOn: deps}
}

func newWorkflow(t *testing.T, store *JobStore, nodes ...jobs.NodeSpec) (jobs.Workflow, map[string]uuid.UUID) {
	t.Helper()
	plan, err := jobs.NewWorkflow(jobs.WorkflowSpec{Name: "test", Jobs: nodes})
	if err != nil {
		t.Fatal(err)
	}
	w, err := store.CreateWorkflow(context.Background(), plan)
	if err != nil {
		t.Fatal(err)
	}
	ids := map[string]uuid.UUID{}
	for _, j := range plan.Jobs {
		ids[*j.Name] = j.ID
	}
	return w, ids
}

// snapshot returns the workflow and its jobs by name.
func snapshot(t *testing.T, store *JobStore, id uuid.UUID) (jobs.Workflow, map[string]jobs.WorkflowJob) {
	t.Helper()
	w, list, err := store.GetWorkflow(context.Background(), id)
	if err != nil {
		t.Fatal(err)
	}
	byName := map[string]jobs.WorkflowJob{}
	for _, j := range list {
		byName[*j.Name] = j
	}
	return w, byName
}

// expectStates checks the status (and pending_deps) of named jobs:
// "blocked:2" means blocked with 2 unfinished dependencies.
func expectStates(t *testing.T, store *JobStore, id uuid.UUID, want map[string]string) {
	t.Helper()
	_, js := snapshot(t, store, id)
	for name, w := range want {
		j := js[name]
		got := string(j.Status)
		if j.Status == jobs.StatusBlocked {
			got = fmt.Sprintf("blocked:%d", j.PendingDeps)
		}
		if got != w {
			t.Errorf("%s: %s, want %s", name, got, w)
		}
	}
}

// claimWave claims every job that is claimable right now and returns them
// by name.
func claimWave(t *testing.T, store *JobStore) map[string]jobs.Job {
	t.Helper()
	wave := map[string]jobs.Job{}
	for {
		j, ok, err := store.Claim(context.Background(), claimReq("w1", allTypes, fifo))
		if err != nil {
			t.Fatal(err)
		}
		if !ok {
			return wave
		}
		wave[*j.Name] = j
	}
}

func names(m map[string]jobs.Job) string {
	ns := make([]string, 0, len(m))
	for n := range m {
		ns = append(ns, n)
	}
	slices.Sort(ns)
	return strings.Join(ns, ",")
}

// The DAG runs in waves: a job becomes claimable only once all its
// dependencies succeeded; independent jobs are claimable together.
func TestWorkflowRunsInDependencyOrder(t *testing.T) {
	store := NewJobStore(migratedDB(t))
	ctx := context.Background()
	w, _ := newWorkflow(t, store,
		dep("extract", "etl.extract"),
		dep("left", "etl.transform", "extract"),
		dep("right", "etl.transform", "extract"),
		dep("merge", "etl.load", "left", "right"),
		dep("audit", "noop"),
	)
	expectStates(t, store, w.ID, map[string]string{
		"extract": "pending", "audit": "pending", "left": "blocked:1", "right": "blocked:1", "merge": "blocked:2"})

	wave := claimWave(t, store)
	if names(wave) != "audit,extract" {
		t.Fatalf("wave 1 = %s, want only the roots", names(wave))
	}
	released, err := store.Complete(ctx, holdOf(wave["extract"]), "w1")
	if err != nil || !slices.Equal(released, []string{"etl.transform"}) {
		t.Fatalf("complete extract: released %v, err %v", released, err)
	}
	if released, _ := store.Complete(ctx, holdOf(wave["audit"]), "w1"); len(released) != 0 {
		t.Errorf("audit released %v; it has no dependents", released)
	}

	wave = claimWave(t, store)
	if names(wave) != "left,right" {
		t.Fatalf("wave 2 = %s", names(wave))
	}
	if released, _ := store.Complete(ctx, holdOf(wave["left"]), "w1"); len(released) != 0 {
		t.Errorf("left released %v, but merge still waits for right", released)
	}
	expectStates(t, store, w.ID, map[string]string{"merge": "blocked:1"})
	if got := claimWave(t, store); len(got) != 0 {
		t.Fatalf("claimed %s while merge is still blocked", names(got))
	}
	if released, _ := store.Complete(ctx, holdOf(wave["right"]), "w1"); !slices.Equal(released, []string{"etl.load"}) {
		t.Errorf("right released %v, want merge's type", released)
	}

	wave = claimWave(t, store)
	if names(wave) != "merge" {
		t.Fatalf("wave 3 = %s", names(wave))
	}
	if wf, _ := snapshot(t, store, w.ID); wf.Status != jobs.WorkflowRunning || wf.SucceededJobs != 4 {
		t.Errorf("before the last job: %s with %d succeeded", wf.Status, wf.SucceededJobs)
	}
	if err := completeErr(store.Complete(ctx, holdOf(wave["merge"]), "w1")); err != nil {
		t.Fatal(err)
	}
	wf, js := snapshot(t, store, w.ID)
	if wf.Status != jobs.WorkflowSucceeded || wf.SucceededJobs != 5 || wf.FinishedAt == nil {
		t.Errorf("after the last job: %+v", wf)
	}
	if !slices.Equal(js["merge"].DependsOn, []string{"left", "right"}) {
		t.Errorf("merge depends_on = %v", js["merge"].DependsOn)
	}
}

// Many parents of one job succeeding at the same moment release it exactly
// once. This is the race a "are all my parents done?" check loses (each
// transaction sees the others' parents as still running).
func TestFanInReleasesExactlyOnce(t *testing.T) {
	store := NewJobStore(migratedDB(t))
	ctx := context.Background()
	const parents = 40
	for round := range 5 {
		nodes := []jobs.NodeSpec{dep("sink", "etl.load")}
		for i := range parents {
			name := fmt.Sprintf("p%02d", i)
			nodes = append(nodes, dep(name, "noop"))
			nodes[0].DependsOn = append(nodes[0].DependsOn, name)
		}
		w, _ := newWorkflow(t, store, nodes...)
		wave := claimWave(t, store)
		if len(wave) != parents {
			t.Fatalf("round %d: claimed %d parents", round, len(wave))
		}

		var (
			start    sync.WaitGroup
			done     sync.WaitGroup
			mu       sync.Mutex
			releases int
		)
		start.Add(1)
		for _, j := range wave {
			done.Add(1)
			go func() {
				defer done.Done()
				start.Wait()
				released, err := store.Complete(ctx, holdOf(j), "w1")
				if err != nil {
					t.Error(err)
				}
				mu.Lock()
				releases += len(released)
				mu.Unlock()
			}()
		}
		start.Done()
		done.Wait()

		expectStates(t, store, w.ID, map[string]string{"sink": "pending"})
		if releases != 1 {
			t.Errorf("round %d: sink released %d times, want 1", round, releases)
		}
		if wf, _ := snapshot(t, store, w.ID); wf.SucceededJobs != parents {
			t.Errorf("round %d: succeeded_jobs = %d, want %d", round, wf.SucceededJobs, parents)
		}
		sink := claimWave(t, store)["sink"]
		_ = completeErr(store.Complete(ctx, holdOf(sink), "w1"))
	}
}

// A retried Complete (its first reply was lost) is idempotent: it neither
// counts the success twice nor releases children twice.
func TestRepeatedCompleteInWorkflowCountsOnce(t *testing.T) {
	store := NewJobStore(migratedDB(t))
	ctx := context.Background()
	w, _ := newWorkflow(t, store, dep("a", "noop"), dep("b", "noop"), dep("c", "noop", "a", "b"))
	wave := claimWave(t, store)
	for try := range 3 {
		released, err := store.Complete(ctx, holdOf(wave["a"]), "w1")
		if err != nil || len(released) != 0 {
			t.Fatalf("try %d: released %v, err %v", try, released, err)
		}
	}
	expectStates(t, store, w.ID, map[string]string{"c": "blocked:1"})
	if wf, _ := snapshot(t, store, w.ID); wf.SucceededJobs != 1 {
		t.Errorf("succeeded_jobs = %d after 3 completes of one job, want 1", wf.SucceededJobs)
	}
}

// Dead-lettering a job skips everything downstream of it (transitively),
// fails the workflow, and leaves independent branches running. Replaying
// the job un-skips its descendants and the workflow runs to success without
// re-running what already succeeded.
func TestFailureSkipsDownstreamAndReplayResumes(t *testing.T) {
	store := NewJobStore(migratedDB(t))
	ctx := context.Background()
	w, ids := newWorkflow(t, store,
		dep("a", "noop"), dep("b", "noop", "a"), dep("c", "noop", "b"), dep("d", "noop", "a"),
		dep("x", "noop"), dep("e", "noop", "x"),
	)
	wave := claimWave(t, store)
	out, err := store.Fail(ctx, holdOf(wave["a"]), "w1", jobs.Failure{Reason: "bad input", Permanent: true}, testBackoff)
	if err != nil || out.Status != jobs.StatusFailed {
		t.Fatalf("fail a: %+v, %v", out, err)
	}
	expectStates(t, store, w.ID, map[string]string{
		"a": "failed", "b": "skipped", "c": "skipped", "d": "skipped", "x": "running", "e": "blocked:1"})
	wf, js := snapshot(t, store, w.ID)
	if wf.Status != jobs.WorkflowFailed || wf.FinishedAt == nil {
		t.Errorf("workflow after dead letter: %s, finished_at %v", wf.Status, wf.FinishedAt)
	}
	if e := js["c"].LastError; e == nil || !strings.Contains(*e, ids["a"].String()) || js["c"].FinishedAt == nil {
		t.Errorf("c: last_error %v, finished_at %v; want the failed job named", e, js["c"].FinishedAt)
	}

	// The independent branch carries on.
	_ = completeErr(store.Complete(ctx, holdOf(wave["x"]), "w1"))
	e := claimWave(t, store)["e"]
	_ = completeErr(store.Complete(ctx, holdOf(e), "w1"))
	if wf, _ := snapshot(t, store, w.ID); wf.Status != jobs.WorkflowFailed || wf.SucceededJobs != 2 {
		t.Errorf("after the independent branch: %s with %d succeeded", wf.Status, wf.SucceededJobs)
	}

	if _, err := store.RequeueFailed(ctx, ids["a"]); err != nil {
		t.Fatal(err)
	}
	expectStates(t, store, w.ID, map[string]string{
		"a": "pending", "b": "blocked:1", "c": "blocked:1", "d": "blocked:1", "x": "succeeded", "e": "succeeded"})
	wf, js = snapshot(t, store, w.ID)
	if wf.Status != jobs.WorkflowRunning || wf.FinishedAt != nil || js["c"].LastError != nil {
		t.Errorf("after replay: %s, finished_at %v, c.last_error %v", wf.Status, wf.FinishedAt, js["c"].LastError)
	}

	ran := []string{}
	for wave := claimWave(t, store); len(wave) > 0; wave = claimWave(t, store) {
		for name, j := range wave {
			ran = append(ran, name)
			_ = completeErr(store.Complete(ctx, holdOf(j), "w1"))
		}
	}
	slices.Sort(ran)
	if strings.Join(ran, ",") != "a,b,c,d" {
		t.Errorf("after replay ran %v; want only the failed and skipped jobs", ran)
	}
	if wf, _ := snapshot(t, store, w.ID); wf.Status != jobs.WorkflowSucceeded || wf.SucceededJobs != 6 {
		t.Errorf("final: %s with %d succeeded", wf.Status, wf.SucceededJobs)
	}
}

// A transient failure with retries left does not touch the DAG: the job
// will run again, so its dependents keep waiting.
func TestRetryableFailureKeepsDependentsBlocked(t *testing.T) {
	store := NewJobStore(migratedDB(t))
	w, _ := newWorkflow(t, store, dep("a", "noop"), dep("b", "noop", "a"))
	wave := claimWave(t, store)
	out, err := store.Fail(context.Background(), holdOf(wave["a"]), "w1", jobs.Failure{Reason: "timeout"}, testBackoff)
	if err != nil || out.Status != jobs.StatusRetrying {
		t.Fatalf("fail: %+v, %v", out, err)
	}
	expectStates(t, store, w.ID, map[string]string{"a": "retrying", "b": "blocked:1"})
	if wf, _ := snapshot(t, store, w.ID); wf.Status != jobs.WorkflowRunning {
		t.Errorf("workflow = %s, want running", wf.Status)
	}
}

// A job with two dead-lettered parents stays skipped until both are
// replayed: replaying one is not enough for it to ever run.
func TestReplayKeepsJobWithAnotherDeadParentSkipped(t *testing.T) {
	store := NewJobStore(migratedDB(t))
	ctx := context.Background()
	w, ids := newWorkflow(t, store, dep("a", "noop"), dep("b", "noop"), dep("c", "noop", "a", "b"), dep("d", "noop", "c"))
	wave := claimWave(t, store)
	for _, n := range []string{"a", "b"} {
		_ = failErr(store.Fail(ctx, holdOf(wave[n]), "w1", jobs.Failure{Reason: "x", Permanent: true}, testBackoff))
	}
	expectStates(t, store, w.ID, map[string]string{"c": "skipped", "d": "skipped"})

	if _, err := store.RequeueFailed(ctx, ids["a"]); err != nil {
		t.Fatal(err)
	}
	expectStates(t, store, w.ID, map[string]string{"a": "pending", "b": "failed", "c": "skipped", "d": "skipped"})
	if wf, _ := snapshot(t, store, w.ID); wf.Status != jobs.WorkflowFailed {
		t.Errorf("workflow = %s with b still dead, want failed", wf.Status)
	}

	if _, err := store.RequeueFailed(ctx, ids["b"]); err != nil {
		t.Fatal(err)
	}
	expectStates(t, store, w.ID, map[string]string{"a": "pending", "b": "pending", "c": "blocked:2", "d": "blocked:1"})
	if wf, _ := snapshot(t, store, w.ID); wf.Status != jobs.WorkflowRunning {
		t.Errorf("workflow = %s, want running", wf.Status)
	}
}

func TestRetryWorkflowReplaysAllFailedJobs(t *testing.T) {
	store := NewJobStore(migratedDB(t))
	ctx := context.Background()
	w, _ := newWorkflow(t, store, dep("a", "etl.extract"), dep("b", "noop"), dep("c", "etl.load", "a", "b"))
	if _, _, err := store.RetryWorkflow(ctx, w.ID); !errors.Is(err, jobs.ErrNotRetryable) {
		t.Errorf("retry with nothing failed: %v, want ErrNotRetryable", err)
	}
	wave := claimWave(t, store)
	for _, n := range []string{"a", "b"} {
		_ = failErr(store.Fail(ctx, holdOf(wave[n]), "w1", jobs.Failure{Reason: "x", Permanent: true}, testBackoff))
	}
	wf, types, err := store.RetryWorkflow(ctx, w.ID)
	if err != nil {
		t.Fatal(err)
	}
	slices.Sort(types)
	if wf.Status != jobs.WorkflowRunning || !slices.Equal(types, []string{"etl.extract", "noop"}) {
		t.Errorf("retry: status %s, types %v", wf.Status, types)
	}
	expectStates(t, store, w.ID, map[string]string{"a": "pending", "b": "pending", "c": "blocked:2"})
	if _, _, err := store.RetryWorkflow(ctx, uuid.Must(uuid.NewV7())); !errors.Is(err, jobs.ErrWorkflowNotFound) {
		t.Errorf("unknown workflow: %v", err)
	}
}

// A workflow job dead-lettered by the recovery sweep (its worker crashed on
// the last allowed try) propagates exactly like one failed by its worker.
func TestRecoveryDeadLetterSkipsDownstream(t *testing.T) {
	pool := migratedDB(t)
	store := NewJobStore(pool)
	ctx := context.Background()
	one := 1
	w, ids := newWorkflow(t, store,
		jobs.NodeSpec{Name: "a", Type: "noop", MaxAttempts: &one}, dep("b", "noop", "a"), dep("c", "noop", "b"))
	a := claimWave(t, store)["a"]
	expireLease(t, pool, holdOf(a))

	rec, err := store.RecoverExpiredLeases(ctx, 10, testBackoff)
	if err != nil || len(rec) != 1 || rec[0].Outcome != jobs.StatusFailed || rec[0].WorkflowID == nil || *rec[0].WorkflowID != w.ID {
		t.Fatalf("recover: %+v, %v", rec, err)
	}
	expectStates(t, store, w.ID, map[string]string{"a": "failed", "b": "skipped", "c": "skipped"})
	if wf, _ := snapshot(t, store, w.ID); wf.Status != jobs.WorkflowFailed {
		t.Errorf("workflow = %s, want failed", wf.Status)
	}
	if _, err := store.RequeueFailed(ctx, ids["a"]); err != nil {
		t.Fatal(err)
	}
	expectStates(t, store, w.ID, map[string]string{"a": "pending", "b": "blocked:1", "c": "blocked:1"})
}

// Rule 1 of workflows.go: a replay recomputing a skipped job's
// pending_deps must not miss a parent that succeeds at the same moment.
// Without the workflow lock, the replay can count B as unfinished (its
// success is not committed yet) while B's release skips C (still skipped in
// its snapshot), leaving C blocked forever on a dependency that is done.
func TestReplayRacingCompletionNeverStrandsJob(t *testing.T) {
	store := NewJobStore(migratedDB(t))
	ctx := context.Background()
	for round := range 40 {
		w, ids := newWorkflow(t, store, dep("a", "noop"), dep("b", "noop"), dep("c", "noop", "a", "b"))
		wave := claimWave(t, store)
		_ = failErr(store.Fail(ctx, holdOf(wave["a"]), "w1", jobs.Failure{Reason: "x", Permanent: true}, testBackoff))

		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			if err := completeErr(store.Complete(ctx, holdOf(wave["b"]), "w1")); err != nil {
				t.Error(err)
			}
		}()
		go func() {
			defer wg.Done()
			if _, err := store.RequeueFailed(ctx, ids["a"]); err != nil {
				t.Error(err)
			}
		}()
		wg.Wait()

		_, js := snapshot(t, store, w.ID)
		if c := js["c"]; c.Status != jobs.StatusBlocked || c.PendingDeps != 1 {
			t.Fatalf("round %d: c is %s with pending_deps %d; want blocked on a only", round, c.Status, c.PendingDeps)
		}
		// Finish the round so the next one's claimWave sees only its own jobs.
		for wave := claimWave(t, store); len(wave) > 0; wave = claimWave(t, store) {
			for _, j := range wave {
				_ = completeErr(store.Complete(ctx, holdOf(j), "w1"))
			}
		}
		if wf, _ := snapshot(t, store, w.ID); wf.Status != jobs.WorkflowSucceeded {
			t.Fatalf("round %d: workflow ended %s", round, wf.Status)
		}
	}
}

func countRows(t *testing.T, pool *pgxpool.Pool, table string) int {
	t.Helper()
	var n int
	if err := pool.QueryRow(context.Background(), "SELECT count(*) FROM "+table).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

// A workflow is stored whole or not at all.
func TestCreateWorkflowIsAtomic(t *testing.T) {
	pool := migratedDB(t)
	store := NewJobStore(pool)
	existing := createJobs(t, store, "noop", 1)[0]
	plan, err := jobs.NewWorkflow(jobs.WorkflowSpec{Name: "w", Jobs: []jobs.NodeSpec{
		dep("a", "noop"), dep("b", "noop", "a"), dep("c", "noop", "b")}})
	if err != nil {
		t.Fatal(err)
	}
	plan.Jobs[2].ID = existing // collides: the COPY of jobs fails on the primary key
	if _, err := store.CreateWorkflow(context.Background(), plan); err == nil {
		t.Fatal("create succeeded despite a duplicate job id")
	}
	if w, j, e := countRows(t, pool, "workflows"), countRows(t, pool, "jobs"), countRows(t, pool, "job_dependencies"); w != 0 || j != 1 || e != 0 {
		t.Errorf("after the failed create: %d workflows, %d jobs, %d edges; want 0, 1 (the old one), 0", w, j, e)
	}
}

func TestCreateWorkflowIdempotencyKey(t *testing.T) {
	pool := migratedDB(t)
	store := NewJobStore(pool)
	ctx := context.Background()
	plan := func(typ string) jobs.WorkflowPlan {
		p, err := jobs.NewWorkflow(jobs.WorkflowSpec{Name: "w", Jobs: []jobs.NodeSpec{dep("a", typ), dep("b", "noop", "a")}})
		if err != nil {
			t.Fatal(err)
		}
		if err := p.SetIdempotencyKey("nightly"); err != nil {
			t.Fatal(err)
		}
		return p
	}

	// Ten clients race to submit the same workflow under one key.
	results := make([]uuid.UUID, 10)
	var wg sync.WaitGroup
	for i := range results {
		wg.Add(1)
		go func() {
			defer wg.Done()
			w, err := store.CreateWorkflow(ctx, plan("noop"))
			if err != nil {
				t.Error(err)
			}
			results[i] = w.ID
		}()
	}
	wg.Wait()
	for _, id := range results {
		if id != results[0] {
			t.Fatalf("concurrent submissions returned different workflows: %v", results)
		}
	}
	if w, j := countRows(t, pool, "workflows"), countRows(t, pool, "jobs"); w != 1 || j != 2 {
		t.Errorf("%d workflows, %d jobs; want 1 and 2", w, j)
	}
	if _, err := store.CreateWorkflow(ctx, plan("etl.load")); !errors.Is(err, jobs.ErrIdempotencyConflict) {
		t.Errorf("different workflow under the same key: %v, want ErrIdempotencyConflict", err)
	}
}

// The schema refuses DAG states that the code must never produce.
func TestWorkflowConstraints(t *testing.T) {
	pool := migratedDB(t)
	store := NewJobStore(pool)
	ctx := context.Background()
	_, ids := newWorkflow(t, store, dep("a", "noop"), dep("b", "noop", "a"))
	standalone := createJobs(t, store, "noop", 1)[0]
	for name, sql := range map[string]string{
		"blocked without pending deps":  fmt.Sprintf("UPDATE jobs SET pending_deps = 0 WHERE id = '%s'", ids["b"]),
		"pending with pending deps":     fmt.Sprintf("UPDATE jobs SET status = 'pending' WHERE id = '%s'", ids["b"]),
		"standalone job blocked":        fmt.Sprintf("UPDATE jobs SET status = 'blocked', pending_deps = 1 WHERE id = '%s'", standalone),
		"skipped without finished_at":   fmt.Sprintf("UPDATE jobs SET status = 'skipped', pending_deps = 0 WHERE id = '%s'", ids["b"]),
		"self-loop":                     fmt.Sprintf("INSERT INTO job_dependencies VALUES ('%s', '%s')", ids["a"], ids["a"]),
		"duplicate name in a workflow":  fmt.Sprintf("UPDATE jobs SET name = 'a' WHERE id = '%s'", ids["b"]),
		"workflow job without a name":   fmt.Sprintf("UPDATE jobs SET name = NULL WHERE id = '%s'", ids["a"]),
		"succeeded with jobs remaining": "UPDATE workflows SET status = 'succeeded', finished_at = now()",
	} {
		if _, err := pool.Exec(ctx, sql); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}

func TestListWorkflows(t *testing.T) {
	store := NewJobStore(migratedDB(t))
	ctx := context.Background()
	var ids []uuid.UUID
	for i := range 3 {
		w, _ := newWorkflow(t, store, dep(fmt.Sprintf("job%d", i), "noop")) // distinct names: claimWave keys by name
		ids = append(ids, w.ID)
	}
	a := claimWave(t, store)
	for _, j := range a {
		if *j.WorkflowID == ids[1] {
			_ = completeErr(store.Complete(ctx, holdOf(j), "w1"))
		}
	}
	all, err := store.ListWorkflows(ctx, jobs.WorkflowFilter{Limit: 10})
	if err != nil || len(all) != 3 || all[0].ID != ids[2] {
		t.Fatalf("list: %v, %v", all, err)
	}
	page, _ := store.ListWorkflows(ctx, jobs.WorkflowFilter{Before: ids[2], Limit: 1})
	if len(page) != 1 || page[0].ID != ids[1] {
		t.Errorf("page after the newest: %v", page)
	}
	done, _ := store.ListWorkflows(ctx, jobs.WorkflowFilter{Status: jobs.WorkflowSucceeded, Limit: 10})
	if len(done) != 1 || done[0].ID != ids[1] {
		t.Errorf("succeeded filter: %v", done)
	}
	if _, _, err := store.GetWorkflow(ctx, uuid.Must(uuid.NewV7())); !errors.Is(err, jobs.ErrWorkflowNotFound) {
		t.Errorf("get unknown: %v", err)
	}
}
