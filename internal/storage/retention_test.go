package storage

import (
	"context"
	"strings"
	"testing"
	"testing/fstest"
	"time"
)

// Retention deletes only succeeded work past the cutoff: standalone jobs,
// and whole succeeded workflows with everything that hangs off them. Recent
// successes, dead letters, live jobs and failed workflows stay.
func TestDeleteFinished(t *testing.T) {
	pool := migratedDB(t)
	ctx := context.Background()
	s := NewJobStore(pool)
	exec := func(sql string, args ...any) {
		t.Helper()
		if _, err := pool.Exec(ctx, sql, args...); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
	}
	// Standalone jobs: name -> (status, finished how long ago).
	exec(`
		INSERT INTO jobs (id, type, payload, status, worker_id, started_at, finished_at, attempt, idempotency_key)
		SELECT gen_random_uuid(), 'noop', '{}', s, CASE WHEN s <> 'pending' THEN 'w' END,
		       CASE WHEN s <> 'pending' THEN now() END,
		       CASE WHEN s <> 'pending' THEN now() - age END,
		       CASE WHEN s <> 'pending' THEN 1 ELSE 0 END, key
		  FROM (VALUES ('succeeded', interval '10 days', 'old-1'), ('succeeded', interval '8 days', 'old-2'),
		               ('succeeded', interval '1 day', 'recent'), ('failed', interval '30 days', 'dead-letter'),
		               ('pending', interval '0', 'queued')) v(s, age, key)`)
	// Workflows: an old succeeded one (2 jobs, an edge, a step record), and
	// an old failed one, which must stay.
	for _, w := range []struct{ id, status string }{
		{"00000000-0000-0000-0000-00000000aaaa", "succeeded"},
		{"00000000-0000-0000-0000-00000000bbbb", "failed"},
	} {
		succeeded := map[string]int{"succeeded": 2, "failed": 1}[w.status]
		exec(`INSERT INTO workflows (id, name, status, total_jobs, succeeded_jobs, request_hash, finished_at)
		      VALUES ($1, 'wf', $2, 2, $3, '\x00', now() - interval '10 days')`, w.id, w.status, succeeded)
		exec(`INSERT INTO jobs (id, type, payload, status, worker_id, started_at, finished_at, attempt, workflow_id, name)
		      VALUES (gen_random_uuid(), 'noop', '{}', 'succeeded', 'w', now(), now() - interval '10 days', 1, $1, 'a'),
		             (gen_random_uuid(), 'noop', '{}', $2, 'w', now(), now() - interval '10 days', 1, $1, 'b')`, w.id, w.status)
		exec(`INSERT INTO job_dependencies (job_id, depends_on)
		      SELECT b.id, a.id FROM jobs a, jobs b WHERE a.workflow_id = $1 AND a.name = 'a' AND b.workflow_id = $1 AND b.name = 'b'`, w.id)
		exec(`INSERT INTO job_steps (job_id, name, result, attempt)
		      SELECT id, 'step', '1', 1 FROM jobs WHERE workflow_id = $1 AND name = 'a'`, w.id)
	}

	// Batches of 1 job: three calls are needed for the 2 old jobs.
	total := 0
	for range 5 {
		n, err := s.DeleteFinished(ctx, 7*24*time.Hour, 1)
		if err != nil {
			t.Fatal(err)
		}
		total += n
	}
	if total != 4 { // old-1, old-2, and the old succeeded workflow's 2 jobs
		t.Errorf("deleted %d jobs, want 4", total)
	}

	var left []string
	rows, _ := pool.Query(ctx, `SELECT coalesce(idempotency_key, 'wf-' || right(workflow_id::text, 4) || '-' || name) FROM jobs ORDER BY 1`)
	for rows.Next() {
		var k string
		_ = rows.Scan(&k)
		left = append(left, k)
	}
	if got, want := strings.Join(left, " "), "dead-letter queued recent wf-bbbb-a wf-bbbb-b"; got != want {
		t.Errorf("jobs left: %s, want %s", got, want)
	}
	var workflows, edges, steps int
	_ = pool.QueryRow(ctx, `SELECT (SELECT count(*) FROM workflows), (SELECT count(*) FROM job_dependencies), (SELECT count(*) FROM job_steps)`).
		Scan(&workflows, &edges, &steps)
	if workflows != 1 || edges != 1 || steps != 1 {
		t.Errorf("left %d workflows, %d edges, %d steps; want only the failed workflow's 1 each", workflows, edges, steps)
	}

	// The key of a deleted job is free again.
	exec(`INSERT INTO jobs (id, type, payload, status, idempotency_key) VALUES (gen_random_uuid(), 'noop', '{}', 'pending', 'old-1')`)
}

// A no-transaction migration runs CREATE INDEX CONCURRENTLY (refused inside
// a transaction), is recorded once, and is skipped the next time.
func TestNoTransactionMigration(t *testing.T) {
	pool := newTestDB(t)
	ctx := context.Background()
	fsys := fstest.MapFS{
		"0001_t.sql": {Data: []byte("CREATE TABLE t (id int);")},
		"0002_idx.sql": {Data: []byte(noTransactionMarker + "\n-- a comment; with a semicolon\n" +
			"CREATE INDEX CONCURRENTLY IF NOT EXISTS t_id_idx ON t (id);\n")},
	}
	for range 2 {
		if err := Migrate(ctx, pool, fsys, quiet); err != nil {
			t.Fatal(err)
		}
	}
	var valid bool
	if err := pool.QueryRow(ctx, `SELECT indisvalid FROM pg_index WHERE indexrelid = 't_id_idx'::regclass`).Scan(&valid); err != nil || !valid {
		t.Fatalf("index t_id_idx: valid=%v err=%v", valid, err)
	}
	var n int
	_ = pool.QueryRow(ctx, `SELECT count(*) FROM schema_migrations`).Scan(&n)
	if n != 2 {
		t.Errorf("schema_migrations has %d rows, want 2", n)
	}
	// Without the marker, PostgreSQL refuses: the reason the marker exists.
	err := Migrate(ctx, pool, fstest.MapFS{"0003_x.sql": {Data: []byte("CREATE INDEX CONCURRENTLY t_id2_idx ON t (id);")}}, quiet)
	if err == nil || !strings.Contains(err.Error(), "transaction block") {
		t.Errorf("CONCURRENTLY inside a transaction: err = %v, want PostgreSQL's refusal", err)
	}
}

func TestNoTransactionMigrationMustBeOneStatement(t *testing.T) {
	_, err := loadMigrations(fstest.MapFS{"0001_two.sql": {Data: []byte(noTransactionMarker +
		"\nCREATE INDEX CONCURRENTLY a ON t (x);\nCREATE INDEX CONCURRENTLY b ON t (y);")}})
	if err == nil || !strings.Contains(err.Error(), "exactly one statement") {
		t.Errorf("err = %v, want a one-statement error", err)
	}
	for sql, want := range map[string]int{
		"SELECT 1;":                        1,
		"SELECT 1":                         1,
		"-- x; y\nSELECT 1; -- z;\n":       1,
		"SELECT 1; SELECT 2":               2,
		"CREATE INDEX a ON t (x);\n\n  \n": 1,
	} {
		if got := statementCount(sql); got != want {
			t.Errorf("statementCount(%q) = %d, want %d", sql, got, want)
		}
	}
}
