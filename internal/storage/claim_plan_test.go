package storage

import (
	"context"
	"encoding/json"
	"testing"
)

// TestClaimCostIgnoresFinishedJobs pins the claim queries' access paths.
// A claim must cost about the same whether 0 or 100,000 jobs have
// finished before it: finished jobs are history, not queue.
//
// The trap it guards against (Phase 11, migration 0008): with a backlog,
// the planner served FIFO's ORDER BY id from the primary key, filtering on
// status. FIFO finishes the oldest ids first, so the walk stepped over every
// finished job before reaching a pending one: 61,878 rows, 30 ms per claim,
// throughput 849 -> 77 jobs/s. Correct results, so only a cost check sees it.
//
// The shape that triggers it is reproduced here: the oldest half of the
// table finished, the newer half still pending, fresh statistics.
func TestClaimCostIgnoresFinishedJobs(t *testing.T) {
	pool := migratedDB(t)
	ctx := context.Background()
	const n = 40000
	_, err := pool.Exec(ctx, `
		INSERT INTO jobs (id, type, payload, status, priority, created_at, updated_at,
		                  worker_id, started_at, finished_at, attempt)
		SELECT lpad(to_hex(i), 32, '0')::uuid, 'noop', '{}',
		       CASE WHEN i <= $1 / 2 THEN 'succeeded' ELSE 'pending' END,
		       i % 10,
		       now() - ($1 - i) * interval '1 ms', now() - ($1 - i) * interval '1 ms',
		       CASE WHEN i <= $1 / 2 THEN 'w' END,
		       CASE WHEN i <= $1 / 2 THEN now() END,
		       CASE WHEN i <= $1 / 2 THEN now() END,
		       CASE WHEN i <= $1 / 2 THEN 1 ELSE 0 END
		  FROM generate_series(1, $1::int) i`, n)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, "ANALYZE jobs"); err != nil {
		t.Fatal(err)
	}

	for _, p := range []struct {
		name string
		sql  func() (string, []any, error)
	}{
		{"fifo", func() (string, []any, error) { return pickQuery(fifo) }},
		{"priority", func() (string, []any, error) { return pickQuery(priorityPolicy) }},
		{"aging", func() (string, []any, error) { return pickQuery(agingPerMinute) }},
	} {
		pick, extra, err := p.sql()
		if err != nil {
			t.Fatal(err)
		}
		// The pick subqueries do not use $1 (the worker id); the unused CTE
		// gives it a type so the statement can be planned with real params.
		args := append([]any{"w", []string{"noop"}}, extra...)
		tx, err := pool.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		var out []byte
		err = tx.QueryRow(ctx, "EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) WITH unused AS (SELECT $1::text) "+pick, args...).Scan(&out)
		_ = tx.Rollback(ctx) // releases the row locks the pick took
		if err != nil {
			t.Fatalf("%s: %v", p.name, err)
		}
		var plan []struct {
			Plan struct {
				Hit  int `json:"Shared Hit Blocks"`
				Read int `json:"Shared Read Blocks"`
			}
		}
		if err := json.Unmarshal(out, &plan); err != nil {
			t.Fatal(err)
		}
		// Measured with the fix: fifo and priority read a handful of pages,
		// aging (10 probes) a few dozen. The bad plan read ~50,000.
		pages := plan[0].Plan.Hit + plan[0].Plan.Read
		if pages > 300 {
			t.Errorf("%s claim read %d pages with %d finished jobs ahead of the queue: it is scanning history, not the queue\n%s",
				p.name, pages, n/2, out)
		} else {
			t.Logf("%s claim: %d pages", p.name, pages)
		}
	}
}
