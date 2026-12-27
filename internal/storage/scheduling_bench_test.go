package storage

// Benchmarks: cost of one claim decision as the queue grows.
//
//	FORGEFLOW_TEST_DATABASE_URL=... go test -run '^$' -bench BenchmarkClaimDecision -benchtime 50x ./internal/storage
//
// Each iteration runs the policy's pick query (SELECT ... FOR UPDATE SKIP
// LOCKED) in a transaction and rolls it back. Row locks taken by FOR UPDATE
// do not create new row versions, so the queue is identical for every
// iteration and the table does not bloat while we measure.

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"forgeflow/internal/scheduler"
)

// naiveAgingPick is the obvious aging query, kept here only as a baseline:
// compute effective priority for every pending row, sort, take one. No index
// can serve ORDER BY on an expression of now(), so its cost is O(pending).
const naiveAgingPick = `SELECT id FROM jobs
	WHERE status = 'pending' AND type = ANY($2)
	ORDER BY priority + $3::float8 * extract(epoch FROM now() - created_at)::float8 DESC, created_at, id
	LIMIT 1 FOR UPDATE SKIP LOCKED`

func BenchmarkClaimDecision(b *testing.B) {
	aging := scheduler.Policy{Kind: scheduler.Aging, AgingInterval: time.Minute}
	type variant struct {
		name string
		sql  string
		args []any
	}
	var variants []variant
	for _, p := range []scheduler.Policy{{Kind: scheduler.FIFO}, {Kind: scheduler.Priority}, aging} {
		sql, args, err := pickQuery(p)
		if err != nil {
			b.Fatal(err)
		}
		variants = append(variants, variant{string(p.Kind), sql, args})
	}
	variants = append(variants, variant{"aging_naive", naiveAgingPick, []any{aging.AgingRate()}})

	for _, depth := range []int{1_000, 10_000, 100_000, 1_000_000} {
		pool := migratedDB(b)
		fillQueue(b, pool, depth)

		for _, v := range variants {
			// $1 (worker id) is unused by a bare pick query; the CTE gives
			// Postgres its type so the parameter list stays identical.
			sql := "WITH _w AS (SELECT $1::text) " + v.sql
			args := append([]any{"bench", []string{"a"}}, v.args...)

			if depth == 1_000_000 {
				logPlan(b, pool, v.name, sql, args)
			}
			b.Run(fmt.Sprintf("%s/pending=%d", v.name, depth), func(b *testing.B) {
				ctx := context.Background()
				for b.Loop() {
					err := pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
						var id any
						if err := tx.QueryRow(ctx, sql, args...).Scan(&id); err != nil {
							return err
						}
						return errRollback // always roll back
					})
					if err != errRollback {
						b.Fatal(err)
					}
				}
			})
		}
	}
}

var errRollback = fmt.Errorf("rollback")

// fillQueue inserts depth pending jobs with uniform random priority and a
// wait time spread over the last two hours, then refreshes planner stats.
func fillQueue(b *testing.B, pool *pgxpool.Pool, depth int) {
	b.Helper()
	ctx := context.Background()
	start := time.Now()
	_, err := pool.Exec(ctx, `
		INSERT INTO jobs (id, type, priority, created_at)
		SELECT gen_random_uuid(), 'a', floor(random() * 10)::int, now() - random() * interval '2 hours'
		FROM generate_series(1, $1)`, depth)
	if err == nil {
		_, err = pool.Exec(ctx, "VACUUM ANALYZE jobs")
	}
	if err != nil {
		b.Fatal(err)
	}
	b.Logf("filled %d pending jobs in %s", depth, time.Since(start).Round(time.Millisecond))
}

// logPlan prints the executed plan with buffer counts: how many 8 KiB pages
// each query had to touch to make one decision.
func logPlan(b *testing.B, pool *pgxpool.Pool, name, sql string, args []any) {
	b.Helper()
	ctx := context.Background()
	_ = pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		rows, err := tx.Query(ctx, "EXPLAIN (ANALYZE, BUFFERS, COSTS OFF, TIMING OFF) "+sql, args...)
		if err != nil {
			b.Fatal(err)
		}
		lines, err := pgx.CollectRows(rows, pgx.RowTo[string])
		if err != nil {
			b.Fatal(err)
		}
		b.Logf("PLAN %s @ 1M pending:\n    %s", name, strings.Join(lines, "\n    "))
		return errRollback
	})
}
