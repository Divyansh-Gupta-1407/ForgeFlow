package storage

import (
	"context"
	"fmt"
	"math/rand/v2"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"forgeflow/internal/jobs"
	"forgeflow/internal/scheduler"
)

var (
	priorityPolicy = scheduler.Policy{Kind: scheduler.Priority}
	agingPerMinute = scheduler.Policy{Kind: scheduler.Aging, AgingInterval: time.Minute}
)

// insertAged inserts a pending job with the given priority that has been
// waiting for `waited`. Backdating created_at lets tests simulate hours of
// queueing instantly.
func insertAged(t testing.TB, pool *pgxpool.Pool, typ string, priority int, waited time.Duration) uuid.UUID {
	t.Helper()
	id := uuid.Must(uuid.NewV7())
	_, err := pool.Exec(context.Background(),
		"INSERT INTO jobs (id, type, priority, created_at) VALUES ($1, $2, $3, now() - $4::interval)",
		id, typ, priority, fmt.Sprintf("%d microseconds", waited.Microseconds()))
	if err != nil {
		t.Fatal(err)
	}
	return id
}

// drain claims until the queue is empty and returns the claim order.
func drain(t *testing.T, store *JobStore, types []string, p scheduler.Policy) []uuid.UUID {
	t.Helper()
	var order []uuid.UUID
	for {
		j, ok, err := store.Claim(context.Background(), claimReq("w1", types, p))
		if err != nil {
			t.Fatal(err)
		}
		if !ok {
			return order
		}
		order = append(order, j.ID)
	}
}

// The SQL implementation of every policy must claim jobs in exactly the
// order the Go specification (scheduler.Policy.Before) defines. Random
// priorities and wait times; a second job type checks the type filter.
func TestClaimOrderMatchesPolicySpec(t *testing.T) {
	policies := []scheduler.Policy{
		{Kind: scheduler.FIFO},
		priorityPolicy,
		agingPerMinute,
		{Kind: scheduler.Aging, AgingInterval: 5 * time.Second}, // aggressive aging
	}
	for _, p := range policies {
		t.Run(p.String(), func(t *testing.T) {
			pool := migratedDB(t)
			store := NewJobStore(pool)
			ctx := context.Background()
			rng := rand.New(rand.NewPCG(42, uint64(len(p.String()))))

			for range 150 {
				typ := "a"
				if rng.IntN(4) == 0 {
					typ = "b" // never claimed below
				}
				insertAged(t, pool, typ, rng.IntN(10), time.Duration(rng.Int64N(int64(2*time.Hour))))
			}

			// Read the jobs back so the spec sees the exact stored timestamps.
			all, err := store.List(ctx, jobs.ListFilter{Status: jobs.StatusPending, Limit: 1000})
			if err != nil {
				t.Fatal(err)
			}
			var want []jobs.Job
			for _, j := range all {
				if j.Type == "a" {
					want = append(want, j)
				}
			}
			now := time.Now()
			slices.SortFunc(want, func(a, b jobs.Job) int {
				if p.Before(a, b, now) {
					return -1
				}
				return 1
			})

			got := drain(t, store, []string{"a"}, p)
			if len(got) != len(want) {
				t.Fatalf("claimed %d jobs, want %d", len(got), len(want))
			}
			for i := range want {
				if got[i] != want[i].ID {
					t.Fatalf("claim #%d: got %s, spec says %s (priority %d, created %s)",
						i, got[i], want[i].ID, want[i].Priority, want[i].CreatedAt.Format(time.TimeOnly))
				}
			}
		})
	}
}

// The motivating scenario. One priority-0 job has waited 15 minutes; twenty
// fresh priority-9 jobs arrive.
//
//   - priority: the old job is claimed LAST (it would starve if urgent work
//     kept arriving).
//   - aging, +1/min: its effective priority is 0 + 15 = 15 > 9, so it runs FIRST.
//   - aging, +1/hour: 0 + 0.25 < 9, so aging that slow behaves like priority.
func TestStarvationAndAging(t *testing.T) {
	for _, tc := range []struct {
		policy   scheduler.Policy
		wantSlot int // position at which the old low-priority job is claimed
	}{
		{priorityPolicy, 20},
		{agingPerMinute, 0},
		{scheduler.Policy{Kind: scheduler.Aging, AgingInterval: time.Hour}, 20},
		{scheduler.Policy{Kind: scheduler.FIFO}, 0},
	} {
		t.Run(tc.policy.String(), func(t *testing.T) {
			pool := migratedDB(t)
			old := insertAged(t, pool, "a", 0, 15*time.Minute)
			for range 20 {
				insertAged(t, pool, "a", 9, 0)
			}
			order := drain(t, NewJobStore(pool), []string{"a"}, tc.policy)
			if got := slices.Index(order, old); got != tc.wantSlot {
				t.Errorf("old priority-0 job claimed at position %d, want %d", got, tc.wantSlot)
			}
		})
	}
}

// Priority and aging claims must be as safe under contention as FIFO's:
// every job claimed exactly once. Aging locks one candidate per priority
// level, so this also checks that the extra locks cause no double claims
// and no lost jobs.
func TestPolicyClaimsConcurrentlyNoDuplicates(t *testing.T) {
	for _, p := range []scheduler.Policy{priorityPolicy, agingPerMinute} {
		t.Run(p.String(), func(t *testing.T) {
			pool := migratedDB(t)
			store := NewJobStore(pool)
			const nJobs = 300
			for i := range nJobs {
				insertAged(t, pool, "a", i%10, time.Duration(i)*time.Second)
			}

			var (
				mu     sync.Mutex
				claims = map[uuid.UUID]int{}
				wg     sync.WaitGroup
			)
			for w := range 20 {
				wg.Go(func() {
					for {
						j, ok, err := store.Claim(context.Background(), claimReq(fmt.Sprint("w", w), []string{"a"}, p))
						if err != nil {
							t.Error(err)
							return
						}
						if !ok {
							return
						}
						mu.Lock()
						claims[j.ID]++
						mu.Unlock()
					}
				})
			}
			wg.Wait()

			if len(claims) != nJobs {
				t.Errorf("claimed %d distinct jobs, want %d", len(claims), nJobs)
			}
			for id, n := range claims {
				if n > 1 {
					t.Fatalf("job %s claimed %d times", id, n)
				}
			}
		})
	}
}

func TestPriorityRoundTripsThroughStore(t *testing.T) {
	store := NewJobStore(migratedDB(t))
	j, _ := jobs.New("noop", nil, 8)
	created, err := store.Create(context.Background(), j)
	if err != nil {
		t.Fatal(err)
	}
	if created.Priority != 8 {
		t.Errorf("priority = %d, want 8", created.Priority)
	}
}

func TestPriorityConstraint(t *testing.T) {
	pool := migratedDB(t)
	for _, p := range []int{-1, 10} {
		_, err := pool.Exec(context.Background(),
			"INSERT INTO jobs (id, type, priority) VALUES ($1, 'noop', $2)", uuid.Must(uuid.NewV7()), p)
		if err == nil {
			t.Errorf("priority %d: expected CHECK violation", p)
		}
	}
}
