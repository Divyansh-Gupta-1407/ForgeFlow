package coord

import (
	"context"
	"io"
	"log/slog"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
)

var quiet = slog.New(slog.NewTextHandler(io.Discard, nil))

// testRedis returns a client and a key prefix unique to this test, so tests
// can run in parallel against one Redis without seeing each other's keys.
// Skipped unless FORGEFLOW_TEST_REDIS_URL is set.
func testRedis(t *testing.T) (*redis.Client, string) {
	t.Helper()
	url := os.Getenv("FORGEFLOW_TEST_REDIS_URL")
	if url == "" {
		t.Skip("FORGEFLOW_TEST_REDIS_URL not set")
	}
	rdb, err := Connect(context.Background(), url, quiet)
	if err != nil {
		t.Fatal(err)
	}
	if err := rdb.Ping(context.Background()).Err(); err != nil {
		t.Fatalf("redis: %v", err)
	}
	prefix := "test:" + uuid.NewString()[:8] + ":"
	t.Cleanup(func() {
		ctx := context.Background()
		keys, _ := rdb.Keys(ctx, prefix+"*").Result()
		if len(keys) > 0 {
			rdb.Del(ctx, keys...)
		}
		rdb.Close()
	})
	return rdb, prefix
}

// unreachable is a client for a port nothing listens on.
func unreachable(t *testing.T) *redis.Client {
	rdb, err := Connect(context.Background(), "redis://127.0.0.1:1/0", quiet)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { rdb.Close() })
	return rdb
}

// collector records wake-ups.
type collector struct {
	mu  sync.Mutex
	got []string
}

func (c *collector) add(s string) { c.mu.Lock(); c.got = append(c.got, s); c.mu.Unlock() }
func (c *collector) snapshot() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]string(nil), c.got...)
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func count(xs []string, x string) int {
	n := 0
	for _, v := range xs {
		if v == x {
			n++
		}
	}
	return n
}

func TestNotifierDeliversWakeUps(t *testing.T) {
	rdb, prefix := testRedis(t)
	n := NewNotifier(rdb, prefix, quiet)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var c collector
	go n.Listen(ctx, c.add)

	// Subscribing announces "*": anything published before we subscribed
	// was missed, so the pool should look once.
	waitFor(t, "subscription", func() bool { return count(c.snapshot(), AnyType) == 1 })
	n.Notify(ctx, "email.send")
	n.Notify(ctx, "report")
	waitFor(t, "two wake-ups", func() bool { return len(c.snapshot()) == 3 })
	if got := c.snapshot(); got[1] != "email.send" || got[2] != "report" {
		t.Fatalf("wake-ups = %v", got)
	}

	// Another prefix (another environment) is not heard.
	NewNotifier(rdb, prefix+"other:", quiet).Notify(ctx, "email.send")
	time.Sleep(50 * time.Millisecond)
	if len(c.snapshot()) != 3 {
		t.Fatalf("heard another prefix's wake-up: %v", c.snapshot())
	}
}

// When the subscription's connection dies, messages published meanwhile are
// lost. The listener must resubscribe by itself and announce "*" again, so
// the pool checks for whatever it missed.
func TestNotifierResubscribesAfterConnectionLoss(t *testing.T) {
	rdb, prefix := testRedis(t)
	n := NewNotifier(rdb, prefix, quiet)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var c collector
	go n.Listen(ctx, c.add)
	waitFor(t, "subscription", func() bool { return count(c.snapshot(), AnyType) == 1 })

	if err := rdb.Do(ctx, "CLIENT", "KILL", "TYPE", "pubsub").Err(); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "resubscription", func() bool { return count(c.snapshot(), AnyType) == 2 })
	n.Notify(ctx, "after-reconnect")
	waitFor(t, "wake-up after reconnect", func() bool { return count(c.snapshot(), "after-reconnect") == 1 })
}

func TestNotifyWithoutRedisDoesNotBlock(t *testing.T) {
	n := NewNotifier(unreachable(t), "x:", quiet)
	start := time.Now()
	n.Notify(context.Background(), "email.send")
	if d := time.Since(start); d > time.Second {
		t.Fatalf("Notify took %s with Redis down; it must give up quickly", d)
	}
}

func leaders(es []*Elector) int {
	n := 0
	for _, e := range es {
		if e.IsLeader() {
			n++
		}
	}
	return n
}

func TestElectorElectsExactlyOne(t *testing.T) {
	rdb, prefix := testRedis(t)
	ctx := context.Background()
	es := make([]*Elector, 5)
	for i := range es {
		es[i] = NewElector(rdb, prefix, "maintenance", "w"+string(rune('0'+i)), 3*time.Second, quiet)
	}
	// All five race for the key at once.
	var wg sync.WaitGroup
	for _, e := range es {
		wg.Go(func() { e.Tick(ctx) })
	}
	wg.Wait()
	if n := leaders(es); n != 1 {
		t.Fatalf("%d leaders after a concurrent election, want 1", n)
	}
	// Renewals keep the same leader.
	var first *Elector
	for _, e := range es {
		if e.IsLeader() {
			first = e
		}
	}
	for range 3 {
		for _, e := range es {
			e.Tick(ctx)
		}
	}
	if !first.IsLeader() || leaders(es) != 1 {
		t.Fatal("leadership changed hands while the leader kept renewing")
	}

	// The leader resigns (graceful shutdown): someone else takes over at
	// the next tick, without waiting for the TTL.
	first.resign()
	if first.IsLeader() {
		t.Fatal("still leader after resigning")
	}
	for _, e := range es {
		if e != first {
			e.Tick(ctx)
		}
	}
	if n := leaders(es); n != 1 {
		t.Fatalf("%d leaders after resignation, want 1", n)
	}
}

// A leader that dies (stops renewing, no resignation) is replaced once its
// key expires, and it stops believing it leads once its own lease runs out.
func TestElectorFailoverAfterTTL(t *testing.T) {
	rdb, prefix := testRedis(t)
	ctx := context.Background()
	ttl := 1500 * time.Millisecond
	a := NewElector(rdb, prefix, "m", "a", ttl, quiet)
	b := NewElector(rdb, prefix, "m", "b", ttl, quiet)
	a.Tick(ctx)
	b.Tick(ctx)
	if !a.IsLeader() || b.IsLeader() {
		t.Fatal("a should lead")
	}
	start := time.Now()
	// a "freezes": no more ticks. b keeps trying.
	for !b.IsLeader() {
		if time.Since(start) > 3*ttl {
			t.Fatal("b never took over")
		}
		time.Sleep(100 * time.Millisecond)
		b.Tick(ctx)
	}
	took := time.Since(start)
	if took < ttl-200*time.Millisecond {
		t.Fatalf("b took over after %s, before a's TTL (%s) ran out", took, ttl)
	}
	// a's local view lapsed too (it counted from when it sent its renewal).
	if a.IsLeader() {
		t.Fatal("frozen leader still believes it leads after its TTL")
	}
	// a wakes up and ticks: it learns it lost.
	a.Tick(ctx)
	if a.IsLeader() || !b.IsLeader() {
		t.Fatal("after waking, a should know b leads")
	}
}

// Without Redis, leadership is unknown and everyone acts: maintenance runs
// on every worker (safe) rather than on none.
func TestElectorFailsOpen(t *testing.T) {
	e := NewElector(unreachable(t), "x:", "m", "a", 3*time.Second, quiet)
	e.Tick(context.Background())
	if !e.IsLeader() {
		t.Fatal("with Redis unreachable, IsLeader must be true (fail-open)")
	}
}

func TestParseRateLimits(t *testing.T) {
	got, err := ParseRateLimits(" email.send=10/s ,report=100/m,,x=1/h")
	if err != nil || len(got) != 3 || got[0] != (RateLimit{"email.send", 10, time.Second}) ||
		got[1].Per != time.Minute || got[2].Per != time.Hour {
		t.Fatalf("got %v, %v", got, err)
	}
	if got, err := ParseRateLimits(""); err != nil || got != nil {
		t.Fatalf("empty: %v, %v", got, err)
	}
	for _, bad := range []string{"a", "a=1", "a=x/s", "a=0/s", "a=1/d", "=1/s", "a=1/s,a=2/s"} {
		if _, err := ParseRateLimits(bad); err == nil {
			t.Errorf("%q: no error", bad)
		}
	}
}

func TestLimiterBurstThenRefill(t *testing.T) {
	rdb, prefix := testRedis(t)
	ctx := context.Background()
	l := NewLimiter(rdb, prefix, []RateLimit{{"email", 5, time.Second}})

	for i := range 5 {
		allowed, held, _, err := l.Acquire(ctx, []string{"email", "noop"})
		if err != nil || len(held) != 1 || len(allowed) != 2 {
			t.Fatalf("take %d: allowed=%v held=%v err=%v", i+1, allowed, held, err)
		}
	}
	// Bucket empty: email is held back, unlimited noop still allowed.
	allowed, held, retry, err := l.Acquire(ctx, []string{"email", "noop"})
	if err != nil || len(held) != 0 || len(allowed) != 1 || allowed[0] != "noop" {
		t.Fatalf("6th: allowed=%v held=%v err=%v", allowed, held, err)
	}
	if retry <= 0 || retry > 200*time.Millisecond {
		t.Fatalf("retryAfter = %s, want (0, 200ms] at 5/s", retry)
	}
	time.Sleep(retry + 20*time.Millisecond)
	if _, held, _, _ := l.Acquire(ctx, []string{"email"}); len(held) != 1 {
		t.Fatal("no token after waiting retryAfter")
	}

	// A refunded token can be taken again immediately.
	if _, held, _, _ := l.Acquire(ctx, []string{"email"}); len(held) != 0 {
		t.Fatal("bucket should be empty again")
	}
	if err := l.Refund(ctx, []string{"email"}); err != nil {
		t.Fatal(err)
	}
	if _, held, _, _ := l.Acquire(ctx, []string{"email"}); len(held) != 1 {
		t.Fatal("refunded token not available")
	}
}

// The point of a shared bucket: many workers hammering it together still
// get at most the configured rate in total.
func TestLimiterHoldsUnderConcurrency(t *testing.T) {
	rdb, prefix := testRedis(t)
	limit := RateLimit{"email", 20, time.Second}
	var granted atomic.Int64
	start := time.Now()
	var wg sync.WaitGroup
	for w := range 16 { // 16 "workers", each with its own Limiter
		l := NewLimiter(rdb, prefix, []RateLimit{limit})
		_ = w
		wg.Go(func() {
			for time.Since(start) < 1500*time.Millisecond {
				if _, held, _, err := l.Acquire(context.Background(), []string{"email"}); err == nil && len(held) == 1 {
					granted.Add(1)
				}
			}
		})
	}
	wg.Wait()
	elapsed := time.Since(start).Seconds()
	maxAllowed := float64(limit.Count) + float64(limit.Count)*elapsed // burst + refill
	if g := float64(granted.Load()); g > maxAllowed+1 || g < float64(limit.Count) {
		t.Fatalf("granted %v in %.2fs; want between %d and %.0f", g, elapsed, limit.Count, maxAllowed)
	}
	t.Logf("16 workers, 20/s limit: %d granted in %.2fs (max allowed %.0f)", granted.Load(), elapsed, maxAllowed)
}

func TestLimiterFailsOpen(t *testing.T) {
	l := NewLimiter(unreachable(t), "x:", []RateLimit{{"email", 1, time.Second}})
	allowed, held, _, err := l.Acquire(context.Background(), []string{"email", "noop"})
	if err == nil || len(allowed) != 2 || len(held) != 0 {
		t.Fatalf("allowed=%v held=%v err=%v; want both allowed, nothing held, an error", allowed, held, err)
	}
	// No limited types: Redis is not even asked.
	if allowed, _, _, err := l.Acquire(context.Background(), []string{"noop"}); err != nil || len(allowed) != 1 {
		t.Fatalf("unlimited only: %v %v", allowed, err)
	}
}
