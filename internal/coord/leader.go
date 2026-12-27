package coord

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
)

// Elector elects one process (of all that run an Elector with the same key)
// as leader, using a Redis key with a TTL as the lease:
//
//	SET key <my id> NX PX ttl       take it if nobody holds it
//	PEXPIRE key ttl, if GET == me    renew it while we do
//
// The holder renews every ttl/3. If it dies, the key expires and another
// process takes over within about ttl.
//
// What it is for, and what it is not. ForgeFlow uses it to stop N workers
// from all running the same maintenance queries: an optimisation. It is NOT
// safe as a mutual-exclusion lock for work that must never run twice. A
// leader that pauses (GC, VM migration) past its TTL keeps believing it
// leads while another process has taken over, and a Redis failover can lose
// the key. Correctness-critical leadership needs fencing tokens checked by
// the protected resource, exactly like job attempts in Phase 5. Here,
// two leaders at once is harmless: every maintenance query is an atomic,
// SKIP LOCKED update that is safe to run concurrently.
type Elector struct {
	rdb *redis.Client
	key string
	id  string
	ttl time.Duration
	log *slog.Logger

	mu         sync.Mutex
	leader     bool
	validUntil time.Time // local deadline of our lease, measured from send time
	degraded   bool      // Redis unreachable: leadership unknown
}

func NewElector(rdb *redis.Client, prefix, name, id string, ttl time.Duration, log *slog.Logger) *Elector {
	return &Elector{rdb: rdb, key: prefix + "leader:" + name, id: id, ttl: ttl,
		log: log.With("component", "elector", "role", name)}
}

// acquireOrRenew is atomic: GET-then-SET from Go would let two processes
// both see "free" and both take it.
var acquireOrRenew = redis.NewScript(`
local v = redis.call('GET', KEYS[1])
if v == false then
  redis.call('SET', KEYS[1], ARGV[1], 'PX', ARGV[2])
  return 1
end
if v == ARGV[1] then
  redis.call('PEXPIRE', KEYS[1], ARGV[2])
  return 1
end
return 0`)

// release deletes the key only if we still hold it; a plain DEL could
// delete a successor's lease.
var release = redis.NewScript(`
if redis.call('GET', KEYS[1]) == ARGV[1] then
  return redis.call('DEL', KEYS[1])
end
return 0`)

// IsLeader reports whether this process should act as leader now.
//
// Fail-open: when Redis is unreachable, leadership is unknown, and every
// process answers true, so maintenance keeps running (from everyone, as
// before Phase 8) rather than from no one.
func (e *Elector) IsLeader() bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.degraded || (e.leader && time.Now().Before(e.validUntil))
}

// Tick tries once to acquire or renew leadership.
func (e *Elector) Tick(ctx context.Context) {
	sent := time.Now()
	ctx, cancel := context.WithTimeout(ctx, min(time.Second, e.ttl/3))
	defer cancel()
	won, err := acquireOrRenew.Run(ctx, e.rdb, []string{e.key}, e.id, e.ttl.Milliseconds()).Int()

	e.mu.Lock()
	defer e.mu.Unlock()
	if err != nil {
		if !e.degraded {
			e.log.Warn("redis unreachable: leadership unknown, every worker runs maintenance", "err", err)
		}
		e.degraded, e.leader = true, false
		return
	}
	if e.degraded {
		e.log.Info("redis reachable again: leader election resumed")
	}
	e.degraded = false
	switch {
	case won == 1 && !e.leader:
		e.log.Info("became leader", "ttl", e.ttl.String())
	case won == 0 && e.leader:
		e.log.Warn("lost leadership to another process")
	}
	e.leader = won == 1
	if e.leader {
		e.validUntil = sent.Add(e.ttl)
	}
}

// Run ticks every ttl/3 until ctx is cancelled, then gives leadership up so
// another process can take over at once instead of after the TTL.
func (e *Elector) Run(ctx context.Context) {
	t := time.NewTicker(e.ttl / 3)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			e.resign()
			return
		case <-t.C:
			e.Tick(ctx)
		}
	}
}

func (e *Elector) resign() {
	e.mu.Lock()
	wasLeader := e.leader
	e.leader = false
	e.mu.Unlock()
	if !wasLeader {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := release.Run(ctx, e.rdb, []string{e.key}, e.id).Err(); err != nil {
		e.log.Warn("could not resign leadership; it expires on its own", "err", err)
		return
	}
	e.log.Info("resigned leadership")
}
