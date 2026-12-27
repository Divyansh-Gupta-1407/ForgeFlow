// Package coord is ForgeFlow's Redis-backed coordination layer (Phase 8).
//
// The rule for everything in this package: Redis may make the system faster
// or cheaper, never correct. PostgreSQL stays the only source of truth, so
// every feature here degrades to the Phase 7 behaviour when Redis is
// unreachable, and losing all of Redis's data loses no job:
//
//   - Notifier: wake idle workers when a job becomes claimable, instead of
//     waiting for their next poll. A lost message only costs latency,
//     because workers keep a (slower) fallback poll.
//   - Elector: elect one worker to run queue maintenance (recovery,
//     retry promotion), instead of every worker doing it. Without Redis,
//     every worker does it again, which is safe (it always was).
//   - Limiter: per-job-type rate limits shared by the whole fleet. Without
//     Redis, limits are not enforced (fail-open, logged).
package coord

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/redis/go-redis/v9"
)

// Connect parses a redis:// URL and returns a client. Unlike the database,
// an unreachable Redis is not fatal: the client reconnects on its own, and
// until then every feature here runs in its degraded mode. So a failed
// startup ping is logged, not returned. Only a malformed URL is an error.
func Connect(ctx context.Context, url string, log *slog.Logger) (*redis.Client, error) {
	// go-redis writes its own plain-text lines to stderr (e.g. on every
	// failed dial), which would break our one-JSON-object-per-line logs.
	// Route them through slog at debug level: our own code already reports
	// Redis trouble once, as a warning, with context.
	redis.SetLogger(slogAdapter{log.With("component", "go-redis")})

	opt, err := redis.ParseURL(url)
	if err != nil {
		return nil, fmt.Errorf("parse FORGEFLOW_REDIS_URL: %w", err)
	}
	// Short timeouts: a coordination hint that arrives late is worthless,
	// and a slow Redis must never hold up job execution.
	opt.DialTimeout = 2 * time.Second
	opt.ReadTimeout = time.Second
	opt.WriteTimeout = time.Second
	opt.MaxRetries = 1
	rdb := redis.NewClient(opt)

	pctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	if err := rdb.Ping(pctx).Err(); err != nil {
		log.Warn("redis unreachable at startup; coordination degraded until it is reachable",
			"addr", opt.Addr, "err", err)
	} else {
		log.Info("connected to redis", "addr", opt.Addr, "db", opt.DB)
	}
	return rdb, nil
}

type slogAdapter struct{ log *slog.Logger }

func (a slogAdapter) Printf(ctx context.Context, format string, v ...any) {
	a.log.DebugContext(ctx, fmt.Sprintf(format, v...))
}
