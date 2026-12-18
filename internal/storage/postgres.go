// Package storage owns every interaction with PostgreSQL, ForgeFlow's source
// of truth. Other packages never import pgx directly; they depend on what
// this package exposes. That keeps SQL in one place and makes transactions
// (and later, row locking) easy to audit.
package storage

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// Connect creates a connection pool and blocks until PostgreSQL answers a
// ping or ctx expires.
//
// Why retry: under docker compose, the API container frequently starts before
// PostgreSQL finishes initialising. Failing instantly would cause a crash
// loop; retrying with backoff for a bounded time is the polite behaviour.
// Why bounded: if the database is genuinely unreachable we want a clear,
// fast failure instead of a process that hangs forever looking "up".
func Connect(ctx context.Context, url string, maxConns int32, log *slog.Logger) (*pgxpool.Pool, error) {
	cfg, err := pgxpool.ParseConfig(url)
	if err != nil {
		// Do not echo the URL: it contains the password.
		return nil, fmt.Errorf("parse database url: %w", err)
	}
	cfg.MaxConns = maxConns
	cfg.MaxConnIdleTime = 5 * time.Minute
	cfg.HealthCheckPeriod = 30 * time.Second

	// NewWithConfig does not dial yet; connections are opened lazily.
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("create pool: %w", err)
	}

	backoff := 250 * time.Millisecond
	for attempt := 1; ; attempt++ {
		pingCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
		err = pool.Ping(pingCtx)
		cancel()
		if err == nil {
			log.Info("connected to postgres",
				"host", cfg.ConnConfig.Host, "database", cfg.ConnConfig.Database,
				"max_conns", maxConns, "attempts", attempt)
			return pool, nil
		}

		log.Warn("postgres not ready, retrying", "attempt", attempt, "retry_in", backoff.String(), "err", err)
		select {
		case <-ctx.Done():
			pool.Close()
			return nil, fmt.Errorf("postgres unreachable after %d attempts: %w", attempt, err)
		case <-time.After(backoff):
		}
		backoff = min(backoff*2, 5*time.Second)
	}
}
