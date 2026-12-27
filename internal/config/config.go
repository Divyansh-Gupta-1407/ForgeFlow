// Package config loads ForgeFlow runtime configuration from environment
// variables (12-factor style). Every value has a development default so that
// `go run ./cmd/api` works against the docker-compose stack with no setup.
package config

import (
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"time"

	"forgeflow/internal/scheduler"
)

// Config is shared by every ForgeFlow binary (api, worker). Fields that only
// one binary uses are added in the phase that needs them.
type Config struct {
	// HTTPAddr is the listen address of the API server, e.g. ":8080".
	HTTPAddr string

	// DatabaseURL is a PostgreSQL connection string (pgx format).
	DatabaseURL string
	// DBMaxConns caps the connection pool size per process.
	DBMaxConns int32
	// DBConnectTimeout bounds how long startup waits for PostgreSQL.
	DBConnectTimeout time.Duration

	// ShutdownTimeout bounds graceful shutdown (draining in-flight work).
	ShutdownTimeout time.Duration

	LogLevel slog.Level

	// Worker settings (used by cmd/worker).
	//
	// WorkerID names this worker process in jobs.worker_id. Empty means
	// "generate one" (hostname-pid-random); set it explicitly for stable
	// names, e.g. a Kubernetes pod name.
	WorkerID string
	// WorkerConcurrency is how many jobs one worker process runs at once.
	WorkerConcurrency int
	// WorkerPollInterval is the first wait after finding the queue empty;
	// it doubles on each further empty poll up to WorkerMaxPollInterval.
	WorkerPollInterval    time.Duration
	WorkerMaxPollInterval time.Duration
	// JobTimeout bounds one job execution.
	JobTimeout time.Duration

	// SchedulerPolicy picks the next job: fifo, priority or aging.
	SchedulerPolicy scheduler.Policy
}

const defaultDatabaseURL = "postgres://forgeflow:forgeflow@localhost:5432/forgeflow?sslmode=disable"

// Load builds a Config from a lookup function. Pass os.Getenv in production;
// tests pass a map-backed function so they never touch the real environment.
func Load(getenv func(string) string) (Config, error) {
	var errs []error

	cfg := Config{
		HTTPAddr:    str(getenv, "FORGEFLOW_HTTP_ADDR", ":8080"),
		DatabaseURL: str(getenv, "FORGEFLOW_DATABASE_URL", defaultDatabaseURL),
	}

	maxConns, err := integer(getenv, "FORGEFLOW_DB_MAX_CONNS", 10)
	errs = append(errs, err)
	if err == nil && (maxConns < 1 || maxConns > 1000) {
		errs = append(errs, fmt.Errorf("FORGEFLOW_DB_MAX_CONNS must be between 1 and 1000, got %d", maxConns))
	}
	cfg.DBMaxConns = int32(maxConns)

	cfg.DBConnectTimeout, err = duration(getenv, "FORGEFLOW_DB_CONNECT_TIMEOUT", 30*time.Second)
	errs = append(errs, err)

	cfg.ShutdownTimeout, err = duration(getenv, "FORGEFLOW_SHUTDOWN_TIMEOUT", 15*time.Second)
	errs = append(errs, err)

	cfg.WorkerID = str(getenv, "FORGEFLOW_WORKER_ID", "")

	cfg.WorkerConcurrency, err = integer(getenv, "FORGEFLOW_WORKER_CONCURRENCY", 4)
	errs = append(errs, err)
	if err == nil && (cfg.WorkerConcurrency < 1 || cfg.WorkerConcurrency > 256) {
		errs = append(errs, fmt.Errorf("FORGEFLOW_WORKER_CONCURRENCY must be between 1 and 256, got %d", cfg.WorkerConcurrency))
	}

	cfg.WorkerPollInterval, err = duration(getenv, "FORGEFLOW_WORKER_POLL_INTERVAL", 500*time.Millisecond)
	errs = append(errs, err)
	cfg.WorkerMaxPollInterval, err = duration(getenv, "FORGEFLOW_WORKER_MAX_POLL_INTERVAL", 5*time.Second)
	errs = append(errs, err)
	if cfg.WorkerMaxPollInterval < cfg.WorkerPollInterval {
		errs = append(errs, fmt.Errorf("FORGEFLOW_WORKER_MAX_POLL_INTERVAL (%s) must be >= FORGEFLOW_WORKER_POLL_INTERVAL (%s)",
			cfg.WorkerMaxPollInterval, cfg.WorkerPollInterval))
	}

	cfg.JobTimeout, err = duration(getenv, "FORGEFLOW_JOB_TIMEOUT", 5*time.Minute)
	errs = append(errs, err)

	agingInterval, err := duration(getenv, "FORGEFLOW_AGING_INTERVAL", time.Minute)
	errs = append(errs, err)
	cfg.SchedulerPolicy, err = scheduler.Parse(str(getenv, "FORGEFLOW_SCHEDULER_POLICY", string(scheduler.Aging)), agingInterval)
	if err != nil {
		errs = append(errs, fmt.Errorf("FORGEFLOW_SCHEDULER_POLICY: %w", err))
	}

	if lvl := getenv("FORGEFLOW_LOG_LEVEL"); lvl != "" {
		if err := cfg.LogLevel.UnmarshalText([]byte(lvl)); err != nil {
			errs = append(errs, fmt.Errorf("FORGEFLOW_LOG_LEVEL: %w", err))
		}
	} else {
		cfg.LogLevel = slog.LevelInfo
	}

	// errors.Join drops nil entries, so we can report every problem at once
	// instead of making the operator fix them one restart at a time.
	return cfg, errors.Join(errs...)
}

func str(getenv func(string) string, key, def string) string {
	if v := strings.TrimSpace(getenv(key)); v != "" {
		return v
	}
	return def
}

func integer(getenv func(string) string, key string, def int) (int, error) {
	v := strings.TrimSpace(getenv(key))
	if v == "" {
		return def, nil
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		return def, fmt.Errorf("%s: %q is not an integer", key, v)
	}
	return n, nil
}

func duration(getenv func(string) string, key string, def time.Duration) (time.Duration, error) {
	v := strings.TrimSpace(getenv(key))
	if v == "" {
		return def, nil
	}
	d, err := time.ParseDuration(v)
	if err != nil {
		return def, fmt.Errorf("%s: %q is not a duration (e.g. 15s, 1m)", key, v)
	}
	if d <= 0 {
		return def, fmt.Errorf("%s must be positive, got %s", key, d)
	}
	return d, nil
}
