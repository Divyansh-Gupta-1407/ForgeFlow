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

	"forgeflow/internal/coord"
	"forgeflow/internal/jobs"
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

	// Leases (Phase 5). A claimed job belongs to its worker for
	// LeaseDuration; the worker renews every HeartbeatInterval. Recovery
	// sweeps every RecoveryInterval, so a crashed worker's jobs return to the
	// queue within about LeaseDuration + RecoveryInterval.
	LeaseDuration     time.Duration
	HeartbeatInterval time.Duration
	RecoveryInterval  time.Duration

	// Retries (Phase 6): delay after the n-th failure is
	// min(RetryMaxDelay, RetryBaseDelay × 2^(n-1)) × uniform(0.5, 1).
	RetryBackoff jobs.Backoff
	// RetryPromoteInterval is how often due retries become claimable.
	RetryPromoteInterval time.Duration

	// Coordination (Phase 8). RedisURL empty disables Redis entirely: the
	// system then runs exactly as in Phase 7 (polling, every worker sweeps,
	// no rate limits). Redis is never required for correctness.
	RedisURL string
	// RedisPrefix namespaces every key and channel, so several environments
	// (or test runs) can share one Redis.
	RedisPrefix string
	// LeaderTTL is the maintenance leader's lease. A dead leader is replaced
	// within about this long; the leader renews every LeaderTTL/3.
	LeaderTTL time.Duration
	// RateLimits caps how many jobs of a type start per period, fleet-wide.
	// Needs Redis. Every worker must be given the same limits.
	RateLimits []coord.RateLimit

	// WorkerMetricsAddr is where a worker serves /metrics and /livez
	// (Phase 10). The API serves /metrics on HTTPAddr instead. Each worker
	// on one host needs its own port; "off" disables the listener.
	WorkerMetricsAddr string

	// APIToken, if set, is required as "Authorization: Bearer <token>" on
	// the API's job, workflow and worker endpoints (Phase 12).
	APIToken string

	// JobRetention is how long succeeded jobs (and succeeded workflows,
	// with all their jobs) are kept after finishing; the maintenance leader
	// deletes older ones. 0 keeps them forever. Dead-lettered jobs are never
	// deleted automatically: they wait for a person.
	JobRetention time.Duration
}

// String hides secrets, so a Config can be logged.
func (c Config) String() string {
	safe := c
	if safe.APIToken != "" {
		safe.APIToken = "[set]"
	}
	safe.DatabaseURL = "[hidden]"
	type plain Config // no String method: avoids recursion
	return fmt.Sprintf("%+v", plain(safe))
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

	cfg.LeaseDuration, err = duration(getenv, "FORGEFLOW_LEASE_DURATION", 30*time.Second)
	errs = append(errs, err)
	cfg.HeartbeatInterval, err = duration(getenv, "FORGEFLOW_HEARTBEAT_INTERVAL", 10*time.Second)
	errs = append(errs, err)
	cfg.RecoveryInterval, err = duration(getenv, "FORGEFLOW_RECOVERY_INTERVAL", 10*time.Second)
	errs = append(errs, err)
	// At least two renewal chances per lease, so a single slow or failed
	// heartbeat does not cost a worker all of its jobs.
	if cfg.LeaseDuration < 2*cfg.HeartbeatInterval {
		errs = append(errs, fmt.Errorf("FORGEFLOW_LEASE_DURATION (%s) must be at least 2 × FORGEFLOW_HEARTBEAT_INTERVAL (%s)",
			cfg.LeaseDuration, cfg.HeartbeatInterval))
	}

	cfg.RetryBackoff.Base, err = duration(getenv, "FORGEFLOW_RETRY_BASE_DELAY", 2*time.Second)
	errs = append(errs, err)
	cfg.RetryBackoff.Max, err = duration(getenv, "FORGEFLOW_RETRY_MAX_DELAY", 5*time.Minute)
	errs = append(errs, err)
	if cfg.RetryBackoff.Max < cfg.RetryBackoff.Base {
		errs = append(errs, fmt.Errorf("FORGEFLOW_RETRY_MAX_DELAY (%s) must be >= FORGEFLOW_RETRY_BASE_DELAY (%s)",
			cfg.RetryBackoff.Max, cfg.RetryBackoff.Base))
	}
	cfg.RetryPromoteInterval, err = duration(getenv, "FORGEFLOW_RETRY_PROMOTE_INTERVAL", time.Second)
	errs = append(errs, err)

	cfg.RedisURL = str(getenv, "FORGEFLOW_REDIS_URL", "")
	cfg.RedisPrefix = str(getenv, "FORGEFLOW_REDIS_PREFIX", "forgeflow:")
	cfg.LeaderTTL, err = duration(getenv, "FORGEFLOW_LEADER_TTL", 10*time.Second)
	errs = append(errs, err)
	if err == nil && cfg.LeaderTTL < time.Second {
		errs = append(errs, fmt.Errorf("FORGEFLOW_LEADER_TTL must be at least 1s, got %s", cfg.LeaderTTL))
	}
	cfg.RateLimits, err = coord.ParseRateLimits(getenv("FORGEFLOW_RATE_LIMITS"))
	if err != nil {
		errs = append(errs, fmt.Errorf("FORGEFLOW_RATE_LIMITS: %w", err))
	}
	if len(cfg.RateLimits) > 0 && cfg.RedisURL == "" {
		// Silently ignoring configured limits would be worse than refusing.
		errs = append(errs, errors.New("FORGEFLOW_RATE_LIMITS needs FORGEFLOW_REDIS_URL"))
	}

	cfg.APIToken = strings.TrimSpace(getenv("FORGEFLOW_API_TOKEN"))
	if cfg.APIToken != "" && len(cfg.APIToken) < 16 {
		errs = append(errs, errors.New("FORGEFLOW_API_TOKEN must be at least 16 characters (e.g. openssl rand -hex 32)"))
	}

	if v := strings.TrimSpace(getenv("FORGEFLOW_JOB_RETENTION")); v != "" && v != "0" {
		var err error
		if cfg.JobRetention, err = duration(getenv, "FORGEFLOW_JOB_RETENTION", 0); err != nil {
			errs = append(errs, err)
		} else if cfg.JobRetention < time.Hour {
			errs = append(errs, fmt.Errorf("FORGEFLOW_JOB_RETENTION must be at least 1h (or 0 to keep jobs forever), got %s", cfg.JobRetention))
		}
	}

	cfg.WorkerMetricsAddr = str(getenv, "FORGEFLOW_WORKER_METRICS_ADDR", ":9101")
	if cfg.WorkerMetricsAddr == "off" {
		cfg.WorkerMetricsAddr = ""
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
