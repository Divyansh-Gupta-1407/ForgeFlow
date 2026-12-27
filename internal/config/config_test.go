package config

import (
	"log/slog"
	"strings"
	"testing"
	"time"

	"forgeflow/internal/scheduler"
)

func env(m map[string]string) func(string) string {
	return func(k string) string { return m[k] }
}

func TestLoadDefaults(t *testing.T) {
	cfg, err := Load(env(nil))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if cfg.HTTPAddr != ":8080" {
		t.Errorf("HTTPAddr = %q, want :8080", cfg.HTTPAddr)
	}
	if cfg.DatabaseURL != defaultDatabaseURL {
		t.Errorf("DatabaseURL = %q", cfg.DatabaseURL)
	}
	if cfg.DBMaxConns != 10 {
		t.Errorf("DBMaxConns = %d, want 10", cfg.DBMaxConns)
	}
	if cfg.ShutdownTimeout != 15*time.Second {
		t.Errorf("ShutdownTimeout = %s, want 15s", cfg.ShutdownTimeout)
	}
	if cfg.LogLevel != slog.LevelInfo {
		t.Errorf("LogLevel = %s, want INFO", cfg.LogLevel)
	}
	if cfg.WorkerID != "" || cfg.WorkerConcurrency != 4 || cfg.WorkerPollInterval != 500*time.Millisecond ||
		cfg.WorkerMaxPollInterval != 5*time.Second || cfg.JobTimeout != 5*time.Minute {
		t.Errorf("worker defaults wrong: %+v", cfg)
	}
}

func TestLoadWorkerSettings(t *testing.T) {
	cfg, err := Load(env(map[string]string{
		"FORGEFLOW_WORKER_ID":                "pod-7",
		"FORGEFLOW_WORKER_CONCURRENCY":       "16",
		"FORGEFLOW_WORKER_POLL_INTERVAL":     "100ms",
		"FORGEFLOW_WORKER_MAX_POLL_INTERVAL": "2s",
		"FORGEFLOW_JOB_TIMEOUT":              "30s",
	}))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.WorkerID != "pod-7" || cfg.WorkerConcurrency != 16 || cfg.WorkerPollInterval != 100*time.Millisecond ||
		cfg.WorkerMaxPollInterval != 2*time.Second || cfg.JobTimeout != 30*time.Second {
		t.Errorf("worker overrides not applied: %+v", cfg)
	}
}

func TestLoadRejectsBadWorkerSettings(t *testing.T) {
	for name, e := range map[string]map[string]string{
		"zero concurrency":       {"FORGEFLOW_WORKER_CONCURRENCY": "0"},
		"huge concurrency":       {"FORGEFLOW_WORKER_CONCURRENCY": "1000"},
		"max below base poll":    {"FORGEFLOW_WORKER_POLL_INTERVAL": "2s", "FORGEFLOW_WORKER_MAX_POLL_INTERVAL": "1s"},
		"non-positive job limit": {"FORGEFLOW_JOB_TIMEOUT": "0s"},
	} {
		if _, err := Load(env(e)); err == nil {
			t.Errorf("%s: expected error", name)
		}
	}
}

func TestLoadOverrides(t *testing.T) {
	cfg, err := Load(env(map[string]string{
		"FORGEFLOW_HTTP_ADDR":          "127.0.0.1:9000",
		"FORGEFLOW_DATABASE_URL":       "postgres://u:p@db:5432/x",
		"FORGEFLOW_DB_MAX_CONNS":       "25",
		"FORGEFLOW_DB_CONNECT_TIMEOUT": "5s",
		"FORGEFLOW_SHUTDOWN_TIMEOUT":   "1m",
		"FORGEFLOW_LOG_LEVEL":          "debug",
	}))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if cfg.HTTPAddr != "127.0.0.1:9000" || cfg.DatabaseURL != "postgres://u:p@db:5432/x" ||
		cfg.DBMaxConns != 25 || cfg.DBConnectTimeout != 5*time.Second ||
		cfg.ShutdownTimeout != time.Minute || cfg.LogLevel != slog.LevelDebug {
		t.Errorf("overrides not applied: %+v", cfg)
	}
}

// Every invalid variable must be reported in a single error, so an operator
// sees all mistakes after one failed start.
func TestLoadReportsAllErrors(t *testing.T) {
	_, err := Load(env(map[string]string{
		"FORGEFLOW_DB_MAX_CONNS":     "lots",
		"FORGEFLOW_SHUTDOWN_TIMEOUT": "-3s",
		"FORGEFLOW_LOG_LEVEL":        "loud",
	}))
	if err == nil {
		t.Fatal("expected error")
	}
	for _, want := range []string{"FORGEFLOW_DB_MAX_CONNS", "FORGEFLOW_SHUTDOWN_TIMEOUT", "FORGEFLOW_LOG_LEVEL"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q does not mention %s", err, want)
		}
	}
}

func TestLoadRejectsOutOfRangeMaxConns(t *testing.T) {
	for _, v := range []string{"0", "-1", "5000"} {
		if _, err := Load(env(map[string]string{"FORGEFLOW_DB_MAX_CONNS": v})); err == nil {
			t.Errorf("FORGEFLOW_DB_MAX_CONNS=%s: expected error", v)
		}
	}
}

func TestLoadSchedulerPolicy(t *testing.T) {
	cfg, err := Load(env(nil))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.SchedulerPolicy.Kind != scheduler.Aging || cfg.SchedulerPolicy.AgingInterval != time.Minute {
		t.Errorf("default policy = %v, want aging with 1m interval", cfg.SchedulerPolicy)
	}

	cfg, err = Load(env(map[string]string{"FORGEFLOW_SCHEDULER_POLICY": "priority"}))
	if err != nil || cfg.SchedulerPolicy.Kind != scheduler.Priority {
		t.Errorf("priority: %v, %v", cfg.SchedulerPolicy, err)
	}
	cfg, err = Load(env(map[string]string{"FORGEFLOW_SCHEDULER_POLICY": "aging", "FORGEFLOW_AGING_INTERVAL": "30s"}))
	if err != nil || cfg.SchedulerPolicy.AgingInterval != 30*time.Second {
		t.Errorf("aging 30s: %v, %v", cfg.SchedulerPolicy, err)
	}

	for _, bad := range []map[string]string{
		{"FORGEFLOW_SCHEDULER_POLICY": "lifo"},
		{"FORGEFLOW_AGING_INTERVAL": "0s"},
	} {
		if _, err := Load(env(bad)); err == nil {
			t.Errorf("%v: expected error", bad)
		}
	}
}

func TestLoadLeaseSettings(t *testing.T) {
	cfg, err := Load(env(nil))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.LeaseDuration != 30*time.Second || cfg.HeartbeatInterval != 10*time.Second || cfg.RecoveryInterval != 10*time.Second {
		t.Errorf("lease defaults = %s/%s/%s, want 30s/10s/10s", cfg.LeaseDuration, cfg.HeartbeatInterval, cfg.RecoveryInterval)
	}
	cfg, err = Load(env(map[string]string{
		"FORGEFLOW_LEASE_DURATION": "6s", "FORGEFLOW_HEARTBEAT_INTERVAL": "2s", "FORGEFLOW_RECOVERY_INTERVAL": "1s",
	}))
	if err != nil || cfg.LeaseDuration != 6*time.Second || cfg.HeartbeatInterval != 2*time.Second || cfg.RecoveryInterval != time.Second {
		t.Errorf("overrides: %+v %v", cfg, err)
	}
	if _, err := Load(env(map[string]string{"FORGEFLOW_LEASE_DURATION": "15s", "FORGEFLOW_HEARTBEAT_INTERVAL": "10s"})); err == nil {
		t.Error("lease < 2 × heartbeat must be rejected")
	}
}

func TestLoadRetrySettings(t *testing.T) {
	cfg, err := Load(env(nil))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.RetryBackoff.Base != 2*time.Second || cfg.RetryBackoff.Max != 5*time.Minute || cfg.RetryPromoteInterval != time.Second {
		t.Errorf("retry defaults = %+v / %s", cfg.RetryBackoff, cfg.RetryPromoteInterval)
	}
	cfg, err = Load(env(map[string]string{"FORGEFLOW_RETRY_BASE_DELAY": "500ms", "FORGEFLOW_RETRY_MAX_DELAY": "10s"}))
	if err != nil || cfg.RetryBackoff.Base != 500*time.Millisecond || cfg.RetryBackoff.Max != 10*time.Second {
		t.Errorf("overrides: %+v %v", cfg.RetryBackoff, err)
	}
	if _, err := Load(env(map[string]string{"FORGEFLOW_RETRY_BASE_DELAY": "1m", "FORGEFLOW_RETRY_MAX_DELAY": "10s"})); err == nil {
		t.Error("max < base must be rejected")
	}
}

func TestCoordinationConfig(t *testing.T) {
	cfg, err := Load(env(nil))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.RedisURL != "" || cfg.RedisPrefix != "forgeflow:" || cfg.LeaderTTL != 10*time.Second || cfg.RateLimits != nil {
		t.Errorf("defaults = %q %q %s %v", cfg.RedisURL, cfg.RedisPrefix, cfg.LeaderTTL, cfg.RateLimits)
	}

	cfg, err = Load(env(map[string]string{
		"FORGEFLOW_REDIS_URL":   "redis://localhost:6379/0",
		"FORGEFLOW_RATE_LIMITS": "email.send=10/s, report=100/m",
	}))
	if err != nil {
		t.Fatal(err)
	}
	if len(cfg.RateLimits) != 2 || cfg.RateLimits[0].String() != "email.send=10/1s" || cfg.RateLimits[1].Per != time.Minute {
		t.Errorf("rate limits = %v", cfg.RateLimits)
	}

	for name, vars := range map[string]map[string]string{
		"limits without redis": {"FORGEFLOW_RATE_LIMITS": "email.send=10/s"},
		"bad limit":            {"FORGEFLOW_REDIS_URL": "redis://x", "FORGEFLOW_RATE_LIMITS": "email.send=10"},
		"zero limit":           {"FORGEFLOW_REDIS_URL": "redis://x", "FORGEFLOW_RATE_LIMITS": "email.send=0/s"},
		"bad unit":             {"FORGEFLOW_REDIS_URL": "redis://x", "FORGEFLOW_RATE_LIMITS": "email.send=1/d"},
		"duplicate":            {"FORGEFLOW_REDIS_URL": "redis://x", "FORGEFLOW_RATE_LIMITS": "a=1/s,a=2/s"},
		"short leader ttl":     {"FORGEFLOW_LEADER_TTL": "500ms"},
	} {
		if _, err := Load(env(vars)); err == nil {
			t.Errorf("%s: no error", name)
		}
	}
}

func TestLoadAPITokenAndRetention(t *testing.T) {
	cfg, err := Load(env(map[string]string{
		"FORGEFLOW_API_TOKEN":     "0123456789abcdef",
		"FORGEFLOW_JOB_RETENTION": "168h",
	}))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.APIToken != "0123456789abcdef" || cfg.JobRetention != 168*time.Hour {
		t.Errorf("got token %q retention %s", cfg.APIToken, cfg.JobRetention)
	}
	if s := cfg.String(); strings.Contains(s, "0123456789abcdef") || strings.Contains(s, "forgeflow:forgeflow@") {
		t.Errorf("String() leaks a secret: %s", s)
	}

	def, err := Load(env(nil))
	if err != nil || def.APIToken != "" || def.JobRetention != 0 {
		t.Errorf("defaults: token %q retention %s err %v, want none, 0 (keep forever)", def.APIToken, def.JobRetention, err)
	}
	if zero, err := Load(env(map[string]string{"FORGEFLOW_JOB_RETENTION": "0"})); err != nil || zero.JobRetention != 0 {
		t.Errorf("retention 0: %s %v", zero.JobRetention, err)
	}

	for name, m := range map[string]map[string]string{
		"short token":         {"FORGEFLOW_API_TOKEN": "short"},
		"retention too short": {"FORGEFLOW_JOB_RETENTION": "10m"},
		"retention garbage":   {"FORGEFLOW_JOB_RETENTION": "a week"},
	} {
		if _, err := Load(env(m)); err == nil {
			t.Errorf("%s: want an error", name)
		}
	}
}
