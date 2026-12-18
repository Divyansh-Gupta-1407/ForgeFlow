package config

import (
	"log/slog"
	"strings"
	"testing"
	"time"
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
