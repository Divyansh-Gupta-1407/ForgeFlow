// Command migrate brings the database schema up to date.
//
// It is a separate, explicit step (rather than something the API does on
// boot) so that schema changes happen once, deliberately, before new code is
// rolled out, and not as a side effect of N API replicas starting.
package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"forgeflow/internal/buildinfo"
	"forgeflow/internal/config"
	"forgeflow/internal/storage"
	"forgeflow/migrations"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "migrate: fatal:", err)
		os.Exit(1)
	}
}

func run() error {
	cfg, err := config.Load(os.Getenv)
	if err != nil {
		return fmt.Errorf("invalid configuration:\n%w", err)
	}
	log := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: cfg.LogLevel})).
		With("service", "migrate", "version", buildinfo.Version)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	connectCtx, cancel := context.WithTimeout(ctx, cfg.DBConnectTimeout)
	pool, err := storage.Connect(connectCtx, cfg.DatabaseURL, 2, log)
	cancel()
	if err != nil {
		return err
	}
	defer pool.Close()

	return storage.Migrate(ctx, pool, migrations.FS, log)
}
