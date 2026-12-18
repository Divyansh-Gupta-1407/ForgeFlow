// Command worker runs a ForgeFlow worker process.
//
// Phase 1 scope: the process boots, connects to PostgreSQL, and shuts down
// cleanly on a signal. It does NOT claim or execute jobs yet; the execution
// loop is built in Phase 3.
package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"forgeflow/internal/config"
	"forgeflow/internal/storage"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "worker: fatal:", err)
		os.Exit(1)
	}
}

func run() error {
	cfg, err := config.Load(os.Getenv)
	if err != nil {
		return fmt.Errorf("invalid configuration:\n%w", err)
	}
	log := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: cfg.LogLevel})).
		With("service", "worker")

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	connectCtx, cancel := context.WithTimeout(ctx, cfg.DBConnectTimeout)
	pool, err := storage.Connect(connectCtx, cfg.DatabaseURL, cfg.DBMaxConns, log)
	cancel()
	if err != nil {
		return err
	}
	defer pool.Close()

	log.Info("worker started; idle until the execution loop is added in Phase 3")
	<-ctx.Done()
	log.Info("shutdown signal received, worker stopped cleanly")
	return nil
}
