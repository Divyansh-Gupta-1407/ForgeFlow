// Command api runs the ForgeFlow HTTP API server.
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"forgeflow/internal/api"
	"forgeflow/internal/buildinfo"
	"forgeflow/internal/config"
	"forgeflow/internal/coord"
	"forgeflow/internal/metrics"
	"forgeflow/internal/storage"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "api: fatal:", err)
		os.Exit(1)
	}
}

// run holds the real logic so that deferred cleanup (pool.Close) always runs;
// os.Exit in main would skip defers.
func run() error {
	cfg, err := config.Load(os.Getenv)
	if err != nil {
		return fmt.Errorf("invalid configuration:\n%w", err)
	}
	log := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: cfg.LogLevel})).
		With("service", "api", "version", buildinfo.Version)

	// ctx is cancelled on SIGINT (Ctrl+C) or SIGTERM (docker stop / Kubernetes).
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	connectCtx, cancel := context.WithTimeout(ctx, cfg.DBConnectTimeout)
	pool, err := storage.Connect(connectCtx, cfg.DatabaseURL, cfg.DBMaxConns, log)
	cancel()
	if err != nil {
		return err
	}
	defer pool.Close()

	store := storage.NewJobStore(pool)

	// Metrics (Phase 10): request rate/latency, this process's DB pool, and
	// the shared queue's state (read from PostgreSQL on each scrape; the
	// API is the one process kind that exports it).
	reg := metrics.NewRegistry()
	reg.MustRegister(metrics.NewQueueCollector(store, log), metrics.NewPoolCollector(store))
	opts := []api.Option{
		api.WithMetrics(metrics.Handler(reg), metrics.NewHTTP(reg).Wrap),
		api.WithAPIToken(cfg.APIToken),
	}
	if cfg.APIToken == "" {
		log.Warn("FORGEFLOW_API_TOKEN not set: the job API accepts unauthenticated requests")
	}

	// Optional: announce new jobs over Redis so idle workers start them at
	// once (Phase 8). Without it, workers find them by polling.
	if cfg.RedisURL != "" {
		rdb, err := coord.Connect(ctx, cfg.RedisURL, log)
		if err != nil {
			return err
		}
		defer rdb.Close()
		opts = append(opts, api.WithNotifier(coord.NewNotifier(rdb, cfg.RedisPrefix, log)))
	}

	srv := &http.Server{
		Addr:    cfg.HTTPAddr,
		Handler: api.NewHandler(pool, store, log, opts...),
		// Timeouts protect against slow or malicious clients holding
		// connections (and goroutines) open forever.
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      10 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	serveErr := make(chan error, 1)
	go func() {
		log.Info("http server listening", "addr", cfg.HTTPAddr)
		serveErr <- srv.ListenAndServe()
	}()

	select {
	case err := <-serveErr:
		// The listener died on its own (e.g. port already in use).
		return fmt.Errorf("http server: %w", err)
	case <-ctx.Done():
		log.Info("shutdown signal received, draining connections", "timeout", cfg.ShutdownTimeout.String())
	}

	// Graceful shutdown: stop accepting new connections and wait for
	// in-flight requests to finish, but never longer than ShutdownTimeout.
	shutdownCtx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
	defer cancel()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		return fmt.Errorf("graceful shutdown: %w", err)
	}
	if err := <-serveErr; !errors.Is(err, http.ErrServerClosed) {
		return fmt.Errorf("http server: %w", err)
	}
	log.Info("api stopped cleanly")
	return nil
}
