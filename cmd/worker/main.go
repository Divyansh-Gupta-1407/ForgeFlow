// Command worker runs a ForgeFlow worker process: a pool of goroutines that
// claim pending jobs from PostgreSQL and execute them.
//
// Run as many worker processes as you like, on as many machines as you like;
// the atomic claim (FOR UPDATE SKIP LOCKED) keeps them from running the same
// job concurrently.
package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/redis/go-redis/v9"

	"forgeflow/internal/buildinfo"
	"forgeflow/internal/config"
	"forgeflow/internal/coord"
	"forgeflow/internal/metrics"
	"forgeflow/internal/recovery"
	"forgeflow/internal/storage"
	"forgeflow/internal/worker"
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
	if cfg.WorkerID == "" {
		cfg.WorkerID = generateWorkerID()
	}
	log := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: cfg.LogLevel})).
		With("service", "worker", "version", buildinfo.Version)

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

	// Optional coordination through Redis (Phase 8). Everything below works
	// without it; Redis only makes it faster and cheaper.
	var (
		rdb      *redis.Client
		notifier *coord.Notifier
		elector  *coord.Elector
		limiter  *coord.Limiter
	)
	if cfg.RedisURL != "" {
		if rdb, err = coord.Connect(ctx, cfg.RedisURL, log); err != nil {
			return err
		}
		defer rdb.Close()
		notifier = coord.NewNotifier(rdb, cfg.RedisPrefix, log)
		elector = coord.NewElector(rdb, cfg.RedisPrefix, "maintenance", cfg.WorkerID, cfg.LeaderTTL, log)
		if len(cfg.RateLimits) > 0 {
			limiter = coord.NewLimiter(rdb, cfg.RedisPrefix, cfg.RateLimits)
			log.Info("rate limits enabled", "limits", fmt.Sprint(cfg.RateLimits))
		}
	} else {
		log.Info("FORGEFLOW_REDIS_URL not set: polling only, every worker runs maintenance")
	}

	wcfg := worker.Config{
		WorkerID:          cfg.WorkerID,
		Concurrency:       cfg.WorkerConcurrency,
		Policy:            cfg.SchedulerPolicy,
		PollInterval:      cfg.WorkerPollInterval,
		MaxPollInterval:   cfg.WorkerMaxPollInterval,
		JobTimeout:        cfg.JobTimeout,
		DrainTimeout:      cfg.ShutdownTimeout,
		LeaseDuration:     cfg.LeaseDuration,
		HeartbeatInterval: cfg.HeartbeatInterval,
		Backoff:           cfg.RetryBackoff,
	}
	// Assign only non-nil values: a nil *coord.Limiter stored in the
	// interface would be a non-nil interface holding a nil pointer.
	if limiter != nil {
		wcfg.Limiter = limiter
	}
	if notifier != nil {
		wcfg.Notifier = notifier
	}

	// Metrics (Phase 10): execution events, slots, maintenance, DB pool.
	// Without Redis every worker runs maintenance, so each counts as leader.
	isLeader := func() bool { return true }
	if elector != nil {
		isLeader = elector.IsLeader
	}
	reg := metrics.NewRegistry()
	wm := metrics.NewWorker(reg, cfg.WorkerID, cfg.WorkerConcurrency, isLeader)
	reg.MustRegister(metrics.NewPoolCollector(store))
	wcfg.Observer = wm

	p := worker.New(store, wcfg, log)
	provider, err := newFakePaymentProvider(ctx, pool)
	if err != nil {
		return err
	}
	registerDemoHandlers(p, provider)
	wm.InitTypes(p.Types())

	if cfg.WorkerMetricsAddr != "" {
		stopMetrics, err := serveMetrics(cfg.WorkerMetricsAddr, reg, log)
		if err != nil {
			return err
		}
		defer stopMetrics()
	}

	// Every worker also sweeps for jobs abandoned by dead workers. It stops
	// as soon as shutdown begins: other workers keep sweeping.
	scfg := recovery.Config{
		Interval:         cfg.RecoveryInterval,
		WorkerStaleAfter: cfg.LeaseDuration,
		Backoff:          cfg.RetryBackoff,
		PromoteInterval:  cfg.RetryPromoteInterval,
		Metrics:          wm,
		Retention:        cfg.JobRetention, // 0: keep finished jobs forever
		Pruner:           store,
	}
	if rdb != nil {
		scfg.Leader, scfg.Notifier = elector, notifier
		// Decide leadership before the first sweep, then keep it fresh.
		elector.Tick(ctx)
		electorDone := make(chan struct{})
		go func() { elector.Run(ctx); close(electorDone) }()
		defer func() { <-electorDone }()

		listenDone := make(chan struct{})
		go func() { notifier.Listen(ctx, p.Wake); close(listenDone) }()
		defer func() { <-listenDone }()
	}
	sweeper := recovery.New(store, scfg, log)
	sweepDone := make(chan struct{})
	go func() { sweeper.Run(ctx); close(sweepDone) }()
	defer func() { <-sweepDone }()

	// Run blocks until ctx is cancelled (SIGINT/SIGTERM) and in-flight jobs
	// have drained or been released.
	if err := p.Run(ctx); err != nil {
		return err
	}
	log.Info("worker stopped cleanly", "worker_id", cfg.WorkerID)
	return nil
}

// serveMetrics serves /metrics and /livez on addr until the returned stop
// function is called. The port is bound before returning, so a clash (two
// workers on one host with the same port) fails startup with a clear error
// instead of a worker that runs but cannot be monitored.
func serveMetrics(addr string, reg *prometheus.Registry, log *slog.Logger) (stop func(), err error) {
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, fmt.Errorf("metrics listener on %s (set FORGEFLOW_WORKER_METRICS_ADDR to a free port, or \"off\"): %w", addr, err)
	}
	mux := http.NewServeMux()
	mux.Handle("GET /metrics", metrics.Handler(reg))
	mux.HandleFunc("GET /livez", func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("ok\n")) })
	srv := &http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second, WriteTimeout: 30 * time.Second}
	go func() {
		if err := srv.Serve(ln); !errors.Is(err, http.ErrServerClosed) {
			log.Error("metrics server stopped", "err", err)
		}
	}()
	log.Info("metrics listening", "addr", ln.Addr().String())
	return func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = srv.Shutdown(ctx)
	}, nil
}

// generateWorkerID returns "hostname-pid-random". Hostname and pid make logs
// and the jobs.worker_id column readable ("which box ran this?"); the random
// suffix keeps IDs unique when a restarted container reuses the same pid.
func generateWorkerID() string {
	host, err := os.Hostname()
	if err != nil || host == "" {
		host = "unknown"
	}
	b := make([]byte, 3)
	_, _ = rand.Read(b)
	return fmt.Sprintf("%s-%d-%s", host, os.Getpid(), hex.EncodeToString(b))
}
