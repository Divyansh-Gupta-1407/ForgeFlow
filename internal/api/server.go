// Package api is ForgeFlow's HTTP layer: health probes, the job management
// endpoints, and workflows (DAGs of jobs).
package api

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"time"
)

// Pinger is the one thing the health check needs from the database. Depending
// on this tiny interface (instead of *pgxpool.Pool) lets tests substitute a
// fake and keeps the HTTP layer ignorant of the driver.
type Pinger interface {
	Ping(ctx context.Context) error
}

// NewHandler builds the HTTP router.
//
// Two separate probes, because they answer different questions:
//   - /livez:  "is the process alive?"  -> never touches dependencies. If this
//     fails, an orchestrator should restart the process.
//   - /readyz: "can it serve traffic right now?" -> checks PostgreSQL. If this
//     fails, a load balancer should stop routing to it, but restarting would
//     not help (the database is the problem, not us).
//
// Notifier announces that a job became claimable, so idle workers can
// claim it now instead of at their next poll (Phase 8). *coord.Notifier
// implements it. Best effort: never an error, never blocks for long.
type Notifier interface {
	Notify(ctx context.Context, jobType string)
}

// Option configures optional parts of the handler.
type Option func(*jobHandlers)

// WithNotifier makes the API announce new and replayed jobs.
func WithNotifier(n Notifier) Option { return func(h *jobHandlers) { h.notifier = n } }

// WithMetrics serves metricsHandler at GET /metrics and passes every
// request through instrument (e.g. (*metrics.HTTP).Wrap), which sees the
// matched route pattern after the router has run.
func WithMetrics(metricsHandler http.Handler, instrument func(http.Handler) http.Handler) Option {
	return func(h *jobHandlers) { h.metricsHandler, h.instrument = metricsHandler, instrument }
}

func NewHandler(db Pinger, store JobStore, log *slog.Logger, opts ...Option) http.Handler {
	mux := http.NewServeMux()

	jh := &jobHandlers{store: store, log: log}
	for _, o := range opts {
		o(jh)
	}
	mux.HandleFunc("POST /jobs", jh.submit)
	mux.HandleFunc("GET /jobs", jh.list)
	mux.HandleFunc("GET /jobs/{id}", jh.get)
	mux.HandleFunc("POST /jobs/{id}/retry", jh.retry)
	mux.HandleFunc("GET /workers", jh.listWorkers)
	mux.HandleFunc("POST /workflows", jh.submitWorkflow)
	mux.HandleFunc("GET /workflows", jh.listWorkflows)
	mux.HandleFunc("GET /workflows/{id}", jh.getWorkflow)
	mux.HandleFunc("POST /workflows/{id}/retry", jh.retryWorkflow)

	mux.HandleFunc("GET /livez", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
	})

	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()
		if err := db.Ping(ctx); err != nil {
			log.Warn("readiness check failed", "err", err)
			writeJSON(w, http.StatusServiceUnavailable, map[string]string{
				"status": "unavailable", "postgres": "unreachable",
			})
			return
		}
		writeJSON(w, http.StatusOK, map[string]string{"status": "ok", "postgres": "ok"})
	})

	if jh.metricsHandler != nil {
		mux.Handle("GET /metrics", jh.metricsHandler)
	}
	if jh.instrument != nil {
		return jh.instrument(mux)
	}
	return mux
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
