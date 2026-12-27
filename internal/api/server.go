// Package api is ForgeFlow's HTTP layer: health probes and the job
// management endpoints.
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
func NewHandler(db Pinger, store JobStore, log *slog.Logger) http.Handler {
	mux := http.NewServeMux()

	jh := &jobHandlers{store: store, log: log}
	mux.HandleFunc("POST /jobs", jh.submit)
	mux.HandleFunc("GET /jobs", jh.list)
	mux.HandleFunc("GET /jobs/{id}", jh.get)
	mux.HandleFunc("POST /jobs/{id}/retry", jh.retry)
	mux.HandleFunc("GET /workers", jh.listWorkers)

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

	return mux
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
