package api

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http/httptest"
	"strings"
	"testing"
)

type fakePinger struct{ err error }

func (f fakePinger) Ping(context.Context) error { return f.err }

var quiet = slog.New(slog.NewTextHandler(io.Discard, nil))

func TestHealthEndpoints(t *testing.T) {
	tests := []struct {
		name       string
		method     string
		path       string
		dbErr      error
		wantStatus int
		wantBody   string
	}{
		{"liveness ignores db", "GET", "/livez", errors.New("down"), 200, `"status":"ok"`},
		{"ready when db up", "GET", "/readyz", nil, 200, `"postgres":"ok"`},
		{"not ready when db down", "GET", "/readyz", errors.New("down"), 503, `"postgres":"unreachable"`},
		{"wrong method", "POST", "/livez", nil, 405, ""},
		{"unknown path", "GET", "/nope", nil, 404, ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h := NewHandler(fakePinger{tt.dbErr}, newFakeStore(), quiet)
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, httptest.NewRequest(tt.method, tt.path, nil))

			if rec.Code != tt.wantStatus {
				t.Errorf("status = %d, want %d", rec.Code, tt.wantStatus)
			}
			if !strings.Contains(rec.Body.String(), tt.wantBody) {
				t.Errorf("body = %q, want substring %q", rec.Body.String(), tt.wantBody)
			}
			if tt.wantStatus < 300 && rec.Header().Get("Content-Type") != "application/json" {
				t.Errorf("Content-Type = %q", rec.Header().Get("Content-Type"))
			}
		})
	}
}
