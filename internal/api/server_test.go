package api

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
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

func TestAPITokenProtectsJobEndpointsOnly(t *testing.T) {
	const token = "0123456789abcdef-secret"
	h := NewHandler(fakePinger{}, newFakeStore(), quiet, WithAPIToken(token),
		WithMetrics(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(200) }), nil))
	tests := []struct {
		name, method, path, auth string
		want                     int
	}{
		{"no token", "GET", "/jobs", "", 401},
		{"wrong token", "GET", "/jobs", "Bearer wrong-token-of-some-length", 401},
		{"token without Bearer", "GET", "/jobs", token, 401},
		{"right token", "GET", "/jobs", "Bearer " + token, 200},
		{"submit without token", "POST", "/jobs", "", 401},
		{"workflows without token", "GET", "/workflows", "", 401},
		{"workers without token", "GET", "/workers", "", 401},
		{"liveness stays open", "GET", "/livez", "", 200},
		{"readiness stays open", "GET", "/readyz", "", 200},
		{"metrics stay open", "GET", "/metrics", "", 200},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			req := httptest.NewRequest(tt.method, tt.path, nil)
			if tt.auth != "" {
				req.Header.Set("Authorization", tt.auth)
			}
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)
			if rec.Code != tt.want {
				t.Errorf("status = %d, want %d (%s)", rec.Code, tt.want, rec.Body.String())
			}
			if tt.want == 401 {
				if rec.Header().Get("WWW-Authenticate") == "" || !strings.Contains(rec.Body.String(), `"unauthorized"`) {
					t.Errorf("401 without WWW-Authenticate or error code: %v %s", rec.Header(), rec.Body.String())
				}
			}
		})
	}
}

func TestNoTokenMeansOpenAPI(t *testing.T) {
	h := NewHandler(fakePinger{}, newFakeStore(), quiet, WithAPIToken(""))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("GET", "/jobs", nil))
	if rec.Code != 200 {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
}
