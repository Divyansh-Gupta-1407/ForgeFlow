package metrics

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"

	"forgeflow/internal/jobs"
	"forgeflow/internal/storage"
	"forgeflow/internal/worker"
)

var quiet = slog.New(slog.NewTextHandler(io.Discard, nil))

// scrape returns the registry's exposition text, as Prometheus would see it.
func scrape(t *testing.T, reg *prometheus.Registry) string {
	t.Helper()
	rec := httptest.NewRecorder()
	Handler(reg).ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("scrape: %d %s", rec.Code, rec.Body)
	}
	return rec.Body.String()
}

// Requests are labelled by the route pattern that matched, never by the raw
// path, so one series per job id cannot happen.
func TestHTTPMetricsUseRoutePatterns(t *testing.T) {
	reg := prometheus.NewRegistry()
	m := NewHTTP(reg)
	mux := http.NewServeMux()
	mux.HandleFunc("GET /jobs/{id}", func(w http.ResponseWriter, r *http.Request) {
		if r.PathValue("id") == "missing" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		_, _ = w.Write([]byte("{}")) // implicit 200
	})
	h := m.Wrap(mux)
	for _, path := range []string{"/jobs/a1", "/jobs/b2", "/jobs/missing", "/wp-login.php"} {
		h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, path, nil))
	}
	h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodPost, "/jobs/a1", nil)) // 405

	for labels, want := range map[[2]string]float64{
		{"GET /jobs/{id}", "200"}: 2,
		{"GET /jobs/{id}", "404"}: 1,
		{"unmatched", "404"}:      1,
		{"unmatched", "405"}:      1,
	} {
		if got := testutil.ToFloat64(m.requests.WithLabelValues(labels[0], labels[1])); got != want {
			t.Errorf("requests%v = %v, want %v", labels, got, want)
		}
	}
	out := scrape(t, reg)
	for _, raw := range []string{"a1", "b2", "wp-login"} {
		if strings.Contains(out, raw) {
			t.Errorf("raw path %q leaked into a label", raw)
		}
	}
	if n := testutil.ToFloat64(m.inFlight); n != 0 {
		t.Errorf("in flight after all requests = %v", n)
	}
}

func TestWorkerMetrics(t *testing.T) {
	reg := prometheus.NewRegistry()
	leader := true
	m := NewWorker(reg, "w-7", 4, func() bool { return leader })
	m.InitTypes([]string{"email.send", "report"})

	// Every series exists at 0 before anything happens.
	if n := testutil.CollectAndCount(m.finished); n != 2*len(worker.Outcomes) {
		t.Errorf("%d finished series after InitTypes, want %d", n, 2*len(worker.Outcomes))
	}
	if !strings.Contains(scrape(t, reg), `forgeflow_jobs_finished_total{outcome="dead_lettered",type="report"} 0`) {
		t.Error("dead_lettered series for report not pre-created at 0")
	}

	m.JobStarted("email.send", 1500*time.Millisecond)
	m.JobStarted("report", 0)
	if got := testutil.ToFloat64(m.busy); got != 2 {
		t.Errorf("busy = %v, want 2", got)
	}
	m.JobFinished("email.send", true, 200*time.Millisecond, worker.OutcomeSucceeded)
	m.JobFinished("report", false, 3*time.Second, worker.OutcomeRetry)
	if got := testutil.ToFloat64(m.busy); got != 0 {
		t.Errorf("busy = %v after both finished, want 0", got)
	}
	if got := testutil.ToFloat64(m.finished.WithLabelValues("report", "retry")); got != 1 {
		t.Errorf("report retries = %v", got)
	}
	m.LeasesRecovered(jobs.StatusFailed, 2)
	m.LeasesRecovered(jobs.StatusRetrying, 1)
	if d, r := testutil.ToFloat64(m.leasesRecovered.WithLabelValues("dead_lettered")),
		testutil.ToFloat64(m.leasesRecovered.WithLabelValues("retry")); d != 2 || r != 1 {
		t.Errorf("leases recovered: dead %v, retry %v", d, r)
	}

	out := scrape(t, reg)
	for _, want := range []string{
		"forgeflow_worker_slots 4",
		`forgeflow_worker_info{worker_id="w-7"} 1`,
		"forgeflow_maintenance_leader 1",
		`forgeflow_job_queue_wait_seconds_count{type="email.send"} 1`,
		`forgeflow_job_execution_seconds_count{result="error",type="report"} 1`,
	} {
		if !strings.Contains(out, want) {
			t.Errorf("scrape lacks %q", want)
		}
	}
	leader = false
	if !strings.Contains(scrape(t, reg), "forgeflow_maintenance_leader 0") {
		t.Error("leader gauge not re-read at scrape time")
	}
}

type fakeQueue struct {
	st  storage.QueueStats
	err error
}

func (f fakeQueue) QueueStats(context.Context) (storage.QueueStats, error) { return f.st, f.err }

func TestQueueCollector(t *testing.T) {
	reg := prometheus.NewRegistry()
	reg.MustRegister(NewQueueCollector(fakeQueue{st: storage.QueueStats{
		Jobs: []storage.JobCount{
			{Status: jobs.StatusPending, Type: "email.send", Count: 12, Oldest: 90 * time.Second},
			{Status: jobs.StatusFailed, Type: "report", Count: 3, Oldest: time.Hour},
		},
		Workflows: map[jobs.WorkflowStatus]int{jobs.WorkflowRunning: 2},
	}}, quiet))
	out := scrape(t, reg)
	for _, want := range []string{
		`forgeflow_jobs{status="pending",type="email.send"} 12`,
		`forgeflow_jobs_oldest_seconds{status="pending",type="email.send"} 90`,
		`forgeflow_jobs{status="failed",type="report"} 3`,
		`forgeflow_workflows{status="running"} 2`,
		`forgeflow_workflows{status="failed"} 0`, // zero-filled, not missing
		"forgeflow_queue_stats_up 1",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("scrape lacks %q", want)
		}
	}
}

// When the database cannot be read, the queue series disappear (rather than
// reading 0, which would look like an empty, healthy queue), the up gauge
// says why, and the rest of the scrape still works.
func TestQueueCollectorDatabaseDown(t *testing.T) {
	reg := NewRegistry()
	reg.MustRegister(NewQueueCollector(fakeQueue{err: errors.New("connection refused")}, quiet))
	out := scrape(t, reg)
	if !strings.Contains(out, "forgeflow_queue_stats_up 0") {
		t.Error("up gauge not 0 with the database down")
	}
	if strings.Contains(out, "forgeflow_jobs{") || strings.Contains(out, "forgeflow_workflows{") {
		t.Error("queue series reported although the query failed")
	}
	if !strings.Contains(out, "go_goroutines") {
		t.Error("other metrics missing from the scrape")
	}
}

// Client-chosen job types cannot explode the number of series.
func TestCapTypes(t *testing.T) {
	var counts []storage.JobCount
	for i := range 80 {
		counts = append(counts, storage.JobCount{Status: jobs.StatusPending, Type: fmt.Sprintf("t%02d", i), Count: 100 + i,
			Oldest: time.Duration(i) * time.Second})
	}
	counts = append(counts, storage.JobCount{Status: jobs.StatusFailed, Type: "t00", Count: 5})
	out := capTypes(counts, 50)

	types := map[string]bool{}
	var other storage.JobCount
	for _, c := range out {
		types[c.Type] = true
		if c.Type == otherType && c.Status == jobs.StatusPending {
			other = c
		}
	}
	if len(types) != 50 {
		t.Errorf("%d distinct types reported, want 50 (49 + %s)", len(types), otherType)
	}
	// The 49 biggest (t31..t79) are kept; t00..t30 are merged.
	if !types["t79"] || types["t30"] || other.Count != 31*100+(30*31)/2 || other.Oldest != 30*time.Second {
		t.Errorf("other = %+v; kept t79 %v, t30 %v", other, types["t79"], types["t30"])
	}
	if got := capTypes(counts[:10], 50); len(got) != 10 {
		t.Errorf("under the cap: %d entries, want all 10 untouched", len(got))
	}
}
