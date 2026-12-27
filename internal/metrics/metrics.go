// Package metrics exposes ForgeFlow's Prometheus metrics. It is the only
// package that imports the Prometheus client; the worker pool, the sweeper
// and the API report through small interfaces they declare themselves.
//
// Where each number comes from, and why:
//
//   - Events (jobs started/finished, execution and queue-wait durations,
//     retries, lease losses) are counted by the process where they happen,
//     as counters and histograms. Prometheus sums them across processes and
//     turns counters into rates; a crash loses at most one scrape interval.
//   - State (how many jobs are pending right now, how old the oldest is)
//     is not knowable by any single process: it lives in PostgreSQL, so the
//     API reads it from there on each scrape (QueueCollector). Only the
//     live states are counted; finished jobs grow forever and are measured
//     as rates of the event counters instead.
//
// Labels: every label value multiplies the number of time series. Labels
// here are bounded: job types a worker has handlers for, fixed outcome and
// status sets, and route patterns (never raw paths: /jobs/<uuid> would make
// one series per job). Job types read from the database are capped (see
// maxTypeSeries), because clients choose them.
package metrics

import (
	"net/http"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"forgeflow/internal/buildinfo"
)

const namespace = "forgeflow"

// NewRegistry returns a registry with the Go runtime and process collectors
// (goroutines, GC, heap, CPU, open file descriptors). A registry per process,
// rather than the client's global one, keeps tests independent and makes
// every exported metric an explicit decision.
func NewRegistry() *prometheus.Registry {
	reg := prometheus.NewRegistry()
	reg.MustRegister(
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
		// Which build each instance runs: during a rolling deploy, two do.
		prometheus.NewGaugeFunc(prometheus.GaugeOpts{
			Name:        "forgeflow_build_info",
			Help:        "Always 1; the version label says which ForgeFlow build this process runs.",
			ConstLabels: prometheus.Labels{"version": buildinfo.Version},
		}, func() float64 { return 1 }),
	)
	return reg
}

// Handler serves the registry. It negotiates the format: the text format
// for curl and most scrapers, protobuf for a Prometheus that asks for it
// (needed to carry native histograms). A collector that fails (say, the
// database is down) does not fail the whole scrape: the other metrics are
// still served.
func Handler(reg *prometheus.Registry) http.Handler {
	return promhttp.HandlerFor(reg, promhttp.HandlerOpts{Registry: reg, ErrorHandling: promhttp.ContinueOnError})
}

// Histograms are exported twice:
//
//   - as native histograms (bucket factor 1.1): Prometheus keeps
//     exponential buckets that adapt to the data, so quantiles are within
//     ~10% whatever the range. Needs Prometheus's native-histograms feature;
//     the dashboard's quantiles use them.
//   - as classic histograms with the fixed buckets below, for any scraper
//     without native histogram support, and for _sum/_count (averages).
//
// Measured on 300 real queue waits: the classic buckets (each ~2.7× the
// previous) put p95 at 2.76 s against an exact 1.54 s (+80%), because
// histogram_quantile interpolates linearly inside a wide bucket.
const (
	nativeBucketFactor = 1.1
	nativeMaxBuckets   = 160 // per histogram; beyond this the client halves the resolution
)

// Classic buckets. Jobs range from milliseconds (send an email) to minutes
// (render a report), so buckets grow exponentially: equal relative
// precision across the range with few buckets (each bucket is one series
// per label combination).
var (
	// 5 ms .. 10 min, 15 buckets (each ~2.3× the previous).
	executionBuckets = prometheus.ExponentialBucketsRange(0.005, 600, 15)
	// 1 ms .. 1 h, 16 buckets: an idle system picks jobs up in milliseconds;
	// an overloaded one can leave them queued for a long time.
	queueWaitBuckets = prometheus.ExponentialBucketsRange(0.001, 3600, 16)
)
