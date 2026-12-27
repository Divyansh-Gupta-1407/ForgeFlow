package metrics

import (
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"forgeflow/internal/jobs"
	"forgeflow/internal/worker"
)

// Worker holds a worker process's metrics. It implements worker.Observer
// (execution events) and recovery.Recorder (maintenance).
//
// The questions they answer, as PromQL (summed over all workers):
//
//	throughput        sum(rate(forgeflow_jobs_finished_total[5m]))
//	success rate      sum(rate(forgeflow_jobs_finished_total{outcome="succeeded"}[5m]))
//	                    / sum(rate(forgeflow_jobs_finished_total[5m]))
//	retry rate        sum(rate(forgeflow_jobs_finished_total{outcome="retry"}[5m])) / (same total)
//	avg execution     sum(rate(forgeflow_job_execution_seconds_sum[5m]))
//	                    / sum(rate(forgeflow_job_execution_seconds_count[5m]))
//	p95 queue wait    histogram_quantile(0.95, sum by (le) (rate(forgeflow_job_queue_wait_seconds_bucket[5m])))
//	utilization       sum(forgeflow_worker_busy_slots) / sum(forgeflow_worker_slots)
type Worker struct {
	started         *prometheus.CounterVec
	finished        *prometheus.CounterVec
	execution       *prometheus.HistogramVec
	queueWait       *prometheus.HistogramVec
	busy            prometheus.Gauge
	claimErrors     prometheus.Counter
	rateLimited     *prometheus.CounterVec
	leasesRecovered *prometheus.CounterVec
	retriesPromoted prometheus.Counter
	workersDead     prometheus.Counter
	jobsDeleted     prometheus.Counter
}

// NewWorker registers a worker process's metrics. slots is its concurrency;
// workerID is exported as forgeflow_worker_info{worker_id}, so dashboards can
// show which worker a scrape target (host:port) is.
// isLeader, if not nil, is exported as forgeflow_maintenance_leader (read at
// scrape time). Call InitTypes once the handlers are registered.
func NewWorker(reg prometheus.Registerer, workerID string, slots int, isLeader func() bool) *Worker {
	m := &Worker{
		started: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: namespace, Name: "jobs_started_total",
			Help: "Jobs claimed and started by this worker, by type.",
		}, []string{"type"}),
		finished: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: namespace, Name: "jobs_finished_total",
			Help: "Job executions finished by this worker, by type and recorded outcome " +
				"(succeeded, retry, dead_lettered, released, lease_lost, fenced, unrecorded).",
		}, []string{"type", "outcome"}),
		execution: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: namespace, Name: "job_execution_seconds",
			Help:                        "Handler run time, by type and result (ok, error).",
			Buckets:                     executionBuckets,
			NativeHistogramBucketFactor: nativeBucketFactor, NativeHistogramMaxBucketNumber: nativeMaxBuckets,
			NativeHistogramMinResetDuration: time.Hour,
		}, []string{"type", "result"}),
		queueWait: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: namespace, Name: "job_queue_wait_seconds",
			Help:                        "Time a job was claimable (pending) before a worker claimed it, by type.",
			Buckets:                     queueWaitBuckets,
			NativeHistogramBucketFactor: nativeBucketFactor, NativeHistogramMaxBucketNumber: nativeMaxBuckets,
			NativeHistogramMinResetDuration: time.Hour,
		}, []string{"type"}),
		busy: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: namespace, Name: "worker_busy_slots",
			Help: "Slots of this worker currently executing a job.",
		}),
		claimErrors: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: namespace, Name: "worker_claim_errors_total",
			Help: "Claim queries that failed (database unreachable or erroring).",
		}),
		rateLimited: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: namespace, Name: "rate_limited_claims_total",
			Help: "Claims that skipped a job type because its rate limit was spent.",
		}, []string{"type"}),
		leasesRecovered: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: namespace, Name: "leases_recovered_total",
			Help: "Expired leases recovered by this process's sweeper (a worker crashed or hung), by outcome (retry, dead_lettered).",
		}, []string{"outcome"}),
		retriesPromoted: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: namespace, Name: "retries_promoted_total",
			Help: "Retrying jobs whose backoff ended, made pending by this process's sweeper.",
		}),
		workersDead: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: namespace, Name: "workers_marked_dead_total",
			Help: "Workers marked dead in the registry by this process's sweeper (stopped heartbeating).",
		}),
		jobsDeleted: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: namespace, Name: "jobs_deleted_total",
			Help: "Finished jobs deleted by retention (FORGEFLOW_JOB_RETENTION) in this process's sweeper.",
		}),
	}
	slotsGauge := prometheus.NewGauge(prometheus.GaugeOpts{
		Namespace: namespace, Name: "worker_slots",
		Help: "Jobs this worker can run at once (its concurrency).",
	})
	slotsGauge.Set(float64(slots))
	info := prometheus.NewGauge(prometheus.GaugeOpts{
		Namespace: namespace, Name: "worker_info",
		Help:        "Always 1; labels identify the worker process behind this scrape target.",
		ConstLabels: prometheus.Labels{"worker_id": workerID},
	})
	info.Set(1)
	reg.MustRegister(m.started, m.finished, m.execution, m.queueWait, m.busy, slotsGauge, info,
		m.claimErrors, m.rateLimited, m.leasesRecovered, m.retriesPromoted, m.workersDead, m.jobsDeleted)
	if isLeader != nil {
		reg.MustRegister(prometheus.NewGaugeFunc(prometheus.GaugeOpts{
			Namespace: namespace, Name: "maintenance_leader",
			Help: "1 if this process currently runs maintenance (sweeps, promotion), else 0.",
		}, func() float64 {
			if isLeader() {
				return 1
			}
			return 0
		}))
	}

	m.leasesRecovered.WithLabelValues("retry")
	m.leasesRecovered.WithLabelValues("dead_lettered")
	return m
}

// InitTypes creates every per-type series at 0. A counter that appears only
// on its first increment has no earlier sample, so rate() and increase()
// miss that first event, and "no dead letters yet" shows as "no data"
// instead of 0.
func (m *Worker) InitTypes(types []string) {
	for _, t := range types {
		m.started.WithLabelValues(t)
		m.queueWait.WithLabelValues(t)
		m.execution.WithLabelValues(t, "ok")
		m.execution.WithLabelValues(t, "error")
		for _, o := range worker.Outcomes {
			m.finished.WithLabelValues(t, string(o))
		}
	}
}

func (m *Worker) JobStarted(jobType string, queueWait time.Duration) {
	m.started.WithLabelValues(jobType).Inc()
	m.queueWait.WithLabelValues(jobType).Observe(queueWait.Seconds())
	m.busy.Inc()
}

func (m *Worker) JobFinished(jobType string, handlerOK bool, took time.Duration, outcome worker.Outcome) {
	m.busy.Dec()
	m.finished.WithLabelValues(jobType, string(outcome)).Inc()
	result := "ok"
	if !handlerOK {
		result = "error"
	}
	m.execution.WithLabelValues(jobType, result).Observe(took.Seconds())
}

func (m *Worker) ClaimFailed()               { m.claimErrors.Inc() }
func (m *Worker) RateLimited(jobType string) { m.rateLimited.WithLabelValues(jobType).Inc() }

func (m *Worker) LeasesRecovered(outcome jobs.Status, n int) {
	label := "retry"
	if outcome == jobs.StatusFailed {
		label = "dead_lettered"
	}
	m.leasesRecovered.WithLabelValues(label).Add(float64(n))
}

func (m *Worker) RetriesPromoted(n int)   { m.retriesPromoted.Add(float64(n)) }
func (m *Worker) WorkersMarkedDead(n int) { m.workersDead.Add(float64(n)) }
func (m *Worker) JobsDeleted(n int)       { m.jobsDeleted.Add(float64(n)) }
