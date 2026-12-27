package metrics

import (
	"cmp"
	"context"
	"log/slog"
	"slices"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"forgeflow/internal/jobs"
	"forgeflow/internal/storage"
)

// QueueSource is what QueueCollector reads. *storage.JobStore implements it.
type QueueSource interface {
	QueueStats(ctx context.Context) (storage.QueueStats, error)
}

// maxTypeSeries caps the job types QueueCollector reports one by one. Job
// types come from clients: without a cap, a client submitting job types
// "t1".."t100000" would create 100,000 series per status and overload
// Prometheus. Beyond the cap, the least populated types are summed into
// type="_other".
const maxTypeSeries = 50

const otherType = "_other"

// QueueCollector exports the queue's current state, read from PostgreSQL on
// each scrape: jobs per live status and type, the age of the oldest job in
// each, and running/failed workflows. Register it in ONE kind of process
// (the API): it describes the shared queue, not the process, so every
// replica reports the same numbers; dashboards take max() across replicas.
//
// On a scrape whose query fails, the queue series are omitted (not reported
// as 0, which would look like an empty queue) and forgeflow_queue_stats_up
// is 0.
type QueueCollector struct {
	src     QueueSource
	timeout time.Duration
	log     *slog.Logger

	jobs, oldest, workflows, up, duration *prometheus.Desc
}

func NewQueueCollector(src QueueSource, log *slog.Logger) *QueueCollector {
	return &QueueCollector{
		src: src, timeout: 5 * time.Second, log: log,
		jobs: prometheus.NewDesc(namespace+"_jobs", "Jobs in a live state (blocked, pending, running, retrying, failed = dead-letter queue), by type.",
			[]string{"status", "type"}, nil),
		oldest: prometheus.NewDesc(namespace+"_jobs_oldest_seconds",
			"Age of the oldest job in this state, since it entered it. For pending: how long the oldest claimable job has waited.",
			[]string{"status", "type"}, nil),
		workflows: prometheus.NewDesc(namespace+"_workflows", "Workflows by status (running, failed).",
			[]string{"status"}, nil),
		up: prometheus.NewDesc(namespace+"_queue_stats_up", "1 if the last queue statistics query succeeded.",
			nil, nil),
		duration: prometheus.NewDesc(namespace+"_queue_stats_duration_seconds", "Time the queue statistics query took.",
			nil, nil),
	}
}

func (c *QueueCollector) Describe(ch chan<- *prometheus.Desc) {
	for _, d := range []*prometheus.Desc{c.jobs, c.oldest, c.workflows, c.up, c.duration} {
		ch <- d
	}
}

func (c *QueueCollector) Collect(ch chan<- prometheus.Metric) {
	ctx, cancel := context.WithTimeout(context.Background(), c.timeout)
	defer cancel()
	start := time.Now()
	st, err := c.src.QueueStats(ctx)
	ch <- prometheus.MustNewConstMetric(c.duration, prometheus.GaugeValue, time.Since(start).Seconds())
	if err != nil {
		c.log.Warn("queue statistics unavailable for metrics", "err", err)
		ch <- prometheus.MustNewConstMetric(c.up, prometheus.GaugeValue, 0)
		return
	}
	ch <- prometheus.MustNewConstMetric(c.up, prometheus.GaugeValue, 1)

	for _, jc := range capTypes(st.Jobs, maxTypeSeries) {
		ch <- prometheus.MustNewConstMetric(c.jobs, prometheus.GaugeValue, float64(jc.Count), string(jc.Status), jc.Type)
		ch <- prometheus.MustNewConstMetric(c.oldest, prometheus.GaugeValue, jc.Oldest.Seconds(), string(jc.Status), jc.Type)
	}
	// Both workflow states always present, so "no failed workflows" is a
	// 0, not a gap.
	for _, s := range []jobs.WorkflowStatus{jobs.WorkflowRunning, jobs.WorkflowFailed} {
		ch <- prometheus.MustNewConstMetric(c.workflows, prometheus.GaugeValue, float64(st.Workflows[s]), string(s))
	}
}

// capTypes keeps the limit-1 job types with the most live jobs and merges
// all others into otherType (counts summed, oldest = the maximum), so at
// most limit types are reported per status.
func capTypes(counts []storage.JobCount, limit int) []storage.JobCount {
	totals := map[string]int{}
	for _, c := range counts {
		totals[c.Type] += c.Count
	}
	if len(totals) <= limit {
		return counts
	}
	types := make([]string, 0, len(totals))
	for t := range totals {
		types = append(types, t)
	}
	slices.SortFunc(types, func(a, b string) int {
		return cmp.Or(cmp.Compare(totals[b], totals[a]), cmp.Compare(a, b))
	})
	keep := map[string]bool{}
	for _, t := range types[:limit-1] {
		keep[t] = true
	}

	var out []storage.JobCount
	other := map[string]*storage.JobCount{} // per status
	for _, c := range counts {
		if keep[c.Type] {
			out = append(out, c)
			continue
		}
		o, ok := other[string(c.Status)]
		if !ok {
			o = &storage.JobCount{Status: c.Status, Type: otherType}
			other[string(c.Status)] = o
		}
		o.Count += c.Count
		o.Oldest = max(o.Oldest, c.Oldest)
	}
	for _, s := range storage.LiveStatuses {
		if o, ok := other[string(s)]; ok {
			out = append(out, *o)
		}
	}
	return out
}

// PoolSource is what PoolCollector reads. *storage.JobStore implements it.
type PoolSource interface{ PoolStats() storage.PoolStats }

// PoolCollector exports this process's database connection pool. Pool
// exhaustion shows as empty_acquires rising: requests wait for a connection
// before they even reach the database.
type PoolCollector struct {
	src                                      PoolSource
	conns, maxConns, acquires, empty, waited *prometheus.Desc
}

func NewPoolCollector(src PoolSource) *PoolCollector {
	return &PoolCollector{
		src: src,
		conns: prometheus.NewDesc(namespace+"_db_pool_connections", "Database connections by state (acquired = in use, idle).",
			[]string{"state"}, nil),
		maxConns: prometheus.NewDesc(namespace+"_db_pool_max_connections", "Configured maximum pool size.", nil, nil),
		acquires: prometheus.NewDesc(namespace+"_db_pool_acquires_total", "Connections acquired from the pool.", nil, nil),
		empty: prometheus.NewDesc(namespace+"_db_pool_empty_acquires_total",
			"Acquisitions that had to wait because no idle connection was available.", nil, nil),
		waited: prometheus.NewDesc(namespace+"_db_pool_acquire_seconds_total", "Total time spent acquiring connections.", nil, nil),
	}
}

func (c *PoolCollector) Describe(ch chan<- *prometheus.Desc) {
	for _, d := range []*prometheus.Desc{c.conns, c.maxConns, c.acquires, c.empty, c.waited} {
		ch <- d
	}
}

func (c *PoolCollector) Collect(ch chan<- prometheus.Metric) {
	st := c.src.PoolStats()
	ch <- prometheus.MustNewConstMetric(c.conns, prometheus.GaugeValue, float64(st.Acquired), "acquired")
	ch <- prometheus.MustNewConstMetric(c.conns, prometheus.GaugeValue, float64(st.Idle), "idle")
	ch <- prometheus.MustNewConstMetric(c.maxConns, prometheus.GaugeValue, float64(st.Max))
	ch <- prometheus.MustNewConstMetric(c.acquires, prometheus.CounterValue, float64(st.Acquires))
	ch <- prometheus.MustNewConstMetric(c.empty, prometheus.CounterValue, float64(st.EmptyAcquires))
	ch <- prometheus.MustNewConstMetric(c.waited, prometheus.CounterValue, st.AcquireTime.Seconds())
}
