// Command loadgen measures ForgeFlow end to end: it submits jobs through the
// API as fast as it can (or at a fixed rate), waits until workers have
// finished them, and reports throughput and latency percentiles.
//
// Timings come from the job rows in PostgreSQL (created_at, started_at,
// finished_at, all on the database clock), not from loadgen's own clock, so
// they mean the same thing however loadgen itself is scheduled. Every job of
// a run carries {"run": "<id>"} in its payload, so runs never mix with each
// other or with existing jobs.
//
//	go run ./cmd/loadgen -jobs 20000 -concurrency 64
//	go run ./cmd/loadgen -jobs 5000 -payload '{"duration_ms": 50}' -type sleep
//	go run ./cmd/loadgen -jobs 6000 -rate 500 -priorities   # fixed rate, priority 0-9
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"os"
	"os/signal"
	"slices"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
)

type options struct {
	api, db     string
	token       string
	jobs        int
	concurrency int
	rate        float64
	jobType     string
	payload     string
	priorities  bool
	timeout     time.Duration
	asJSON      bool
}

func main() {
	var o options
	flag.StringVar(&o.api, "api", "http://localhost:8080", "API base URL")
	flag.StringVar(&o.token, "token", os.Getenv("FORGEFLOW_API_TOKEN"), "API bearer token (default $FORGEFLOW_API_TOKEN)")
	flag.StringVar(&o.db, "db", envOr("FORGEFLOW_DATABASE_URL", "postgres://forgeflow:forgeflow@localhost:5432/forgeflow?sslmode=disable"),
		"PostgreSQL URL, to read job timings (default $FORGEFLOW_DATABASE_URL)")
	flag.IntVar(&o.jobs, "jobs", 5000, "jobs to submit")
	flag.IntVar(&o.concurrency, "concurrency", 32, "concurrent submitters")
	flag.Float64Var(&o.rate, "rate", 0, "submissions per second across all submitters (0 = as fast as possible)")
	flag.StringVar(&o.jobType, "type", "noop", "job type")
	flag.StringVar(&o.payload, "payload", "{}", "JSON object payload; loadgen adds \"run\"")
	flag.BoolVar(&o.priorities, "priorities", false, "give jobs random priorities 0-9 and report queue wait per priority")
	flag.DurationVar(&o.timeout, "timeout", 10*time.Minute, "give up waiting for the jobs after this long")
	flag.BoolVar(&o.asJSON, "json", false, "print the report as JSON")
	flag.Parse()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, o); err != nil {
		fmt.Fprintln(os.Stderr, "loadgen:", err)
		os.Exit(1)
	}
}

// report is what one run measured. Durations are in milliseconds.
type report struct {
	Run           string  `json:"run"`
	Jobs          int     `json:"jobs"`
	Succeeded     int     `json:"succeeded"`
	SubmitSeconds float64 `json:"submit_seconds"`
	SubmitRate    float64 `json:"submit_per_second"`
	SubmitP50     float64 `json:"submit_p50_ms"`
	SubmitP99     float64 `json:"submit_p99_ms"`
	// Throughput: jobs finished per second, between the first job's
	// creation and the last job's completion.
	DrainSeconds float64 `json:"drain_seconds"`
	Throughput   float64 `json:"throughput_per_second"`
	// Processing rate alone: between the first start and the last finish.
	// With a pre-filled queue (-preload) this is the workers' capacity.
	WorkSeconds    float64 `json:"work_seconds"`
	WorkThroughput float64 `json:"work_throughput_per_second"`
	// From creation to start (queue wait), start to finish (execution) and
	// creation to finish (end to end): p50, p95, p99, max.
	QueueWait  [4]float64         `json:"queue_wait_ms"`
	Execution  [4]float64         `json:"execution_ms"`
	EndToEnd   [4]float64         `json:"end_to_end_ms"`
	ByPriority map[int][2]float64 `json:"queue_wait_by_priority_ms,omitempty"` // p50, p95
}

func run(ctx context.Context, o options) error {
	var base map[string]any
	if err := json.Unmarshal([]byte(o.payload), &base); err != nil {
		return fmt.Errorf("-payload must be a JSON object: %w", err)
	}
	pool, err := pgxpool.New(ctx, o.db)
	if err != nil {
		return err
	}
	defer pool.Close()
	if err := pool.Ping(ctx); err != nil {
		return fmt.Errorf("database: %w", err)
	}

	rep := report{Run: uuid.NewString()[:8], Jobs: o.jobs}
	base["run"] = rep.Run

	// --- submit ---
	client := &http.Client{
		Timeout:   30 * time.Second,
		Transport: &http.Transport{MaxIdleConnsPerHost: o.concurrency, MaxConnsPerHost: o.concurrency},
	}
	var (
		next      atomic.Int64
		mu        sync.Mutex
		latencies = make([]time.Duration, 0, o.jobs)
		firstErr  error
		wg        sync.WaitGroup
	)
	var tick <-chan time.Time
	if o.rate > 0 {
		t := time.NewTicker(time.Duration(float64(time.Second) / o.rate))
		defer t.Stop()
		tick = t.C
	}
	start := time.Now()
	for range o.concurrency {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for next.Add(1) <= int64(o.jobs) {
				if tick != nil {
					select {
					case <-tick:
					case <-ctx.Done():
						return
					}
				}
				body := map[string]any{"type": o.jobType, "payload": base}
				if o.priorities {
					body["priority"] = rand.IntN(10)
				}
				t0 := time.Now()
				err := submit(ctx, client, o.api, o.token, body)
				d := time.Since(t0)
				mu.Lock()
				if err != nil && firstErr == nil {
					firstErr = err
				}
				latencies = append(latencies, d)
				mu.Unlock()
				if err != nil {
					return
				}
			}
		}()
	}
	wg.Wait()
	if firstErr != nil {
		return firstErr
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	rep.SubmitSeconds = time.Since(start).Seconds()
	rep.SubmitRate = float64(o.jobs) / rep.SubmitSeconds
	slices.Sort(latencies)
	rep.SubmitP50 = ms(latencies[len(latencies)/2])
	rep.SubmitP99 = ms(latencies[len(latencies)*99/100])
	// Progress goes to stderr, so it never mixes with -json output.
	fmt.Fprintf(os.Stderr, "run %s: submitted %d jobs in %.1fs (%.0f/s); waiting for workers...\n",
		rep.Run, o.jobs, rep.SubmitSeconds, rep.SubmitRate)

	// --- wait ---
	// Poll cheaply: through the status index, live statuses only. A filter
	// on payload alone scans the whole table, and at 10 polls a second on a
	// 250k-row table that cost PostgreSQL ~0.75 ms of CPU per job measured,
	// a large share of what this tool is trying to measure.
	waitCtx, cancel := context.WithTimeout(ctx, o.timeout)
	defer cancel()
	for {
		var open int
		err := pool.QueryRow(waitCtx, `
			SELECT count(*) FROM jobs
			 WHERE status IN ('blocked', 'pending', 'running', 'retrying') AND payload->>'run' = $1`, rep.Run).Scan(&open)
		if err != nil {
			return fmt.Errorf("waiting for jobs: %w", err)
		}
		if open == 0 {
			break
		}
		select {
		case <-waitCtx.Done():
			return fmt.Errorf("%d jobs still unfinished after %s", open, o.timeout)
		case <-time.After(250 * time.Millisecond):
		}
	}

	// --- measure ---
	err = pool.QueryRow(ctx, `
		WITH r AS (
		  SELECT extract(epoch FROM started_at - created_at) * 1000 AS wait,
		         extract(epoch FROM finished_at - started_at) * 1000 AS exec,
		         extract(epoch FROM finished_at - created_at) * 1000 AS e2e,
		         status, created_at, started_at, finished_at
		    FROM jobs WHERE payload->>'run' = $1)
		SELECT count(*) FILTER (WHERE status = 'succeeded'),
		       extract(epoch FROM max(finished_at) - min(created_at)),
		       extract(epoch FROM max(finished_at) - min(started_at)),
		       percentile_cont(ARRAY[0.5, 0.95, 0.99, 1]) WITHIN GROUP (ORDER BY wait),
		       percentile_cont(ARRAY[0.5, 0.95, 0.99, 1]) WITHIN GROUP (ORDER BY exec),
		       percentile_cont(ARRAY[0.5, 0.95, 0.99, 1]) WITHIN GROUP (ORDER BY e2e)
		  FROM r`, rep.Run).Scan(&rep.Succeeded, &rep.DrainSeconds, &rep.WorkSeconds, &rep.QueueWait, &rep.Execution, &rep.EndToEnd)
	if err != nil {
		return fmt.Errorf("measure: %w", err)
	}
	rep.Throughput = float64(rep.Jobs) / rep.DrainSeconds
	rep.WorkThroughput = float64(rep.Jobs) / rep.WorkSeconds

	if o.priorities {
		rows, err := pool.Query(ctx, `
			SELECT priority, percentile_cont(ARRAY[0.5, 0.95]) WITHIN GROUP
			         (ORDER BY extract(epoch FROM started_at - created_at) * 1000)
			  FROM jobs WHERE payload->>'run' = $1 GROUP BY priority`, rep.Run)
		if err != nil {
			return err
		}
		rep.ByPriority = map[int][2]float64{}
		for rows.Next() {
			var p int
			var q [2]float64
			if err := rows.Scan(&p, &q); err != nil {
				return err
			}
			rep.ByPriority[p] = q
		}
		if err := rows.Err(); err != nil {
			return err
		}
	}

	if o.asJSON {
		return json.NewEncoder(os.Stdout).Encode(rep)
	}
	printReport(rep)
	return nil
}

func submit(ctx context.Context, c *http.Client, api, token string, body any) error {
	b, _ := json.Marshal(body)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, api+"/jobs", bytes.NewReader(b))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := c.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	msg, _ := io.ReadAll(resp.Body) // drain, so the connection is reused
	if resp.StatusCode != http.StatusAccepted {
		return errors.New("submit: " + resp.Status + " " + string(bytes.TrimSpace(msg)))
	}
	return nil
}

func printReport(r report) {
	fmt.Printf("run %s: %d jobs, %d succeeded\n", r.Run, r.Jobs, r.Succeeded)
	fmt.Printf("  submit      %8.0f jobs/s   (p50 %.1f ms, p99 %.1f ms per request)\n", r.SubmitRate, r.SubmitP50, r.SubmitP99)
	fmt.Printf("  throughput  %8.0f jobs/s   (%d jobs in %.2f s, first created to last finished)\n", r.Throughput, r.Jobs, r.DrainSeconds)
	fmt.Printf("  processing  %8.0f jobs/s   (first started to last finished, %.2f s)\n", r.WorkThroughput, r.WorkSeconds)
	fmt.Printf("  %-11s %10s %10s %10s %10s\n", "ms", "p50", "p95", "p99", "max")
	for _, row := range []struct {
		name string
		q    [4]float64
	}{{"queue wait", r.QueueWait}, {"execution", r.Execution}, {"end to end", r.EndToEnd}} {
		fmt.Printf("  %-11s %10.1f %10.1f %10.1f %10.1f\n", row.name, row.q[0], row.q[1], row.q[2], row.q[3])
	}
	if len(r.ByPriority) > 0 {
		fmt.Println("  queue wait by priority (p50 / p95 ms):")
		for p := 9; p >= 0; p-- {
			if q, ok := r.ByPriority[p]; ok {
				fmt.Printf("    %d: %8.1f / %8.1f\n", p, q[0], q[1])
			}
		}
	}
}

func ms(d time.Duration) float64 { return float64(d) / float64(time.Millisecond) }

func envOr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}
