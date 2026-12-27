// Package systemtest runs ForgeFlow as it runs for real: the api and worker
// binaries as separate processes, sharing PostgreSQL and Redis, while a
// chaos loop kills and freezes workers. It then checks the guarantees that
// no unit test can: across real crashes, every job finishes, side effects
// happen once, and workflows respect their dependencies.
//
// It needs PostgreSQL and Redis and takes about a minute:
//
//	FORGEFLOW_TEST_DATABASE_URL=postgres://forgeflow:forgeflow@localhost:5432/forgeflow?sslmode=disable \
//	FORGEFLOW_TEST_REDIS_URL=redis://localhost:6379/0 \
//	  go test -v -run TestSystem ./systemtest
//
// It is skipped under -short and when either URL is unset.
package systemtest

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	mrand "math/rand/v2"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"forgeflow/internal/storage"
	"forgeflow/migrations"
)

// Short leases so that crashes are noticed in seconds, not the default 30s.
var workerEnv = []string{
	"FORGEFLOW_WORKER_CONCURRENCY=4",
	"FORGEFLOW_LEASE_DURATION=2s",
	"FORGEFLOW_HEARTBEAT_INTERVAL=500ms",
	"FORGEFLOW_RECOVERY_INTERVAL=500ms",
	"FORGEFLOW_RETRY_BASE_DELAY=100ms",
	"FORGEFLOW_RETRY_MAX_DELAY=500ms",
	"FORGEFLOW_RETRY_PROMOTE_INTERVAL=200ms",
	"FORGEFLOW_LEADER_TTL=2s",
	"FORGEFLOW_WORKER_METRICS_ADDR=off",
	"FORGEFLOW_SHUTDOWN_TIMEOUT=5s",
}

// cluster is a running api and a set of workers.
type cluster struct {
	t        *testing.T
	bin      string   // directory holding the built binaries
	env      []string // shared environment
	logs     string   // directory for process output
	apiURL   string
	api      *proc
	mu       sync.Mutex
	workers  map[string]*proc // the current process of each worker
	starts   int
	stopping bool
}

// proc is one OS process; done is closed when it has exited.
type proc struct {
	cmd  *exec.Cmd
	done chan struct{}
}

func TestSystemUnderChaos(t *testing.T) {
	if testing.Short() {
		t.Skip("system test: skipped with -short")
	}
	dbURL, redisURL := os.Getenv("FORGEFLOW_TEST_DATABASE_URL"), os.Getenv("FORGEFLOW_TEST_REDIS_URL")
	if dbURL == "" || redisURL == "" {
		t.Skip("system test needs FORGEFLOW_TEST_DATABASE_URL and FORGEFLOW_TEST_REDIS_URL")
	}
	ctx := context.Background()
	db, url := newDatabase(t, dbURL)

	c := &cluster{t: t, bin: buildBinaries(t), logs: t.TempDir(), workers: map[string]*proc{}}
	c.env = append(os.Environ(),
		"FORGEFLOW_DATABASE_URL="+url,
		"FORGEFLOW_REDIS_URL="+redisURL,
		"FORGEFLOW_REDIS_PREFIX=forgeflow-system-"+randomHex(4)+":",
		"FORGEFLOW_LOG_LEVEL=warn",
	)
	c.startAPI()
	const nWorkers = 4
	for i := range nWorkers {
		c.startWorker(fmt.Sprintf("w%d", i))
	}
	t.Cleanup(c.stopAll)

	// The workload: every kind of job the guarantees cover. Every job that is
	// meant to succeed gets a large attempt budget, because each kill or
	// freeze that strands a job costs it one attempt.
	const budget = 25
	var want struct{ succeed, deadLetter, charges, workflows, idempotent int }
	submitStart := time.Now()
	var wg sync.WaitGroup
	submit := func(n int, body func(i int) any) {
		for i := range n {
			wg.Add(1)
			go func() { defer wg.Done(); c.post("/jobs", body(i), "") }()
		}
	}
	submit(200, func(int) any {
		return map[string]any{"type": "sleep", "payload": map[string]any{"duration_ms": 20 + mrand.IntN(400)}, "max_attempts": budget}
	})
	submit(40, func(int) any {
		return map[string]any{"type": "flaky", "payload": map[string]any{"fail_times": 2}, "max_attempts": budget}
	})
	submit(60, func(i int) any {
		return map[string]any{"type": "charge", "payload": map[string]any{"amount": 100 + i, "fail_receipt": 1}, "max_attempts": budget}
	})
	// Each of these kills its worker right after the provider has charged
	// and before the step is recorded: the one window that only the
	// provider's idempotency key protects.
	submit(10, func(i int) any {
		return map[string]any{"type": "charge", "payload": map[string]any{"amount": 500 + i, "crash_after_charge": true}, "max_attempts": budget}
	})
	submit(10, func(int) any {
		return map[string]any{"type": "fail", "payload": map[string]any{"permanent": true}}
	})
	want.succeed, want.deadLetter, want.charges = 200+40+60+10, 10, 60+10

	// Diamonds: a -> (b, c) -> d. Each node sleeps long enough to be caught
	// mid-run by a kill now and then.
	for range 20 {
		node := func(name string, deps ...string) map[string]any {
			return map[string]any{"name": name, "type": "sleep", "payload": map[string]any{"duration_ms": 100 + mrand.IntN(200)},
				"max_attempts": budget, "depends_on": deps}
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			c.post("/workflows", map[string]any{"name": "diamond", "jobs": []any{
				node("a"), node("b", "a"), node("c", "a"), node("d", "b", "c")}}, "")
		}()
	}
	want.workflows = 20
	want.succeed += 20 * 4

	// The same request sent 3 times at once with one Idempotency-Key must
	// create one job.
	for i := range 20 {
		key := fmt.Sprintf("system-%d", i)
		for range 3 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				c.post("/jobs", map[string]any{"type": "noop", "max_attempts": budget}, key)
			}()
		}
	}
	want.idempotent = 20
	want.succeed += 20

	// Chaos while the queue drains: SIGKILL (a crash: no cleanup, no
	// outcome recorded) or SIGSTOP for longer than the lease, then SIGCONT
	// (a zombie: it wakes up still believing it owns its jobs). The killed
	// or frozen worker is replaced or resumed, so capacity comes back.
	chaosDone := make(chan struct{})
	var kills, freezes int
	go func() {
		defer close(chaosDone)
		deadline := time.Now().Add(15 * time.Second)
		for time.Now().Before(deadline) {
			time.Sleep(time.Duration(400+mrand.IntN(600)) * time.Millisecond)
			id := fmt.Sprintf("w%d", mrand.IntN(nWorkers))
			if mrand.IntN(3) == 0 {
				c.freeze(id, 3*time.Second) // > 2s lease
				freezes++
			} else {
				c.kill(id) // its supervisor starts a replacement
				kills++
			}
		}
	}()
	wg.Wait()
	t.Logf("submitted in %s", time.Since(submitStart).Round(time.Millisecond))
	<-chaosDone
	t.Logf("chaos: %d kills, %d freezes, %d worker process starts", kills, freezes, c.starts)

	// Drain: every job must reach a terminal state.
	waitUntil(t, 90*time.Second, func() (bool, string) {
		var open int
		err := db.QueryRow(ctx, `SELECT count(*) FROM jobs WHERE status NOT IN ('succeeded', 'failed')`).Scan(&open)
		return err == nil && open == 0, fmt.Sprintf("%d jobs still open (err %v)", open, err)
	})

	// --- Invariants ----------------------------------------------------
	count := func(q string, args ...any) int {
		t.Helper()
		var n int
		if err := db.QueryRow(ctx, q, args...).Scan(&n); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		return n
	}
	check := func(what string, got, wantN int) {
		t.Helper()
		if got != wantN {
			t.Errorf("%s: got %d, want %d", what, got, wantN)
		} else {
			t.Logf("ok  %-58s %d", what, got)
		}
	}

	check("jobs succeeded", count(`SELECT count(*) FROM jobs WHERE status = 'succeeded'`), want.succeed)
	check("jobs dead-lettered (only the permanent failures)",
		count(`SELECT count(*) FROM jobs WHERE status = 'failed' AND type = 'fail'`), want.deadLetter)
	check("other jobs dead-lettered", count(`SELECT count(*) FROM jobs WHERE status = 'failed' AND type <> 'fail'`), 0)
	check("noop jobs from 60 idempotent requests", count(`SELECT count(*) FROM jobs WHERE type = 'noop'`), want.idempotent)

	// Exactly-once side effect: one provider charge per charge job, no
	// matter how often its handler ran.
	check("charge jobs", count(`SELECT count(*) FROM jobs WHERE type = 'charge'`), want.charges)
	check("provider charges", count(`SELECT count(*) FROM demo_charges`), want.charges)
	check("charge jobs with != 1 provider charge", count(`
		SELECT count(*) FROM jobs j WHERE j.type = 'charge'
		   AND (SELECT count(*) FROM demo_charges c WHERE c.job_id = j.id) <> 1`), 0)
	check("charge jobs whose recorded charge step differs from the provider", count(`
		SELECT count(*) FROM jobs j JOIN job_steps s ON s.job_id = j.id AND s.name = 'charge'
		  JOIN demo_charges c ON c.job_id = j.id
		 WHERE j.type = 'charge' AND s.result #>> '{}' <> c.id`), 0)

	// Workflows: all finished, and no job started before every one of its
	// dependencies had finished.
	check("workflows succeeded", count(`SELECT count(*) FROM workflows WHERE status = 'succeeded' AND succeeded_jobs = total_jobs`), want.workflows)
	check("dependencies violated (child started before parent finished)", count(`
		SELECT count(*) FROM job_dependencies d
		  JOIN jobs child ON child.id = d.job_id JOIN jobs parent ON parent.id = d.depends_on
		 WHERE child.started_at < parent.finished_at`), 0)

	// The state machine's bookkeeping holds on every row.
	check("succeeded jobs missing an owner, attempt or finish time", count(`
		SELECT count(*) FROM jobs WHERE status = 'succeeded'
		   AND (worker_id IS NULL OR attempt < 1 OR finished_at IS NULL OR lease_expires_at IS NOT NULL)`), 0)

	// The run must actually have exercised recovery; otherwise the checks
	// above prove nothing about crashes.
	// (A recovered lease counts as a failed try, so the rows alone do not
	// show it; the recovery sweeper logs each one.)
	recovered := c.logCount(`recovered job with expired lease`)
	abandoned, fenced := c.logCount(`job abandoned: lease lost`), c.logCount(`discarded by fencing`)
	t.Logf("jobs recovered from expired leases: %d; zombie jobs abandoned on lease loss: %d; zombie results fenced off: %d",
		recovered, abandoned, fenced)
	if kills == 0 || recovered == 0 {
		t.Errorf("chaos did not strand any job (kills %d, recovered %d): the test proved nothing", kills, recovered)
	}
	if t.Failed() {
		c.dumpLogs()
	}
}

// --- cluster ------------------------------------------------------------

func (c *cluster) startAPI() {
	port := freePort(c.t)
	c.apiURL = "http://127.0.0.1:" + port
	if c.api = c.start("api", "api", "FORGEFLOW_HTTP_ADDR=127.0.0.1:"+port); c.api == nil {
		c.t.FailNow()
	}
	waitUntil(c.t, 30*time.Second, func() (bool, string) {
		resp, err := http.Get(c.apiURL + "/readyz")
		if err != nil {
			return false, err.Error()
		}
		resp.Body.Close()
		return resp.StatusCode == 200, resp.Status
	})
}

// startWorker runs worker id under a supervisor that restarts it whenever
// it exits (killed by the chaos loop, or crashing by itself, as the
// crash_after_charge jobs make it do), as systemd or Kubernetes would.
func (c *cluster) startWorker(id string) {
	env := append([]string{"FORGEFLOW_WORKER_ID=" + id}, workerEnv...)
	first := c.start("worker", id, env...)
	go func() {
		p := first
		for p != nil {
			c.mu.Lock()
			c.workers[id] = p
			c.starts++
			c.mu.Unlock()
			<-p.done
			c.mu.Lock()
			stopping := c.stopping
			c.mu.Unlock()
			if stopping {
				return
			}
			time.Sleep(100 * time.Millisecond)
			p = c.start("worker", id, env...)
		}
	}()
	waitUntil(c.t, 5*time.Second, func() (bool, string) {
		c.mu.Lock()
		defer c.mu.Unlock()
		return c.workers[id] == first, "worker " + id + " not registered"
	})
}

// start runs a binary with its output appended to <name>.log. It returns
// nil (and fails the test) if the process cannot be started; it may be
// called from a supervisor goroutine, so it does not use t.Fatal.
func (c *cluster) start(binary, name string, env ...string) *proc {
	out, err := os.OpenFile(filepath.Join(c.logs, name+".log"), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		c.t.Error(err)
		return nil
	}
	cmd := exec.Command(filepath.Join(c.bin, binary))
	cmd.Env = append(append([]string{}, c.env...), env...)
	cmd.Stdout, cmd.Stderr = out, out
	if err := cmd.Start(); err != nil {
		out.Close()
		c.t.Errorf("start %s: %v", name, err)
		return nil
	}
	p := &proc{cmd: cmd, done: make(chan struct{})}
	go func() { _ = cmd.Wait(); out.Close(); close(p.done) }()
	return p
}

func (c *cluster) current(id string) *proc {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.workers[id]
}

// kill SIGKILLs worker id's current process (a crash: no cleanup, nothing
// recorded) and waits until it is gone.
func (c *cluster) kill(id string) {
	p := c.current(id)
	_ = p.cmd.Process.Kill()
	<-p.done
}

// freeze stops worker id's process for d, then resumes it: a long GC pause
// or a VM migration. It wakes up still believing it owns its jobs.
func (c *cluster) freeze(id string, d time.Duration) {
	p := c.current(id)
	_ = p.cmd.Process.Signal(syscall.SIGSTOP)
	time.Sleep(d)
	_ = p.cmd.Process.Signal(syscall.SIGCONT)
}

// stopAll shuts everything down gracefully (SIGTERM), as a deploy would,
// and kills whatever is still running after 10s.
func (c *cluster) stopAll() {
	c.mu.Lock()
	c.stopping = true
	procs := []*proc{c.api}
	for _, w := range c.workers {
		procs = append(procs, w)
	}
	c.mu.Unlock()
	for _, p := range procs {
		_ = p.cmd.Process.Signal(syscall.SIGCONT)
		_ = p.cmd.Process.Signal(syscall.SIGTERM)
	}
	timeout := time.After(10 * time.Second)
	for _, p := range procs {
		select {
		case <-p.done:
		case <-timeout:
			_ = p.cmd.Process.Kill()
			<-p.done
		}
	}
}

// post sends a JSON request and fails the test unless it is accepted.
func (c *cluster) post(path string, body any, idempotencyKey string) {
	b, _ := json.Marshal(body)
	req, _ := http.NewRequest(http.MethodPost, c.apiURL+path, bytes.NewReader(b))
	req.Header.Set("Content-Type", "application/json")
	if idempotencyKey != "" {
		req.Header.Set("Idempotency-Key", idempotencyKey)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		c.t.Errorf("POST %s: %v", path, err)
		return
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusAccepted && resp.StatusCode != http.StatusOK {
		msg, _ := io.ReadAll(resp.Body)
		c.t.Errorf("POST %s: %s %s", path, resp.Status, msg)
	}
}

func (c *cluster) logCount(substr string) int {
	n := 0
	files, _ := filepath.Glob(filepath.Join(c.logs, "w*.log"))
	for _, f := range files {
		b, _ := os.ReadFile(f)
		n += strings.Count(string(b), substr)
	}
	return n
}

func (c *cluster) dumpLogs() {
	files, _ := filepath.Glob(filepath.Join(c.logs, "*.log"))
	for _, f := range files {
		b, _ := os.ReadFile(f)
		lines := strings.Split(strings.TrimSpace(string(b)), "\n")
		c.t.Logf("--- %s (last 15 of %d lines)", filepath.Base(f), len(lines))
		for _, l := range lines[max(0, len(lines)-15):] {
			c.t.Log(l)
		}
	}
}

// --- helpers --------------------------------------------------------------

// buildBinaries compiles the api and worker, so the test runs exactly what
// would be deployed.
func buildBinaries(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	cmd := exec.Command("go", "build", "-o", dir+"/", "forgeflow/cmd/api", "forgeflow/cmd/worker")
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("go build: %v\n%s", err, out)
	}
	return dir
}

// newDatabase creates and migrates a throwaway database, dropped when the
// test ends, and returns a pool on it and its URL.
func newDatabase(t *testing.T, adminURL string) (*pgxpool.Pool, string) {
	t.Helper()
	ctx := context.Background()
	admin, err := pgx.Connect(ctx, adminURL)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	name := "forgeflow_system_" + randomHex(6)
	if _, err := admin.Exec(ctx, "CREATE DATABASE "+name); err != nil {
		t.Fatal(err)
	}
	cfg, err := pgxpool.ParseConfig(adminURL)
	if err != nil {
		t.Fatal(err)
	}
	adminDB := cfg.ConnConfig.Database
	cfg.ConnConfig.Database = name
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		pool.Close()
		_, _ = admin.Exec(ctx, "DROP DATABASE IF EXISTS "+name+" WITH (FORCE)")
		_ = admin.Close(ctx)
	})
	if err := storage.Migrate(ctx, pool, migrations.FS, slog.New(slog.NewTextHandler(io.Discard, nil))); err != nil {
		t.Fatal(err)
	}
	// Same server, same credentials, the new database.
	u := strings.Replace(adminURL, "/"+adminDB+"?", "/"+name+"?", 1)
	if !strings.Contains(u, name) {
		t.Fatalf("cannot point %q at database %s", adminURL, name)
	}
	return pool, u
}

func freePort(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	_, port, _ := net.SplitHostPort(l.Addr().String())
	return port
}

func waitUntil(t *testing.T, timeout time.Duration, cond func() (bool, string)) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	var last string
	for time.Now().Before(deadline) {
		var ok bool
		if ok, last = cond(); ok {
			return
		}
		time.Sleep(200 * time.Millisecond)
	}
	t.Fatalf("timed out after %s: %s", timeout, last)
}

func randomHex(n int) string {
	b := make([]byte, n)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}
