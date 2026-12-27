package api

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	"forgeflow/internal/jobs"
)

// fakeStore is an in-memory JobStore. It mimics the real store's contract
// (ErrNotFound, newest-first ordering, keyset cursor) so handler tests run in
// microseconds without a database. The real SQL is covered by the storage
// package's integration tests.
type fakeStore struct {
	mu      sync.Mutex
	jobs    map[uuid.UUID]jobs.Job
	err     error // when set, every call fails with it
	workers []jobs.Worker

	workflows map[uuid.UUID]*fakeWorkflow // see workflows_test.go
}

func (f *fakeStore) RequeueFailed(_ context.Context, id uuid.UUID) (jobs.Job, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.err != nil {
		return jobs.Job{}, f.err
	}
	j, ok := f.jobs[id]
	if !ok {
		return jobs.Job{}, jobs.ErrNotFound
	}
	if j.Status != jobs.StatusFailed {
		return jobs.Job{}, jobs.ErrNotRetryable
	}
	j.Status, j.FailureCount = jobs.StatusPending, 0
	f.jobs[id] = j
	return j, nil
}

func (f *fakeStore) ListWorkers(context.Context, int) ([]jobs.Worker, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.workers, f.err
}

func newFakeStore() *fakeStore { return &fakeStore{jobs: map[uuid.UUID]jobs.Job{}} }

func (f *fakeStore) Create(_ context.Context, j jobs.Job) (jobs.Job, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.err != nil {
		return jobs.Job{}, f.err
	}
	if j.IdempotencyKey != nil {
		for _, e := range f.jobs {
			if e.IdempotencyKey != nil && *e.IdempotencyKey == *j.IdempotencyKey {
				if e.Type != j.Type || string(e.Payload) != string(j.Payload) {
					return jobs.Job{}, jobs.ErrIdempotencyConflict
				}
				return e, nil
			}
		}
	}
	j.CreatedAt = time.Now().UTC()
	j.UpdatedAt = j.CreatedAt
	f.jobs[j.ID] = j
	return j, nil
}

func (f *fakeStore) Get(_ context.Context, id uuid.UUID) (jobs.Job, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.err != nil {
		return jobs.Job{}, f.err
	}
	j, ok := f.jobs[id]
	if !ok {
		return jobs.Job{}, jobs.ErrNotFound
	}
	return j, nil
}

func (f *fakeStore) List(_ context.Context, flt jobs.ListFilter) ([]jobs.Job, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.err != nil {
		return nil, f.err
	}
	var out []jobs.Job
	for _, j := range f.jobs {
		if flt.Status != "" && j.Status != flt.Status {
			continue
		}
		if flt.Before != uuid.Nil && strings.Compare(j.ID.String(), flt.Before.String()) >= 0 {
			continue
		}
		out = append(out, j)
	}
	slices.SortFunc(out, func(a, b jobs.Job) int { return strings.Compare(b.ID.String(), a.ID.String()) })
	if len(out) > flt.Limit {
		out = out[:flt.Limit]
	}
	return out, nil
}

func do(h http.Handler, method, target, body string) *httptest.ResponseRecorder {
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(method, target, strings.NewReader(body)))
	return rec
}

func errorCode(t *testing.T, rec *httptest.ResponseRecorder) string {
	t.Helper()
	var b errorBody
	if err := json.Unmarshal(rec.Body.Bytes(), &b); err != nil {
		t.Fatalf("error body is not JSON: %q", rec.Body.String())
	}
	return b.Error.Code
}

func TestSubmitJob(t *testing.T) {
	store := newFakeStore()
	h := NewHandler(fakePinger{}, store, quiet)

	rec := do(h, "POST", "/jobs", `{"type":"email.send","payload":{"to":"a@b.c"}}`)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("status = %d, body = %s", rec.Code, rec.Body)
	}
	var got jobs.Job
	if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	if got.Status != jobs.StatusPending || got.Type != "email.send" || got.ID == uuid.Nil {
		t.Errorf("response job = %+v", got)
	}
	if loc := rec.Header().Get("Location"); loc != "/jobs/"+got.ID.String() {
		t.Errorf("Location = %q", loc)
	}
	if _, ok := store.jobs[got.ID]; !ok {
		t.Error("job was not persisted")
	}
}

func TestSubmitJobRejects(t *testing.T) {
	big := `{"type":"noop","payload":{"a":"` + strings.Repeat("x", maxRequestBytes) + `"}}`
	tests := []struct {
		name, body string
		wantStatus int
		wantCode   string
	}{
		{"malformed json", `{"type":`, 400, "invalid_json"},
		{"empty body", ``, 400, "invalid_json"},
		{"unknown field", `{"type":"noop","payloads":{}}`, 400, "invalid_json"},
		{"two objects", `{"type":"noop"}{"type":"noop"}`, 400, "invalid_json"},
		{"type wrong json type", `{"type":5}`, 400, "invalid_json"},
		{"missing type", `{"payload":{}}`, 422, "validation_failed"},
		{"bad type format", `{"type":"Send Email"}`, 422, "validation_failed"},
		{"payload not object", `{"type":"noop","payload":[1]}`, 422, "validation_failed"},
		{"priority too high", `{"type":"noop","priority":10}`, 422, "validation_failed"},
		{"priority negative", `{"type":"noop","priority":-1}`, 422, "validation_failed"},
		{"priority not integer", `{"type":"noop","priority":2.5}`, 400, "invalid_json"},
		{"max_attempts zero", `{"type":"noop","max_attempts":0}`, 422, "validation_failed"},
		{"max_attempts too high", `{"type":"noop","max_attempts":26}`, 422, "validation_failed"},
		{"body too large", big, 413, "body_too_large"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			store := newFakeStore()
			rec := do(NewHandler(fakePinger{}, store, quiet), "POST", "/jobs", tt.body)
			if rec.Code != tt.wantStatus {
				t.Errorf("status = %d, want %d (body %s)", rec.Code, tt.wantStatus, rec.Body)
			}
			if code := errorCode(t, rec); code != tt.wantCode {
				t.Errorf("code = %q, want %q", code, tt.wantCode)
			}
			if len(store.jobs) != 0 {
				t.Error("rejected request must not persist a job")
			}
		})
	}
}

// A database failure must become a generic 500: the client should not learn
// table names, hostnames or SQL from our error messages.
func TestStoreErrorsAreNotLeaked(t *testing.T) {
	store := newFakeStore()
	store.err = errors.New(`pq: relation "jobs" does not exist at db.internal:5432`)
	h := NewHandler(fakePinger{}, store, quiet)

	for _, req := range [][2]string{
		{"POST", "/jobs"}, {"GET", "/jobs/" + uuid.Must(uuid.NewV7()).String()}, {"GET", "/jobs"},
	} {
		rec := do(h, req[0], req[1], `{"type":"noop"}`)
		if rec.Code != 500 {
			t.Errorf("%s %s: status = %d, want 500", req[0], req[1], rec.Code)
		}
		if strings.Contains(rec.Body.String(), "relation") || strings.Contains(rec.Body.String(), "db.internal") {
			t.Errorf("%s %s leaked internals: %s", req[0], req[1], rec.Body)
		}
	}
}

func TestGetJob(t *testing.T) {
	store := newFakeStore()
	h := NewHandler(fakePinger{}, store, quiet)
	j, _ := jobs.New("noop", nil, jobs.DefaultPriority)
	_, _ = store.Create(context.Background(), j)

	if rec := do(h, "GET", "/jobs/"+j.ID.String(), ""); rec.Code != 200 || !strings.Contains(rec.Body.String(), j.ID.String()) {
		t.Errorf("existing job: status %d body %s", rec.Code, rec.Body)
	}
	if rec := do(h, "GET", "/jobs/"+uuid.Must(uuid.NewV7()).String(), ""); rec.Code != 404 || errorCode(t, rec) != "not_found" {
		t.Errorf("missing job: status %d body %s", rec.Code, rec.Body)
	}
	if rec := do(h, "GET", "/jobs/not-a-uuid", ""); rec.Code != 400 || errorCode(t, rec) != "invalid_id" {
		t.Errorf("bad id: status %d body %s", rec.Code, rec.Body)
	}
}

func TestListJobsPagination(t *testing.T) {
	store := newFakeStore()
	h := NewHandler(fakePinger{}, store, quiet)
	for range 5 {
		j, _ := jobs.New("noop", nil, jobs.DefaultPriority)
		_, _ = store.Create(context.Background(), j)
	}

	var all []uuid.UUID
	target := "/jobs?limit=2"
	for pages := 0; ; pages++ {
		rec := do(h, "GET", target, "")
		if rec.Code != 200 {
			t.Fatalf("status %d body %s", rec.Code, rec.Body)
		}
		var resp listJobsResponse
		if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
			t.Fatal(err)
		}
		for _, j := range resp.Jobs {
			all = append(all, j.ID)
		}
		if resp.NextCursor == nil {
			break
		}
		target = "/jobs?limit=2&before=" + resp.NextCursor.String()
		if pages > 5 {
			t.Fatal("pagination did not terminate")
		}
	}
	if len(all) != 5 {
		t.Fatalf("got %d jobs across pages, want 5", len(all))
	}
	if !slices.IsSortedFunc(all, func(a, b uuid.UUID) int { return strings.Compare(b.String(), a.String()) }) {
		t.Error("jobs not newest first")
	}
}

func TestListJobsEmptyIsArray(t *testing.T) {
	rec := do(NewHandler(fakePinger{}, newFakeStore(), quiet), "GET", "/jobs", "")
	if rec.Code != 200 || !strings.Contains(rec.Body.String(), `"jobs":[]`) || !strings.Contains(rec.Body.String(), `"next_cursor":null`) {
		t.Errorf("status %d body %s", rec.Code, rec.Body)
	}
}

func TestListJobsRejectsBadParams(t *testing.T) {
	h := NewHandler(fakePinger{}, newFakeStore(), quiet)
	for target, code := range map[string]string{
		"/jobs?status=done":      "invalid_status",
		"/jobs?limit=0":          "invalid_limit",
		"/jobs?limit=101":        "invalid_limit",
		"/jobs?limit=ten":        "invalid_limit",
		"/jobs?before=yesterday": "invalid_cursor",
	} {
		rec := do(h, "GET", target, "")
		if rec.Code != 400 || errorCode(t, rec) != code {
			t.Errorf("%s: status %d body %s, want 400 %s", target, rec.Code, rec.Body, code)
		}
	}
}

func TestSubmitJobPriority(t *testing.T) {
	h := NewHandler(fakePinger{}, newFakeStore(), quiet)
	for body, want := range map[string]int{
		`{"type":"noop"}`:              jobs.DefaultPriority,
		`{"type":"noop","priority":0}`: 0, // explicit 0 must not become the default
		`{"type":"noop","priority":9}`: 9,
	} {
		rec := do(h, "POST", "/jobs", body)
		var got jobs.Job
		if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil || rec.Code != 202 {
			t.Fatalf("%s: status %d body %s", body, rec.Code, rec.Body)
		}
		if got.Priority != want {
			t.Errorf("%s: priority = %d, want %d", body, got.Priority, want)
		}
	}
}

func TestListWorkers(t *testing.T) {
	store := newFakeStore()
	store.workers = []jobs.Worker{
		{ID: "w-full", Status: jobs.WorkerActive, Concurrency: 2, RunningJobs: 2},
		{ID: "w-idle", Status: jobs.WorkerActive, Concurrency: 4, RunningJobs: 1},
		{ID: "w-dead", Status: jobs.WorkerDead, Concurrency: 4, RunningJobs: 1},
	}
	rec := do(NewHandler(fakePinger{}, store, quiet), "GET", "/workers", "")
	if rec.Code != 200 {
		t.Fatalf("status %d body %s", rec.Code, rec.Body)
	}
	var resp listWorkersResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatal(err)
	}
	got := map[string]workerView{}
	for _, w := range resp.Workers {
		got[w.ID] = w
	}
	if w := got["w-full"]; !w.Busy || w.FreeSlots != 0 {
		t.Errorf("w-full = %+v, want busy with 0 free", w)
	}
	if w := got["w-idle"]; w.Busy || w.FreeSlots != 3 {
		t.Errorf("w-idle = %+v, want 3 free", w)
	}
	// A dead worker offers no capacity, whatever its counters say.
	if w := got["w-dead"]; w.Busy || w.FreeSlots != 0 {
		t.Errorf("w-dead = %+v, want no free slots and not busy", w)
	}
}

func TestSubmitJobMaxAttempts(t *testing.T) {
	h := NewHandler(fakePinger{}, newFakeStore(), quiet)
	for body, want := range map[string]int{
		`{"type":"noop"}`:                   jobs.DefaultMaxAttempts,
		`{"type":"noop","max_attempts":1}`:  1,
		`{"type":"noop","max_attempts":25}`: 25,
	} {
		rec := do(h, "POST", "/jobs", body)
		var got jobs.Job
		if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil || rec.Code != 202 {
			t.Fatalf("%s: status %d body %s", body, rec.Code, rec.Body)
		}
		if got.MaxAttempts != want {
			t.Errorf("%s: max_attempts = %d, want %d", body, got.MaxAttempts, want)
		}
	}
}

func TestRetryEndpoint(t *testing.T) {
	store := newFakeStore()
	h := NewHandler(fakePinger{}, store, quiet)
	dead, _ := jobs.New("noop", nil, jobs.DefaultPriority)
	dead.Status, dead.FailureCount = jobs.StatusFailed, 3
	running, _ := jobs.New("noop", nil, jobs.DefaultPriority)
	running.Status = jobs.StatusRunning
	store.jobs[dead.ID], store.jobs[running.ID] = dead, running

	rec := do(h, "POST", "/jobs/"+dead.ID.String()+"/retry", "")
	var got jobs.Job
	_ = json.Unmarshal(rec.Body.Bytes(), &got)
	if rec.Code != 202 || got.Status != jobs.StatusPending || got.FailureCount != 0 {
		t.Errorf("replay failed job: status %d job %+v", rec.Code, got)
	}
	for target, want := range map[string][2]any{
		"/jobs/" + running.ID.String() + "/retry":              {409, "not_retryable"},
		"/jobs/" + uuid.Must(uuid.NewV7()).String() + "/retry": {404, "not_found"},
		"/jobs/nope/retry": {400, "invalid_id"},
	} {
		rec := do(h, "POST", target, "")
		if rec.Code != want[0] || errorCode(t, rec) != want[1] {
			t.Errorf("%s: %d %s, want %v", target, rec.Code, rec.Body, want)
		}
	}
}

func TestListAcceptsRetryingStatus(t *testing.T) {
	rec := do(NewHandler(fakePinger{}, newFakeStore(), quiet), "GET", "/jobs?status=retrying", "")
	if rec.Code != 200 {
		t.Errorf("status=retrying: %d %s", rec.Code, rec.Body)
	}
	rec = do(NewHandler(fakePinger{}, newFakeStore(), quiet), "GET", "/jobs?status=done", "")
	if !strings.Contains(rec.Body.String(), "retrying") {
		t.Errorf("error should list valid statuses including retrying: %s", rec.Body)
	}
}

func doWithKey(h http.Handler, key, body string) *httptest.ResponseRecorder {
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/jobs", strings.NewReader(body))
	req.Header.Set("Idempotency-Key", key)
	h.ServeHTTP(rec, req)
	return rec
}

// A client that retries a submission (its first attempt timed out) gets the
// original job back, flagged as a replay, instead of a duplicate.
func TestSubmitIdempotencyKey(t *testing.T) {
	store := newFakeStore()
	h := NewHandler(fakePinger{}, store, quiet)
	body := `{"type":"email.send","payload":{"to":"a@b.c"}}`

	first := doWithKey(h, "order-42", body)
	second := doWithKey(h, "order-42", body)
	if first.Code != http.StatusAccepted || second.Code != http.StatusAccepted {
		t.Fatalf("status = %d, %d; want 202, 202", first.Code, second.Code)
	}
	var a, b jobs.Job
	_ = json.Unmarshal(first.Body.Bytes(), &a)
	_ = json.Unmarshal(second.Body.Bytes(), &b)
	if a.ID != b.ID || len(store.jobs) != 1 {
		t.Fatalf("got jobs %s and %s, %d stored; want one job", a.ID, b.ID, len(store.jobs))
	}
	if first.Header().Get("Idempotent-Replayed") != "" || second.Header().Get("Idempotent-Replayed") != "true" {
		t.Errorf("Idempotent-Replayed = %q, %q; want only the second flagged",
			first.Header().Get("Idempotent-Replayed"), second.Header().Get("Idempotent-Replayed"))
	}
	if b.IdempotencyKey == nil || *b.IdempotencyKey != "order-42" {
		t.Errorf("idempotency_key = %v", b.IdempotencyKey)
	}
	if got := second.Header().Get("Location"); got != "/jobs/"+a.ID.String() {
		t.Errorf("Location = %q", got)
	}

	// Different key: a different job.
	if rec := doWithKey(h, "order-43", body); rec.Code != http.StatusAccepted || len(store.jobs) != 2 {
		t.Fatalf("new key: status %d, %d jobs", rec.Code, len(store.jobs))
	}
}

func TestSubmitIdempotencyKeyReusedForDifferentRequest(t *testing.T) {
	store := newFakeStore()
	h := NewHandler(fakePinger{}, store, quiet)
	doWithKey(h, "k1", `{"type":"email.send","payload":{"to":"a@b.c"}}`)
	rec := doWithKey(h, "k1", `{"type":"email.send","payload":{"to":"someone-else@b.c"}}`)
	if rec.Code != http.StatusUnprocessableEntity || errorCode(t, rec) != "idempotency_key_reused" {
		t.Fatalf("status %d code %q; want 422 idempotency_key_reused", rec.Code, errorCode(t, rec))
	}
	if len(store.jobs) != 1 {
		t.Fatalf("%d jobs stored, want 1", len(store.jobs))
	}
}

func TestSubmitRejectsBadIdempotencyKey(t *testing.T) {
	h := NewHandler(fakePinger{}, newFakeStore(), quiet)
	body := `{"type":"noop"}`
	for name, key := range map[string]string{
		"too long": strings.Repeat("k", jobs.MaxIdempotencyKeyLen+1),
		"space":    "order 42",
		"unicode":  "заказ-42",
	} {
		rec := doWithKey(h, key, body)
		if rec.Code != http.StatusBadRequest || errorCode(t, rec) != "invalid_idempotency_key" {
			t.Errorf("%s: status %d code %q; want 400 invalid_idempotency_key", name, rec.Code, errorCode(t, rec))
		}
	}
	// Two headers are ambiguous.
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/jobs", strings.NewReader(body))
	req.Header.Add("Idempotency-Key", "a")
	req.Header.Add("Idempotency-Key", "b")
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Errorf("two keys: status %d, want 400", rec.Code)
	}
}

type recordingNotifier struct {
	mu    sync.Mutex
	types []string
}

func (n *recordingNotifier) Notify(_ context.Context, t string) {
	n.mu.Lock()
	n.types = append(n.types, t)
	n.mu.Unlock()
}

// New jobs and DLQ replays are announced; a deduplicated resubmission is
// not (no new job became claimable), and nor is a rejected request.
func TestSubmitAndRetryNotifyWorkers(t *testing.T) {
	store := newFakeStore()
	n := &recordingNotifier{}
	h := NewHandler(fakePinger{}, store, quiet, WithNotifier(n))

	doWithKey(h, "k", `{"type":"email.send"}`)
	doWithKey(h, "k", `{"type":"email.send"}`)             // replay of the same request
	do(h, http.MethodPost, "/jobs", `{"type":"BAD TYPE"}`) // rejected

	var failed jobs.Job
	for _, j := range store.jobs {
		j.Status = jobs.StatusFailed
		store.jobs[j.ID] = j
		failed = j
	}
	if rec := do(h, http.MethodPost, "/jobs/"+failed.ID.String()+"/retry", ""); rec.Code != http.StatusAccepted {
		t.Fatalf("retry: %d", rec.Code)
	}
	if !slices.Equal(n.types, []string{"email.send", "email.send"}) {
		t.Fatalf("notified %v; want one for the new job and one for the replay", n.types)
	}
}
