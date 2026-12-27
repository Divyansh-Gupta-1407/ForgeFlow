package api

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"forgeflow/internal/jobs"
)

// In-memory workflow half of fakeStore. The DAG semantics (release, skip,
// un-skip) live in SQL and are tested in the storage package; here only
// the HTTP contract is.

type fakeWorkflow struct {
	wf   jobs.Workflow
	jobs []jobs.WorkflowJob
}

func (f *fakeStore) CreateWorkflow(_ context.Context, plan jobs.WorkflowPlan) (jobs.Workflow, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.err != nil {
		return jobs.Workflow{}, f.err
	}
	if f.workflows == nil {
		f.workflows = map[uuid.UUID]*fakeWorkflow{}
	}
	if k := plan.Workflow.IdempotencyKey; k != nil {
		for _, e := range f.workflows {
			if e.wf.IdempotencyKey != nil && *e.wf.IdempotencyKey == *k {
				if !bytes.Equal(e.wf.RequestHash, plan.Workflow.RequestHash) {
					return jobs.Workflow{}, jobs.ErrIdempotencyConflict
				}
				return e.wf, nil
			}
		}
	}
	names := map[uuid.UUID]string{}
	for _, j := range plan.Jobs {
		names[j.ID] = *j.Name
	}
	fw := &fakeWorkflow{wf: plan.Workflow}
	fw.wf.CreatedAt = time.Now().UTC()
	for _, j := range plan.Jobs {
		wj := jobs.WorkflowJob{Job: j, DependsOn: []string{}}
		for _, d := range plan.Dependencies {
			if d.Job == j.ID {
				wj.DependsOn = append(wj.DependsOn, names[d.DependsOn])
			}
		}
		slices.Sort(wj.DependsOn)
		fw.jobs = append(fw.jobs, wj)
	}
	f.workflows[fw.wf.ID] = fw
	return fw.wf, nil
}

func (f *fakeStore) GetWorkflow(_ context.Context, id uuid.UUID) (jobs.Workflow, []jobs.WorkflowJob, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.err != nil {
		return jobs.Workflow{}, nil, f.err
	}
	fw, ok := f.workflows[id]
	if !ok {
		return jobs.Workflow{}, nil, jobs.ErrWorkflowNotFound
	}
	return fw.wf, slices.Clone(fw.jobs), nil
}

func (f *fakeStore) ListWorkflows(_ context.Context, flt jobs.WorkflowFilter) ([]jobs.Workflow, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.err != nil {
		return nil, f.err
	}
	var out []jobs.Workflow
	for _, fw := range f.workflows {
		if flt.Status != "" && fw.wf.Status != flt.Status {
			continue
		}
		if flt.Before != uuid.Nil && strings.Compare(fw.wf.ID.String(), flt.Before.String()) >= 0 {
			continue
		}
		out = append(out, fw.wf)
	}
	slices.SortFunc(out, func(a, b jobs.Workflow) int { return strings.Compare(b.ID.String(), a.ID.String()) })
	if len(out) > flt.Limit {
		out = out[:flt.Limit]
	}
	return out, nil
}

func (f *fakeStore) RetryWorkflow(_ context.Context, id uuid.UUID) (jobs.Workflow, []string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	fw, ok := f.workflows[id]
	if !ok {
		return jobs.Workflow{}, nil, jobs.ErrWorkflowNotFound
	}
	var types []string
	for i := range fw.jobs {
		if fw.jobs[i].Status == jobs.StatusFailed {
			fw.jobs[i].Status = jobs.StatusPending
			types = append(types, fw.jobs[i].Type)
		}
	}
	if types == nil {
		return jobs.Workflow{}, nil, jobs.ErrNotRetryable
	}
	fw.wf.Status = jobs.WorkflowRunning
	return fw.wf, types, nil
}

// Diamond: extract -> (left, right) -> merge.
const diamond = `{"name":"nightly","jobs":[
	{"name":"extract","type":"etl.extract","payload":{"day":"2026-12-27"}},
	{"name":"left","type":"etl.transform","depends_on":["extract"]},
	{"name":"right","type":"etl.transform","depends_on":["extract"],"priority":8,"max_attempts":5},
	{"name":"merge","type":"etl.load","depends_on":["right","left"]}]}`

func decodeWorkflow(t *testing.T, rec *httptest.ResponseRecorder) workflowView {
	t.Helper()
	var v workflowView
	if err := json.Unmarshal(rec.Body.Bytes(), &v); err != nil {
		t.Fatalf("decode %q: %v", rec.Body.String(), err)
	}
	return v
}

func TestSubmitWorkflow(t *testing.T) {
	store := newFakeStore()
	n := &recordingNotifier{}
	h := NewHandler(fakePinger{}, store, quiet, WithNotifier(n))

	rec := do(h, http.MethodPost, "/workflows", diamond)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("status = %d, body = %s", rec.Code, rec.Body)
	}
	v := decodeWorkflow(t, rec)
	if loc := rec.Header().Get("Location"); loc != "/workflows/"+v.ID.String() {
		t.Errorf("Location = %q", loc)
	}
	if v.Name != "nightly" || v.Status != jobs.WorkflowRunning || v.TotalJobs != 4 {
		t.Errorf("workflow = %+v", v.Workflow)
	}
	if v.JobCounts[jobs.StatusPending] != 1 || v.JobCounts[jobs.StatusBlocked] != 3 {
		t.Errorf("job_counts = %v, want 1 pending (the root), 3 blocked", v.JobCounts)
	}
	merge := v.Jobs[3]
	if *merge.Name != "merge" || !slices.Equal(merge.DependsOn, []string{"left", "right"}) || merge.PendingDeps != 2 {
		t.Errorf("merge = name %v, depends_on %v, pending_deps %d", *merge.Name, merge.DependsOn, merge.PendingDeps)
	}
	if r := v.Jobs[2]; r.Priority != 8 || r.MaxAttempts != 5 {
		t.Errorf("right: priority %d, max_attempts %d; per-job settings lost", r.Priority, r.MaxAttempts)
	}
	for _, j := range v.Jobs {
		if j.WorkflowID == nil || *j.WorkflowID != v.ID {
			t.Errorf("job %s: workflow_id = %v", *j.Name, j.WorkflowID)
		}
	}
	// Only the root is claimable, so only its type is announced.
	if !slices.Equal(n.types, []string{"etl.extract"}) {
		t.Errorf("notified %v, want only the root's type", n.types)
	}

	got := do(h, http.MethodGet, "/workflows/"+v.ID.String(), "")
	if got.Code != http.StatusOK || decodeWorkflow(t, got).ID != v.ID {
		t.Errorf("GET: %d %s", got.Code, got.Body)
	}
}

func TestSubmitWorkflowValidation(t *testing.T) {
	tests := []struct {
		name, body string
		status     int
		code, msg  string
	}{
		{"cycle", `{"name":"w","jobs":[
			{"name":"a","type":"noop","depends_on":["c"]},
			{"name":"b","type":"noop","depends_on":["a"]},
			{"name":"c","type":"noop","depends_on":["b"]},
			{"name":"root","type":"noop"}]}`,
			422, "validation_failed", "a → c → b → a"},
		{"unknown dependency", `{"name":"w","jobs":[{"name":"a","type":"noop","depends_on":["nope"]}]}`,
			422, "validation_failed", `jobs[0].depends_on: unknown job \"nope\"`}, // JSON-escaped
		{"self dependency", `{"name":"w","jobs":[{"name":"a","type":"noop","depends_on":["a"]}]}`,
			422, "validation_failed", "cannot depend on itself"},
		{"duplicate names", `{"name":"w","jobs":[{"name":"a","type":"noop"},{"name":"a","type":"noop"}]}`,
			422, "validation_failed", "jobs[1].name: duplicate"},
		{"bad job type", `{"name":"w","jobs":[{"name":"a","type":"noop"},{"name":"b","type":"NOPE"}]}`,
			422, "validation_failed", "jobs[1].type"},
		{"bad priority", `{"name":"w","jobs":[{"name":"a","type":"noop","priority":42}]}`,
			422, "validation_failed", "jobs[0].priority"},
		{"no jobs", `{"name":"w","jobs":[]}`, 422, "validation_failed", "jobs: must contain"},
		{"bad workflow name", `{"name":"","jobs":[{"name":"a","type":"noop"}]}`, 422, "validation_failed", "name:"},
		{"typo in nested field", `{"name":"w","jobs":[{"name":"a","type":"noop","dependson":["x"]}]}`,
			400, "invalid_json", "dependson"},
		{"trailing data", `{"name":"w","jobs":[{"name":"a","type":"noop"}]}{}`, 400, "invalid_json", ""},
		{"too large", `{"name":"w","jobs":[{"name":"a","type":"noop","payload":{"x":"` +
			strings.Repeat("x", maxWorkflowRequestBytes) + `"}}]}`, 413, "body_too_large", ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			store := newFakeStore()
			rec := do(NewHandler(fakePinger{}, store, quiet), http.MethodPost, "/workflows", tt.body)
			if rec.Code != tt.status || errorCode(t, rec) != tt.code {
				t.Fatalf("got %d %s, want %d %s", rec.Code, rec.Body, tt.status, tt.code)
			}
			if !strings.Contains(rec.Body.String(), tt.msg) {
				t.Errorf("message %s does not mention %q", rec.Body, tt.msg)
			}
			if len(store.workflows) != 0 {
				t.Error("a rejected workflow was stored")
			}
		})
	}
}

func postWorkflowWithKey(h http.Handler, key, body string) *httptest.ResponseRecorder {
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/workflows", strings.NewReader(body))
	req.Header.Set("Idempotency-Key", key)
	h.ServeHTTP(rec, req)
	return rec
}

func TestSubmitWorkflowIdempotencyKey(t *testing.T) {
	store := newFakeStore()
	n := &recordingNotifier{}
	h := NewHandler(fakePinger{}, store, quiet, WithNotifier(n))

	first := postWorkflowWithKey(h, "nightly-2026-12-27", diamond)
	// Same request, formatted differently: payload re-spaced, depends_on
	// reordered. Still the same request.
	same := strings.Replace(diamond, `"depends_on":["right","left"]`, `"depends_on":["left", "right"]`, 1)
	same = strings.Replace(same, `{"day":"2026-12-27"}`, `{ "day" : "2026-12-27" }`, 1)
	second := postWorkflowWithKey(h, "nightly-2026-12-27", same)
	if first.Code != 202 || second.Code != 202 {
		t.Fatalf("codes %d, %d: %s", first.Code, second.Code, second.Body)
	}
	if a, b := decodeWorkflow(t, first).ID, decodeWorkflow(t, second).ID; a != b {
		t.Errorf("resubmission created workflow %s, want the first one %s", b, a)
	}
	if second.Header().Get("Idempotent-Replayed") != "true" {
		t.Error("missing Idempotent-Replayed header on the replay")
	}
	if len(store.workflows) != 1 || len(n.types) != 1 {
		t.Errorf("%d workflows, %d notifications; want 1 and 1", len(store.workflows), len(n.types))
	}

	different := strings.Replace(diamond, `"priority":8`, `"priority":7`, 1)
	if rec := postWorkflowWithKey(h, "nightly-2026-12-27", different); rec.Code != 422 || errorCode(t, rec) != "idempotency_key_reused" {
		t.Errorf("different body under the same key: %d %s", rec.Code, rec.Body)
	}
}

func TestGetWorkflowErrors(t *testing.T) {
	h := NewHandler(fakePinger{}, newFakeStore(), quiet)
	if rec := do(h, http.MethodGet, "/workflows/"+uuid.Must(uuid.NewV7()).String(), ""); rec.Code != 404 {
		t.Errorf("unknown id: %d", rec.Code)
	}
	if rec := do(h, http.MethodGet, "/workflows/nope", ""); rec.Code != 400 || errorCode(t, rec) != "invalid_id" {
		t.Errorf("bad id: %d %s", rec.Code, rec.Body)
	}
}

func TestRetryWorkflow(t *testing.T) {
	store := newFakeStore()
	n := &recordingNotifier{}
	h := NewHandler(fakePinger{}, store, quiet, WithNotifier(n))
	v := decodeWorkflow(t, do(h, http.MethodPost, "/workflows", diamond))
	path := "/workflows/" + v.ID.String() + "/retry"

	if rec := do(h, http.MethodPost, path, ""); rec.Code != 409 || errorCode(t, rec) != "not_retryable" {
		t.Errorf("retry with nothing failed: %d %s", rec.Code, rec.Body)
	}
	store.workflows[v.ID].jobs[0].Status = jobs.StatusFailed
	store.workflows[v.ID].wf.Status = jobs.WorkflowFailed
	n.types = nil
	rec := do(h, http.MethodPost, path, "")
	if rec.Code != 202 || decodeWorkflow(t, rec).Status != jobs.WorkflowRunning {
		t.Fatalf("retry: %d %s", rec.Code, rec.Body)
	}
	if !slices.Equal(n.types, []string{"etl.extract"}) {
		t.Errorf("notified %v, want the replayed job's type", n.types)
	}
	if rec := do(h, http.MethodPost, "/workflows/"+uuid.Must(uuid.NewV7()).String()+"/retry", ""); rec.Code != 404 {
		t.Errorf("retry unknown workflow: %d", rec.Code)
	}
}

func TestListWorkflows(t *testing.T) {
	store := newFakeStore()
	h := NewHandler(fakePinger{}, store, quiet)
	var ids []uuid.UUID
	for range 3 {
		ids = append(ids, decodeWorkflow(t, do(h, http.MethodPost, "/workflows", diamond)).ID)
	}
	var page listWorkflowsResponse
	rec := do(h, http.MethodGet, "/workflows?limit=2", "")
	if err := json.Unmarshal(rec.Body.Bytes(), &page); err != nil {
		t.Fatal(err)
	}
	if len(page.Workflows) != 2 || page.Workflows[0].ID != ids[2] || page.NextCursor == nil || *page.NextCursor != ids[1] {
		t.Errorf("first page = %s", rec.Body)
	}
	if rec := do(h, http.MethodGet, "/workflows?status=done", ""); rec.Code != 400 || errorCode(t, rec) != "invalid_status" {
		t.Errorf("bad status filter: %d %s", rec.Code, rec.Body)
	}
}
