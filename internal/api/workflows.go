package api

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strconv"

	"github.com/google/uuid"

	"forgeflow/internal/jobs"
)

// maxWorkflowRequestBytes bounds a workflow submission. Per-job payloads are
// still capped at jobs.MaxPayloadBytes; this caps their sum, so 500 jobs
// cannot add up to 32 MB buffered in memory and written in one transaction.
const maxWorkflowRequestBytes = 1 << 20

// workflowView is a workflow with all its jobs, as GET /workflows/{id}
// returns it. JobCounts summarises the jobs by status, which is what an
// operator looks at first ("2 blocked, 1 failed, 3 skipped").
type workflowView struct {
	jobs.Workflow
	JobCounts map[jobs.Status]int `json:"job_counts"`
	Jobs      []jobs.WorkflowJob  `json:"jobs"`
}

// submitWorkflow handles POST /workflows.
//
//	{"name": "nightly-report", "jobs": [
//	  {"name": "extract",   "type": "sleep", "payload": {"duration_ms": 200}},
//	  {"name": "transform", "type": "noop",  "depends_on": ["extract"]},
//	  {"name": "load",      "type": "noop",  "depends_on": ["transform"]}]}
//
// The whole DAG is validated (names, references, cycles) before anything is
// stored, and then stored atomically. Answers 202 with the workflow and its
// jobs; roots are pending, the rest blocked. Idempotency-Key works as for
// POST /jobs.
func (h *jobHandlers) submitWorkflow(w http.ResponseWriter, r *http.Request) {
	r.Body = http.MaxBytesReader(w, r.Body, maxWorkflowRequestBytes)
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields() // applies to the nested job objects too
	var spec jobs.WorkflowSpec
	if err := dec.Decode(&spec); err != nil {
		h.decodeError(w, err)
		return
	}
	if err := dec.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		writeError(w, http.StatusBadRequest, "invalid_json", "request body must contain a single JSON object")
		return
	}

	plan, err := jobs.NewWorkflow(spec)
	if err != nil {
		h.domainError(w, err)
		return
	}
	if key, ok := idempotencyKey(w, r); !ok {
		return
	} else if key != "" {
		if err := plan.SetIdempotencyKey(key); err != nil {
			writeError(w, http.StatusBadRequest, "invalid_idempotency_key", err.Error())
			return
		}
	}

	created, err := h.store.CreateWorkflow(r.Context(), plan)
	if errors.Is(err, jobs.ErrIdempotencyConflict) {
		writeError(w, http.StatusUnprocessableEntity, "idempotency_key_reused",
			"this Idempotency-Key was already used with a different request body")
		return
	}
	if err != nil {
		h.internalError(w, "create workflow", err)
		return
	}
	if created.ID != plan.Workflow.ID {
		w.Header().Set("Idempotent-Replayed", "true")
		h.log.Info("duplicate workflow submission, returning existing workflow", "workflow_id", created.ID)
	} else {
		roots := map[string]bool{}
		for _, j := range plan.Jobs {
			if j.Status == jobs.StatusPending && !roots[j.Type] {
				roots[j.Type] = true
				h.notify(r, j.Type)
			}
		}
		h.log.Info("workflow accepted", "workflow_id", created.ID, "name", created.Name,
			"jobs", len(plan.Jobs), "dependencies", len(plan.Dependencies))
	}

	w.Header().Set("Location", "/workflows/"+created.ID.String())
	h.writeWorkflow(w, r, created.ID, http.StatusAccepted)
}

// getWorkflow handles GET /workflows/{id}.
func (h *jobHandlers) getWorkflow(w http.ResponseWriter, r *http.Request) {
	id, ok := workflowID(w, r)
	if !ok {
		return
	}
	h.writeWorkflow(w, r, id, http.StatusOK)
}

// writeWorkflow answers with the workflow's current state, read back from
// the store (so a replayed submission shows how far the workflow has got).
func (h *jobHandlers) writeWorkflow(w http.ResponseWriter, r *http.Request, id uuid.UUID, status int) {
	wf, list, err := h.store.GetWorkflow(r.Context(), id)
	if err != nil {
		h.domainError(w, err)
		return
	}
	v := workflowView{Workflow: wf, JobCounts: map[jobs.Status]int{}, Jobs: list}
	for _, j := range list {
		v.JobCounts[j.Status]++
	}
	if v.Jobs == nil {
		v.Jobs = []jobs.WorkflowJob{}
	}
	writeJSON(w, status, v)
}

type listWorkflowsResponse struct {
	Workflows  []jobs.Workflow `json:"workflows"`
	NextCursor *uuid.UUID      `json:"next_cursor"`
}

// listWorkflows handles GET /workflows?status=&limit=&before= (newest
// first, keyset pagination as for GET /jobs).
func (h *jobHandlers) listWorkflows(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	f := jobs.WorkflowFilter{Limit: defaultListLimit}
	if s := q.Get("status"); s != "" {
		f.Status = jobs.WorkflowStatus(s)
		if !f.Status.Valid() {
			writeError(w, http.StatusBadRequest, "invalid_status", "status must be one of running, succeeded, failed")
			return
		}
	}
	if s := q.Get("limit"); s != "" {
		n, err := strconv.Atoi(s)
		if err != nil || n < 1 || n > maxListLimit {
			writeError(w, http.StatusBadRequest, "invalid_limit", "limit must be an integer between 1 and 100")
			return
		}
		f.Limit = n
	}
	if s := q.Get("before"); s != "" {
		id, err := uuid.Parse(s)
		if err != nil {
			writeError(w, http.StatusBadRequest, "invalid_cursor", "before must be a workflow id (UUID)")
			return
		}
		f.Before = id
	}

	want := f.Limit
	f.Limit++ // one extra row tells whether there is another page
	list, err := h.store.ListWorkflows(r.Context(), f)
	if err != nil {
		h.internalError(w, "list workflows", err)
		return
	}
	resp := listWorkflowsResponse{Workflows: list}
	if len(list) > want {
		resp.Workflows = list[:want]
		next := resp.Workflows[want-1].ID
		resp.NextCursor = &next
	}
	if resp.Workflows == nil {
		resp.Workflows = []jobs.Workflow{}
	}
	writeJSON(w, http.StatusOK, resp)
}

// retryWorkflow handles POST /workflows/{id}/retry: replay every
// dead-lettered job of the workflow and resume it. Jobs that already
// succeeded are not run again. 409 if the workflow has no failed jobs.
// (POST /jobs/{id}/retry replays a single job and resumes the workflow
// below it in the same way.)
func (h *jobHandlers) retryWorkflow(w http.ResponseWriter, r *http.Request) {
	id, ok := workflowID(w, r)
	if !ok {
		return
	}
	_, types, err := h.store.RetryWorkflow(r.Context(), id)
	if errors.Is(err, jobs.ErrNotRetryable) {
		writeError(w, http.StatusConflict, "not_retryable", "workflow has no failed jobs to retry")
		return
	}
	if err != nil {
		h.domainError(w, err)
		return
	}
	for _, t := range types {
		h.notify(r, t)
	}
	h.log.Info("workflow replayed", "workflow_id", id, "job_types", types)
	h.writeWorkflow(w, r, id, http.StatusAccepted)
}

func workflowID(w http.ResponseWriter, r *http.Request) (uuid.UUID, bool) {
	id, err := uuid.Parse(r.PathValue("id"))
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid_id", "workflow id must be a UUID")
		return uuid.Nil, false
	}
	return id, true
}
