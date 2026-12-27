package api

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"strings"

	"github.com/google/uuid"

	"forgeflow/internal/jobs"
)

// JobStore is what the HTTP layer needs from persistence. It is declared here,
// by the consumer, so tests can supply an in-memory fake and the API never
// imports pgx. *storage.JobStore satisfies it.
type JobStore interface {
	Create(ctx context.Context, j jobs.Job) (jobs.Job, error)
	Get(ctx context.Context, id uuid.UUID) (jobs.Job, error)
	List(ctx context.Context, f jobs.ListFilter) ([]jobs.Job, error)
	ListWorkers(ctx context.Context, limit int) ([]jobs.Worker, error)
	RequeueFailed(ctx context.Context, id uuid.UUID) (jobs.Job, error)

	// Workflows (Phase 9).
	CreateWorkflow(ctx context.Context, plan jobs.WorkflowPlan) (jobs.Workflow, error)
	GetWorkflow(ctx context.Context, id uuid.UUID) (jobs.Workflow, []jobs.WorkflowJob, error)
	ListWorkflows(ctx context.Context, f jobs.WorkflowFilter) ([]jobs.Workflow, error)
	RetryWorkflow(ctx context.Context, id uuid.UUID) (jobs.Workflow, []string, error)
}

const (
	// maxRequestBytes bounds the whole request body. It is larger than
	// jobs.MaxPayloadBytes so an oversized payload gets the precise
	// "payload too large" validation error, while truly huge bodies are cut
	// off before we buffer them in memory.
	maxRequestBytes = jobs.MaxPayloadBytes + 4<<10

	defaultListLimit = 20
	maxListLimit     = 100
)

type jobHandlers struct {
	store    JobStore
	log      *slog.Logger
	notifier Notifier // optional
	apiToken string   // optional (WithAPIToken)

	// optional (WithMetrics)
	metricsHandler http.Handler
	instrument     func(http.Handler) http.Handler
}

// notify wakes idle workers for a job that just became claimable. Called
// only after the store returned, i.e. after the row is committed: a worker
// woken earlier would find nothing.
func (h *jobHandlers) notify(r *http.Request, jobType string) {
	if h.notifier != nil {
		h.notifier.Notify(r.Context(), jobType)
	}
}

type submitJobRequest struct {
	Type    string          `json:"type"`
	Payload json.RawMessage `json:"payload"`
	// Pointer, so "omitted" (use the default) is distinguishable from an
	// explicit 0 (lowest priority).
	Priority *int `json:"priority"`
	// Retry budget; omitted = jobs.DefaultMaxAttempts.
	MaxAttempts *int `json:"max_attempts"`
}

// idempotencyKeyHeader is the request header carrying a client-chosen key
// that makes POST /jobs safe to retry (the convention of Stripe and of the
// IETF httpapi "Idempotency-Key" draft).
const idempotencyKeyHeader = "Idempotency-Key"

// submit handles POST /jobs.
//
// It answers 202 Accepted (not 200/201): the job has been durably recorded
// but not executed. The Location header tells the client where to poll.
//
// With an Idempotency-Key header, repeating the request (same key, same
// body) answers 202 again with the job the first request created, its
// current state, and "Idempotent-Replayed: true"; no second job is created.
// Reusing a key for a different body is rejected with 422.
func (h *jobHandlers) submit(w http.ResponseWriter, r *http.Request) {
	r.Body = http.MaxBytesReader(w, r.Body, maxRequestBytes)
	dec := json.NewDecoder(r.Body)
	// Reject unknown fields so a typo like "payloads" fails loudly instead of
	// silently creating a job with an empty payload.
	dec.DisallowUnknownFields()

	var req submitJobRequest
	if err := dec.Decode(&req); err != nil {
		h.decodeError(w, err)
		return
	}
	// Exactly one JSON value per request: `{...}{...}` is malformed.
	if err := dec.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		writeError(w, http.StatusBadRequest, "invalid_json", "request body must contain a single JSON object")
		return
	}

	priority := jobs.DefaultPriority
	if req.Priority != nil {
		priority = *req.Priority
	}
	job, err := jobs.New(req.Type, req.Payload, priority)
	if err == nil && req.MaxAttempts != nil {
		err = job.SetMaxAttempts(*req.MaxAttempts)
	}
	if err != nil {
		h.domainError(w, err)
		return
	}
	if key, ok := idempotencyKey(w, r); !ok {
		return
	} else if key != "" {
		if err := job.SetIdempotencyKey(key); err != nil {
			writeError(w, http.StatusBadRequest, "invalid_idempotency_key", err.Error())
			return
		}
	}

	created, err := h.store.Create(r.Context(), job)
	if errors.Is(err, jobs.ErrIdempotencyConflict) {
		// 422, per the IETF draft: the key is fine, but it already
		// stands for a different request.
		writeError(w, http.StatusUnprocessableEntity, "idempotency_key_reused",
			"this Idempotency-Key was already used with a different request body")
		return
	}
	if err != nil {
		h.internalError(w, "create job", err)
		return
	}
	// The store returns the existing job, whose ID is not the one we just
	// generated, when the key had already been used for this request.
	if created.ID != job.ID {
		w.Header().Set("Idempotent-Replayed", "true")
		h.log.Info("duplicate submission, returning existing job", "job_id", created.ID, "type", created.Type)
	} else {
		h.log.Info("job accepted", "job_id", created.ID, "type", created.Type)
		h.notify(r, created.Type)
	}

	w.Header().Set("Location", "/jobs/"+created.ID.String())
	writeJSON(w, http.StatusAccepted, created)
}

// idempotencyKey returns the request's Idempotency-Key ("" if none). ok is
// false if the request was answered with an error (more than one key).
func idempotencyKey(w http.ResponseWriter, r *http.Request) (key string, ok bool) {
	keys := r.Header.Values(idempotencyKeyHeader)
	switch len(keys) {
	case 0:
		return "", true
	case 1:
		if keys[0] == "" {
			writeError(w, http.StatusBadRequest, "invalid_idempotency_key", "Idempotency-Key must not be empty")
			return "", false
		}
		return keys[0], true
	}
	writeError(w, http.StatusBadRequest, "invalid_idempotency_key", "send at most one Idempotency-Key header")
	return "", false
}

// get handles GET /jobs/{id}.
func (h *jobHandlers) get(w http.ResponseWriter, r *http.Request) {
	id, err := uuid.Parse(r.PathValue("id"))
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid_id", "job id must be a UUID")
		return
	}
	job, err := h.store.Get(r.Context(), id)
	if err != nil {
		h.domainError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, job)
}

type listJobsResponse struct {
	Jobs []jobs.Job `json:"jobs"`
	// NextCursor is passed back as ?before= to fetch the next page; null
	// means this was the last page.
	NextCursor *uuid.UUID `json:"next_cursor"`
}

// list handles GET /jobs?status=&limit=&before=.
func (h *jobHandlers) list(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	f := jobs.ListFilter{Limit: defaultListLimit}

	if s := q.Get("status"); s != "" {
		f.Status = jobs.Status(s)
		if !f.Status.Valid() {
			writeError(w, http.StatusBadRequest, "invalid_status", "status must be one of "+statusList())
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
			writeError(w, http.StatusBadRequest, "invalid_cursor", "before must be a job id (UUID)")
			return
		}
		f.Before = id
	}

	// Ask for one extra row: if it comes back, there is another page. This
	// avoids a separate COUNT(*), which gets expensive on a large table.
	want := f.Limit
	f.Limit++
	list, err := h.store.List(r.Context(), f)
	if err != nil {
		h.internalError(w, "list jobs", err)
		return
	}

	resp := listJobsResponse{Jobs: list}
	if len(list) > want {
		resp.Jobs = list[:want]
		next := resp.Jobs[want-1].ID
		resp.NextCursor = &next
	}
	if resp.Jobs == nil {
		resp.Jobs = []jobs.Job{} // serialise as [] rather than null
	}
	writeJSON(w, http.StatusOK, resp)
}

func (h *jobHandlers) decodeError(w http.ResponseWriter, err error) {
	var tooBig *http.MaxBytesError
	if errors.As(err, &tooBig) {
		writeError(w, http.StatusRequestEntityTooLarge, "body_too_large", "request body is too large")
		return
	}
	// json errors are safe to show: they describe the client's input
	// (e.g. `json: unknown field "payloads"`), not our internals.
	writeError(w, http.StatusBadRequest, "invalid_json", err.Error())
}

func (h *jobHandlers) domainError(w http.ResponseWriter, err error) {
	var ve *jobs.ValidationError
	switch {
	case errors.As(err, &ve):
		writeError(w, http.StatusUnprocessableEntity, "validation_failed", ve.Error())
	case errors.Is(err, jobs.ErrNotFound):
		writeError(w, http.StatusNotFound, "not_found", "job not found")
	case errors.Is(err, jobs.ErrWorkflowNotFound):
		writeError(w, http.StatusNotFound, "not_found", "workflow not found")
	case errors.Is(err, jobs.ErrNotRetryable):
		// 409: the request is fine, but the job's current state forbids it.
		writeError(w, http.StatusConflict, "not_retryable", err.Error())
	default:
		h.internalError(w, "job operation", err)
	}
}

// internalError logs the real cause but tells the client nothing specific:
// database errors can reveal table names, constraint names or hostnames.
func (h *jobHandlers) internalError(w http.ResponseWriter, op string, err error) {
	h.log.Error(op+" failed", "err", err)
	writeError(w, http.StatusInternalServerError, "internal", "internal server error")
}

type errorBody struct {
	Error struct {
		Code    string `json:"code"`
		Message string `json:"message"`
	} `json:"error"`
}

// writeError emits every error in one shape, so clients can branch on a
// stable machine-readable code instead of parsing messages.
func writeError(w http.ResponseWriter, status int, code, msg string) {
	var b errorBody
	b.Error.Code, b.Error.Message = code, msg
	writeJSON(w, status, b)
}

type listWorkersResponse struct {
	Workers []workerView `json:"workers"`
}

// workerView adds the derived "is it busy?" answer operators actually ask.
type workerView struct {
	jobs.Worker
	FreeSlots int  `json:"free_slots"`
	Busy      bool `json:"busy"` // every slot occupied
}

// listWorkers handles GET /workers: active workers first, then recently
// stopped or dead ones.
func (h *jobHandlers) listWorkers(w http.ResponseWriter, r *http.Request) {
	list, err := h.store.ListWorkers(r.Context(), maxListLimit)
	if err != nil {
		h.internalError(w, "list workers", err)
		return
	}
	resp := listWorkersResponse{Workers: make([]workerView, 0, len(list))}
	for _, wk := range list {
		v := workerView{Worker: wk}
		if wk.Status == jobs.WorkerActive {
			v.FreeSlots = max(wk.Concurrency-wk.RunningJobs, 0)
			v.Busy = v.FreeSlots == 0
		}
		resp.Workers = append(resp.Workers, v)
	}
	writeJSON(w, http.StatusOK, resp)
}

// retry handles POST /jobs/{id}/retry: replay a job from the dead-letter
// queue with a fresh retry budget. Only failed jobs qualify (409 otherwise).
// The dead-letter queue itself is GET /jobs?status=failed.
func (h *jobHandlers) retry(w http.ResponseWriter, r *http.Request) {
	id, err := uuid.Parse(r.PathValue("id"))
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid_id", "job id must be a UUID")
		return
	}
	job, err := h.store.RequeueFailed(r.Context(), id)
	if err != nil {
		h.domainError(w, err)
		return
	}
	h.log.Info("job replayed from dead-letter queue", "job_id", job.ID, "type", job.Type)
	h.notify(r, job.Type)
	writeJSON(w, http.StatusAccepted, job)
}

func statusList() string {
	names := make([]string, len(jobs.Statuses))
	for i, s := range jobs.Statuses {
		names[i] = string(s)
	}
	return strings.Join(names, ", ")
}
