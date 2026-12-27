// Package jobs defines the Job domain model: what a job is, which states it
// can be in, and what makes a submission valid. It has no knowledge of HTTP
// or SQL, so both the API and storage layers can depend on it without
// depending on each other.
package jobs

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"time"

	"github.com/google/uuid"
)

// Status is a job's lifecycle state.
//
//	pending ──claim──▶ running ──success──────────────────────▶ succeeded
//	   ▲                  │──transient failure, budget left ─▶ retrying ──due──┐
//	   │                  │──permanent / budget exhausted ───▶ failed (DLQ)   │
//	   │                  └──release (graceful shutdown) ──┐        │ replay  │
//	   └───────────────────────────────────────────────────┴────────┴─────────┘
//
// The API creates pending jobs and replays failed ones; workers and the
// recovery sweeper perform the other transitions.
//
// Jobs in a workflow (Phase 9) with unfinished dependencies start blocked:
//
//	blocked ──last dependency succeeded──▶ pending ─▶ … (as above)
//	   │
//	   └──an upstream job was dead-lettered──▶ skipped ──upstream replayed──▶ blocked
type Status string

const (
	StatusBlocked   Status = "blocked" // in a workflow, waiting for dependencies
	StatusPending   Status = "pending"
	StatusRunning   Status = "running"
	StatusRetrying  Status = "retrying" // failed, waiting out its backoff
	StatusSucceeded Status = "succeeded"
	StatusFailed    Status = "failed"  // terminal; failed jobs form the dead-letter queue
	StatusSkipped   Status = "skipped" // terminal; an upstream job failed, so this one can never run
)

// Statuses lists every status, in lifecycle order.
var Statuses = []Status{StatusBlocked, StatusPending, StatusRunning, StatusRetrying, StatusSucceeded, StatusFailed, StatusSkipped}

// Valid reports whether s is a known status.
func (s Status) Valid() bool {
	switch s {
	case StatusBlocked, StatusPending, StatusRunning, StatusRetrying, StatusSucceeded, StatusFailed, StatusSkipped:
		return true
	}
	return false
}

// Job is one unit of asynchronous work.
type Job struct {
	ID        uuid.UUID       `json:"id"`
	Type      string          `json:"type"`
	Payload   json.RawMessage `json:"payload"`
	Status    Status          `json:"status"`
	Priority  int             `json:"priority"`
	CreatedAt time.Time       `json:"created_at"`
	UpdatedAt time.Time       `json:"updated_at"`

	// Execution fields (Phase 3). Nil until the job is first claimed.
	WorkerID   *string    `json:"worker_id,omitempty"`
	StartedAt  *time.Time `json:"started_at,omitempty"`
	FinishedAt *time.Time `json:"finished_at,omitempty"`
	LastError  *string    `json:"last_error,omitempty"`

	// Lease fields (Phase 5). Attempt counts claims and is the fencing
	// token: writes about a running job must quote the attempt they hold.
	Attempt        int        `json:"attempt"`
	LeaseExpiresAt *time.Time `json:"lease_expires_at,omitempty"`

	// Retry fields (Phase 6).
	MaxAttempts  int        `json:"max_attempts"`
	FailureCount int        `json:"failure_count"`
	RunAfter     *time.Time `json:"run_after,omitempty"` // set while retrying

	// IdempotencyKey (Phase 7) is the client's Idempotency-Key header, if
	// any: a resubmission with the same key returns this job instead of
	// creating another.
	IdempotencyKey *string `json:"idempotency_key,omitempty"`

	// Workflow fields (Phase 9); nil for standalone jobs. Name is unique
	// within the workflow. PendingDeps counts dependencies that have not
	// succeeded yet; it is > 0 exactly while the job is blocked.
	WorkflowID  *uuid.UUID `json:"workflow_id,omitempty"`
	Name        *string    `json:"name,omitempty"`
	PendingDeps int        `json:"pending_deps,omitempty"`

	// QueueWait is set only on a job just returned by a claim: how long it
	// had been claimable (pending) before this claim took it, on the
	// database clock. Not stored.
	QueueWait time.Duration `json:"-"`
}

// MaxPayloadBytes caps a job's payload. Jobs should carry references (an
// S3 key, a user id), not bulk data: every byte here is stored, indexed into
// WAL, replicated and read by workers.
const MaxPayloadBytes = 64 << 10 // 64 KiB

// Lower-case, starts with a letter, dot/underscore/dash separators:
// "email.send", "report_generate", "image-resize".
var typePattern = regexp.MustCompile(`^[a-z][a-z0-9_.-]{0,63}$`)

// Priority bounds: 0 is least urgent, 9 most. Kept small on purpose; see
// migrations/0003_job_priority.sql.
const (
	MinPriority     = 0
	MaxPriority     = 9
	DefaultPriority = 5
)

// Retry budget bounds.
const (
	MinMaxAttempts     = 1
	MaxMaxAttempts     = 25
	DefaultMaxAttempts = 3
)

// ErrNotFound is returned by stores when a job id does not exist.
var ErrNotFound = errors.New("job not found")

// ErrNotOwner is returned when a worker tries to finish or release a job it
// no longer owns: the job is not running, or is running under another
// worker. The caller must not retry the update; the row belongs to someone
// else now.
var ErrNotOwner = errors.New("job is not running under this worker")

// ErrNotRetryable is returned when replaying a job that is not in the
// dead-letter queue (only failed jobs can be replayed), or a workflow that
// has no failed jobs.
var ErrNotRetryable = errors.New("only failed jobs can be retried")

// ErrIdempotencyConflict is returned when an Idempotency-Key is reused for a
// different request. Returning the existing job would silently drop the new
// submission; creating a new one would defeat the key. Both are wrong, so
// the client is told.
var ErrIdempotencyConflict = errors.New("idempotency key already used for a different request")

// MaxIdempotencyKeyLen bounds Idempotency-Key. A UUID is 36 chars; 255
// leaves room for structured keys ("order-123:charge").
const MaxIdempotencyKeyLen = 255

// ValidationError describes why a submission was rejected. It names the
// offending field so API clients can show precise feedback.
type ValidationError struct {
	Field   string
	Message string
}

func (e *ValidationError) Error() string { return e.Field + ": " + e.Message }

// New validates a submission and returns a pending Job with a fresh ID.
// Pass DefaultPriority when the submitter did not choose one.
// CreatedAt/UpdatedAt are left zero: the database clock is authoritative and
// fills them on insert.
func New(jobType string, payload json.RawMessage, priority int) (Job, error) {
	if priority < MinPriority || priority > MaxPriority {
		return Job{}, &ValidationError{"priority", fmt.Sprintf("must be between %d and %d", MinPriority, MaxPriority)}
	}
	if !typePattern.MatchString(jobType) {
		return Job{}, &ValidationError{"type",
			"must be 1-64 chars of a-z, 0-9, '.', '_', '-' and start with a letter"}
	}

	payload = bytes.TrimSpace(payload)
	if len(payload) == 0 || bytes.Equal(payload, []byte("null")) {
		payload = json.RawMessage(`{}`)
	}
	if len(payload) > MaxPayloadBytes {
		return Job{}, &ValidationError{"payload", fmt.Sprintf("must be at most %d bytes", MaxPayloadBytes)}
	}
	// An object (not an array/string/number) leaves room for handlers to add
	// fields later without breaking existing submissions.
	if payload[0] != '{' || !json.Valid(payload) {
		return Job{}, &ValidationError{"payload", "must be a JSON object"}
	}

	id, err := uuid.NewV7()
	if err != nil {
		return Job{}, fmt.Errorf("generate job id: %w", err)
	}
	return Job{ID: id, Type: jobType, Payload: payload, Status: StatusPending, Priority: priority,
		MaxAttempts: DefaultMaxAttempts}, nil
}

// SetMaxAttempts overrides the default retry budget of a job built by New.
func (j *Job) SetMaxAttempts(n int) error {
	if n < MinMaxAttempts || n > MaxMaxAttempts {
		return &ValidationError{"max_attempts", fmt.Sprintf("must be between %d and %d", MinMaxAttempts, MaxMaxAttempts)}
	}
	j.MaxAttempts = n
	return nil
}

// SetIdempotencyKey attaches a client-chosen deduplication key. Keys are
// opaque, compared byte for byte; only visible ASCII is allowed so keys
// survive logs, headers and copy-paste unchanged.
func (j *Job) SetIdempotencyKey(key string) error {
	if key == "" || len(key) > MaxIdempotencyKeyLen {
		return &ValidationError{"idempotency_key", fmt.Sprintf("must be 1-%d characters", MaxIdempotencyKeyLen)}
	}
	for i := 0; i < len(key); i++ {
		if key[i] < 0x21 || key[i] > 0x7e {
			return &ValidationError{"idempotency_key", "must contain only visible ASCII characters (no spaces)"}
		}
	}
	j.IdempotencyKey = &key
	return nil
}

// ListFilter selects a page of jobs, newest first.
type ListFilter struct {
	Status Status    // empty = any status
	Before uuid.UUID // keyset cursor: only jobs with id < Before; uuid.Nil = from newest
	Limit  int       // page size, must be > 0
}
