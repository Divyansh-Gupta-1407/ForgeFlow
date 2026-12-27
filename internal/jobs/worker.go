package jobs

import (
	"time"

	"github.com/google/uuid"
)

// LeaseHold identifies one held lease: a job and the attempt it was claimed
// under. Heartbeats renew holds; a hold whose attempt is stale is lost.
type LeaseHold struct {
	JobID   uuid.UUID
	Attempt int
}

// RecoveredJob describes a job the recovery sweep put back in the queue
// because its lease expired.
type RecoveredJob struct {
	ID             uuid.UUID
	Type           string
	WorkerID       string // the worker that lost it
	Attempt        int    // the attempt that was abandoned
	LeaseExpiredAt time.Time
	Outcome        Status // StatusRetrying, or StatusFailed if its budget was spent
	WorkflowID     *uuid.UUID
}

// WorkerStatus is a worker process's lifecycle state in the registry.
type WorkerStatus string

const (
	WorkerActive  WorkerStatus = "active"
	WorkerStopped WorkerStatus = "stopped" // shut down gracefully
	WorkerDead    WorkerStatus = "dead"    // stopped heartbeating
)

// Worker is one registered worker process.
type Worker struct {
	ID              string       `json:"id"`
	Hostname        string       `json:"hostname"`
	PID             int          `json:"pid"`
	Concurrency     int          `json:"concurrency"`
	JobTypes        []string     `json:"job_types"`
	SchedulerPolicy string       `json:"scheduler_policy"`
	Status          WorkerStatus `json:"status"`
	StartedAt       time.Time    `json:"started_at"`
	LastHeartbeatAt time.Time    `json:"last_heartbeat_at"`
	StoppedAt       *time.Time   `json:"stopped_at,omitempty"`
	// RunningJobs is how many jobs currently hold a lease under this worker;
	// Concurrency - RunningJobs is its number of free slots.
	RunningJobs int `json:"running_jobs"`
}
