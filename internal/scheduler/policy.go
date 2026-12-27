// Package scheduler defines ForgeFlow's scheduling policies: the rule that
// decides which pending job runs next.
//
// This package is the *specification*: plain Go, easy to read and to test.
// The *implementation* that runs in production is SQL in internal/storage,
// because the decision has to be made inside the database, atomically with
// the claim. Integration tests check that the two agree.
package scheduler

import (
	"cmp"
	"fmt"
	"time"

	"forgeflow/internal/jobs"
)

// Kind names a scheduling policy.
type Kind string

const (
	// FIFO runs jobs strictly in submission order and ignores priority.
	FIFO Kind = "fifo"
	// Priority runs the most urgent job first, oldest first within a level.
	// Low-priority jobs can starve while urgent work keeps arriving.
	Priority Kind = "priority"
	// Aging is Priority plus a bonus for time spent waiting:
	//
	//	effective = priority + a × wait,   a = 1 / AgingInterval
	//
	// Every job eventually outranks newly submitted urgent work, so nothing
	// starves. AgingInterval is how long a job must wait to gain one level.
	Aging Kind = "aging"
)

// Policy is a fully configured scheduling policy.
type Policy struct {
	Kind          Kind
	AgingInterval time.Duration // used only by Aging
}

// Parse validates a policy name and aging interval from configuration.
func Parse(kind string, agingInterval time.Duration) (Policy, error) {
	p := Policy{Kind: Kind(kind), AgingInterval: agingInterval}
	switch p.Kind {
	case FIFO, Priority:
		return p, nil
	case Aging:
		if agingInterval <= 0 {
			return Policy{}, fmt.Errorf("aging interval must be positive, got %s", agingInterval)
		}
		return p, nil
	}
	return Policy{}, fmt.Errorf("unknown scheduling policy %q (want fifo, priority or aging)", kind)
}

// AgingRate is a in "effective = priority + a × wait", in priority levels
// per second of waiting.
func (p Policy) AgingRate() float64 {
	if p.Kind != Aging {
		return 0
	}
	return 1 / p.AgingInterval.Seconds()
}

// EffectivePriority is the score a job has at time now under this policy.
// For FIFO, score is meaningless and Before falls through to age ordering.
func (p Policy) EffectivePriority(j jobs.Job, now time.Time) float64 {
	switch p.Kind {
	case Priority:
		return float64(j.Priority)
	case Aging:
		return float64(j.Priority) + p.AgingRate()*now.Sub(j.CreatedAt).Seconds()
	}
	return 0
}

// Before reports whether job a should run before job b at time now. This is
// the reference definition of each policy; storage's SQL must produce the
// same order.
//
// FIFO orders by id: UUIDv7 ids are stamped by the API in submission order,
// and the (status, id) index serves that directly. The priority policies
// break ties by created_at, then id, so the order is total and deterministic.
func (p Policy) Before(a, b jobs.Job, now time.Time) bool {
	if p.Kind == FIFO {
		return a.ID.String() < b.ID.String() // same as Postgres uuid ordering
	}
	if c := cmp.Compare(p.EffectivePriority(a, now), p.EffectivePriority(b, now)); c != 0 {
		return c > 0
	}
	if !a.CreatedAt.Equal(b.CreatedAt) {
		return a.CreatedAt.Before(b.CreatedAt)
	}
	return a.ID.String() < b.ID.String()
}

func (p Policy) String() string {
	if p.Kind == Aging {
		return fmt.Sprintf("aging(+1 level per %s)", p.AgingInterval)
	}
	return string(p.Kind)
}

// ClaimRequest is a worker slot asking for its next job.
type ClaimRequest struct {
	WorkerID string
	Types    []string // only jobs of these types
	Policy   Policy   // which of them comes first
	// Lease is how long the claimer owns the job before it must renew
	// (heartbeat). Measured on the database clock.
	Lease time.Duration
}
