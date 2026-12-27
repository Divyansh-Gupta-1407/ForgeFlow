package jobs

import "time"

// Backoff is the delay schedule between retries: exponential, capped, with
// "equal jitter".
//
//	nominal(n) = min(Max, Base × 2^(n-1))      n = failures so far, 1 for the first
//	delay(n)   = nominal(n) × uniform(0.5, 1.0)
//
// Why jitter: jobs that failed together (say 10,000 during a database
// outage) would otherwise all retry at the same instant and recreate the
// overload. Randomising spreads them out. Why only half: a guaranteed
// minimum wait (nominal/2), unlike "full jitter" (0..nominal), which can
// retry almost immediately.
//
// The delay itself is computed in SQL on the database clock (see
// storage.backoffSQL); Range is the specification tests check it against.
type Backoff struct {
	Base time.Duration
	Max  time.Duration
}

// Range returns the bounds of the delay after the n-th failure.
func (b Backoff) Range(n int) (lo, hi time.Duration) {
	nominal := b.Base
	for i := 1; i < n && nominal < b.Max; i++ {
		nominal *= 2
	}
	nominal = min(nominal, b.Max)
	return nominal / 2, nominal
}

// Failure is how a worker reports a failed attempt.
type Failure struct {
	Reason string
	// Permanent failures skip remaining retries and go straight to the DLQ
	// (retrying cannot help: bad payload, unknown account, ...).
	Permanent bool
}

// FailOutcome is what happened to a job after a failed attempt.
type FailOutcome struct {
	Status       Status     // StatusRetrying or StatusFailed
	FailureCount int        // failures including this one
	MaxAttempts  int        //
	RunAfter     *time.Time // when it will be retried (retrying only)
}
