package main

// Demo handlers. Real deployments register their own (send email, resize an
// image, ...); these exist so the engine can be exercised end to end:
//
//	noop                                  succeeds immediately
//	sleep {"duration_ms": 2000}           succeeds after a delay (respects cancellation)
//	fail  {"message": "boom"}             always fails (transient: retried, then dead-lettered)
//	fail  {"permanent": true}             fails permanently (straight to the dead-letter queue)
//	flaky {"fail_times": 2}               fails the first N tries, then succeeds
//	flaky {"fail_attempts": 1}            fails the first N attempts even across dead-letter
//	                                      replays (which reset the retry count): stands in
//	                                      for a bug fixed before the job is replayed
//	panic                                 panics, to show panic recovery
//	crash                                 kills the whole worker process (poison pill)
//	charge {"amount": 100, ...}           two steps (charge a fake payment provider, send a
//	                                      receipt) showing Step and IdempotencyKey; options:
//	                                        "fail_receipt": N        receipt fails the first N tries
//	                                        "crash_after_charge": true  worker dies right after
//	                                                                 charging, before the step is
//	                                                                 recorded (first try only)
//	                                        "no_idempotency_key": true  charge with a random key,
//	                                                                 to show the duplicate it causes

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"time"

	"github.com/google/uuid"

	"forgeflow/internal/jobs"
	"forgeflow/internal/worker"
)

func registerDemoHandlers(p *worker.Pool, provider *fakePaymentProvider) {
	p.Register("noop", func(context.Context, jobs.Job) error { return nil })

	p.Register("sleep", func(ctx context.Context, j jobs.Job) error {
		var in struct {
			DurationMS int `json:"duration_ms"`
		}
		if err := json.Unmarshal(j.Payload, &in); err != nil {
			return fmt.Errorf("invalid payload: %w", err)
		}
		if in.DurationMS < 0 {
			return errors.New("invalid payload: duration_ms must be >= 0")
		}
		// select on ctx.Done(): this is what "respecting cancellation" means.
		// A plain time.Sleep would ignore job timeouts and shutdown.
		select {
		case <-time.After(time.Duration(in.DurationMS) * time.Millisecond):
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	})

	p.Register("fail", func(_ context.Context, j jobs.Job) error {
		var in struct {
			Message   string `json:"message"`
			Permanent bool   `json:"permanent"`
		}
		_ = json.Unmarshal(j.Payload, &in)
		if in.Message == "" {
			in.Message = "demo failure"
		}
		if in.Permanent {
			return worker.Permanent(errors.New(in.Message))
		}
		return errors.New(in.Message)
	})

	p.Register("flaky", func(_ context.Context, j jobs.Job) error {
		var in struct {
			FailTimes    int `json:"fail_times"`
			FailAttempts int `json:"fail_attempts"`
		}
		if err := json.Unmarshal(j.Payload, &in); err != nil {
			return worker.Permanent(fmt.Errorf("invalid payload: %w", err))
		}
		if j.FailureCount < in.FailTimes {
			return fmt.Errorf("flaky failure %d of %d", j.FailureCount+1, in.FailTimes)
		}
		if j.Attempt <= in.FailAttempts {
			return fmt.Errorf("flaky failure on attempt %d of the first %d", j.Attempt, in.FailAttempts)
		}
		return nil
	})

	p.Register("crash", func(context.Context, jobs.Job) error {
		// Simulates a bug that takes the process down (segfault in a C
		// library, OOM kill): no deferred cleanup, no outcome recorded.
		// Only the lease expiring tells the system anything happened.
		os.Exit(3)
		return nil
	})

	p.Register("charge", func(ctx context.Context, j jobs.Job) error {
		var in struct {
			Amount           int  `json:"amount"`
			FailReceipt      int  `json:"fail_receipt"`
			CrashAfterCharge bool `json:"crash_after_charge"`
			NoKey            bool `json:"no_idempotency_key"`
		}
		if err := json.Unmarshal(j.Payload, &in); err != nil || in.Amount <= 0 {
			return worker.Permanent(errors.New(`invalid payload: want {"amount": <positive int>}`))
		}

		// Step 1: the side effect that must not happen twice.
		chargeID, err := worker.Step(ctx, "charge", func(ctx context.Context) (string, error) {
			key := worker.IdempotencyKey(j, "charge") // same on every try of this job
			if in.NoKey {
				key = uuid.NewString() // what a handler without idempotency effectively does
			}
			id, err := provider.Charge(ctx, key, j.ID, in.Amount)
			if err == nil && in.CrashAfterCharge && j.FailureCount == 0 {
				// The provider has charged; the step is not recorded yet.
				// This is the window Step alone cannot close.
				os.Exit(3)
			}
			return id, err
		})
		if err != nil {
			return err
		}

		// Step 2: can fail independently; retries must not re-run step 1.
		_, err = worker.Step(ctx, "receipt", func(context.Context) (bool, error) {
			if j.FailureCount < in.FailReceipt {
				return false, fmt.Errorf("smtp unavailable (receipt for %s)", chargeID)
			}
			return true, nil
		})
		return err
	})

	p.Register("panic", func(context.Context, jobs.Job) error {
		panic("demo panic")
	})
}
