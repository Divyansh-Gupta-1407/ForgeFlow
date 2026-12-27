package main

// Demo handlers. Real deployments register their own (send email, resize an
// image, ...); these exist so the engine can be exercised end to end:
//
//	noop                                  succeeds immediately
//	sleep {"duration_ms": 2000}           succeeds after a delay (respects cancellation)
//	fail  {"message": "boom"}             always fails with the given message
//	panic                                 panics, to show panic recovery

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"forgeflow/internal/jobs"
	"forgeflow/internal/worker"
)

func registerDemoHandlers(p *worker.Pool) {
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
			Message string `json:"message"`
		}
		_ = json.Unmarshal(j.Payload, &in)
		if in.Message == "" {
			in.Message = "demo failure"
		}
		return errors.New(in.Message)
	})

	p.Register("panic", func(context.Context, jobs.Job) error {
		panic("demo panic")
	})
}
