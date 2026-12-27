package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/google/uuid"

	"forgeflow/internal/jobs"
)

// Why steps exist
//
// ForgeFlow executes jobs at least once: a retry after a failure, a recovery
// after a crash, or a zombie worker that kept running after losing its lease
// all run the handler again, from the top. A handler that charges a card and
// then sends a receipt would, on a retry caused by the receipt failing,
// charge the card again.
//
// Step records each completed side effect in job_steps. A later try that
// reaches the same Step finds the record and returns the stored result
// without running fn again; it resumes rather than redoes.
//
// What Step cannot do: if the process dies after fn's side effect happened
// but before the record is written, the next try runs fn again. No
// executor can close that window on its own, because the side effect and
// the record live in different systems and cannot commit together. The
// window is closed by the receiver: pass IdempotencyKey(job, step) to it
// (most payment, email and messaging APIs accept such a key), and it will
// recognise the repeat. Step makes duplicates rare; the key makes them
// harmless. Together they give "effectively once".

// StepStore is the persistence Step needs. *storage.JobStore implements it.
type StepStore interface {
	LoadStep(ctx context.Context, jobID uuid.UUID, name string) (json.RawMessage, bool, error)
	SaveStep(ctx context.Context, jobID uuid.UUID, attempt int, name string, result json.RawMessage) (json.RawMessage, error)
}

type execKey struct{}

// execution is what the pool puts in a handler's context.
type execution struct {
	store StepStore
	job   jobs.Job
}

func withExecution(ctx context.Context, store StepStore, job jobs.Job) context.Context {
	return context.WithValue(ctx, execKey{}, &execution{store: store, job: job})
}

// Step runs fn at most once per job, across all of the job's tries, and
// returns its result. On later tries it returns the recorded result instead
// of calling fn. Names must be unique within a handler and stable across
// deployments ("charge", "send-receipt"); renaming a step makes in-flight
// jobs run it again.
//
// fn's error is returned as is and nothing is recorded, so a failed step is
// retried with the job. The result must survive a JSON round trip, because
// that is how it reaches later tries.
//
// Outside a worker pool (for example in a handler's unit test) Step simply
// calls fn.
func Step[T any](ctx context.Context, name string, fn func(context.Context) (T, error)) (T, error) {
	var zero T
	ex, _ := ctx.Value(execKey{}).(*execution)
	if ex == nil {
		return fn(ctx)
	}
	if name == "" {
		return zero, Permanent(errors.New("worker.Step: empty step name"))
	}

	stored, found, err := ex.store.LoadStep(ctx, ex.job.ID, name)
	if err != nil {
		return zero, err
	}
	if !found {
		v, err := fn(ctx)
		if err != nil {
			return zero, err
		}
		raw, err := json.Marshal(v)
		if err != nil {
			return zero, Permanent(fmt.Errorf("worker.Step %q: result is not JSON-encodable: %w", name, err))
		}
		// The side effect has happened: record it even if the job's context
		// was just cancelled (timeout, lost lease, shutdown). Dropping the
		// record would only make the next try repeat the effect.
		sctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), storeTimeout)
		stored, err = ex.store.SaveStep(sctx, ex.job.ID, ex.job.Attempt, name, raw)
		cancel()
		if err != nil {
			return zero, fmt.Errorf("worker.Step %q completed but could not be recorded (a retry will run it again): %w", name, err)
		}
	}

	// Decode the stored copy even when we just produced it: if another try
	// recorded the step first, its result wins, and either way every try
	// sees exactly what later tries will see.
	var v T
	if err := json.Unmarshal(stored, &v); err != nil {
		return zero, Permanent(fmt.Errorf("worker.Step %q: decode recorded result: %w", name, err))
	}
	return v, nil
}

// IdempotencyKey returns the key a handler should pass to an external
// system for the given step of job: the same on every try of the job, and
// different for every job and step. "forgeflow:<job id>:<step>".
func IdempotencyKey(job jobs.Job, step string) string {
	return "forgeflow:" + job.ID.String() + ":" + step
}
