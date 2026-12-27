package storage

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

// LoadStep returns the recorded result of a job's step, if the step has
// completed in any earlier try of the job.
func (s *JobStore) LoadStep(ctx context.Context, jobID uuid.UUID, name string) (json.RawMessage, bool, error) {
	var result json.RawMessage
	err := s.pool.QueryRow(ctx,
		"SELECT result FROM job_steps WHERE job_id = $1 AND name = $2", jobID, name).Scan(&result)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, fmt.Errorf("load step %q of job %s: %w", name, jobID, err)
	}
	return result, true, nil
}

// SaveStep records that a step completed with result, and returns the result
// that is now on record: ours, or, if another try of the same job recorded
// the step first, theirs. First writer wins, so every try that gets past the
// step proceeds with the same result.
//
// Deliberately NOT fenced by attempt, unlike Complete/Fail/Release. Fencing
// protects decisions about a job's state from stale workers. A step record is
// not a decision: it says "this side effect has already happened". Refusing
// it from a worker whose lease lapsed would not undo the effect; it would only
// make the next try perform it a second time.
func (s *JobStore) SaveStep(ctx context.Context, jobID uuid.UUID, attempt int, name string, result json.RawMessage) (json.RawMessage, error) {
	// ON CONFLICT DO UPDATE with a no-op SET (rather than DO NOTHING) makes
	// RETURNING yield the existing row on conflict, in one statement.
	var stored json.RawMessage
	err := s.pool.QueryRow(ctx, `
		INSERT INTO job_steps (job_id, name, result, attempt) VALUES ($1, $2, $3, $4)
		ON CONFLICT (job_id, name) DO UPDATE SET name = job_steps.name
		RETURNING result`, jobID, name, result, attempt).Scan(&stored)
	if err != nil {
		return nil, fmt.Errorf("save step %q of job %s: %w", name, jobID, err)
	}
	return stored, nil
}
