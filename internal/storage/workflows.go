package storage

// DAG workflows (Phase 9).
//
// Every change to a workflow's dependency state happens inside the same
// transaction as the job transition that causes it:
//
//	job succeeds      -> its children's pending_deps drop; any reaching 0 are released
//	job dead-lettered -> everything downstream of it is skipped, the workflow fails
//	job replayed      -> its skipped descendants are un-skipped, the workflow resumes
//
// So there is no window, and no background reconciler, in which a parent
// has succeeded but its child is still waiting for a release that a crash
// lost: either both commit or neither does.
//
// Locking rules (they are what makes the above correct under concurrency):
//
//  1. Blocked and skipped jobs, and a workflow's counters, are only ever
//     modified while holding the workflow's row lock (workflows FOR UPDATE).
//     Within one workflow these changes are therefore serialised, and each
//     sees the previous one's committed result: a replay recomputing
//     pending_deps cannot miss a parent that succeeded concurrently.
//  2. Where several workflows are locked at once (a recovery batch), they
//     are locked in id order, so two such batches cannot deadlock.
//  3. Transitions of running jobs (complete, fail) lock the job row, then
//     the workflow; replays lock the workflow, then failed/skipped rows.
//     The row sets are disjoint (running vs failed/skipped), so the two
//     orders cannot wait on each other in a cycle.
//
// Different workflows never contend: the lock is per workflow.

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"forgeflow/internal/jobs"
)

const workflowColumns = "id, name, status, total_jobs, succeeded_jobs, idempotency_key, request_hash, created_at, updated_at, finished_at"

func scanWorkflow(row pgx.Row, extra ...any) (jobs.Workflow, error) {
	var w jobs.Workflow
	dest := append([]any{&w.ID, &w.Name, &w.Status, &w.TotalJobs, &w.SucceededJobs, &w.IdempotencyKey,
		&w.RequestHash, &w.CreatedAt, &w.UpdatedAt, &w.FinishedAt}, extra...)
	return w, row.Scan(dest...)
}

// CreateWorkflow stores a planned workflow: the workflow row, all its jobs
// and all its edges, in one transaction. A half-created DAG would be
// dangerous (its roots could start running before their dependents exist),
// so either everything is stored or nothing is.
//
// Jobs and edges are written with COPY, the bulk-load protocol: one round
// trip streams every row, instead of one INSERT per row.
//
// With an idempotency key that an earlier workflow already carries, nothing
// is stored and the existing workflow is returned if its request hash
// matches (callers detect this by the ID differing from the plan's), or
// jobs.ErrIdempotencyConflict if it does not.
func (s *JobStore) CreateWorkflow(ctx context.Context, plan jobs.WorkflowPlan) (jobs.Workflow, error) {
	w := plan.Workflow
	var created jobs.Workflow
	inserted := false
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		var err error
		created, err = scanWorkflow(tx.QueryRow(ctx, `
			INSERT INTO workflows (id, name, total_jobs, idempotency_key, request_hash)
			VALUES ($1, $2, $3, $4, $5)
			ON CONFLICT (idempotency_key) WHERE idempotency_key IS NOT NULL DO NOTHING
			RETURNING `+workflowColumns,
			w.ID, w.Name, len(plan.Jobs), w.IdempotencyKey, w.RequestHash))
		if errors.Is(err, pgx.ErrNoRows) {
			return nil // key already taken: store nothing
		}
		if err != nil {
			return fmt.Errorf("insert workflow: %w", err)
		}
		inserted = true

		jobRows := make([][]any, len(plan.Jobs))
		for i, j := range plan.Jobs {
			jobRows[i] = []any{j.ID, j.Type, []byte(j.Payload), string(j.Status), j.Priority, j.MaxAttempts,
				j.WorkflowID, j.Name, j.PendingDeps}
		}
		if _, err := tx.CopyFrom(ctx, pgx.Identifier{"jobs"},
			[]string{"id", "type", "payload", "status", "priority", "max_attempts", "workflow_id", "name", "pending_deps"},
			pgx.CopyFromRows(jobRows)); err != nil {
			return fmt.Errorf("copy workflow jobs: %w", err)
		}

		edgeRows := make([][]any, len(plan.Dependencies))
		for i, d := range plan.Dependencies {
			edgeRows[i] = []any{d.Job, d.DependsOn}
		}
		if _, err := tx.CopyFrom(ctx, pgx.Identifier{"job_dependencies"},
			[]string{"job_id", "depends_on"}, pgx.CopyFromRows(edgeRows)); err != nil {
			return fmt.Errorf("copy workflow dependencies: %w", err)
		}
		return nil
	})
	if err != nil {
		return jobs.Workflow{}, fmt.Errorf("create workflow: %w", err)
	}
	if inserted {
		return created, nil
	}
	if w.IdempotencyKey == nil {
		return jobs.Workflow{}, errors.New("create workflow: insert returned no row")
	}

	// Separate statement, as in Create: it must see the row a concurrent
	// request committed while our INSERT waited on the unique index.
	var same bool
	existing, err := scanWorkflow(s.pool.QueryRow(ctx,
		"SELECT "+workflowColumns+", request_hash = $2 FROM workflows WHERE idempotency_key = $1",
		*w.IdempotencyKey, w.RequestHash), &same)
	if err != nil {
		return jobs.Workflow{}, fmt.Errorf("look up workflow idempotency key: %w", err)
	}
	if !same {
		return jobs.Workflow{}, fmt.Errorf("workflow %s: %w", existing.ID, jobs.ErrIdempotencyConflict)
	}
	return existing, nil
}

// GetWorkflow returns a workflow and all its jobs (in submission order),
// each with the names of the jobs it depends on.
//
// Both reads run in one REPEATABLE READ transaction, i.e. on one snapshot.
// Two separate READ COMMITTED reads could straddle a job's completion and
// show succeeded_jobs = 2 next to three succeeded jobs.
func (s *JobStore) GetWorkflow(ctx context.Context, id uuid.UUID) (jobs.Workflow, []jobs.WorkflowJob, error) {
	var (
		w    jobs.Workflow
		list []jobs.WorkflowJob
	)
	err := pgx.BeginTxFunc(ctx, s.pool, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly},
		func(tx pgx.Tx) error {
			var err error
			w, err = scanWorkflow(tx.QueryRow(ctx, "SELECT "+workflowColumns+" FROM workflows WHERE id = $1", id))
			if errors.Is(err, pgx.ErrNoRows) {
				return jobs.ErrWorkflowNotFound
			}
			if err != nil {
				return err
			}
			rows, err := tx.Query(ctx, `
				SELECT `+jobColumns+`,
				       ARRAY(SELECT p.name FROM job_dependencies d JOIN jobs p ON p.id = d.depends_on
				             WHERE d.job_id = jobs.id ORDER BY p.name)
				FROM jobs WHERE workflow_id = $1
				ORDER BY id`, id)
			if err != nil {
				return err
			}
			list, err = pgx.CollectRows(rows, func(r pgx.CollectableRow) (jobs.WorkflowJob, error) {
				var wj jobs.WorkflowJob
				var err error
				wj.Job, err = scanJob(r, &wj.DependsOn)
				return wj, err
			})
			return err
		})
	if errors.Is(err, jobs.ErrWorkflowNotFound) {
		return jobs.Workflow{}, nil, err
	}
	if err != nil {
		return jobs.Workflow{}, nil, fmt.Errorf("get workflow %s: %w", id, err)
	}
	return w, list, nil
}

// ListWorkflows returns up to f.Limit workflows, newest first (keyset
// pagination, as List does for jobs).
func (s *JobStore) ListWorkflows(ctx context.Context, f jobs.WorkflowFilter) ([]jobs.Workflow, error) {
	if f.Limit <= 0 {
		return nil, fmt.Errorf("list workflows: limit must be positive, got %d", f.Limit)
	}
	var (
		conds []string
		args  []any
	)
	if f.Status != "" {
		args = append(args, f.Status)
		conds = append(conds, fmt.Sprintf("status = $%d", len(args)))
	}
	if f.Before != uuid.Nil {
		args = append(args, f.Before)
		conds = append(conds, fmt.Sprintf("id < $%d", len(args)))
	}
	query := "SELECT " + workflowColumns + " FROM workflows"
	if len(conds) > 0 {
		query += " WHERE " + strings.Join(conds, " AND ")
	}
	args = append(args, f.Limit)
	query += fmt.Sprintf(" ORDER BY id DESC LIMIT $%d", len(args))

	rows, err := s.pool.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list workflows: %w", err)
	}
	list, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (jobs.Workflow, error) { return scanWorkflow(r) })
	if err != nil {
		return nil, fmt.Errorf("list workflows: %w", err)
	}
	return list, nil
}

// RetryWorkflow replays every dead-lettered job of a workflow at once and
// un-skips everything downstream of them, so the workflow resumes where it
// stopped: jobs that already succeeded are not run again. It returns the
// updated workflow and the types of the jobs made pending (to wake
// workers). jobs.ErrNotRetryable means the workflow has no failed jobs.
func (s *JobStore) RetryWorkflow(ctx context.Context, id uuid.UUID) (jobs.Workflow, []string, error) {
	var (
		w     jobs.Workflow
		types []string
	)
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		if err := lockWorkflow(ctx, tx, id); err != nil {
			return err
		}
		rows, err := tx.Query(ctx, `UPDATE jobs SET `+requeueSet+`
			WHERE workflow_id = $1 AND status = 'failed' RETURNING type`, id)
		if err != nil {
			return err
		}
		types, err = pgx.CollectRows(rows, pgx.RowTo[string])
		if err != nil {
			return err
		}
		if len(types) == 0 {
			return jobs.ErrNotRetryable
		}
		if _, err := unskip(ctx, tx, id); err != nil {
			return err
		}
		w, err = refreshWorkflowStatus(ctx, tx, id)
		return err
	})
	if errors.Is(err, jobs.ErrWorkflowNotFound) || errors.Is(err, jobs.ErrNotRetryable) {
		return jobs.Workflow{}, nil, err
	}
	if err != nil {
		return jobs.Workflow{}, nil, fmt.Errorf("retry workflow %s: %w", id, err)
	}
	return w, distinct(types), nil
}

// requeueSet is the SET list that replays a dead-lettered job: pending, with
// a fresh retry budget. last_error is kept as history; attempt is untouched
// (fencing tokens only increase).
const requeueSet = `status = 'pending', failure_count = 0, finished_at = NULL,
	worker_id = NULL, started_at = NULL, run_after = NULL, updated_at = now()`

func lockWorkflow(ctx context.Context, tx pgx.Tx, id uuid.UUID) error {
	var one int
	err := tx.QueryRow(ctx, "SELECT 1 FROM workflows WHERE id = $1 FOR UPDATE", id).Scan(&one)
	if errors.Is(err, pgx.ErrNoRows) {
		return jobs.ErrWorkflowNotFound
	}
	if err != nil {
		return fmt.Errorf("lock workflow %s: %w", id, err)
	}
	return nil
}

// completeInWorkflow runs in the transaction that just marked jobID
// succeeded: it counts the success on the workflow (locking it, rule 1) and
// releases the children whose last unfinished dependency this was. It
// returns the types of the released jobs.
//
// The release is an atomic decrement, not "check whether all my parents are
// done": if two parents of one child succeed concurrently, each
// transaction's check would see the other parent as still running (its
// update is not committed yet) and neither would release the child. Two
// decrements of the same row serialise on its row lock instead, and the
// second sees the first's result, so exactly one of them takes it to 0.
//
// The workflow lock taken just before (rule 1) also serialises completions
// within a workflow, which on its own would make even the naive check
// correct (measured: the naive check stranded the child in every round only
// once the lock was removed as well). The counter is kept anyway: release
// stays correct without relying on the lock, and costs one row update
// instead of a scan of the child's parents.
func completeInWorkflow(ctx context.Context, tx pgx.Tx, jobID, workflowID uuid.UUID) ([]string, error) {
	if _, err := tx.Exec(ctx, `
		UPDATE workflows SET
			succeeded_jobs = succeeded_jobs + 1,
			status         = CASE WHEN succeeded_jobs + 1 = total_jobs THEN 'succeeded' ELSE status END,
			finished_at    = CASE WHEN succeeded_jobs + 1 = total_jobs THEN now() ELSE finished_at END,
			updated_at     = now()
		WHERE id = $1`, workflowID); err != nil {
		return nil, fmt.Errorf("count success on workflow: %w", err)
	}
	// Only blocked children: a skipped child (another of its parents was
	// dead-lettered) stays skipped; a replay recomputes its count.
	rows, err := tx.Query(ctx, `
		UPDATE jobs c SET
			pending_deps = c.pending_deps - 1,
			status       = CASE WHEN c.pending_deps = 1 THEN 'pending' ELSE 'blocked' END,
			updated_at   = now()
		FROM job_dependencies d
		WHERE d.depends_on = $1 AND c.id = d.job_id AND c.status = 'blocked'
		RETURNING c.type, c.status`, jobID)
	if err != nil {
		return nil, fmt.Errorf("release dependent jobs: %w", err)
	}
	type child struct {
		Type   string
		Status jobs.Status
	}
	children, err := pgx.CollectRows(rows, pgx.RowToStructByPos[child])
	if err != nil {
		return nil, fmt.Errorf("release dependent jobs: %w", err)
	}
	var released []string
	for _, c := range children {
		if c.Status == jobs.StatusPending {
			released = append(released, c.Type)
		}
	}
	return distinct(released), nil
}

// propagateFailure runs in the transaction that just dead-lettered the given
// jobs: it fails their workflows (locked in id order, rule 2) and skips every
// job downstream of them. It returns how many jobs were skipped.
//
// Everything downstream of a dead job is necessarily blocked (or already
// skipped by another failure): it transitively waits for a job that never
// succeeded, so it cannot have run.
func propagateFailure(ctx context.Context, tx pgx.Tx, deadJobs, workflowIDs []uuid.UUID) (int, error) {
	if _, err := tx.Exec(ctx, `
		UPDATE workflows SET status = 'failed', finished_at = coalesce(finished_at, now()), updated_at = now()
		WHERE id IN (SELECT id FROM workflows WHERE id = ANY($1) ORDER BY id FOR UPDATE)`,
		workflowIDs); err != nil {
		return 0, fmt.Errorf("fail workflows: %w", err)
	}
	// The recursive CTE walks the DAG downwards from the dead jobs. UNION
	// (not UNION ALL) drops pairs already found, so a node reachable along
	// many paths (a diamond) is expanded once per root, and the walk ends:
	// the graph is acyclic.
	tag, err := tx.Exec(ctx, `
		WITH RECURSIVE downstream (id, root) AS (
			SELECT d.job_id, d.depends_on FROM job_dependencies d WHERE d.depends_on = ANY($1)
			UNION
			SELECT d.job_id, ds.root FROM job_dependencies d JOIN downstream ds ON d.depends_on = ds.id
		)
		UPDATE jobs j SET
			status = 'skipped', pending_deps = 0, finished_at = now(), updated_at = now(),
			last_error = 'skipped: upstream job ' || r.root || ' failed'
		FROM (SELECT DISTINCT ON (id) id, root FROM downstream ORDER BY id, root) r
		WHERE j.id = r.id AND j.status = 'blocked'`, deadJobs)
	if err != nil {
		return 0, fmt.Errorf("skip downstream jobs: %w", err)
	}
	return int(tag.RowsAffected()), nil
}

// unskip runs in a transaction holding the workflow's lock, after failed
// jobs were made pending again: every skipped job none of whose
// dependencies is failed or skipped goes back to blocked, with pending_deps
// recomputed from its dependencies' current states. One statement un-skips
// one layer of the DAG (the next layer still has a skipped parent), so it
// repeats until a pass changes nothing; each statement sees the previous
// one's changes. A job that still has another dead-lettered ancestor stays
// skipped, correctly: it still cannot run.
//
// Recomputing is safe because of rule 1: a parent completing concurrently
// either committed before we took the workflow lock (we see it succeeded)
// or will decrement after we commit (we counted it as unfinished, and the
// job is blocked again by then, so its release applies).
func unskip(ctx context.Context, tx pgx.Tx, workflowID uuid.UUID) (int, error) {
	total := 0
	for {
		tag, err := tx.Exec(ctx, `
			UPDATE jobs c SET
				pending_deps = n.unfinished,
				status       = CASE WHEN n.unfinished > 0 THEN 'blocked' ELSE 'pending' END,
				finished_at  = NULL, last_error = NULL, updated_at = now()
			FROM (
				SELECT d.job_id,
				       count(*) FILTER (WHERE p.status <> 'succeeded')  AS unfinished,
				       bool_or(p.status IN ('failed', 'skipped'))        AS doomed
				FROM jobs s
				JOIN job_dependencies d ON d.job_id = s.id
				JOIN jobs p ON p.id = d.depends_on
				WHERE s.workflow_id = $1 AND s.status = 'skipped'
				GROUP BY d.job_id
			) n
			WHERE c.id = n.job_id AND NOT n.doomed`, workflowID)
		if err != nil {
			return total, fmt.Errorf("un-skip jobs: %w", err)
		}
		if tag.RowsAffected() == 0 {
			return total, nil
		}
		total += int(tag.RowsAffected())
	}
}

// refreshWorkflowStatus recomputes a workflow's status after a replay:
// failed while any of its jobs is still dead-lettered, running otherwise.
func refreshWorkflowStatus(ctx context.Context, tx pgx.Tx, id uuid.UUID) (jobs.Workflow, error) {
	w, err := scanWorkflow(tx.QueryRow(ctx, `
		WITH f AS (SELECT EXISTS (SELECT 1 FROM jobs WHERE workflow_id = $1 AND status = 'failed') AS any_failed)
		UPDATE workflows w SET
			status      = CASE WHEN f.any_failed THEN 'failed' ELSE 'running' END,
			finished_at = CASE WHEN f.any_failed THEN coalesce(w.finished_at, now()) ELSE NULL END,
			updated_at  = now()
		FROM f WHERE w.id = $1
		RETURNING `+prefixed("w.", workflowColumns), id))
	if err != nil {
		return jobs.Workflow{}, fmt.Errorf("refresh workflow status: %w", err)
	}
	return w, nil
}

func prefixed(p, cols string) string {
	parts := strings.Split(cols, ", ")
	for i := range parts {
		parts[i] = p + parts[i]
	}
	return strings.Join(parts, ", ")
}

func distinct(ss []string) []string {
	seen := make(map[string]bool, len(ss))
	out := ss[:0:0]
	for _, s := range ss {
		if !seen[s] {
			seen[s] = true
			out = append(out, s)
		}
	}
	return out
}
