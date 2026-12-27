-- 0007: DAG workflows (Phase 9).
--
-- A workflow is a set of jobs submitted together, some of which must wait
-- for others. Jobs stay ordinary rows in `jobs` (same claiming, leases,
-- retries, idempotency); the workflow adds:
--
--   * 'blocked': waiting for dependencies. Like 'retrying', kept out of
--     'pending' so the claim queries and their partial indexes never see a
--     job that cannot run yet.
--   * 'skipped': terminal. An upstream job was dead-lettered, so this job
--     can never run. Distinct from 'failed': it did not fail, and it is not
--     in the dead-letter queue. Replaying the failed job un-skips it.
--   * pending_deps: how many dependencies have not succeeded yet. Each
--     successful parent decrements it in the same transaction that marks the
--     parent succeeded; the decrement that reaches 0 releases the job.
--     A counter, not a "are all my parents done?" query: two parents
--     finishing at once can each see the other as unfinished (186/200
--     trials in the design experiment left the child blocked forever); two
--     decrements of one row serialise on its row lock and cannot both miss.
--     (The workflow row lock, see internal/storage/workflows.go, also
--     serialises them; the counter does not depend on it.)

CREATE TABLE workflows (
    id              uuid        PRIMARY KEY,
    name            text        NOT NULL CHECK (char_length(name) BETWEEN 1 AND 100),
    -- running   -> some jobs can still make progress
    -- succeeded -> every job succeeded (terminal)
    -- failed    -> at least one job is dead-lettered; cannot succeed
    --              without a replay (other branches may still be running)
    status          text        NOT NULL DEFAULT 'running'
                                CHECK (status IN ('running', 'succeeded', 'failed')),
    total_jobs      integer     NOT NULL CHECK (total_jobs >= 1),
    -- Maintained under the workflow's row lock, so completion is detected in
    -- O(1) instead of counting the workflow's jobs on every success.
    succeeded_jobs  integer     NOT NULL DEFAULT 0,
    idempotency_key text        CHECK (idempotency_key IS NULL OR length(idempotency_key) BETWEEN 1 AND 255),
    -- sha256 of the canonical request: a resubmission under the same key is
    -- a replay only if its hash matches (a whole DAG is too big to compare
    -- column by column, as POST /jobs does).
    request_hash    bytea       NOT NULL,
    created_at      timestamptz NOT NULL DEFAULT now(),
    updated_at      timestamptz NOT NULL DEFAULT now(),
    finished_at     timestamptz,
    CONSTRAINT workflows_succeeded_jobs_range CHECK (succeeded_jobs BETWEEN 0 AND total_jobs),
    CONSTRAINT workflows_succeeded_iff_all_done CHECK ((status = 'succeeded') = (succeeded_jobs = total_jobs)),
    CONSTRAINT workflows_finished_at_matches_status CHECK ((status = 'running') = (finished_at IS NULL))
);

CREATE UNIQUE INDEX workflows_idempotency_key_idx ON workflows (idempotency_key)
    WHERE idempotency_key IS NOT NULL;
-- GET /workflows?status=...: newest first, keyset on id (as for jobs).
CREATE INDEX workflows_status_id_idx ON workflows (status, id);

ALTER TABLE jobs
    ADD COLUMN workflow_id  uuid    REFERENCES workflows (id) ON DELETE CASCADE,
    -- The job's name within its workflow ("extract", "load"); what
    -- depends_on refers to in the submission.
    ADD COLUMN name         text    CHECK (name IS NULL OR char_length(name) BETWEEN 1 AND 100),
    ADD COLUMN pending_deps integer NOT NULL DEFAULT 0 CHECK (pending_deps >= 0),
    ADD CONSTRAINT jobs_workflow_jobs_are_named CHECK ((workflow_id IS NULL) = (name IS NULL));

-- Names are unique per workflow. Leading column workflow_id also serves
-- "all jobs of workflow X" (GET /workflows/{id}, replay).
CREATE UNIQUE INDEX jobs_workflow_name_idx ON jobs (workflow_id, name) WHERE workflow_id IS NOT NULL;

ALTER TABLE jobs DROP CONSTRAINT jobs_status_check;
ALTER TABLE jobs ADD CONSTRAINT jobs_status_check
    CHECK (status IN ('blocked', 'pending', 'running', 'retrying', 'succeeded', 'failed', 'skipped'));

ALTER TABLE jobs DROP CONSTRAINT jobs_finished_at_matches_status;
ALTER TABLE jobs ADD CONSTRAINT jobs_finished_at_matches_status
    CHECK ((status IN ('succeeded', 'failed', 'skipped')) = (finished_at IS NOT NULL));

-- The counter's invariant, enforced: a job is blocked exactly while it has
-- unfinished dependencies. A release bug (decrement to 0 without moving to
-- 'pending', or releasing early) fails loudly instead of hanging a workflow.
ALTER TABLE jobs ADD CONSTRAINT jobs_blocked_iff_pending_deps
    CHECK ((status = 'blocked') = (pending_deps > 0));
ALTER TABLE jobs ADD CONSTRAINT jobs_dag_states_need_workflow
    CHECK (status NOT IN ('blocked', 'skipped') OR workflow_id IS NOT NULL);

-- Edges: job_id waits for depends_on. Written once, when the workflow is
-- created, and never changed, so the acyclicity checked at submission
-- holds forever (a constraint cannot express "no cycles").
--
-- An edge table, not a uuid[] column on jobs: the hot query is "children of
-- the job that just succeeded" (by depends_on), which this indexes directly.
CREATE TABLE job_dependencies (
    job_id     uuid NOT NULL REFERENCES jobs (id) ON DELETE CASCADE,
    depends_on uuid NOT NULL REFERENCES jobs (id) ON DELETE CASCADE,
    PRIMARY KEY (job_id, depends_on),
    CONSTRAINT job_dependencies_no_self_loop CHECK (job_id <> depends_on)
);
CREATE INDEX job_dependencies_depends_on_idx ON job_dependencies (depends_on);
