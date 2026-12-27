-- 0002: columns the execution engine (Phase 3) needs to claim and finish jobs.

ALTER TABLE jobs
    -- Which worker currently owns (or last ran) the job. Completion updates
    -- are guarded by it, so a worker can only finish a job it still owns.
    ADD COLUMN worker_id   text,
    ADD COLUMN started_at  timestamptz,
    ADD COLUMN finished_at timestamptz,
    -- Why the job failed: handler error, panic, or timeout.
    ADD COLUMN last_error  text;

-- A running job must always say who is running it and since when. If code
-- ever tried to mark a job running without an owner, the database refuses.
ALTER TABLE jobs ADD CONSTRAINT jobs_running_has_owner
    CHECK (status <> 'running' OR (worker_id IS NOT NULL AND started_at IS NOT NULL));

-- Finished jobs must have a finish time; unfinished ones must not.
ALTER TABLE jobs ADD CONSTRAINT jobs_finished_at_matches_status
    CHECK ((status IN ('succeeded', 'failed')) = (finished_at IS NOT NULL));

-- No new index: the claim query
--   WHERE status = 'pending' AND type = ANY(...) ORDER BY id
-- walks jobs_status_id_idx (status, id) from migration 0001 in order.
