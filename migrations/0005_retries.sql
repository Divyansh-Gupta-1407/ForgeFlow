-- 0005: retries with backoff, and the dead-letter queue (Phase 6).

ALTER TABLE jobs
    -- Retry budget: the job is given up on (moved to the DLQ, status
    -- 'failed') after this many failed tries.
    ADD COLUMN max_attempts  integer NOT NULL DEFAULT 3 CHECK (max_attempts BETWEEN 1 AND 25),
    -- Failed tries so far: handler errors, timeouts, panics, and lease
    -- expiries (crashed worker). NOT graceful releases. Separate from
    -- `attempt`, which is the fencing token and must never decrease;
    -- failure_count is reset when an operator replays a job from the DLQ.
    ADD COLUMN failure_count integer NOT NULL DEFAULT 0 CHECK (failure_count >= 0),
    -- When a 'retrying' job becomes claimable again.
    ADD COLUMN run_after     timestamptz;

-- Existing failed jobs failed exactly once (Phase 3–5 had no retries).
UPDATE jobs SET failure_count = 1 WHERE status = 'failed';

-- New state 'retrying': failed, waiting out its backoff. Kept out of
-- 'pending' on purpose, so the claim queries and their indexes only ever
-- see jobs that are ready. (Measured during design: with 100k jobs in
-- backoff kept as pending + run_after, one claim filtered 100,650 rows.)
ALTER TABLE jobs DROP CONSTRAINT jobs_status_check;
ALTER TABLE jobs ADD CONSTRAINT jobs_status_check
    CHECK (status IN ('pending', 'running', 'retrying', 'succeeded', 'failed'));

ALTER TABLE jobs ADD CONSTRAINT jobs_retrying_has_run_after
    CHECK ((status = 'retrying') = (run_after IS NOT NULL));

-- The promoter's query: WHERE status = 'retrying' AND run_after <= now().
CREATE INDEX jobs_retrying_run_after_idx ON jobs (run_after) WHERE status = 'retrying';
