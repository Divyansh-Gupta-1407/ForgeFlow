-- 0006: idempotency (Phase 7).

-- 1. Submission idempotency. A client that times out on POST /jobs cannot
--    tell "never arrived" from "created, but the response was lost", so it
--    retries. With an Idempotency-Key the retry finds the job created by
--    the first request instead of creating a second one.
--
--    The UNIQUE index is the whole mechanism: two concurrent requests with
--    the same key cannot both insert; the second blocks on the index until
--    the first commits, then sees the conflict. Partial, so the many jobs
--    submitted without a key cost nothing in it.
ALTER TABLE jobs ADD COLUMN idempotency_key text
    CHECK (idempotency_key IS NULL OR length(idempotency_key) BETWEEN 1 AND 255);
CREATE UNIQUE INDEX jobs_idempotency_key_idx ON jobs (idempotency_key)
    WHERE idempotency_key IS NOT NULL;

-- 2. Step checkpoints. A retried job re-runs its handler from the top;
--    steps recorded here are not executed again, their stored result is
--    returned instead. One row per (job, step), first writer wins.
CREATE TABLE job_steps (
    job_id       uuid        NOT NULL REFERENCES jobs (id) ON DELETE CASCADE,
    name         text        NOT NULL CHECK (length(name) BETWEEN 1 AND 200),
    result       jsonb       NOT NULL,
    -- which try performed the step: shows in debugging that a retry
    -- resumed instead of redoing it
    attempt      integer     NOT NULL,
    completed_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (job_id, name)
);
