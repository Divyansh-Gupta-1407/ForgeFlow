-- 0004: leases, fencing tokens and the worker registry (Phase 5).

-- attempt: how many times this job has been claimed. Incremented by every
-- claim and never decreased, it is the job's FENCING TOKEN: each write a
-- worker makes about a running job must carry the attempt number it claimed
-- under, so a stale worker (one whose lease expired and whose job was
-- re-claimed, possibly even by the same worker id) cannot overwrite the
-- current attempt.
--
-- lease_expires_at: the worker must renew this (heartbeat) before it passes.
-- Set and compared only with the database clock, never a worker's clock.
ALTER TABLE jobs
    ADD COLUMN attempt          integer NOT NULL DEFAULT 0 CHECK (attempt >= 0),
    ADD COLUMN lease_expires_at timestamptz;

-- Backfill rows from before this migration. Every job that ever left
-- 'pending' was claimed exactly once (Phase 3 had no requeue except
-- release-on-shutdown, which only ever happened before a later claim).
UPDATE jobs SET attempt = 1 WHERE status <> 'pending' OR started_at IS NOT NULL;
-- Jobs stuck in 'running' from crashed Phase 3 workers have no lease. Give
-- them one that has already expired, so the first recovery sweep requeues them.
UPDATE jobs SET lease_expires_at = now() WHERE status = 'running';

ALTER TABLE jobs ADD CONSTRAINT jobs_running_has_lease
    CHECK (status <> 'running' OR (lease_expires_at IS NOT NULL AND attempt > 0));

-- The recovery sweep's query: WHERE status = 'running' AND lease_expires_at < now().
-- Partial, so it only ever contains running jobs: a few rows per worker slot.
CREATE INDEX jobs_running_lease_idx ON jobs (lease_expires_at) WHERE status = 'running';

-- Registry of worker processes, for operators ("who is alive, who is
-- busy?") and so recovery can mark workers that stopped heartbeating.
-- Not used for correctness: job ownership is decided by jobs.worker_id,
-- jobs.attempt and jobs.lease_expires_at alone.
CREATE TABLE workers (
    id                text        PRIMARY KEY,
    hostname          text        NOT NULL,
    pid               integer     NOT NULL,
    concurrency       integer     NOT NULL CHECK (concurrency > 0),
    job_types         text[]      NOT NULL,
    scheduler_policy  text        NOT NULL,
    status            text        NOT NULL DEFAULT 'active'
                      CHECK (status IN ('active', 'stopped', 'dead')),
    started_at        timestamptz NOT NULL DEFAULT now(),
    last_heartbeat_at timestamptz NOT NULL DEFAULT now(),
    stopped_at        timestamptz
);
