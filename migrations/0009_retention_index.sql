-- forgeflow:no-transaction
-- 0009: finds succeeded standalone jobs past their retention (Phase 12).
--
-- The maintenance leader deletes them oldest first, in small batches
-- (FORGEFLOW_JOB_RETENTION). Partial: only succeeded jobs outside workflows
-- (workflow jobs go with their workflow, see 0010).
--
-- CONCURRENTLY builds the index without blocking inserts and updates, which
-- matters on a large live jobs table; it cannot run in a transaction, hence
-- the marker on line 1. If the build fails (or is interrupted), PostgreSQL
-- leaves an INVALID index behind and IF NOT EXISTS would then skip it:
-- drop it (DROP INDEX CONCURRENTLY jobs_succeeded_finished_idx) and rerun
-- migrate. See docs/operations.md.
CREATE INDEX CONCURRENTLY IF NOT EXISTS jobs_succeeded_finished_idx
    ON jobs (finished_at)
    WHERE status = 'succeeded' AND workflow_id IS NULL;
