-- forgeflow:no-transaction
-- 0010: finds succeeded workflows past their retention (Phase 12). Deleting
-- a workflow deletes its jobs, their dependencies and step records (ON
-- DELETE CASCADE, 0006/0007). Same notes on CONCURRENTLY as 0009.
CREATE INDEX CONCURRENTLY IF NOT EXISTS workflows_succeeded_finished_idx
    ON workflows (finished_at)
    WHERE status = 'succeeded';
