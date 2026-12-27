-- 0003: job priority for the scheduling engine (Phase 4).

-- 0 = lowest, 9 = most urgent. Deliberately a small fixed range: the aging
-- scheduler's claim query probes each level once (see storage/execution.go),
-- so its cost grows with the number of levels, not with queue depth.
--
-- ADD COLUMN with a constant DEFAULT is instant on PostgreSQL 11+: existing
-- rows are not rewritten; the default is stored once in the catalog and
-- filled in when old rows are read.
ALTER TABLE jobs
    ADD COLUMN priority smallint NOT NULL DEFAULT 5
    CHECK (priority BETWEEN 0 AND 9);

-- Serves both priority-ordered policies:
--   priority: ORDER BY priority DESC, created_at, id          (walk from the start)
--   aging:    WHERE priority = p ORDER BY created_at, id      (one probe per level)
--
-- Partial (WHERE status = 'pending'): only queued jobs are indexed. Finished
-- jobs, which grow without bound, never enter this index, so it stays small
-- and hot in memory.
--
-- Note: plain CREATE INDEX blocks writes to the table while it builds. On a
-- large production table you would use CREATE INDEX CONCURRENTLY, which
-- cannot run inside a transaction and so cannot run inside this migration
-- runner as written. Fine for now; revisit in Phase 12.
CREATE INDEX jobs_pending_priority_idx
    ON jobs (priority DESC, created_at, id)
    WHERE status = 'pending';
