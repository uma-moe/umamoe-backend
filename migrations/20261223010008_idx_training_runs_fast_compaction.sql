-- no-transaction

CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_training_runs_fast_compaction
    ON training_runs (compaction_due, completed_at, run_id)
    WHERE run_mode = 'manual' AND status = 'completed' AND has_turn_log = TRUE AND compaction_due IS NOT NULL;
