-- no-transaction

CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_training_runs_public_recent
    ON training_runs (region, run_mode, completed_at DESC, run_id)
    WHERE status = 'completed' AND visibility = 'public' AND share_id IS NOT NULL;
