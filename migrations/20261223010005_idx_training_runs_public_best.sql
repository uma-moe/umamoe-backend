-- no-transaction

CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_training_runs_public_best
    ON training_runs (region, run_mode, scenario_id, rank_score DESC, completed_at ASC)
    WHERE status = 'completed' AND visibility = 'public' AND share_id IS NOT NULL AND rank_score > 0;
