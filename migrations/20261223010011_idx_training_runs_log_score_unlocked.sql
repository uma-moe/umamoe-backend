-- no-transaction

CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_training_runs_log_score_unlocked
    ON training_runs (scenario_id, run_id)
    WHERE status = 'completed' AND rank_score > 0 AND scenario_id > 0 AND log_score_locked_at IS NULL;
