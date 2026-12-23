-- no-transaction

CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_training_runs_log_score_candidates
    ON training_runs (scenario_id, rank_score)
    WHERE status = 'completed' AND rank_score > 0 AND scenario_id > 0;
