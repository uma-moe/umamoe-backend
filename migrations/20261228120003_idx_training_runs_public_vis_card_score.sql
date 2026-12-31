-- no-transaction

CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_training_runs_public_vis_card_score
    ON training_runs (region, run_mode, card_id, rank_score DESC, completed_at DESC, run_id)
    INCLUDE (account_id, scenario_id, redact_trainer)
    WHERE status = 'completed' AND visibility = 'public' AND card_id > 0 AND rank_score > 0;
