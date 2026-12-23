-- no-transaction

CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_training_runs_public_card
    ON training_runs (region, run_mode, card_id, scenario_id, rank_score DESC)
    WHERE status = 'completed' AND visibility = 'public' AND share_id IS NOT NULL AND card_id > 0;
