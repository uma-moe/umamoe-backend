-- no-transaction

CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_training_runs_public_vis_card_recent
    ON training_runs (region, run_mode, card_id, completed_at DESC, run_id)
    WHERE status = 'completed' AND visibility = 'public' AND card_id > 0;
