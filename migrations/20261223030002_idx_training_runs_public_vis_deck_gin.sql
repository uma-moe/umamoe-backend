-- no-transaction

CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_training_runs_public_vis_deck_gin
    ON training_runs USING GIN (deck_card_ids)
    WHERE status = 'completed' AND visibility = 'public';
