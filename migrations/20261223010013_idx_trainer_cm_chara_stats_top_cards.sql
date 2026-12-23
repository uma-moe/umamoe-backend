-- no-transaction

CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_trainer_cm_chara_stats_top_cards
    ON trainer_cm_chara_stats (account_id, cm_id, win_count DESC, trained_chara_id);
