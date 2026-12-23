-- no-transaction

CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_trainer_achievements_kind_item_account
    ON trainer_achievements (kind, item_id, account_id)
    WHERE item_id > 0;
