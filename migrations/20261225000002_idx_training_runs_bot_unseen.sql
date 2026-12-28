-- no-transaction

CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_training_runs_bot_unseen
    ON training_runs (account_id, trained_chara_id)
    WHERE bot_verification = 'unseen';
