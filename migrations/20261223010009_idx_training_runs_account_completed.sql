-- no-transaction

CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_training_runs_account_completed
    ON training_runs (account_id, region, completed_at DESC)
    WHERE status = 'completed';
