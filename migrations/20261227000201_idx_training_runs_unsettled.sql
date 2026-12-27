-- no-transaction

CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_training_runs_unsettled
    ON training_runs (account_id, received_at)
    WHERE fan_check IS NULL AND received_at IS NOT NULL;
