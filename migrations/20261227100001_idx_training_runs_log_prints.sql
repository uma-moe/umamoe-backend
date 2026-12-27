-- no-transaction

CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_training_runs_log_prints
    ON training_runs USING GIN (log_prints)
    WHERE log_prints IS NOT NULL;
