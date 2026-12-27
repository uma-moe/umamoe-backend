-- no-transaction

CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_training_runs_unverified
    ON training_runs (created_at)
    WHERE NOT signed OR fan_check IS DISTINCT FROM 'counted';
