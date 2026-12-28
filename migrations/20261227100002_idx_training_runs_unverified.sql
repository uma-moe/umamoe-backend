-- no-transaction

CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_training_runs_unverified
    ON training_runs (created_at)
    WHERE NOT signed OR log_verdict = 'failed' OR bot_verification = 'mismatch';
