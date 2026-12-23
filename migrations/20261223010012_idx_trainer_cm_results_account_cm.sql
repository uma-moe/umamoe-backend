-- no-transaction

CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_trainer_cm_results_account_cm
    ON trainer_cm_results (account_id, cm_id DESC, round_no ASC);
