-- no-transaction

CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_trainer_loh_results_region_updated
    ON trainer_loh_results (region, updated_at DESC, heroes_id DESC, account_id);
