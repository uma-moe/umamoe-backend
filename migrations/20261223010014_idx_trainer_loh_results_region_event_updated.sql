-- no-transaction

CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_trainer_loh_results_region_event_updated
    ON trainer_loh_results (region, heroes_id, updated_at DESC, account_id);
