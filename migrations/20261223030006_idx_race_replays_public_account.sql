-- no-transaction

CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_race_replays_public_account
    ON race_replays (account_id, recorded_at DESC, replay_id)
    WHERE visibility = 'public' AND NOT redact_trainer;
