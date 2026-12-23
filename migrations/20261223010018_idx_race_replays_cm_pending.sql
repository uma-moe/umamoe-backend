-- no-transaction

CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_race_replays_cm_pending
    ON race_replays (updated_at, account_id, replay_id)
    WHERE race_kind IN ('cm', 'champions_meeting');
