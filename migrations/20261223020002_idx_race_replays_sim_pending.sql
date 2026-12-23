-- no-transaction

CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_race_replays_sim_pending
    ON race_replays (overview_due, recorded_at DESC, replay_id)
    WHERE sim_status = 'pending' OR owner_overview IS NULL;
