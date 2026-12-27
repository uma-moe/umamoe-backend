-- no-transaction

CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_race_replays_room
    ON race_replays (race_room)
    WHERE race_room IS NOT NULL;
