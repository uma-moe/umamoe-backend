-- Keep derived owner results separate from the summary copied to shared replays.
ALTER TABLE race_replays
    ADD COLUMN IF NOT EXISTS owner_overview JSONB,
    ADD COLUMN IF NOT EXISTS overview_due TIMESTAMPTZ NOT NULL DEFAULT '-infinity';

CREATE INDEX IF NOT EXISTS idx_race_replays_pending_overview
    ON race_replays (overview_due, recorded_at DESC, replay_id)
    WHERE owner_overview IS NULL;
