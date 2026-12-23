-- no-transaction

CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_race_replays_cm_slot
    ON race_replays (account_id, cm_id, round_no, recorded_at, replay_id)
    WHERE race_kind IN ('cm', 'champions_meeting')
      AND cm_id IS NOT NULL
      AND cm_id > 0;
