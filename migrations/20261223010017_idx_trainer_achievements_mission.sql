-- no-transaction

CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_trainer_achievements_mission
    ON trainer_achievements (item_id, account_id)
    WHERE kind = 'achievement' AND meta_json->>'category' = 'mission' AND item_id > 0;
