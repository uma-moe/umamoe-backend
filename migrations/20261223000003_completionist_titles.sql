-- The primary key starts with account_id. The Completionists board starts with earned title IDs.
CREATE INDEX IF NOT EXISTS idx_trainer_achievements_title_owner
    ON trainer_achievements (item_id, account_id) WHERE kind = 'title';
