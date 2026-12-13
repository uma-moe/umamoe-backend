ALTER TABLE career_plans
    ADD COLUMN IF NOT EXISTS parent_green INT[] NOT NULL DEFAULT '{}';
