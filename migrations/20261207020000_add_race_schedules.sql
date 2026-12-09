CREATE TABLE IF NOT EXISTS race_schedules (
    schedule_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    account_id VARCHAR(255) NOT NULL,
    region VARCHAR(16) NOT NULL DEFAULT 'global' CHECK (region IN ('global', 'jp')),
    user_id_owner UUID,
    name TEXT NOT NULL,
    card_id INT,
    scenario_id INT,
    style VARCHAR(16),
    note TEXT,
    visibility VARCHAR(16) NOT NULL DEFAULT 'private'
        CHECK (visibility IN ('private', 'unlisted', 'public')),
    share_id VARCHAR(32) UNIQUE,
    races INT[] NOT NULL DEFAULT '{}',
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (account_id, region, name)
);

CREATE INDEX IF NOT EXISTS idx_race_schedules_account
    ON race_schedules (account_id, region, updated_at DESC);
