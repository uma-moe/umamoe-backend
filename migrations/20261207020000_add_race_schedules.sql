-- Player-authored race schedules (the in-career Agenda), reusable across plans and runs.
-- card_id, scenario_id and style are an optional scope that filters the picker list only.

CREATE TABLE IF NOT EXISTS race_schedules (
    schedule_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    account_id VARCHAR(255) NOT NULL,
    user_id_owner UUID,
    name TEXT NOT NULL,
    card_id INT,
    scenario_id INT,
    style VARCHAR(16),
    note TEXT,
    visibility VARCHAR(16) NOT NULL DEFAULT 'private'
        CHECK (visibility IN ('private', 'unlisted', 'public')),
    share_id VARCHAR(32) UNIQUE,
    -- One int per race, `program_id * 10 + year` (year 1-4, the game's reservation identity,
    -- contract D3), in the order the player authored them. Labels and turns come from the
    -- frontend's race catalog; see `pack_race` in src/models/race_schedule.rs.
    races INT[] NOT NULL DEFAULT '{}',
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (account_id, name)
);

CREATE INDEX IF NOT EXISTS idx_race_schedules_account
    ON race_schedules (account_id, updated_at DESC);

CREATE INDEX IF NOT EXISTS idx_race_schedules_share
    ON race_schedules (share_id) WHERE share_id IS NOT NULL;
