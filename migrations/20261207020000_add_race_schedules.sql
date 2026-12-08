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
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (account_id, name)
);

CREATE INDEX IF NOT EXISTS idx_race_schedules_account
    ON race_schedules (account_id, updated_at DESC);

CREATE INDEX IF NOT EXISTS idx_race_schedules_share
    ON race_schedules (share_id) WHERE share_id IS NOT NULL;

-- One row per scheduled race. `(year, program_id)` is the identity the game reserves (contract D3);
-- month and half are the turn the catalog schedules it at, name and grade are the label.
CREATE TABLE IF NOT EXISTS race_schedule_entries (
    schedule_id UUID NOT NULL REFERENCES race_schedules (schedule_id) ON DELETE CASCADE,
    year SMALLINT NOT NULL CHECK (year BETWEEN 1 AND 4),
    program_id INT NOT NULL,
    month SMALLINT NOT NULL CHECK (month BETWEEN 1 AND 12),
    half SMALLINT NOT NULL CHECK (half BETWEEN 1 AND 2),
    name TEXT NOT NULL,
    grade TEXT NOT NULL,
    PRIMARY KEY (schedule_id, year, program_id)
);

CREATE INDEX IF NOT EXISTS idx_race_schedule_entries_when
    ON race_schedule_entries (month, half);
