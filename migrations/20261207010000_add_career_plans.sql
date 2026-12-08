-- User-authored career plans: one trainee, one scenario, one style, one player-chosen name.
-- A plan carries no goal (pre-career contract D1). Targets, deck and parents are rows and
-- columns, not JSON blobs, so they can be filtered and counted the way the site needs.

CREATE TABLE IF NOT EXISTS career_plans (
    plan_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    account_id VARCHAR(255) NOT NULL,
    user_id_owner UUID,
    name TEXT NOT NULL DEFAULT 'default',
    card_id INT NOT NULL,
    scenario_id INT NOT NULL,
    style VARCHAR(16) NOT NULL,
    speed INT NOT NULL DEFAULT 0,
    stamina INT NOT NULL DEFAULT 0,
    power INT NOT NULL DEFAULT 0,
    guts INT NOT NULL DEFAULT 0,
    wiz INT NOT NULL DEFAULT 0,
    skills_needed INT[] NOT NULL DEFAULT '{}',
    skills_nice INT[] NOT NULL DEFAULT '{}',
    skills_avoid INT[] NOT NULL DEFAULT '{}',
    parent_blue INT[] NOT NULL DEFAULT '{}',
    parent_pink INT[] NOT NULL DEFAULT '{}',
    parent_white INT[] NOT NULL DEFAULT '{}',
    parent_note TEXT,
    note TEXT,
    visibility VARCHAR(16) NOT NULL DEFAULT 'private'
        CHECK (visibility IN ('private', 'unlisted', 'public')),
    share_id VARCHAR(32) UNIQUE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (account_id, card_id, scenario_id, style, name)
);

CREATE INDEX IF NOT EXISTS idx_career_plans_lookup
    ON career_plans (card_id, scenario_id, style, visibility);

CREATE INDEX IF NOT EXISTS idx_career_plans_account
    ON career_plans (account_id, updated_at DESC);

CREATE INDEX IF NOT EXISTS idx_career_plans_share
    ON career_plans (share_id) WHERE share_id IS NOT NULL;

CREATE INDEX IF NOT EXISTS idx_career_plans_parent_pink
    ON career_plans USING GIN (parent_pink);

CREATE INDEX IF NOT EXISTS idx_career_plans_skills_needed
    ON career_plans USING GIN (skills_needed);

-- One row per deck slot. The picks are the game's support card ids, the first being the slot's
-- own pick; the rest are substitutes, so the column is an array and not a sixth table.
CREATE TABLE IF NOT EXISTS career_plan_deck_slots (
    plan_id UUID NOT NULL REFERENCES career_plans (plan_id) ON DELETE CASCADE,
    position SMALLINT NOT NULL,
    role TEXT NOT NULL,
    kind TEXT NOT NULL,
    support_card_ids INT[] NOT NULL DEFAULT '{}',
    PRIMARY KEY (plan_id, position)
);
