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

-- The skills a plan wants, in the three buckets the editor and the SP price use.
CREATE TABLE IF NOT EXISTS career_plan_skills (
    plan_id UUID NOT NULL REFERENCES career_plans (plan_id) ON DELETE CASCADE,
    bucket TEXT NOT NULL CHECK (bucket IN ('needed', 'nice', 'avoid')),
    skill_id INT NOT NULL,
    PRIMARY KEY (plan_id, bucket, skill_id)
);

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

-- Parent targets are the game's factor ids, per spark colour (contract D8). Criteria rather than
-- veteran references, so a shared plan still means something to the trainer who reads it.
CREATE TABLE IF NOT EXISTS career_plan_parents (
    plan_id UUID NOT NULL REFERENCES career_plans (plan_id) ON DELETE CASCADE,
    kind TEXT NOT NULL CHECK (kind IN ('blue', 'pink', 'white')),
    factor_id INT NOT NULL,
    PRIMARY KEY (plan_id, kind, factor_id)
);
