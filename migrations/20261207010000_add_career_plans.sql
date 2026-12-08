-- User-authored career plans: one trainee, one scenario, one style, one player-chosen name.
-- A plan carries no goal (pre-career contract D1).

CREATE TABLE IF NOT EXISTS career_plans (
    plan_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    account_id VARCHAR(255) NOT NULL,
    user_id_owner UUID,
    name TEXT NOT NULL DEFAULT 'default',
    card_id INT NOT NULL,
    scenario_id INT NOT NULL,
    style VARCHAR(16) NOT NULL,
    targets JSONB NOT NULL DEFAULT '{}'::jsonb,
    deck JSONB NOT NULL DEFAULT '[]'::jsonb,
    parents JSONB NOT NULL DEFAULT '[]'::jsonb,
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
