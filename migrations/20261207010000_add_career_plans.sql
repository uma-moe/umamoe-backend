-- User-authored career plans: one trainee, one scenario, one style, one player-chosen name.
-- A plan carries no goal (pre-career contract D1). Targets, skills and parents are columns,
-- ids only; labels come from the frontend catalog. region is the server the plan is for, since
-- JP has cards and races Global does not yet.

CREATE TABLE IF NOT EXISTS career_plans (
    plan_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    account_id VARCHAR(255) NOT NULL,
    region VARCHAR(16) NOT NULL DEFAULT 'global' CHECK (region IN ('global', 'jp')),
    user_id_owner UUID,
    name TEXT NOT NULL DEFAULT 'default',
    card_id INT NOT NULL,
    scenario_id INT NOT NULL,
    style VARCHAR(16) NOT NULL,
    min_speed INT NOT NULL DEFAULT 0,
    min_stamina INT NOT NULL DEFAULT 0,
    min_power INT NOT NULL DEFAULT 0,
    min_guts INT NOT NULL DEFAULT 0,
    min_wiz INT NOT NULL DEFAULT 0,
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
    UNIQUE (account_id, region, card_id, scenario_id, style, name)
);

CREATE INDEX IF NOT EXISTS idx_career_plans_lookup
    ON career_plans (region, card_id, scenario_id, style, visibility);

CREATE INDEX IF NOT EXISTS idx_career_plans_account
    ON career_plans (account_id, updated_at DESC);

-- One row per deck slot (a deck has six). role and kind are small enums, see
-- `SlotRole` and `SlotKind` in src/models/career_plan.rs. The picks are the game's support
-- card ids, the first being the slot's own pick and the rest substitutes.
CREATE TABLE IF NOT EXISTS career_plan_deck_slots (
    plan_id UUID NOT NULL REFERENCES career_plans (plan_id) ON DELETE CASCADE,
    position SMALLINT NOT NULL,
    role SMALLINT NOT NULL,
    kind SMALLINT,
    support_card_ids INT[] NOT NULL DEFAULT '{}',
    why TEXT,
    PRIMARY KEY (plan_id, position)
);
