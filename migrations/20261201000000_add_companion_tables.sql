-- Companion Client tables for umamoe-companion.
-- Note: Heavy turn-by-turn logs and race replays offload to private Cloudflare R2 buckets;
-- Postgres stores structured metadata, summaries, sync preferences, and rollups.

CREATE TABLE IF NOT EXISTS companion_sync_prefs (
    account_id VARCHAR(255) PRIMARY KEY,
    sync_support_roster BOOLEAN NOT NULL DEFAULT TRUE,
    sync_cm_results BOOLEAN NOT NULL DEFAULT TRUE,
    sync_achievements BOOLEAN NOT NULL DEFAULT TRUE,
    sync_gacha_pulls BOOLEAN NOT NULL DEFAULT TRUE,
    sync_training_runs BOOLEAN NOT NULL DEFAULT TRUE,
    sync_replays BOOLEAN NOT NULL DEFAULT TRUE,
    sync_profile_live BOOLEAN NOT NULL DEFAULT TRUE,
    allow_anon_aggregates BOOLEAN NOT NULL DEFAULT TRUE,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS trainer_support_roster (
    account_id VARCHAR(255) NOT NULL,
    support_card_id INT NOT NULL,
    limit_break SMALLINT NOT NULL DEFAULT 0,
    level SMALLINT NOT NULL DEFAULT 1,
    experience INT NOT NULL DEFAULT 0,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (account_id, support_card_id)
);

CREATE TABLE IF NOT EXISTS trainer_cm_results (
    account_id VARCHAR(255) NOT NULL,
    cm_id INT NOT NULL,
    round_no SMALLINT NOT NULL,
    league VARCHAR(32) NOT NULL DEFAULT 'graded',
    group_id VARCHAR(16),
    wins SMALLINT NOT NULL DEFAULT 0,
    losses SMALLINT NOT NULL DEFAULT 0,
    final_rank SMALLINT,
    team_json JSONB NOT NULL DEFAULT '[]'::jsonb,
    recorded_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (account_id, cm_id, round_no)
);

CREATE INDEX IF NOT EXISTS idx_trainer_cm_results_cm_id
    ON trainer_cm_results (cm_id, league, final_rank);

CREATE TABLE IF NOT EXISTS trainer_achievements (
    account_id VARCHAR(255) NOT NULL,
    kind VARCHAR(32) NOT NULL CHECK (kind IN ('title', 'trophy', 'achievement')),
    item_id INT NOT NULL,
    meta_json JSONB NOT NULL DEFAULT '{}'::jsonb,
    unlocked_at TIMESTAMPTZ,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (account_id, kind, item_id)
);

CREATE TABLE IF NOT EXISTS trainer_gacha_pulls (
    account_id VARCHAR(255) NOT NULL,
    pull_uid VARCHAR(128) NOT NULL,
    banner_id INT NOT NULL,
    gacha_type VARCHAR(32) NOT NULL DEFAULT 'character',
    rarity SMALLINT NOT NULL,
    item_id INT NOT NULL,
    is_pickup BOOLEAN NOT NULL DEFAULT FALSE,
    is_free BOOLEAN NOT NULL DEFAULT FALSE,
    pity_count INT,
    pulled_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (account_id, pull_uid)
);

CREATE INDEX IF NOT EXISTS idx_trainer_gacha_pulls_account_time
    ON trainer_gacha_pulls (account_id, pulled_at DESC);

CREATE INDEX IF NOT EXISTS idx_trainer_gacha_pulls_banner
    ON trainer_gacha_pulls (account_id, banner_id);

CREATE TABLE IF NOT EXISTS training_runs (
    run_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    account_id VARCHAR(255) NOT NULL,
    trained_chara_id BIGINT,
    card_id INT,
    scenario_id INT NOT NULL,
    run_mode VARCHAR(16) NOT NULL CHECK (run_mode IN ('manual', 'independent')),
    has_turn_log BOOLEAN NOT NULL DEFAULT FALSE,
    r2_key TEXT,
    r2_archived_key TEXT,
    r2_size_bytes BIGINT,
    rank_score BIGINT,
    luck_score DOUBLE PRECISION,
    final_stats JSONB NOT NULL DEFAULT '{}'::jsonb,
    deck JSONB NOT NULL DEFAULT '[]'::jsonb,
    parents JSONB NOT NULL DEFAULT '[]'::jsonb,
    sparks JSONB NOT NULL DEFAULT '{}'::jsonb,
    summary_metrics JSONB NOT NULL DEFAULT '{}'::jsonb,
    share_id VARCHAR(32) UNIQUE,
    visibility VARCHAR(16) NOT NULL DEFAULT 'private' CHECK (visibility IN ('private', 'unlisted', 'public')),
    share_scope VARCHAR(16) NOT NULL DEFAULT 'summary_only' CHECK (share_scope IN ('summary_only', 'full_replay')),
    redact_trainer BOOLEAN NOT NULL DEFAULT FALSE,
    started_at TIMESTAMPTZ,
    completed_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT chk_training_runs_mode_integrity CHECK (
        (run_mode = 'manual' AND has_turn_log = TRUE AND r2_key IS NOT NULL)
        OR
        (run_mode = 'independent' AND has_turn_log = FALSE AND r2_key IS NULL AND r2_archived_key IS NULL AND share_scope = 'summary_only')
    )
);

CREATE INDEX IF NOT EXISTS idx_training_runs_account_created
    ON training_runs (account_id, created_at DESC);

CREATE INDEX IF NOT EXISTS idx_training_runs_compaction
    ON training_runs (created_at, account_id)
    WHERE run_mode = 'manual'
      AND has_turn_log = TRUE
      AND r2_key IS NOT NULL
      AND r2_archived_key IS NULL;

CREATE INDEX IF NOT EXISTS idx_training_runs_share_id
    ON training_runs (share_id)
    WHERE share_id IS NOT NULL;

CREATE TABLE IF NOT EXISTS race_replays (
    replay_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    account_id VARCHAR(255) NOT NULL,
    race_kind VARCHAR(32) NOT NULL DEFAULT 'cm',
    race_id BIGINT,
    cm_id INT,
    r2_key TEXT NOT NULL,
    r2_size_bytes BIGINT,
    summary JSONB NOT NULL DEFAULT '{}'::jsonb,
    share_id VARCHAR(32) UNIQUE,
    visibility VARCHAR(16) NOT NULL DEFAULT 'private' CHECK (visibility IN ('private', 'unlisted', 'public')),
    redact_trainer BOOLEAN NOT NULL DEFAULT FALSE,
    recorded_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_race_replays_account_recorded
    ON race_replays (account_id, recorded_at DESC);

CREATE INDEX IF NOT EXISTS idx_race_replays_share_id
    ON race_replays (share_id)
    WHERE share_id IS NOT NULL;

CREATE TABLE IF NOT EXISTS trainer_run_analytics_rollup (
    account_id VARCHAR(255) NOT NULL,
    scenario_id INT NOT NULL,
    run_mode VARCHAR(16) NOT NULL CHECK (run_mode IN ('manual', 'independent')),
    run_count BIGINT NOT NULL DEFAULT 0,
    best_rank_score BIGINT NOT NULL DEFAULT 0,
    rank_score_sum BIGINT NOT NULL DEFAULT 0,
    total_sparks_3star BIGINT NOT NULL DEFAULT 0,
    luck_score_sum DOUBLE PRECISION NOT NULL DEFAULT 0,
    luck_score_count BIGINT NOT NULL DEFAULT 0,
    last_run_at TIMESTAMPTZ,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (account_id, scenario_id, run_mode)
);

CREATE TABLE IF NOT EXISTS automation_attestations (
    account_hash CHAR(64) PRIMARY KEY,
    policy_version VARCHAR(32) NOT NULL,
    accepted_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
