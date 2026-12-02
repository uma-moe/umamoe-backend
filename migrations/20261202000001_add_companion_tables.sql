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
    sync_loh_results BOOLEAN NOT NULL DEFAULT TRUE,
    sync_events BOOLEAN NOT NULL DEFAULT TRUE,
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

-- League of Heroes (LoH) season & past results per trainer
CREATE TABLE IF NOT EXISTS trainer_loh_results (
    account_id VARCHAR(255) NOT NULL,
    heroes_id INT NOT NULL,
    region VARCHAR(16) NOT NULL DEFAULT 'global',
    stage SMALLINT,
    stage_step SMALLINT,
    league_rank INT,
    league_score INT NOT NULL DEFAULT 0,
    ranking INT,
    perfect_league_score INT,
    is_finalist BOOLEAN NOT NULL DEFAULT FALSE,
    hero_gauge INT,
    hero_skill_id INT,
    honor_chara_id INT,
    team_name VARCHAR(255),
    own_team_json JSONB NOT NULL DEFAULT '{}'::jsonb,
    final_info_json JSONB NOT NULL DEFAULT '{}'::jsonb,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (account_id, heroes_id)
);

-- League of Heroes per-character placement & race history
CREATE TABLE IF NOT EXISTS trainer_loh_chara_stats (
    account_id VARCHAR(255) NOT NULL,
    heroes_id INT NOT NULL,
    trained_chara_id BIGINT NOT NULL,
    card_id INT,
    running_style SMALLINT,
    rank_count_1 INT NOT NULL DEFAULT 0,
    rank_count_2 INT NOT NULL DEFAULT 0,
    rank_count_3 INT NOT NULL DEFAULT 0,
    rank_count_unplaced INT NOT NULL DEFAULT 0,
    race_history_json JSONB NOT NULL DEFAULT '[]'::jsonb,
    trained_chara_json JSONB NOT NULL DEFAULT '{}'::jsonb,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (account_id, heroes_id, trained_chara_id)
);

-- Crowdsourced League of Heroes cutoff borders (hourly buckets)
CREATE TABLE IF NOT EXISTS loh_ranking_borders (
    region VARCHAR(16) NOT NULL DEFAULT 'global',
    heroes_id INT NOT NULL,
    ranking_range_id INT NOT NULL,
    observed_bucket TIMESTAMPTZ NOT NULL,
    league_score INT NOT NULL,
    sample_count INT NOT NULL DEFAULT 1,
    observed_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (region, heroes_id, ranking_range_id, observed_bucket)
);

-- Crowdsourced League of Heroes Top-96 / leaderboard entries
CREATE TABLE IF NOT EXISTS loh_ranking_entries (
    region VARCHAR(16) NOT NULL DEFAULT 'global',
    heroes_id INT NOT NULL,
    viewer_id BIGINT NOT NULL,
    snapshot_id BIGINT NOT NULL DEFAULT 0,
    rank INT NOT NULL,
    league_score INT NOT NULL,
    team_name VARCHAR(255),
    leader_chara_id INT,
    leader_chara_dress_id INT,
    team_member_array JSONB NOT NULL DEFAULT '[]'::jsonb,
    honor_data JSONB NOT NULL DEFAULT '{}'::jsonb,
    inspected_charas_json JSONB NOT NULL DEFAULT '[]'::jsonb,
    observed_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (region, heroes_id, viewer_id, snapshot_id)
);

CREATE INDEX IF NOT EXISTS idx_loh_ranking_entries_rank
    ON loh_ranking_entries (region, heroes_id, rank ASC);

-- Crowdsourced Team Trials (Team Stadium) cutoffs & active player volume estimates
CREATE TABLE IF NOT EXISTS tt_cutoff_snapshots (
    region VARCHAR(16) NOT NULL DEFAULT 'global',
    term_id INT NOT NULL,
    team_class SMALLINT NOT NULL CHECK (team_class BETWEEN 1 AND 6),
    observed_bucket TIMESTAMPTZ NOT NULL,
    promotion_rank INT NOT NULL DEFAULT 0,
    keep_rank INT NOT NULL DEFAULT 0,
    demotion_rank INT NOT NULL DEFAULT 0,
    promotion_point INT NOT NULL DEFAULT 0,
    keep_point INT NOT NULL DEFAULT 0,
    demotion_point INT NOT NULL DEFAULT 0,
    max_observed_rank INT NOT NULL DEFAULT 0,
    estimated_class_players BIGINT,
    sample_count INT NOT NULL DEFAULT 1,
    observed_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (region, term_id, team_class, observed_bucket)
);

CREATE INDEX IF NOT EXISTS idx_tt_cutoff_snapshots_term
    ON tt_cutoff_snapshots (region, term_id DESC, team_class ASC, observed_bucket DESC);

-- Deepened Champions Meeting per-character statistics
CREATE TABLE IF NOT EXISTS trainer_cm_chara_stats (
    account_id VARCHAR(255) NOT NULL,
    cm_id INT NOT NULL,
    trained_chara_id BIGINT NOT NULL,
    card_id INT,
    race_count INT NOT NULL DEFAULT 0,
    win_count INT NOT NULL DEFAULT 0,
    second_count INT NOT NULL DEFAULT 0,
    third_count INT NOT NULL DEFAULT 0,
    history_json JSONB NOT NULL DEFAULT '[]'::jsonb,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (account_id, cm_id, trained_chara_id)
);

-- Extensible multi-event storage (Training Challenge, Team Building, Masters Challenge, Racing Carnival, Story, Raid, Factor, Legend)
CREATE TABLE IF NOT EXISTS trainer_event_records (
    account_id VARCHAR(255) NOT NULL,
    event_type VARCHAR(32) NOT NULL CHECK (event_type IN (
        'training_challenge',
        'team_building',
        'ultimate_race',
        'challenge_match',
        'story_event',
        'collect_raid',
        'factor_research',
        'legend_race'
    )),
    event_id INT NOT NULL,
    score BIGINT,
    rank INT,
    win_count INT,
    clear_count INT,
    details_json JSONB NOT NULL DEFAULT '{}'::jsonb,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (account_id, event_type, event_id)
);

CREATE TABLE IF NOT EXISTS event_ranking_snapshots (
    region VARCHAR(16) NOT NULL DEFAULT 'global',
    event_type VARCHAR(32) NOT NULL,
    event_id INT NOT NULL,
    board_key VARCHAR(64) NOT NULL DEFAULT 'overall',
    viewer_id BIGINT NOT NULL,
    rank INT NOT NULL,
    score BIGINT NOT NULL DEFAULT 0,
    payload_json JSONB NOT NULL DEFAULT '{}'::jsonb,
    observed_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (region, event_type, event_id, board_key, viewer_id)
);

CREATE INDEX IF NOT EXISTS idx_event_ranking_snapshots_rank
    ON event_ranking_snapshots (region, event_type, event_id, board_key, rank ASC);
