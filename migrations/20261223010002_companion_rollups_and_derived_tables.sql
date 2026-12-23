-- Precomputed per-account rollups, derived run analytics, economy tables, and precomputed leaderboards.

-- Ensure community_stat_snapshots exists in backend-managed schemas as well
CREATE TABLE IF NOT EXISTS community_stat_snapshots (
    name TEXT PRIMARY KEY,
    refreshed_at TIMESTAMPTZ NOT NULL,
    payload JSONB NOT NULL
);

-- 1. Per-account award & completionist rollup
CREATE TABLE IF NOT EXISTS trainer_award_summary (
    account_id VARCHAR(255) PRIMARY KEY,
    title_count INT NOT NULL DEFAULT 0,
    trophy_count INT NOT NULL DEFAULT 0,
    mission_completed_count INT NOT NULL DEFAULT 0,
    completionist_count INT NOT NULL DEFAULT 0,
    completionist_trainee_ids INT[] NOT NULL DEFAULT '{}',
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
) WITH (
    fillfactor = 85,
    autovacuum_vacuum_scale_factor = 0.02,
    autovacuum_vacuum_threshold = 200
);

CREATE INDEX IF NOT EXISTS idx_trainer_award_summary_total
    ON trainer_award_summary ((title_count + trophy_count) DESC, account_id);

CREATE INDEX IF NOT EXISTS idx_trainer_award_summary_titles
    ON trainer_award_summary (title_count DESC, account_id)
    WHERE title_count > 0;

CREATE INDEX IF NOT EXISTS idx_trainer_award_summary_trophies
    ON trainer_award_summary (trophy_count DESC, account_id)
    WHERE trophy_count > 0;

CREATE INDEX IF NOT EXISTS idx_trainer_award_summary_completionists
    ON trainer_award_summary (completionist_count DESC, account_id)
    WHERE completionist_count > 0;

WITH completionist_titles (item_id, trainee_id) AS (
    VALUES
        (101505, 1001), (101605, 1002), (101705, 1003), (101805, 1004), (101905, 1005),
        (102005, 1006), (102105, 1007), (102205, 1008), (102305, 1009), (102405, 1010),
        (102505, 1011), (102605, 1012), (102705, 1013), (102805, 1014), (102905, 1015),
        (103005, 1017), (103105, 1018), (103205, 1020), (103305, 1024), (103405, 1027),
        (103505, 1030), (103605, 1032), (103705, 1035), (103805, 1040), (103905, 1041),
        (104005, 1045), (104105, 1052), (104205, 1056), (104305, 1060), (104405, 1061),
        (104505, 1026), (104605, 1023), (104705, 1038), (104805, 1050), (104905, 1046),
        (105005, 1016), (105105, 1058), (105205, 1037), (105305, 1028), (105405, 1019),
        (105505, 1039), (105605, 1025), (105705, 1048), (105805, 1059), (105905, 1022),
        (106005, 1021), (106105, 1069), (106205, 1071), (106305, 1033), (106405, 1068),
        (106505, 1062), (106605, 1067), (106705, 1074), (106805, 1051), (106905, 1072),
        (107005, 1031), (107105, 1064), (107205, 1034), (107305, 1044), (107405, 1036),
        (107505, 1053), (107605, 1098), (107705, 1029), (107805, 1042), (107905, 1087),
        (108005, 1078), (108105, 1049), (108205, 1100), (108305, 1047), (108405, 1099),
        (108505, 1065), (108605, 1043), (108705, 1057), (108805, 1066), (108905, 1085),
        (109005, 1083), (109105, 1076), (109205, 1105), (109305, 1106), (109405, 1084),
        (109505, 1055), (109605, 1104), (109705, 1070), (109805, 1077), (109905, 1093),
        (110005, 1086), (110105, 1107), (110205, 1088), (110305, 1089), (110405, 1091),
        (110505, 1054), (110605, 1108), (110705, 1063), (110805, 1080), (110905, 1109),
        (111005, 1102), (111105, 1082), (111205, 1094), (111305, 1119), (111405, 1120),
        (111505, 1116), (111605, 1110), (111705, 1121), (111805, 1124), (111905, 1111),
        (112005, 1117), (112105, 1079), (112205, 1073), (112305, 1115), (112405, 1131),
        (112505, 1096), (112605, 1127), (112705, 1090), (112805, 1132), (112905, 1133),
        (113005, 1113), (113105, 1097), (113205, 1081), (113305, 1095), (113405, 1092),
        (113505, 1114), (113605, 1135), (113705, 1137), (113805, 1103), (113905, 1129),
        (114005, 1143), (114105, 1130), (114205, 1118), (114305, 1112), (114405, 1136)
), agg AS (
    SELECT
        a.account_id,
        COUNT(*) FILTER (WHERE a.kind = 'title' AND a.item_id > 0)::int AS title_count,
        COUNT(*) FILTER (WHERE a.kind = 'trophy' AND a.item_id > 0)::int AS trophy_count,
        COUNT(*) FILTER (
            WHERE a.kind = 'achievement'
              AND a.item_id > 0
              AND a.meta_json->>'category' = 'mission'
              AND CASE
                  WHEN a.meta_json ? 'completed' THEN a.meta_json->>'completed' = 'true'
                  ELSE NOT (a.meta_json ? 'progress')
              END
        )::int AS mission_completed_count,
        COUNT(DISTINCT ct.trainee_id) FILTER (WHERE a.kind = 'title')::int AS completionist_count,
        COALESCE(
            ARRAY_AGG(DISTINCT ct.trainee_id ORDER BY ct.trainee_id) FILTER (WHERE a.kind = 'title' AND ct.trainee_id IS NOT NULL),
            '{}'
        ) AS completionist_trainee_ids
    FROM trainer_achievements a
    LEFT JOIN completionist_titles ct ON a.kind = 'title' AND ct.item_id = a.item_id
    GROUP BY a.account_id
)
INSERT INTO trainer_award_summary (
    account_id, title_count, trophy_count, mission_completed_count,
    completionist_count, completionist_trainee_ids, updated_at
)
SELECT
    account_id, title_count, trophy_count, mission_completed_count,
    completionist_count, completionist_trainee_ids, NOW()
FROM agg
ON CONFLICT (account_id) DO UPDATE SET
    title_count = EXCLUDED.title_count,
    trophy_count = EXCLUDED.trophy_count,
    mission_completed_count = EXCLUDED.mission_completed_count,
    completionist_count = EXCLUDED.completionist_count,
    completionist_trainee_ids = EXCLUDED.completionist_trainee_ids,
    updated_at = NOW();

-- 2. Per-account gacha banner rollup
CREATE TABLE IF NOT EXISTS trainer_gacha_banner_summary (
    account_id VARCHAR(255) NOT NULL,
    banner_id INT NOT NULL,
    gacha_type VARCHAR(32) NOT NULL DEFAULT 'character',
    total_pulls INT NOT NULL DEFAULT 0,
    rarity_3_pulls INT NOT NULL DEFAULT 0,
    rarity_2_pulls INT NOT NULL DEFAULT 0,
    rarity_1_pulls INT NOT NULL DEFAULT 0,
    pickup_pulls INT NOT NULL DEFAULT 0,
    free_pulls INT NOT NULL DEFAULT 0,
    last_pulled_at TIMESTAMPTZ,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (account_id, banner_id, gacha_type)
) WITH (
    fillfactor = 85,
    autovacuum_vacuum_scale_factor = 0.02,
    autovacuum_vacuum_threshold = 200
);

INSERT INTO trainer_gacha_banner_summary (
    account_id, banner_id, gacha_type,
    total_pulls, rarity_3_pulls, rarity_2_pulls, rarity_1_pulls,
    pickup_pulls, free_pulls, last_pulled_at, updated_at
)
SELECT
    account_id,
    banner_id,
    gacha_type,
    COUNT(*)::int AS total_pulls,
    COUNT(*) FILTER (WHERE rarity = 3)::int AS rarity_3_pulls,
    COUNT(*) FILTER (WHERE rarity = 2)::int AS rarity_2_pulls,
    COUNT(*) FILTER (WHERE rarity = 1)::int AS rarity_1_pulls,
    COUNT(*) FILTER (WHERE is_pickup)::int AS pickup_pulls,
    COUNT(*) FILTER (WHERE is_free)::int AS free_pulls,
    MAX(pulled_at) AS last_pulled_at,
    NOW()
FROM trainer_gacha_pulls
GROUP BY account_id, banner_id, gacha_type
ON CONFLICT (account_id, banner_id, gacha_type) DO UPDATE SET
    total_pulls = EXCLUDED.total_pulls,
    rarity_3_pulls = EXCLUDED.rarity_3_pulls,
    rarity_2_pulls = EXCLUDED.rarity_2_pulls,
    rarity_1_pulls = EXCLUDED.rarity_1_pulls,
    pickup_pulls = EXCLUDED.pickup_pulls,
    free_pulls = EXCLUDED.free_pulls,
    last_pulled_at = EXCLUDED.last_pulled_at,
    updated_at = NOW();

-- 3. Per-account CM event summary (kills live GROUP BY & correlated runner subqueries)
CREATE TABLE IF NOT EXISTS trainer_cm_event_summary (
    account_id VARCHAR(255) NOT NULL,
    cm_id INT NOT NULL,
    region VARCHAR(16) CHECK (region IS NULL OR region IN ('global', 'jp')),
    league VARCHAR(32) NOT NULL DEFAULT 'graded',
    rounds_count SMALLINT NOT NULL DEFAULT 0,
    max_round_no SMALLINT NOT NULL DEFAULT 0,
    total_wins INT NOT NULL DEFAULT 0,
    total_losses INT NOT NULL DEFAULT 0,
    final_rank SMALLINT,
    final_played BOOLEAN NOT NULL DEFAULT FALSE,
    full_entry BOOLEAN NOT NULL DEFAULT FALSE,
    has_non_negative_rounds BOOLEAN NOT NULL DEFAULT TRUE,
    top_card_ids INT[] NOT NULL DEFAULT '{}',
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (account_id, cm_id)
) WITH (
    fillfactor = 85,
    autovacuum_vacuum_scale_factor = 0.02,
    autovacuum_vacuum_threshold = 200
);

CREATE INDEX IF NOT EXISTS idx_trainer_cm_event_summary_region_updated
    ON trainer_cm_event_summary ((COALESCE(region, 'global')), updated_at DESC, cm_id DESC, account_id);

CREATE INDEX IF NOT EXISTS idx_trainer_cm_event_summary_region_cm_updated
    ON trainer_cm_event_summary ((COALESCE(region, 'global')), cm_id, updated_at DESC, account_id);

CREATE INDEX IF NOT EXISTS idx_trainer_cm_event_summary_finalists
    ON trainer_cm_event_summary ((COALESCE(region, 'global')), cm_id, updated_at DESC)
    WHERE final_rank > 0;

INSERT INTO trainer_cm_event_summary (
    account_id, cm_id, region, league, rounds_count, max_round_no,
    total_wins, total_losses, final_rank, final_played, full_entry,
    has_non_negative_rounds, top_card_ids, updated_at
)
SELECT
    r.account_id,
    r.cm_id,
    (array_agg(r.region ORDER BY r.updated_at DESC) FILTER (WHERE r.region IS NOT NULL))[1] AS region,
    COALESCE((array_agg(r.league ORDER BY r.round_no DESC))[1], 'graded') AS league,
    COUNT(*)::smallint AS rounds_count,
    MAX(r.round_no)::smallint AS max_round_no,
    COALESCE(SUM(r.wins), 0)::int AS total_wins,
    COALESCE(SUM(r.losses), 0)::int AS total_losses,
    (array_agg(r.final_rank ORDER BY r.round_no DESC) FILTER (WHERE r.final_rank > 0))[1] AS final_rank,
    BOOL_OR(
        COALESCE(r.final_rank, 0) > 0
        OR (r.round_no = 3 AND (r.wins, r.losses) IN ((1, 0), (0, 1)))
    ) AS final_played,
    (
        BOOL_AND((r.wins >= 0 AND r.losses >= 0) IS TRUE)
        AND COALESCE(SUM(r.wins::int + r.losses) FILTER (WHERE r.round_no = 1), 0) = 40
        AND COALESCE(SUM(r.wins::int + r.losses) FILTER (WHERE r.round_no = 2), 0) = 40
        AND COALESCE(SUM(r.wins::int + r.losses) FILTER (WHERE r.round_no NOT IN (1, 2)), 0) <= 1
    ) AS full_entry,
    BOOL_AND(r.wins >= 0 AND r.losses >= 0) AS has_non_negative_rounds,
    COALESCE(ARRAY(
        SELECT c.card_id
        FROM trainer_cm_chara_stats c
        WHERE c.account_id = r.account_id AND c.cm_id = r.cm_id AND c.card_id > 0
        ORDER BY c.win_count DESC, c.trained_chara_id
        LIMIT 3
    ), '{}') AS top_card_ids,
    MAX(r.updated_at) AS updated_at
FROM trainer_cm_results r
WHERE r.cm_id > 0
GROUP BY r.account_id, r.cm_id
ON CONFLICT (account_id, cm_id) DO UPDATE SET
    region = EXCLUDED.region,
    league = EXCLUDED.league,
    rounds_count = EXCLUDED.rounds_count,
    max_round_no = EXCLUDED.max_round_no,
    total_wins = EXCLUDED.total_wins,
    total_losses = EXCLUDED.total_losses,
    final_rank = EXCLUDED.final_rank,
    final_played = EXCLUDED.final_played,
    full_entry = EXCLUDED.full_entry,
    has_non_negative_rounds = EXCLUDED.has_non_negative_rounds,
    top_card_ids = EXCLUDED.top_card_ids,
    updated_at = EXCLUDED.updated_at;

-- 4. Precomputed per-run derived analytics (rolling luck & race receipts without R2 reads)
CREATE TABLE IF NOT EXISTS training_run_derived (
    run_id UUID PRIMARY KEY REFERENCES training_runs(run_id) ON DELETE CASCADE,
    account_id VARCHAR(255) NOT NULL,
    region VARCHAR(16) NOT NULL DEFAULT 'global' CHECK (region IN ('global', 'jp')),
    scenario_id INT NOT NULL,
    completed_at TIMESTAMPTZ,
    schema_version SMALLINT NOT NULL DEFAULT 1,
    luck_summary JSONB NOT NULL DEFAULT '{}'::jsonb CHECK (octet_length(luck_summary::text) <= 24576),
    race_receipts JSONB NOT NULL DEFAULT '[]'::jsonb CHECK (octet_length(race_receipts::text) <= 16384),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
) WITH (
    fillfactor = 90,
    autovacuum_vacuum_scale_factor = 0.02,
    autovacuum_vacuum_threshold = 500
);

CREATE INDEX IF NOT EXISTS idx_training_run_derived_account
    ON training_run_derived (account_id, region, completed_at DESC);

-- 5. Account economy storage (balances + daily rollups + capture idempotency)
CREATE TABLE IF NOT EXISTS trainer_economy_balances (
    account_id VARCHAR(255) NOT NULL,
    region VARCHAR(16) NOT NULL DEFAULT 'global' CHECK (region IN ('global', 'jp')),
    carats_free BIGINT,
    carats_paid BIGINT,
    monies BIGINT,
    support_points BIGINT,
    friend_points BIGINT,
    club_points BIGINT,
    tp INT,
    max_tp INT,
    tp_max_recovery_time BIGINT,
    rp INT,
    max_rp INT,
    rp_max_recovery_time BIGINT,
    fans BIGINT,
    items_json JSONB NOT NULL DEFAULT '{}'::jsonb CHECK (octet_length(items_json::text) <= 4096),
    observed_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (account_id, region)
) WITH (
    fillfactor = 80,
    autovacuum_vacuum_scale_factor = 0.02,
    autovacuum_vacuum_threshold = 200
);

CREATE TABLE IF NOT EXISTS trainer_economy_daily (
    account_id VARCHAR(255) NOT NULL,
    region VARCHAR(16) NOT NULL DEFAULT 'global' CHECK (region IN ('global', 'jp')),
    day DATE NOT NULL,
    carats_free_in BIGINT NOT NULL DEFAULT 0,
    carats_free_out BIGINT NOT NULL DEFAULT 0,
    carats_paid_in BIGINT NOT NULL DEFAULT 0,
    carats_paid_out BIGINT NOT NULL DEFAULT 0,
    monies_in BIGINT NOT NULL DEFAULT 0,
    monies_out BIGINT NOT NULL DEFAULT 0,
    support_points_in BIGINT NOT NULL DEFAULT 0,
    support_points_out BIGINT NOT NULL DEFAULT 0,
    friend_points_in BIGINT NOT NULL DEFAULT 0,
    friend_points_out BIGINT NOT NULL DEFAULT 0,
    club_points_in BIGINT NOT NULL DEFAULT 0,
    club_points_out BIGINT NOT NULL DEFAULT 0,
    tp_used BIGINT NOT NULL DEFAULT 0,
    tp_recovered BIGINT NOT NULL DEFAULT 0,
    tp_resets INT NOT NULL DEFAULT 0,
    tp_resets_carats INT NOT NULL DEFAULT 0,
    tp_resets_item INT NOT NULL DEFAULT 0,
    rp_used BIGINT NOT NULL DEFAULT 0,
    rp_recovered BIGINT NOT NULL DEFAULT 0,
    rp_resets INT NOT NULL DEFAULT 0,
    rp_resets_carats INT NOT NULL DEFAULT 0,
    rp_resets_item INT NOT NULL DEFAULT 0,
    fans_gained BIGINT NOT NULL DEFAULT 0,
    items_in_json JSONB NOT NULL DEFAULT '{}'::jsonb CHECK (octet_length(items_in_json::text) <= 4096),
    items_out_json JSONB NOT NULL DEFAULT '{}'::jsonb CHECK (octet_length(items_out_json::text) <= 4096),
    carat_deltas_json JSONB NOT NULL DEFAULT '[]'::jsonb CHECK (octet_length(carat_deltas_json::text) <= 16384),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (account_id, region, day)
) WITH (
    fillfactor = 85,
    autovacuum_vacuum_scale_factor = 0.02,
    autovacuum_vacuum_threshold = 500
);

CREATE INDEX IF NOT EXISTS idx_trainer_economy_daily_recent
    ON trainer_economy_daily (account_id, region, day DESC);

CREATE TABLE IF NOT EXISTS trainer_economy_captures (
    account_id VARCHAR(255) NOT NULL,
    region VARCHAR(16) NOT NULL DEFAULT 'global' CHECK (region IN ('global', 'jp')),
    capture_id VARCHAR(128) NOT NULL,
    observed_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (account_id, region, capture_id)
) WITH (
    fillfactor = 90,
    autovacuum_vacuum_scale_factor = 0.02,
    autovacuum_vacuum_threshold = 500
);

CREATE INDEX IF NOT EXISTS idx_trainer_economy_captures_prune
    ON trainer_economy_captures (account_id, observed_at DESC);

-- 6. Precomputed public leaderboard tables refreshed periodically by umamoe-statistics
CREATE TABLE IF NOT EXISTS companion_award_rankings (
    board VARCHAR(24) NOT NULL CHECK (board IN ('awards', 'titles', 'trophies', 'completionists')),
    account_id VARCHAR(255) NOT NULL,
    position BIGINT NOT NULL,
    total BIGINT NOT NULL,
    claimed BOOLEAN NOT NULL DEFAULT FALSE,
    trainer_name VARCHAR(255),
    score BIGINT NOT NULL,
    titles BIGINT NOT NULL DEFAULT 0,
    trophies BIGINT NOT NULL DEFAULT 0,
    completionist_trainee_ids INT[],
    refreshed_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (board, account_id)
) WITH (
    fillfactor = 90,
    autovacuum_vacuum_scale_factor = 0.05,
    autovacuum_vacuum_threshold = 500
);

CREATE INDEX IF NOT EXISTS idx_companion_award_rankings_order
    ON companion_award_rankings (board, score DESC, account_id);

CREATE TABLE IF NOT EXISTS companion_public_best_runs (
    scope_region VARCHAR(16) NOT NULL CHECK (scope_region IN ('global', 'jp', 'all')),
    run_mode VARCHAR(16) NOT NULL CHECK (run_mode IN ('manual', 'independent')),
    scope_scenario_id INT NOT NULL DEFAULT 0,
    account_id VARCHAR(255) NOT NULL,
    position BIGINT NOT NULL,
    total BIGINT NOT NULL,
    claimed BOOLEAN NOT NULL DEFAULT FALSE,
    trainer_name VARCHAR(255),
    run_id UUID NOT NULL,
    card_id INT,
    scenario_id INT NOT NULL,
    region VARCHAR(16) NOT NULL,
    score BIGINT NOT NULL,
    share_id VARCHAR(32),
    full_log BOOLEAN NOT NULL DEFAULT FALSE,
    turn_count INT,
    completed_at TIMESTAMPTZ,
    final_stats JSONB,
    deck JSONB,
    talent_level SMALLINT,
    final_skill_ids INT[],
    refreshed_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (scope_region, run_mode, scope_scenario_id, account_id)
) WITH (
    fillfactor = 90,
    autovacuum_vacuum_scale_factor = 0.05,
    autovacuum_vacuum_threshold = 500
);

CREATE INDEX IF NOT EXISTS idx_companion_public_best_runs_score
    ON companion_public_best_runs (scope_region, run_mode, scope_scenario_id, score DESC, account_id);

CREATE INDEX IF NOT EXISTS idx_companion_public_best_runs_newest
    ON companion_public_best_runs (scope_region, run_mode, scope_scenario_id, completed_at DESC NULLS LAST, score DESC, account_id)
    WHERE claimed = TRUE;

-- 7. Additive region-keyed run & spark rollup (preserves legacy trainer_run_analytics_rollup PK for live prod writers)
CREATE TABLE IF NOT EXISTS trainer_run_region_rollup (
    account_id VARCHAR(255) NOT NULL,
    region VARCHAR(16) NOT NULL DEFAULT 'global' CHECK (region IN ('global', 'jp')),
    scenario_id INT NOT NULL,
    run_mode VARCHAR(16) NOT NULL CHECK (run_mode IN ('manual', 'independent')),
    run_count BIGINT NOT NULL DEFAULT 0,
    best_rank_score BIGINT NOT NULL DEFAULT 0,
    rank_score_sum BIGINT NOT NULL DEFAULT 0,
    total_sparks_3star BIGINT NOT NULL DEFAULT 0,
    luck_score_sum DOUBLE PRECISION NOT NULL DEFAULT 0,
    luck_score_count BIGINT NOT NULL DEFAULT 0,
    blue_3star_count BIGINT NOT NULL DEFAULT 0,
    blue_recorded_count BIGINT NOT NULL DEFAULT 0,
    pink_3star_count BIGINT NOT NULL DEFAULT 0,
    pink_recorded_count BIGINT NOT NULL DEFAULT 0,
    last_run_at TIMESTAMPTZ,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (account_id, region, scenario_id, run_mode)
) WITH (
    fillfactor = 85,
    autovacuum_vacuum_scale_factor = 0.02,
    autovacuum_vacuum_threshold = 200
);

WITH run_agg AS (
    SELECT
        account_id,
        region,
        scenario_id,
        run_mode,
        COUNT(*)::bigint AS run_count,
        COALESCE(MAX(rank_score), 0)::bigint AS best_rank_score,
        COALESCE(SUM(COALESCE(rank_score, 0)), 0)::bigint AS rank_score_sum,
        COALESCE(SUM(
            CASE WHEN blue_stars = 3 THEN 1 ELSE 0 END
            + CASE WHEN pink_stars = 3 THEN 1 ELSE 0 END
        ), 0)::bigint AS total_sparks_3star,
        COALESCE(SUM(CASE WHEN luck_score IS NOT NULL THEN luck_score ELSE 0 END), 0)::double precision AS luck_score_sum,
        COUNT(luck_score)::bigint AS luck_score_count,
        COUNT(*) FILTER (WHERE blue_stars = 3)::bigint AS blue_3star_count,
        COUNT(*) FILTER (WHERE blue_stars IN (1, 2, 3))::bigint AS blue_recorded_count,
        COUNT(*) FILTER (WHERE pink_stars = 3)::bigint AS pink_3star_count,
        COUNT(*) FILTER (WHERE pink_stars IN (1, 2, 3))::bigint AS pink_recorded_count,
        MAX(COALESCE(completed_at, created_at)) AS last_run_at
    FROM training_runs
    WHERE status = 'completed' AND rollup_counted = TRUE
    GROUP BY account_id, region, scenario_id, run_mode
)
INSERT INTO trainer_run_region_rollup (
    account_id, region, scenario_id, run_mode,
    run_count, best_rank_score, rank_score_sum, total_sparks_3star,
    luck_score_sum, luck_score_count,
    blue_3star_count, blue_recorded_count, pink_3star_count, pink_recorded_count,
    last_run_at, updated_at
)
SELECT
    account_id, region, scenario_id, run_mode,
    run_count, best_rank_score, rank_score_sum, total_sparks_3star,
    luck_score_sum, luck_score_count,
    blue_3star_count, blue_recorded_count, pink_3star_count, pink_recorded_count,
    last_run_at, NOW()
FROM run_agg
ON CONFLICT (account_id, region, scenario_id, run_mode) DO UPDATE SET
    run_count = EXCLUDED.run_count,
    best_rank_score = EXCLUDED.best_rank_score,
    rank_score_sum = EXCLUDED.rank_score_sum,
    total_sparks_3star = EXCLUDED.total_sparks_3star,
    luck_score_sum = EXCLUDED.luck_score_sum,
    luck_score_count = EXCLUDED.luck_score_count,
    blue_3star_count = EXCLUDED.blue_3star_count,
    blue_recorded_count = EXCLUDED.blue_recorded_count,
    pink_3star_count = EXCLUDED.pink_3star_count,
    pink_recorded_count = EXCLUDED.pink_recorded_count,
    last_run_at = EXCLUDED.last_run_at,
    updated_at = NOW();

DO $$
BEGIN
    IF EXISTS (SELECT FROM pg_roles WHERE rolname = 'honsemoe') THEN
        GRANT SELECT ON community_stat_snapshots,
            trainer_award_summary,
            trainer_gacha_banner_summary,
            trainer_cm_event_summary,
            trainer_run_region_rollup,
            training_run_derived,
            trainer_economy_balances,
            trainer_economy_daily,
            companion_award_rankings,
            companion_public_best_runs
        TO honsemoe;
    END IF;
END
$$;
