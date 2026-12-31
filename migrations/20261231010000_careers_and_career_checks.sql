SET LOCAL lock_timeout = '5s';

CREATE TABLE IF NOT EXISTS careers (
    run_id UUID PRIMARY KEY,
    account_id VARCHAR(255) NOT NULL,
    region VARCHAR(16) NOT NULL CHECK (region IN ('global', 'jp')),
    run_mode VARCHAR(16) NOT NULL CHECK (run_mode IN ('manual', 'independent')),
    status VARCHAR(16) NOT NULL CHECK (status IN ('in_progress', 'completed', 'abandoned')),
    scenario_id INTEGER NOT NULL,
    card_id INTEGER,
    trained_chara_id BIGINT,
    started_at TIMESTAMPTZ(0),
    completed_at TIMESTAMPTZ(0),
    created_at TIMESTAMPTZ(0) NOT NULL,
    updated_at TIMESTAMPTZ(0) NOT NULL,

    has_turn_log BOOLEAN NOT NULL,
    turn_count SMALLINT NOT NULL,
    last_turn SMALLINT,
    rank_score INTEGER,
    luck_score DOUBLE PRECISION,
    speed SMALLINT,
    stamina SMALLINT,
    power SMALLINT,
    guts SMALLINT,
    wit SMALLINT,
    deck_card_ids INTEGER[] NOT NULL,
    deck_limit_breaks SMALLINT[],
    talent_level SMALLINT,
    final_skill_ids INTEGER[],
    fans BIGINT,
    races_run SMALLINT,
    unspent_sp INTEGER,

    blue_type VARCHAR(16),
    blue_stars SMALLINT,
    pink_type VARCHAR(16),
    pink_stars SMALLINT,
    green_stars SMALLINT,
    white_count SMALLINT,
    sparks_3star SMALLINT,
    factor_ids INTEGER[],
    factor_levels SMALLINT[],
    extra JSONB,

    historical_log_score SMALLINT,
    historical_log_score_runs INTEGER,
    current_log_score SMALLINT,
    log_score_locked_at TIMESTAMPTZ(0),

    signed BOOLEAN NOT NULL,
    received_at TIMESTAMPTZ(0),
    log_verdict VARCHAR(16) CHECK (log_verdict IN ('passed', 'incomplete', 'failed')),
    log_findings TEXT[],
    bot_verification VARCHAR(16) NOT NULL CHECK (bot_verification IN ('verified', 'mismatch', 'unseen')),
    bot_checked_at TIMESTAMPTZ(0),

    file_format SMALLINT NOT NULL DEFAULT 0,
    file_month DATE,
    file_bytes INTEGER,

    share_id VARCHAR(32),
    visibility VARCHAR(16) NOT NULL CHECK (visibility IN ('private', 'unlisted', 'public')),
    share_scope VARCHAR(16) NOT NULL CHECK (share_scope IN ('summary_only', 'full_replay')),
    redact_trainer BOOLEAN NOT NULL,
    auto_shared BOOLEAN NOT NULL,
    sharing_decided BOOLEAN NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_careers_account ON careers (account_id, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_careers_veteran ON careers (account_id, trained_chara_id)
    WHERE bot_verification = 'unseen';
CREATE UNIQUE INDEX IF NOT EXISTS idx_careers_share ON careers (share_id) WHERE share_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_careers_public_recent ON careers (region, run_mode, completed_at DESC, run_id)
    WHERE status = 'completed' AND visibility = 'public';
CREATE INDEX IF NOT EXISTS idx_careers_public_best ON careers (region, run_mode, rank_score DESC, completed_at DESC, run_id)
    WHERE status = 'completed' AND visibility = 'public' AND rank_score > 0;
CREATE INDEX IF NOT EXISTS idx_careers_public_card_recent ON careers (region, run_mode, card_id, completed_at DESC, run_id)
    WHERE status = 'completed' AND visibility = 'public' AND card_id > 0;
CREATE INDEX IF NOT EXISTS idx_careers_public_card_best ON careers (region, run_mode, card_id, rank_score DESC, completed_at DESC, run_id)
    INCLUDE (account_id, scenario_id, redact_trainer)
    WHERE status = 'completed' AND visibility = 'public' AND card_id > 0 AND rank_score > 0;
CREATE INDEX IF NOT EXISTS idx_careers_public_deck ON careers USING gin (deck_card_ids)
    WHERE status = 'completed' AND visibility = 'public';
CREATE INDEX IF NOT EXISTS idx_careers_log_scores ON careers (scenario_id, rank_score)
    WHERE status = 'completed' AND rank_score > 0;
CREATE INDEX IF NOT EXISTS idx_careers_removable ON careers (created_at)
    WHERE NOT signed OR log_verdict = 'failed' OR bot_verification = 'mismatch';

CREATE TABLE IF NOT EXISTS career_checks (
    run_id UUID PRIMARY KEY,
    saved_turns SMALLINT[] NOT NULL DEFAULT '{}',
    pack_due TIMESTAMPTZ(0),
    packing_until TIMESTAMPTZ(0),
    rollup_counted BOOLEAN NOT NULL,
    log_check JSONB,
    log_prints INTEGER[]
);

CREATE INDEX IF NOT EXISTS idx_career_checks_due ON career_checks (pack_due) WHERE pack_due IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_career_checks_prints ON career_checks USING gin (log_prints) WHERE log_prints IS NOT NULL;

CREATE OR REPLACE FUNCTION career_jsonb_smallint(val JSONB)
RETURNS SMALLINT LANGUAGE SQL IMMUTABLE AS $$
    SELECT CASE
        WHEN val IS NOT NULL
             AND jsonb_typeof(val) = 'number'
             AND val::text ~ '^-?[0-9]+$'
             AND (val::text)::numeric BETWEEN -32768 AND 32767
        THEN (val::text)::smallint
        ELSE NULL
    END
$$;

CREATE OR REPLACE FUNCTION career_jsonb_int(val JSONB)
RETURNS INTEGER LANGUAGE SQL IMMUTABLE AS $$
    SELECT CASE
        WHEN val IS NOT NULL
             AND jsonb_typeof(val) = 'number'
             AND val::text ~ '^-?[0-9]+$'
             AND (val::text)::numeric BETWEEN -2147483648 AND 2147483647
        THEN (val::text)::integer
        ELSE NULL
    END
$$;

CREATE OR REPLACE FUNCTION career_jsonb_bigint(val JSONB)
RETURNS BIGINT LANGUAGE SQL IMMUTABLE AS $$
    SELECT CASE
        WHEN val IS NOT NULL
             AND jsonb_typeof(val) = 'number'
             AND val::text ~ '^-?[0-9]+$'
             AND (val::text)::numeric BETWEEN -9223372036854775808 AND 9223372036854775807
        THEN (val::text)::bigint
        ELSE NULL
    END
$$;

CREATE OR REPLACE FUNCTION career_jsonb_spark_star(val JSONB)
RETURNS SMALLINT LANGUAGE SQL IMMUTABLE AS $$
    SELECT CASE
        WHEN val IS NOT NULL
             AND jsonb_typeof(val) = 'number'
             AND val::text ~ '^[1-3]$'
        THEN (val::text)::smallint
        WHEN val IS NOT NULL
             AND jsonb_typeof(val) = 'string'
             AND (val #>> '{}') ~ '^[1-3]$'
        THEN (val #>> '{}')::smallint
        ELSE NULL
    END
$$;

CREATE OR REPLACE FUNCTION career_jsonb_varchar16(val JSONB)
RETURNS VARCHAR(16) LANGUAGE SQL IMMUTABLE AS $$
    SELECT CASE
        WHEN val IS NOT NULL
             AND jsonb_typeof(val) = 'string'
             AND length(val #>> '{}') <= 16
        THEN (val #>> '{}')::varchar(16)
        ELSE NULL
    END
$$;

CREATE OR REPLACE FUNCTION career_extract_file_month(
    p_r2_prefix TEXT,
    p_r2_log_key TEXT,
    p_r2_key TEXT,
    p_fallback_ts TIMESTAMPTZ
)
RETURNS DATE LANGUAGE SQL IMMUTABLE AS $$
    SELECT COALESCE(
        (
            SELECT (m || '-01')::date
            FROM (
                SELECT COALESCE(
                    substring(p_r2_prefix FROM '(?:^|/)([0-9]{4}-(?:0[1-9]|1[0-2]))(?:/|$)'),
                    substring(p_r2_log_key FROM '(?:^|/)([0-9]{4}-(?:0[1-9]|1[0-2]))(?:/|$)'),
                    substring(p_r2_key FROM '(?:^|/)([0-9]{4}-(?:0[1-9]|1[0-2]))(?:/|$)')
                ) AS m
            ) sub
            WHERE m IS NOT NULL
        ),
        date_trunc('month', p_fallback_ts AT TIME ZONE 'UTC')::date
    )
$$;

CREATE OR REPLACE FUNCTION career_recorded_support_lb(
    p_source JSONB,
    p_card_id INTEGER
)
RETURNS SMALLINT LANGUAGE SQL IMMUTABLE AS $$
    SELECT CASE
        WHEN COUNT(*) = 1 AND MIN(lb) BETWEEN 0 AND 4 THEN MIN(lb)::smallint
        ELSE NULL
    END
    FROM (
        SELECT career_jsonb_smallint(elem->'limit_break_count') AS lb
        FROM jsonb_array_elements(
            CASE
                WHEN p_source IS NOT NULL
                     AND jsonb_typeof(p_source) = 'array'
                     AND jsonb_array_length(p_source) <= 6
                THEN p_source
                ELSE '[]'::jsonb
            END
        ) AS elem
        WHERE jsonb_typeof(elem) = 'object'
          AND career_jsonb_int(elem->'support_card_id') = p_card_id
    ) matches
$$;

CREATE OR REPLACE FUNCTION sync_career_from_training_run(
    src training_runs,
    prev training_runs DEFAULT NULL
)
RETURNS VOID LANGUAGE plpgsql AS $$
DECLARE
    v_stats_unchanged BOOLEAN := FALSE;
    v_deck_unchanged BOOLEAN := FALSE;
    v_sparks_unchanged BOOLEAN := FALSE;
    v_metrics_unchanged BOOLEAN := FALSE;
    v_existing careers%ROWTYPE;
    v_has_existing BOOLEAN := FALSE;

    v_turn_count SMALLINT;
    v_last_turn SMALLINT;
    v_rank_score INTEGER;
    v_speed SMALLINT;
    v_stamina SMALLINT;
    v_power SMALLINT;
    v_guts SMALLINT;
    v_wit SMALLINT;
    v_rebuilt_final_stats JSONB;
    v_extra_final_stats JSONB;

    v_deck_card_ids INTEGER[] := '{}';
    v_deck_limit_breaks SMALLINT[];
    v_vet_supports JSONB := NULL;
    v_captured_supports JSONB := NULL;
    v_any_lb_known BOOLEAN := FALSE;
    v_extra_deck JSONB;

    v_fans BIGINT;
    v_races_run SMALLINT;
    v_unspent_sp INTEGER;

    v_blue_type VARCHAR(16);
    v_blue_stars SMALLINT;
    v_pink_type VARCHAR(16);
    v_pink_stars SMALLINT;
    v_green_stars SMALLINT;
    v_white_count SMALLINT;
    v_sparks_3star SMALLINT;
    v_factor_ids INTEGER[];
    v_factor_levels SMALLINT[];
    v_rebuilt_sparks JSONB;
    v_extra_sparks JSONB;

    v_extra JSONB;
    v_file_format SMALLINT;
    v_file_month DATE;
    v_file_bytes INTEGER;
    v_checks_changed BOOLEAN := TRUE;
BEGIN
    IF prev IS NOT NULL THEN
        v_stats_unchanged :=
            src.final_stats IS NOT DISTINCT FROM prev.final_stats
            AND src.speed IS NOT DISTINCT FROM prev.speed
            AND src.stamina IS NOT DISTINCT FROM prev.stamina
            AND src.power IS NOT DISTINCT FROM prev.power
            AND src.guts IS NOT DISTINCT FROM prev.guts
            AND src.wit IS NOT DISTINCT FROM prev.wit;
        v_deck_unchanged :=
            src.deck IS NOT DISTINCT FROM prev.deck
            AND src.deck_card_ids IS NOT DISTINCT FROM prev.deck_card_ids
            AND src.deck_limit_breaks IS NOT DISTINCT FROM prev.deck_limit_breaks
            AND src.card_id IS NOT DISTINCT FROM prev.card_id
            AND src.scenario_id IS NOT DISTINCT FROM prev.scenario_id
            AND src.trained_chara_id IS NOT DISTINCT FROM prev.trained_chara_id
            AND src.summary_metrics IS NOT DISTINCT FROM prev.summary_metrics;
        v_sparks_unchanged :=
            src.sparks IS NOT DISTINCT FROM prev.sparks
            AND src.blue_stars IS NOT DISTINCT FROM prev.blue_stars
            AND src.pink_stars IS NOT DISTINCT FROM prev.pink_stars;
        v_metrics_unchanged :=
            src.summary_metrics IS NOT DISTINCT FROM prev.summary_metrics;
        v_checks_changed :=
            src.saved_turns IS DISTINCT FROM prev.saved_turns
            OR src.compaction_due IS DISTINCT FROM prev.compaction_due
            OR src.rollup_counted IS DISTINCT FROM prev.rollup_counted
            OR src.log_check IS DISTINCT FROM prev.log_check
            OR src.log_prints IS DISTINCT FROM prev.log_prints;

        IF v_stats_unchanged OR v_deck_unchanged OR v_sparks_unchanged OR v_metrics_unchanged THEN
            SELECT * INTO v_existing FROM careers WHERE run_id = src.run_id;
            v_has_existing := FOUND;
        END IF;
    END IF;

    IF v_has_existing AND v_stats_unchanged THEN
        v_speed := v_existing.speed;
        v_stamina := v_existing.stamina;
        v_power := v_existing.power;
        v_guts := v_existing.guts;
        v_wit := v_existing.wit;
        v_extra_final_stats := CASE
            WHEN v_existing.extra IS NOT NULL AND v_existing.extra ? 'final_stats'
            THEN v_existing.extra->'final_stats'
            ELSE NULL
        END;
    ELSE
        IF jsonb_typeof(src.final_stats) = 'object' THEN
            v_speed := COALESCE(src.speed, career_jsonb_smallint(src.final_stats->'speed'));
            v_stamina := COALESCE(src.stamina, career_jsonb_smallint(src.final_stats->'stamina'));
            v_power := COALESCE(src.power, career_jsonb_smallint(src.final_stats->'power'));
            v_guts := COALESCE(src.guts, career_jsonb_smallint(src.final_stats->'guts'));
            v_wit := COALESCE(
                src.wit,
                career_jsonb_smallint(NULLIF(src.final_stats->'wit', 'null'::jsonb)),
                career_jsonb_smallint(src.final_stats->'wiz')
            );
        ELSIF jsonb_typeof(src.final_stats) = 'array' THEN
            v_speed := COALESCE(src.speed, career_jsonb_smallint(src.final_stats->0));
            v_stamina := COALESCE(src.stamina, career_jsonb_smallint(src.final_stats->1));
            v_power := COALESCE(src.power, career_jsonb_smallint(src.final_stats->2));
            v_guts := COALESCE(src.guts, career_jsonb_smallint(src.final_stats->3));
            v_wit := COALESCE(src.wit, career_jsonb_smallint(src.final_stats->4));
        ELSE
            v_speed := src.speed;
            v_stamina := src.stamina;
            v_power := src.power;
            v_guts := src.guts;
            v_wit := src.wit;
        END IF;

        v_rebuilt_final_stats := jsonb_strip_nulls(jsonb_build_object(
            'speed', v_speed,
            'stamina', v_stamina,
            'power', v_power,
            'guts', v_guts,
            'wit', v_wit
        ));
        IF src.final_stats IS DISTINCT FROM v_rebuilt_final_stats THEN
            v_extra_final_stats := src.final_stats;
        ELSE
            v_extra_final_stats := NULL;
        END IF;
    END IF;

    IF v_has_existing AND v_deck_unchanged THEN
        v_deck_card_ids := v_existing.deck_card_ids;
        v_deck_limit_breaks := v_existing.deck_limit_breaks;
        v_extra_deck := CASE
            WHEN v_existing.extra IS NOT NULL AND v_existing.extra ? 'deck'
            THEN v_existing.extra->'deck'
            ELSE NULL
        END;
    ELSE
        IF jsonb_typeof(src.deck) = 'array' THEN
            SELECT COALESCE(array_agg(parsed.card_id ORDER BY parsed.ord) FILTER (WHERE parsed.card_id IS NOT NULL), '{}')
            INTO v_deck_card_ids
            FROM (
                SELECT
                    t.ord,
                    CASE
                        WHEN jsonb_typeof(t.elem) = 'number'
                            THEN CASE WHEN career_jsonb_int(t.elem) > 0 THEN career_jsonb_int(t.elem) ELSE NULL END
                        WHEN jsonb_typeof(t.elem) = 'object'
                            THEN CASE
                                WHEN career_jsonb_int(COALESCE(t.elem->'support_card_id', t.elem->'card_id', t.elem->'id')) > 0
                                    THEN career_jsonb_int(COALESCE(t.elem->'support_card_id', t.elem->'card_id', t.elem->'id'))
                                ELSE NULL
                            END
                        ELSE NULL
                    END AS card_id
                FROM jsonb_array_elements(src.deck) WITH ORDINALITY AS t(elem, ord)
            ) parsed;
        ELSE
            v_deck_card_ids := COALESCE(src.deck_card_ids, '{}');
        END IF;

        IF src.deck_limit_breaks IS NOT NULL AND cardinality(src.deck_limit_breaks) > 0 THEN
            v_deck_limit_breaks := src.deck_limit_breaks;
        ELSIF jsonb_typeof(src.deck) = 'array' AND jsonb_array_length(src.deck) BETWEEN 1 AND 6 THEN
            IF src.trained_chara_id IS NOT NULL AND to_regclass('veteran_characters') IS NOT NULL THEN
                BEGIN
                    SELECT support_card_list INTO v_vet_supports
                    FROM veteran_characters
                    WHERE account_id = src.account_id
                      AND trained_chara_id = src.trained_chara_id;
                EXCEPTION WHEN insufficient_privilege THEN
                    v_vet_supports := NULL;
                END;
            END IF;

            IF jsonb_typeof(src.summary_metrics) = 'object'
               AND jsonb_typeof(src.summary_metrics->'career_static') = 'object'
               AND jsonb_typeof(src.summary_metrics->'career_static'->'chara_info') = 'object'
               AND src.card_id IS NOT NULL
               AND career_jsonb_int(src.summary_metrics->'career_static'->'chara_info'->'card_id') = src.card_id
               AND career_jsonb_int(src.summary_metrics->'career_static'->'chara_info'->'scenario_id') = src.scenario_id
               AND jsonb_typeof(src.summary_metrics->'career_static'->'chara_info'->'support_card_array') = 'array'
               AND jsonb_array_length(src.summary_metrics->'career_static'->'chara_info'->'support_card_array') <= 6
            THEN
                v_captured_supports := src.summary_metrics->'career_static'->'chara_info'->'support_card_array';
            END IF;

            WITH slots AS (
                SELECT
                    t.ord,
                    CASE
                        WHEN jsonb_typeof(t.elem) = 'number'
                            THEN CASE WHEN career_jsonb_int(t.elem) > 0 THEN career_jsonb_int(t.elem) ELSE NULL END
                        WHEN jsonb_typeof(t.elem) = 'object'
                            THEN CASE
                                WHEN career_jsonb_int(COALESCE(t.elem->'support_card_id', t.elem->'card_id', t.elem->'id')) > 0
                                    THEN career_jsonb_int(COALESCE(t.elem->'support_card_id', t.elem->'card_id', t.elem->'id'))
                                ELSE NULL
                            END
                        ELSE NULL
                    END AS card_id,
                    CASE
                        WHEN jsonb_typeof(t.elem) = 'object'
                            THEN CASE
                                WHEN career_jsonb_smallint(COALESCE(t.elem->'limit_break_count', t.elem->'limit_break', t.elem->'lb')) BETWEEN 0 AND 4
                                    THEN career_jsonb_smallint(COALESCE(t.elem->'limit_break_count', t.elem->'limit_break', t.elem->'lb'))
                                ELSE NULL
                            END
                        ELSE NULL
                    END AS inline_lb
                FROM jsonb_array_elements(src.deck) WITH ORDINALITY AS t(elem, ord)
            ),
            counts AS (
                SELECT card_id, COUNT(*) AS cnt
                FROM slots
                WHERE card_id IS NOT NULL
                GROUP BY card_id
            ),
            resolved AS (
                SELECT
                    s.ord,
                    CASE
                        WHEN s.card_id IS NULL THEN -1::smallint
                        ELSE COALESCE(
                            CASE
                                WHEN c.cnt = 1 THEN COALESCE(
                                    career_recorded_support_lb(v_vet_supports, s.card_id),
                                    career_recorded_support_lb(v_captured_supports, s.card_id)
                                )
                                ELSE NULL
                            END,
                            s.inline_lb,
                            -1::smallint
                        )
                    END AS lb
                FROM slots s
                LEFT JOIN counts c ON c.card_id = s.card_id
            )
            SELECT
                array_agg(lb ORDER BY ord),
                BOOL_OR(lb >= 0)
            INTO v_deck_limit_breaks, v_any_lb_known
            FROM resolved;

            IF NOT COALESCE(v_any_lb_known, FALSE) THEN
                v_deck_limit_breaks := NULL;
            END IF;
        ELSE
            v_deck_limit_breaks := NULL;
        END IF;

        IF src.deck IS DISTINCT FROM COALESCE(to_jsonb(v_deck_card_ids), '[]'::jsonb) THEN
            v_extra_deck := src.deck;
        ELSE
            v_extra_deck := NULL;
        END IF;
    END IF;

    IF v_has_existing AND v_metrics_unchanged THEN
        v_fans := v_existing.fans;
        v_races_run := v_existing.races_run;
        v_unspent_sp := v_existing.unspent_sp;
    ELSIF jsonb_typeof(src.summary_metrics) = 'object' THEN
        v_fans := career_jsonb_bigint(src.summary_metrics->'fans');
        v_races_run := COALESCE(
            career_jsonb_smallint(src.summary_metrics->'races_run'),
            career_jsonb_smallint(src.summary_metrics->'total_races')
        );
        v_unspent_sp := COALESCE(
            career_jsonb_int(src.summary_metrics->'unspent_sp'),
            career_jsonb_int(src.summary_metrics->'skill_points')
        );
    ELSE
        v_fans := NULL;
        v_races_run := NULL;
        v_unspent_sp := NULL;
    END IF;

    IF v_has_existing AND v_sparks_unchanged THEN
        v_blue_type := v_existing.blue_type;
        v_blue_stars := v_existing.blue_stars;
        v_pink_type := v_existing.pink_type;
        v_pink_stars := v_existing.pink_stars;
        v_green_stars := v_existing.green_stars;
        v_white_count := v_existing.white_count;
        v_sparks_3star := v_existing.sparks_3star;
        v_factor_ids := v_existing.factor_ids;
        v_factor_levels := v_existing.factor_levels;
        v_extra_sparks := CASE
            WHEN v_existing.extra IS NOT NULL AND v_existing.extra ? 'sparks'
            THEN v_existing.extra->'sparks'
            ELSE NULL
        END;
    ELSE
        IF jsonb_typeof(src.sparks) = 'object' THEN
            v_blue_type := career_jsonb_varchar16(src.sparks->'blue_stat');
            v_blue_stars := COALESCE(src.blue_stars, career_jsonb_spark_star(src.sparks->'blue_stars'));
            v_pink_type := career_jsonb_varchar16(src.sparks->'pink_type');
            v_pink_stars := COALESCE(src.pink_stars, career_jsonb_spark_star(src.sparks->'pink_stars'));
            v_green_stars := career_jsonb_smallint(src.sparks->'green_stars');
            v_white_count := career_jsonb_smallint(src.sparks->'white_count');
            v_sparks_3star := career_jsonb_smallint(src.sparks->'total_3star_count');

            IF (src.sparks ? 'factors') AND jsonb_typeof(src.sparks->'factors') = 'array' THEN
                SELECT
                    COALESCE(array_agg(fid ORDER BY ord) FILTER (WHERE fid IS NOT NULL AND lvl IS NOT NULL), '{}'),
                    COALESCE(array_agg(lvl ORDER BY ord) FILTER (WHERE fid IS NOT NULL AND lvl IS NOT NULL), '{}')
                INTO v_factor_ids, v_factor_levels
                FROM (
                    SELECT
                        t.ord,
                        CASE WHEN jsonb_typeof(t.elem) = 'object' THEN career_jsonb_int(t.elem->'factor_id') ELSE NULL END AS fid,
                        CASE WHEN jsonb_typeof(t.elem) = 'object' THEN career_jsonb_smallint(t.elem->'level') ELSE NULL END AS lvl
                    FROM jsonb_array_elements(src.sparks->'factors') WITH ORDINALITY AS t(elem, ord)
                ) parsed;
            ELSE
                v_factor_ids := NULL;
                v_factor_levels := NULL;
            END IF;

            v_rebuilt_sparks := jsonb_strip_nulls(jsonb_build_object(
                'blue_stat', v_blue_type,
                'blue_stars', v_blue_stars,
                'pink_type', v_pink_type,
                'pink_stars', v_pink_stars,
                'green_stars', v_green_stars,
                'white_count', v_white_count,
                'total_3star_count', v_sparks_3star,
                'factors', CASE
                    WHEN v_factor_ids IS NOT NULL THEN (
                        SELECT COALESCE(
                            jsonb_agg(
                                jsonb_build_object('factor_id', t.fid, 'level', t.lvl)
                                ORDER BY t.ord
                            ),
                            '[]'::jsonb
                        )
                        FROM unnest(v_factor_ids, v_factor_levels) WITH ORDINALITY AS t(fid, lvl, ord)
                    )
                    ELSE NULL
                END
            ));
        ELSE
            v_blue_type := NULL;
            v_blue_stars := src.blue_stars;
            v_pink_type := NULL;
            v_pink_stars := src.pink_stars;
            v_green_stars := NULL;
            v_white_count := NULL;
            v_sparks_3star := NULL;
            v_factor_ids := NULL;
            v_factor_levels := NULL;
            v_rebuilt_sparks := jsonb_strip_nulls(jsonb_build_object(
                'blue_stars', v_blue_stars,
                'pink_stars', v_pink_stars
            ));
        END IF;

        IF src.sparks IS DISTINCT FROM v_rebuilt_sparks THEN
            v_extra_sparks := src.sparks;
        ELSE
            v_extra_sparks := NULL;
        END IF;
    END IF;

    v_extra := jsonb_strip_nulls(jsonb_build_object(
        'final_stats', v_extra_final_stats,
        'deck', v_extra_deck,
        'sparks', v_extra_sparks
    ));
    IF v_extra = '{}'::jsonb THEN
        v_extra := NULL;
    END IF;

    v_turn_count := LEAST(32767, GREATEST(-32768, COALESCE(src.turn_count, 0)))::smallint;
    v_last_turn := CASE
        WHEN src.last_turn BETWEEN -32768 AND 32767 THEN src.last_turn::smallint
        ELSE NULL
    END;
    v_rank_score := CASE
        WHEN src.rank_score BETWEEN -2147483648 AND 2147483647 THEN src.rank_score::integer
        ELSE NULL
    END;
    v_file_format := CASE
        WHEN src.r2_log_key LIKE '%/log.json.zst' OR src.r2_key LIKE '%/log.json.zst' THEN 1::smallint
        ELSE 0::smallint
    END;
    v_file_month := career_extract_file_month(
        src.r2_prefix,
        src.r2_log_key,
        src.r2_key,
        COALESCE(src.started_at, src.completed_at, src.created_at)
    );
    v_file_bytes := CASE
        WHEN src.r2_size_bytes BETWEEN -2147483648 AND 2147483647 THEN src.r2_size_bytes::integer
        ELSE NULL
    END;

    INSERT INTO careers (
        run_id, account_id, region, run_mode, status, scenario_id, card_id, trained_chara_id,
        started_at, completed_at, created_at, updated_at,
        has_turn_log, turn_count, last_turn, rank_score, luck_score,
        speed, stamina, power, guts, wit,
        deck_card_ids, deck_limit_breaks, talent_level, final_skill_ids,
        fans, races_run, unspent_sp,
        blue_type, blue_stars, pink_type, pink_stars, green_stars, white_count, sparks_3star,
        factor_ids, factor_levels, extra,
        historical_log_score, historical_log_score_runs, current_log_score, log_score_locked_at,
        signed, received_at, log_verdict, log_findings, bot_verification, bot_checked_at,
        file_format, file_month, file_bytes,
        share_id, visibility, share_scope, redact_trainer, auto_shared, sharing_decided
    )
    VALUES (
        src.run_id, src.account_id, src.region, src.run_mode, src.status, src.scenario_id, src.card_id, src.trained_chara_id,
        src.started_at, src.completed_at, src.created_at, src.updated_at,
        src.has_turn_log, v_turn_count, v_last_turn, v_rank_score, src.luck_score,
        v_speed, v_stamina, v_power, v_guts, v_wit,
        v_deck_card_ids, v_deck_limit_breaks, src.talent_level, src.final_skill_ids,
        v_fans, v_races_run, v_unspent_sp,
        v_blue_type, v_blue_stars, v_pink_type, v_pink_stars, v_green_stars, v_white_count, v_sparks_3star,
        v_factor_ids, v_factor_levels, v_extra,
        src.historical_log_score, src.historical_log_score_runs, src.current_log_score, src.log_score_locked_at,
        src.signed, src.received_at, src.log_verdict, src.log_findings, src.bot_verification, src.bot_checked_at,
        v_file_format, v_file_month, v_file_bytes,
        src.share_id, src.visibility, src.share_scope, src.redact_trainer, src.auto_shared, src.sharing_decided
    )
    ON CONFLICT (run_id) DO UPDATE SET
        account_id = EXCLUDED.account_id,
        region = EXCLUDED.region,
        run_mode = EXCLUDED.run_mode,
        status = EXCLUDED.status,
        scenario_id = EXCLUDED.scenario_id,
        card_id = EXCLUDED.card_id,
        trained_chara_id = EXCLUDED.trained_chara_id,
        started_at = EXCLUDED.started_at,
        completed_at = EXCLUDED.completed_at,
        created_at = EXCLUDED.created_at,
        updated_at = EXCLUDED.updated_at,
        has_turn_log = EXCLUDED.has_turn_log,
        turn_count = EXCLUDED.turn_count,
        last_turn = EXCLUDED.last_turn,
        rank_score = EXCLUDED.rank_score,
        luck_score = EXCLUDED.luck_score,
        speed = EXCLUDED.speed,
        stamina = EXCLUDED.stamina,
        power = EXCLUDED.power,
        guts = EXCLUDED.guts,
        wit = EXCLUDED.wit,
        deck_card_ids = EXCLUDED.deck_card_ids,
        deck_limit_breaks = EXCLUDED.deck_limit_breaks,
        talent_level = EXCLUDED.talent_level,
        final_skill_ids = EXCLUDED.final_skill_ids,
        fans = EXCLUDED.fans,
        races_run = EXCLUDED.races_run,
        unspent_sp = EXCLUDED.unspent_sp,
        blue_type = EXCLUDED.blue_type,
        blue_stars = EXCLUDED.blue_stars,
        pink_type = EXCLUDED.pink_type,
        pink_stars = EXCLUDED.pink_stars,
        green_stars = EXCLUDED.green_stars,
        white_count = EXCLUDED.white_count,
        sparks_3star = EXCLUDED.sparks_3star,
        factor_ids = EXCLUDED.factor_ids,
        factor_levels = EXCLUDED.factor_levels,
        extra = EXCLUDED.extra,
        historical_log_score = EXCLUDED.historical_log_score,
        historical_log_score_runs = EXCLUDED.historical_log_score_runs,
        current_log_score = EXCLUDED.current_log_score,
        log_score_locked_at = EXCLUDED.log_score_locked_at,
        signed = EXCLUDED.signed,
        received_at = EXCLUDED.received_at,
        log_verdict = EXCLUDED.log_verdict,
        log_findings = EXCLUDED.log_findings,
        bot_verification = EXCLUDED.bot_verification,
        bot_checked_at = EXCLUDED.bot_checked_at,
        file_format = EXCLUDED.file_format,
        file_month = EXCLUDED.file_month,
        file_bytes = EXCLUDED.file_bytes,
        share_id = EXCLUDED.share_id,
        visibility = EXCLUDED.visibility,
        share_scope = EXCLUDED.share_scope,
        redact_trainer = EXCLUDED.redact_trainer,
        auto_shared = EXCLUDED.auto_shared,
        sharing_decided = EXCLUDED.sharing_decided;

    IF v_checks_changed THEN
        INSERT INTO career_checks (
            run_id, saved_turns, pack_due, packing_until, rollup_counted, log_check, log_prints
        )
        VALUES (
            src.run_id, COALESCE(src.saved_turns, '{}'), src.compaction_due, NULL, src.rollup_counted, src.log_check, src.log_prints
        )
        ON CONFLICT (run_id) DO UPDATE SET
            saved_turns = EXCLUDED.saved_turns,
            pack_due = EXCLUDED.pack_due,
            rollup_counted = EXCLUDED.rollup_counted,
            log_check = EXCLUDED.log_check,
            log_prints = EXCLUDED.log_prints;
    ELSE
        INSERT INTO career_checks (
            run_id, saved_turns, pack_due, packing_until, rollup_counted, log_check, log_prints
        )
        VALUES (
            src.run_id, COALESCE(src.saved_turns, '{}'), src.compaction_due, NULL, src.rollup_counted, src.log_check, src.log_prints
        )
        ON CONFLICT (run_id) DO NOTHING;
    END IF;
END
$$;

CREATE OR REPLACE FUNCTION trg_sync_career_from_training_run()
RETURNS TRIGGER LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'DELETE' THEN
        DELETE FROM career_checks WHERE run_id = OLD.run_id;
        DELETE FROM careers WHERE run_id = OLD.run_id;
        RETURN NULL;
    END IF;

    IF TG_OP = 'UPDATE'
       AND NEW.run_id IS NOT DISTINCT FROM OLD.run_id
       AND NEW.account_id IS NOT DISTINCT FROM OLD.account_id
       AND NEW.region IS NOT DISTINCT FROM OLD.region
       AND NEW.run_mode IS NOT DISTINCT FROM OLD.run_mode
       AND NEW.status IS NOT DISTINCT FROM OLD.status
       AND NEW.scenario_id IS NOT DISTINCT FROM OLD.scenario_id
       AND NEW.card_id IS NOT DISTINCT FROM OLD.card_id
       AND NEW.trained_chara_id IS NOT DISTINCT FROM OLD.trained_chara_id
       AND NEW.started_at IS NOT DISTINCT FROM OLD.started_at
       AND NEW.completed_at IS NOT DISTINCT FROM OLD.completed_at
       AND NEW.created_at IS NOT DISTINCT FROM OLD.created_at
       AND NEW.updated_at IS NOT DISTINCT FROM OLD.updated_at
       AND NEW.has_turn_log IS NOT DISTINCT FROM OLD.has_turn_log
       AND NEW.turn_count IS NOT DISTINCT FROM OLD.turn_count
       AND NEW.last_turn IS NOT DISTINCT FROM OLD.last_turn
       AND NEW.rank_score IS NOT DISTINCT FROM OLD.rank_score
       AND NEW.luck_score IS NOT DISTINCT FROM OLD.luck_score
       AND NEW.speed IS NOT DISTINCT FROM OLD.speed
       AND NEW.stamina IS NOT DISTINCT FROM OLD.stamina
       AND NEW.power IS NOT DISTINCT FROM OLD.power
       AND NEW.guts IS NOT DISTINCT FROM OLD.guts
       AND NEW.wit IS NOT DISTINCT FROM OLD.wit
       AND NEW.deck_card_ids IS NOT DISTINCT FROM OLD.deck_card_ids
       AND NEW.deck_limit_breaks IS NOT DISTINCT FROM OLD.deck_limit_breaks
       AND NEW.talent_level IS NOT DISTINCT FROM OLD.talent_level
       AND NEW.final_skill_ids IS NOT DISTINCT FROM OLD.final_skill_ids
       AND NEW.final_stats IS NOT DISTINCT FROM OLD.final_stats
       AND NEW.deck IS NOT DISTINCT FROM OLD.deck
       AND NEW.sparks IS NOT DISTINCT FROM OLD.sparks
       AND NEW.summary_metrics IS NOT DISTINCT FROM OLD.summary_metrics
       AND NEW.blue_stars IS NOT DISTINCT FROM OLD.blue_stars
       AND NEW.pink_stars IS NOT DISTINCT FROM OLD.pink_stars
       AND NEW.historical_log_score IS NOT DISTINCT FROM OLD.historical_log_score
       AND NEW.historical_log_score_runs IS NOT DISTINCT FROM OLD.historical_log_score_runs
       AND NEW.current_log_score IS NOT DISTINCT FROM OLD.current_log_score
       AND NEW.log_score_locked_at IS NOT DISTINCT FROM OLD.log_score_locked_at
       AND NEW.signed IS NOT DISTINCT FROM OLD.signed
       AND NEW.received_at IS NOT DISTINCT FROM OLD.received_at
       AND NEW.log_verdict IS NOT DISTINCT FROM OLD.log_verdict
       AND NEW.log_findings IS NOT DISTINCT FROM OLD.log_findings
       AND NEW.bot_verification IS NOT DISTINCT FROM OLD.bot_verification
       AND NEW.bot_checked_at IS NOT DISTINCT FROM OLD.bot_checked_at
       AND NEW.r2_key IS NOT DISTINCT FROM OLD.r2_key
       AND NEW.r2_prefix IS NOT DISTINCT FROM OLD.r2_prefix
       AND NEW.r2_log_key IS NOT DISTINCT FROM OLD.r2_log_key
       AND NEW.r2_size_bytes IS NOT DISTINCT FROM OLD.r2_size_bytes
       AND NEW.share_id IS NOT DISTINCT FROM OLD.share_id
       AND NEW.visibility IS NOT DISTINCT FROM OLD.visibility
       AND NEW.share_scope IS NOT DISTINCT FROM OLD.share_scope
       AND NEW.redact_trainer IS NOT DISTINCT FROM OLD.redact_trainer
       AND NEW.auto_shared IS NOT DISTINCT FROM OLD.auto_shared
       AND NEW.sharing_decided IS NOT DISTINCT FROM OLD.sharing_decided
       AND NEW.saved_turns IS NOT DISTINCT FROM OLD.saved_turns
       AND NEW.compaction_due IS NOT DISTINCT FROM OLD.compaction_due
       AND NEW.rollup_counted IS NOT DISTINCT FROM OLD.rollup_counted
       AND NEW.log_check IS NOT DISTINCT FROM OLD.log_check
       AND NEW.log_prints IS NOT DISTINCT FROM OLD.log_prints
    THEN
        RETURN NULL;
    END IF;

    IF TG_OP = 'UPDATE' THEN
        PERFORM sync_career_from_training_run(NEW, OLD);
    ELSE
        PERFORM sync_career_from_training_run(NEW, NULL);
    END IF;
    RETURN NULL;
EXCEPTION WHEN OTHERS THEN
    RAISE WARNING 'trg_sync_career_from_training_run failed for run_id=%: %', COALESCE(NEW.run_id, OLD.run_id), SQLERRM;
    RETURN NULL;
END
$$;

DROP TRIGGER IF EXISTS trg_sync_career_from_training_run ON training_runs;

CREATE TRIGGER trg_sync_career_from_training_run
    AFTER INSERT OR UPDATE OR DELETE ON training_runs
    FOR EACH ROW EXECUTE FUNCTION trg_sync_career_from_training_run();

DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'honsemoe') THEN
        GRANT SELECT ON careers, career_checks TO honsemoe;
    END IF;
    IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'umamoe_analytics') THEN
        GRANT SELECT ON careers, career_checks TO umamoe_analytics;
    END IF;
END
$$;
