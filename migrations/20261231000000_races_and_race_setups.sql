CREATE TABLE IF NOT EXISTS races (
    replay_id UUID PRIMARY KEY,
    account_id VARCHAR(255) NOT NULL,
    race_kind VARCHAR(32) NOT NULL,
    race_id BIGINT,
    cm_id INTEGER,
    round_no SMALLINT,
    race_num SMALLINT,
    room_id BIGINT,
    course_id INTEGER,
    random_seed INTEGER,
    recorded_at TIMESTAMPTZ(0) NOT NULL,
    created_at TIMESTAMPTZ(0) NOT NULL,
    updated_at TIMESTAMPTZ(0) NOT NULL,

    has_overview BOOLEAN NOT NULL DEFAULT FALSE,
    overview_due TIMESTAMPTZ(0) NOT NULL,
    race_instance_id INTEGER,
    distance SMALLINT,
    runner_count SMALLINT,
    won BOOLEAN,
    best_rank SMALLINT,
    best_card_id INTEGER,
    winner_card_id INTEGER,
    margin_ms INTEGER,
    average_finish_ms INTEGER,
    lineup_card_ids INTEGER[],
    lineup_ranks SMALLINT[],
    rounds SMALLINT,
    total_score BIGINT,
    own_gates SMALLINT[],
    extra JSONB,

    sim_status VARCHAR(16) NOT NULL,
    sim_engine_build VARCHAR(64),
    sim_verified_at TIMESTAMPTZ(0),
    sim_validation JSONB,
    signed BOOLEAN NOT NULL,
    race_room BYTEA,
    race_print BYTEA,
    race_findings TEXT[],
    race_confirmed BOOLEAN NOT NULL,

    recording_key TEXT,
    recording_bytes BIGINT,

    share_id VARCHAR(32),
    visibility VARCHAR(16) NOT NULL CHECK (visibility IN ('private', 'unlisted', 'public')),
    redact_trainer BOOLEAN NOT NULL,
    auto_shared BOOLEAN NOT NULL,
    sharing_decided BOOLEAN NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_races_account ON races (account_id, recorded_at DESC, replay_id);
CREATE UNIQUE INDEX IF NOT EXISTS idx_races_share ON races (share_id) WHERE share_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_races_room ON races (race_room) WHERE race_room IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_races_cm ON races (account_id, cm_id, round_no, recorded_at, replay_id)
    WHERE race_kind IN ('cm', 'champions_meeting') AND cm_id > 0;
CREATE INDEX IF NOT EXISTS idx_races_cm_updated ON races (updated_at, account_id, replay_id)
    WHERE race_kind IN ('cm', 'champions_meeting');
CREATE INDEX IF NOT EXISTS idx_races_due ON races (overview_due, recorded_at DESC, replay_id)
    WHERE sim_status = 'pending' OR NOT has_overview;

CREATE TABLE IF NOT EXISTS race_dictionaries (
    dictionary_id SMALLINT PRIMARY KEY CHECK (dictionary_id > 0),
    data BYTEA NOT NULL,
    created_at TIMESTAMPTZ(0) NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS race_setups (
    replay_id UUID PRIMARY KEY,
    format SMALLINT NOT NULL,
    dictionary_id SMALLINT REFERENCES race_dictionaries (dictionary_id),
    setup BYTEA NOT NULL
);
ALTER TABLE race_setups ALTER COLUMN setup SET STORAGE EXTERNAL;

CREATE OR REPLACE FUNCTION race_jsonb_smallint(val JSONB)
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

CREATE OR REPLACE FUNCTION race_jsonb_int(val JSONB)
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

CREATE OR REPLACE FUNCTION race_jsonb_bigint(val JSONB)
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

CREATE OR REPLACE FUNCTION race_jsonb_bool(val JSONB)
RETURNS BOOLEAN LANGUAGE SQL IMMUTABLE AS $$
    SELECT CASE
        WHEN val IS NOT NULL AND jsonb_typeof(val) = 'boolean'
        THEN (val::text)::boolean
        ELSE NULL
    END
$$;

CREATE OR REPLACE FUNCTION race_jsonb_is_exact_bigint(val JSONB, expected BIGINT)
RETURNS BOOLEAN LANGUAGE SQL IMMUTABLE AS $$
    SELECT val IS NOT NULL
       AND expected IS NOT NULL
       AND jsonb_typeof(val) = 'number'
       AND val::text ~ '^-?[0-9]+$'
       AND (val::text)::numeric = expected::numeric
$$;

CREATE OR REPLACE FUNCTION race_jsonb_int_array(val JSONB)
RETURNS INTEGER[] LANGUAGE SQL IMMUTABLE AS $$
    SELECT CASE
        WHEN val IS NOT NULL
             AND jsonb_typeof(val) = 'array'
             AND NOT EXISTS (
                 SELECT 1
                 FROM jsonb_array_elements(val) AS elem
                 WHERE race_jsonb_int(elem) IS NULL
             )
        THEN ARRAY(
            SELECT race_jsonb_int(elem)
            FROM jsonb_array_elements(val) AS elem
        )
        ELSE NULL
    END
$$;

CREATE OR REPLACE FUNCTION race_jsonb_smallint_array(val JSONB, allow_nulls BOOLEAN)
RETURNS SMALLINT[] LANGUAGE SQL IMMUTABLE AS $$
    SELECT CASE
        WHEN val IS NOT NULL
             AND jsonb_typeof(val) = 'array'
             AND NOT EXISTS (
                 SELECT 1
                 FROM jsonb_array_elements(val) AS elem
                 WHERE NOT (
                     (allow_nulls AND jsonb_typeof(elem) = 'null')
                     OR race_jsonb_smallint(elem) IS NOT NULL
                 )
             )
        THEN ARRAY(
            SELECT CASE
                WHEN jsonb_typeof(elem) = 'null' THEN NULL::smallint
                ELSE race_jsonb_smallint(elem)
            END
            FROM jsonb_array_elements(val) AS elem
        )
        ELSE NULL
    END
$$;

CREATE OR REPLACE FUNCTION sync_race_from_replay(src race_replays)
RETURNS VOID LANGUAGE plpgsql AS $$
DECLARE
    v_has_overview BOOLEAN := src.owner_overview IS NOT NULL;
    v_race_instance_id INTEGER := NULL;
    v_distance SMALLINT := NULL;
    v_runner_count SMALLINT := NULL;
    v_won BOOLEAN := NULL;
    v_best_rank SMALLINT := NULL;
    v_best_card_id INTEGER := NULL;
    v_winner_card_id INTEGER := NULL;
    v_margin_ms INTEGER := NULL;
    v_average_finish_ms INTEGER := NULL;
    v_lineup_card_ids INTEGER[] := NULL;
    v_lineup_ranks SMALLINT[] := NULL;
    v_rounds SMALLINT := NULL;
    v_total_score BIGINT := NULL;
    v_own_gates SMALLINT[] := NULL;
    v_summary_extra JSONB := NULL;
    v_overview_extra JSONB := NULL;
    v_summary_omit TEXT[] := ARRAY[]::TEXT[];
    v_overview_omit TEXT[] := ARRAY[]::TEXT[];
    v_extra JSONB := NULL;
    v_kv RECORD;
BEGIN
    IF src.owner_overview IS NOT NULL THEN
        IF jsonb_typeof(src.owner_overview) = 'object' THEN
            v_race_instance_id := race_jsonb_int(src.owner_overview->'race_instance_id');
            v_distance := race_jsonb_smallint(src.owner_overview->'distance');
            v_runner_count := race_jsonb_smallint(src.owner_overview->'runner_count');
            v_won := race_jsonb_bool(src.owner_overview->'won');
            v_best_rank := race_jsonb_smallint(src.owner_overview->'best_rank');
            v_best_card_id := race_jsonb_int(src.owner_overview->'best_card_id');
            v_winner_card_id := race_jsonb_int(src.owner_overview->'winner_card_id');
            v_margin_ms := race_jsonb_int(src.owner_overview->'margin_ms');
            v_average_finish_ms := race_jsonb_int(src.owner_overview->'average_finish_ms');
            v_lineup_card_ids := race_jsonb_int_array(src.owner_overview->'lineup_card_ids');
            v_lineup_ranks := race_jsonb_smallint_array(src.owner_overview->'lineup_ranks', TRUE);
            v_rounds := race_jsonb_smallint(src.owner_overview->'rounds');
            v_total_score := race_jsonb_bigint(src.owner_overview->'total_score');

            v_overview_extra := '{}'::jsonb;
            FOR v_kv IN SELECT key, value FROM jsonb_each(src.owner_overview)
            LOOP
                IF (v_kv.key = 'race_instance_id' AND v_race_instance_id IS NOT NULL)
                    OR (v_kv.key = 'distance' AND v_distance IS NOT NULL)
                    OR (v_kv.key = 'runner_count' AND v_runner_count IS NOT NULL)
                    OR (v_kv.key = 'won' AND v_won IS NOT NULL)
                    OR (v_kv.key = 'best_rank' AND v_best_rank IS NOT NULL)
                    OR (v_kv.key = 'best_card_id' AND v_best_card_id IS NOT NULL)
                    OR (v_kv.key = 'winner_card_id' AND v_winner_card_id IS NOT NULL)
                    OR (v_kv.key = 'margin_ms' AND v_margin_ms IS NOT NULL)
                    OR (v_kv.key = 'average_finish_ms' AND v_average_finish_ms IS NOT NULL)
                    OR (v_kv.key = 'lineup_card_ids' AND v_lineup_card_ids IS NOT NULL)
                    OR (v_kv.key = 'lineup_ranks' AND v_lineup_ranks IS NOT NULL)
                    OR (v_kv.key = 'rounds' AND v_rounds IS NOT NULL)
                    OR (v_kv.key = 'total_score' AND v_total_score IS NOT NULL)
                    OR (v_kv.key = 'course_id' AND race_jsonb_is_exact_bigint(v_kv.value, src.course_id::bigint))
                THEN
                    CONTINUE;
                END IF;
                v_overview_extra := v_overview_extra || jsonb_build_object(v_kv.key, v_kv.value);
            END LOOP;
            IF v_overview_extra = '{}'::jsonb THEN
                v_overview_extra := NULL;
            END IF;

            IF src.course_id IS NOT NULL AND NOT (src.owner_overview ? 'course_id') THEN
                v_overview_omit := array_append(v_overview_omit, 'course_id');
            END IF;
        ELSE
            v_overview_extra := src.owner_overview;
        END IF;
    END IF;

    IF src.summary IS NOT NULL THEN
        IF jsonb_typeof(src.summary) = 'object' THEN
            v_own_gates := race_jsonb_smallint_array(src.summary->'own_gates', FALSE);
            v_summary_extra := '{}'::jsonb;
            FOR v_kv IN SELECT key, value FROM jsonb_each(src.summary)
            LOOP
                IF (v_kv.key = 'own_gates' AND v_own_gates IS NOT NULL)
                    OR (v_kv.key = 'cm_id' AND race_jsonb_is_exact_bigint(v_kv.value, src.cm_id::bigint))
                    OR (v_kv.key = 'round_no' AND race_jsonb_is_exact_bigint(v_kv.value, src.round_no::bigint))
                    OR (v_kv.key = 'race_num' AND race_jsonb_is_exact_bigint(v_kv.value, src.race_num::bigint))
                    OR (v_kv.key = 'room_id' AND race_jsonb_is_exact_bigint(v_kv.value, src.room_id))
                    OR (v_kv.key = 'course_id' AND race_jsonb_is_exact_bigint(v_kv.value, src.course_id::bigint))
                    OR (v_kv.key = 'random_seed' AND race_jsonb_is_exact_bigint(v_kv.value, src.random_seed::bigint))
                THEN
                    CONTINUE;
                END IF;
                v_summary_extra := v_summary_extra || jsonb_build_object(v_kv.key, v_kv.value);
            END LOOP;
            IF v_summary_extra = '{}'::jsonb THEN
                v_summary_extra := NULL;
            END IF;

            IF src.cm_id IS NOT NULL AND NOT (src.summary ? 'cm_id') THEN
                v_summary_omit := array_append(v_summary_omit, 'cm_id');
            END IF;
            IF src.round_no IS NOT NULL AND NOT (src.summary ? 'round_no') THEN
                v_summary_omit := array_append(v_summary_omit, 'round_no');
            END IF;
            IF src.race_num IS NOT NULL AND NOT (src.summary ? 'race_num') THEN
                v_summary_omit := array_append(v_summary_omit, 'race_num');
            END IF;
            IF src.room_id IS NOT NULL AND NOT (src.summary ? 'room_id') THEN
                v_summary_omit := array_append(v_summary_omit, 'room_id');
            END IF;
            IF src.course_id IS NOT NULL AND NOT (src.summary ? 'course_id') THEN
                v_summary_omit := array_append(v_summary_omit, 'course_id');
            END IF;
            IF src.random_seed IS NOT NULL AND NOT (src.summary ? 'random_seed') THEN
                v_summary_omit := array_append(v_summary_omit, 'random_seed');
            END IF;
        ELSE
            v_summary_extra := src.summary;
        END IF;
    END IF;

    IF v_summary_extra IS NOT NULL
        OR v_overview_extra IS NOT NULL
        OR COALESCE(array_length(v_summary_omit, 1), 0) > 0
        OR COALESCE(array_length(v_overview_omit, 1), 0) > 0
    THEN
        v_extra := '{}'::jsonb;
        IF v_summary_extra IS NOT NULL THEN
            v_extra := v_extra || jsonb_build_object('summary', v_summary_extra);
        END IF;
        IF v_overview_extra IS NOT NULL THEN
            v_extra := v_extra || jsonb_build_object('overview', v_overview_extra);
        END IF;
        IF COALESCE(array_length(v_summary_omit, 1), 0) > 0 THEN
            v_extra := v_extra || jsonb_build_object('summary_omit', to_jsonb(v_summary_omit));
        END IF;
        IF COALESCE(array_length(v_overview_omit, 1), 0) > 0 THEN
            v_extra := v_extra || jsonb_build_object('overview_omit', to_jsonb(v_overview_omit));
        END IF;
    END IF;

    INSERT INTO races (
        replay_id, account_id, race_kind, race_id, cm_id, round_no, race_num,
        room_id, course_id, random_seed, recorded_at, created_at, updated_at,
        has_overview, overview_due, race_instance_id, distance, runner_count,
        won, best_rank, best_card_id, winner_card_id, margin_ms, average_finish_ms,
        lineup_card_ids, lineup_ranks, rounds, total_score, own_gates, extra,
        sim_status, sim_engine_build, sim_verified_at, sim_validation, signed,
        race_room, race_print, race_findings, race_confirmed,
        recording_key, recording_bytes,
        share_id, visibility, redact_trainer, auto_shared, sharing_decided
    )
    VALUES (
        src.replay_id, src.account_id, src.race_kind, src.race_id, src.cm_id, src.round_no, src.race_num,
        src.room_id, src.course_id, src.random_seed, src.recorded_at, src.created_at, src.updated_at,
        v_has_overview, src.overview_due, v_race_instance_id, v_distance, v_runner_count,
        v_won, v_best_rank, v_best_card_id, v_winner_card_id, v_margin_ms, v_average_finish_ms,
        v_lineup_card_ids, v_lineup_ranks, v_rounds, v_total_score, v_own_gates, v_extra,
        src.sim_status, src.sim_engine_build, src.sim_verified_at, src.sim_validation, src.signed,
        src.race_room, src.race_print, src.race_findings, src.race_confirmed,
        src.r2_key, src.r2_size_bytes,
        src.share_id, src.visibility, src.redact_trainer, src.auto_shared, src.sharing_decided
    )
    ON CONFLICT (replay_id) DO UPDATE SET
        account_id = EXCLUDED.account_id,
        race_kind = EXCLUDED.race_kind,
        race_id = EXCLUDED.race_id,
        cm_id = EXCLUDED.cm_id,
        round_no = EXCLUDED.round_no,
        race_num = EXCLUDED.race_num,
        room_id = EXCLUDED.room_id,
        course_id = EXCLUDED.course_id,
        random_seed = EXCLUDED.random_seed,
        recorded_at = EXCLUDED.recorded_at,
        created_at = EXCLUDED.created_at,
        updated_at = EXCLUDED.updated_at,
        has_overview = EXCLUDED.has_overview,
        overview_due = EXCLUDED.overview_due,
        race_instance_id = EXCLUDED.race_instance_id,
        distance = EXCLUDED.distance,
        runner_count = EXCLUDED.runner_count,
        won = EXCLUDED.won,
        best_rank = EXCLUDED.best_rank,
        best_card_id = EXCLUDED.best_card_id,
        winner_card_id = EXCLUDED.winner_card_id,
        margin_ms = EXCLUDED.margin_ms,
        average_finish_ms = EXCLUDED.average_finish_ms,
        lineup_card_ids = EXCLUDED.lineup_card_ids,
        lineup_ranks = EXCLUDED.lineup_ranks,
        rounds = EXCLUDED.rounds,
        total_score = EXCLUDED.total_score,
        own_gates = EXCLUDED.own_gates,
        extra = EXCLUDED.extra,
        sim_status = EXCLUDED.sim_status,
        sim_engine_build = EXCLUDED.sim_engine_build,
        sim_verified_at = EXCLUDED.sim_verified_at,
        sim_validation = EXCLUDED.sim_validation,
        signed = EXCLUDED.signed,
        race_room = EXCLUDED.race_room,
        race_print = EXCLUDED.race_print,
        race_findings = EXCLUDED.race_findings,
        race_confirmed = EXCLUDED.race_confirmed,
        recording_key = EXCLUDED.recording_key,
        recording_bytes = EXCLUDED.recording_bytes,
        share_id = EXCLUDED.share_id,
        visibility = EXCLUDED.visibility,
        redact_trainer = EXCLUDED.redact_trainer,
        auto_shared = EXCLUDED.auto_shared,
        sharing_decided = EXCLUDED.sharing_decided;
END
$$;

CREATE OR REPLACE FUNCTION trg_sync_race_from_replay()
RETURNS TRIGGER LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'DELETE' THEN
        DELETE FROM race_setups WHERE replay_id = OLD.replay_id;
        DELETE FROM races WHERE replay_id = OLD.replay_id;
        RETURN NULL;
    END IF;

    IF TG_OP = 'UPDATE'
       AND NEW.replay_id IS NOT DISTINCT FROM OLD.replay_id
       AND NEW.account_id IS NOT DISTINCT FROM OLD.account_id
       AND NEW.race_kind IS NOT DISTINCT FROM OLD.race_kind
       AND NEW.race_id IS NOT DISTINCT FROM OLD.race_id
       AND NEW.cm_id IS NOT DISTINCT FROM OLD.cm_id
       AND NEW.round_no IS NOT DISTINCT FROM OLD.round_no
       AND NEW.race_num IS NOT DISTINCT FROM OLD.race_num
       AND NEW.room_id IS NOT DISTINCT FROM OLD.room_id
       AND NEW.course_id IS NOT DISTINCT FROM OLD.course_id
       AND NEW.random_seed IS NOT DISTINCT FROM OLD.random_seed
       AND NEW.recorded_at IS NOT DISTINCT FROM OLD.recorded_at
       AND NEW.created_at IS NOT DISTINCT FROM OLD.created_at
       AND NEW.updated_at IS NOT DISTINCT FROM OLD.updated_at
       AND NEW.owner_overview IS NOT DISTINCT FROM OLD.owner_overview
       AND NEW.overview_due IS NOT DISTINCT FROM OLD.overview_due
       AND NEW.summary IS NOT DISTINCT FROM OLD.summary
       AND NEW.sim_status IS NOT DISTINCT FROM OLD.sim_status
       AND NEW.sim_engine_build IS NOT DISTINCT FROM OLD.sim_engine_build
       AND NEW.sim_verified_at IS NOT DISTINCT FROM OLD.sim_verified_at
       AND NEW.sim_validation IS NOT DISTINCT FROM OLD.sim_validation
       AND NEW.signed IS NOT DISTINCT FROM OLD.signed
       AND NEW.race_room IS NOT DISTINCT FROM OLD.race_room
       AND NEW.race_print IS NOT DISTINCT FROM OLD.race_print
       AND NEW.race_findings IS NOT DISTINCT FROM OLD.race_findings
       AND NEW.race_confirmed IS NOT DISTINCT FROM OLD.race_confirmed
       AND NEW.r2_key IS NOT DISTINCT FROM OLD.r2_key
       AND NEW.r2_size_bytes IS NOT DISTINCT FROM OLD.r2_size_bytes
       AND NEW.share_id IS NOT DISTINCT FROM OLD.share_id
       AND NEW.visibility IS NOT DISTINCT FROM OLD.visibility
       AND NEW.redact_trainer IS NOT DISTINCT FROM OLD.redact_trainer
       AND NEW.auto_shared IS NOT DISTINCT FROM OLD.auto_shared
       AND NEW.sharing_decided IS NOT DISTINCT FROM OLD.sharing_decided
    THEN
        RETURN NULL;
    END IF;

    PERFORM sync_race_from_replay(NEW);
    RETURN NULL;
EXCEPTION WHEN OTHERS THEN
    RAISE WARNING 'trg_sync_race_from_replay failed for replay_id=%: %', COALESCE(NEW.replay_id, OLD.replay_id), SQLERRM;
    RETURN NULL;
END
$$;

DROP TRIGGER IF EXISTS trg_sync_race_from_replay ON race_replays;

CREATE TRIGGER trg_sync_race_from_replay
    AFTER INSERT OR UPDATE OR DELETE ON race_replays
    FOR EACH ROW EXECUTE FUNCTION trg_sync_race_from_replay();

DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'honsemoe') THEN
        GRANT SELECT ON races, race_dictionaries, race_setups TO honsemoe;
    END IF;
    IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'umamoe_analytics') THEN
        GRANT SELECT ON races, race_dictionaries, race_setups TO umamoe_analytics;
    END IF;
END
$$;
