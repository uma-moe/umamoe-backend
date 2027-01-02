SET LOCAL lock_timeout = '5s';

ALTER TABLE careers
    ALTER COLUMN run_id SET DEFAULT gen_random_uuid(),
    ALTER COLUMN region SET DEFAULT 'global',
    ALTER COLUMN status SET DEFAULT 'completed',
    ALTER COLUMN created_at SET DEFAULT NOW(),
    ALTER COLUMN updated_at SET DEFAULT NOW(),
    ALTER COLUMN has_turn_log SET DEFAULT FALSE,
    ALTER COLUMN turn_count SET DEFAULT 0,
    ALTER COLUMN deck_card_ids SET DEFAULT '{}',
    ALTER COLUMN signed SET DEFAULT FALSE,
    ALTER COLUMN bot_verification SET DEFAULT 'unseen',
    ALTER COLUMN file_format SET DEFAULT 0,
    ALTER COLUMN visibility SET DEFAULT 'private',
    ALTER COLUMN share_scope SET DEFAULT 'summary_only',
    ALTER COLUMN redact_trainer SET DEFAULT FALSE,
    ALTER COLUMN auto_shared SET DEFAULT FALSE,
    ALTER COLUMN sharing_decided SET DEFAULT FALSE;

ALTER TABLE career_checks
    ALTER COLUMN saved_turns SET DEFAULT '{}',
    ALTER COLUMN rollup_counted SET DEFAULT FALSE;

ALTER TABLE races
    ALTER COLUMN replay_id SET DEFAULT gen_random_uuid(),
    ALTER COLUMN race_kind SET DEFAULT 'cm',
    ALTER COLUMN recorded_at SET DEFAULT NOW(),
    ALTER COLUMN created_at SET DEFAULT NOW(),
    ALTER COLUMN updated_at SET DEFAULT NOW(),
    ALTER COLUMN has_overview SET DEFAULT FALSE,
    ALTER COLUMN overview_due SET DEFAULT '-infinity',
    ALTER COLUMN sim_status SET DEFAULT 'pending',
    ALTER COLUMN signed SET DEFAULT FALSE,
    ALTER COLUMN race_confirmed SET DEFAULT FALSE,
    ALTER COLUMN visibility SET DEFAULT 'private',
    ALTER COLUMN redact_trainer SET DEFAULT FALSE,
    ALTER COLUMN auto_shared SET DEFAULT FALSE,
    ALTER COLUMN sharing_decided SET DEFAULT FALSE;

CREATE TABLE IF NOT EXISTS companion_uploader_reviews (
    account_id VARCHAR(255) PRIMARY KEY,
    mismatch_count INT NOT NULL CHECK (mismatch_count > 0),
    needs_review BOOLEAN NOT NULL GENERATED ALWAYS AS (mismatch_count >= 3) STORED,
    last_mismatch_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

DO $$
BEGIN
    IF to_regclass(format('%I.race_replays', current_schema())) IS NOT NULL THEN
        DROP TRIGGER IF EXISTS trg_sync_race_from_replay ON race_replays;
        DROP TRIGGER IF EXISTS race_replay_sharing_default ON race_replays;
    END IF;
    IF to_regclass(format('%I.training_runs', current_schema())) IS NOT NULL THEN
        DROP TRIGGER IF EXISTS trg_sync_career_from_training_run ON training_runs;
        DROP TRIGGER IF EXISTS training_run_sharing_default ON training_runs;
        DROP TRIGGER IF EXISTS training_run_bot_verification ON training_runs;
        DROP TRIGGER IF EXISTS training_run_new_mismatch ON training_runs;
        DROP TRIGGER IF EXISTS training_run_became_mismatch ON training_runs;
        DROP TRIGGER IF EXISTS trg_note_finished_run ON training_runs;
        DROP TRIGGER IF EXISTS trg_note_run_finishes ON training_runs;
    END IF;
END
$$;

CREATE OR REPLACE FUNCTION companion_default_visibility(trainer_id text)
RETURNS text LANGUAGE sql STABLE AS $$
    SELECT CASE
        WHEN NOT EXISTS (
            SELECT 1
            FROM linked_accounts l
            WHERE l.account_id = trainer_id
              AND l.verification_status = 'verified'
        ) THEN 'private'
        WHEN EXISTS (
            SELECT 1
            FROM user_privacy_settings p
            WHERE p.account_id = trainer_id
              AND (
                  p.profile_hidden
                  OR p.hidden_sections && ARRAY['private_new_uploads', 'private_new_runs', 'private_new_replays']
              )
        ) THEN 'private'
        WHEN EXISTS (
            SELECT 1
            FROM user_privacy_settings p
            WHERE p.account_id = trainer_id
              AND p.hidden_sections && ARRAY['unlisted_new_uploads', 'unlisted_new_runs', 'unlisted_new_replays']
        ) THEN 'unlisted'
        ELSE 'public'
    END
$$;

CREATE OR REPLACE FUNCTION set_run_sharing_default() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.sharing_decided THEN
        RETURN NEW;
    END IF;
    IF NEW.share_id IS NOT NULL OR NEW.visibility <> 'private' THEN
        NEW.sharing_decided := TRUE;
        RETURN NEW;
    END IF;
    IF NEW.status IS DISTINCT FROM 'completed' THEN
        RETURN NEW;
    END IF;

    IF TG_OP = 'UPDATE' AND OLD.status = 'completed' THEN
        RETURN NEW;
    END IF;

    NEW.sharing_decided := TRUE;
    NEW.visibility := companion_default_visibility(NEW.account_id);
    IF NEW.visibility <> 'private' THEN
        NEW.auto_shared := FALSE;
        NEW.redact_trainer := NEW.visibility = 'unlisted';
        NEW.share_id := NULL;
        NEW.share_scope := CASE WHEN NEW.run_mode = 'manual' AND NEW.has_turn_log AND NEW.turn_count > 0
            THEN 'full_replay' ELSE 'summary_only' END;
    END IF;
    RETURN NEW;
END
$$;

CREATE OR REPLACE FUNCTION set_replay_sharing_default() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.sharing_decided THEN
        RETURN NEW;
    END IF;

    NEW.sharing_decided := TRUE;
    IF NEW.visibility <> 'private' OR NEW.share_id IS NOT NULL THEN
        RETURN NEW;
    END IF;

    NEW.visibility := companion_default_visibility(NEW.account_id);
    IF NEW.visibility <> 'private' THEN
        NEW.auto_shared := FALSE;
        NEW.redact_trainer := NEW.visibility = 'unlisted';
        NEW.share_id := NULL;
    END IF;
    RETURN NEW;
END
$$;

CREATE OR REPLACE FUNCTION compare_run_with_bot(run careers, seen jsonb)
RETURNS text LANGUAGE sql STABLE AS $$
    SELECT CASE
        WHEN run.status <> 'completed' THEN 'unseen'
        WHEN run.region <> 'global' THEN 'unseen'
        WHEN bool_or(uploaded <> official) THEN 'mismatch'
        WHEN bool_and(COALESCE(uploaded = official, FALSE)) THEN 'verified'
        ELSE 'unseen'
    END
    FROM (
        SELECT uploaded, NULLIF(stored, '0') AS official
        FROM (VALUES
            (run.card_id::text, seen->>'card_id'),
            (run.scenario_id::text, seen->>'scenario_id'),
            (run.speed::text, seen->>'speed'),
            (run.stamina::text, seen->>'stamina'),
            (run.power::text, seen->>'power'),
            (run.guts::text, seen->>'guts'),
            (run.wit::text, seen->>'wiz'),
            (run.rank_score::text, seen->>'rank_score')
        ) AS raw(uploaded, stored)
    ) AS fields
$$;

CREATE OR REPLACE FUNCTION check_run_against_bots(run careers)
RETURNS text LANGUAGE plpgsql STABLE AS $$
DECLARE
    seen jsonb;
    result text := 'unseen';
BEGIN
    IF run.status <> 'completed' OR run.region <> 'global' OR run.trained_chara_id IS NULL
       OR run.account_id !~ '^[0-9]{1,18}$' THEN
        RETURN 'unseen';
    END IF;

    FOR seen IN
        SELECT to_jsonb(t) FROM team_stadium t
        WHERE t.trainer_id = run.account_id AND t.trained_chara_id = run.trained_chara_id
    LOOP
        result := compare_run_with_bot(run, seen);
        IF result = 'verified' THEN
            RETURN result;
        END IF;
    END LOOP;

    IF to_regclass('roombot_lobby_trained_charas') IS NOT NULL THEN
        SELECT c.trained_chara INTO seen FROM roombot_lobby_trained_charas c
        WHERE c.viewer_id = run.account_id::bigint AND c.trained_chara_id = run.trained_chara_id;
        IF FOUND AND compare_run_with_bot(run, seen) <> 'unseen' THEN
            result := compare_run_with_bot(run, seen);
        END IF;
    END IF;

    RETURN result;
EXCEPTION WHEN insufficient_privilege THEN
    RAISE WARNING 'Bot data is not readable, run % stays unseen', run.run_id;
    RETURN 'unseen';
END
$$;

CREATE OR REPLACE FUNCTION set_run_bot_verification() RETURNS trigger LANGUAGE plpgsql
SECURITY DEFINER SET search_path FROM CURRENT AS $$
BEGIN
    IF TG_OP = 'UPDATE' AND OLD.bot_verification <> 'unseen'
       AND (NEW.status, NEW.region, NEW.trained_chara_id, NEW.card_id, NEW.scenario_id,
            NEW.speed, NEW.stamina, NEW.power, NEW.guts, NEW.wit, NEW.rank_score)
           IS NOT DISTINCT FROM
           (OLD.status, OLD.region, OLD.trained_chara_id, OLD.card_id, OLD.scenario_id,
            OLD.speed, OLD.stamina, OLD.power, OLD.guts, OLD.wit, OLD.rank_score) THEN
        RETURN NEW;
    END IF;

    NEW.bot_verification := check_run_against_bots(NEW);
    NEW.bot_checked_at := CASE WHEN NEW.bot_verification <> 'unseen' THEN NOW() END;
    RETURN NEW;
END
$$;

CREATE OR REPLACE FUNCTION record_bot_veterans(seen jsonb)
RETURNS bigint LANGUAGE sql AS $$
    WITH checked AS (
        UPDATE careers r
        SET bot_verification = compare_run_with_bot(r, v.veteran), bot_checked_at = NOW()
        FROM jsonb_array_elements(seen) AS v(veteran)
        WHERE r.bot_verification = 'unseen'
          AND r.account_id = v.veteran->>'viewer_id'
          AND r.trained_chara_id = (v.veteran->>'trained_chara_id')::bigint
          AND compare_run_with_bot(r, v.veteran) <> 'unseen'
        RETURNING 1
    )
    SELECT COUNT(*) FROM checked
$$;

CREATE OR REPLACE FUNCTION count_run_mismatch() RETURNS trigger LANGUAGE plpgsql
SECURITY DEFINER SET search_path FROM CURRENT AS $$
BEGIN
    INSERT INTO companion_uploader_reviews AS review (account_id, mismatch_count)
    VALUES (NEW.account_id, 1)
    ON CONFLICT (account_id) DO UPDATE
        SET mismatch_count = review.mismatch_count + 1, last_mismatch_at = NOW();
    RETURN NULL;
END
$$;

CREATE OR REPLACE FUNCTION note_finished_run() RETURNS TRIGGER
LANGUAGE plpgsql AS $$
BEGIN
    NEW.received_at := NOW();
    RETURN NEW;
END;
$$;

DROP TRIGGER IF EXISTS career_sharing_default ON careers;
CREATE TRIGGER career_sharing_default
    BEFORE INSERT OR UPDATE OF status ON careers
    FOR EACH ROW EXECUTE FUNCTION set_run_sharing_default();

DROP TRIGGER IF EXISTS race_sharing_default ON races;
CREATE TRIGGER race_sharing_default
    BEFORE INSERT ON races
    FOR EACH ROW EXECUTE FUNCTION set_replay_sharing_default();

DROP TRIGGER IF EXISTS career_bot_verification ON careers;
CREATE TRIGGER career_bot_verification
    BEFORE INSERT OR UPDATE OF status, region, trained_chara_id, card_id, scenario_id,
        speed, stamina, power, guts, wit, rank_score ON careers
    FOR EACH ROW EXECUTE FUNCTION set_run_bot_verification();

DROP TRIGGER IF EXISTS career_new_mismatch ON careers;
CREATE TRIGGER career_new_mismatch
    AFTER INSERT ON careers
    FOR EACH ROW WHEN (NEW.bot_verification = 'mismatch')
    EXECUTE FUNCTION count_run_mismatch();

DROP TRIGGER IF EXISTS career_became_mismatch ON careers;
CREATE TRIGGER career_became_mismatch
    AFTER UPDATE ON careers
    FOR EACH ROW WHEN (NEW.bot_verification = 'mismatch' AND OLD.bot_verification <> 'mismatch')
    EXECUTE FUNCTION count_run_mismatch();

DROP TRIGGER IF EXISTS trg_note_finished_run ON careers;
CREATE TRIGGER trg_note_finished_run
    BEFORE INSERT ON careers
    FOR EACH ROW
    WHEN (NEW.status = 'completed')
    EXECUTE FUNCTION note_finished_run();

DROP TRIGGER IF EXISTS trg_note_run_finishes ON careers;
CREATE TRIGGER trg_note_run_finishes
    BEFORE UPDATE OF status ON careers
    FOR EACH ROW
    WHEN (NEW.status = 'completed' AND OLD.status IS DISTINCT FROM 'completed')
    EXECUTE FUNCTION note_finished_run();

DO $$
DECLARE
    v_conname text;
BEGIN
    IF to_regclass(format('%I.trainer_cm_win_rates', current_schema())) IS NULL
       OR to_regclass(format('%I.races', current_schema())) IS NULL THEN
        RETURN;
    END IF;

    FOR v_conname IN
        SELECT c.conname
        FROM pg_constraint c
        WHERE c.conrelid = to_regclass(format('%I.trainer_cm_win_rates', current_schema()))
          AND c.contype = 'f'
          AND c.confrelid <> to_regclass(format('%I.races', current_schema()))
          AND c.conkey = ARRAY[(
              SELECT attnum
              FROM pg_attribute
              WHERE attrelid = to_regclass(format('%I.trainer_cm_win_rates', current_schema()))
                AND attname = 'replay_id'
                AND NOT attisdropped
          )]
    LOOP
        EXECUTE format('ALTER TABLE trainer_cm_win_rates DROP CONSTRAINT %I', v_conname);
    END LOOP;

    IF NOT EXISTS (
        SELECT 1
        FROM pg_constraint c
        WHERE c.conrelid = to_regclass(format('%I.trainer_cm_win_rates', current_schema()))
          AND c.contype = 'f'
          AND c.confrelid = to_regclass(format('%I.races', current_schema()))
          AND c.conkey = ARRAY[(
              SELECT attnum
              FROM pg_attribute
              WHERE attrelid = to_regclass(format('%I.trainer_cm_win_rates', current_schema()))
                AND attname = 'replay_id'
                AND NOT attisdropped
          )]
    ) THEN
        ALTER TABLE trainer_cm_win_rates
            ADD CONSTRAINT trainer_cm_win_rates_replay_id_fkey
            FOREIGN KEY (replay_id) REFERENCES races (replay_id) ON DELETE CASCADE;
    END IF;
END
$$;

DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'honsemoe') THEN
        GRANT SELECT, INSERT, UPDATE, DELETE
            ON careers, career_checks, races, race_setups, race_dictionaries
            TO honsemoe;
    END IF;
    IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'umamoe_analytics') THEN
        GRANT SELECT
            ON careers, career_checks, races, race_setups, race_dictionaries
            TO umamoe_analytics;
        GRANT UPDATE (
            historical_log_score,
            historical_log_score_runs,
            current_log_score,
            log_score_locked_at
        ) ON careers TO umamoe_analytics;
    END IF;
END
$$;
