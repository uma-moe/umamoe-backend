BEGIN;

SET LOCAL lock_timeout = '10s';

DO $$
DECLARE
    v_schema text := current_schema();
    v_cm_wr regclass := to_regclass(format('%I.trainer_cm_win_rates', v_schema));
    v_races regclass := to_regclass(format('%I.races', v_schema));
    v_careers regclass := to_regclass(format('%I.careers', v_schema));
    v_replays regclass := to_regclass(format('%I.race_replays', v_schema));
    v_runs regclass := to_regclass(format('%I.training_runs', v_schema));
BEGIN
    IF v_careers IS NULL OR v_races IS NULL THEN
        RAISE EXCEPTION 'Part 2 preflight failed: careers and races tables must exist';
    END IF;

    IF v_cm_wr IS NOT NULL AND NOT EXISTS (
        SELECT 1
        FROM pg_constraint c
        WHERE c.conrelid = v_cm_wr
          AND c.contype = 'f'
          AND c.confrelid = v_races
          AND c.conkey = ARRAY[(
              SELECT attnum
              FROM pg_attribute
              WHERE attrelid = v_cm_wr
                AND attname = 'replay_id'
                AND NOT attisdropped
          )]
    ) THEN
        RAISE EXCEPTION 'Part 2 preflight failed: trainer_cm_win_rates.replay_id FK does not reference races';
    END IF;

    IF v_replays IS NOT NULL AND EXISTS (
        SELECT 1
        FROM pg_trigger
        WHERE tgrelid = v_replays
          AND tgname = 'trg_sync_race_from_replay'
          AND NOT tgisinternal
    ) THEN
        RAISE EXCEPTION 'Part 2 preflight failed: trg_sync_race_from_replay is still attached to race_replays';
    END IF;

    IF v_runs IS NOT NULL AND EXISTS (
        SELECT 1
        FROM pg_trigger
        WHERE tgrelid = v_runs
          AND tgname = 'trg_sync_career_from_training_run'
          AND NOT tgisinternal
    ) THEN
        RAISE EXCEPTION 'Part 2 preflight failed: trg_sync_career_from_training_run is still attached to training_runs';
    END IF;

    DROP FUNCTION IF EXISTS trg_sync_race_from_replay();
    IF v_replays IS NOT NULL THEN
        EXECUTE format('DROP FUNCTION IF EXISTS %I.sync_race_from_replay(%I.race_replays)', v_schema, v_schema);
    END IF;

    DROP FUNCTION IF EXISTS trg_sync_career_from_training_run();
    IF v_runs IS NOT NULL THEN
        EXECUTE format('DROP FUNCTION IF EXISTS %I.sync_career_from_training_run(%I.training_runs, %I.training_runs)', v_schema, v_schema, v_schema);
        EXECUTE format('DROP FUNCTION IF EXISTS %I.check_run_against_bots(%I.training_runs)', v_schema, v_schema);
        EXECUTE format('DROP FUNCTION IF EXISTS %I.compare_run_with_bot(%I.training_runs, jsonb)', v_schema, v_schema);
    END IF;
END
$$;

DROP TABLE IF EXISTS training_run_derived;
DROP TABLE IF EXISTS race_replays;
DROP TABLE IF EXISTS training_runs;
DROP TABLE IF EXISTS storage_copy_state;
DROP TABLE IF EXISTS storage_copy_failures;

DO $$
BEGIN
    RAISE NOTICE 'Issue #49 follow-up: once 20261229100000_proofs_without_fan_totals.sql has been verified with zero legacy readers/writers, manually run DROP TABLE IF EXISTS fan_readings and ALTER TABLE trainer_link_proofs DROP COLUMN IF EXISTS fans_before, DROP COLUMN IF EXISTS before_at, DROP COLUMN IF EXISTS fans_after, DROP COLUMN IF EXISTS after_at.';
END
$$;

COMMIT;
