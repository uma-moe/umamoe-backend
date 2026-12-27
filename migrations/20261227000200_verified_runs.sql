-- A finished run is verified once the trainer's public fan total has grown enough to hold it.
SET LOCAL lock_timeout = '5s';

ALTER TABLE training_runs
    ADD COLUMN IF NOT EXISTS signed BOOLEAN NOT NULL DEFAULT FALSE,
    ADD COLUMN IF NOT EXISTS received_at TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS fan_check VARCHAR(16)
        CHECK (fan_check IN ('counted', 'missing', 'unchecked', 'changed'));

-- The time comes from us, not from the player. Runs finished before this migration have none, and
-- are neither checked nor removed.
CREATE OR REPLACE FUNCTION note_finished_run() RETURNS TRIGGER
LANGUAGE plpgsql AS $$
BEGIN
    NEW.received_at := NOW();
    RETURN NEW;
END;
$$;

DROP TRIGGER IF EXISTS trg_note_finished_run ON training_runs;
CREATE TRIGGER trg_note_finished_run
    BEFORE INSERT ON training_runs
    FOR EACH ROW
    WHEN (NEW.status = 'completed')
    EXECUTE FUNCTION note_finished_run();

DROP TRIGGER IF EXISTS trg_note_run_finishes ON training_runs;
CREATE TRIGGER trg_note_run_finishes
    BEFORE UPDATE OF status ON training_runs
    FOR EACH ROW
    WHEN (NEW.status = 'completed' AND OLD.status IS DISTINCT FROM 'completed')
    EXECUTE FUNCTION note_finished_run();

-- A finished run can be uploaded again. Once it was checked, other results are another run.
-- A backfill that corrects these columns has to disable the trigger.
CREATE OR REPLACE FUNCTION note_changed_run() RETURNS TRIGGER
LANGUAGE plpgsql AS $$
BEGIN
    IF (OLD.trained_chara_id <> NEW.trained_chara_id
        OR OLD.card_id <> NEW.card_id
        OR OLD.scenario_id <> NEW.scenario_id
        OR OLD.rank_score <> NEW.rank_score
        OR OLD.speed <> NEW.speed
        OR OLD.stamina <> NEW.stamina
        OR OLD.power <> NEW.power
        OR OLD.guts <> NEW.guts
        OR OLD.wit <> NEW.wit
        OR OLD.blue_stars <> NEW.blue_stars
        OR OLD.pink_stars <> NEW.pink_stars
        OR (OLD.deck_card_ids <> '{}' AND OLD.deck_card_ids <> NEW.deck_card_ids)) THEN
        NEW.fan_check := 'changed';
    END IF;
    RETURN NEW;
END;
$$;

DROP TRIGGER IF EXISTS trg_note_changed_run ON training_runs;
CREATE TRIGGER trg_note_changed_run
    BEFORE UPDATE OF
        trained_chara_id, card_id, scenario_id, rank_score, speed, stamina, power, guts, wit,
        blue_stars, pink_stars, deck_card_ids
    ON training_runs
    FOR EACH ROW
    WHEN (OLD.fan_check IS NOT NULL)
    EXECUTE FUNCTION note_changed_run();

-- The public total up to which runs are settled. Growth nobody used yet stays for the next time.
CREATE TABLE IF NOT EXISTS fan_checkpoints (
    account_id VARCHAR(255) PRIMARY KEY,
    fans BIGINT NOT NULL,
    careers BIGINT,
    spare BIGINT NOT NULL DEFAULT 0,
    read_at TIMESTAMPTZ NOT NULL
);
