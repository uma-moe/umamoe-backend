-- Ingest checks a run while it is played. See umamoe-ingest, src/ingest/run_check.
SET LOCAL lock_timeout = '5s';

ALTER TABLE training_runs
    ADD COLUMN IF NOT EXISTS signed BOOLEAN NOT NULL DEFAULT FALSE,
    ADD COLUMN IF NOT EXISTS received_at TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS log_check JSONB,
    ADD COLUMN IF NOT EXISTS log_verdict VARCHAR(16)
        CHECK (log_verdict IN ('passed', 'incomplete', 'failed')),
    ADD COLUMN IF NOT EXISTS log_findings TEXT[],
    ADD COLUMN IF NOT EXISTS log_prints INT[];

-- The time comes from us, not from the player. Runs finished before this migration have none, and
-- are neither shown as unverified nor removed.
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
