-- Ingest compares an uploaded race with its room and its runners. See umamoe-ingest,
-- src/ingest/race_check.
SET LOCAL lock_timeout = '5s';

ALTER TABLE race_replays
    ADD COLUMN IF NOT EXISTS signed BOOLEAN NOT NULL DEFAULT FALSE,
    ADD COLUMN IF NOT EXISTS race_room BYTEA,
    ADD COLUMN IF NOT EXISTS race_print BYTEA,
    ADD COLUMN IF NOT EXISTS race_findings TEXT[],
    ADD COLUMN IF NOT EXISTS race_confirmed BOOLEAN NOT NULL DEFAULT FALSE;
