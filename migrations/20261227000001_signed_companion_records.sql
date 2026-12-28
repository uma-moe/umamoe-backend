-- Whether a record came from signed uploads only. Ingest sets it. Everything older stays unsigned.
SET LOCAL lock_timeout = '5s';

ALTER TABLE training_runs
    ADD COLUMN IF NOT EXISTS signed BOOLEAN NOT NULL DEFAULT FALSE;
ALTER TABLE race_replays
    ADD COLUMN IF NOT EXISTS signed BOOLEAN NOT NULL DEFAULT FALSE;
