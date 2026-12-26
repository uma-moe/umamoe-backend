-- Tracks unique saved turn numbers per manual run so umamoe-ingest can compute
-- exact turn_count across cross-PC and out-of-order uploads without listing R2.
-- Expand-only, metadata-only in Postgres 11+, safe on the shared beta/prod DB.

SET LOCAL lock_timeout = '5s';

ALTER TABLE training_runs
    ADD COLUMN IF NOT EXISTS saved_turns SMALLINT[] NOT NULL DEFAULT '{}';
