-- Daily locked log scores on training_runs and companion_public_best_runs (expand-only, safe on shared beta/prod DB).
-- Newly completed runs start unlocked (NULL) and display a preliminary score against the latest
-- daily log-scores-v1 cutoffs. At the daily 08:00 UTC batch (matching CM daily freeze),
-- umamoe-statistics locks historical_log_score + log_score_locked_at once (never overwritten)
-- and updates current_log_score daily as community submissions shift percentiles.
-- Concurrent indexes on training_runs live in 20261223010004_companion_concurrent_indexes.sql.

SET LOCAL lock_timeout = '5s';

ALTER TABLE training_runs
    ADD COLUMN IF NOT EXISTS historical_log_score SMALLINT
        CHECK (historical_log_score IS NULL OR (historical_log_score >= 0 AND historical_log_score <= 100)),
    ADD COLUMN IF NOT EXISTS historical_log_score_runs INT
        CHECK (historical_log_score_runs IS NULL OR historical_log_score_runs >= 0),
    ADD COLUMN IF NOT EXISTS current_log_score SMALLINT
        CHECK (current_log_score IS NULL OR (current_log_score >= 0 AND current_log_score <= 100)),
    ADD COLUMN IF NOT EXISTS log_score_locked_at TIMESTAMPTZ;

ALTER TABLE companion_public_best_runs
    ADD COLUMN IF NOT EXISTS historical_log_score SMALLINT,
    ADD COLUMN IF NOT EXISTS historical_log_score_runs INT,
    ADD COLUMN IF NOT EXISTS current_log_score SMALLINT,
    ADD COLUMN IF NOT EXISTS log_score_locked_at TIMESTAMPTZ;
