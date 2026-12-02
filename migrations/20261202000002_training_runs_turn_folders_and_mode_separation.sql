-- Separate manual vs independent run folders and support per-turn R2 storage under turns/

ALTER TABLE training_runs
    ADD COLUMN IF NOT EXISTS region VARCHAR(16) NOT NULL DEFAULT 'global' CHECK (region IN ('global', 'jp')),
    ADD COLUMN IF NOT EXISTS status VARCHAR(16) NOT NULL DEFAULT 'completed' CHECK (status IN ('in_progress', 'completed', 'abandoned')),
    ADD COLUMN IF NOT EXISTS turn_count INT NOT NULL DEFAULT 0 CHECK (turn_count >= 0),
    ADD COLUMN IF NOT EXISTS last_turn INT,
    ADD COLUMN IF NOT EXISTS r2_prefix TEXT,
    ADD COLUMN IF NOT EXISTS r2_turns_prefix TEXT,
    ADD COLUMN IF NOT EXISTS rollup_counted BOOLEAN NOT NULL DEFAULT TRUE;

ALTER TABLE training_runs
    DROP CONSTRAINT IF EXISTS chk_training_runs_mode_integrity;

ALTER TABLE training_runs
    ADD CONSTRAINT chk_training_runs_mode_integrity CHECK (
        (run_mode = 'manual' AND ((r2_turns_prefix IS NOT NULL) OR (has_turn_log = TRUE AND r2_key IS NOT NULL)))
        OR
        (run_mode = 'independent' AND has_turn_log = FALSE AND r2_turns_prefix IS NULL AND r2_archived_key IS NULL AND share_scope = 'summary_only')
    );

DROP INDEX IF EXISTS idx_training_runs_compaction;

CREATE INDEX IF NOT EXISTS idx_training_runs_compaction
    ON training_runs (created_at, account_id)
    WHERE run_mode = 'manual'
      AND status = 'completed'
      AND has_turn_log = TRUE
      AND r2_archived_key IS NULL
      AND (r2_turns_prefix IS NOT NULL OR r2_key IS NOT NULL);

CREATE INDEX IF NOT EXISTS idx_training_runs_account_mode_created
    ON training_runs (account_id, run_mode, created_at DESC);
