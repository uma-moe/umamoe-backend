SET LOCAL lock_timeout = '5s';

CREATE TABLE IF NOT EXISTS career_races_waiting (
    replay_id UUID PRIMARY KEY,
    account_id VARCHAR(255) NOT NULL,
    run_id UUID,
    region VARCHAR(16) NOT NULL,
    turn SMALLINT,
    race_id INTEGER,
    recorded_at TIMESTAMPTZ(0) NOT NULL,
    signed BOOLEAN NOT NULL,
    sim_status VARCHAR(16) NOT NULL DEFAULT 'pending'
        CHECK (sim_status IN ('pending', 'verified', 'mismatch', 'unverifiable')),
    sim_engine_build VARCHAR(64),
    sim_validation JSONB,
    check_due TIMESTAMPTZ(0) NOT NULL DEFAULT date_trunc('second', NOW()),
    recording_key TEXT,
    setup BYTEA
);

CREATE INDEX IF NOT EXISTS idx_career_races_waiting_due
    ON career_races_waiting (check_due)
    WHERE sim_status = 'pending';

CREATE INDEX IF NOT EXISTS idx_career_races_waiting_run
    ON career_races_waiting (account_id, run_id);

CREATE TABLE IF NOT EXISTS career_race_files (
    file_id INTEGER GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    file_key TEXT NOT NULL UNIQUE,
    file_bytes BIGINT NOT NULL,
    race_count INTEGER NOT NULL,
    dirty_since TIMESTAMPTZ(0),
    created_at TIMESTAMPTZ(0) NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_career_race_files_dirty
    ON career_race_files (dirty_since)
    WHERE dirty_since IS NOT NULL;

CREATE TABLE IF NOT EXISTS career_race_sets (
    set_id UUID PRIMARY KEY,
    account_id VARCHAR(255) NOT NULL,
    is_career_known BOOLEAN NOT NULL,
    region VARCHAR(16) NOT NULL,
    recorded_at TIMESTAMPTZ(0) NOT NULL,
    signed BOOLEAN NOT NULL,
    replay_ids UUID[] NOT NULL,
    turns SMALLINT[] NOT NULL,
    race_ids INTEGER[] NOT NULL,
    ranks SMALLINT[] NOT NULL,
    file_id INTEGER NOT NULL REFERENCES career_race_files (file_id),
    block_offset BIGINT NOT NULL,
    block_bytes INTEGER NOT NULL,
    visibility VARCHAR(16) NOT NULL DEFAULT 'private'
        CHECK (visibility IN ('private', 'unlisted', 'public')),
    redact_trainer BOOLEAN NOT NULL DEFAULT FALSE,
    deleted_at TIMESTAMPTZ(0)
);

CREATE INDEX IF NOT EXISTS idx_career_race_sets_account
    ON career_race_sets (account_id, recorded_at DESC)
    WHERE deleted_at IS NULL;

CREATE INDEX IF NOT EXISTS idx_career_race_sets_file
    ON career_race_sets (file_id);

DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'honsemoe') THEN
        GRANT SELECT ON career_races_waiting, career_race_files, career_race_sets TO honsemoe;
    END IF;
    IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'umamoe_analytics') THEN
        GRANT SELECT ON career_races_waiting, career_race_files, career_race_sets TO umamoe_analytics;
    END IF;
END
$$;
