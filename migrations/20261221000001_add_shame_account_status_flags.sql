ALTER TABLE viewer_suspicion_scores
    ADD COLUMN IF NOT EXISTS is_banned BOOLEAN NOT NULL DEFAULT FALSE,
    ADD COLUMN IF NOT EXISTS is_abandoned BOOLEAN NOT NULL DEFAULT FALSE,
    ADD COLUMN IF NOT EXISTS last_active_at TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS last_login_at TIMESTAMPTZ;

CREATE INDEX IF NOT EXISTS viewer_suspicion_scores_active_hall_idx
    ON viewer_suspicion_scores (suspicion_score DESC, max_session_seconds DESC)
    WHERE NOT is_banned AND NOT is_abandoned;
