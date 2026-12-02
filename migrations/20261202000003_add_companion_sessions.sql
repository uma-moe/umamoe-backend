-- Dedicated revocable companion upload sessions (no hard expiry; valid until revoked or user deleted).

CREATE TABLE IF NOT EXISTS companion_sessions (
    session_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    user_id UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    device_name VARCHAR(128) NOT NULL DEFAULT 'Companion Device',
    token_prefix VARCHAR(16) NOT NULL,
    token_hash CHAR(64) NOT NULL UNIQUE,
    scopes TEXT[] NOT NULL DEFAULT ARRAY['companion:ingest', 'companion:prefs'],
    created_ip TEXT,
    user_agent VARCHAR(256),
    last_used_at TIMESTAMPTZ,
    revoked_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_companion_sessions_user_active
    ON companion_sessions (user_id, created_at DESC)
    WHERE revoked_at IS NULL;

CREATE INDEX IF NOT EXISTS idx_companion_sessions_user_all
    ON companion_sessions (user_id, created_at DESC);
