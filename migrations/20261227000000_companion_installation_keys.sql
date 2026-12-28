-- Umapyon signs its uploads with a key of its own. Only the public half is stored, so nothing in
-- this table lets anyone upload. Such a session has no token.
ALTER TABLE companion_sessions
    ALTER COLUMN token_hash DROP NOT NULL,
    ADD COLUMN public_key BYTEA UNIQUE CHECK (octet_length(public_key) = 32),
    ADD CONSTRAINT companion_sessions_one_credential
        CHECK ((token_hash IS NULL) <> (public_key IS NULL));

-- Users in here cannot upload with any key or token.
CREATE TABLE IF NOT EXISTS companion_bans (
    user_id UUID PRIMARY KEY REFERENCES users(id) ON DELETE CASCADE,
    reason TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
