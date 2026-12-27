-- An installation signs its uploads with a key of its own. Only the public half is stored, so
-- nothing in this table lets anyone upload. Such a session has no token.
ALTER TABLE companion_sessions
    ALTER COLUMN token_hash DROP NOT NULL,
    ADD COLUMN public_key BYTEA UNIQUE CHECK (octet_length(public_key) = 32),
    ADD CONSTRAINT companion_sessions_one_credential
        CHECK ((token_hash IS NULL) <> (public_key IS NULL));
