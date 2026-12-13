CREATE TABLE IF NOT EXISTS career_helper_selections (
    user_id UUID NOT NULL,
    account_id VARCHAR(255) NOT NULL,
    revision BIGINT NOT NULL CHECK (revision > 0),
    selection JSONB NOT NULL CHECK (jsonb_typeof(selection) = 'object'),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    -- Allow 1.5x the HTTP limit for whitespace in PostgreSQL's JSONB representation.
    CONSTRAINT career_helper_selection_size CHECK (octet_length(selection::text) <= 196608),
    PRIMARY KEY (user_id, account_id),
    FOREIGN KEY (user_id, account_id)
        REFERENCES linked_accounts (user_id, account_id) ON DELETE CASCADE
);