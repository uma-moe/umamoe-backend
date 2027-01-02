CREATE TABLE IF NOT EXISTS support_decks (
    deck_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    account_id VARCHAR(255) NOT NULL,
    region VARCHAR(16) NOT NULL DEFAULT 'global' CHECK (region IN ('global', 'jp')),
    user_id_owner UUID,
    name TEXT NOT NULL,
    note TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (account_id, region, name)
);

CREATE INDEX IF NOT EXISTS idx_support_decks_account
    ON support_decks (account_id, region, updated_at DESC);

CREATE INDEX IF NOT EXISTS idx_support_decks_owner
    ON support_decks (user_id_owner)
    WHERE user_id_owner IS NOT NULL;

CREATE TABLE IF NOT EXISTS support_deck_slots (
    deck_id UUID NOT NULL REFERENCES support_decks (deck_id) ON DELETE CASCADE,
    position SMALLINT NOT NULL,
    role SMALLINT NOT NULL,
    kind SMALLINT,
    support_card_ids INT[] NOT NULL DEFAULT '{}',
    why TEXT,
    PRIMARY KEY (deck_id, position)
);
