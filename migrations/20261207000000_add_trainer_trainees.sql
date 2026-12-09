-- Owned trainees (character cards) uploaded by umamoe-companion from game memory.

ALTER TABLE companion_sync_prefs
    ADD COLUMN IF NOT EXISTS sync_trainees BOOLEAN NOT NULL DEFAULT TRUE;

-- One list per account and server region, since a Global and a JP account can share an id.
-- Awakening starts at 1 and tops out at 5, the range umamoe-ingest accepts.
CREATE TABLE IF NOT EXISTS trainer_trainees (
    account_id VARCHAR(255) NOT NULL,
    region VARCHAR(16) NOT NULL DEFAULT 'global' CHECK (region IN ('global', 'jp')),
    card_id INT NOT NULL,
    talent_level SMALLINT NOT NULL DEFAULT 1 CHECK (talent_level BETWEEN 1 AND 5),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (account_id, region, card_id)
);
