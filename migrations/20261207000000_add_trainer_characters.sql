-- Owned trainees (character cards) uploaded by umamoe-companion from game memory.

ALTER TABLE companion_sync_prefs
    ADD COLUMN IF NOT EXISTS sync_characters BOOLEAN NOT NULL DEFAULT TRUE;

CREATE TABLE IF NOT EXISTS trainer_characters (
    account_id VARCHAR(255) NOT NULL,
    card_id INT NOT NULL,
    talent_level SMALLINT NOT NULL DEFAULT 0,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (account_id, card_id)
);
