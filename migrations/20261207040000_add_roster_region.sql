-- The support roster is kept per account and server region, like trainer_trainees, since a
-- Global and a JP account can share an id. Rows stored before this default to Global.

ALTER TABLE trainer_support_roster
    ADD COLUMN IF NOT EXISTS region VARCHAR(16) NOT NULL DEFAULT 'global'
        CHECK (region IN ('global', 'jp'));

ALTER TABLE trainer_support_roster DROP CONSTRAINT IF EXISTS trainer_support_roster_pkey;
ALTER TABLE trainer_support_roster ADD PRIMARY KEY (account_id, region, support_card_id);
