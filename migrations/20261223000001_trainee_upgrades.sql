ALTER TABLE trainer_trainees
    ADD COLUMN IF NOT EXISTS rarity SMALLINT CHECK (rarity BETWEEN 1 AND 5),
    ADD COLUMN IF NOT EXISTS hint_levels JSONB CHECK (
        jsonb_typeof(hint_levels) = 'array' AND jsonb_array_length(hint_levels) <= 32
    );
