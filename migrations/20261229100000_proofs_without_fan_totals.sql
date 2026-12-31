-- Public totals are only stored in trainer. A proof keeps the one total it waits for until it is
-- settled. fan_readings and the old columns go once no running version uses them.
ALTER TABLE trainer_link_proofs
    ADD COLUMN IF NOT EXISTS expected_fans BIGINT,
    ADD COLUMN IF NOT EXISTS proven BOOLEAN;

UPDATE trainer_link_proofs
SET proven = ABS(fans_after - fans_before - career_fans) <= 1
WHERE proven IS NULL AND fans_after IS NOT NULL AND fans_before IS NOT NULL;
