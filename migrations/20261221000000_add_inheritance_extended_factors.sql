-- Idempotent mirror of umamoe-workers migration 011_inheritance_extended_factors.sql
-- so umamoe-backend can select inheritance.extended_factors regardless of deploy order.
-- Each element encodes one spark upgrade as:
--   slot * 500000000 + original_base_factor_id * 10 + (final_factor_id % 10)
-- where slot is 0 = main (position_id 1), 1 = left (position_id 10), 2 = right (position_id 20).

ALTER TABLE inheritance
    ADD COLUMN IF NOT EXISTS extended_factors INTEGER[];
