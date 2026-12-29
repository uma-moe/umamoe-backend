-- Idempotent mirror of umamoe-workers migration 013_uma_ranking_sorts.sql, so either service
-- can deploy first.
-- What the uma leaderboards can be sorted by besides the rating. The values are empty until
-- the next rebuild fills them.
--
-- Each outfit board is sorted by these columns when it is read. The global board shows
-- another uma of the same trainer for every sort, so each has its own board:
-- board_card_id -1 effective_sp, -2 speed, -3 stamina, -4 power, -5 guts, -6 wiz.
ALTER TABLE uma_rankings_a
    ADD COLUMN IF NOT EXISTS effective_sp INTEGER,
    ADD COLUMN IF NOT EXISTS speed INTEGER,
    ADD COLUMN IF NOT EXISTS stamina INTEGER,
    ADD COLUMN IF NOT EXISTS power INTEGER,
    ADD COLUMN IF NOT EXISTS guts INTEGER,
    ADD COLUMN IF NOT EXISTS wiz INTEGER;
ALTER TABLE uma_rankings_b
    ADD COLUMN IF NOT EXISTS effective_sp INTEGER,
    ADD COLUMN IF NOT EXISTS speed INTEGER,
    ADD COLUMN IF NOT EXISTS stamina INTEGER,
    ADD COLUMN IF NOT EXISTS power INTEGER,
    ADD COLUMN IF NOT EXISTS guts INTEGER,
    ADD COLUMN IF NOT EXISTS wiz INTEGER;
