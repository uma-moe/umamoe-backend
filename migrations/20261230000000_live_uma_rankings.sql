-- Idempotent mirror of umamoe-workers migration 014_live_uma_rankings.sql, so either service
-- can deploy first. The workers write every one of these tables.
-- Uma leaderboards that are kept up to date instead of being rebuilt as a whole.
--
-- All four tables are derived from uma_archives. They are UNLOGGED, so a crash empties them
-- together, and the missing uma_rankings_sync row makes the management worker fill them
-- again.

-- Every archived uma of the ranked trainers. The unique key is also the order of the outfit
-- boards: read backwards it lists one outfit from the highest rating down.
CREATE UNLOGGED TABLE IF NOT EXISTS uma_rankings (
    viewer_id BIGINT NOT NULL,
    card_id INTEGER NOT NULL,
    rank_score INTEGER NOT NULL,
    effective_sp INTEGER,
    speed INTEGER,
    stamina INTEGER,
    power INTEGER,
    guts INTEGER,
    wiz INTEGER,
    PRIMARY KEY (viewer_id, card_id),
    UNIQUE (card_id, rank_score, viewer_id)
);

-- One row per ranked trainer with the best value of every sort and the outfit that reached
-- it. Each unique key is the order of one global board.
CREATE UNLOGGED TABLE IF NOT EXISTS uma_rankings_best (
    viewer_id BIGINT PRIMARY KEY,
    rank_score INTEGER NOT NULL,
    rank_score_card_id INTEGER NOT NULL,
    effective_sp INTEGER,
    effective_sp_card_id INTEGER,
    speed INTEGER,
    speed_card_id INTEGER,
    stamina INTEGER,
    stamina_card_id INTEGER,
    power INTEGER,
    power_card_id INTEGER,
    guts INTEGER,
    guts_card_id INTEGER,
    wiz INTEGER,
    wiz_card_id INTEGER,
    UNIQUE (rank_score, viewer_id),
    UNIQUE (effective_sp, viewer_id),
    UNIQUE (speed, viewer_id),
    UNIQUE (stamina, viewer_id),
    UNIQUE (power, viewer_id),
    UNIQUE (guts, viewer_id),
    UNIQUE (wiz, viewer_id)
);

-- Trainers whose archive or ban changed since they were ranked. The archive writer adds
-- them in the statement that stores the archive.
CREATE UNLOGGED TABLE IF NOT EXISTS uma_rankings_pending (
    viewer_id BIGINT PRIMARY KEY,
    queued_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Progress of the pass over all archives, which runs once for the first fill and again when
-- skill prices change. next_viewer_id is NULL when the pass is done.
CREATE UNLOGGED TABLE IF NOT EXISTS uma_rankings_sync (
    singleton BOOLEAN PRIMARY KEY DEFAULT TRUE CHECK (singleton),
    prices_hash BIGINT,
    next_viewer_id BIGINT,
    synced_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- The leaderboards that were rebuilt as a whole. Everything in them came from uma_archives.
DROP TABLE IF EXISTS uma_rankings_a, uma_rankings_b, uma_rankings_state;
