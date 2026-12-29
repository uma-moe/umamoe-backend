-- Idempotent mirror of umamoe-workers migration 012_uma_archives.sql, so either service can
-- deploy first. The workers write every one of these tables.
-- Trainer archives (the best uma of every outfit from friend/search) and the
-- leaderboards built from them.
--
-- uma_archives holds one row per active trainer. card_ids and rank_scores are parallel
-- arrays, best uma first. They stay inline, so rebuilding the leaderboards never reads
-- data, which TOAST moves out of line. data is the compressed rest of the archive; the
-- format is documented in umamoe-workers/crates/umamoe-core/src/uma_archive.rs.
CREATE TABLE IF NOT EXISTS uma_archives (
    viewer_id BIGINT PRIMARY KEY,
    observed_at TIMESTAMPTZ NOT NULL,
    content_hash BIGINT NOT NULL,
    card_ids INTEGER[] NOT NULL,
    rank_scores INTEGER[] NOT NULL,
    data BYTEA NOT NULL
);

-- Two copies of the leaderboards: readers use the active one while the management
-- worker rebuilds the other on its interval. board_card_id 0 is the global board with
-- each trainer's best uma; every other board ranks one outfit. The tables are UNLOGGED
-- because they can always be rebuilt from uma_archives.
CREATE UNLOGGED TABLE IF NOT EXISTS uma_rankings_a (
    viewer_id BIGINT NOT NULL,
    board_card_id INTEGER NOT NULL,
    position INTEGER NOT NULL,
    rank INTEGER NOT NULL,
    card_id INTEGER NOT NULL,
    rank_score INTEGER NOT NULL,
    PRIMARY KEY (board_card_id, position),
    UNIQUE (viewer_id, board_card_id)
);

CREATE UNLOGGED TABLE IF NOT EXISTS uma_rankings_b (
    viewer_id BIGINT NOT NULL,
    board_card_id INTEGER NOT NULL,
    position INTEGER NOT NULL,
    rank INTEGER NOT NULL,
    card_id INTEGER NOT NULL,
    rank_score INTEGER NOT NULL,
    PRIMARY KEY (board_card_id, position),
    UNIQUE (viewer_id, board_card_id)
);

CREATE TABLE IF NOT EXISTS uma_rankings_state (
    singleton BOOLEAN PRIMARY KEY DEFAULT TRUE CHECK (singleton),
    active_table TEXT NOT NULL CHECK (active_table IN ('a', 'b')),
    refreshed_at TIMESTAMPTZ NOT NULL
);
