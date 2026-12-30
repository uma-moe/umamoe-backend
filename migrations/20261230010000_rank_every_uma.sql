-- Mirror of the table that umamoe-workers migration 014_live_uma_rankings.sql adds, so either
-- service can deploy first. The workers fill it and create the indexes the global boards use.

-- How many ranked umas have each value of a sort. The global boards list every uma, so ranks
-- and late pages come from adding these up instead of counting the umas.
CREATE UNLOGGED TABLE IF NOT EXISTS uma_rankings_counts (
    sort TEXT NOT NULL,
    value INTEGER NOT NULL,
    umas BIGINT NOT NULL,
    PRIMARY KEY (sort, value)
) WITH (fillfactor = 50);

-- The global boards list every uma now instead of each trainer's best one.
DROP TABLE IF EXISTS uma_rankings_best;
