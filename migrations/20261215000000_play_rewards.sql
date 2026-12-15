CREATE TABLE trainer_play_rewards (
    account_id VARCHAR(255) NOT NULL,
    region VARCHAR(16) NOT NULL CHECK (region IN ('global', 'jp')),
    capture_id VARCHAR(128) NOT NULL,
    source TEXT NOT NULL CHECK (source IN ('career_finish', 'team_trials', 'daily_race', 'jobs')),
    observed_at TIMESTAMPTZ NOT NULL,
    trained_chara_id BIGINT CHECK (trained_chara_id IS NULL OR (trained_chara_id > 0 AND source = 'career_finish')),
    results JSONB NOT NULL CHECK (jsonb_typeof(results) = 'array' AND jsonb_array_length(results) BETWEEN 1 AND 100),
    PRIMARY KEY (account_id, region, capture_id)
);

CREATE UNIQUE INDEX trainer_play_rewards_veteran ON trainer_play_rewards (account_id, region, trained_chara_id)
    WHERE trained_chara_id IS NOT NULL;
CREATE INDEX trainer_play_rewards_recent ON trainer_play_rewards (account_id, region, source, observed_at DESC, capture_id);
