CREATE TABLE trainer_cm_win_rates (
    account_id VARCHAR(255) NOT NULL,
    user_id UUID NOT NULL,
    cm_id INT NOT NULL CHECK (cm_id > 0),
    round_no SMALLINT NOT NULL CHECK (round_no BETWEEN 1 AND 3),
    race_num SMALLINT NOT NULL CHECK (race_num BETWEEN 1 AND CASE WHEN round_no = 3 THEN 1 ELSE 40 END),
    replay_id UUID REFERENCES race_replays (replay_id) ON DELETE CASCADE,
    runners JSONB NOT NULL CHECK (jsonb_array_length(runners) = 9),
    replay_input JSONB CHECK (replay_input IS NULL OR jsonb_typeof(replay_input->'recorded_seed') = 'number'),
    won BOOLEAN NOT NULL,
    team_wins SMALLINT NOT NULL CHECK (team_wins BETWEEN 0 AND 1000),
    runs SMALLINT NOT NULL CHECK (runs = 1000),
    PRIMARY KEY (account_id, cm_id, round_no, race_num),
    UNIQUE (replay_id),
    FOREIGN KEY (user_id, account_id) REFERENCES linked_accounts (user_id, account_id) ON DELETE CASCADE
);
