ALTER TABLE trainer_cm_win_rates
    ADD COLUMN dealt_team_wins SMALLINT CHECK (dealt_team_wins BETWEEN 0 AND runs);

-- Finals keep their recorded moods in both comparisons.
UPDATE trainer_cm_win_rates SET dealt_team_wins = team_wins WHERE round_no = 3;
