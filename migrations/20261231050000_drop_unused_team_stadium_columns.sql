SET LOCAL lock_timeout = '5s';

ALTER TABLE IF EXISTS team_stadium
    DROP COLUMN IF EXISTS parent_factors_10,
    DROP COLUMN IF EXISTS parent_factors_11,
    DROP COLUMN IF EXISTS parent_factors_12,
    DROP COLUMN IF EXISTS parent_factors_20,
    DROP COLUMN IF EXISTS parent_factors_21,
    DROP COLUMN IF EXISTS parent_factors_22,
    DROP COLUMN IF EXISTS proper_running_style_front,
    DROP COLUMN IF EXISTS proper_running_style_pace,
    DROP COLUMN IF EXISTS proper_running_style_late,
    DROP COLUMN IF EXISTS proper_running_style_end;
