SET LOCAL lock_timeout = '5s';

UPDATE race_replays
SET race_kind = 'cm',
    owner_overview = NULL,
    overview_due = '-infinity',
    updated_at = NOW()
WHERE race_kind = 'room_match'
  AND race_id BETWEEN 600000 AND 609999;
