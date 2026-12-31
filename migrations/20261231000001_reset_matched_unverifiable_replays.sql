UPDATE race_replays
SET sim_status = 'pending',
    sim_validation = NULL,
    overview_due = NOW(),
    updated_at = NOW()
WHERE sim_status = 'unverifiable'
  AND sim_validation->>'reason' = 'validation_status:matched';
