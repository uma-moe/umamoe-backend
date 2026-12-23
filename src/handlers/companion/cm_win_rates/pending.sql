WITH candidates AS (
    SELECT r.account_id, r.cm_id, r.round_no,
           CASE WHEN f.race->>'race_num' ~ '^[1-9][0-9]?$' THEN (f.race->>'race_num')::smallint END AS race_num,
           f.race AS source, NULL::uuid AS replay_id, NULL::text AS r2_key,
           NULL::jsonb AS setup_json, r.recorded_at AS recorded_at
    FROM trainer_cm_results r
    CROSS JOIN LATERAL jsonb_array_elements(
        CASE WHEN jsonb_typeof(team_json->'races') = 'array' THEN team_json->'races' ELSE '[]' END
    ) AS f(race)
    WHERE f.race#>'{runners,0,speed}' IS NOT NULL OR f.race#>'{race_horse_data_array,0,speed}' IS NOT NULL
    UNION ALL
    -- Missing slot fields are filled from the stored setup or recording before simulation.
    SELECT r.account_id, COALESCE(r.cm_id, 0), COALESCE(r.round_no, 0)::smallint, COALESCE(r.race_num, 0)::smallint,
           summary, replay_id, r2_key, setup_json, r.recorded_at
    FROM race_replays r
    WHERE (r.setup_json IS NOT NULL OR ($5 AND r.r2_key IS NOT NULL))
      AND r.race_kind IN ('cm', 'champions_meeting')
      AND (r.r2_size_bytes IS NULL OR r.r2_size_bytes BETWEEN 1 AND 8388608)
      AND ($7::timestamptz IS NULL OR r.updated_at >= $7)
)
SELECT c.*, owner.user_id
FROM candidates c
JOIN LATERAL (
    SELECT user_id FROM linked_accounts l
    WHERE l.account_id = c.account_id AND verification_status = 'verified'
      AND EXISTS (
          SELECT 1 FROM companion_sessions s WHERE s.user_id = l.user_id
          AND s.last_used_at IS NOT NULL AND s.revoked_at IS NULL AND 'companion:ingest' = ANY(s.scopes)
      )
    ORDER BY user_id LIMIT 1
) owner ON TRUE
LEFT JOIN companion_sync_prefs p ON p.account_id = c.account_id
WHERE (c.account_id,c.cm_id,c.round_no,c.race_num,COALESCE(c.replay_id,'00000000-0000-0000-0000-000000000000'::uuid)) > ($1,$2,$3,$4,$6)
  AND c.race_num IS NOT NULL
  AND COALESCE(p.sync_cm_results,TRUE)
  AND (c.replay_id IS NULL OR COALESCE(p.sync_replays,TRUE))
  AND NOT EXISTS (
      SELECT 1 FROM trainer_cm_win_rates s
      WHERE (s.account_id,s.cm_id,s.round_no,s.race_num) = (c.account_id,c.cm_id,c.round_no,c.race_num)
        OR s.replay_id = c.replay_id
  )
ORDER BY c.account_id,c.cm_id,c.round_no,c.race_num,c.replay_id NULLS FIRST
LIMIT 16
