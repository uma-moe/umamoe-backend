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
    SELECT r.account_id, COALESCE(r.cm_id, 0), COALESCE(r.round_no, 0)::smallint, COALESCE(r.race_num, 0)::smallint,
           CASE
               WHEN r.extra IS NOT NULL AND (r.extra ? 'summary') AND jsonb_typeof(r.extra->'summary') <> 'object'
                   THEN r.extra->'summary'
               ELSE jsonb_strip_nulls(jsonb_build_object(
                   'cm_id', CASE WHEN r.extra IS NOT NULL AND r.extra->'summary_omit' ? 'cm_id' THEN NULL ELSE r.cm_id END,
                   'round_no', CASE WHEN r.extra IS NOT NULL AND r.extra->'summary_omit' ? 'round_no' THEN NULL ELSE r.round_no END,
                   'race_num', CASE WHEN r.extra IS NOT NULL AND r.extra->'summary_omit' ? 'race_num' THEN NULL ELSE r.race_num END,
                   'room_id', CASE WHEN r.extra IS NOT NULL AND r.extra->'summary_omit' ? 'room_id' THEN NULL ELSE r.room_id END,
                   'course_id', CASE WHEN r.extra IS NOT NULL AND r.extra->'summary_omit' ? 'course_id' THEN NULL ELSE r.course_id END,
                   'random_seed', CASE WHEN r.extra IS NOT NULL AND r.extra->'summary_omit' ? 'random_seed' THEN NULL ELSE r.random_seed END,
                   'own_gates', r.own_gates
               )) || COALESCE(CASE WHEN jsonb_typeof(r.extra->'summary') = 'object' THEN r.extra->'summary' END, '{}'::jsonb)
           END AS source,
           r.replay_id, r.recording_key AS r2_key, NULL::jsonb AS setup_json, r.recorded_at
    FROM races r
    LEFT JOIN race_setups rs ON rs.replay_id = r.replay_id
    WHERE (rs.replay_id IS NOT NULL OR ($5 AND r.recording_key IS NOT NULL))
      AND r.race_kind IN ('cm', 'champions_meeting')
      AND (r.recording_bytes IS NULL OR r.recording_bytes BETWEEN 1 AND 8388608)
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
