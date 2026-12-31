WITH candidates AS (
    SELECT r.account_id, r.run_id, r.card_id, r.scenario_id, r.rank_score::bigint AS score,
           r.completed_at, ({identified_trainer}) AS claimed
    FROM careers r
    LEFT JOIN trainer t ON $5::text IS NOT NULL AND t.account_id = r.account_id
    LEFT JOIN user_privacy_settings p ON p.account_id = r.account_id
    LEFT JOIN companion_sync_prefs s ON s.account_id = r.account_id
    WHERE r.status = 'completed' AND r.rank_score > 0 AND r.run_mode = $9
      AND {discoverable_run}
      AND {filters}
), best AS (
    SELECT DISTINCT ON (account_id) *
    FROM candidates
    WHERE claimed OR ($5::text IS NULL AND $8::int IS NULL)
    ORDER BY account_id, score DESC, completed_at ASC, run_id
), ranked AS (
    SELECT best.*, RANK() OVER (ORDER BY score DESC) AS position, COUNT(*) OVER () AS total,
           CASE WHEN $6 AND claimed THEN completed_at END AS newest
    FROM best
    ORDER BY newest DESC NULLS LAST, score DESC, account_id
    LIMIT {page_size} OFFSET $7
)
SELECT b.position, b.total, b.score, b.card_id, b.scenario_id,
       NULL::bigint AS titles, NULL::bigint AS trophies, NULL::int[] AS completionist_trainee_ids,
       r.account_id, t.name, r.run_id::text AS share_id, COALESCE(({full_replay}), FALSE) AS full_log,
       r.region, r.turn_count::int AS turn_count, r.completed_at,
       r.historical_log_score, r.historical_log_score_runs, r.current_log_score, r.log_score_locked_at,
       (r.run_id IS NOT NULL) AS has_career_row,
       r.speed, r.stamina, r.power, r.guts, r.wit, r.deck_card_ids, r.extra,
       build.*
FROM ranked b
LEFT JOIN careers r ON b.claimed AND r.run_id = b.run_id AND r.account_id = b.account_id
LEFT JOIN trainer t ON t.account_id = r.account_id
LEFT JOIN user_privacy_settings p ON p.account_id = r.account_id
{build_join} ON {veteran_visible} AND {full_replay}
ORDER BY b.newest DESC NULLS LAST, b.score DESC, b.account_id
