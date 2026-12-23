WITH candidates AS (
    SELECT r.account_id, r.run_id, r.card_id, r.scenario_id, r.rank_score AS score,
           r.completed_at, ({identified_trainer}) AS claimed
    FROM training_runs r
    LEFT JOIN trainer t ON $5::text IS NOT NULL AND t.account_id = r.account_id
    LEFT JOIN user_privacy_settings p ON p.account_id = r.account_id
    LEFT JOIN companion_sync_prefs s ON s.account_id = r.account_id
    WHERE r.status = 'completed' AND r.rank_score > 0 AND r.run_mode = $9
      AND {discoverable_run}
      AND {filters}
), best AS (
    SELECT DISTINCT ON (account_id) *
    FROM candidates
    -- Anonymous scores cannot be used to search for a trainer or reconstruct a deck.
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
       r.region, r.turn_count, r.completed_at, r.final_stats, r.deck, {score_cols}build.*
FROM ranked b
-- Join the full public share only for identified winners on the selected page.
LEFT JOIN training_runs r ON b.claimed AND r.run_id = b.run_id AND r.account_id = b.account_id
LEFT JOIN trainer t ON t.account_id = r.account_id
LEFT JOIN user_privacy_settings p ON p.account_id = r.account_id
{build_join} ON {veteran_visible} AND {full_replay}
ORDER BY b.newest DESC NULLS LAST, b.score DESC, b.account_id
