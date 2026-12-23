-- Normalize frequently queried companion fields out of JSONB (expand-only, safe on shared beta/prod DB).
-- Concurrent indexes on existing live tables live in 20261223010004_companion_concurrent_indexes.sql (-- no-transaction).

SET LOCAL lock_timeout = '5s';

ALTER TABLE companion_sync_prefs
    ADD COLUMN IF NOT EXISTS sync_economy BOOLEAN NOT NULL DEFAULT TRUE;

-- 1. Normalized columns and single-object log key on training_runs
ALTER TABLE training_runs
    ADD COLUMN IF NOT EXISTS deck_card_ids INT[] NOT NULL DEFAULT '{}',
    ADD COLUMN IF NOT EXISTS deck_limit_breaks SMALLINT[],
    ADD COLUMN IF NOT EXISTS speed SMALLINT,
    ADD COLUMN IF NOT EXISTS stamina SMALLINT,
    ADD COLUMN IF NOT EXISTS power SMALLINT,
    ADD COLUMN IF NOT EXISTS guts SMALLINT,
    ADD COLUMN IF NOT EXISTS wit SMALLINT,
    ADD COLUMN IF NOT EXISTS total_stats INT,
    ADD COLUMN IF NOT EXISTS blue_stars SMALLINT,
    ADD COLUMN IF NOT EXISTS pink_stars SMALLINT,
    ADD COLUMN IF NOT EXISTS talent_level SMALLINT,
    ADD COLUMN IF NOT EXISTS effective_sp INT,
    ADD COLUMN IF NOT EXISTS final_skill_ids INT[],
    ADD COLUMN IF NOT EXISTS r2_log_key TEXT,
    ADD COLUMN IF NOT EXISTS compaction_due TIMESTAMPTZ;

ALTER TABLE training_runs
    DROP CONSTRAINT IF EXISTS chk_training_runs_mode_integrity;

ALTER TABLE training_runs
    ADD CONSTRAINT chk_training_runs_mode_integrity CHECK (
        (run_mode = 'manual' AND ((r2_turns_prefix IS NOT NULL) OR (r2_log_key IS NOT NULL) OR (has_turn_log = TRUE AND r2_key IS NOT NULL)))
        OR
        (run_mode = 'independent' AND has_turn_log = FALSE AND r2_turns_prefix IS NULL AND r2_log_key IS NULL AND r2_archived_key IS NULL AND share_scope = 'summary_only')
    ) NOT VALID;

-- Backfill normalized training_runs columns from existing JSONB fields
UPDATE training_runs r
SET
    deck_card_ids = COALESCE((
        SELECT ARRAY(
            SELECT DISTINCT card_id
            FROM (
                SELECT CASE
                    WHEN jsonb_typeof(elem) = 'number' AND elem::text ~ '^[1-9][0-9]{0,8}$' THEN (elem::text)::int
                    WHEN jsonb_typeof(elem) = 'object' AND COALESCE(elem->>'support_card_id', elem->>'card_id', elem->>'id') ~ '^[1-9][0-9]{0,8}$'
                        THEN COALESCE(elem->>'support_card_id', elem->>'card_id', elem->>'id')::int
                    ELSE NULL
                END AS card_id
                FROM jsonb_array_elements(CASE WHEN jsonb_typeof(r.deck) = 'array' THEN r.deck ELSE '[]'::jsonb END) AS elem
            ) extracted
            WHERE card_id IS NOT NULL
        )
    ), '{}'),
    speed = CASE
        WHEN COALESCE(r.final_stats->'speed', r.final_stats->0)::text ~ '^[0-9]{1,5}$'
            THEN LEAST(32767, (COALESCE(r.final_stats->'speed', r.final_stats->0)::text)::int)::smallint
    END,
    stamina = CASE
        WHEN COALESCE(r.final_stats->'stamina', r.final_stats->1)::text ~ '^[0-9]{1,5}$'
            THEN LEAST(32767, (COALESCE(r.final_stats->'stamina', r.final_stats->1)::text)::int)::smallint
    END,
    power = CASE
        WHEN COALESCE(r.final_stats->'power', r.final_stats->2)::text ~ '^[0-9]{1,5}$'
            THEN LEAST(32767, (COALESCE(r.final_stats->'power', r.final_stats->2)::text)::int)::smallint
    END,
    guts = CASE
        WHEN COALESCE(r.final_stats->'guts', r.final_stats->3)::text ~ '^[0-9]{1,5}$'
            THEN LEAST(32767, (COALESCE(r.final_stats->'guts', r.final_stats->3)::text)::int)::smallint
    END,
    wit = CASE
        WHEN COALESCE(NULLIF(r.final_stats->'wit', 'null'::jsonb), r.final_stats->'wiz', r.final_stats->4)::text ~ '^[0-9]{1,5}$'
            THEN LEAST(32767, (COALESCE(NULLIF(r.final_stats->'wit', 'null'::jsonb), r.final_stats->'wiz', r.final_stats->4)::text)::int)::smallint
    END,
    blue_stars = CASE
        WHEN r.sparks->>'blue_stars' IN ('1', '2', '3') THEN (r.sparks->>'blue_stars')::smallint
    END,
    pink_stars = CASE
        WHEN r.sparks->>'pink_stars' IN ('1', '2', '3') THEN (r.sparks->>'pink_stars')::smallint
    END,
    compaction_due = CASE
        WHEN r.run_mode = 'manual' AND r.status = 'completed' AND r.has_turn_log = TRUE
             AND r.r2_log_key IS NULL
             AND (r.r2_turns_prefix IS NOT NULL OR r.r2_key IS NOT NULL OR r.r2_archived_key IS NOT NULL)
            THEN COALESCE(r.compaction_due, NOW())
        ELSE r.compaction_due
    END
WHERE r.deck_card_ids = '{}'
   OR r.total_stats IS NULL
   OR (r.blue_stars IS NULL AND r.sparks ? 'blue_stars')
   OR (r.pink_stars IS NULL AND r.sparks ? 'pink_stars')
   OR (r.run_mode = 'manual' AND r.status = 'completed' AND r.has_turn_log = TRUE AND r.r2_log_key IS NULL AND r.compaction_due IS NULL);

UPDATE training_runs
SET total_stats = speed::int + stamina::int + power::int + guts::int + wit::int
WHERE total_stats IS NULL
  AND speed IS NOT NULL
  AND stamina IS NOT NULL
  AND power IS NOT NULL
  AND guts IS NOT NULL
  AND wit IS NOT NULL;

-- 2. Direct region storage on CM and Event tables + replace expensive 4-table view
ALTER TABLE trainer_cm_results
    ADD COLUMN IF NOT EXISTS region VARCHAR(16) CHECK (region IS NULL OR region IN ('global', 'jp'));

WITH inferred_regions AS (
    SELECT cm.account_id, CASE WHEN COUNT(*) = 1 THEN MIN(server.region)::varchar(16) END AS region
    FROM (SELECT DISTINCT account_id FROM trainer_cm_results WHERE region IS NULL) cm
    CROSS JOIN (VALUES ('global'), ('jp')) AS server(region)
    WHERE EXISTS (
        SELECT 1 FROM trainer_inventory_sync i
        WHERE i.account_id = cm.account_id AND i.region = server.region
    ) OR EXISTS (
        SELECT 1 FROM trainer_loh_results l
        WHERE l.account_id = cm.account_id AND l.region = server.region
    ) OR EXISTS (
        SELECT 1 FROM training_runs t
        WHERE t.account_id = cm.account_id AND t.region = server.region
    ) OR EXISTS (
        SELECT 1 FROM trainer_play_rewards p
        WHERE p.account_id = cm.account_id AND p.region = server.region
    )
    GROUP BY cm.account_id
)
UPDATE trainer_cm_results r
SET region = i.region
FROM inferred_regions i
WHERE r.account_id = i.account_id
  AND r.region IS NULL
  AND i.region IS NOT NULL;

CREATE OR REPLACE VIEW trainer_cm_results_with_region AS
SELECT account_id, cm_id, round_no, league, group_id, wins, losses,
       final_rank, team_json, recorded_at, updated_at, region::varchar AS region
FROM trainer_cm_results;

ALTER TABLE trainer_cm_chara_stats
    ADD COLUMN IF NOT EXISTS region VARCHAR(16) NOT NULL DEFAULT 'global' CHECK (region IN ('global', 'jp'));

ALTER TABLE trainer_event_records
    ADD COLUMN IF NOT EXISTS region VARCHAR(16) NOT NULL DEFAULT 'global' CHECK (region IN ('global', 'jp'));

-- 3. Precomputed LoH team record & top cards on trainer_loh_results
ALTER TABLE trainer_loh_results
    ADD COLUMN IF NOT EXISTS team_wins BIGINT,
    ADD COLUMN IF NOT EXISTS team_losses BIGINT,
    ADD COLUMN IF NOT EXISTS top_card_ids INT[] NOT NULL DEFAULT '{}';

WITH loh_team AS (
    SELECT c.account_id, c.heroes_id,
           SUM(c.rank_count_1)::bigint AS wins,
           (SUM(c.rank_count_1::bigint + c.rank_count_2 + c.rank_count_3 + c.rank_count_unplaced) / 3)::bigint
               - SUM(c.rank_count_1)::bigint AS losses
    FROM trainer_loh_chara_stats c
    GROUP BY c.account_id, c.heroes_id
    HAVING COUNT(*) FILTER (WHERE (c.rank_count_1::bigint + c.rank_count_2 + c.rank_count_3 + c.rank_count_unplaced) > 0) >= 3
       AND MIN(LEAST(c.rank_count_1, c.rank_count_2, c.rank_count_3, c.rank_count_unplaced)) >= 0
       AND SUM(c.rank_count_1::bigint + c.rank_count_2 + c.rank_count_3 + c.rank_count_unplaced) % 3 = 0
       AND MAX(c.rank_count_1::bigint + c.rank_count_2 + c.rank_count_3 + c.rank_count_unplaced)
           <= SUM(c.rank_count_1::bigint + c.rank_count_2 + c.rank_count_3 + c.rank_count_unplaced) / 3
       AND GREATEST(SUM(c.rank_count_1), SUM(c.rank_count_2), SUM(c.rank_count_3))
           <= SUM(c.rank_count_1::bigint + c.rank_count_2 + c.rank_count_3 + c.rank_count_unplaced) / 3
), loh_cards AS (
    SELECT account_id, heroes_id,
           ARRAY(
               SELECT c2.card_id
               FROM trainer_loh_chara_stats c2
               WHERE c2.account_id = r.account_id AND c2.heroes_id = r.heroes_id AND c2.card_id > 0
               ORDER BY c2.rank_count_1 DESC, c2.trained_chara_id
               LIMIT 3
           ) AS cards
    FROM trainer_loh_results r
)
UPDATE trainer_loh_results r
SET team_wins = t.wins,
    team_losses = t.losses,
    top_card_ids = COALESCE(lc.cards, '{}')
FROM loh_cards lc
LEFT JOIN loh_team t ON t.account_id = lc.account_id AND t.heroes_id = lc.heroes_id
WHERE r.account_id = lc.account_id AND r.heroes_id = lc.heroes_id;

-- 4. CM win rates read optimization (indexes created concurrently in 20261223010004)
ALTER TABLE trainer_cm_win_rates
    ADD COLUMN IF NOT EXISTS has_mood_draw_source BOOLEAN NOT NULL DEFAULT FALSE;

UPDATE trainer_cm_win_rates w
SET has_mood_draw_source = (
    w.replay_input IS NOT NULL
    OR w.replay_id IS NOT NULL
    OR EXISTS (
        SELECT 1
        FROM trainer_cm_results t
        CROSS JOIN LATERAL jsonb_array_elements(
            CASE WHEN jsonb_typeof(t.team_json->'races') = 'array' THEN t.team_json->'races' ELSE '[]'::jsonb END
        ) AS entries(race)
        WHERE t.account_id = w.account_id
          AND t.cm_id = w.cm_id
          AND t.round_no = w.round_no
          AND race->>'race_num' = w.race_num::text
          AND (race#>'{runners,0,speed}' IS NOT NULL OR race#>'{race_horse_data_array,0,speed}' IS NOT NULL)
    )
)
WHERE w.has_mood_draw_source = FALSE;
