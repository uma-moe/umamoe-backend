use super::{career_reads, community_stats::snapshot_optional, loh, RecordsViewer};
use crate::{errors::AppError, models::region::Region, name_search, AppState};
use axum::{
    extract::{Query, State},
    Json,
};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy)]
pub(super) enum Competition {
    Cm,
    Loh,
}

impl<'de> serde::Deserialize<'de> for Competition {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let raw = String::deserialize(deserializer)?;
        match raw.as_str() {
            "cm" => Ok(Self::Cm),
            "loh" => Ok(Self::Loh),
            other => Err(serde::de::Error::unknown_variant(other, &["cm", "loh"])),
        }
    }
}

#[derive(Deserialize)]
pub(super) struct Filter {
    pub(super) kind: Competition,
    pub(super) region: Option<Region>,
    pub(super) event: Option<i32>,
    pub(super) trainer: Option<String>,
    #[serde(default)]
    pub(super) finalists: bool,
    #[serde(default)]
    pub(super) offset: u32,
    pub(super) limit: Option<u32>,
}

#[derive(Serialize, sqlx::FromRow, Debug, PartialEq)]
pub(super) struct Report {
    account_id: Option<String>,
    name: Option<String>,
    event: i32,
    updated_at: chrono::DateTime<chrono::Utc>,
    wins: Option<i64>,
    losses: Option<i64>,
    cards: Vec<i32>,
    #[serde(flatten)]
    result: sqlx::types::Json<serde_json::Value>,
}

#[derive(Deserialize, Serialize)]
struct RegionEvents {
    all: Vec<i32>,
    global: Vec<i32>,
    jp: Vec<i32>,
}

#[derive(Deserialize, Serialize)]
struct CompetitionEventsSnapshot {
    cm: RegionEvents,
    loh: RegionEvents,
}

const LOH_ELIGIBLE: &str = r#"
    LEFT JOIN trainer t ON t.account_id = r.account_id
    LEFT JOIN user_privacy_settings p ON p.account_id = r.account_id
    LEFT JOIN companion_sync_prefs s ON s.account_id = r.account_id
    WHERE EXISTS (SELECT 1 FROM linked_accounts l
                  WHERE l.account_id = r.account_id AND l.verification_status = 'verified')
      AND ($2::varchar IS NULL OR COALESCE(r.region, 'global') = $2)
      AND COALESCE(s.allow_anon_aggregates, TRUE)
      AND NOT COALESCE(p.profile_hidden, FALSE)
      AND NOT COALESCE('leaderboards' = ANY(p.hidden_sections), FALSE)
      AND NOT COALESCE($1 = ANY(p.hidden_sections), FALSE)
"#;

pub(super) fn replay_regions_cte(
    use_new_race_tables: bool,
    use_new_career_tables: bool,
) -> &'static str {
    match (use_new_race_tables, use_new_career_tables) {
        (false, false) => {
            r#"
    replay_regions AS (
        SELECT rr.account_id,
               CASE WHEN COUNT(*) = 1 THEN MIN(server.region)::varchar(16) END AS region
        FROM (
            SELECT DISTINCT account_id
            FROM race_replays
            WHERE race_kind IN ('cm', 'champions_meeting')
              AND cm_id IS NOT NULL AND cm_id > 0
              AND owner_overview IS NOT NULL
              AND owner_overview ? 'won'
        ) rr
        CROSS JOIN (VALUES ('global'), ('jp')) AS server(region)
        WHERE EXISTS (
            SELECT 1 FROM trainer_inventory_sync i
            WHERE i.account_id = rr.account_id AND i.region = server.region
        ) OR EXISTS (
            SELECT 1 FROM trainer_loh_results l
            WHERE l.account_id = rr.account_id AND l.region = server.region
        ) OR EXISTS (
            SELECT 1 FROM training_runs tr
            WHERE tr.account_id = rr.account_id AND tr.region = server.region
        ) OR EXISTS (
            SELECT 1 FROM trainer_play_rewards pr
            WHERE pr.account_id = rr.account_id AND pr.region = server.region
        )
        GROUP BY rr.account_id
    )
"#
        }
        (false, true) => {
            r#"
    replay_regions AS (
        SELECT rr.account_id,
               CASE WHEN COUNT(*) = 1 THEN MIN(server.region)::varchar(16) END AS region
        FROM (
            SELECT DISTINCT account_id
            FROM race_replays
            WHERE race_kind IN ('cm', 'champions_meeting')
              AND cm_id IS NOT NULL AND cm_id > 0
              AND owner_overview IS NOT NULL
              AND owner_overview ? 'won'
        ) rr
        CROSS JOIN (VALUES ('global'), ('jp')) AS server(region)
        WHERE EXISTS (
            SELECT 1 FROM trainer_inventory_sync i
            WHERE i.account_id = rr.account_id AND i.region = server.region
        ) OR EXISTS (
            SELECT 1 FROM trainer_loh_results l
            WHERE l.account_id = rr.account_id AND l.region = server.region
        ) OR EXISTS (
            SELECT 1 FROM careers tr
            WHERE tr.account_id = rr.account_id AND tr.region = server.region
        ) OR EXISTS (
            SELECT 1 FROM trainer_play_rewards pr
            WHERE pr.account_id = rr.account_id AND pr.region = server.region
        )
        GROUP BY rr.account_id
    )
"#
        }
        (true, false) => {
            r#"
    replay_regions AS (
        SELECT rr.account_id,
               CASE WHEN COUNT(*) = 1 THEN MIN(server.region)::varchar(16) END AS region
        FROM (
            SELECT DISTINCT account_id
            FROM races
            WHERE race_kind IN ('cm', 'champions_meeting')
              AND cm_id IS NOT NULL AND cm_id > 0
              AND has_overview
              AND won IS NOT NULL
        ) rr
        CROSS JOIN (VALUES ('global'), ('jp')) AS server(region)
        WHERE EXISTS (
            SELECT 1 FROM trainer_inventory_sync i
            WHERE i.account_id = rr.account_id AND i.region = server.region
        ) OR EXISTS (
            SELECT 1 FROM trainer_loh_results l
            WHERE l.account_id = rr.account_id AND l.region = server.region
        ) OR EXISTS (
            SELECT 1 FROM training_runs tr
            WHERE tr.account_id = rr.account_id AND tr.region = server.region
        ) OR EXISTS (
            SELECT 1 FROM trainer_play_rewards pr
            WHERE pr.account_id = rr.account_id AND pr.region = server.region
        )
        GROUP BY rr.account_id
    )
"#
        }
        (true, true) => {
            r#"
    replay_regions AS (
        SELECT rr.account_id,
               CASE WHEN COUNT(*) = 1 THEN MIN(server.region)::varchar(16) END AS region
        FROM (
            SELECT DISTINCT account_id
            FROM races
            WHERE race_kind IN ('cm', 'champions_meeting')
              AND cm_id IS NOT NULL AND cm_id > 0
              AND has_overview
              AND won IS NOT NULL
        ) rr
        CROSS JOIN (VALUES ('global'), ('jp')) AS server(region)
        WHERE EXISTS (
            SELECT 1 FROM trainer_inventory_sync i
            WHERE i.account_id = rr.account_id AND i.region = server.region
        ) OR EXISTS (
            SELECT 1 FROM trainer_loh_results l
            WHERE l.account_id = rr.account_id AND l.region = server.region
        ) OR EXISTS (
            SELECT 1 FROM careers tr
            WHERE tr.account_id = rr.account_id AND tr.region = server.region
        ) OR EXISTS (
            SELECT 1 FROM trainer_play_rewards pr
            WHERE pr.account_id = rr.account_id AND pr.region = server.region
        )
        GROUP BY rr.account_id
    )
"#
        }
    }
}

fn is_missing_relation_or_column(error: &sqlx::Error) -> bool {
    matches!(
        error,
        sqlx::Error::Database(db_err)
            if matches!(db_err.code().as_deref(), Some("42P01") | Some("42703"))
    )
}

pub(super) async fn cm_events_with_tables(
    db: &sqlx::PgPool,
    region: Option<Region>,
    use_new_race_tables: bool,
    use_new_career_tables: bool,
) -> Result<Vec<i32>, AppError> {
    let replay_regions_cte = replay_regions_cte(use_new_race_tables, use_new_career_tables);
    let with_replays_sql = if use_new_race_tables {
        format!(
            r#"
            WITH {replay_regions_cte}, sources AS (
                SELECT r.account_id, r.cm_id, r.region
                FROM trainer_cm_results_with_region r
                WHERE r.cm_id > 0
                UNION
                SELECT r.account_id, r.cm_id, rr.region
                FROM races r
                LEFT JOIN replay_regions rr ON rr.account_id = r.account_id
                WHERE r.race_kind IN ('cm', 'champions_meeting')
                  AND r.cm_id IS NOT NULL AND r.cm_id > 0
                  AND r.has_overview
                  AND r.won IS NOT NULL
            )
            SELECT DISTINCT src.cm_id
            FROM sources src
            LEFT JOIN companion_sync_prefs s ON s.account_id = src.account_id
            WHERE EXISTS (
                  SELECT 1 FROM linked_accounts l
                  WHERE l.account_id = src.account_id AND l.verification_status = 'verified'
              )
              AND ($1::varchar IS NULL OR COALESCE(src.region, 'global') = $1)
              AND COALESCE(s.allow_anon_aggregates, TRUE)
            ORDER BY 1 DESC
            "#
        )
    } else {
        format!(
            r#"
            WITH {replay_regions_cte}, sources AS (
                SELECT r.account_id, r.cm_id, r.region
                FROM trainer_cm_results_with_region r
                WHERE r.cm_id > 0
                UNION
                SELECT r.account_id, r.cm_id, rr.region
                FROM race_replays r
                LEFT JOIN replay_regions rr ON rr.account_id = r.account_id
                WHERE r.race_kind IN ('cm', 'champions_meeting')
                  AND r.cm_id IS NOT NULL AND r.cm_id > 0
                  AND r.owner_overview IS NOT NULL
                  AND r.owner_overview->>'won' IN ('true', 'false')
            )
            SELECT DISTINCT src.cm_id
            FROM sources src
            LEFT JOIN companion_sync_prefs s ON s.account_id = src.account_id
            WHERE EXISTS (
                  SELECT 1 FROM linked_accounts l
                  WHERE l.account_id = src.account_id AND l.verification_status = 'verified'
              )
              AND ($1::varchar IS NULL OR COALESCE(src.region, 'global') = $1)
              AND COALESCE(s.allow_anon_aggregates, TRUE)
            ORDER BY 1 DESC
            "#
        )
    };
    let ids = match sqlx::query_scalar::<_, i32>(&with_replays_sql)
        .bind(region)
        .fetch_all(db)
        .await
    {
        Ok(rows) => rows,
        Err(err) if is_missing_relation_or_column(&err) => {
            sqlx::query_scalar::<_, i32>(
                r#"
                SELECT DISTINCT r.cm_id
                FROM trainer_cm_results_with_region r
                LEFT JOIN companion_sync_prefs s ON s.account_id = r.account_id
                WHERE r.cm_id > 0
                  AND EXISTS (
                      SELECT 1 FROM linked_accounts l
                      WHERE l.account_id = r.account_id AND l.verification_status = 'verified'
                  )
                  AND ($1::varchar IS NULL OR COALESCE(r.region, 'global') = $1)
                  AND COALESCE(s.allow_anon_aggregates, TRUE)
                ORDER BY 1 DESC
                "#,
            )
            .bind(region)
            .fetch_all(db)
            .await?
        }
        Err(err) => return Err(err.into()),
    };
    Ok(ids)
}

pub(super) async fn events(
    _: RecordsViewer,
    State(state): State<AppState>,
    Query(query): Query<Filter>,
) -> Result<Json<Vec<i32>>, AppError> {
    if let Some(snap) =
        snapshot_optional::<CompetitionEventsSnapshot>(&state, "competition-events-v1").await?
    {
        let bucket = match query.kind {
            Competition::Cm => &snap.cm,
            Competition::Loh => &snap.loh,
        };
        let ids = match query.region {
            None => bucket.all.clone(),
            Some(Region::Global) => bucket.global.clone(),
            Some(Region::Jp) => bucket.jp.clone(),
        };
        return Ok(Json(ids));
    }

    match query.kind {
        Competition::Cm => Ok(Json(
            cm_events_with_tables(
                &state.db,
                query.region,
                super::race_storage::read_new_race_tables(),
                career_reads::read_new_career_tables(),
            )
            .await?,
        )),
        Competition::Loh => {
            let sql = format!(
                "SELECT DISTINCT r.heroes_id FROM trainer_loh_results r {LOH_ELIGIBLE} AND r.heroes_id > 0 ORDER BY 1 DESC"
            );
            let ids = sqlx::query_scalar(&sql)
                .bind("loh_results")
                .bind(query.region)
                .fetch_all(&state.db)
                .await?;
            Ok(Json(ids))
        }
    }
}

pub(super) async fn fast_cm_reports_with_tables(
    db: &sqlx::PgPool,
    query: &Filter,
    trainer_raw: Option<&str>,
    trainer_regex: Option<&str>,
    limit: i64,
    use_new_race_tables: bool,
    use_new_career_tables: bool,
) -> Result<Option<Vec<Report>>, AppError> {
    let replay_regions_cte = replay_regions_cte(use_new_race_tables, use_new_career_tables);
    let sql = if use_new_race_tables {
        format!(
            r#"
            WITH {replay_regions_cte}, combined AS (
                SELECT r.account_id,
                       r.cm_id AS event,
                       r.region,
                       r.updated_at,
                       r.total_wins::bigint AS wins,
                       r.total_losses::bigint AS losses,
                       r.top_card_ids AS cards,
                       r.rounds_count::bigint AS rounds,
                       r.max_round_no::int AS round_no,
                       r.final_played,
                       r.full_entry,
                       r.final_rank::int AS final_rank,
                       r.league
                FROM trainer_cm_event_summary r
                WHERE r.cm_id > 0
                  AND ($3::int IS NULL OR r.cm_id = $3)
                  AND (NOT $5 OR r.final_rank > 0)
                UNION ALL
                SELECT r.account_id,
                       r.cm_id AS event,
                       rr.region,
                       MAX(r.updated_at) AS updated_at,
                       COUNT(*) FILTER (WHERE r.won IS TRUE)::bigint AS wins,
                       COUNT(*) FILTER (WHERE r.won IS FALSE)::bigint AS losses,
                       '{{}}'::int[] AS cards,
                       1::bigint AS rounds,
                       0::int AS round_no,
                       FALSE AS final_played,
                       FALSE AS full_entry,
                       NULL::int AS final_rank,
                       ''::varchar AS league
                FROM races r
                LEFT JOIN replay_regions rr ON rr.account_id = r.account_id
                WHERE NOT $5
                  AND r.race_kind IN ('cm', 'champions_meeting')
                  AND r.cm_id IS NOT NULL AND r.cm_id > 0
                  AND ($3::int IS NULL OR r.cm_id = $3)
                  AND r.has_overview
                  AND r.won IS NOT NULL
                  AND NOT EXISTS (
                      SELECT 1 FROM trainer_cm_event_summary s
                      WHERE s.account_id = r.account_id AND s.cm_id = r.cm_id
                  )
                GROUP BY r.account_id, r.cm_id, rr.region
                HAVING COUNT(*) FILTER (WHERE r.won IS NOT NULL) > 0
            ), labeled AS (
                SELECT c.*,
                       t.name AS trainer_name,
                       (
                           COALESCE(p.profile_hidden, FALSE)
                           OR COALESCE('leaderboards' = ANY(p.hidden_sections), FALSE)
                           OR COALESCE('cm_results' = ANY(p.hidden_sections), FALSE)
                       ) AS is_anonymous
                FROM combined c
                LEFT JOIN trainer t ON t.account_id = c.account_id
                LEFT JOIN user_privacy_settings p ON p.account_id = c.account_id
                LEFT JOIN companion_sync_prefs s ON s.account_id = c.account_id
                WHERE EXISTS (
                    SELECT 1 FROM linked_accounts l
                    WHERE l.account_id = c.account_id AND l.verification_status = 'verified'
                )
                  AND ($2::varchar IS NULL OR COALESCE(c.region, 'global') = $2)
                  AND COALESCE(s.allow_anon_aggregates, TRUE)
            )
            SELECT
                CASE WHEN is_anonymous THEN NULL ELSE account_id END AS account_id,
                CASE WHEN is_anonymous THEN NULL ELSE trainer_name END AS name,
                event,
                updated_at,
                wins,
                losses,
                CASE WHEN is_anonymous THEN '{{}}'::int[] ELSE cards END AS cards,
                jsonb_build_object(
                    'kind', 'cm',
                    'region', region,
                    'rounds', rounds,
                    'round_no', round_no,
                    'final_played', final_played,
                    'full_entry', full_entry,
                    'final', final_rank,
                    'league', league,
                    'anonymous', is_anonymous
                ) AS result
            FROM labeled
            WHERE ($4::text IS NULL OR (NOT is_anonymous AND (trainer_name ~* $4 OR account_id = $8)))
            ORDER BY updated_at DESC, event DESC, md5(account_id)
            LIMIT $7 OFFSET $6
            "#
        )
    } else {
        format!(
            r#"
            WITH {replay_regions_cte}, combined AS (
                SELECT r.account_id,
                       r.cm_id AS event,
                       r.region,
                       r.updated_at,
                       r.total_wins::bigint AS wins,
                       r.total_losses::bigint AS losses,
                       r.top_card_ids AS cards,
                       r.rounds_count::bigint AS rounds,
                       r.max_round_no::int AS round_no,
                       r.final_played,
                       r.full_entry,
                       r.final_rank::int AS final_rank,
                       r.league
                FROM trainer_cm_event_summary r
                WHERE r.cm_id > 0
                  AND ($3::int IS NULL OR r.cm_id = $3)
                  AND (NOT $5 OR r.final_rank > 0)
                UNION ALL
                SELECT r.account_id,
                       r.cm_id AS event,
                       rr.region,
                       MAX(r.updated_at) AS updated_at,
                       COUNT(*) FILTER (WHERE r.owner_overview->>'won' = 'true')::bigint AS wins,
                       COUNT(*) FILTER (WHERE r.owner_overview->>'won' = 'false')::bigint AS losses,
                       '{{}}'::int[] AS cards,
                       1::bigint AS rounds,
                       0::int AS round_no,
                       FALSE AS final_played,
                       FALSE AS full_entry,
                       NULL::int AS final_rank,
                       ''::varchar AS league
                FROM race_replays r
                LEFT JOIN replay_regions rr ON rr.account_id = r.account_id
                WHERE NOT $5
                  AND r.race_kind IN ('cm', 'champions_meeting')
                  AND r.cm_id IS NOT NULL AND r.cm_id > 0
                  AND ($3::int IS NULL OR r.cm_id = $3)
                  AND r.owner_overview IS NOT NULL
                  AND r.owner_overview ? 'won'
                  AND NOT EXISTS (
                      SELECT 1 FROM trainer_cm_event_summary s
                      WHERE s.account_id = r.account_id AND s.cm_id = r.cm_id
                  )
                GROUP BY r.account_id, r.cm_id, rr.region
                HAVING COUNT(*) FILTER (WHERE r.owner_overview->>'won' IN ('true', 'false')) > 0
            ), labeled AS (
                SELECT c.*,
                       t.name AS trainer_name,
                       (
                           COALESCE(p.profile_hidden, FALSE)
                           OR COALESCE('leaderboards' = ANY(p.hidden_sections), FALSE)
                           OR COALESCE('cm_results' = ANY(p.hidden_sections), FALSE)
                       ) AS is_anonymous
                FROM combined c
                LEFT JOIN trainer t ON t.account_id = c.account_id
                LEFT JOIN user_privacy_settings p ON p.account_id = c.account_id
                LEFT JOIN companion_sync_prefs s ON s.account_id = c.account_id
                WHERE EXISTS (
                    SELECT 1 FROM linked_accounts l
                    WHERE l.account_id = c.account_id AND l.verification_status = 'verified'
                )
                  AND ($2::varchar IS NULL OR COALESCE(c.region, 'global') = $2)
                  AND COALESCE(s.allow_anon_aggregates, TRUE)
            )
            SELECT
                CASE WHEN is_anonymous THEN NULL ELSE account_id END AS account_id,
                CASE WHEN is_anonymous THEN NULL ELSE trainer_name END AS name,
                event,
                updated_at,
                wins,
                losses,
                CASE WHEN is_anonymous THEN '{{}}'::int[] ELSE cards END AS cards,
                jsonb_build_object(
                    'kind', 'cm',
                    'region', region,
                    'rounds', rounds,
                    'round_no', round_no,
                    'final_played', final_played,
                    'full_entry', full_entry,
                    'final', final_rank,
                    'league', league,
                    'anonymous', is_anonymous
                ) AS result
            FROM labeled
            WHERE ($4::text IS NULL OR (NOT is_anonymous AND (trainer_name ~* $4 OR account_id = $8)))
            ORDER BY updated_at DESC, event DESC, md5(account_id)
            LIMIT $7 OFFSET $6
            "#
        )
    };

    match sqlx::query_as::<_, Report>(&sql)
        .bind("cm_results")
        .bind(query.region)
        .bind(query.event)
        .bind(trainer_regex)
        .bind(query.finalists)
        .bind(i64::from(query.offset))
        .bind(limit)
        .bind(trainer_raw)
        .fetch_all(db)
        .await
    {
        Ok(rows) => Ok(Some(rows)),
        Err(err) if is_missing_relation_or_column(&err) => Ok(None),
        Err(err) => Err(err.into()),
    }
}

pub(super) async fn fallback_cm_reports_with_tables(
    db: &sqlx::PgPool,
    query: &Filter,
    trainer_raw: Option<&str>,
    trainer_regex: Option<&str>,
    limit: i64,
    use_new_race_tables: bool,
    use_new_career_tables: bool,
) -> Result<Vec<Report>, AppError> {
    let replay_regions_cte = replay_regions_cte(use_new_race_tables, use_new_career_tables);
    let with_replays_sql = if use_new_race_tables {
        format!(
            r#"
            WITH {replay_regions_cte}, base AS (
                SELECT r.account_id,
                       r.cm_id AS event,
                       r.region,
                       MAX(r.updated_at) AS updated_at,
                       SUM(r.wins)::bigint AS wins,
                       SUM(r.losses)::bigint AS losses,
                       COUNT(*)::bigint AS rounds,
                       MAX(r.round_no)::int AS round_no,
                       BOOL_OR(
                           COALESCE(r.final_rank, 0) > 0
                           OR (r.round_no = 3 AND (r.wins, r.losses) IN ((1, 0), (0, 1)))
                       ) AS final_played,
                       BOOL_AND((r.wins >= 0 AND r.losses >= 0) IS TRUE)
                           AND COALESCE(SUM(r.wins::int + r.losses) FILTER (WHERE r.round_no = 1), 0) = 40
                           AND COALESCE(SUM(r.wins::int + r.losses) FILTER (WHERE r.round_no = 2), 0) = 40
                           AND COALESCE(SUM(r.wins::int + r.losses) FILTER (WHERE r.round_no NOT IN (1, 2)), 0) <= 1 AS full_entry,
                       (array_agg(r.final_rank ORDER BY r.round_no DESC) FILTER (WHERE r.final_rank > 0))[1]::int AS final_rank,
                       (array_agg(r.league ORDER BY r.round_no DESC))[1] AS league,
                       FALSE AS replay_only
                FROM trainer_cm_results_with_region r
                WHERE r.cm_id > 0
                  AND ($3::int IS NULL OR r.cm_id = $3)
                GROUP BY r.account_id, r.cm_id, r.region
                HAVING NOT $5 OR MAX(r.final_rank) > 0
                UNION ALL
                SELECT r.account_id,
                       r.cm_id AS event,
                       rr.region,
                       MAX(r.updated_at) AS updated_at,
                       COUNT(*) FILTER (WHERE r.won IS TRUE)::bigint AS wins,
                       COUNT(*) FILTER (WHERE r.won IS FALSE)::bigint AS losses,
                       1::bigint AS rounds,
                       0::int AS round_no,
                       FALSE AS final_played,
                       FALSE AS full_entry,
                       NULL::int AS final_rank,
                       ''::varchar AS league,
                       TRUE AS replay_only
                FROM races r
                LEFT JOIN replay_regions rr ON rr.account_id = r.account_id
                WHERE NOT $5
                  AND r.race_kind IN ('cm', 'champions_meeting')
                  AND r.cm_id IS NOT NULL AND r.cm_id > 0
                  AND ($3::int IS NULL OR r.cm_id = $3)
                  AND r.has_overview
                  AND r.won IS NOT NULL
                  AND NOT EXISTS (
                      SELECT 1 FROM trainer_cm_results t
                      WHERE t.account_id = r.account_id AND t.cm_id = r.cm_id
                  )
                GROUP BY r.account_id, r.cm_id, rr.region
                HAVING COUNT(*) FILTER (WHERE r.won IS NOT NULL) > 0
            ), labeled AS (
                SELECT b.*,
                       t.name AS trainer_name,
                       (
                           COALESCE(p.profile_hidden, FALSE)
                           OR COALESCE('leaderboards' = ANY(p.hidden_sections), FALSE)
                           OR COALESCE('cm_results' = ANY(p.hidden_sections), FALSE)
                       ) AS is_anonymous
                FROM base b
                LEFT JOIN trainer t ON t.account_id = b.account_id
                LEFT JOIN user_privacy_settings p ON p.account_id = b.account_id
                LEFT JOIN companion_sync_prefs s ON s.account_id = b.account_id
                WHERE EXISTS (
                    SELECT 1 FROM linked_accounts l
                    WHERE l.account_id = b.account_id AND l.verification_status = 'verified'
                )
                  AND ($2::varchar IS NULL OR COALESCE(b.region, 'global') = $2)
                  AND COALESCE(s.allow_anon_aggregates, TRUE)
            ), page AS (
                SELECT *
                FROM labeled
                WHERE ($4::text IS NULL OR (NOT is_anonymous AND (trainer_name ~* $4 OR account_id = $8)))
                ORDER BY updated_at DESC, event DESC, md5(account_id)
                LIMIT $7 OFFSET $6
            )
            SELECT
                CASE WHEN page.is_anonymous THEN NULL ELSE page.account_id END AS account_id,
                CASE WHEN page.is_anonymous THEN NULL ELSE page.trainer_name END AS name,
                page.event,
                page.updated_at,
                page.wins,
                page.losses,
                CASE
                    WHEN page.is_anonymous OR page.replay_only THEN '{{}}'::int[]
                    ELSE ARRAY(
                        SELECT c.card_id FROM trainer_cm_chara_stats c
                        WHERE c.account_id = page.account_id AND c.cm_id = page.event AND c.card_id > 0
                        ORDER BY c.win_count DESC, c.trained_chara_id LIMIT 3
                    )
                END AS cards,
                jsonb_build_object(
                    'kind', 'cm',
                    'region', page.region,
                    'rounds', page.rounds,
                    'round_no', page.round_no,
                    'final_played', page.final_played,
                    'full_entry', page.full_entry,
                    'final', page.final_rank,
                    'league', page.league,
                    'anonymous', page.is_anonymous
                ) AS result
            FROM page
            ORDER BY page.updated_at DESC, page.event DESC, md5(page.account_id)
            "#
        )
    } else {
        format!(
            r#"
            WITH {replay_regions_cte}, base AS (
                SELECT r.account_id,
                       r.cm_id AS event,
                       r.region,
                       MAX(r.updated_at) AS updated_at,
                       SUM(r.wins)::bigint AS wins,
                       SUM(r.losses)::bigint AS losses,
                       COUNT(*)::bigint AS rounds,
                       MAX(r.round_no)::int AS round_no,
                       BOOL_OR(
                           COALESCE(r.final_rank, 0) > 0
                           OR (r.round_no = 3 AND (r.wins, r.losses) IN ((1, 0), (0, 1)))
                       ) AS final_played,
                       BOOL_AND((r.wins >= 0 AND r.losses >= 0) IS TRUE)
                           AND COALESCE(SUM(r.wins::int + r.losses) FILTER (WHERE r.round_no = 1), 0) = 40
                           AND COALESCE(SUM(r.wins::int + r.losses) FILTER (WHERE r.round_no = 2), 0) = 40
                           AND COALESCE(SUM(r.wins::int + r.losses) FILTER (WHERE r.round_no NOT IN (1, 2)), 0) <= 1 AS full_entry,
                       (array_agg(r.final_rank ORDER BY r.round_no DESC) FILTER (WHERE r.final_rank > 0))[1]::int AS final_rank,
                       (array_agg(r.league ORDER BY r.round_no DESC))[1] AS league,
                       FALSE AS replay_only
                FROM trainer_cm_results_with_region r
                WHERE r.cm_id > 0
                  AND ($3::int IS NULL OR r.cm_id = $3)
                GROUP BY r.account_id, r.cm_id, r.region
                HAVING NOT $5 OR MAX(r.final_rank) > 0
                UNION ALL
                SELECT r.account_id,
                       r.cm_id AS event,
                       rr.region,
                       MAX(r.updated_at) AS updated_at,
                       COUNT(*) FILTER (WHERE r.owner_overview->>'won' = 'true')::bigint AS wins,
                       COUNT(*) FILTER (WHERE r.owner_overview->>'won' = 'false')::bigint AS losses,
                       1::bigint AS rounds,
                       0::int AS round_no,
                       FALSE AS final_played,
                       FALSE AS full_entry,
                       NULL::int AS final_rank,
                       ''::varchar AS league,
                       TRUE AS replay_only
                FROM race_replays r
                LEFT JOIN replay_regions rr ON rr.account_id = r.account_id
                WHERE NOT $5
                  AND r.race_kind IN ('cm', 'champions_meeting')
                  AND r.cm_id IS NOT NULL AND r.cm_id > 0
                  AND ($3::int IS NULL OR r.cm_id = $3)
                  AND r.owner_overview IS NOT NULL
                  AND r.owner_overview ? 'won'
                  AND NOT EXISTS (
                      SELECT 1 FROM trainer_cm_results t
                      WHERE t.account_id = r.account_id AND t.cm_id = r.cm_id
                  )
                GROUP BY r.account_id, r.cm_id, rr.region
                HAVING COUNT(*) FILTER (WHERE r.owner_overview->>'won' IN ('true', 'false')) > 0
            ), labeled AS (
                SELECT b.*,
                       t.name AS trainer_name,
                       (
                           COALESCE(p.profile_hidden, FALSE)
                           OR COALESCE('leaderboards' = ANY(p.hidden_sections), FALSE)
                           OR COALESCE('cm_results' = ANY(p.hidden_sections), FALSE)
                       ) AS is_anonymous
                FROM base b
                LEFT JOIN trainer t ON t.account_id = b.account_id
                LEFT JOIN user_privacy_settings p ON p.account_id = b.account_id
                LEFT JOIN companion_sync_prefs s ON s.account_id = b.account_id
                WHERE EXISTS (
                    SELECT 1 FROM linked_accounts l
                    WHERE l.account_id = b.account_id AND l.verification_status = 'verified'
                )
                  AND ($2::varchar IS NULL OR COALESCE(b.region, 'global') = $2)
                  AND COALESCE(s.allow_anon_aggregates, TRUE)
            ), page AS (
                SELECT *
                FROM labeled
                WHERE ($4::text IS NULL OR (NOT is_anonymous AND (trainer_name ~* $4 OR account_id = $8)))
                ORDER BY updated_at DESC, event DESC, md5(account_id)
                LIMIT $7 OFFSET $6
            )
            SELECT
                CASE WHEN page.is_anonymous THEN NULL ELSE page.account_id END AS account_id,
                CASE WHEN page.is_anonymous THEN NULL ELSE page.trainer_name END AS name,
                page.event,
                page.updated_at,
                page.wins,
                page.losses,
                CASE
                    WHEN page.is_anonymous OR page.replay_only THEN '{{}}'::int[]
                    ELSE ARRAY(
                        SELECT c.card_id FROM trainer_cm_chara_stats c
                        WHERE c.account_id = page.account_id AND c.cm_id = page.event AND c.card_id > 0
                        ORDER BY c.win_count DESC, c.trained_chara_id LIMIT 3
                    )
                END AS cards,
                jsonb_build_object(
                    'kind', 'cm',
                    'region', page.region,
                    'rounds', page.rounds,
                    'round_no', page.round_no,
                    'final_played', page.final_played,
                    'full_entry', page.full_entry,
                    'final', page.final_rank,
                    'league', page.league,
                    'anonymous', page.is_anonymous
                ) AS result
            FROM page
            ORDER BY page.updated_at DESC, page.event DESC, md5(page.account_id)
            "#
        )
    };

    match sqlx::query_as::<_, Report>(&with_replays_sql)
        .bind("cm_results")
        .bind(query.region)
        .bind(query.event)
        .bind(trainer_regex)
        .bind(query.finalists)
        .bind(i64::from(query.offset))
        .bind(limit)
        .bind(trainer_raw)
        .fetch_all(db)
        .await
    {
        Ok(rows) => Ok(rows),
        Err(err) if is_missing_relation_or_column(&err) => {
            let results_only_sql = r#"
                WITH base AS (
                    SELECT r.account_id,
                           r.cm_id AS event,
                           r.region,
                           MAX(r.updated_at) AS updated_at,
                           SUM(r.wins)::bigint AS wins,
                           SUM(r.losses)::bigint AS losses,
                           COUNT(*)::bigint AS rounds,
                           MAX(r.round_no)::int AS round_no,
                           BOOL_OR(
                               COALESCE(r.final_rank, 0) > 0
                               OR (r.round_no = 3 AND (r.wins, r.losses) IN ((1, 0), (0, 1)))
                           ) AS final_played,
                           BOOL_AND((r.wins >= 0 AND r.losses >= 0) IS TRUE)
                               AND COALESCE(SUM(r.wins::int + r.losses) FILTER (WHERE r.round_no = 1), 0) = 40
                               AND COALESCE(SUM(r.wins::int + r.losses) FILTER (WHERE r.round_no = 2), 0) = 40
                               AND COALESCE(SUM(r.wins::int + r.losses) FILTER (WHERE r.round_no NOT IN (1, 2)), 0) <= 1 AS full_entry,
                           (array_agg(r.final_rank ORDER BY r.round_no DESC) FILTER (WHERE r.final_rank > 0))[1]::int AS final_rank,
                           (array_agg(r.league ORDER BY r.round_no DESC))[1] AS league
                    FROM trainer_cm_results_with_region r
                    WHERE r.cm_id > 0
                      AND ($3::int IS NULL OR r.cm_id = $3)
                    GROUP BY r.account_id, r.cm_id, r.region
                    HAVING NOT $5 OR MAX(r.final_rank) > 0
                ), labeled AS (
                    SELECT b.*,
                           t.name AS trainer_name,
                           (
                               COALESCE(p.profile_hidden, FALSE)
                               OR COALESCE('leaderboards' = ANY(p.hidden_sections), FALSE)
                               OR COALESCE('cm_results' = ANY(p.hidden_sections), FALSE)
                           ) AS is_anonymous
                    FROM base b
                    LEFT JOIN trainer t ON t.account_id = b.account_id
                    LEFT JOIN user_privacy_settings p ON p.account_id = b.account_id
                    LEFT JOIN companion_sync_prefs s ON s.account_id = b.account_id
                    WHERE EXISTS (
                        SELECT 1 FROM linked_accounts l
                        WHERE l.account_id = b.account_id AND l.verification_status = 'verified'
                    )
                      AND ($2::varchar IS NULL OR COALESCE(b.region, 'global') = $2)
                      AND COALESCE(s.allow_anon_aggregates, TRUE)
                ), page AS (
                    SELECT *
                    FROM labeled
                    WHERE ($4::text IS NULL OR (NOT is_anonymous AND (trainer_name ~* $4 OR account_id = $8)))
                    ORDER BY updated_at DESC, event DESC, md5(account_id)
                    LIMIT $7 OFFSET $6
                )
                SELECT
                    CASE WHEN page.is_anonymous THEN NULL ELSE page.account_id END AS account_id,
                    CASE WHEN page.is_anonymous THEN NULL ELSE page.trainer_name END AS name,
                    page.event,
                    page.updated_at,
                    page.wins,
                    page.losses,
                    CASE
                        WHEN page.is_anonymous THEN '{}'::int[]
                        ELSE ARRAY(
                            SELECT c.card_id FROM trainer_cm_chara_stats c
                            WHERE c.account_id = page.account_id AND c.cm_id = page.event AND c.card_id > 0
                            ORDER BY c.win_count DESC, c.trained_chara_id LIMIT 3
                        )
                    END AS cards,
                    jsonb_build_object(
                        'kind', 'cm',
                        'region', page.region,
                        'rounds', page.rounds,
                        'round_no', page.round_no,
                        'final_played', page.final_played,
                        'full_entry', page.full_entry,
                        'final', page.final_rank,
                        'league', page.league,
                        'anonymous', page.is_anonymous
                    ) AS result
                FROM page
                ORDER BY page.updated_at DESC, page.event DESC, md5(page.account_id)
            "#;
            let rows = sqlx::query_as::<_, Report>(results_only_sql)
                .bind("cm_results")
                .bind(query.region)
                .bind(query.event)
                .bind(trainer_regex)
                .bind(query.finalists)
                .bind(i64::from(query.offset))
                .bind(limit)
                .bind(trainer_raw)
                .fetch_all(db)
                .await?;
            Ok(rows)
        }
        Err(err) => Err(err.into()),
    }
}

async fn fast_loh_reports(
    state: &AppState,
    query: &Filter,
    trainer_raw: Option<&str>,
    trainer_regex: Option<&str>,
    limit: i64,
) -> Result<Option<Vec<Report>>, AppError> {
    let sql = format!(
        r#"
        SELECT r.account_id, t.name, r.heroes_id AS event, r.updated_at,
               r.team_wins AS wins, r.team_losses AS losses,
               r.top_card_ids AS cards,
               jsonb_build_object(
                   'kind', 'loh',
                   'score', r.league_score,
                   'ranking', r.ranking,
                   'stage', r.stage,
                   'stage_step', r.stage_step,
                   'region', r.region,
                   'finalist', r.is_finalist,
                   'final', CASE WHEN r.final_info_json->>'final_rank' ~ '^[1-9][0-9]{{0,3}}$'
                            THEN (r.final_info_json->>'final_rank')::int END
               ) AS result
        FROM trainer_loh_results r
        {LOH_ELIGIBLE}
          AND r.heroes_id > 0
          AND ($3::int IS NULL OR r.heroes_id = $3)
          AND ($4::text IS NULL OR t.name ~* $4 OR r.account_id = $8)
          AND (NOT $5 OR r.is_finalist OR r.final_info_json->>'final_rank' ~ '^[1-9][0-9]{{0,3}}$')
        ORDER BY r.updated_at DESC, r.heroes_id DESC, r.account_id
        LIMIT $7 OFFSET $6
        "#
    );

    match sqlx::query_as::<_, Report>(&sql)
        .bind("loh_results")
        .bind(query.region)
        .bind(query.event)
        .bind(trainer_regex)
        .bind(query.finalists)
        .bind(i64::from(query.offset))
        .bind(limit)
        .bind(trainer_raw)
        .fetch_all(&state.db)
        .await
    {
        Ok(rows) => Ok(Some(rows)),
        Err(err) if is_missing_relation_or_column(&err) => Ok(None),
        Err(err) => Err(err.into()),
    }
}

async fn fallback_loh_reports(
    state: &AppState,
    query: &Filter,
    trainer_raw: Option<&str>,
    trainer_regex: Option<&str>,
    limit: i64,
) -> Result<Vec<Report>, AppError> {
    let team_record = loh::TEAM_RECORD;
    let sql = format!(
        r#"
        WITH page AS (
            SELECT r.account_id, t.name, r.heroes_id, r.updated_at,
                   jsonb_build_object('kind', 'loh', 'score', r.league_score, 'ranking', r.ranking,
                        'stage', r.stage, 'stage_step', r.stage_step,
                        'region', r.region, 'finalist', r.is_finalist,
                        'final', CASE WHEN r.final_info_json->>'final_rank' ~ '^[1-9][0-9]{{0,3}}$'
                                  THEN (r.final_info_json->>'final_rank')::int END) AS result
            FROM trainer_loh_results r
            {LOH_ELIGIBLE}
              AND r.heroes_id > 0 AND ($3::int IS NULL OR r.heroes_id = $3)
              AND ($4::text IS NULL OR t.name ~* $4 OR r.account_id = $8)
              AND (NOT $5 OR r.is_finalist OR r.final_info_json->>'final_rank' ~ '^[1-9][0-9]{{0,3}}$')
            ORDER BY updated_at DESC, r.heroes_id DESC, r.account_id
            LIMIT $7 OFFSET $6
        )
        SELECT page.account_id, page.name, page.heroes_id AS event, page.updated_at,
               wins, losses, page.result, ARRAY(
                   SELECT c.card_id FROM trainer_loh_chara_stats c
                   WHERE c.account_id = page.account_id AND c.heroes_id = page.heroes_id AND c.card_id > 0
                   ORDER BY c.rank_count_1 DESC, c.trained_chara_id LIMIT 3
               ) AS cards
        FROM page
        {team_record}
        ORDER BY updated_at DESC, event DESC, account_id
        "#
    );

    let reports = sqlx::query_as(&sql)
        .bind("loh_results")
        .bind(query.region)
        .bind(query.event)
        .bind(trainer_regex)
        .bind(query.finalists)
        .bind(i64::from(query.offset))
        .bind(limit)
        .bind(trainer_raw)
        .fetch_all(&state.db)
        .await?;
    Ok(reports)
}

pub(super) async fn reports(
    _: RecordsViewer,
    State(state): State<AppState>,
    Query(query): Query<Filter>,
) -> Result<Json<Vec<Report>>, AppError> {
    let trainer = query
        .trainer
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty());
    if trainer.is_some_and(|s| s.chars().count() > 80) || query.event.is_some_and(|id| id <= 0) {
        return Err(AppError::BadRequest("Invalid report filter".into()));
    }
    let trainer_regex = trainer.map(name_search::name_contains_regex);
    let limit = i64::from(query.limit.unwrap_or(26).clamp(1, 26));

    let use_new_race_tables = super::race_storage::read_new_race_tables();
    let use_new_career_tables = career_reads::read_new_career_tables();
    let rows = match query.kind {
        Competition::Cm => {
            if let Some(rows) = fast_cm_reports_with_tables(
                &state.db,
                &query,
                trainer,
                trainer_regex.as_deref(),
                limit,
                use_new_race_tables,
                use_new_career_tables,
            )
            .await?
            {
                rows
            } else {
                fallback_cm_reports_with_tables(
                    &state.db,
                    &query,
                    trainer,
                    trainer_regex.as_deref(),
                    limit,
                    use_new_race_tables,
                    use_new_career_tables,
                )
                .await?
            }
        }
        Competition::Loh => {
            if let Some(rows) =
                fast_loh_reports(&state, &query, trainer, trainer_regex.as_deref(), limit).await?
            {
                rows
            } else {
                fallback_loh_reports(&state, &query, trainer, trainer_regex.as_deref(), limit)
                    .await?
            }
        }
    };
    Ok(Json(rows))
}
