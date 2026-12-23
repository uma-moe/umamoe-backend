use super::{community_stats::snapshot_optional, loh, RecordsViewer};
use crate::{errors::AppError, models::region::Region, name_search, AppState};
use axum::{
    extract::{Query, State},
    Json,
};
use serde::{Deserialize, Serialize};

#[derive(Deserialize, Clone, Copy)]
#[serde(rename_all = "lowercase")]
enum Competition {
    Cm,
    Loh,
}

#[derive(Deserialize)]
pub(super) struct Filter {
    kind: Competition,
    region: Option<Region>,
    event: Option<i32>,
    trainer: Option<String>,
    #[serde(default)]
    finalists: bool,
    #[serde(default)]
    offset: u32,
    limit: Option<u32>,
}

#[derive(Serialize, sqlx::FromRow)]
pub(super) struct Report {
    account_id: String,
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

const ELIGIBLE: &str = r#"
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

struct CompetitionSource {
    table: &'static str,
    event: &'static str,
    section: &'static str,
    result_columns: &'static str,
    finalist_filter: &'static str,
    runners: &'static str,
    runner_wins: &'static str,
    team_record: &'static str,
}

impl Competition {
    fn source(self) -> CompetitionSource {
        match self {
            Self::Cm => CompetitionSource {
                table: "trainer_cm_results_with_region",
                event: "cm_id",
                section: "cm_results",
                result_columns: MEETINGS,
                finalist_filter: "GROUP BY r.account_id, t.name, r.cm_id, r.region HAVING NOT $5 OR MAX(r.final_rank) > 0",
                runners: "trainer_cm_chara_stats",
                runner_wins: "win_count",
                team_record: "",
            },
            Self::Loh => CompetitionSource {
                table: "trainer_loh_results",
                event: "heroes_id",
                section: "loh_results",
                result_columns: LEAGUES,
                finalist_filter: "AND (NOT $5 OR r.is_finalist OR r.final_info_json->>'final_rank' ~ '^[1-9][0-9]{{0,3}}$')",
                runners: "trainer_loh_chara_stats",
                runner_wins: "rank_count_1",
                team_record: loh::TEAM_RECORD,
            },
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

    let CompetitionSource {
        table,
        event,
        section,
        ..
    } = query.kind.source();

    let sql = format!(
        "SELECT DISTINCT r.{event} FROM {table} r {ELIGIBLE} AND r.{event} > 0 ORDER BY 1 DESC"
    );
    let ids = sqlx::query_scalar(&sql)
        .bind(section)
        .bind(query.region)
        .fetch_all(&state.db)
        .await?;
    Ok(Json(ids))
}

const MEETINGS: &str = r#"
    SELECT r.account_id, t.name, r.cm_id, MAX(r.updated_at) AS updated_at,
           SUM(r.wins) AS wins, SUM(r.losses) AS losses,
           jsonb_build_object('kind', 'cm', 'region', r.region, 'rounds', COUNT(*),
                'round_no', MAX(r.round_no),
                'final_played', BOOL_OR(
                    COALESCE(r.final_rank, 0) > 0
                    OR (r.round_no = 3 AND (r.wins, r.losses) IN ((1, 0), (0, 1)))
                ),
                'full_entry', BOOL_AND((r.wins >= 0 AND r.losses >= 0) IS TRUE)
                    AND COALESCE(SUM(r.wins::int + r.losses) FILTER (WHERE r.round_no = 1), 0) = 40
                    AND COALESCE(SUM(r.wins::int + r.losses) FILTER (WHERE r.round_no = 2), 0) = 40
                    AND COALESCE(SUM(r.wins::int + r.losses) FILTER (WHERE r.round_no NOT IN (1, 2)), 0) <= 1,
                'final', (array_agg(r.final_rank ORDER BY r.round_no DESC) FILTER (WHERE r.final_rank > 0))[1],
                'league', (array_agg(r.league ORDER BY r.round_no DESC))[1]) AS result
"#;

const LEAGUES: &str = r#"
    SELECT r.account_id, t.name, r.heroes_id, r.updated_at,
           jsonb_build_object('kind', 'loh', 'score', r.league_score, 'ranking', r.ranking,
                'stage', r.stage, 'stage_step', r.stage_step,
                'region', r.region, 'finalist', r.is_finalist,
                'final', CASE WHEN r.final_info_json->>'final_rank' ~ '^[1-9][0-9]{{0,3}}$'
                          THEN (r.final_info_json->>'final_rank')::int END) AS result
"#;

async fn fast_reports(
    state: &AppState,
    query: &Filter,
    trainer_raw: Option<&str>,
    trainer_regex: Option<&str>,
    limit: i64,
) -> Result<Option<Vec<Report>>, AppError> {
    let sql = match query.kind {
        Competition::Cm => format!(
            r#"
            SELECT r.account_id, t.name, r.cm_id AS event, r.updated_at,
                   r.total_wins::bigint AS wins, r.total_losses::bigint AS losses,
                   r.top_card_ids AS cards,
                   jsonb_build_object(
                       'kind', 'cm',
                       'region', r.region,
                       'rounds', r.rounds_count,
                       'round_no', r.max_round_no,
                       'final_played', r.final_played,
                       'full_entry', r.full_entry,
                       'final', r.final_rank,
                       'league', r.league
                   ) AS result
            FROM trainer_cm_event_summary r
            {ELIGIBLE}
              AND r.cm_id > 0
              AND ($3::int IS NULL OR r.cm_id = $3)
              AND ($4::text IS NULL OR t.name ~* $4 OR r.account_id = $8)
              AND (NOT $5 OR r.final_rank > 0)
            ORDER BY r.updated_at DESC, r.cm_id DESC, r.account_id
            LIMIT $7 OFFSET $6
            "#
        ),
        Competition::Loh => format!(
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
            {ELIGIBLE}
              AND r.heroes_id > 0
              AND ($3::int IS NULL OR r.heroes_id = $3)
              AND ($4::text IS NULL OR t.name ~* $4 OR r.account_id = $8)
              AND (NOT $5 OR r.is_finalist OR r.final_info_json->>'final_rank' ~ '^[1-9][0-9]{{0,3}}$')
            ORDER BY r.updated_at DESC, r.heroes_id DESC, r.account_id
            LIMIT $7 OFFSET $6
            "#
        ),
    };
    let section = match query.kind {
        Competition::Cm => "cm_results",
        Competition::Loh => "loh_results",
    };

    match sqlx::query_as::<_, Report>(&sql)
        .bind(section)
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

    if let Some(rows) = fast_reports(&state, &query, trainer, trainer_regex.as_deref(), limit).await?
    {
        return Ok(Json(rows));
    }

    let CompetitionSource {
        table,
        event,
        section,
        result_columns,
        finalist_filter,
        runners,
        runner_wins,
        team_record,
    } = query.kind.source();

    let sql = format!(
        r#"
        WITH page AS (
            {result_columns} FROM {table} r {ELIGIBLE}
              AND r.{event} > 0 AND ($3::int IS NULL OR r.{event} = $3)
              AND ($4::text IS NULL OR t.name ~* $4 OR r.account_id = $8)
            {finalist_filter}
            ORDER BY updated_at DESC, r.{event} DESC, r.account_id
            LIMIT $7 OFFSET $6
        )
        SELECT page.account_id, page.name, page.{event} AS event, page.updated_at,
               wins, losses, page.result, ARRAY(
                   SELECT c.card_id FROM {runners} c
                   WHERE c.account_id = page.account_id AND c.{event} = page.{event} AND c.card_id > 0
                   ORDER BY c.{runner_wins} DESC, c.trained_chara_id LIMIT 3
               ) AS cards
        FROM page
        {team_record}
        ORDER BY updated_at DESC, event DESC, account_id
        "#
    );

    let reports = sqlx::query_as(&sql)
        .bind(section)
        .bind(query.region)
        .bind(query.event)
        .bind(trainer_regex.as_deref())
        .bind(query.finalists)
        .bind(i64::from(query.offset))
        .bind(limit)
        .bind(trainer)
        .fetch_all(&state.db)
        .await?;
    Ok(Json(reports))
}
