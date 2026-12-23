use axum::{
    extract::{Query, State},
    Json,
};
use serde::{de::IntoDeserializer, Deserialize, Deserializer, Serialize};

use super::training_logs;

use crate::{errors::AppError, models::region::Region, AppState};

const PAGE_SIZE: i64 = 50;

#[derive(Clone, Copy, Deserialize)]
#[serde(rename_all = "lowercase")]
enum Board {
    Runs,
    Awards,
    Titles,
    Trophies,
    Completionists,
}

fn default_region() -> Option<Region> {
    Some(Region::Global)
}

fn ranking_region<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Option<Region>, D::Error> {
    let value = String::deserialize(deserializer)?;
    if value.trim().eq_ignore_ascii_case("all") {
        return Ok(None);
    }

    Region::deserialize(value.into_deserializer()).map(Some)
}

#[derive(Deserialize)]
pub(super) struct RankingsQuery {
    board: Board,
    #[serde(default = "default_region", deserialize_with = "ranking_region")]
    region: Option<Region>,
    scenario: Option<i32>,
    card: Option<i32>,
    trainer: Option<String>,
    support: Option<i32>,
    #[serde(default)]
    newest: bool,
    #[serde(default)]
    independent: bool,
    #[serde(default)]
    offset: u32,
}

#[derive(Serialize, sqlx::FromRow)]
pub(super) struct Standing {
    position: i64,
    total: i64,
    account_id: Option<String>,
    name: Option<String>,
    score: i64,
    titles: Option<i64>,
    trophies: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    completionist_trainee_ids: Option<Vec<i32>>,
    card_id: Option<i32>,
    scenario_id: Option<i32>,
    share_id: Option<String>,
    full_log: bool,
    #[sqlx(default)]
    #[serde(skip_serializing_if = "Option::is_none")]
    region: Option<String>,
    #[sqlx(default)]
    #[serde(skip_serializing_if = "Option::is_none")]
    turn_count: Option<i32>,
    #[sqlx(default)]
    #[serde(skip_serializing_if = "Option::is_none")]
    completed_at: Option<chrono::DateTime<chrono::Utc>>,
    #[sqlx(default)]
    #[serde(skip_serializing_if = "Option::is_none")]
    final_stats: Option<serde_json::Value>,
    #[sqlx(default)]
    #[serde(skip_serializing_if = "Option::is_none")]
    deck: Option<serde_json::Value>,
    #[sqlx(skip)]
    #[serde(skip_serializing_if = "Option::is_none")]
    final_skill_ids: Option<Vec<i32>>,
    #[sqlx(skip)]
    #[serde(skip_serializing_if = "Option::is_none")]
    talent_level: Option<i32>,
}

async fn best_runs(db: &sqlx::PgPool, query: RankingsQuery) -> Result<Vec<Standing>, AppError> {
    let sql = format!(
        include_str!("rankings/runs.sql"),
        identified_trainer = training_logs::IDENTIFIED_TRAINER,
        discoverable_run = training_logs::DISCOVERABLE_RUN,
        filters = training_logs::LOG_FILTERS,
        full_replay = training_logs::FULL_REPLAY,
        build_join = training_logs::BUILD_JOIN,
        veteran_visible = training_logs::VETERAN_VISIBLE,
        page_size = PAGE_SIZE,
    );
    let trainer = query
        .trainer
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let mode = if query.independent {
        "independent"
    } else {
        "manual"
    };
    let rows = sqlx::query_as::<_, training_logs::WithBuild<Standing>>(&sql)
        // The shared veteran lookup reserves $1 for a verified owner. Rankings are always public.
        .bind(None::<&str>)
        .bind(query.region)
        .bind(query.scenario)
        .bind(query.card)
        .bind(trainer)
        .bind(query.newest)
        .bind(i64::from(query.offset))
        .bind(query.support)
        .bind(mode)
        .fetch_all(db)
        .await?;

    Ok(rows
        .into_iter()
        .map(|mut row| {
            row.run.deck = row
                .run
                .deck
                .as_ref()
                .map(|deck| row.supports.public_deck(deck));
            row.run.talent_level = row.talent_level();
            row.run.final_skill_ids = training_logs::final_skill_ids(row.skill_array);
            row.run
        })
        .collect())
}

const AWARDS: &str = r#"
    SELECT account_id, COUNT(*) FILTER (WHERE $1::text IS NULL OR kind = $1) AS score,
           COUNT(*) FILTER (WHERE kind = 'title') AS titles,
           COUNT(*) FILTER (WHERE kind = 'trophy') AS trophies,
           NULL::int[] AS completionist_trainee_ids,
           NULL::int AS card_id, NULL::int AS scenario_id, NULL::text AS share_id,
           FALSE AS redact_trainer, FALSE AS full_log
    FROM trainer_achievements
    WHERE kind IN ('title', 'trophy') AND item_id > 0
    GROUP BY account_id
"#;

const COMPLETIONISTS: &str = include_str!("rankings/completionists.sql");

// Read the other award counts only for the page that survived privacy checks and pagination.
const COMPLETIONIST_PAGE: &str = r#"
    (
        SELECT ranked.*, totals.*
        FROM ranked
        CROSS JOIN LATERAL (
            SELECT COUNT(*) FILTER (WHERE kind = 'title') AS titles,
                   COUNT(*) FILTER (WHERE kind = 'trophy') AS trophies
            FROM trainer_achievements
            WHERE account_id = ranked.account_id AND kind IN ('title', 'trophy') AND item_id > 0
        ) totals
    )
"#;

pub(super) async fn rankings(
    _: super::RecordsViewer,
    State(state): State<AppState>,
    Query(query): Query<RankingsQuery>,
) -> Result<Json<Vec<Standing>>, AppError> {
    let (source, page, kind) = match query.board {
        Board::Runs => return Ok(Json(best_runs(&state.db, query).await?)),
        Board::Completionists => (COMPLETIONISTS, COMPLETIONIST_PAGE, None),
        Board::Awards => (AWARDS, "ranked", None),
        Board::Titles => (AWARDS, "ranked", Some("title")),
        Board::Trophies => (AWARDS, "ranked", Some("trophy")),
    };

    // Redact before returning rows. Even a share link can identify an unclaimed account.
    let sql = format!(
        r#"
        WITH eligible AS (
            SELECT best.*,
                   NOT best.redact_trainer AND EXISTS (
                      SELECT 1 FROM linked_accounts l
                      WHERE l.account_id = best.account_id AND l.verification_status = 'verified'
                   ) AS claimed
            FROM ({source}) best
            LEFT JOIN user_privacy_settings p USING (account_id)
            LEFT JOIN companion_sync_prefs s USING (account_id)
            WHERE best.score > 0 AND COALESCE(s.allow_anon_aggregates, TRUE)
              AND NOT COALESCE(p.profile_hidden, FALSE)
              AND NOT COALESCE('leaderboards' = ANY(p.hidden_sections), FALSE)
              AND NOT COALESCE('achievements' = ANY(p.hidden_sections), FALSE)
        ), ranked AS (
            SELECT *, RANK() OVER (ORDER BY score DESC) AS position,
                   COUNT(*) OVER () AS total
            FROM eligible
            ORDER BY score DESC, account_id
            LIMIT {PAGE_SIZE} OFFSET {offset}
        )
        SELECT r.position, r.total, r.score, r.titles, r.trophies, r.card_id, r.scenario_id,
               CASE WHEN r.claimed THEN r.account_id END AS account_id,
               CASE WHEN r.claimed THEN t.name END AS name,
               CASE WHEN r.claimed THEN r.share_id END AS share_id,
               CASE WHEN r.claimed THEN r.completionist_trainee_ids END AS completionist_trainee_ids,
               (r.claimed AND r.full_log) AS full_log
        FROM {page} r
        LEFT JOIN trainer t ON t.account_id = r.account_id AND r.claimed
        ORDER BY r.score DESC, r.account_id
    "#,
        offset = query.offset
    );
    let statement = sqlx::query_as(&sql);
    let statement = if matches!(query.board, Board::Completionists) {
        statement
    } else {
        statement.bind(kind)
    };
    Ok(Json(statement.fetch_all(&state.db).await?))
}
