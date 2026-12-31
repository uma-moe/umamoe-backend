use super::{luck, training_history, training_logs, AppError, AppState, RecordsViewer};
use crate::models::{
    companion::{GachaListQuery, GachaSummary, ReplayListQuery, TraineeHintLevel},
    region::RegionParam,
};
use axum::{
    extract::{Path, Query, State},
    http::{header::CACHE_CONTROL, HeaderValue},
    middleware,
    response::Response,
    routing::get,
    Json, Router,
};
use chrono::{DateTime, Utc};
use serde::Serialize;
use serde_json::{json, Value};
use sqlx::{FromRow, PgPool};

pub(super) fn router() -> Router<AppState> {
    Router::new()
        .route("/trainees/public/:account_id", get(trainees))
        .route("/roster/public/:account_id", get(supports))
        .route("/gacha/public/:account_id", get(pulls))
        .route("/replays/public/:account_id", get(replays))
        .route(
            "/training-logs/public/:account_id",
            get(training_logs::trainer_logs),
        )
        .route("/luck/public/:account_id", get(luck::public_luck))
        .route(
            "/luck/public/:account_id/runs",
            get(training_logs::rolling_runs),
        )
        .route(
            "/training-history/public/:account_id",
            get(training_history::public_history),
        )
        .layer(middleware::map_response(
            |mut response: Response| async move {
                response
                    .headers_mut()
                    .insert(CACHE_CONTROL, HeaderValue::from_static("private, no-store"));
                response
            },
        ))
}

// The public profile always uses the visitor's view, even when requested by the owner.
pub(super) async fn require_visible(
    db: &PgPool,
    account: &str,
    section: &str,
) -> Result<(), AppError> {
    let visible: bool = sqlx::query_scalar(
        "SELECT EXISTS(
            SELECT 1 FROM linked_accounts l
            LEFT JOIN user_privacy_settings p ON p.account_id = l.account_id
            WHERE l.account_id = $1 AND l.verification_status = 'verified'
              AND NOT COALESCE(p.profile_hidden, FALSE)
              AND NOT COALESCE($2 = ANY(p.hidden_sections), FALSE)
        )",
    )
    .bind(account)
    .bind(section)
    .fetch_one(db)
    .await?;

    if !visible {
        return Err(AppError::Forbidden(
            "This collection section is unavailable.".into(),
        ));
    }

    Ok(())
}

#[derive(FromRow, Serialize)]
struct Trainee {
    card_id: i32,
    talent_level: i16,
    rarity: Option<i16>,
    hint_levels: Option<sqlx::types::Json<Vec<TraineeHintLevel>>>,
}

async fn trainees(
    _: RecordsViewer,
    State(state): State<AppState>,
    Path(account): Path<String>,
    Query(query): Query<RegionParam>,
) -> Result<Json<Vec<Trainee>>, AppError> {
    require_visible(&state.db, &account, "trainees").await?;
    let rows = sqlx::query_as(
        "SELECT card_id, talent_level, rarity, hint_levels FROM trainer_trainees
         WHERE account_id = $1 AND region = $2 ORDER BY card_id",
    )
    .bind(account)
    .bind(query.region)
    .fetch_all(&state.db)
    .await?;
    Ok(Json(rows))
}

#[derive(FromRow, Serialize)]
struct SupportCard {
    support_card_id: i32,
    limit_break: i16,
    level: i16,
    experience: i32,
}

async fn supports(
    _: RecordsViewer,
    State(state): State<AppState>,
    Path(account): Path<String>,
    Query(query): Query<RegionParam>,
) -> Result<Json<Vec<SupportCard>>, AppError> {
    require_visible(&state.db, &account, "support_cards").await?;
    let rows = sqlx::query_as(
        "SELECT support_card_id, limit_break, level, experience FROM trainer_support_roster
         WHERE account_id = $1 AND region = $2 ORDER BY limit_break DESC, level DESC, support_card_id",
    )
    .bind(account)
    .bind(query.region)
    .fetch_all(&state.db)
    .await?;
    Ok(Json(rows))
}

#[derive(FromRow, Serialize)]
struct Pull {
    pull_uid: String,
    banner_id: i32,
    gacha_type: String,
    rarity: i16,
    item_id: i32,
    is_pickup: bool,
    is_free: bool,
    pity_count: Option<i32>,
    pulled_at: DateTime<Utc>,
}

#[derive(Serialize)]
struct PullHistory {
    summary: GachaSummary,
    pulls: Vec<Pull>,
}

async fn pulls(
    _: RecordsViewer,
    State(state): State<AppState>,
    Path(account): Path<String>,
    Query(query): Query<GachaListQuery>,
) -> Result<Json<PullHistory>, AppError> {
    require_visible(&state.db, &account, "pulls").await?;
    let summary = super::pull_summary(&state.db, &account, query.banner_id).await?;

    // Capture IDs are private. The public history only needs a unique position per pull.
    let pulls = sqlx::query_as(
        "SELECT (row_number() OVER (ORDER BY pulled_at DESC, g.pull_uid DESC))::text AS pull_uid,
                banner_id, gacha_type, rarity::smallint AS rarity, item_id,
                is_pickup, is_free, pity_count, pulled_at
         FROM trainer_gacha_pulls g
         WHERE account_id = $1 AND ($2::int IS NULL OR banner_id = $2)
         ORDER BY pulled_at DESC, g.pull_uid DESC LIMIT $3 OFFSET $4",
    )
    .bind(account)
    .bind(query.banner_id)
    .bind(query.limit.unwrap_or(100).clamp(1, 500))
    .bind(query.offset.unwrap_or(0).max(0))
    .fetch_all(&state.db)
    .await?;
    Ok(Json(PullHistory { summary, pulls }))
}

#[derive(FromRow, Serialize, Debug, PartialEq)]
pub(super) struct SharedReplay {
    share_id: String,
    race_kind: String,
    race_id: Option<i64>,
    cm_id: Option<i32>,
    recorded_at: DateTime<Utc>,
    summary: Value,
    #[serde(skip)]
    owner_overview: Option<Value>,
}

#[derive(FromRow)]
struct SharedRaceRow {
    share_id: String,
    race_kind: String,
    race_id: Option<i64>,
    cm_id: Option<i32>,
    recorded_at: DateTime<Utc>,
    round_no: Option<i16>,
    race_num: Option<i16>,
    room_id: Option<i64>,
    course_id: Option<i32>,
    random_seed: Option<i32>,
    has_overview: bool,
    race_instance_id: Option<i32>,
    distance: Option<i16>,
    runner_count: Option<i16>,
    won: Option<bool>,
    best_rank: Option<i16>,
    best_card_id: Option<i32>,
    winner_card_id: Option<i32>,
    margin_ms: Option<i32>,
    average_finish_ms: Option<i32>,
    lineup_card_ids: Option<Vec<i32>>,
    lineup_ranks: Option<Vec<Option<i16>>>,
    rounds: Option<i16>,
    total_score: Option<i64>,
    own_gates: Option<Vec<i16>>,
    extra: Option<Value>,
}

fn replay_summary(summary: &Value, overview: Option<&Value>) -> Value {
    let source = overview
        .filter(|value| value.as_object().is_some_and(|fields| !fields.is_empty()))
        .or_else(|| summary.get("overview"))
        .unwrap_or(summary);
    let mut result = json!({"overview": {}});
    for key in ["round_no", "race_num"] {
        if let Some(number) = summary[key].as_u64() {
            result[key] = number.into();
        }
    }

    for key in [
        "rounds",
        "total_score",
        "best_rank",
        "best_card_id",
        "winner_card_id",
        "course_id",
        "race_instance_id",
        "distance",
        "runner_count",
        "margin_ms",
        "average_finish_ms",
    ] {
        if let Some(number) = source[key].as_u64() {
            result["overview"][key] = number.into();
        }
    }

    if let Some(won) = source["won"].as_bool() {
        result["overview"]["won"] = won.into();
    }

    for key in ["lineup_card_ids", "lineup_ranks"] {
        if let Some(values) = source[key].as_array() {
            result["overview"][key] = values
                .iter()
                .take(5)
                .map(|value| json!(value.as_u64()))
                .collect();
        }
    }

    result
}

pub(super) async fn replays_with_tables(
    db: &sqlx::PgPool,
    account: &str,
    race_kind: Option<&str>,
    cm_id: Option<i32>,
    limit: i64,
    offset: i64,
    use_new_tables: bool,
) -> Result<Vec<SharedReplay>, AppError> {
    if use_new_tables {
        let rows = sqlx::query_as::<_, SharedRaceRow>(
            "SELECT replay_id::text AS share_id, race_kind, race_id, cm_id, recorded_at,
                    round_no, race_num, room_id, course_id, random_seed,
                    has_overview, race_instance_id, distance, runner_count, won,
                    best_rank, best_card_id, winner_card_id, margin_ms, average_finish_ms,
                    lineup_card_ids, lineup_ranks, rounds, total_score, own_gates, extra
             FROM races
             WHERE account_id = $1 AND visibility = 'public' AND NOT redact_trainer
               AND ($2::text IS NULL OR race_kind = $2)
               AND ($3::int IS NULL OR cm_id = $3)
             ORDER BY recorded_at DESC, replay_id LIMIT $4 OFFSET $5",
        )
        .bind(account)
        .bind(race_kind)
        .bind(cm_id)
        .bind(limit)
        .bind(offset)
        .fetch_all(db)
        .await?;

        return Ok(rows
            .into_iter()
            .map(|row| {
                let fields = super::race_storage::RaceRebuiltFields {
                    cm_id: row.cm_id,
                    round_no: row.round_no,
                    race_num: row.race_num,
                    room_id: row.room_id,
                    course_id: row.course_id,
                    random_seed: row.random_seed,
                    has_overview: row.has_overview,
                    race_instance_id: row.race_instance_id,
                    distance: row.distance,
                    runner_count: row.runner_count,
                    won: row.won,
                    best_rank: row.best_rank,
                    best_card_id: row.best_card_id,
                    winner_card_id: row.winner_card_id,
                    margin_ms: row.margin_ms,
                    average_finish_ms: row.average_finish_ms,
                    lineup_card_ids: row.lineup_card_ids,
                    lineup_ranks: row.lineup_ranks,
                    rounds: row.rounds,
                    total_score: row.total_score,
                    own_gates: row.own_gates,
                    extra: row.extra,
                };
                let raw_summary = super::race_storage::rebuild_summary(&fields);
                let owner_overview = super::race_storage::rebuild_overview(&fields);
                let summary = replay_summary(&raw_summary, owner_overview.as_ref());
                SharedReplay {
                    share_id: row.share_id,
                    race_kind: row.race_kind,
                    race_id: row.race_id,
                    cm_id: row.cm_id,
                    recorded_at: row.recorded_at,
                    summary,
                    owner_overview: None,
                }
            })
            .collect());
    }

    let mut rows = sqlx::query_as::<_, SharedReplay>(
        "SELECT replay_id::text AS share_id, race_kind, race_id, cm_id, recorded_at, summary, owner_overview
         FROM race_replays
         WHERE account_id = $1 AND visibility = 'public' AND NOT redact_trainer
           AND ($2::text IS NULL OR race_kind = $2)
           AND ($3::int IS NULL OR cm_id = $3)
         ORDER BY recorded_at DESC, replay_id LIMIT $4 OFFSET $5",
    )
    .bind(account)
    .bind(race_kind)
    .bind(cm_id)
    .bind(limit)
    .bind(offset)
    .fetch_all(db)
    .await?;

    for row in &mut rows {
        row.summary = replay_summary(&row.summary, row.owner_overview.as_ref());
        row.owner_overview = None;
    }

    Ok(rows)
}

async fn replays(
    _: RecordsViewer,
    State(state): State<AppState>,
    Path(account): Path<String>,
    Query(query): Query<ReplayListQuery>,
) -> Result<Json<Vec<SharedReplay>>, AppError> {
    require_visible(&state.db, &account, "replays").await?;
    let rows = replays_with_tables(
        &state.db,
        &account,
        query.race_kind.as_deref(),
        query.cm_id,
        query.limit.unwrap_or(50).clamp(1, 200),
        query.offset.unwrap_or(0).max(0),
        super::race_storage::read_new_race_tables(),
    )
    .await?;

    Ok(Json(rows))
}
