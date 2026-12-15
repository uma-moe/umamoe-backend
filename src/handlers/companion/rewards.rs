use super::{normalize_region, require_owner, AppError, AppState};
use axum::{
    extract::{Path, Query, State},
    Json,
};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Deserialize)]
pub(super) struct RewardsQuery {
    region: Option<String>,
    trained_chara_id: Option<i64>,
}

#[derive(sqlx::FromRow, Serialize)]
pub(super) struct RewardRecord {
    region: String,
    source: String,
    trained_chara_id: Option<i64>,
    observed_at: DateTime<Utc>,
    results: Value,
}

pub(super) async fn history(
    State(state): State<AppState>,
    Path(account_id): Path<String>,
    Query(query): Query<RewardsQuery>,
    super::RecordsViewer(auth_user): super::RecordsViewer,
) -> Result<Json<Vec<RewardRecord>>, AppError> {
    require_owner(&state, &auth_user, &account_id).await?;
    let region = normalize_region(query.region.as_deref())?;
    if let Some(id) = query.trained_chara_id {
        if id <= 0 {
            return Err(AppError::BadRequest("Invalid veteran ID".into()));
        }
        let finish = sqlx::query_as::<_, RewardRecord>(
            "SELECT region,source,trained_chara_id,observed_at,results
             FROM trainer_play_rewards WHERE account_id=$1 AND region=$2 AND trained_chara_id=$3",
        )
        .bind(account_id)
        .bind(region)
        .bind(id)
        .fetch_all(&state.db)
        .await?;
        return Ok(Json(finish));
    }

    let rows=sqlx::query_as::<_,RewardRecord>(
        "SELECT recent.region,recent.source,recent.trained_chara_id,recent.observed_at,recent.results
         FROM (VALUES ('career_finish'),('team_trials'),('daily_race'),('jobs')) AS kind(name)
         CROSS JOIN LATERAL (
            SELECT region,source,trained_chara_id,observed_at,results,capture_id
            FROM trainer_play_rewards
            WHERE account_id=$1 AND region=$2 AND source=kind.name
            ORDER BY observed_at DESC,capture_id LIMIT 150
         ) AS recent
         ORDER BY recent.observed_at DESC,recent.capture_id"
    ).bind(account_id).bind(region).fetch_all(&state.db).await?;
    Ok(Json(rows))
}
