use super::RecordsViewer;
use crate::{cache, errors::AppError, models::region::Region, AppState};
use axum::{extract::State, Json as ResponseJson};
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use sqlx::types::Json;
use std::time::Duration;

const L1_SNAPSHOT_TTL: Duration = Duration::from_secs(60);
const L2_SNAPSHOT_TTL_SECS: u64 = 120;
const DEFAULT_MAX_AGE_HOURS: i64 = 6;
const DAILY_LOG_SCORES_MAX_AGE_HOURS: i64 = 48;

fn l1_key(name: &str) -> String {
    // Each current-thread integration test has its own temporary snapshot table.
    #[cfg(test)]
    let name = format!("{:?}:{name}", std::thread::current().id());
    format!("community_snapshot:{name}")
}

#[cfg(test)]
pub(super) fn clear_test_snapshots() {
    cache::invalidate_prefix(&l1_key(""));
}

// Never rebuild a missing snapshot in an HTTP request; read through L1 DashMap -> L2 Redis -> Postgres
// with stale tolerance so momentary statistics worker restarts never trigger 503s.
pub(super) async fn snapshot_optional_with_max_age<
    T: DeserializeOwned + Serialize + Send + Unpin + 'static,
>(
    state: &AppState,
    name: &str,
    max_age_hours: i64,
) -> Result<Option<T>, AppError> {
    let mem_key = l1_key(name);
    if let Some(cached) = cache::get::<T>(&mem_key) {
        return Ok(Some(cached));
    }

    if let Some(redis) = &state.redis_store {
        let redis_key = redis.key("community_snapshot", name);
        if let Ok(Some(raw)) = redis.get_string(&redis_key).await {
            if let Ok(parsed) = serde_json::from_str::<T>(&raw) {
                let _ = cache::set(&mem_key, &parsed, L1_SNAPSHOT_TTL);
                return Ok(Some(parsed));
            }
        }
    }

    let result = sqlx::query_scalar::<_, Json<T>>(
        "SELECT payload FROM community_stat_snapshots
         WHERE name = $1 AND refreshed_at >= now() - make_interval(hours => $2)",
    )
    .bind(name)
    .bind(max_age_hours as i32)
    .fetch_optional(&state.db)
    .await;

    match result {
        Ok(Some(Json(payload))) => {
            let _ = cache::set(&mem_key, &payload, L1_SNAPSHOT_TTL);
            if let Some(redis) = &state.redis_store {
                if let Ok(serialized) = serde_json::to_string(&payload) {
                    let redis_key = redis.key("community_snapshot", name);
                    let _ = redis
                        .set_string_ex(&redis_key, &serialized, L2_SNAPSHOT_TTL_SECS)
                        .await;
                }
            }
            Ok(Some(payload))
        }
        Ok(None) => Ok(None),
        Err(sqlx::Error::Database(error)) if error.code().as_deref() == Some("42P01") => Ok(None),
        Err(error) => Err(error.into()),
    }
}

pub(super) async fn snapshot_optional<T: DeserializeOwned + Serialize + Send + Unpin + 'static>(
    state: &AppState,
    name: &str,
) -> Result<Option<T>, AppError> {
    snapshot_optional_with_max_age(state, name, DEFAULT_MAX_AGE_HOURS).await
}

pub(super) async fn snapshot<T: DeserializeOwned + Serialize + Send + Unpin + 'static>(
    state: &AppState,
    name: &str,
) -> Result<T, AppError> {
    snapshot_optional(state, name).await?.ok_or_else(|| {
        AppError::ServiceUnavailable("Community statistics are temporarily unavailable.".into())
    })
}

pub(super) async fn log_scores(
    _: RecordsViewer,
    State(state): State<AppState>,
) -> Result<ResponseJson<serde_json::Value>, AppError> {
    snapshot_optional_with_max_age(&state, "log-scores-v1", DAILY_LOG_SCORES_MAX_AGE_HOURS)
        .await?
        .map(ResponseJson)
        .ok_or_else(|| {
            AppError::ServiceUnavailable("Community statistics are temporarily unavailable.".into())
        })
}

#[derive(Deserialize, Serialize)]
pub(super) struct CmScores {
    schema_version: u32,
    events: Vec<CmEventScores>,
}

#[derive(Deserialize, Serialize)]
struct CmEventScores {
    #[serde(skip_serializing_if = "Option::is_none")]
    region: Option<Region>,
    event: i32,
    league: String,
    sample_trainers: u64,
    cutoffs: Vec<u32>,
}

pub(super) async fn cm_scores(
    _: RecordsViewer,
    State(state): State<AppState>,
) -> Result<ResponseJson<CmScores>, AppError> {
    snapshot(&state, "cm-scores-v1").await.map(ResponseJson)
}
