use super::RecordsViewer;
use crate::{errors::AppError, models::region::Region, AppState};
use axum::{extract::State, Json as ResponseJson};
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use sqlx::{types::Json, PgPool};

// Never rebuild a missing snapshot in an HTTP request.
pub(super) async fn snapshot<T: DeserializeOwned + Send + Unpin + 'static>(
    db: &PgPool,
    name: &str,
) -> Result<T, AppError> {
    let result = sqlx::query_scalar::<_, Json<T>>(
        "SELECT payload FROM community_stat_snapshots
         WHERE name = $1 AND refreshed_at >= now() - interval '15 minutes'",
    )
    .bind(name)
    .fetch_optional(db)
    .await;

    match result {
        Ok(Some(Json(payload))) => return Ok(payload),
        Ok(None) => {}
        Err(sqlx::Error::Database(error)) if error.code().as_deref() == Some("42P01") => {}
        Err(error) => return Err(error.into()),
    }

    Err(AppError::ServiceUnavailable(
        "Community statistics are temporarily unavailable.".into(),
    ))
}

pub(super) async fn log_scores(
    _: RecordsViewer,
    State(state): State<AppState>,
) -> Result<ResponseJson<serde_json::Value>, AppError> {
    snapshot(&state.db, "log-scores-v1").await.map(ResponseJson)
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
    snapshot(&state.db, "cm-scores-v1").await.map(ResponseJson)
}
