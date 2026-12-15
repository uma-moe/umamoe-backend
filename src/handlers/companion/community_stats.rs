use crate::errors::AppError;
use serde::de::DeserializeOwned;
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
