use super::{AppError, AppState, AuthenticatedUser, SessionUser};
use crate::middleware::companion_session::SCOPE_INGEST;
use async_trait::async_trait;
use axum::{extract::FromRequestParts, http::request::Parts};
use sqlx::PgPool;
use uuid::Uuid;

pub(crate) async fn has_records_access(db: &PgPool, user_id: Uuid) -> Result<bool, sqlx::Error> {
    sqlx::query_scalar(
        "SELECT EXISTS (
            SELECT 1 FROM companion_sessions
            WHERE user_id = $1 AND revoked_at IS NULL
              AND last_used_at IS NOT NULL AND $2 = ANY(scopes)
        )",
    )
    .bind(user_id)
    .bind(SCOPE_INGEST)
    .fetch_one(db)
    .await
}

pub(crate) struct RecordsViewer(pub AuthenticatedUser);

#[async_trait]
impl FromRequestParts<AppState> for RecordsViewer {
    type Rejection = AppError;

    async fn from_request_parts(
        parts: &mut Parts,
        state: &AppState,
    ) -> Result<Self, Self::Rejection> {
        let session = SessionUser::from_request_parts(parts, state)
            .await
            .map_err(|_| AppError::Unauthorized("Sign in to view trainer records.".into()))?;
        if !has_records_access(&state.db, session.user_id).await? {
            return Err(AppError::Forbidden(
                "Connect Companion to view trainer records.".into(),
            ));
        }

        Ok(Self(AuthenticatedUser {
            user_id: session.user_id,
        }))
    }
}
