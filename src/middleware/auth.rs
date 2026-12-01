use async_trait::async_trait;
use axum::{
    extract::FromRequestParts,
    http::{request::Parts, StatusCode},
    response::{IntoResponse, Response},
    Json,
};
use jsonwebtoken::errors::ErrorKind;
use serde_json::json;
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::AppState;

/// Authenticated user extracted from a valid JWT `Authorization: Bearer <token>`
/// header **or** a valid `X-API-Key` header (resolved to the key's owner).
#[derive(Debug, Clone)]
pub struct AuthenticatedUser {
    pub user_id: Uuid,
}

/// Rejection returned when the JWT is missing or invalid.
pub struct AuthRejection {
    message: String,
    status: StatusCode,
}

impl IntoResponse for AuthRejection {
    fn into_response(self) -> Response {
        let body = Json(json!({
            "error": self.message,
            "status": self.status.as_u16()
        }));
        (self.status, body).into_response()
    }
}

/// Why a request carries no usable `Authorization: Bearer <jwt>` session.
enum BearerError {
    Missing,
    Expired,
    Invalid,
}

/// The user a valid `Authorization: Bearer <jwt>` header was issued to.
fn bearer_user_id(parts: &Parts) -> Result<Uuid, BearerError> {
    let token = parts
        .headers
        .get(axum::http::header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|header| header.strip_prefix("Bearer "))
        .ok_or(BearerError::Missing)?;

    match crate::auth::verify_token(token) {
        Ok(claims) => Ok(claims.sub),
        Err(error) if matches!(error.kind(), ErrorKind::ExpiredSignature) => {
            Err(BearerError::Expired)
        }
        Err(_) => Err(BearerError::Invalid),
    }
}

#[async_trait]
impl FromRequestParts<AppState> for AuthenticatedUser {
    type Rejection = AuthRejection;

    async fn from_request_parts(
        parts: &mut Parts,
        state: &AppState,
    ) -> Result<Self, Self::Rejection> {
        // 1) Try JWT from Authorization header
        if let Ok(user_id) = bearer_user_id(parts) {
            return Ok(AuthenticatedUser { user_id });
        }

        // 2) Try API key from X-API-Key header
        if let Some(raw_key) = parts.headers.get("X-API-Key").and_then(|v| v.to_str().ok()) {
            let mut hasher = Sha256::new();
            hasher.update(raw_key.as_bytes());
            let key_hash = format!("{:x}", hasher.finalize());

            let result = sqlx::query_scalar::<_, Uuid>(
                "SELECT user_id FROM api_keys WHERE key_hash = $1 AND revoked = FALSE",
            )
            .bind(&key_hash)
            .fetch_optional(&state.db)
            .await
            .map_err(|_| AuthRejection {
                message: "Internal error resolving API key".into(),
                status: StatusCode::INTERNAL_SERVER_ERROR,
            })?;

            if let Some(user_id) = result {
                return Ok(AuthenticatedUser { user_id });
            }
        }

        Err(AuthRejection {
            message: "Missing or invalid authentication (provide Authorization: Bearer <jwt> or X-API-Key header)".into(),
            status: StatusCode::UNAUTHORIZED,
        })
    }
}

/// A signed-in website session: a valid JWT only.
///
/// API keys are refused, so a leaked key cannot take account-level actions
/// such as deleting the account.
#[derive(Debug, Clone)]
pub struct SessionUser {
    pub user_id: Uuid,
}

#[async_trait]
impl<S: Send + Sync> FromRequestParts<S> for SessionUser {
    type Rejection = AuthRejection;

    async fn from_request_parts(parts: &mut Parts, _state: &S) -> Result<Self, Self::Rejection> {
        let user_id = bearer_user_id(parts).map_err(|error| AuthRejection {
            message: session_rejection_message(&error).into(),
            status: StatusCode::UNAUTHORIZED,
        })?;

        Ok(SessionUser { user_id })
    }
}

fn session_rejection_message(error: &BearerError) -> &'static str {
    match error {
        BearerError::Missing => {
            "Sign in to continue. This action needs your session token (Authorization: Bearer <jwt>) and does not accept API keys."
        }
        BearerError::Expired => "Your session has expired. Sign in again.",
        BearerError::Invalid => "Your session is not valid. Sign in again.",
    }
}

/// Like [`AuthenticatedUser`] but does not reject when no credentials are
/// supplied. Returns `Some(user)` if a valid JWT or API key is present,
/// `None` otherwise. Useful for endpoints that have anonymous fallback
/// behaviour (e.g. partner lookup without persistence).
#[derive(Debug, Clone)]
pub struct OptionalUser(pub Option<AuthenticatedUser>);

#[async_trait]
impl FromRequestParts<AppState> for OptionalUser {
    type Rejection = std::convert::Infallible;

    async fn from_request_parts(
        parts: &mut Parts,
        state: &AppState,
    ) -> Result<Self, Self::Rejection> {
        match AuthenticatedUser::from_request_parts(parts, state).await {
            Ok(user) => Ok(OptionalUser(Some(user))),
            Err(_) => Ok(OptionalUser(None)),
        }
    }
}
