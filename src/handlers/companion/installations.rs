//! A companion exchanges its upload token for a key of its own.

use axum::{
    body::Bytes,
    extract::State,
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    Json,
};
use chrono::{DateTime, Utc};
use serde::Deserialize;
use serde_json::json;
use sha2::{Digest, Sha256};
use sqlx::PgPool;
use uuid::Uuid;

use crate::{
    errors::AppError,
    middleware::{
        companion_installation::{body_hash, signer},
        companion_session::{
            extract_companion_token, forget_cached_companion_session, hash_companion_token,
            DEFAULT_SCOPES, INSTALLATIONS_PATH, MAX_ACTIVE_COMPANION_SESSIONS_PER_USER,
            SCOPE_INGEST,
        },
    },
    AppState,
};

const DEFAULT_NAME: &str = "Umapyon";
const MAX_NAME_CHARS: usize = 64;

#[derive(Deserialize)]
struct Registration {
    device_name: Option<String>,
}

enum Outcome {
    Registered(Uuid),
    Refused(StatusCode, &'static str, &'static str),
}

#[derive(sqlx::FromRow)]
struct TokenOwner {
    user_id: Uuid,
    created_at: DateTime<Utc>,
    scopes: Vec<String>,
}

pub async fn register(
    State(state): State<AppState>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Response, AppError> {
    let key = match signer(&headers, "POST", INSTALLATIONS_PATH, Utc::now().timestamp()) {
        Ok(key) => key,
        Err(error) => {
            return Ok(refusal(
                StatusCode::FORBIDDEN,
                error.code(),
                "The registration is not signed correctly",
            ))
        }
    };
    if body_hash(&headers) != Some(hex::encode(Sha256::digest(&body)).as_str()) {
        return Ok(refusal(
            StatusCode::FORBIDDEN,
            "companion_proof_invalid",
            "The registration was changed on its way",
        ));
    }
    let request: Registration = serde_json::from_slice(&body)
        .map_err(|_| AppError::BadRequest("Invalid registration".into()))?;
    let name = request
        .device_name
        .as_deref()
        .map(str::trim)
        .filter(|name| !name.is_empty())
        .unwrap_or(DEFAULT_NAME);
    if name.chars().count() > MAX_NAME_CHARS {
        return Err(AppError::BadRequest("device_name is too long".into()));
    }

    let token = extract_companion_token(&headers).unwrap_or_default();
    Ok(match exchange(&state.db, token, &key, name).await? {
        Outcome::Registered(session_id) => {
            forget_cached_companion_session(session_id);
            Json(json!({ "session_id": session_id })).into_response()
        }
        Outcome::Refused(status, code, message) => refusal(status, code, message),
    })
}

async fn exchange(
    db: &PgPool,
    token: &str,
    key: &[u8; 32],
    name: &str,
) -> Result<Outcome, sqlx::Error> {
    let mut transaction = db.begin().await?;
    let owner: Option<TokenOwner> = sqlx::query_as(
        "SELECT user_id, created_at, scopes FROM companion_sessions \
         WHERE token_hash = $1 AND revoked_at IS NULL FOR UPDATE",
    )
    .bind(hash_companion_token(token))
    .fetch_optional(&mut *transaction)
    .await?;
    let Some(owner) = owner.filter(|owner| owner.scopes.iter().any(|scope| scope == SCOPE_INGEST))
    else {
        return Ok(Outcome::Refused(
            StatusCode::UNAUTHORIZED,
            "invalid_companion_session",
            "The upload token is not valid",
        ));
    };

    let known: Option<(Uuid, Uuid, Option<DateTime<Utc>>)> = sqlx::query_as(
        "SELECT session_id, user_id, revoked_at FROM companion_sessions \
         WHERE public_key = $1 FOR UPDATE",
    )
    .bind(key.as_slice())
    .fetch_optional(&mut *transaction)
    .await?;
    if let Some((session_id, user_id, revoked_at)) = known {
        // Only a token made after the player removed the installation brings it back.
        if revoked_at.is_some_and(|revoked_at| owner.created_at <= revoked_at) {
            return Ok(Outcome::Refused(
                StatusCode::FORBIDDEN,
                "companion_installation_revoked",
                "This installation was removed. Connect it again on the companion page",
            ));
        }
        if user_id == owner.user_id && revoked_at.is_none() {
            return Ok(Outcome::Registered(session_id));
        }
    }
    // Whoever signs with the key and has the new user's token may move the installation there.
    let active: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM companion_sessions WHERE user_id = $1 AND revoked_at IS NULL",
    )
    .bind(owner.user_id)
    .fetch_one(&mut *transaction)
    .await?;
    if active >= MAX_ACTIVE_COMPANION_SESSIONS_PER_USER {
        return Ok(Outcome::Refused(
            StatusCode::CONFLICT,
            "companion_session_limit",
            "Too many companion sessions. Remove one first",
        ));
    }

    let scopes: Vec<String> = DEFAULT_SCOPES.iter().map(|scope| (*scope).into()).collect();
    let session_id = sqlx::query_scalar(
        "INSERT INTO companion_sessions (user_id, device_name, token_prefix, public_key, scopes) \
         VALUES ($1, $2, $3, $4, $5) \
         ON CONFLICT (public_key) DO UPDATE \
         SET user_id = EXCLUDED.user_id, device_name = EXCLUDED.device_name, \
             revoked_at = NULL, created_at = NOW(), last_used_at = NULL \
         RETURNING session_id",
    )
    .bind(owner.user_id)
    .bind(name)
    .bind(format!("key {}", &hex::encode(key)[..8]))
    .bind(key.as_slice())
    .bind(scopes)
    .fetch_one(&mut *transaction)
    .await?;
    transaction.commit().await?;

    tracing::info!(%session_id, user_id = %owner.user_id, "companion installation registered");
    Ok(Outcome::Registered(session_id))
}

fn refusal(status: StatusCode, code: &str, message: &str) -> Response {
    let body = json!({
        "error": message,
        "code": code,
        "status": status.as_u16(),
        "server_time": Utc::now().timestamp(),
    });
    (status, Json(body)).into_response()
}

#[cfg(test)]
mod tests {
    use axum::{body::Body, http::Request, routing::post, Router};
    use ed25519_dalek::SigningKey;
    use tower::ServiceExt;

    use super::*;
    use crate::{
        handlers::test_support::{insert_user, send, session_of, state_with, Reply, TestSchema},
        middleware::{
            companion_installation::test_signer::sign, turnstile::verify_internal_credential,
        },
    };

    const UPLOAD: &str = "/ingest/batch";

    /// Its own for every test, because lookups are cached for the whole process.
    fn new_key() -> SigningKey {
        SigningKey::from_bytes(&Sha256::digest(Uuid::new_v4()).into())
    }

    struct Site {
        schema: TestSchema,
        app: Router,
    }

    impl Site {
        async fn open() -> Self {
            let schema = TestSchema::create().await.unwrap();
            let app = Router::new()
                .nest(
                    "/api/v4/companion",
                    crate::handlers::companion::protected_router(),
                )
                .route("/verify", post(verify_internal_credential))
                .with_state(state_with(schema.db.clone()));
            Self { schema, app }
        }

        async fn token(&self, user: Uuid) -> String {
            let reply = send(
                self.app.clone(),
                "POST",
                "/api/v4/companion/sessions",
                session_of(user),
                None,
            )
            .await;
            reply.body["token"].as_str().unwrap().to_owned()
        }

        async fn register(&self, token: &str, key: &SigningKey) -> Reply {
            let now = Utc::now().timestamp();
            let headers = sign(key, "POST", INSTALLATIONS_PATH, now, "official", b"{}");
            self.call(INSTALLATIONS_PATH, headers, Some(token), "{}")
                .await
        }

        async fn upload(&self, key: &SigningKey) -> Reply {
            self.ask(key, UPLOAD).await
        }

        async fn ask(&self, key: &SigningKey, path: &str) -> Reply {
            let now = Utc::now().timestamp();
            let headers = sign(key, "POST", path, now, "official", b"body");
            let context = json!({ "method": "POST", "path": path }).to_string();
            self.call("/verify", headers, None, &context).await
        }

        async fn call(
            &self,
            path: &str,
            mut headers: HeaderMap,
            token: Option<&str>,
            body: &str,
        ) -> Reply {
            headers.insert("content-type", "application/json".parse().unwrap());
            if let Some(token) = token {
                headers.insert("x-companion-token", token.parse().unwrap());
            }
            let mut request = Request::post(path)
                .body(Body::from(body.to_owned()))
                .unwrap();
            *request.headers_mut() = headers;
            Reply::of(self.app.clone().oneshot(request).await.unwrap()).await
        }

        async fn revoke(&self, user: Uuid, session: &str) {
            let uri = format!("/api/v4/companion/sessions/{session}");
            let reply = send(self.app.clone(), "DELETE", &uri, session_of(user), None).await;
            assert_eq!(reply.status, StatusCode::OK);
        }
    }

    fn session(reply: &Reply) -> String {
        assert_eq!(reply.status, StatusCode::OK, "{}", reply.body);
        reply.body["session_id"].as_str().unwrap().to_owned()
    }

    #[tokio::test]
    #[ignore = "needs ACCOUNT_TEST_DATABASE_URL"]
    async fn a_registered_key_uploads_without_the_token() {
        let site = Site::open().await;
        let user = insert_user(&site.schema.db, "player").await.unwrap();
        let installation = new_key();
        assert_eq!(
            site.upload(&installation).await.error(),
            "invalid_companion_installation"
        );

        let first = session(&site.register(&site.token(user).await, &installation).await);
        let upload = site.upload(&installation).await;
        assert_eq!(upload.status, StatusCode::OK, "{}", upload.body);
        assert_eq!(upload.body["user_id"], json!(user));
        assert_eq!(upload.body["companion_session"]["session_id"], json!(first));

        let elsewhere = site.ask(&installation, "/api/v4/companion/sessions").await;
        assert_eq!(elsewhere.status, StatusCode::FORBIDDEN);
        assert_eq!(elsewhere.error(), "companion_session_scope_denied");

        let (token_hash, public_key): (Option<String>, Vec<u8>) = sqlx::query_as(
            "SELECT token_hash, public_key FROM companion_sessions WHERE session_id = $1::uuid",
        )
        .bind(&first)
        .fetch_one(&site.schema.db)
        .await
        .unwrap();
        assert_eq!(token_hash, None);
        assert_eq!(public_key, installation.verifying_key().as_bytes());

        // A lost answer is asked for again.
        let token = site.token(user).await;
        assert_eq!(session(&site.register(&token, &installation).await), first);
        site.schema.drop().await.unwrap();
    }

    #[tokio::test]
    #[ignore = "needs ACCOUNT_TEST_DATABASE_URL"]
    async fn only_the_owner_of_a_token_registers_a_key() {
        let site = Site::open().await;
        let user = insert_user(&site.schema.db, "player").await.unwrap();
        let token = site.token(user).await;
        for wrong in ["", "uma_cmp_", &format!("{token}x")] {
            let reply = site.register(wrong, &new_key()).await;
            assert_eq!(reply.status, StatusCode::UNAUTHORIZED, "{wrong}");
        }

        let removed = site.token(user).await;
        sqlx::query("UPDATE companion_sessions SET revoked_at = NOW() WHERE token_hash = $1")
            .bind(hash_companion_token(&removed))
            .execute(&site.schema.db)
            .await
            .unwrap();
        let reply = site.register(&removed, &new_key()).await;
        assert_eq!(reply.status, StatusCode::UNAUTHORIZED);

        let now = Utc::now().timestamp();
        let signed = |path, at, body| sign(&new_key(), "POST", path, at, "official", body);
        let other_path = signed(UPLOAD, now, b"{}".as_slice());
        let changed = signed(INSTALLATIONS_PATH, now, b"{ }");
        let late = signed(INSTALLATIONS_PATH, now - 400, b"{}");
        for (headers, code) in [
            (other_path, "companion_proof_invalid"),
            (changed, "companion_proof_invalid"),
            (late, "companion_clock_off"),
            (HeaderMap::new(), "companion_proof_malformed"),
        ] {
            let reply = site
                .call(INSTALLATIONS_PATH, headers, Some(&token), "{}")
                .await;
            assert_eq!(reply.status, StatusCode::FORBIDDEN);
            assert_eq!(reply.body["code"], code);
            assert!(reply.body["server_time"].is_i64());
        }
        let keys: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM companion_sessions WHERE public_key IS NOT NULL",
        )
        .fetch_one(&site.schema.db)
        .await
        .unwrap();
        assert_eq!(keys, 0);
        site.schema.drop().await.unwrap();
    }

    #[tokio::test]
    #[ignore = "needs ACCOUNT_TEST_DATABASE_URL"]
    async fn a_removed_installation_stays_out_until_it_is_paired_again() {
        let site = Site::open().await;
        let user = insert_user(&site.schema.db, "player").await.unwrap();
        let token = site.token(user).await;
        let installation = new_key();
        let id = session(&site.register(&token, &installation).await);
        assert_eq!(site.upload(&installation).await.status, StatusCode::OK);

        site.revoke(user, &id).await;
        let upload = site.upload(&installation).await;
        assert_eq!(upload.status, StatusCode::UNAUTHORIZED);
        let again = site.register(&token, &installation).await;
        assert_eq!(again.status, StatusCode::FORBIDDEN);
        assert_eq!(again.body["code"], "companion_installation_revoked");

        let paired = site.register(&site.token(user).await, &installation).await;
        assert_eq!(session(&paired), id);
        assert_eq!(site.upload(&installation).await.status, StatusCode::OK);
        site.schema.drop().await.unwrap();
    }

    #[tokio::test]
    #[ignore = "needs ACCOUNT_TEST_DATABASE_URL"]
    async fn signing_in_as_someone_else_moves_the_installation() {
        let site = Site::open().await;
        let first = insert_user(&site.schema.db, "first").await.unwrap();
        let second = insert_user(&site.schema.db, "second").await.unwrap();
        let installation = new_key();
        let id = session(&site.register(&site.token(first).await, &installation).await);
        assert_eq!(
            site.upload(&installation).await.body["user_id"],
            json!(first)
        );

        let moved = site
            .register(&site.token(second).await, &installation)
            .await;
        assert_eq!(session(&moved), id);
        assert_eq!(
            site.upload(&installation).await.body["user_id"],
            json!(second)
        );
        site.schema.drop().await.unwrap();
    }

    #[tokio::test]
    #[ignore = "needs ACCOUNT_TEST_DATABASE_URL"]
    async fn a_player_cannot_collect_keys_without_end() {
        let site = Site::open().await;
        let user = insert_user(&site.schema.db, "player").await.unwrap();
        let token = site.token(user).await;
        let known = new_key();
        session(&site.register(&token, &known).await);
        // The token's own session and the known key count too.
        for _ in 2..MAX_ACTIVE_COMPANION_SESSIONS_PER_USER {
            session(&site.register(&token, &new_key()).await);
        }

        let reply = site.register(&token, &new_key()).await;
        assert_eq!(reply.status, StatusCode::CONFLICT);
        session(&site.register(&token, &known).await);
        site.schema.drop().await.unwrap();
    }
}
