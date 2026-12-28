//! The companion page registers the key of the Umapyon it is connected to.
//!
//! The page has the player's login and Umapyon has the key, so no upload secret ever leaves the PC.

use axum::{
    extract::State,
    http::StatusCode,
    response::{IntoResponse, Response},
    Json,
};
use serde::Deserialize;
use serde_json::json;
use sqlx::PgPool;
use uuid::Uuid;

use crate::{
    errors::AppError,
    middleware::{
        auth::SessionUser,
        companion_installation::{refusal, registered_key},
        companion_session::{
            forget_cached_companion_session, DEFAULT_SCOPES, MAX_ACTIVE_COMPANION_SESSIONS_PER_USER,
        },
    },
    AppState,
};

const DEFAULT_NAME: &str = "Umapyon";
const MAX_NAME_CHARS: usize = 64;

#[derive(Deserialize)]
pub struct Registration {
    key: String,
    /// The key's signature over the ID of the user who registers it.
    proof: String,
    device_name: Option<String>,
    /// The player asked for it, so an installation they removed before comes back.
    #[serde(default)]
    reconnect: bool,
}

enum Outcome {
    Registered(Uuid),
    Refused(StatusCode, &'static str),
}

pub async fn register(
    user: SessionUser,
    State(state): State<AppState>,
    Json(request): Json<Registration>,
) -> Result<Response, AppError> {
    if state.user_writes_disabled {
        return Err(AppError::ServiceUnavailable(
            "Connecting is unavailable while this site is read-only".into(),
        ));
    }
    let key = match registered_key(&request.key, &request.proof, user.user_id) {
        Ok(key) => key,
        Err(error) => return Ok(refusal(StatusCode::FORBIDDEN, error.code())),
    };
    let name = request
        .device_name
        .as_deref()
        .map(str::trim)
        .filter(|name| !name.is_empty())
        .unwrap_or(DEFAULT_NAME);
    if name.chars().count() > MAX_NAME_CHARS {
        return Err(AppError::BadRequest("device_name is too long".into()));
    }

    let outcome = store(&state.db, user.user_id, &key, name, request.reconnect).await?;
    Ok(match outcome {
        Outcome::Registered(session_id) => {
            forget_cached_companion_session(session_id);
            Json(json!({ "session_id": session_id, "user_id": user.user_id })).into_response()
        }
        Outcome::Refused(status, code) => refusal(status, code),
    })
}

async fn store(
    db: &PgPool,
    user_id: Uuid,
    key: &[u8; 32],
    name: &str,
    reconnect: bool,
) -> Result<Outcome, sqlx::Error> {
    let mut transaction = db.begin().await?;
    // One registration of a user at a time, or two of them could pass the limit together.
    let is_banned: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM companion_bans WHERE user_id = $1) \
         FROM (SELECT pg_advisory_xact_lock(hashtextextended('companion-keys:' || $1::text, 0))) l",
    )
    .bind(user_id)
    .fetch_one(&mut *transaction)
    .await?;
    if is_banned {
        return Ok(Outcome::Refused(StatusCode::FORBIDDEN, "companion_banned"));
    }

    let known: Option<(Uuid, Uuid, bool)> = sqlx::query_as(
        "SELECT session_id, user_id, revoked_at IS NOT NULL FROM companion_sessions \
         WHERE public_key = $1 FOR UPDATE",
    )
    .bind(key.as_slice())
    .fetch_optional(&mut *transaction)
    .await?;
    match known {
        Some((session_id, owner, false)) if owner == user_id => {
            return Ok(Outcome::Registered(session_id));
        }
        Some((_, owner, true)) if owner == user_id && !reconnect => {
            return Ok(Outcome::Refused(
                StatusCode::FORBIDDEN,
                "companion_installation_revoked",
            ));
        }
        // Someone else signed in on this PC. Umapyon uploads for them from now on.
        _ => {}
    }

    let active: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM companion_sessions WHERE user_id = $1 AND revoked_at IS NULL",
    )
    .bind(user_id)
    .fetch_one(&mut *transaction)
    .await?;
    if active >= MAX_ACTIVE_COMPANION_SESSIONS_PER_USER {
        return Ok(Outcome::Refused(
            StatusCode::CONFLICT,
            "companion_session_limit",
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
    .bind(user_id)
    .bind(name)
    .bind(format!("key {}", &hex::encode(key)[..8]))
    .bind(key.as_slice())
    .bind(scopes)
    .fetch_one(&mut *transaction)
    .await?;
    transaction.commit().await?;

    tracing::info!(%session_id, %user_id, "Umapyon registered");
    Ok(Outcome::Registered(session_id))
}

#[cfg(test)]
mod tests {
    use axum::{body::Body, http::Request, routing::post, Router};
    use chrono::Utc;
    use ed25519_dalek::SigningKey;
    use serde_json::Value;
    use sha2::{Digest, Sha256};
    use tower::ServiceExt;

    use super::*;
    use crate::{
        handlers::test_support::{insert_user, send, session_of, state_with, Reply, TestSchema},
        middleware::{
            companion_installation::test_signer::{registration, sign},
            turnstile::verify_internal_credential,
        },
    };

    const PATH: &str = "/api/v4/companion/installations";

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

        async fn post(&self, user: Uuid, body: Value) -> Reply {
            send(self.app.clone(), "POST", PATH, session_of(user), Some(body)).await
        }

        async fn register(&self, user: Uuid, key: &SigningKey) -> Reply {
            self.post(user, registration(key, user)).await
        }

        async fn reconnect(&self, user: Uuid, key: &SigningKey) -> Reply {
            let mut body = registration(key, user);
            body["reconnect"] = json!(true);
            self.post(user, body).await
        }

        /// What ingest asks for an upload with this key.
        async fn upload(&self, key: &SigningKey) -> Reply {
            self.ask(key, "/ingest/batch").await
        }

        async fn ask(&self, key: &SigningKey, path: &str) -> Reply {
            let now = Utc::now().timestamp();
            let mut headers = sign(key, "POST", path, now, "official", b"body");
            headers.insert("content-type", "application/json".parse().unwrap());
            let context = json!({ "method": "POST", "path": path }).to_string();
            let mut request = Request::post("/verify").body(Body::from(context)).unwrap();
            *request.headers_mut() = headers;
            Reply::of(self.app.clone().oneshot(request).await.unwrap()).await
        }

        async fn remove(&self, user: Uuid, session: &str) {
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
    async fn a_registered_key_uploads() {
        let site = Site::open().await;
        let user = insert_user(&site.schema.db, "player").await.unwrap();
        let umapyon = new_key();
        assert_eq!(
            site.upload(&umapyon).await.error(),
            "invalid_companion_installation"
        );

        let first = session(&site.register(user, &umapyon).await);
        let upload = site.upload(&umapyon).await;
        assert_eq!(upload.status, StatusCode::OK, "{}", upload.body);
        assert_eq!(upload.body["user_id"], json!(user));
        assert_eq!(upload.body["companion_session"]["session_id"], json!(first));

        let elsewhere = site.ask(&umapyon, "/api/v4/companion/sessions").await;
        assert_eq!(elsewhere.status, StatusCode::FORBIDDEN);
        assert_eq!(elsewhere.error(), "companion_session_scope_denied");

        // The page registers again whenever it is not sure.
        assert_eq!(session(&site.register(user, &umapyon).await), first);
        site.schema.drop().await.unwrap();
    }

    #[tokio::test]
    #[ignore = "needs ACCOUNT_TEST_DATABASE_URL"]
    async fn a_key_is_only_registered_for_the_user_it_agreed_to() {
        let site = Site::open().await;
        let user = insert_user(&site.schema.db, "player").await.unwrap();
        let thief = insert_user(&site.schema.db, "thief").await.unwrap();
        let umapyon = new_key();
        let seen = registration(&umapyon, user);
        let mut other_key = seen.clone();
        other_key["key"] = registration(&new_key(), user)["key"].clone();
        for (who, body, code) in [
            (thief, seen.clone(), "companion_proof_invalid"),
            (user, other_key, "companion_proof_invalid"),
            (
                user,
                json!({ "key": "00", "proof": "zz" }),
                "companion_proof_malformed",
            ),
        ] {
            let reply = site.post(who, body).await;
            assert_eq!(reply.status, StatusCode::FORBIDDEN);
            assert_eq!(reply.body["code"], code);
        }
        let signed_out = send(site.app.clone(), "POST", PATH, None, Some(seen)).await;
        assert_eq!(signed_out.status, StatusCode::UNAUTHORIZED);
        assert_eq!(site.upload(&umapyon).await.status, StatusCode::UNAUTHORIZED);
        site.schema.drop().await.unwrap();
    }

    #[tokio::test]
    #[ignore = "needs ACCOUNT_TEST_DATABASE_URL"]
    async fn a_removed_umapyon_only_comes_back_when_the_player_asks() {
        let site = Site::open().await;
        let user = insert_user(&site.schema.db, "player").await.unwrap();
        let umapyon = new_key();
        let id = session(&site.register(user, &umapyon).await);
        assert_eq!(site.upload(&umapyon).await.status, StatusCode::OK);

        site.remove(user, &id).await;
        let upload = site.upload(&umapyon).await;
        assert_eq!(upload.status, StatusCode::UNAUTHORIZED);
        assert_eq!(upload.error(), "companion_installation_revoked");
        let by_itself = site.register(user, &umapyon).await;
        assert_eq!(by_itself.status, StatusCode::FORBIDDEN);
        assert_eq!(by_itself.body["code"], "companion_installation_revoked");

        assert_eq!(session(&site.reconnect(user, &umapyon).await), id);
        assert_eq!(site.upload(&umapyon).await.status, StatusCode::OK);
        site.schema.drop().await.unwrap();
    }

    #[tokio::test]
    #[ignore = "needs ACCOUNT_TEST_DATABASE_URL"]
    async fn a_banned_user_uploads_with_no_key() {
        let site = Site::open().await;
        let user = insert_user(&site.schema.db, "cheater").await.unwrap();
        let umapyon = new_key();
        session(&site.register(user, &umapyon).await);
        sqlx::query("INSERT INTO companion_bans (user_id, reason) VALUES ($1, 'forged races')")
            .bind(user)
            .execute(&site.schema.db)
            .await
            .unwrap();

        assert_eq!(site.upload(&umapyon).await.error(), "companion_banned");
        for reply in [
            site.reconnect(user, &umapyon).await,
            site.register(user, &new_key()).await,
        ] {
            assert_eq!(reply.status, StatusCode::FORBIDDEN);
            assert_eq!(reply.body["code"], "companion_banned");
        }
        site.schema.drop().await.unwrap();
    }

    #[tokio::test]
    #[ignore = "needs ACCOUNT_TEST_DATABASE_URL"]
    async fn signing_in_as_someone_else_moves_the_installation() {
        let site = Site::open().await;
        let first = insert_user(&site.schema.db, "first").await.unwrap();
        let second = insert_user(&site.schema.db, "second").await.unwrap();
        let umapyon = new_key();
        let id = session(&site.register(first, &umapyon).await);
        assert_eq!(site.upload(&umapyon).await.body["user_id"], json!(first));

        assert_eq!(session(&site.register(second, &umapyon).await), id);
        assert_eq!(site.upload(&umapyon).await.body["user_id"], json!(second));
        site.schema.drop().await.unwrap();
    }

    #[tokio::test]
    #[ignore = "needs ACCOUNT_TEST_DATABASE_URL"]
    async fn a_player_cannot_collect_keys_without_end() {
        let site = Site::open().await;
        let user = insert_user(&site.schema.db, "player").await.unwrap();
        let known = new_key();
        session(&site.register(user, &known).await);
        for _ in 1..MAX_ACTIVE_COMPANION_SESSIONS_PER_USER {
            session(&site.register(user, &new_key()).await);
        }

        let reply = site.register(user, &new_key()).await;
        assert_eq!(reply.status, StatusCode::CONFLICT);
        session(&site.register(user, &known).await);
        site.schema.drop().await.unwrap();
    }
}
