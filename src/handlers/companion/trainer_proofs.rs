//! Links trainer accounts to the signed-in user without a code in the profile comment.
//!
//! A login is trusted: the trainer is linked as soon as Umapyon reports it, unless somebody else
//! proved the trainer or uploaded for it before. The first career then locks the link. At its end
//! Umapyon names the fans it earned while the game still waits for the player to confirm it. Bots
//! read the public fan total then and after the confirmation. If it grew by the named number, the
//! sender plays on that account: before the confirmation nobody else can look the number up. The
//! first reading takes every public page into account, so a number that one of them already shows
//! proves nothing.
//!
//! Fans from Team Trials and other modes do not matter, because only the jump at the end counts.

use std::time::Duration;

use axum::{
    body::Bytes,
    extract::{OriginalUri, Path, State},
    http::HeaderMap,
    response::{IntoResponse, Response},
    routing::{get, post},
    Json, Router,
};
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use serde_json::json;
use sqlx::{PgConnection, PgPool};
use uuid::Uuid;

use crate::{
    errors::AppError,
    fan_readings,
    middleware::{auth::SessionUser, companion_installation::authenticate},
    AppState,
};

/// Smaller careers are too easy to guess.
const LEAST_CAREER_FANS: i64 = 10_000;
const MOST_CAREER_FANS: i64 = 100_000_000;
/// The profile total may leave out the fan every career starts with.
const FAN_TOLERANCE: i64 = 1;
/// Wrong numbers one user may name for a trainer that is not theirs before only the comment helps.
const MOST_MISSES: i64 = 3;
/// Numbers named for an account in the counted time, by one user and by everyone together.
const MOST_PROOFS_OF_USER: i64 = 12;
const MOST_PROOFS_OF_ACCOUNT: i64 = 30;
/// Numbers one user may name in a day for any account, because each one costs profile lookups.
const MOST_PROOFS_PER_DAY: i64 = 20;
/// Trainers one user may have that no career has locked yet.
const MOST_TRUSTED: i64 = 5;
/// Everything a linked trainer opens to its owner. Unlinking keeps these rows, so a login alone must
/// not open them. A new table with data of a trainer belongs in here.
const OWNER_TABLES: [&str; 22] = [
    "career_plans",
    "career_race_sets",
    "career_races_waiting",
    "careers",
    "race_replays",
    "race_schedules",
    "races",
    "trainer_achievements",
    "trainer_cm_chara_stats",
    "trainer_cm_results",
    "trainer_economy_balances",
    "trainer_economy_daily",
    "trainer_event_records",
    "trainer_gacha_pulls",
    "trainer_inventory_sync",
    "trainer_loh_results",
    "trainer_play_rewards",
    "trainer_support_roster",
    "trainer_trainees",
    "training_runs",
    "user_privacy_settings",
    "veteran_characters",
];

#[cfg(not(test))]
const AFTER_LOOKUPS: [Duration; 4] = [
    Duration::from_secs(8),
    Duration::from_secs(60),
    Duration::from_secs(5 * 60),
    Duration::from_secs(10 * 60),
];
#[cfg(test)]
const AFTER_LOOKUPS: [Duration; 4] = [Duration::from_millis(20); 4];

const COUNTED_DAYS: i32 = 14;
const KEPT_DAYS: i32 = 60;

pub fn router() -> Router<AppState> {
    Router::new()
        .route("/trainer-proofs", get(list).post(name_fans))
        .route("/trainer-proofs/login", post(log_in))
        .route("/trainer-proofs/allow", post(allow))
        .route("/trainer-proofs/:proof_id/finish", post(finish))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
enum TrainerState {
    /// Linked by a login. The next career locks it.
    Linked,
    /// Linked by a career or by the profile comment.
    Locked,
    /// Somebody uploaded for this trainer before, or is trusted with it. A career decides.
    NeedsCareer,
    /// Somebody else proved it. Only the profile comment moves it.
    Taken,
    /// The player removed it.
    Refused,
    /// Too many wrong numbers. Only the profile comment helps for a while.
    Paused,
}

#[derive(Debug, sqlx::FromRow)]
struct History {
    /// `NULL` if this user has no verified link.
    method: Option<String>,
    locked_by_other: bool,
    refused: bool,
    misses: i64,
    proofs_of_user: i64,
    proofs_of_account: i64,
}

impl History {
    fn state(&self) -> TrainerState {
        match self.method.as_deref() {
            Some("login") => TrainerState::Linked,
            Some(_) => TrainerState::Locked,
            None if self.locked_by_other => TrainerState::Taken,
            None if self.refused => TrainerState::Refused,
            None if self.misses >= MOST_MISSES
                || self.proofs_of_user >= MOST_PROOFS_OF_USER
                || self.proofs_of_account >= MOST_PROOFS_OF_ACCOUNT =>
            {
                TrainerState::Paused
            }
            None => TrainerState::NeedsCareer,
        }
    }
}

async fn history(
    db: &mut PgConnection,
    user_id: Uuid,
    account_id: &str,
) -> Result<History, sqlx::Error> {
    sqlx::query_as(
        r#"
        SELECT
            (SELECT verification_method FROM linked_accounts
             WHERE account_id = $2 AND user_id = $1
               AND verification_status = 'verified') AS method,
            EXISTS (SELECT 1 FROM linked_accounts
                    WHERE account_id = $2 AND user_id <> $1
                      AND verification_status = 'verified'
                      AND verification_method <> 'login') AS locked_by_other,
            EXISTS (SELECT 1 FROM trainer_logins
                    WHERE account_id = $2 AND user_id = $1 AND refused) AS refused,
            COUNT(*) FILTER (WHERE user_id = $1 AND NOT proven) AS misses,
            COUNT(*) FILTER (WHERE user_id = $1) AS proofs_of_user,
            COUNT(*) AS proofs_of_account
        FROM trainer_link_proofs
        WHERE account_id = $2 AND created_at > NOW() - make_interval(days => $3)
        "#,
    )
    .bind(user_id)
    .bind(account_id)
    .bind(COUNTED_DAYS)
    .fetch_one(db)
    .await
}

#[derive(Debug, Deserialize)]
struct Trainer {
    account_id: String,
}

/// POST /trainer-proofs/login: Umapyon saw this trainer log in on the official server.
async fn log_in(
    State(state): State<AppState>,
    OriginalUri(uri): OriginalUri,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Response, AppError> {
    refuse_if_read_only(&state)?;
    let user_id = match authenticate(&state, &headers, uri.path(), &body).await {
        Ok(user_id) => user_id,
        Err(refusal) => return Ok(refusal),
    };
    let login: Trainer = read(&body)?;
    let account_id = trainer_id(&login.account_id)?;

    let mut transaction = state.db.begin().await?;
    lock_account(&mut transaction, account_id).await?;
    let mut trainer = history(&mut transaction, user_id, account_id)
        .await?
        .state();
    sqlx::query(
        "INSERT INTO trainer_logins (user_id, account_id) VALUES ($1, $2) \
         ON CONFLICT (user_id, account_id) DO UPDATE SET seen_at = NOW()",
    )
    .bind(user_id)
    .bind(account_id)
    .execute(&mut *transaction)
    .await?;
    let is_open = matches!(trainer, TrainerState::NeedsCareer | TrainerState::Paused);
    if is_open && can_be_trusted(&mut transaction, user_id, account_id).await? {
        link(&mut transaction, user_id, account_id, "login").await?;
        trainer = TrainerState::Linked;
        tracing::info!(%user_id, account_id, "trainer linked by a login");
    }
    transaction.commit().await?;
    Ok(Json(json!({ "state": trainer })).into_response())
}

/// A login only opens a trainer nobody has used here yet, so it never shows what someone else
/// uploaded. It also stays out of the way while the player verifies the profile comment.
async fn can_be_trusted(
    db: &mut PgConnection,
    user_id: Uuid,
    account_id: &str,
) -> Result<bool, sqlx::Error> {
    let is_unused: String = OWNER_TABLES
        .iter()
        .map(|table| format!(" AND NOT EXISTS (SELECT 1 FROM {table} WHERE account_id = $2)"))
        .collect();
    sqlx::query_scalar(&format!(
        r#"
        SELECT (SELECT COUNT(*) FROM linked_accounts
                WHERE user_id = $1 AND verification_status = 'verified'
                  AND verification_method = 'login') < $3
           AND NOT EXISTS (SELECT 1 FROM linked_accounts
                           WHERE account_id = $2 AND user_id <> $1
                             AND verification_status = 'verified')
           AND NOT EXISTS (SELECT 1 FROM linked_accounts
                           WHERE account_id = $2 AND user_id = $1
                             AND verification_status = 'pending'
                             AND updated_at > NOW() - INTERVAL '1 hour')
           {is_unused}
        "#,
    ))
    .bind(user_id)
    .bind(account_id)
    .bind(MOST_TRUSTED)
    .fetch_one(db)
    .await
}

/// The database removes weaker links of other users.
async fn link(
    db: &mut PgConnection,
    user_id: Uuid,
    account_id: &str,
    method: &str,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        r#"
        INSERT INTO linked_accounts
            (user_id, account_id, verification_status, verification_method, verified_at)
        VALUES ($1, $2, 'verified', $3, NOW())
        ON CONFLICT (user_id, account_id) DO UPDATE SET
            verification_token = NULL,
            verification_status = 'verified',
            verification_method = EXCLUDED.verification_method,
            verified_at = NOW(),
            updated_at = NOW()
        "#,
    )
    .bind(user_id)
    .bind(account_id)
    .bind(method)
    .execute(db)
    .await?;
    Ok(())
}

#[derive(Debug, Deserialize)]
struct NamedFans {
    account_id: String,
    career_fans: i64,
}

/// POST /trainer-proofs: Umapyon names a career's fans before the player confirms it.
async fn name_fans(
    State(state): State<AppState>,
    OriginalUri(uri): OriginalUri,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Response, AppError> {
    refuse_if_read_only(&state)?;
    let user_id = match authenticate(&state, &headers, uri.path(), &body).await {
        Ok(user_id) => user_id,
        Err(refusal) => return Ok(refusal),
    };
    let named: NamedFans = read(&body)?;
    let account_id = trainer_id(&named.account_id)?;

    let mut transaction = state.db.begin().await?;
    lock_account(&mut transaction, account_id).await?;
    let trainer = history(&mut transaction, user_id, account_id)
        .await?
        .state();
    let named_today: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM trainer_link_proofs \
         WHERE user_id = $1 AND created_at > NOW() - INTERVAL '1 day'",
    )
    .bind(user_id)
    .fetch_one(&mut *transaction)
    .await?;
    let is_open = matches!(trainer, TrainerState::Linked | TrainerState::NeedsCareer);
    let is_usable = (LEAST_CAREER_FANS..=MOST_CAREER_FANS).contains(&named.career_fans);
    if !is_open || !is_usable || named_today >= MOST_PROOFS_PER_DAY {
        return Ok(Json(json!({ "state": trainer, "proof_id": null })).into_response());
    }

    sqlx::query(
        "DELETE FROM trainer_link_proofs \
         WHERE account_id = $1 AND created_at < NOW() - make_interval(days => $2)",
    )
    .bind(account_id)
    .bind(KEPT_DAYS)
    .execute(&mut *transaction)
    .await?;
    // Only the latest number counts, or a sender could name many and keep the one that fits.
    sqlx::query(
        "UPDATE trainer_link_proofs SET replaced_at = NOW(), expected_fans = NULL \
         WHERE user_id = $1 AND account_id = $2 AND proven IS NULL AND replaced_at IS NULL",
    )
    .bind(user_id)
    .bind(account_id)
    .execute(&mut *transaction)
    .await?;
    let proof_id: Uuid = sqlx::query_scalar(
        "INSERT INTO trainer_link_proofs (user_id, account_id, career_fans) \
         VALUES ($1, $2, $3) RETURNING proof_id",
    )
    .bind(user_id)
    .bind(account_id)
    .bind(named.career_fans)
    .fetch_one(&mut *transaction)
    .await?;
    transaction.commit().await?;

    let (db, account_id) = (state.db.clone(), account_id.to_owned());
    tokio::spawn(async move {
        if let Err(error) = read_before(&db, &account_id, proof_id).await {
            tracing::warn!(%error, %proof_id, "could not read the fans before a career");
        }
    });
    Ok(Json(json!({ "state": trainer, "proof_id": proof_id })).into_response())
}

/// POST /trainer-proofs/:proof_id/finish: the player confirmed the career.
async fn finish(
    State(state): State<AppState>,
    OriginalUri(uri): OriginalUri,
    Path(proof_id): Path<Uuid>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Response, AppError> {
    refuse_if_read_only(&state)?;
    let user_id = match authenticate(&state, &headers, uri.path(), &body).await {
        Ok(user_id) => user_id,
        Err(refusal) => return Ok(refusal),
    };
    let account_id: Option<String> = sqlx::query_scalar(
        "UPDATE trainer_link_proofs SET finished_at = NOW() \
         WHERE proof_id = $1 AND user_id = $2 AND finished_at IS NULL AND replaced_at IS NULL \
         RETURNING account_id",
    )
    .bind(proof_id)
    .bind(user_id)
    .fetch_optional(&state.db)
    .await?;
    let Some(account_id) = account_id else {
        return Err(AppError::NotFound("No open proof with this ID".into()));
    };

    let db = state.db.clone();
    tokio::spawn(async move {
        if let Err(error) = settle(&db, &account_id, proof_id, user_id).await {
            tracing::warn!(%error, %proof_id, "could not check the fans after a career");
        }
    });
    Ok(Json(json!({ "status": "ok" })).into_response())
}

async fn read_before(db: &PgPool, account_id: &str, proof_id: Uuid) -> Result<(), sqlx::Error> {
    let Some(fans) = fan_readings::public_total(db, account_id).await? else {
        return Ok(());
    };
    sqlx::query(
        "UPDATE trainer_link_proofs SET expected_fans = $2 + career_fans \
         WHERE proof_id = $1 AND expected_fans IS NULL AND proven IS NULL \
           AND replaced_at IS NULL",
    )
    .bind(proof_id)
    .bind(fans)
    .execute(db)
    .await?;
    Ok(())
}

/// Locks the trainer if its public total grew by exactly the named number.
async fn settle(
    db: &PgPool,
    account_id: &str,
    proof_id: Uuid,
    user_id: Uuid,
) -> Result<(), sqlx::Error> {
    read_after(db, account_id, proof_id).await?;

    let mut transaction = db.begin().await?;
    lock_account(&mut transaction, account_id).await?;
    let is_proven: Option<bool> = sqlx::query_scalar(
        "UPDATE trainer_link_proofs SET expected_fans = NULL WHERE proof_id = $1 RETURNING proven",
    )
    .bind(proof_id)
    .fetch_optional(&mut *transaction)
    .await?
    .flatten();
    let trainer = history(&mut transaction, user_id, account_id)
        .await?
        .state();
    tracing::info!(%proof_id, %user_id, account_id, ?is_proven, ?trainer, "career compared with the public fans");
    let is_open = !matches!(
        trainer,
        TrainerState::Locked | TrainerState::Taken | TrainerState::Refused
    );
    if is_proven == Some(true) && is_open {
        link(&mut transaction, user_id, account_id, "career").await?;
    }
    transaction.commit().await
}

/// The total can take a while to change, and other game modes add a few fans of their own. Only the
/// last reading settles for less than the named number.
async fn read_after(db: &PgPool, account_id: &str, proof_id: Uuid) -> Result<(), sqlx::Error> {
    for (number, wait) in AFTER_LOOKUPS.into_iter().enumerate() {
        tokio::time::sleep(wait).await;
        let is_open: Option<bool> = sqlx::query_scalar(
            "SELECT proven IS NULL AND replaced_at IS NULL \
             FROM trainer_link_proofs WHERE proof_id = $1",
        )
        .bind(proof_id)
        .fetch_optional(db)
        .await?;
        if is_open != Some(true) {
            return Ok(());
        }
        let Some(fans) = fan_readings::public_total(db, account_id).await? else {
            continue;
        };
        let is_last = number + 1 == AFTER_LOOKUPS.len();
        let compared = sqlx::query(
            "UPDATE trainer_link_proofs SET proven = ABS($2 - expected_fans) <= $4 \
             WHERE proof_id = $1 AND proven IS NULL AND replaced_at IS NULL \
               AND $2 > expected_fans - career_fans \
               AND ($3 OR $2 >= expected_fans - $4)",
        )
        .bind(proof_id)
        .bind(fans)
        .bind(is_last)
        .bind(FAN_TOLERANCE)
        .execute(db)
        .await?;
        if compared.rows_affected() > 0 {
            return Ok(());
        }
    }
    Ok(())
}

#[derive(Debug, Serialize)]
struct SeenTrainer {
    account_id: String,
    trainer_name: Option<String>,
    state: TrainerState,
}

/// GET /trainer-proofs: the trainers this user logged in to with Umapyon, latest first.
async fn list(
    user: SessionUser,
    State(state): State<AppState>,
) -> Result<Json<serde_json::Value>, AppError> {
    let accounts: Vec<(String, Option<String>)> = sqlx::query_as(
        "SELECT login.account_id, trainer.name \
         FROM trainer_logins login \
         LEFT JOIN trainer ON trainer.account_id = login.account_id \
         WHERE login.user_id = $1 \
         ORDER BY login.seen_at DESC \
         LIMIT 10",
    )
    .bind(user.user_id)
    .fetch_all(&state.db)
    .await?;

    let mut db = state.db.acquire().await?;
    let mut trainers = Vec::with_capacity(accounts.len());
    for (account_id, trainer_name) in accounts {
        let trainer = history(&mut db, user.user_id, &account_id).await?.state();
        trainers.push(SeenTrainer {
            account_id,
            trainer_name,
            state: trainer,
        });
    }
    Ok(Json(json!({ "trainers": trainers })))
}

/// POST /trainer-proofs/allow: the player wants a trainer back that they removed. The next login
/// links it.
async fn allow(
    user: SessionUser,
    State(state): State<AppState>,
    Json(trainer): Json<Trainer>,
) -> Result<Json<serde_json::Value>, AppError> {
    refuse_if_read_only(&state)?;
    let account_id = trainer_id(&trainer.account_id)?;
    sqlx::query("UPDATE trainer_logins SET refused = FALSE WHERE user_id = $1 AND account_id = $2")
        .bind(user.user_id)
        .bind(account_id)
        .execute(&state.db)
        .await?;
    let mut db = state.db.acquire().await?;
    let trainer = history(&mut db, user.user_id, account_id).await?.state();
    Ok(Json(json!({ "state": trainer })))
}

/// Without this, the next login would link a trainer again that the player just removed.
pub(crate) async fn note_removed(
    db: &PgPool,
    user_id: Uuid,
    account_id: &str,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        "INSERT INTO trainer_logins (user_id, account_id, refused) VALUES ($1, $2, TRUE) \
         ON CONFLICT (user_id, account_id) DO UPDATE SET refused = TRUE",
    )
    .bind(user_id)
    .bind(account_id)
    .execute(db)
    .await?;
    Ok(())
}

fn refuse_if_read_only(state: &AppState) -> Result<(), AppError> {
    if state.user_writes_disabled {
        return Err(AppError::ServiceUnavailable(
            "Linking is unavailable while this site is read-only".into(),
        ));
    }
    Ok(())
}

fn read<T: DeserializeOwned>(body: &[u8]) -> Result<T, AppError> {
    serde_json::from_slice(body).map_err(|_| AppError::BadRequest("Invalid JSON".into()))
}

fn trainer_id(text: &str) -> Result<&str, AppError> {
    let id = text.trim();
    let is_valid = (1..=19).contains(&id.len())
        && !id.starts_with('0')
        && id.bytes().all(|digit| digit.is_ascii_digit());
    is_valid
        .then_some(id)
        .ok_or_else(|| AppError::BadRequest("Invalid trainer ID".into()))
}

async fn lock_account(db: &mut PgConnection, account_id: &str) -> Result<(), sqlx::Error> {
    sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended('trainer-link:' || $1, 0))")
        .bind(account_id)
        .execute(db)
        .await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use axum::{body::Body, http::Request, http::StatusCode};
    use chrono::Utc;
    use ed25519_dalek::SigningKey;
    use serde_json::Value;
    use sha2::{Digest, Sha256};
    use tower::ServiceExt;

    use super::*;
    use crate::{
        handlers::test_support::{
            auth_app, insert_user, send, session_of, state_with, Reply, TestSchema,
        },
        middleware::companion_installation::test_signer::{registration, sign},
    };

    const TRAINER: &str = "123456789012";
    const TOTAL: i64 = 642_507_951;
    const FANS: i64 = 412_345;
    const PATH: &str = "/api/v4/companion/trainer-proofs";

    struct Site {
        schema: TestSchema,
        app: Router,
    }

    struct Player {
        user_id: Uuid,
        key: SigningKey,
    }

    impl Site {
        async fn open() -> Self {
            let schema = TestSchema::create().await.unwrap();
            sqlx::raw_sql(
                "CREATE TABLE tasks (id BIGSERIAL PRIMARY KEY, task_type TEXT, task_data JSONB, \
                     priority INTEGER, status TEXT, created_at TIMESTAMPTZ); \
                 CREATE TABLE cygames (account_id TEXT PRIMARY KEY, profile BIGINT, club BIGINT); \
                 CREATE TABLE trainer (account_id VARCHAR(255) PRIMARY KEY, name TEXT, \
                     fans BIGINT, circle_id BIGINT); \
                 INSERT INTO trainer VALUES ('123456789012', 'Lars');",
            )
            .execute(&schema.db)
            .await
            .unwrap();
            for table in OWNER_TABLES {
                sqlx::raw_sql(&format!(
                    "DROP TABLE IF EXISTS {table} CASCADE; CREATE TABLE {table} (account_id TEXT)"
                ))
                .execute(&schema.db)
                .await
                .unwrap();
            }
            let app = Router::new()
                .nest(
                    "/api/v4/companion",
                    crate::handlers::companion::protected_router(),
                )
                .with_state(state_with(schema.db.clone()));
            Self { schema, app }
        }

        /// The app behind the check that keeps scripts out of the public API.
        fn guarded(&self) -> Router {
            let guard = axum::middleware::from_fn_with_state(
                state_with(self.schema.db.clone()),
                crate::middleware::turnstile::api_protection_middleware,
            );
            self.app.clone().layer(guard)
        }

        async fn player(&self, name: &str) -> Player {
            let user_id = insert_user(&self.schema.db, name).await.unwrap();
            let key = SigningKey::from_bytes(&Sha256::digest(Uuid::new_v4()).into());
            let path = "/api/v4/companion/installations";
            let body = registration(&key, user_id);
            let reply = send(
                self.app.clone(),
                "POST",
                path,
                session_of(user_id),
                Some(body),
            )
            .await;
            assert_eq!(reply.status, StatusCode::OK, "{}", reply.body);
            Player { user_id, key }
        }

        async fn umapyon(&self, player: &Player, path: &str, body: Value) -> Reply {
            let (path, body) = (format!("{PATH}{path}"), body.to_string());
            let now = Utc::now().timestamp();
            let headers = sign(&player.key, "POST", &path, now, "official", body.as_bytes());
            self.raw(&path, headers, body).await
        }

        async fn raw(&self, path: &str, headers: HeaderMap, body: String) -> Reply {
            let mut request = Request::post(path).body(Body::from(body)).unwrap();
            *request.headers_mut() = headers;
            Reply::of(self.guarded().oneshot(request).await.unwrap()).await
        }

        async fn login(&self, player: &Player, trainer: &str) -> Value {
            let body = json!({ "account_id": trainer });
            let reply = self.umapyon(player, "/login", body).await;
            assert_eq!(reply.status, StatusCode::OK, "{}", reply.body);
            reply.body["state"].clone()
        }

        async fn name(&self, player: &Player, trainer: &str, fans: i64) -> Value {
            let body = json!({ "account_id": trainer, "career_fans": fans });
            self.umapyon(player, "", body).await.body
        }

        async fn finish(&self, player: &Player, proof: &Value) -> Reply {
            let id = proof["proof_id"].as_str().unwrap();
            self.umapyon(player, &format!("/{id}/finish"), json!({}))
                .await
        }

        /// What the public pages of a trainer show. Without a club there is only the profile.
        async fn shows(&self, trainer: &str, profile: i64, club: Option<i64>) {
            sqlx::query(
                "INSERT INTO cygames (account_id, profile, club) VALUES ($1, $2, $3) \
                 ON CONFLICT (account_id) DO UPDATE SET profile = $2, club = $3",
            )
            .bind(trainer)
            .bind(profile)
            .bind(club)
            .execute(&self.schema.db)
            .await
            .unwrap();
        }

        /// Answers the lookups like the worker for a while.
        async fn bots_work(&self, rounds: u32) {
            for _ in 0..rounds {
                sqlx::query(
                    "WITH task AS (UPDATE tasks SET status = 'completed' \
                                   WHERE status = 'pending' RETURNING task_data) \
                     INSERT INTO trainer (account_id, fans, circle_id) \
                     SELECT account_id, \
                            MAX(CASE WHEN task_data ? 'circle_id' THEN club ELSE profile END), \
                            MAX(CASE WHEN club IS NOT NULL THEN 77 END) \
                     FROM task JOIN cygames ON account_id = task_data->>'account_id' \
                     GROUP BY account_id \
                     ON CONFLICT (account_id) DO UPDATE SET \
                         fans = EXCLUDED.fans, circle_id = EXCLUDED.circle_id",
                )
                .execute(&self.schema.db)
                .await
                .unwrap();
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        }

        async fn expected_fans(&self) -> Option<i64> {
            sqlx::query_scalar("SELECT expected_fans FROM trainer_link_proofs")
                .fetch_one(&self.schema.db)
                .await
                .unwrap()
        }

        async fn career(&self, player: &Player, trainer: &str, named: i64, earned: i64) -> Value {
            self.shows(trainer, TOTAL, None).await;
            let proof = self.name(player, trainer, named).await;
            self.bots_work(10).await;
            self.shows(trainer, TOTAL + earned, None).await;
            self.finish(player, &proof).await;
            self.bots_work(60).await;
            proof
        }

        async fn trainers(&self, player: &Player) -> Value {
            let session = session_of(player.user_id);
            send(self.app.clone(), "GET", PATH, session, None)
                .await
                .body["trainers"]
                .clone()
        }

        async fn state(&self, player: &Player) -> Value {
            self.trainers(player).await[0]["state"].clone()
        }

        async fn links(&self) -> Vec<(Uuid, String, String)> {
            sqlx::query_as(
                "SELECT user_id, account_id, verification_method FROM linked_accounts \
                 WHERE verification_status = 'verified' ORDER BY id",
            )
            .fetch_all(&self.schema.db)
            .await
            .unwrap()
        }

        async fn uploaded_before(&self, table: &str) {
            sqlx::query(&format!("INSERT INTO {table} (account_id) VALUES ($1)"))
                .bind(TRAINER)
                .execute(&self.schema.db)
                .await
                .unwrap();
        }

        async fn unlink(&self, player: &Player, trainer: &str) {
            let app = auth_app(self.schema.db.clone());
            let path = format!("/api/auth/link/{trainer}");
            let reply = send(app, "DELETE", &path, session_of(player.user_id), None).await;
            assert_eq!(reply.status, StatusCode::OK);
        }

        async fn link_with_comment(&self, player: &Player, trainer: &str) -> StatusCode {
            let app = auth_app(self.schema.db.clone());
            let body = json!({ "account_id": trainer });
            let session = session_of(player.user_id);
            let status = send(app, "POST", "/api/auth/link", session, Some(body))
                .await
                .status;
            sqlx::query(
                "UPDATE linked_accounts SET verification_status = 'verified', verified_at = NOW() \
                 WHERE user_id = $1 AND account_id = $2 AND verification_status = 'pending'",
            )
            .bind(player.user_id)
            .bind(trainer)
            .execute(&self.schema.db)
            .await
            .unwrap();
            status
        }

        async fn close(self) {
            self.schema.drop().await.unwrap();
        }
    }

    fn link_of(player: &Player, trainer: &str, method: &str) -> (Uuid, String, String) {
        (player.user_id, trainer.into(), method.into())
    }

    #[tokio::test]
    #[ignore = "needs ACCOUNT_TEST_DATABASE_URL"]
    async fn a_login_links_at_once_and_the_first_career_locks_it() {
        let site = Site::open().await;
        let player = site.player("player").await;
        assert_eq!(site.login(&player, TRAINER).await, "linked");
        assert_eq!(site.links().await, [link_of(&player, TRAINER, "login")]);
        assert_eq!(
            site.trainers(&player).await,
            json!([{ "account_id": TRAINER, "trainer_name": "Lars", "state": "linked" }])
        );

        site.career(&player, TRAINER, FANS, FANS).await;
        assert_eq!(site.links().await, [link_of(&player, TRAINER, "career")]);
        assert_eq!(site.state(&player).await, "locked");
        assert_eq!(site.login(&player, TRAINER).await, "locked");
        assert_eq!(
            site.name(&player, TRAINER, FANS).await,
            json!({ "state": "locked", "proof_id": null })
        );
        site.close().await;
    }

    #[tokio::test]
    #[ignore = "needs ACCOUNT_TEST_DATABASE_URL"]
    async fn a_career_that_does_not_fit_keeps_the_link_and_the_next_one_tries_again() {
        let site = Site::open().await;
        let player = site.player("player").await;
        site.login(&player, TRAINER).await;
        for miss in [FANS + 2, FANS - 2, 2 * FANS, 3 * FANS] {
            site.career(&player, TRAINER, miss, FANS).await;
            assert_eq!(site.links().await, [link_of(&player, TRAINER, "login")]);
        }
        site.career(&player, TRAINER, FANS, FANS - 1).await;
        assert_eq!(site.links().await, [link_of(&player, TRAINER, "career")]);
        site.close().await;
    }

    #[tokio::test]
    #[ignore = "needs ACCOUNT_TEST_DATABASE_URL"]
    async fn a_login_never_opens_what_someone_else_uploaded_but_a_career_does() {
        for table in OWNER_TABLES {
            let site = Site::open().await;
            let player = site.player("player").await;
            site.uploaded_before(table).await;
            assert_eq!(site.login(&player, TRAINER).await, "needs_career");
            assert!(site.links().await.is_empty(), "{table}");
            site.career(&player, TRAINER, FANS, FANS).await;
            assert_eq!(site.links().await, [link_of(&player, TRAINER, "career")]);
            site.close().await;
        }
    }

    #[tokio::test]
    #[ignore = "needs ACCOUNT_TEST_DATABASE_URL"]
    async fn a_trusted_link_gives_way_to_a_career_and_to_the_comment() {
        for by_comment in [false, true] {
            let site = Site::open().await;
            let (owner, squatter) = (site.player("owner").await, site.player("squatter").await);
            assert_eq!(site.login(&squatter, TRAINER).await, "linked");
            assert_eq!(site.login(&owner, TRAINER).await, "needs_career");
            assert_eq!(site.links().await, [link_of(&squatter, TRAINER, "login")]);

            let method = if by_comment {
                assert_eq!(
                    site.link_with_comment(&owner, TRAINER).await,
                    StatusCode::OK
                );
                "comment"
            } else {
                site.career(&owner, TRAINER, FANS, FANS).await;
                "career"
            };
            assert_eq!(site.links().await, [link_of(&owner, TRAINER, method)]);
            assert_eq!(site.login(&squatter, TRAINER).await, "taken");
            let refused = site.name(&squatter, TRAINER, FANS).await;
            assert_eq!(refused, json!({ "state": "taken", "proof_id": null }));
            site.close().await;
        }
    }

    #[tokio::test]
    #[ignore = "needs ACCOUNT_TEST_DATABASE_URL"]
    async fn only_the_comment_takes_a_locked_trainer_back() {
        let site = Site::open().await;
        let (owner, other) = (site.player("owner").await, site.player("other").await);
        for trainer in [TRAINER, "555555555555"] {
            site.login(&other, trainer).await;
            site.career(&other, trainer, FANS, FANS).await;
        }
        assert_eq!(site.login(&owner, TRAINER).await, "taken");
        assert_eq!(
            site.link_with_comment(&owner, TRAINER).await,
            StatusCode::OK
        );
        assert_eq!(
            site.links().await,
            [
                link_of(&other, "555555555555", "career"),
                link_of(&owner, TRAINER, "comment"),
            ]
        );
        assert_eq!(
            site.link_with_comment(&other, TRAINER).await,
            StatusCode::BAD_REQUEST
        );
        site.close().await;
    }

    #[tokio::test]
    #[ignore = "needs ACCOUNT_TEST_DATABASE_URL"]
    async fn a_removed_trainer_stays_away_until_the_player_wants_it_back() {
        let site = Site::open().await;
        let player = site.player("player").await;
        site.login(&player, TRAINER).await;
        site.unlink(&player, TRAINER).await;
        assert_eq!(site.login(&player, TRAINER).await, "refused");
        assert_eq!(
            site.name(&player, TRAINER, FANS).await["proof_id"],
            Value::Null
        );
        assert!(site.links().await.is_empty());

        let body = json!({ "account_id": TRAINER });
        let session = session_of(player.user_id);
        let path = format!("{PATH}/allow");
        let reply = send(site.app.clone(), "POST", &path, session, Some(body)).await;
        assert_eq!(reply.body["state"], "needs_career");
        assert_eq!(site.login(&player, TRAINER).await, "linked");
        site.close().await;
    }

    #[tokio::test]
    #[ignore = "needs ACCOUNT_TEST_DATABASE_URL"]
    async fn a_career_that_is_still_checked_does_not_bring_a_removed_trainer_back() {
        let site = Site::open().await;
        let player = site.player("player").await;
        site.login(&player, TRAINER).await;
        site.shows(TRAINER, TOTAL, None).await;
        let proof = site.name(&player, TRAINER, FANS).await;
        site.bots_work(10).await;
        site.shows(TRAINER, TOTAL + FANS, None).await;
        site.finish(&player, &proof).await;
        site.unlink(&player, TRAINER).await;
        site.bots_work(60).await;
        assert!(site.links().await.is_empty());
        site.close().await;
    }

    #[tokio::test]
    #[ignore = "needs ACCOUNT_TEST_DATABASE_URL"]
    async fn a_user_is_trusted_with_a_few_trainers_only() {
        let site = Site::open().await;
        let player = site.player("player").await;
        for number in 0..MOST_TRUSTED {
            let trainer = format!("{}", 1_000 + number);
            assert_eq!(site.login(&player, &trainer).await, "linked");
        }
        assert_eq!(site.login(&player, "2000").await, "needs_career");
        site.career(&player, "1000", FANS, FANS).await;
        assert_eq!(site.login(&player, "2000").await, "linked");
        site.close().await;
    }

    #[tokio::test]
    #[ignore = "needs ACCOUNT_TEST_DATABASE_URL"]
    async fn a_total_that_changes_late_still_counts() {
        let site = Site::open().await;
        let player = site.player("player").await;
        site.login(&player, TRAINER).await;
        site.shows(TRAINER, TOTAL, None).await;
        let proof = site.name(&player, TRAINER, FANS).await;
        site.bots_work(10).await;
        assert_eq!(site.finish(&player, &proof).await.status, StatusCode::OK);
        // Team Trials show up before the career does.
        site.shows(TRAINER, TOTAL + 1, None).await;
        site.bots_work(12).await;
        assert_eq!(site.state(&player).await, "linked");
        site.shows(TRAINER, TOTAL + FANS, None).await;
        site.bots_work(60).await;
        assert_eq!(site.state(&player).await, "locked");

        assert_eq!(site.expected_fans().await, None);
        let again = site.finish(&player, &proof).await;
        assert_eq!(again.status, StatusCode::NOT_FOUND);
        site.close().await;
    }

    #[tokio::test]
    #[ignore = "needs ACCOUNT_TEST_DATABASE_URL"]
    async fn a_number_that_one_page_already_shows_proves_nothing() {
        for (profile, club) in [(TOTAL + FANS, TOTAL), (TOTAL, TOTAL + FANS)] {
            let site = Site::open().await;
            let watcher = site.player("watcher").await;
            site.uploaded_before("training_runs").await;
            site.shows(TRAINER, profile, Some(club)).await;
            let proof = site.name(&watcher, TRAINER, FANS).await;
            site.bots_work(20).await;
            site.shows(TRAINER, TOTAL + FANS, Some(TOTAL + FANS)).await;
            site.finish(&watcher, &proof).await;
            site.bots_work(80).await;
            assert!(site.links().await.is_empty());
            site.close().await;
        }
    }

    #[tokio::test]
    #[ignore = "needs ACCOUNT_TEST_DATABASE_URL"]
    async fn without_the_club_page_there_is_no_proof() {
        let site = Site::open().await;
        let player = site.player("player").await;
        site.shows(TRAINER, TOTAL, Some(TOTAL)).await;
        site.name(&player, TRAINER, FANS).await;
        tokio::time::sleep(Duration::from_millis(20)).await;
        site.bots_work(1).await;
        // Longer than the wait for a reading.
        tokio::time::sleep(Duration::from_millis(1_500)).await;

        assert_eq!(site.expected_fans().await, None);
        let lookups: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM tasks")
            .fetch_one(&site.schema.db)
            .await
            .unwrap();
        assert_eq!(lookups, 2);
        site.close().await;
    }

    #[tokio::test]
    #[ignore = "needs ACCOUNT_TEST_DATABASE_URL"]
    async fn a_career_locks_a_trainer_in_a_club_too() {
        let site = Site::open().await;
        let player = site.player("player").await;
        site.login(&player, TRAINER).await;
        site.shows(TRAINER, TOTAL, Some(TOTAL)).await;
        let proof = site.name(&player, TRAINER, FANS).await;
        site.bots_work(20).await;
        assert_eq!(site.expected_fans().await, Some(TOTAL + FANS));
        site.shows(TRAINER, TOTAL + FANS, Some(TOTAL)).await;
        site.finish(&player, &proof).await;
        site.bots_work(80).await;
        assert_eq!(site.state(&player).await, "locked");
        site.close().await;
    }

    #[tokio::test]
    #[ignore = "needs ACCOUNT_TEST_DATABASE_URL"]
    async fn an_old_total_does_not_answer_a_failed_lookup() {
        let site = Site::open().await;
        let player = site.player("player").await;
        site.name(&player, TRAINER, FANS).await;
        sqlx::raw_sql("UPDATE trainer SET fans = 1; UPDATE tasks SET status = 'failed'")
            .execute(&site.schema.db)
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(site.expected_fans().await, None);
        site.close().await;
    }

    #[tokio::test]
    #[ignore = "needs ACCOUNT_TEST_DATABASE_URL"]
    async fn three_wrong_numbers_for_a_strange_trainer_end_it() {
        let site = Site::open().await;
        let player = site.player("player").await;
        site.uploaded_before("training_runs").await;
        site.login(&player, TRAINER).await;
        for miss in [FANS + 2, FANS - 2, 2 * FANS] {
            assert_eq!(site.state(&player).await, "needs_career");
            site.career(&player, TRAINER, miss, FANS).await;
        }
        assert_eq!(site.state(&player).await, "paused");
        let refused = site.name(&player, TRAINER, FANS).await;
        assert_eq!(refused, json!({ "state": "paused", "proof_id": null }));
        assert!(site.links().await.is_empty());
        site.close().await;
    }

    #[tokio::test]
    #[ignore = "needs ACCOUNT_TEST_DATABASE_URL"]
    async fn only_the_latest_number_counts() {
        let site = Site::open().await;
        let player = site.player("player").await;
        site.login(&player, TRAINER).await;
        site.shows(TRAINER, TOTAL, None).await;
        let first = site.name(&player, TRAINER, FANS).await;
        site.bots_work(10).await;
        site.finish(&player, &first).await;
        site.name(&player, TRAINER, 2 * FANS).await;
        site.shows(TRAINER, TOTAL + FANS, None).await;
        site.bots_work(60).await;

        let replaced = site.finish(&player, &first).await;
        assert_eq!(replaced.status, StatusCode::NOT_FOUND);
        assert_eq!(site.state(&player).await, "linked");
        site.close().await;
    }

    #[tokio::test]
    #[ignore = "needs ACCOUNT_TEST_DATABASE_URL"]
    async fn many_users_cannot_guess_together() {
        let site = Site::open().await;
        site.uploaded_before("training_runs").await;
        let mut states = Vec::new();
        for number in 0..=MOST_PROOFS_OF_ACCOUNT {
            let player = site.player(&format!("guesser {number}")).await;
            states.push(site.name(&player, TRAINER, FANS + 10 * number).await["state"].clone());
        }
        assert_eq!(states.pop().unwrap(), "paused");
        assert!(states.iter().all(|state| state == "needs_career"));
        site.close().await;
    }

    #[tokio::test]
    #[ignore = "needs ACCOUNT_TEST_DATABASE_URL"]
    async fn numbers_that_are_easy_to_guess_and_broken_ids_are_refused() {
        let site = Site::open().await;
        let player = site.player("player").await;
        for fans in [
            i64::MIN,
            0,
            LEAST_CAREER_FANS - 1,
            MOST_CAREER_FANS + 1,
            i64::MAX,
        ] {
            assert_eq!(
                site.name(&player, TRAINER, fans).await["proof_id"],
                Value::Null
            );
        }
        for trainer in ["", "0123", "12a", "-5", "12345678901234567890"] {
            let body = json!({ "account_id": trainer, "career_fans": FANS });
            for path in ["", "/login"] {
                let reply = site.umapyon(&player, path, body.clone()).await;
                assert_eq!(reply.status, StatusCode::BAD_REQUEST, "{trainer:?}");
            }
        }
        site.close().await;
    }

    #[tokio::test]
    #[ignore = "needs ACCOUNT_TEST_DATABASE_URL"]
    async fn a_verified_comment_leaves_other_comments_alone() {
        let site = Site::open().await;
        let (first, second) = (site.player("first").await, site.player("second").await);
        for player in [&first, &second] {
            sqlx::query("INSERT INTO linked_accounts (user_id, account_id) VALUES ($1, $2)")
                .bind(player.user_id)
                .bind(TRAINER)
                .execute(&site.schema.db)
                .await
                .unwrap();
        }
        sqlx::query("UPDATE linked_accounts SET verification_status = 'verified'")
            .execute(&site.schema.db)
            .await
            .unwrap();
        assert_eq!(site.links().await.len(), 2);
        site.close().await;
    }

    #[tokio::test]
    #[ignore = "needs ACCOUNT_TEST_DATABASE_URL"]
    async fn a_login_does_not_disturb_a_comment_that_is_being_verified() {
        let site = Site::open().await;
        let player = site.player("player").await;
        sqlx::query(
            "INSERT INTO linked_accounts (user_id, account_id, verification_token) \
             VALUES ($1, $2, 'token')",
        )
        .bind(player.user_id)
        .bind(TRAINER)
        .execute(&site.schema.db)
        .await
        .unwrap();
        assert_eq!(site.login(&player, TRAINER).await, "needs_career");
        sqlx::query("UPDATE linked_accounts SET updated_at = NOW() - INTERVAL '2 hours'")
            .execute(&site.schema.db)
            .await
            .unwrap();
        assert_eq!(site.login(&player, TRAINER).await, "linked");
        site.close().await;
    }

    #[tokio::test]
    #[ignore = "needs ACCOUNT_TEST_DATABASE_URL"]
    async fn nobody_reports_for_someone_else() {
        let site = Site::open().await;
        let (player, other) = (site.player("player").await, site.player("other").await);
        let proof = site.name(&player, TRAINER, FANS).await;
        let reported = site.finish(&other, &proof).await;
        assert_eq!(reported.status, StatusCode::NOT_FOUND);

        let path = format!("{PATH}/login");
        let (now, body) = (Utc::now().timestamp(), json!({ "account_id": TRAINER }));
        let signed = |server, path: &str, text: &str| {
            sign(&player.key, "POST", path, now, server, text.as_bytes())
        };
        let text = body.to_string();
        let unsigned = site.raw(&path, HeaderMap::new(), text.clone()).await;
        assert!(unsigned.status.is_client_error());
        let mut key_only = signed("official", &path, &text);
        key_only.remove(crate::middleware::companion_installation::PROOF_HEADER);
        let elsewhere = "/api/v4/companion/sessions";
        let reply = site
            .raw(
                elsewhere,
                signed("official", elsewhere, &text),
                text.clone(),
            )
            .await;
        assert_eq!(reply.body["code"], "companion_session_scope_denied");

        let stranger = SigningKey::from_bytes(&[9; 32]);
        for (headers, code) in [
            (key_only, "companion_proof_malformed"),
            (signed("official", PATH, &text), "companion_proof_invalid"),
            (signed("official", &path, "{}"), "companion_proof_invalid"),
            (signed("unverified", &path, &text), "server_unverified"),
            (
                sign(&stranger, "POST", &path, now, "official", text.as_bytes()),
                "invalid_companion_installation",
            ),
        ] {
            let reply = site.raw(&path, headers, text.clone()).await;
            assert_eq!(reply.body["code"], code);
        }
        assert!(site.links().await.is_empty());
        site.close().await;
    }

    #[test]
    fn owner_tables_includes_careers() {
        assert!(OWNER_TABLES.contains(&"careers"));
    }

    #[test]
    fn owner_tables_includes_races() {
        assert!(OWNER_TABLES.contains(&"races"));
        assert!(OWNER_TABLES.contains(&"career_races_waiting"));
        assert!(OWNER_TABLES.contains(&"career_race_sets"));
    }
}
