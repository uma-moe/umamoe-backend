//! Links a trainer account to the signed-in user without a code in the profile comment.
//!
//! There are two ways. The quick one is a login: the companion reports it, and the public profile
//! has to show a login at the same moment. Someone who watches the profile closely enough could do
//! the same, so such a link gives way to every other proof and never opens the uploads of an
//! earlier owner.
//!
//! The strong one is a career. At its end the companion names the fans it earned while the game
//! still waits for the player to confirm it. Bots read the public fan total then and after the
//! confirmation. If it grew by the named number, the sender plays on that account: before the
//! confirmation nobody else can look the number up. The first reading takes every public page into
//! account, so a number that one of them already shows proves nothing.

use std::time::Duration;

use axum::{
    extract::{Path, State},
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::{get, post},
    Json, Router,
};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::json;
use sqlx::{PgConnection, PgPool};
use uuid::Uuid;

use crate::{
    errors::AppError,
    fan_readings,
    middleware::{
        auth::SessionUser,
        companion_session::{
            extract_companion_token, is_valid_companion_token_format,
            record_companion_session_used, resolve_companion_session_cached, SCOPE_INGEST,
        },
    },
    AppState,
};

/// Smaller careers are too easy to guess.
const LEAST_CAREER_FANS: i64 = 10_000;
const MOST_CAREER_FANS: i64 = 100_000_000;
/// The profile total may leave out the fan every career starts with.
const FAN_TOLERANCE: i64 = 1;
/// Wrong numbers one user may name for an account before only the comment helps.
const MOST_MISSES: i64 = 3;
/// Numbers named for an account in the counted time, by one user and by everyone together.
const MOST_PROOFS_OF_USER: i64 = 12;
const MOST_PROOFS_OF_ACCOUNT: i64 = 30;
/// Numbers one user may name in a day for any account, because each one costs profile lookups.
const MOST_PROOFS_PER_DAY: i64 = 20;

/// How far the public login time may be from the moment the companion reported the login.
const LOGIN_SECONDS_BEFORE: i32 = 30;
const LOGIN_SECONDS_AFTER: i32 = 5;
/// Reported logins that did not match before only a career or the comment helps.
const MOST_LOGIN_MISSES_OF_USER: i64 = 3;
const MOST_LOGIN_MISSES_OF_ACCOUNT: i64 = 6;
const MOST_LOGINS_PER_DAY: i64 = 10;

#[cfg(not(test))]
const LOGIN_LOOKUPS: [Duration; 3] = [
    Duration::ZERO,
    Duration::from_secs(5),
    Duration::from_secs(20),
];
#[cfg(test)]
const LOGIN_LOOKUPS: [Duration; 3] = [Duration::from_millis(5); 3];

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
        .route("/trainer-proofs/answer", post(answer))
        .route("/trainer-proofs/:proof_id/finish", post(finish))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
enum TrainerState {
    /// The next login or finished career decides.
    Watching,
    /// Proven, and the player has not answered yet.
    Proven,
    Linked,
    Taken,
    Declined,
    Paused,
}

#[derive(Debug, sqlx::FromRow)]
struct History {
    verified_by_user: bool,
    verified_by_other: bool,
    declined: bool,
    proven_by_career: bool,
    proven_by_login: bool,
    misses: i64,
    proofs_of_user: i64,
    proofs_of_account: i64,
}

impl History {
    fn state(&self) -> TrainerState {
        if self.verified_by_user {
            TrainerState::Linked
        } else if self.verified_by_other {
            TrainerState::Taken
        } else if self.declined {
            TrainerState::Declined
        } else if self.proven_by_career || self.proven_by_login {
            TrainerState::Proven
        } else if self.misses >= MOST_MISSES
            || self.proofs_of_user >= MOST_PROOFS_OF_USER
            || self.proofs_of_account >= MOST_PROOFS_OF_ACCOUNT
        {
            TrainerState::Paused
        } else {
            TrainerState::Watching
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
        WITH matching_logins AS (
            SELECT user_id
            FROM trainer_logins
            WHERE account_id = $2 AND linked IS NULL
              AND reported_at > NOW() - make_interval(days => $4)
              AND public_login_at BETWEEN reported_at - make_interval(secs => $5)
                                      AND reported_at + make_interval(secs => $6)
        )
        SELECT
            EXISTS (SELECT 1 FROM linked_accounts
                    WHERE account_id = $2 AND user_id = $1
                      AND verification_status = 'verified') AS verified_by_user,
            EXISTS (SELECT 1 FROM linked_accounts
                    WHERE account_id = $2 AND user_id <> $1
                      AND verification_status = 'verified'
                      AND verification_method <> 'login') AS verified_by_other,
            COALESCE(BOOL_OR(linked = FALSE) FILTER (WHERE user_id = $1), FALSE)
                OR EXISTS (SELECT 1 FROM trainer_logins
                           WHERE account_id = $2 AND user_id = $1
                             AND linked = FALSE) AS declined,
            COALESCE(BOOL_OR(linked IS NULL AND ABS(fans_after - fans_before - career_fans) <= $3)
                FILTER (WHERE user_id = $1), FALSE) AS proven_by_career,
            EXISTS (SELECT 1 FROM matching_logins WHERE user_id = $1)
                AND NOT EXISTS (SELECT 1 FROM matching_logins WHERE user_id <> $1)
                AND NOT EXISTS (SELECT 1 FROM linked_accounts
                                WHERE account_id = $2 AND user_id <> $1
                                  AND verification_status = 'verified') AS proven_by_login,
            COUNT(*) FILTER (WHERE user_id = $1 AND recent AND linked IS NULL
                AND ABS(fans_after - fans_before - career_fans) > $3) AS misses,
            COUNT(*) FILTER (WHERE user_id = $1 AND recent AND linked IS NULL) AS proofs_of_user,
            COUNT(*) FILTER (WHERE recent AND linked IS NULL) AS proofs_of_account
        FROM (
            SELECT *, created_at > NOW() - make_interval(days => $4) AS recent
            FROM trainer_link_proofs
            WHERE account_id = $2
        ) proofs
        "#,
    )
    .bind(user_id)
    .bind(account_id)
    .bind(FAN_TOLERANCE)
    .bind(COUNTED_DAYS)
    .bind(LOGIN_SECONDS_BEFORE)
    .bind(LOGIN_SECONDS_AFTER)
    .fetch_one(db)
    .await
}

#[derive(Debug, Deserialize)]
struct LoggedIn {
    account_id: String,
}

/// POST /trainer-proofs/login: the companion saw this trainer log in just now.
async fn log_in(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(login): Json<LoggedIn>,
) -> Result<Json<serde_json::Value>, AppError> {
    let reported_at = Utc::now();
    let user_id = companion_user(&state, &headers).await?;
    let account_id = trainer_id(&login.account_id)?;

    let mut transaction = state.db.begin().await?;
    lock_account(&mut transaction, account_id).await?;
    let trainer = history(&mut transaction, user_id, account_id)
        .await?
        .state();
    let answer = Json(json!({ "state": trainer }));
    if !matches!(trainer, TrainerState::Watching | TrainerState::Paused)
        || !can_prove_by_login(&mut transaction, user_id, account_id).await?
    {
        return Ok(answer);
    }
    sqlx::query(
        "DELETE FROM trainer_logins WHERE account_id = $1 AND linked IS NULL \
         AND reported_at < NOW() - make_interval(days => $2)",
    )
    .bind(account_id)
    .bind(KEPT_DAYS)
    .execute(&mut *transaction)
    .await?;
    let login_id: Uuid = sqlx::query_scalar(
        "INSERT INTO trainer_logins (user_id, account_id, reported_at) \
         VALUES ($1, $2, $3) RETURNING login_id",
    )
    .bind(user_id)
    .bind(account_id)
    .bind(reported_at)
    .fetch_one(&mut *transaction)
    .await?;
    transaction.commit().await?;

    let (db, account_id) = (state.db.clone(), account_id.to_owned());
    tokio::spawn(async move {
        if let Err(error) = read_login(&db, &account_id, login_id, reported_at).await {
            tracing::warn!(%error, %login_id, "could not read the login time of a trainer");
        }
    });
    Ok(answer)
}

/// Limits blind guesses, and keeps what an earlier owner uploaded behind a stronger proof.
async fn can_prove_by_login(
    db: &mut PgConnection,
    user_id: Uuid,
    account_id: &str,
) -> Result<bool, sqlx::Error> {
    sqlx::query_scalar(
        r#"
        WITH misses AS (
            SELECT user_id
            FROM trainer_logins
            WHERE account_id = $2 AND linked IS NULL
              AND reported_at > NOW() - make_interval(days => $3)
              AND public_login_at NOT BETWEEN reported_at - make_interval(secs => $4)
                                          AND reported_at + make_interval(secs => $5)
        )
        SELECT (SELECT COUNT(*) FROM misses) < $6
           AND (SELECT COUNT(*) FROM misses WHERE user_id = $1) < $7
           AND (SELECT COUNT(*) FROM trainer_logins
                WHERE user_id = $1 AND reported_at > NOW() - INTERVAL '1 day') < $8
           AND NOT EXISTS (SELECT 1 FROM trainer_support_roster WHERE account_id = $2)
           AND NOT EXISTS (SELECT 1 FROM trainer_gacha_pulls WHERE account_id = $2)
           AND NOT EXISTS (SELECT 1 FROM training_runs WHERE account_id = $2)
           AND NOT EXISTS (SELECT 1 FROM race_replays WHERE account_id = $2)
        "#,
    )
    .bind(user_id)
    .bind(account_id)
    .bind(COUNTED_DAYS)
    .bind(LOGIN_SECONDS_BEFORE)
    .bind(LOGIN_SECONDS_AFTER)
    .bind(MOST_LOGIN_MISSES_OF_ACCOUNT)
    .bind(MOST_LOGIN_MISSES_OF_USER)
    .bind(MOST_LOGINS_PER_DAY)
    .fetch_one(db)
    .await
}

/// The profile can take a moment to show a login. An older time only counts as a miss in the end.
async fn read_login(
    db: &PgPool,
    account_id: &str,
    login_id: Uuid,
    reported_at: DateTime<Utc>,
) -> Result<(), sqlx::Error> {
    let mut seen = None;
    for wait in LOGIN_LOOKUPS {
        tokio::time::sleep(wait).await;
        let Some(login_at) = fan_readings::last_login(db, account_id).await? else {
            continue;
        };
        seen = Some(login_at);
        let seconds = (reported_at - login_at).num_seconds();
        tracing::info!(%login_id, seconds, "public login time compared with the reported login");
        if seconds <= i64::from(LOGIN_SECONDS_BEFORE) {
            break;
        }
    }
    sqlx::query("UPDATE trainer_logins SET public_login_at = $2 WHERE login_id = $1")
        .bind(login_id)
        .bind(seen)
        .execute(db)
        .await?;
    Ok(())
}

#[derive(Debug, Deserialize)]
struct NamedFans {
    account_id: String,
    career_fans: i64,
}

/// POST /trainer-proofs: the companion names a career's fans before the player confirms it.
async fn name_fans(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(named): Json<NamedFans>,
) -> Result<Response, AppError> {
    let user_id = companion_user(&state, &headers).await?;
    let account_id = trainer_id(&named.account_id)?;

    let mut transaction = state.db.begin().await?;
    lock_account(&mut transaction, account_id).await?;
    let trainer = history(&mut transaction, user_id, account_id)
        .await?
        .state();
    let is_usable = (LEAST_CAREER_FANS..=MOST_CAREER_FANS).contains(&named.career_fans);
    if trainer != TrainerState::Watching || !is_usable {
        return Ok(Json(json!({ "state": trainer, "proof_id": null })).into_response());
    }
    let named_today: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM trainer_link_proofs \
         WHERE user_id = $1 AND created_at > NOW() - INTERVAL '1 day'",
    )
    .bind(user_id)
    .fetch_one(&mut *transaction)
    .await?;
    if named_today >= MOST_PROOFS_PER_DAY {
        return Ok(
            Json(json!({ "state": TrainerState::Paused, "proof_id": null })).into_response(),
        );
    }

    sqlx::query("DELETE FROM trainer_link_proofs WHERE account_id = $1 AND linked IS NULL AND created_at < NOW() - make_interval(days => $2)")
        .bind(account_id)
        .bind(KEPT_DAYS)
        .execute(&mut *transaction)
        .await?;
    // Only the latest number counts, or a sender could name many and keep the one that fits.
    sqlx::query(
        "UPDATE trainer_link_proofs SET replaced_at = NOW() \
         WHERE user_id = $1 AND account_id = $2 AND fans_after IS NULL AND replaced_at IS NULL",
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
    headers: HeaderMap,
    Path(proof_id): Path<Uuid>,
) -> Result<Json<serde_json::Value>, AppError> {
    let user_id = companion_user(&state, &headers).await?;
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
        if let Err(error) = read_after(&db, &account_id, proof_id).await {
            tracing::warn!(%error, %proof_id, "could not read the fans after a career");
        }
    });
    Ok(Json(json!({ "state": TrainerState::Watching })))
}

async fn read_before(db: &PgPool, account_id: &str, proof_id: Uuid) -> Result<(), sqlx::Error> {
    let Some(fans) = fan_readings::public_total(db, account_id).await? else {
        return Ok(());
    };
    sqlx::query(
        "UPDATE trainer_link_proofs SET fans_before = $2, before_at = NOW() \
         WHERE proof_id = $1 AND fans_before IS NULL AND replaced_at IS NULL",
    )
    .bind(proof_id)
    .bind(fans)
    .execute(db)
    .await?;
    Ok(())
}

/// The total can take a while to change, and other game modes add a few fans of their own. Only the
/// last reading settles for less than the named number.
async fn read_after(db: &PgPool, account_id: &str, proof_id: Uuid) -> Result<(), sqlx::Error> {
    for (number, wait) in AFTER_LOOKUPS.into_iter().enumerate() {
        tokio::time::sleep(wait).await;
        let is_open: Option<bool> = sqlx::query_scalar(
            "SELECT fans_after IS NULL AND replaced_at IS NULL \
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
        sqlx::query(
            "UPDATE trainer_link_proofs SET fans_after = $2, after_at = NOW() \
             WHERE proof_id = $1 AND fans_after IS NULL AND replaced_at IS NULL \
               AND $2 > fans_before \
               AND ($3 OR $2 - fans_before >= career_fans - $4)",
        )
        .bind(proof_id)
        .bind(fans)
        .bind(is_last)
        .bind(FAN_TOLERANCE)
        .execute(db)
        .await?;
    }
    Ok(())
}

#[derive(Debug, Serialize)]
struct Trainer {
    account_id: String,
    trainer_name: Option<String>,
    state: TrainerState,
}

/// GET /trainer-proofs: trainers of this user that are not linked yet.
async fn list(
    user: SessionUser,
    State(state): State<AppState>,
) -> Result<Json<serde_json::Value>, AppError> {
    let accounts: Vec<(String, Option<String>)> = sqlx::query_as(
        r#"
        SELECT proofs.account_id, trainer.name
        FROM (
            SELECT account_id, MAX(seen_at) AS latest
            FROM (
                SELECT account_id, created_at AS seen_at
                FROM trainer_link_proofs WHERE user_id = $1
                UNION ALL
                SELECT account_id, reported_at FROM trainer_logins WHERE user_id = $1
            ) seen
            GROUP BY account_id
        ) proofs
        LEFT JOIN trainer ON trainer.account_id = proofs.account_id
        ORDER BY proofs.latest DESC
        LIMIT 10
        "#,
    )
    .bind(user.user_id)
    .fetch_all(&state.db)
    .await?;

    let mut db = state.db.acquire().await?;
    let mut trainers = Vec::with_capacity(accounts.len());
    for (account_id, trainer_name) in accounts {
        let trainer = history(&mut db, user.user_id, &account_id).await?.state();
        if !matches!(trainer, TrainerState::Linked | TrainerState::Declined) {
            trainers.push(Trainer {
                account_id,
                trainer_name,
                state: trainer,
            });
        }
    }
    Ok(Json(json!({ "trainers": trainers })))
}

#[derive(Debug, Deserialize)]
struct Answer {
    account_id: String,
    link: bool,
}

/// POST /trainer-proofs/answer: the player decides about a proven trainer.
async fn answer(
    user: SessionUser,
    State(state): State<AppState>,
    Json(answer): Json<Answer>,
) -> Result<Response, AppError> {
    refuse_if_read_only(&state)?;
    let account_id = trainer_id(&answer.account_id)?;
    let mut transaction = state.db.begin().await?;
    lock_account(&mut transaction, account_id).await?;
    let history = history(&mut transaction, user.user_id, account_id).await?;
    let trainer = history.state();
    match trainer {
        TrainerState::Proven => {}
        TrainerState::Linked => return Ok(Json(json!({ "state": trainer })).into_response()),
        TrainerState::Taken => {
            return Ok(refusal(
                "trainer_taken",
                "This trainer is already linked to another uma.moe account",
            ));
        }
        TrainerState::Watching | TrainerState::Declined | TrainerState::Paused => {
            return Ok(refusal(
                "trainer_not_proven",
                "There is no proof for this trainer yet",
            ));
        }
    }

    if answer.link {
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
        .bind(user.user_id)
        .bind(account_id)
        .bind(if history.proven_by_career {
            "career"
        } else {
            "login"
        })
        .execute(&mut *transaction)
        .await?;
    }
    // An unlinked trainer needs a new proof and a new answer.
    for statement in [
        "UPDATE trainer_link_proofs SET linked = $3 \
         WHERE user_id = $1 AND account_id = $2 AND linked IS NULL",
        "UPDATE trainer_logins SET linked = $3 \
         WHERE user_id = $1 AND account_id = $2 AND linked IS NULL",
    ] {
        sqlx::query(statement)
            .bind(user.user_id)
            .bind(account_id)
            .bind(answer.link)
            .execute(&mut *transaction)
            .await?;
    }
    transaction.commit().await?;

    tracing::info!(user_id = %user.user_id, account_id, link = answer.link, "trainer proof answered");
    let trainer = if answer.link {
        TrainerState::Linked
    } else {
        TrainerState::Declined
    };
    Ok(Json(json!({ "state": trainer })).into_response())
}

async fn companion_user(state: &AppState, headers: &HeaderMap) -> Result<Uuid, AppError> {
    refuse_if_read_only(state)?;
    let token = extract_companion_token(headers)
        .filter(|token| is_valid_companion_token_format(token))
        .ok_or_else(|| AppError::Unauthorized("A companion token is required".into()))?;
    let session = resolve_companion_session_cached(&state.db, token)
        .await?
        .ok_or_else(|| AppError::Unauthorized("Invalid or revoked companion token".into()))?;
    if !session.scopes.iter().any(|scope| scope == SCOPE_INGEST) {
        return Err(AppError::Forbidden("This token cannot do that".into()));
    }
    record_companion_session_used(
        state.db.clone(),
        session.session_id,
        state.user_writes_disabled,
    );
    Ok(session.user_id)
}

fn refuse_if_read_only(state: &AppState) -> Result<(), AppError> {
    if state.user_writes_disabled {
        return Err(AppError::ServiceUnavailable(
            "Linking is unavailable while this site is read-only".into(),
        ));
    }
    Ok(())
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

fn refusal(code: &str, message: &str) -> Response {
    let status = StatusCode::CONFLICT;
    let body = json!({ "error": message, "code": code, "status": status.as_u16() });
    (status, Json(body)).into_response()
}

#[cfg(test)]
mod tests {
    use axum::Router;
    use serde_json::Value;

    use super::*;
    use crate::handlers::test_support::{
        auth_app, insert_user, send, session_of, state_with, Reply, TestSchema,
    };

    const TRAINER: &str = "123456789012";
    const TOTAL: i64 = 642_507_951;
    const FANS: i64 = 412_345;

    struct Site {
        schema: TestSchema,
        app: Router,
    }

    struct Player {
        user_id: Uuid,
        token: String,
    }

    impl Site {
        async fn open() -> Self {
            let schema = TestSchema::create().await.unwrap();
            sqlx::raw_sql(
                "CREATE TABLE tasks (id BIGSERIAL PRIMARY KEY, task_type TEXT, task_data JSONB, \
                     priority INTEGER, status TEXT, created_at TIMESTAMPTZ); \
                 CREATE TABLE cygames (account_id TEXT PRIMARY KEY, profile BIGINT, club BIGINT, \
                     login_at TIMESTAMPTZ); \
                 CREATE TABLE trainer_support_roster (account_id TEXT); \
                 CREATE TABLE trainer_gacha_pulls (account_id TEXT); \
                 CREATE TABLE training_runs (account_id TEXT); \
                 CREATE TABLE race_replays (account_id TEXT); \
                 CREATE TABLE trainer (account_id VARCHAR(255) PRIMARY KEY, name TEXT); \
                 INSERT INTO trainer VALUES ('123456789012', 'Lars');",
            )
            .execute(&schema.db)
            .await
            .unwrap();
            let app = Router::new()
                .nest(
                    "/api/v4/companion",
                    crate::handlers::companion::protected_router(),
                )
                .with_state(state_with(schema.db.clone()));
            Self { schema, app }
        }

        async fn player(&self, name: &str) -> Player {
            let user_id = insert_user(&self.schema.db, name).await.unwrap();
            let path = "/api/v4/companion/sessions";
            let session = send(self.app.clone(), "POST", path, session_of(user_id), None).await;
            Player {
                user_id,
                token: session.body["token"].as_str().unwrap().to_owned(),
            }
        }

        async fn companion(&self, player: &Player, path: &str, body: Value) -> Reply {
            let path = format!("/api/v4/companion/trainer-proofs{path}");
            let token = Some(("X-Companion-Token", player.token.clone()));
            send(self.app.clone(), "POST", &path, token, Some(body)).await
        }

        async fn name(&self, player: &Player, trainer: &str, fans: i64) -> Value {
            let body = json!({ "account_id": trainer, "career_fans": fans });
            self.companion(player, "", body).await.body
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
                    "UPDATE fan_readings SET read_at = clock_timestamp(), \
                         fans = CASE WHEN circle_id IS NULL THEN profile ELSE club END, \
                         last_login_at = login_at, \
                         member_of = CASE WHEN circle_id IS NULL AND club IS NOT NULL THEN 77 END \
                     FROM cygames \
                     WHERE cygames.account_id = fan_readings.account_id AND read_at IS NULL",
                )
                .execute(&self.schema.db)
                .await
                .unwrap();
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        }

        /// The companion reports a login that Cygames shows this many seconds earlier.
        async fn login(&self, player: &Player, trainer: &str, seconds: i32) -> Value {
            sqlx::query(
                "INSERT INTO cygames (account_id, profile, login_at) \
                 VALUES ($1, $2, NOW() - make_interval(secs => $3)) \
                 ON CONFLICT (account_id) DO UPDATE SET login_at = EXCLUDED.login_at",
            )
            .bind(trainer)
            .bind(TOTAL)
            .bind(seconds)
            .execute(&self.schema.db)
            .await
            .unwrap();
            let body = json!({ "account_id": trainer });
            let reply = self.companion(player, "/login", body).await;
            self.bots_work(20).await;
            assert_eq!(reply.status, StatusCode::OK);
            reply.body["state"].clone()
        }

        async fn state(&self, player: &Player) -> Value {
            self.trainers(player).await[0]["state"].clone()
        }

        async fn logins(&self) -> i64 {
            sqlx::query_scalar("SELECT COUNT(*) FROM trainer_logins")
                .fetch_one(&self.schema.db)
                .await
                .unwrap()
        }

        async fn finish(&self, player: &Player, proof: &Value) -> Reply {
            let path = format!("/{}/finish", proof_id(proof));
            self.companion(player, &path, json!({})).await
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
            let path = "/api/v4/companion/trainer-proofs";
            let session = session_of(player.user_id);
            send(self.app.clone(), "GET", path, session, None)
                .await
                .body["trainers"]
                .clone()
        }

        async fn answer(&self, player: &Player, trainer: &str, link: bool) -> Reply {
            let path = "/api/v4/companion/trainer-proofs/answer";
            let body = json!({ "account_id": trainer, "link": link });
            let session = session_of(player.user_id);
            send(self.app.clone(), "POST", path, session, Some(body)).await
        }

        async fn links(&self) -> Vec<(Uuid, String, String, String)> {
            sqlx::query_as(
                "SELECT user_id, account_id, verification_status, verification_method \
                 FROM linked_accounts ORDER BY id",
            )
            .fetch_all(&self.schema.db)
            .await
            .unwrap()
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

    fn proof_id(proof: &Value) -> Uuid {
        proof["proof_id"].as_str().unwrap().parse().unwrap()
    }

    fn link(player: &Player, trainer: &str, method: &str) -> (Uuid, String, String, String) {
        (
            player.user_id,
            trainer.into(),
            "verified".into(),
            method.into(),
        )
    }

    fn career_link(player: &Player, trainer: &str) -> (Uuid, String, String, String) {
        link(player, trainer, "career")
    }

    #[tokio::test]
    #[ignore = "needs ACCOUNT_TEST_DATABASE_URL"]
    async fn a_login_links_the_trainer_after_the_player_agrees() {
        let site = Site::open().await;
        let player = site.player("player").await;
        assert_eq!(site.login(&player, TRAINER, 4).await, "watching");
        let waiting = json!([{ "account_id": TRAINER, "trainer_name": "Lars", "state": "proven" }]);
        assert_eq!(site.trainers(&player).await, waiting);
        assert!(site.links().await.is_empty());

        let answer = site.answer(&player, TRAINER, true).await;
        assert_eq!(answer.body["state"], "linked");
        assert_eq!(site.links().await, [link(&player, TRAINER, "login")]);
        assert_eq!(site.trainers(&player).await, json!([]));
        assert_eq!(site.login(&player, TRAINER, 1).await, "linked");
        assert_eq!(site.logins().await, 1);

        let app = auth_app(site.schema.db.clone());
        let path = format!("/api/auth/link/{TRAINER}");
        send(app, "DELETE", &path, session_of(player.user_id), None).await;
        assert_eq!(site.state(&player).await, "watching");
        site.close().await;
    }

    #[tokio::test]
    #[ignore = "needs ACCOUNT_TEST_DATABASE_URL"]
    async fn a_login_at_another_moment_proves_nothing_and_three_of_them_end_it() {
        let site = Site::open().await;
        let player = site.player("player").await;
        for seconds in [40, 3_600, -20] {
            assert_eq!(site.login(&player, TRAINER, seconds).await, "watching");
            assert_eq!(site.state(&player).await, "watching");
        }
        site.login(&player, TRAINER, 1).await;
        assert_eq!(site.state(&player).await, "watching");
        assert_eq!(site.logins().await, 3);

        // Another user still can, until too many tried. A career always can.
        for name in ["second", "third"] {
            let guesser = site.player(name).await;
            site.login(&guesser, TRAINER, 40).await;
            site.login(&guesser, TRAINER, 40).await;
        }
        assert_eq!(site.logins().await, 6);
        let last = site.player("last").await;
        site.login(&last, TRAINER, 1).await;
        assert_eq!(site.trainers(&last).await, json!([]));
        site.career(&player, TRAINER, FANS, FANS).await;
        assert_eq!(site.state(&player).await, "proven");
        site.close().await;
    }

    #[tokio::test]
    #[ignore = "needs ACCOUNT_TEST_DATABASE_URL"]
    async fn a_user_reports_only_a_few_logins_a_day() {
        let site = Site::open().await;
        let player = site.player("player").await;
        for trainer in 0..=MOST_LOGINS_PER_DAY {
            site.login(&player, &format!("{}", 1_000 + trainer), 1)
                .await;
        }
        assert_eq!(site.logins().await, MOST_LOGINS_PER_DAY);
        site.close().await;
    }

    #[tokio::test]
    #[ignore = "needs ACCOUNT_TEST_DATABASE_URL"]
    async fn two_users_with_the_same_login_need_a_career() {
        let site = Site::open().await;
        let (owner, watcher) = (site.player("owner").await, site.player("watcher").await);
        site.login(&watcher, TRAINER, 5).await;
        site.login(&owner, TRAINER, 1).await;
        for player in [&owner, &watcher] {
            assert_eq!(site.state(player).await, "watching");
            let answer = site.answer(player, TRAINER, true).await;
            assert_eq!(answer.status, StatusCode::CONFLICT);
        }
        site.career(&owner, TRAINER, FANS, FANS).await;
        site.answer(&owner, TRAINER, true).await;
        assert_eq!(site.links().await, [career_link(&owner, TRAINER)]);
        site.close().await;
    }

    #[tokio::test]
    #[ignore = "needs ACCOUNT_TEST_DATABASE_URL"]
    async fn a_login_gives_way_to_a_career_and_to_the_comment() {
        for by_comment in [false, true] {
            let site = Site::open().await;
            let (owner, watcher) = (site.player("owner").await, site.player("watcher").await);
            site.login(&watcher, TRAINER, 5).await;
            site.answer(&watcher, TRAINER, true).await;
            assert_eq!(site.links().await, [link(&watcher, TRAINER, "login")]);

            // The owner is not told that the trainer is taken, but a login is not enough anymore.
            site.login(&owner, TRAINER, 1).await;
            assert_eq!(site.state(&owner).await, "watching");
            let method = if by_comment {
                let started = site.link_with_comment(&owner, TRAINER).await;
                assert_eq!(started, StatusCode::OK);
                "comment"
            } else {
                site.career(&owner, TRAINER, FANS, FANS).await;
                site.answer(&owner, TRAINER, true).await;
                "career"
            };
            assert_eq!(site.links().await, [link(&owner, TRAINER, method)]);
            assert_eq!(site.login(&watcher, TRAINER, 1).await, "taken");
            assert_eq!(site.state(&watcher).await, "taken");
            site.close().await;
        }
    }

    #[tokio::test]
    #[ignore = "needs ACCOUNT_TEST_DATABASE_URL"]
    async fn a_login_does_not_open_earlier_uploads() {
        for table in [
            "trainer_support_roster",
            "trainer_gacha_pulls",
            "training_runs",
            "race_replays",
        ] {
            let site = Site::open().await;
            let player = site.player("player").await;
            sqlx::query(&format!("INSERT INTO {table} (account_id) VALUES ($1)"))
                .bind(TRAINER)
                .execute(&site.schema.db)
                .await
                .unwrap();
            site.login(&player, TRAINER, 1).await;
            assert_eq!(site.logins().await, 0, "{table}");
            site.career(&player, TRAINER, FANS, FANS).await;
            assert_eq!(site.state(&player).await, "proven");
            site.close().await;
        }
    }

    #[tokio::test]
    #[ignore = "needs ACCOUNT_TEST_DATABASE_URL"]
    async fn a_no_after_a_login_is_final() {
        let site = Site::open().await;
        let player = site.player("player").await;
        site.login(&player, TRAINER, 1).await;
        site.answer(&player, TRAINER, false).await;
        assert_eq!(site.trainers(&player).await, json!([]));
        assert_eq!(site.login(&player, TRAINER, 1).await, "declined");
        assert_eq!(site.name(&player, TRAINER, FANS).await["state"], "declined");
        site.close().await;
    }

    #[tokio::test]
    #[ignore = "needs ACCOUNT_TEST_DATABASE_URL"]
    async fn a_finished_career_links_the_trainer_after_the_player_agrees() {
        let site = Site::open().await;
        let player = site.player("player").await;

        site.shows(TRAINER, TOTAL, Some(TOTAL)).await;
        let proof = site.name(&player, TRAINER, FANS).await;
        assert_eq!(proof["state"], "watching");
        site.bots_work(20).await;
        assert_eq!(site.trainers(&player).await[0]["state"], "watching");
        assert_eq!(
            site.answer(&player, TRAINER, true).await.status,
            StatusCode::CONFLICT
        );

        site.shows(TRAINER, TOTAL + FANS - 1, Some(TOTAL)).await;
        assert_eq!(site.finish(&player, &proof).await.status, StatusCode::OK);
        site.bots_work(20).await;
        let waiting = json!([{ "account_id": TRAINER, "trainer_name": "Lars", "state": "proven" }]);
        assert_eq!(site.trainers(&player).await, waiting);
        assert!(site.links().await.is_empty());

        assert_eq!(
            site.answer(&player, TRAINER, true).await.body["state"],
            "linked"
        );
        assert_eq!(site.links().await, [career_link(&player, TRAINER)]);
        assert_eq!(site.trainers(&player).await, json!([]));
        assert_eq!(site.name(&player, TRAINER, FANS).await["state"], "linked");
        site.close().await;
    }

    #[tokio::test]
    #[ignore = "needs ACCOUNT_TEST_DATABASE_URL"]
    async fn a_total_that_changes_late_still_counts() {
        let site = Site::open().await;
        let player = site.player("player").await;
        site.shows(TRAINER, TOTAL, None).await;
        let proof = site.name(&player, TRAINER, FANS).await;
        site.bots_work(10).await;
        site.finish(&player, &proof).await;
        // Team Trials show up before the career does.
        site.shows(TRAINER, TOTAL + 1, None).await;
        site.bots_work(12).await;
        assert_eq!(site.trainers(&player).await[0]["state"], "watching");
        site.shows(TRAINER, TOTAL + FANS, None).await;
        site.bots_work(60).await;
        assert_eq!(site.trainers(&player).await[0]["state"], "proven");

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
            site.shows(TRAINER, profile, Some(club)).await;
            let proof = site.name(&watcher, TRAINER, FANS).await;
            site.bots_work(20).await;
            site.shows(TRAINER, TOTAL + FANS, Some(TOTAL + FANS)).await;
            site.finish(&watcher, &proof).await;
            site.bots_work(80).await;
            assert_eq!(site.trainers(&watcher).await[0]["state"], "watching");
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

        let open: (Option<i64>, i64) = sqlx::query_as(
            "SELECT fans_before, (SELECT COUNT(*) FROM fan_readings) FROM trainer_link_proofs",
        )
        .fetch_one(&site.schema.db)
        .await
        .unwrap();
        assert_eq!(open, (None, 2));
        site.close().await;
    }

    #[tokio::test]
    #[ignore = "needs ACCOUNT_TEST_DATABASE_URL"]
    async fn a_wrong_number_proves_nothing_and_three_of_them_end_it() {
        let site = Site::open().await;
        let player = site.player("player").await;
        for miss in [FANS + 2, FANS - 2, 2 * FANS] {
            assert_eq!(
                site.trainers(&player).await.to_string().contains("proven"),
                false
            );
            site.career(&player, TRAINER, miss, FANS).await;
        }

        assert_eq!(site.trainers(&player).await[0]["state"], "paused");
        let refused = site.name(&player, TRAINER, FANS).await;
        assert_eq!(
            (&refused["state"], &refused["proof_id"]),
            (&json!("paused"), &Value::Null)
        );
        assert_eq!(
            site.answer(&player, TRAINER, true).await.status,
            StatusCode::CONFLICT
        );
        assert!(site.links().await.is_empty());
        site.close().await;
    }

    #[tokio::test]
    #[ignore = "needs ACCOUNT_TEST_DATABASE_URL"]
    async fn only_the_latest_number_counts() {
        let site = Site::open().await;
        let player = site.player("player").await;
        site.shows(TRAINER, TOTAL, None).await;
        let first = site.name(&player, TRAINER, FANS).await;
        site.bots_work(10).await;
        site.finish(&player, &first).await;
        site.name(&player, TRAINER, 2 * FANS).await;
        site.shows(TRAINER, TOTAL + FANS, None).await;
        site.bots_work(60).await;

        let replaced = site.finish(&player, &first).await;
        assert_eq!(replaced.status, StatusCode::NOT_FOUND);
        assert_eq!(site.trainers(&player).await[0]["state"], "watching");
        site.close().await;
    }

    #[tokio::test]
    #[ignore = "needs ACCOUNT_TEST_DATABASE_URL"]
    async fn many_users_cannot_guess_together() {
        let site = Site::open().await;
        let mut states = Vec::new();
        for number in 0..=MOST_PROOFS_OF_ACCOUNT {
            let player = site.player(&format!("guesser {number}")).await;
            states.push(site.name(&player, TRAINER, FANS + 10 * number).await["state"].clone());
        }
        assert_eq!(states.pop().unwrap(), "paused");
        assert!(states.iter().all(|state| state == "watching"));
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
            let reply = site.companion(&player, "", body).await;
            assert_eq!(reply.status, StatusCode::BAD_REQUEST, "{trainer:?}");
        }
        site.close().await;
    }

    #[tokio::test]
    #[ignore = "needs ACCOUNT_TEST_DATABASE_URL"]
    async fn a_trainer_of_someone_else_stays_there() {
        let site = Site::open().await;
        let (owner, other) = (site.player("owner").await, site.player("other").await);
        site.career(&other, TRAINER, FANS, FANS).await;
        site.link_with_comment(&owner, TRAINER).await;
        let before = site.links().await;

        assert_eq!(site.trainers(&other).await[0]["state"], "taken");
        let reply = site.answer(&other, TRAINER, true).await;
        assert_eq!(reply.status, StatusCode::CONFLICT);
        assert_eq!(reply.body["code"], "trainer_taken");
        assert_eq!(site.name(&other, TRAINER, FANS).await["state"], "taken");
        assert_eq!(site.links().await, before);
        assert_eq!(before.len(), 1);
        site.close().await;
    }

    #[tokio::test]
    #[ignore = "needs ACCOUNT_TEST_DATABASE_URL"]
    async fn the_profile_comment_takes_a_trainer_back() {
        let site = Site::open().await;
        let (owner, other) = (site.player("owner").await, site.player("other").await);
        for trainer in [TRAINER, "555555555555"] {
            site.career(&other, trainer, FANS, FANS).await;
            site.answer(&other, trainer, true).await;
        }

        assert_eq!(
            site.link_with_comment(&owner, TRAINER).await,
            StatusCode::OK
        );
        let links = site.links().await;
        assert_eq!(links.len(), 2);
        assert_eq!(links[0], career_link(&other, "555555555555"));
        assert_eq!(
            (links[1].0, links[1].3.as_str()),
            (owner.user_id, "comment")
        );

        let refused = site.link_with_comment(&other, TRAINER).await;
        assert_eq!(refused, StatusCode::BAD_REQUEST);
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
    async fn an_unlinked_trainer_needs_a_new_career_and_a_new_answer() {
        let site = Site::open().await;
        let player = site.player("player").await;
        site.career(&player, TRAINER, FANS, FANS).await;
        site.answer(&player, TRAINER, true).await;
        let app = auth_app(site.schema.db.clone());
        let path = format!("/api/auth/link/{TRAINER}");
        send(app, "DELETE", &path, session_of(player.user_id), None).await;

        assert!(site.links().await.is_empty());
        assert_eq!(
            site.answer(&player, TRAINER, true).await.status,
            StatusCode::CONFLICT
        );
        site.career(&player, TRAINER, 2 * FANS, 2 * FANS).await;
        assert!(site.links().await.is_empty());
        assert_eq!(site.trainers(&player).await[0]["state"], "proven");
        site.close().await;
    }

    #[tokio::test]
    #[ignore = "needs ACCOUNT_TEST_DATABASE_URL"]
    async fn a_no_is_final_for_that_user_only() {
        let site = Site::open().await;
        let (first, second) = (site.player("first").await, site.player("second").await);
        site.career(&first, TRAINER, FANS, FANS).await;
        assert_eq!(
            site.answer(&first, TRAINER, false).await.body["state"],
            "declined"
        );
        assert_eq!(site.trainers(&first).await, json!([]));
        assert_eq!(site.name(&first, TRAINER, FANS).await["state"], "declined");
        assert_eq!(site.name(&second, TRAINER, FANS).await["state"], "watching");
        assert!(site.links().await.is_empty());
        site.close().await;
    }

    #[tokio::test]
    #[ignore = "needs ACCOUNT_TEST_DATABASE_URL"]
    async fn every_trainer_of_a_player_is_asked_about() {
        let site = Site::open().await;
        let player = site.player("player").await;
        for trainer in [TRAINER, "555555555555"] {
            site.career(&player, trainer, FANS, FANS).await;
        }
        assert_eq!(site.trainers(&player).await.as_array().unwrap().len(), 2);
        for trainer in [TRAINER, "555555555555"] {
            site.answer(&player, trainer, true).await;
        }
        let links = [TRAINER, "555555555555"].map(|trainer| career_link(&player, trainer));
        assert_eq!(site.links().await, links);
        site.close().await;
    }

    #[tokio::test]
    #[ignore = "needs ACCOUNT_TEST_DATABASE_URL"]
    async fn nobody_answers_or_reports_for_someone_else() {
        let site = Site::open().await;
        let (player, other) = (site.player("player").await, site.player("other").await);
        let second = site.player("second").await;
        site.career(&player, TRAINER, FANS, FANS).await;

        assert_eq!(
            site.answer(&other, TRAINER, true).await.status,
            StatusCode::CONFLICT
        );
        let next = site.name(&second, TRAINER, 2 * FANS).await;
        let reported = site.finish(&other, &next).await;
        assert_eq!(reported.status, StatusCode::NOT_FOUND);
        let body = json!({ "account_id": TRAINER, "link": true });
        let by_companion = site.companion(&player, "/answer", body).await;
        assert_eq!(by_companion.status, StatusCode::UNAUTHORIZED);
        assert!(site.links().await.is_empty());
        site.close().await;
    }
}
