//! Finishing a login connect from the signed-in site.
//!
//! The provider's redirect proves who controls a login, not which browser asked to connect
//! it. So the callback only records the verified login, and the site finishes the connect
//! with the session of the account that started it. This is also where a login that already
//! has its own account can be moved, once the user has confirmed that.

use std::time::Duration;

use axum::{extract::State, response::Json};
use oauth2::CsrfToken;
use serde::{Deserialize, Serialize};
use sqlx::{PgPool, Postgres, Transaction};
use tracing::info;
use uuid::Uuid;

use super::account_deletion::delete_user_in;
use crate::errors::AppError;
use crate::middleware::auth::SessionUser;
use crate::AppState;

const PENDING_TTL: Duration = Duration::from_secs(600);

const EXPIRED_MESSAGE: &str = "This connection has expired. Start it again from Account Settings.";
const OTHER_SESSION_MESSAGE: &str =
    "This connection was started from a different account. Sign in to that account to finish it.";
const LOGIN_CHANGED_MESSAGE: &str = "That login changed while it was being connected. Try again.";

/// A login the provider has verified, waiting for the site to finish its connect.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub(super) struct PendingConnect {
    /// The account whose session started the connect.
    pub claimant: Uuid,
    pub provider: String,
    pub provider_user_id: String,
    pub display_name: Option<String>,
    pub email_hash: Option<String>,
    pub avatar_url: Option<String>,
}

/// Keeps the verified login and returns the token the site finishes the connect with.
pub(super) fn remember(pending: &PendingConnect) -> Result<String, AppError> {
    let token = CsrfToken::new_random().secret().clone();

    crate::cache::set(&pending_key(&token), pending, PENDING_TTL)
        .map_err(|error| AppError::DatabaseError(format!("Could not keep the connect: {error}")))?;

    Ok(token)
}

fn pending_key(token: &str) -> String {
    format!("oauth_connect_pending:{token}")
}

#[derive(Debug, Deserialize)]
pub struct CompleteConnectRequest {
    token: String,
    /// The user's answer to `needs_confirmation`: take the login from its other account.
    #[serde(default)]
    move_login: bool,
}

/// How the other account would be left if the login moved away from it.
#[derive(Debug, Clone, Copy, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum OtherAccount {
    /// Its only login and nothing saved: it is removed.
    Unused,
    /// It keeps another login and everything it has saved.
    HasOtherLogins,
}

#[derive(Debug, PartialEq, Serialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum ConnectOutcome {
    Connected {
        provider: String,
    },
    /// Another account holds the login. Repeat the request with `move_login` to take it.
    NeedsConfirmation {
        provider: String,
        other_account: OtherAccount,
    },
    /// Another account holds the login as its only one and has saved data.
    Blocked {
        provider: String,
    },
}

/// `POST /api/auth/connect/complete`: finishes a connect the provider has verified.
pub async fn complete_connect(
    user: SessionUser,
    State(state): State<AppState>,
    Json(request): Json<CompleteConnectRequest>,
) -> Result<Json<ConnectOutcome>, AppError> {
    let key = pending_key(&request.token);
    let pending: PendingConnect =
        crate::cache::get(&key).ok_or_else(|| AppError::BadRequest(EXPIRED_MESSAGE.into()))?;

    if pending.claimant != user.user_id {
        return Err(AppError::Forbidden(OTHER_SESSION_MESSAGE.into()));
    }

    let outcome = finish_connect(&state.db, &pending, request.move_login).await?;

    // An unanswered confirmation keeps its token, so the user's answer can still finish it.
    if !matches!(outcome, ConnectOutcome::NeedsConfirmation { .. }) {
        crate::cache::invalidate(&key);
    }

    Ok(Json(outcome))
}

async fn finish_connect(
    db: &PgPool,
    pending: &PendingConnect,
    move_login: bool,
) -> Result<ConnectOutcome, AppError> {
    let provider = pending.provider.clone();
    let mut tx = db.begin().await?;

    let Some(owner) = login_owner(&mut tx, pending, RowLock::None).await? else {
        if !lock_user(&mut tx, pending.claimant).await? {
            return Err(AppError::NotFound("User not found".into()));
        }

        link_new_login(&mut tx, pending).await?;
        tx.commit().await?;
        info!(
            "🔗 User {} connected {} identity",
            pending.claimant, provider
        );

        return Ok(ConnectOutcome::Connected { provider });
    };

    if owner == pending.claimant {
        return Ok(ConnectOutcome::Connected { provider });
    }

    // Lock both user rows in ascending UUID order before touching logins, matching
    // account deletion and disconnect locking so concurrent mutations cannot deadlock.
    let (first, second) = if owner < pending.claimant {
        (owner, pending.claimant)
    } else {
        (pending.claimant, owner)
    };
    let first_exists = lock_user(&mut tx, first).await?;
    let second_exists = lock_user(&mut tx, second).await?;
    let claimant_exists = if pending.claimant == first {
        first_exists
    } else {
        second_exists
    };
    if !claimant_exists {
        return Err(AppError::NotFound("User not found".into()));
    }

    if login_owner(&mut tx, pending, RowLock::ForUpdate).await? != Some(owner) {
        return Err(AppError::BadRequest(LOGIN_CHANGED_MESSAGE.into()));
    }

    let other_account = match other_account_standing(&mut tx, owner, pending).await? {
        Standing::HasSavedData => return Ok(ConnectOutcome::Blocked { provider }),
        Standing::Unused => OtherAccount::Unused,
        Standing::HasOtherLogins => OtherAccount::HasOtherLogins,
    };

    if !move_login {
        return Ok(ConnectOutcome::NeedsConfirmation {
            provider,
            other_account,
        });
    }

    move_login_to_claimant(&mut tx, pending).await?;
    if other_account == OtherAccount::Unused {
        delete_user_in(&mut tx, owner).await?;
    }
    tx.commit().await?;
    info!(
        "🔗 User {} moved their {} identity over from user {} ({:?})",
        pending.claimant, provider, owner, other_account
    );

    Ok(ConnectOutcome::Connected { provider })
}

async fn lock_user(tx: &mut Transaction<'_, Postgres>, user_id: Uuid) -> Result<bool, sqlx::Error> {
    let exists = sqlx::query_scalar::<_, Uuid>("SELECT id FROM users WHERE id = $1 FOR UPDATE")
        .bind(user_id)
        .fetch_optional(&mut **tx)
        .await?
        .is_some();

    Ok(exists)
}

enum RowLock {
    None,
    ForUpdate,
}

async fn login_owner(
    tx: &mut Transaction<'_, Postgres>,
    pending: &PendingConnect,
    lock: RowLock,
) -> Result<Option<Uuid>, sqlx::Error> {
    let lock_clause = match lock {
        RowLock::None => "",
        RowLock::ForUpdate => " FOR UPDATE",
    };

    sqlx::query_scalar(&format!(
        "SELECT user_id FROM user_identities \
         WHERE provider = $1 AND provider_user_id = $2{lock_clause}"
    ))
    .bind(&pending.provider)
    .bind(&pending.provider_user_id)
    .fetch_optional(&mut **tx)
    .await
}

/// An account signs in with one login per provider.
async fn ensure_claimant_lacks_provider(
    tx: &mut Transaction<'_, Postgres>,
    pending: &PendingConnect,
) -> Result<(), AppError> {
    let already_connected: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM user_identities WHERE user_id = $1 AND provider = $2)",
    )
    .bind(pending.claimant)
    .bind(&pending.provider)
    .fetch_one(&mut **tx)
    .await?;

    if already_connected {
        return Err(AppError::BadRequest(format!(
            "You already have {} connected",
            pending.provider
        )));
    }

    Ok(())
}

async fn link_new_login(
    tx: &mut Transaction<'_, Postgres>,
    pending: &PendingConnect,
) -> Result<(), AppError> {
    ensure_claimant_lacks_provider(tx, pending).await?;

    let linked = sqlx::query(
        r#"
        INSERT INTO user_identities (user_id, provider, provider_user_id, display_name, email, avatar_url)
        VALUES ($1, $2, $3, $4, $5, $6)
        ON CONFLICT (provider, provider_user_id) DO NOTHING
        "#,
    )
    .bind(pending.claimant)
    .bind(&pending.provider)
    .bind(&pending.provider_user_id)
    .bind(&pending.display_name)
    .bind(&pending.email_hash)
    .bind(&pending.avatar_url)
    .execute(&mut **tx)
    .await?
    .rows_affected();

    // Someone signed in with the login between the lookup and this insert.
    if linked == 0 {
        return Err(AppError::BadRequest(LOGIN_CHANGED_MESSAGE.into()));
    }

    Ok(())
}

async fn move_login_to_claimant(
    tx: &mut Transaction<'_, Postgres>,
    pending: &PendingConnect,
) -> Result<(), AppError> {
    ensure_claimant_lacks_provider(tx, pending).await?;

    sqlx::query(
        r#"
        UPDATE user_identities SET
            user_id = $1,
            display_name = COALESCE($2, display_name),
            email = COALESCE($3, email),
            avatar_url = COALESCE($4, avatar_url),
            updated_at = NOW()
        WHERE provider = $5 AND provider_user_id = $6
        "#,
    )
    .bind(pending.claimant)
    .bind(&pending.display_name)
    .bind(&pending.email_hash)
    .bind(&pending.avatar_url)
    .bind(&pending.provider)
    .bind(&pending.provider_user_id)
    .execute(&mut **tx)
    .await?;

    Ok(())
}

/// What an account would be left with if one of its logins moved away.
enum Standing {
    HasOtherLogins,
    Unused,
    /// Its only login would go and it has saved data, which nobody could reach afterwards.
    HasSavedData,
}

async fn other_account_standing(
    tx: &mut Transaction<'_, Postgres>,
    owner: Uuid,
    pending: &PendingConnect,
) -> Result<Standing, sqlx::Error> {
    let has_other_login: bool = sqlx::query_scalar(
        "SELECT EXISTS( \
             SELECT 1 FROM user_identities \
             WHERE user_id = $1 \
               AND NOT (provider = $2 AND provider_user_id = $3) \
         )",
    )
    .bind(owner)
    .bind(&pending.provider)
    .bind(&pending.provider_user_id)
    .fetch_one(&mut **tx)
    .await?;

    if has_other_login {
        return Ok(Standing::HasOtherLogins);
    }

    if has_saved_data(tx, owner).await? {
        return Ok(Standing::HasSavedData);
    }

    Ok(Standing::Unused)
}

/// Whether any user-owned table holds a row for the account, apart from its logins.
/// Combines catalog FK discovery (so tables added later count automatically) with an explicit
/// list of core tables so a missing FK cannot cause an account with saved data to look unused.
async fn has_saved_data(
    tx: &mut Transaction<'_, Postgres>,
    user_id: Uuid,
) -> Result<bool, sqlx::Error> {
    let references: Vec<(String, String)> = sqlx::query_as(
        r#"
        SELECT table_oid::regclass::text, quote_ident(column_name)::text
        FROM (
            SELECT c.conrelid AS table_oid, a.attname::text AS column_name
            FROM pg_constraint c
            JOIN pg_attribute a ON a.attrelid = c.conrelid AND a.attnum = c.conkey[1]
            WHERE c.contype = 'f'
              AND c.confrelid = 'users'::regclass
              AND cardinality(c.conkey) = 1
              AND c.conrelid <> 'user_identities'::regclass
            UNION
            SELECT t.table_name::regclass AS table_oid, t.column_name
            FROM (
                VALUES
                    ('linked_accounts', 'user_id'),
                    ('api_keys', 'user_id'),
                    ('companion_sessions', 'user_id'),
                    ('user_bookmarks', 'user_id'),
                    ('partner_inheritance', 'user_id'),
                    ('carat_planner_states', 'user_id'),
                    ('carat_plan_shares', 'user_id')
            ) AS t(table_name, column_name)
        ) refs
        ORDER BY 1, 2
        "#,
    )
    .fetch_all(&mut **tx)
    .await?;

    for (table, column) in references {
        let holds_a_row: bool = sqlx::query_scalar(&format!(
            "SELECT EXISTS(SELECT 1 FROM {table} WHERE {column} = $1)"
        ))
        .bind(user_id)
        .fetch_one(&mut **tx)
        .await?;

        if holds_a_row {
            return Ok(true);
        }
    }

    Ok(false)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::handlers::test_support::{
        add_login, auth_app, insert_user, send, session_of, unreachable_db, Reply, TestSchema,
    };
    use axum::http::StatusCode;
    use serde_json::json;

    const PROVIDER: &str = "discord";

    fn pending_login(claimant: Uuid, provider_user_id: &str) -> PendingConnect {
        PendingConnect {
            claimant,
            provider: PROVIDER.into(),
            provider_user_id: provider_user_id.into(),
            display_name: Some("Parkers".into()),
            email_hash: None,
            avatar_url: None,
        }
    }

    async fn complete(db: &PgPool, session_user: Uuid, token: &str, move_login: bool) -> Reply {
        send(
            auth_app(db.clone()),
            "POST",
            "/api/auth/connect/complete",
            session_of(session_user),
            Some(json!({ "token": token, "move_login": move_login })),
        )
        .await
    }

    async fn login_holder(db: &PgPool, provider_user_id: &str) -> anyhow::Result<Option<Uuid>> {
        let holder = sqlx::query_scalar(
            "SELECT user_id FROM user_identities WHERE provider = $1 AND provider_user_id = $2",
        )
        .bind(PROVIDER)
        .bind(provider_user_id)
        .fetch_optional(db)
        .await?;

        Ok(holder)
    }

    async fn user_exists(db: &PgPool, user_id: Uuid) -> anyhow::Result<bool> {
        let exists = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM users WHERE id = $1)")
            .bind(user_id)
            .fetch_one(db)
            .await?;

        Ok(exists)
    }

    /// The account someone kept using, signed in with Google.
    async fn main_account(db: &PgPool, name: &str) -> anyhow::Result<Uuid> {
        let user_id = insert_user(db, name).await?;
        add_login(db, user_id, "google", &format!("google-{name}")).await?;

        Ok(user_id)
    }

    #[tokio::test]
    async fn api_keys_cannot_finish_a_connect() {
        let api_key = Some(("X-API-Key", "uma_k_0123456789abcdef".to_string()));
        let request = Some(json!({ "token": "anything" }));

        let reply = send(
            auth_app(unreachable_db()),
            "POST",
            "/api/auth/connect/complete",
            api_key,
            request,
        )
        .await;

        assert_eq!(reply.status, StatusCode::UNAUTHORIZED);
    }

    #[tokio::test]
    async fn an_unknown_or_expired_connect_is_refused() {
        let reply = complete(&unreachable_db(), Uuid::new_v4(), "no-such-token", false).await;

        assert_eq!(reply.status, StatusCode::BAD_REQUEST);
        assert_eq!(reply.error(), EXPIRED_MESSAGE);
    }

    #[tokio::test]
    async fn only_the_account_that_started_a_connect_can_finish_it() {
        let claimant = Uuid::new_v4();
        let token = remember(&pending_login(claimant, "discord-victim")).unwrap();

        let someone_else = complete(&unreachable_db(), Uuid::new_v4(), &token, true).await;

        assert_eq!(someone_else.status, StatusCode::FORBIDDEN);
        assert_eq!(someone_else.error(), OTHER_SESSION_MESSAGE);
        assert!(crate::cache::get::<PendingConnect>(&pending_key(&token)).is_some());
    }

    async fn a_new_login_is_connected(db: &PgPool) -> anyhow::Result<()> {
        let claimant = main_account(db, "new-login").await?;
        let token = remember(&pending_login(claimant, "discord-new")).unwrap();

        let first = complete(db, claimant, &token, false).await;
        let repeated = complete(db, claimant, &token, false).await;

        assert_eq!(first.status, StatusCode::OK);
        assert_eq!(
            first.body,
            json!({ "status": "connected", "provider": PROVIDER })
        );
        assert_eq!(login_holder(db, "discord-new").await?, Some(claimant));
        assert_eq!(repeated.error(), EXPIRED_MESSAGE);

        Ok(())
    }

    /// The accident this exists for: a sign-in with the wrong provider made a second account.
    async fn a_login_moves_from_an_unused_account_after_confirmation(
        db: &PgPool,
    ) -> anyhow::Result<()> {
        let claimant = main_account(db, "kept").await?;
        let accidental = insert_user(db, "accidental").await?;
        add_login(db, accidental, PROVIDER, "discord-accident").await?;
        let token = remember(&pending_login(claimant, "discord-accident")).unwrap();

        let asked = complete(db, claimant, &token, false).await;
        let holder_before_answer = login_holder(db, "discord-accident").await?;
        let confirmed = complete(db, claimant, &token, true).await;

        assert_eq!(
            asked.body,
            json!({ "status": "needs_confirmation", "provider": PROVIDER, "other_account": "unused" })
        );
        assert_eq!(holder_before_answer, Some(accidental));
        assert_eq!(confirmed.body["status"], "connected");
        assert_eq!(login_holder(db, "discord-accident").await?, Some(claimant));
        assert!(!user_exists(db, accidental).await?);

        Ok(())
    }

    async fn a_login_moves_from_an_account_that_keeps_another_login(
        db: &PgPool,
    ) -> anyhow::Result<()> {
        let claimant = main_account(db, "second-home").await?;
        let other = main_account(db, "first-home").await?;
        add_login(db, other, PROVIDER, "discord-shared").await?;
        sqlx::query("INSERT INTO user_bookmarks (user_id, inheritance_id) VALUES ($1, 7)")
            .bind(other)
            .execute(db)
            .await?;
        let token = remember(&pending_login(claimant, "discord-shared")).unwrap();

        let asked = complete(db, claimant, &token, false).await;
        let confirmed = complete(db, claimant, &token, true).await;

        assert_eq!(asked.body["other_account"], "has_other_logins");
        assert_eq!(confirmed.body["status"], "connected");
        assert_eq!(login_holder(db, "discord-shared").await?, Some(claimant));
        assert!(user_exists(db, other).await?);

        let bookmarks_kept: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM user_bookmarks WHERE user_id = $1")
                .bind(other)
                .fetch_one(db)
                .await?;
        assert_eq!(bookmarks_kept, 1);

        Ok(())
    }

    /// One row in any table that references the account is saved data.
    async fn a_login_stays_with_an_account_that_has_saved_data(db: &PgPool) -> anyhow::Result<()> {
        let saved_rows = [
            "INSERT INTO linked_accounts (user_id, account_id) VALUES ($1, '123456789012')",
            "INSERT INTO api_keys (user_id, name, key_hash, key_prefix) VALUES ($1, 'Tool', $1::text, 'uma_k_t')",
            "INSERT INTO companion_sessions (user_id, device_name, token_prefix, token_hash) \
             VALUES ($1, 'Companion', 'uma_cmp_test', $1::text)",
            "INSERT INTO user_bookmarks (user_id, inheritance_id) VALUES ($1, 7)",
            "INSERT INTO partner_inheritance (user_id, account_id) VALUES ($1, '999999999999')",
            "INSERT INTO carat_planner_states (user_id, collection) VALUES ($1, '{}')",
            "INSERT INTO carat_plan_shares (share_id, user_id, plan_id, plan_name, plan) \
             VALUES (LEFT($1::text, 12), $1, 'plan-1', 'Shared plan', '{}')",
        ];

        for (index, saved_row) in saved_rows.into_iter().enumerate() {
            let login = format!("discord-in-use-{index}");
            let claimant = main_account(db, &format!("claimant-{index}")).await?;
            let in_use = insert_user(db, &format!("in-use-{index}")).await?;
            add_login(db, in_use, PROVIDER, &login).await?;
            sqlx::query(saved_row).bind(in_use).execute(db).await?;
            let token = remember(&pending_login(claimant, &login)).unwrap();

            let reply = complete(db, claimant, &token, true).await;

            assert_eq!(
                reply.body,
                json!({ "status": "blocked", "provider": PROVIDER }),
                "{saved_row}"
            );
            assert_eq!(login_holder(db, &login).await?, Some(in_use), "{saved_row}");
            assert!(user_exists(db, in_use).await?, "{saved_row}");
        }

        Ok(())
    }

    async fn a_linked_account_still_blocks_move_when_fk_is_missing(
        db: &PgPool,
    ) -> anyhow::Result<()> {
        let claimant = main_account(db, "claimant-no-fk").await?;
        let in_use = insert_user(db, "in-use-no-fk").await?;
        add_login(db, in_use, PROVIDER, "discord-no-fk").await?;
        sqlx::query(
            "INSERT INTO linked_accounts (user_id, account_id, verification_status) \
             VALUES ($1, '937484277830', 'verified')",
        )
        .bind(in_use)
        .execute(db)
        .await?;

        sqlx::raw_sql("ALTER TABLE linked_accounts DROP CONSTRAINT linked_accounts_user_id_fkey")
            .execute(db)
            .await?;

        let token = remember(&pending_login(claimant, "discord-no-fk")).unwrap();
        let reply = complete(db, claimant, &token, true).await;

        assert_eq!(
            reply.body,
            json!({ "status": "blocked", "provider": PROVIDER })
        );
        assert_eq!(login_holder(db, "discord-no-fk").await?, Some(in_use));
        assert!(user_exists(db, in_use).await?);

        // Verify the repair migration cleans up orphaned rows and restores the CASCADE FK.
        let orphan_user = Uuid::new_v4();
        sqlx::query(
            "INSERT INTO linked_accounts (user_id, account_id, verification_status) \
             VALUES ($1, '999888777666', 'verified')",
        )
        .bind(orphan_user)
        .execute(db)
        .await?;

        sqlx::raw_sql(include_str!(
            "../../migrations/20261205000000_ensure_linked_accounts_fk_and_identity_uniqueness.sql"
        ))
        .execute(db)
        .await?;

        let orphan_left: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM linked_accounts WHERE user_id = $1")
                .bind(orphan_user)
                .fetch_one(db)
                .await?;
        let fk_restored: bool = sqlx::query_scalar(
            "SELECT EXISTS( \
                 SELECT 1 FROM pg_constraint \
                 WHERE contype = 'f' \
                   AND conrelid = 'linked_accounts'::regclass \
                   AND confrelid = 'users'::regclass \
                   AND confdeltype = 'c' \
             )",
        )
        .fetch_one(db)
        .await?;

        assert_eq!(orphan_left, 0);
        assert!(fk_restored);

        Ok(())
    }

    async fn disconnecting_keeps_at_least_one_login(db: &PgPool) -> anyhow::Result<()> {
        let user = main_account(db, "disconnect-check").await?;
        add_login(db, user, PROVIDER, "discord-disconnect").await?;

        let disconnected = send(
            auth_app(db.clone()),
            "DELETE",
            "/api/auth/disconnect/discord",
            session_of(user),
            None,
        )
        .await;
        let missing = send(
            auth_app(db.clone()),
            "DELETE",
            "/api/auth/disconnect/discord",
            session_of(user),
            None,
        )
        .await;
        let last_login = send(
            auth_app(db.clone()),
            "DELETE",
            "/api/auth/disconnect/google",
            session_of(user),
            None,
        )
        .await;

        assert_eq!(disconnected.status, StatusCode::OK);
        assert_eq!(missing.status, StatusCode::NOT_FOUND);
        assert_eq!(last_login.status, StatusCode::BAD_REQUEST);
        assert_eq!(
            last_login.error(),
            "Cannot disconnect your only login method"
        );

        let logins_left: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM user_identities WHERE user_id = $1")
                .bind(user)
                .fetch_one(db)
                .await?;
        assert_eq!(logins_left, 1);

        Ok(())
    }

    async fn a_second_login_of_one_provider_is_refused(db: &PgPool) -> anyhow::Result<()> {
        let claimant = main_account(db, "has-discord").await?;
        add_login(db, claimant, PROVIDER, "discord-first").await?;
        let token = remember(&pending_login(claimant, "discord-second")).unwrap();

        let reply = complete(db, claimant, &token, false).await;

        assert_eq!(reply.status, StatusCode::BAD_REQUEST);
        assert_eq!(reply.error(), "You already have discord connected");
        assert_eq!(login_holder(db, "discord-second").await?, None);

        Ok(())
    }

    async fn a_long_avatar_url_is_stored_on_users_and_identities(
        db: &PgPool,
    ) -> anyhow::Result<()> {
        let long_avatar_url = format!("https://lh3.googleusercontent.com/{}", "a".repeat(600));
        let claimant = main_account(db, "long-avatar").await?;

        sqlx::query("UPDATE users SET avatar_url = $1 WHERE id = $2")
            .bind(&long_avatar_url)
            .bind(claimant)
            .execute(db)
            .await?;

        let mut pending = pending_login(claimant, "discord-long-avatar");
        pending.avatar_url = Some(long_avatar_url.clone());
        let token = remember(&pending).unwrap();

        let reply = complete(db, claimant, &token, false).await;

        assert_eq!(reply.status, StatusCode::OK);
        assert_eq!(
            reply.body,
            json!({ "status": "connected", "provider": PROVIDER })
        );

        let stored_user_avatar: Option<String> =
            sqlx::query_scalar("SELECT avatar_url FROM users WHERE id = $1")
                .bind(claimant)
                .fetch_one(db)
                .await?;
        let stored_identity_avatar: Option<String> = sqlx::query_scalar(
            "SELECT avatar_url FROM user_identities WHERE provider = $1 AND provider_user_id = $2",
        )
        .bind(PROVIDER)
        .bind("discord-long-avatar")
        .fetch_one(db)
        .await?;

        assert_eq!(
            stored_user_avatar.as_deref(),
            Some(long_avatar_url.as_str())
        );
        assert_eq!(
            stored_identity_avatar.as_deref(),
            Some(long_avatar_url.as_str())
        );

        Ok(())
    }

    #[tokio::test]
    #[ignore = "requires ACCOUNT_TEST_DATABASE_URL pointing to local PostgreSQL"]
    async fn connects_finish_against_a_real_database() -> anyhow::Result<()> {
        let schema = TestSchema::create().await?;
        let db = schema.db.clone();

        let test_result = async {
            a_new_login_is_connected(&db).await?;
            a_login_moves_from_an_unused_account_after_confirmation(&db).await?;
            a_login_moves_from_an_account_that_keeps_another_login(&db).await?;
            a_login_stays_with_an_account_that_has_saved_data(&db).await?;
            a_linked_account_still_blocks_move_when_fk_is_missing(&db).await?;
            disconnecting_keeps_at_least_one_login(&db).await?;
            a_second_login_of_one_provider_is_refused(&db).await?;
            a_long_avatar_url_is_stored_on_users_and_identities(&db).await
        }
        .await;

        schema.drop().await?;

        test_result
    }
}
