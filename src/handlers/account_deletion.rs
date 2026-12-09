//! Account deletion (GDPR erasure): removes a login and everything stored for it.
//!
//! Game data collected from the game itself (trainers, circles, rankings, inheritance records)
//! is not tied to a login and stays. So does a profile's visibility setting, because clearing
//! it would republish a profile its owner chose to hide.

use axum::{extract::State, response::Json};
use serde_json::json;
use sqlx::{PgPool, Postgres, Transaction};
use tracing::{error, info};
use uuid::Uuid;

use crate::errors::AppError;
use crate::middleware::auth::SessionUser;
use crate::AppState;

const DELETION_FAILED_MESSAGE: &str = "Your account could not be deleted. Please try again.";

/// `DELETE /api/auth/me`: permanently deletes the signed-in account.
///
/// Only the session token of the account itself is accepted (`SessionUser`), never an API key.
pub async fn delete_account(
    user: SessionUser,
    State(state): State<AppState>,
) -> Result<Json<serde_json::Value>, AppError> {
    let deleted = delete_user_account(&state.db, user.user_id)
        .await
        .map_err(|cause| deletion_failure(user.user_id, cause))?;
    crate::middleware::api_key::forget_cached_user_api_keys(user.user_id);
    crate::middleware::companion_session::forget_cached_user_companion_sessions(user.user_id);

    if !deleted {
        return Err(AppError::NotFound("User not found".into()));
    }

    info!("🗑️ User {} deleted their account", user.user_id);

    Ok(Json(json!({ "status": "deleted" })))
}

/// The reply for a deletion that did not go through. The transaction rolled back, so the
/// account is unchanged and the request can be repeated.
fn deletion_failure(user_id: Uuid, cause: sqlx::Error) -> AppError {
    // A busy pool keeps its own retry-shortly reply.
    if matches!(cause, sqlx::Error::PoolTimedOut) {
        return AppError::Database(cause);
    }

    error!("Account deletion failed for user {}: {:?}", user_id, cause);

    AppError::DatabaseError(DELETION_FAILED_MESSAGE.into())
}

/// Deletes the user and everything stored for them in one transaction.
/// Returns `false` when the user no longer exists.
pub(crate) async fn delete_user_account(db: &PgPool, user_id: Uuid) -> Result<bool, sqlx::Error> {
    let mut tx = db.begin().await?;
    let deleted = delete_user_in(&mut tx, user_id).await?;
    tx.commit().await?;

    Ok(deleted)
}

/// The deletion as part of a transaction the caller commits.
pub(crate) async fn delete_user_in(
    tx: &mut Transaction<'_, Postgres>,
    user_id: Uuid,
) -> Result<bool, sqlx::Error> {
    // Holding the row keeps requests still in flight from adding data under the account.
    let user_exists =
        sqlx::query_scalar::<_, Uuid>("SELECT id FROM users WHERE id = $1 FOR UPDATE")
            .bind(user_id)
            .fetch_optional(&mut **tx)
            .await?
            .is_some();

    if !user_exists {
        return Ok(false);
    }

    // Veteran uploads are keyed by game account, so they are resolved through the verified
    // links before the cascade removes those. An account another user has also verified
    // keeps its uploads, and a pending link never proved ownership.
    let solely_owned_account_ids = sqlx::query_scalar::<_, String>(
        r#"
        SELECT own.account_id
        FROM linked_accounts own
        WHERE own.user_id = $1
          AND own.verification_status = 'verified'
          AND NOT EXISTS (
              SELECT 1
              FROM linked_accounts other
              WHERE other.account_id = own.account_id
                AND other.user_id <> own.user_id
                AND other.verification_status = 'verified'
          )
        "#,
    )
    .bind(user_id)
    .fetch_all(&mut **tx)
    .await?;

    if !solely_owned_account_ids.is_empty() {
        sqlx::query("DELETE FROM veteran_pins WHERE account_id = ANY($1)")
            .bind(&solely_owned_account_ids)
            .execute(&mut **tx)
            .await?;

        sqlx::query("DELETE FROM veteran_characters WHERE account_id = ANY($1)")
            .bind(&solely_owned_account_ids)
            .execute(&mut **tx)
            .await?;
    }

    // Career plans and race schedules have no foreign key to users, and shared ones stay
    // readable by link, so remove them by game account and by author. Their skill, deck and
    // entry rows cascade.
    for sql in [
        "DELETE FROM career_plans WHERE account_id = ANY($1) OR user_id_owner = $2",
        "DELETE FROM race_schedules WHERE account_id = ANY($1) OR user_id_owner = $2",
    ] {
        sqlx::query(sql)
            .bind(&solely_owned_account_ids)
            .bind(user_id)
            .execute(&mut **tx)
            .await?;
    }

    // An abuse record keeps its IP until it expires, but no longer points at the account.
    sqlx::query("UPDATE shadowed_ips SET source_user_id = NULL WHERE source_user_id = $1")
        .bind(user_id)
        .execute(&mut **tx)
        .await?;

    // Explicit cleanup alongside ON DELETE CASCADE so linked game accounts can never be
    // left orphaned if a database is missing the foreign key constraint.
    sqlx::query("DELETE FROM linked_accounts WHERE user_id = $1")
        .bind(user_id)
        .execute(&mut **tx)
        .await?;

    // Identities, linked accounts, API keys and their usage, bookmarks, saved partners and
    // carat planner data all reference users(id) with ON DELETE CASCADE.
    sqlx::query("DELETE FROM users WHERE id = $1")
        .bind(user_id)
        .execute(&mut **tx)
        .await?;

    Ok(true)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::handlers::test_support::{
        add_login, auth_app, bearer, insert_user, send, session_of, unreachable_db,
        use_test_secret, Header, Reply, TestSchema,
    };
    use axum::{http::StatusCode, response::IntoResponse, Router};

    const SOLELY_OWNED_ACCOUNT: &str = "111111111111";
    const PENDING_ACCOUNT: &str = "222222222222";
    const SHARED_ACCOUNT: &str = "333333333333";
    const BYSTANDER_ACCOUNT: &str = "444444444444";

    async fn send_delete(app: Router, header: Option<Header>) -> Reply {
        send(app, "DELETE", "/api/auth/me", header, None).await
    }

    #[tokio::test]
    async fn signed_out_requests_are_refused() {
        let reply = send_delete(auth_app(unreachable_db()), None).await;

        assert_eq!(reply.status, StatusCode::UNAUTHORIZED);
        assert_eq!(reply.body["status"], 401);
        assert!(reply.error().starts_with("Sign in to continue."));
    }

    #[tokio::test]
    async fn api_keys_cannot_delete_an_account() {
        let api_key = ("X-API-Key", "uma_k_0123456789abcdef".to_string());

        let reply = send_delete(auth_app(unreachable_db()), Some(api_key)).await;

        assert_eq!(reply.status, StatusCode::UNAUTHORIZED);
        assert!(reply.error().contains("does not accept API keys"));
    }

    #[tokio::test]
    async fn expired_sessions_are_refused() {
        use_test_secret();
        let expired = crate::auth::create_expired_token(Uuid::new_v4()).unwrap();

        let reply = send_delete(auth_app(unreachable_db()), bearer(expired)).await;

        assert_eq!(reply.status, StatusCode::UNAUTHORIZED);
        assert_eq!(reply.error(), "Your session has expired. Sign in again.");
    }

    #[tokio::test]
    async fn tampered_sessions_are_refused() {
        use_test_secret();
        let mut tampered = crate::auth::create_token(Uuid::new_v4()).unwrap();
        tampered.push('x');

        let reply = send_delete(auth_app(unreachable_db()), bearer(tampered)).await;

        assert_eq!(reply.status, StatusCode::UNAUTHORIZED);
        assert_eq!(reply.error(), "Your session is not valid. Sign in again.");
    }

    #[tokio::test]
    async fn a_failed_deletion_says_so_without_database_details() {
        let cause = sqlx::Error::Protocol("relation users does not exist".into());

        let reply = Reply::of(deletion_failure(Uuid::new_v4(), cause).into_response()).await;

        assert_eq!(reply.status, StatusCode::INTERNAL_SERVER_ERROR);
        assert_eq!(reply.error(), DELETION_FAILED_MESSAGE);
    }

    #[tokio::test]
    async fn a_busy_database_asks_to_retry_shortly() {
        let busy = deletion_failure(Uuid::new_v4(), sqlx::Error::PoolTimedOut);

        let reply = Reply::of(busy.into_response()).await;

        assert_eq!(reply.status, StatusCode::SERVICE_UNAVAILABLE);
        assert!(reply.error().contains("retry shortly"));
    }

    /// A user with a login and a row in every table that stores data for an account.
    async fn insert_user_with_saved_data(db: &PgPool, name: &str) -> anyhow::Result<Uuid> {
        let user_id = insert_user(db, name).await?;
        add_login(db, user_id, "google", &format!("google-{name}")).await?;

        sqlx::query("INSERT INTO user_bookmarks (user_id, inheritance_id) VALUES ($1, 7)")
            .bind(user_id)
            .execute(db)
            .await?;

        sqlx::query(
            "INSERT INTO partner_inheritance (user_id, account_id, label) \
             VALUES ($1, '999999999999', 'Saved partner')",
        )
        .bind(user_id)
        .execute(db)
        .await?;

        sqlx::query("INSERT INTO carat_planner_states (user_id, collection) VALUES ($1, '{}')")
            .bind(user_id)
            .execute(db)
            .await?;

        sqlx::query(
            "INSERT INTO carat_plan_shares (share_id, user_id, plan_id, plan_name, plan) \
             VALUES ($1, $2, 'plan-1', 'Shared plan', '{}')",
        )
        .bind(&Uuid::new_v4().simple().to_string()[..12])
        .bind(user_id)
        .execute(db)
        .await?;

        sqlx::query(
            "INSERT INTO companion_sessions (user_id, device_name, token_prefix, token_hash) \
             VALUES ($1, 'Test Device', 'uma_cmp_test', $2)",
        )
        .bind(user_id)
        .bind(format!("cmp-hash-{user_id}"))
        .execute(db)
        .await?;

        Ok(user_id)
    }

    async fn link_account(
        db: &PgPool,
        user_id: Uuid,
        account_id: &str,
        status: &str,
    ) -> anyhow::Result<()> {
        sqlx::query(
            "INSERT INTO linked_accounts (user_id, account_id, verification_status) \
             VALUES ($1, $2, $3)",
        )
        .bind(user_id)
        .bind(account_id)
        .bind(status)
        .execute(db)
        .await?;

        Ok(())
    }

    async fn upload_pinned_veteran(db: &PgPool, account_id: &str) -> anyhow::Result<()> {
        sqlx::query("INSERT INTO veteran_characters (account_id, trained_chara_id) VALUES ($1, 1)")
            .bind(account_id)
            .execute(db)
            .await?;

        sqlx::query("INSERT INTO veteran_pins (account_id, trained_chara_id) VALUES ($1, 1)")
            .bind(account_id)
            .execute(db)
            .await?;

        Ok(())
    }

    /// An API key with a day of usage, a client rollup and a shadow event.
    async fn insert_used_api_key(db: &PgPool, user_id: Uuid) -> anyhow::Result<Uuid> {
        let key_id: Uuid = sqlx::query_scalar(
            "INSERT INTO api_keys (user_id, name, key_hash, key_prefix) \
             VALUES ($1, 'Tool', $2, 'uma_k_test') RETURNING id",
        )
        .bind(user_id)
        .bind(format!("hash-{user_id}"))
        .fetch_one(db)
        .await?;

        sqlx::query("INSERT INTO api_key_usage (api_key_id, endpoint) VALUES ($1, 'GET /api/x')")
            .bind(key_id)
            .execute(db)
            .await?;

        sqlx::query(
            "INSERT INTO api_key_client_usage (api_key_id, client_ip) VALUES ($1, '203.0.113.9')",
        )
        .bind(key_id)
        .execute(db)
        .await?;

        sqlx::query(
            "INSERT INTO api_key_shadow_events (api_key_id, client_ip, reason) \
             VALUES ($1, '203.0.113.9', 'test')",
        )
        .bind(key_id)
        .execute(db)
        .await?;

        Ok(key_id)
    }

    async fn rows_for_user(db: &PgPool, table: &str, user_id: Uuid) -> anyhow::Result<i64> {
        let count = sqlx::query_scalar(&format!("SELECT COUNT(*) FROM {table} WHERE user_id = $1"))
            .bind(user_id)
            .fetch_one(db)
            .await?;

        Ok(count)
    }

    async fn account_ids_in(db: &PgPool, table: &str) -> anyhow::Result<Vec<String>> {
        let account_ids = sqlx::query_scalar(&format!(
            "SELECT account_id FROM {table} ORDER BY account_id"
        ))
        .fetch_all(db)
        .await?;

        Ok(account_ids)
    }

    const USER_OWNED_TABLES: [&str; 8] = [
        "user_identities",
        "linked_accounts",
        "api_keys",
        "companion_sessions",
        "user_bookmarks",
        "partner_inheritance",
        "carat_planner_states",
        "carat_plan_shares",
    ];

    #[derive(Clone, Copy)]
    struct SeededAccounts {
        leaving: Uuid,
        bystander: Uuid,
        leaving_key: Uuid,
    }

    async fn seed_accounts(db: &PgPool) -> anyhow::Result<SeededAccounts> {
        let leaving = insert_user_with_saved_data(db, "leaving").await?;
        let bystander = insert_user_with_saved_data(db, "bystander").await?;

        link_account(db, leaving, SOLELY_OWNED_ACCOUNT, "verified").await?;
        link_account(db, leaving, PENDING_ACCOUNT, "pending").await?;
        link_account(db, leaving, SHARED_ACCOUNT, "verified").await?;
        link_account(db, bystander, SHARED_ACCOUNT, "verified").await?;
        link_account(db, bystander, BYSTANDER_ACCOUNT, "verified").await?;

        for account_id in [
            SOLELY_OWNED_ACCOUNT,
            PENDING_ACCOUNT,
            SHARED_ACCOUNT,
            BYSTANDER_ACCOUNT,
        ] {
            upload_pinned_veteran(db, account_id).await?;
        }

        sqlx::query(
            "INSERT INTO user_privacy_settings (account_id, profile_hidden) VALUES ($1, TRUE)",
        )
        .bind(SOLELY_OWNED_ACCOUNT)
        .execute(db)
        .await?;

        let leaving_key = insert_used_api_key(db, leaving).await?;
        insert_used_api_key(db, bystander).await?;

        sqlx::query(
            "INSERT INTO shadowed_ips (client_ip, reason, source_user_id, expires_at) \
             VALUES ('203.0.113.9', 'test', $1, NOW() + INTERVAL '1 day')",
        )
        .bind(leaving)
        .execute(db)
        .await?;

        Ok(SeededAccounts {
            leaving,
            bystander,
            leaving_key,
        })
    }

    /// A statement late in the transaction fails, after the veteran uploads were removed.
    async fn a_failed_deletion_removes_nothing(
        db: &PgPool,
        accounts: SeededAccounts,
    ) -> anyhow::Result<()> {
        let session = session_of(accounts.leaving);
        sqlx::raw_sql("ALTER TABLE shadowed_ips RENAME TO shadowed_ips_unavailable")
            .execute(db)
            .await?;

        let reply = send_delete(auth_app(db.clone()), session).await;

        sqlx::raw_sql("ALTER TABLE shadowed_ips_unavailable RENAME TO shadowed_ips")
            .execute(db)
            .await?;
        assert_eq!(reply.status, StatusCode::INTERNAL_SERVER_ERROR);
        assert_eq!(reply.error(), DELETION_FAILED_MESSAGE);

        for table in USER_OWNED_TABLES {
            let rows_kept = rows_for_user(db, table, accounts.leaving).await?;
            assert!(rows_kept > 0, "{table}");
        }
        assert_eq!(account_ids_in(db, "veteran_characters").await?.len(), 4);
        assert_eq!(account_ids_in(db, "veteran_pins").await?.len(), 4);

        Ok(())
    }

    async fn deletion_removes_only_the_account_and_its_own_data(
        db: &PgPool,
        accounts: SeededAccounts,
    ) -> anyhow::Result<()> {
        let SeededAccounts {
            leaving,
            bystander,
            leaving_key,
        } = accounts;
        let session = session_of(leaving);

        let first = send_delete(auth_app(db.clone()), session.clone()).await;
        let repeated = send_delete(auth_app(db.clone()), session).await;

        assert_eq!(first.status, StatusCode::OK);
        assert_eq!(first.body["status"], "deleted");
        assert_eq!(repeated.status, StatusCode::NOT_FOUND);
        assert_eq!(repeated.error(), "User not found");

        let users_left: Vec<Uuid> = sqlx::query_scalar("SELECT id FROM users")
            .fetch_all(db)
            .await?;
        assert_eq!(users_left, vec![bystander]);

        for table in USER_OWNED_TABLES {
            assert_eq!(rows_for_user(db, table, leaving).await?, 0, "{table}");
            assert!(rows_for_user(db, table, bystander).await? > 0, "{table}");
        }

        let usage_left_for_deleted_key: i64 = sqlx::query_scalar(
            "SELECT (SELECT COUNT(*) FROM api_key_usage WHERE api_key_id = $1) \
                  + (SELECT COUNT(*) FROM api_key_client_usage WHERE api_key_id = $1)",
        )
        .bind(leaving_key)
        .fetch_one(db)
        .await?;
        assert_eq!(usage_left_for_deleted_key, 0);

        let accounts_with_uploads = [PENDING_ACCOUNT, SHARED_ACCOUNT, BYSTANDER_ACCOUNT];
        assert_eq!(
            account_ids_in(db, "veteran_characters").await?,
            accounts_with_uploads
        );
        assert_eq!(
            account_ids_in(db, "veteran_pins").await?,
            accounts_with_uploads
        );

        let profile_still_hidden: bool = sqlx::query_scalar(
            "SELECT profile_hidden FROM user_privacy_settings WHERE account_id = $1",
        )
        .bind(SOLELY_OWNED_ACCOUNT)
        .fetch_one(db)
        .await?;
        assert!(profile_still_hidden);

        let abuse_record_owner: Option<Uuid> = sqlx::query_scalar(
            "SELECT source_user_id FROM shadowed_ips WHERE client_ip = '203.0.113.9'",
        )
        .fetch_one(db)
        .await?;
        assert_eq!(abuse_record_owner, None);

        let shadow_events_naming_a_key: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM api_key_shadow_events WHERE api_key_id = $1")
                .bind(leaving_key)
                .fetch_one(db)
                .await?;
        assert_eq!(shadow_events_naming_a_key, 0);

        Ok(())
    }

    async fn deletion_removes_linked_accounts_even_without_fk(db: &PgPool) -> anyhow::Result<()> {
        let leaving = insert_user(db, "leaving-no-fk").await?;
        add_login(db, leaving, "google", "google-leaving-no-fk").await?;
        link_account(db, leaving, "555555555555", "verified").await?;

        sqlx::raw_sql("ALTER TABLE linked_accounts DROP CONSTRAINT linked_accounts_user_id_fkey")
            .execute(db)
            .await?;

        let reply = send_delete(auth_app(db.clone()), session_of(leaving)).await;

        sqlx::raw_sql(include_str!(
            "../../migrations/20261205000000_ensure_linked_accounts_fk_and_identity_uniqueness.sql"
        ))
        .execute(db)
        .await?;

        assert_eq!(reply.status, StatusCode::OK);
        assert_eq!(rows_for_user(db, "linked_accounts", leaving).await?, 0);

        Ok(())
    }

    #[tokio::test]
    #[ignore = "requires ACCOUNT_TEST_DATABASE_URL pointing to local PostgreSQL"]
    async fn deleting_an_account_leaves_other_users_and_game_data() -> anyhow::Result<()> {
        let schema = TestSchema::create().await?;
        let db = schema.db.clone();

        let test_result = async {
            let accounts = seed_accounts(&db).await?;

            a_failed_deletion_removes_nothing(&db, accounts).await?;
            deletion_removes_only_the_account_and_its_own_data(&db, accounts).await?;
            deletion_removes_linked_accounts_even_without_fk(&db).await
        }
        .await;

        schema.drop().await?;

        test_result
    }
}
