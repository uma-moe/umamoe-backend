//! Account deletion (GDPR erasure): removes a login and everything stored for it.
//!
//! Game data collected from the game itself (trainers, circles, rankings, inheritance records)
//! is not tied to a login and stays. So does a profile's visibility setting, because clearing
//! it would republish a profile its owner chose to hide.

use axum::{extract::State, response::Json};
use serde_json::json;
use sqlx::PgPool;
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

    // Holding the row keeps requests still in flight from adding data under the account.
    let user_exists =
        sqlx::query_scalar::<_, Uuid>("SELECT id FROM users WHERE id = $1 FOR UPDATE")
            .bind(user_id)
            .fetch_optional(&mut *tx)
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
    .fetch_all(&mut *tx)
    .await?;

    if !solely_owned_account_ids.is_empty() {
        sqlx::query("DELETE FROM veteran_pins WHERE account_id = ANY($1)")
            .bind(&solely_owned_account_ids)
            .execute(&mut *tx)
            .await?;

        sqlx::query("DELETE FROM veteran_characters WHERE account_id = ANY($1)")
            .bind(&solely_owned_account_ids)
            .execute(&mut *tx)
            .await?;
    }

    // An abuse record keeps its IP until it expires, but no longer points at the account.
    sqlx::query("UPDATE shadowed_ips SET source_user_id = NULL WHERE source_user_id = $1")
        .bind(user_id)
        .execute(&mut *tx)
        .await?;

    // Identities, linked accounts, API keys and their usage, bookmarks, saved partners and
    // carat planner data all reference users(id) with ON DELETE CASCADE.
    sqlx::query("DELETE FROM users WHERE id = $1")
        .bind(user_id)
        .execute(&mut *tx)
        .await?;

    tx.commit().await?;

    Ok(true)
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{
        body::Body,
        http::{Request, StatusCode},
        response::IntoResponse,
        Router,
    };
    use serde_json::Value;
    use tower::ServiceExt;

    const SOLELY_OWNED_ACCOUNT: &str = "111111111111";
    const PENDING_ACCOUNT: &str = "222222222222";
    const SHARED_ACCOUNT: &str = "333333333333";
    const BYSTANDER_ACCOUNT: &str = "444444444444";

    fn state_with(db: PgPool) -> AppState {
        AppState {
            db,
            search_client: reqwest::Client::new(),
            search_url: String::new(),
            oauth_redirect_base: String::new(),
            task_notifier: crate::notify::TaskNotifier::new(),
            redis_store: None,
            user_writes_disabled: false,
            simulator: None,
        }
    }

    /// The auth router as `main` mounts it, so the test also covers the route's registration.
    fn app(db: PgPool) -> Router {
        Router::new()
            .nest("/api/auth", crate::handlers::auth::authenticated_router())
            .with_state(state_with(db))
    }

    fn unreachable_db() -> PgPool {
        sqlx::postgres::PgPoolOptions::new()
            .connect_lazy("postgres://unused:unused@127.0.0.1:1/unused")
            .unwrap()
    }

    struct Reply {
        status: StatusCode,
        body: Value,
    }

    impl Reply {
        async fn of(response: axum::response::Response) -> Self {
            let status = response.status();
            let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
                .await
                .unwrap();

            Reply {
                status,
                body: serde_json::from_slice(&bytes).unwrap(),
            }
        }

        fn error(&self) -> &str {
            self.body["error"].as_str().unwrap_or_default()
        }
    }

    async fn send_delete(app: Router, header: Option<(&str, String)>) -> Reply {
        let mut request = Request::builder().method("DELETE").uri("/api/auth/me");
        if let Some((name, value)) = header {
            request = request.header(name, value);
        }

        let response = app
            .oneshot(request.body(Body::empty()).unwrap())
            .await
            .unwrap();

        Reply::of(response).await
    }

    fn bearer(token: String) -> Option<(&'static str, String)> {
        Some(("Authorization", format!("Bearer {token}")))
    }

    fn use_test_secret() {
        crate::auth::init("account-deletion-test-secret".into());
    }

    #[tokio::test]
    async fn signed_out_requests_are_refused() {
        let reply = send_delete(app(unreachable_db()), None).await;

        assert_eq!(reply.status, StatusCode::UNAUTHORIZED);
        assert_eq!(reply.body["status"], 401);
        assert!(reply.error().starts_with("Sign in to continue."));
    }

    #[tokio::test]
    async fn api_keys_cannot_delete_an_account() {
        let api_key = ("X-API-Key", "uma_k_0123456789abcdef".to_string());

        let reply = send_delete(app(unreachable_db()), Some(api_key)).await;

        assert_eq!(reply.status, StatusCode::UNAUTHORIZED);
        assert!(reply.error().contains("does not accept API keys"));
    }

    #[tokio::test]
    async fn expired_sessions_are_refused() {
        use_test_secret();
        let expired = crate::auth::create_expired_token(Uuid::new_v4()).unwrap();

        let reply = send_delete(app(unreachable_db()), bearer(expired)).await;

        assert_eq!(reply.status, StatusCode::UNAUTHORIZED);
        assert_eq!(reply.error(), "Your session has expired. Sign in again.");
    }

    #[tokio::test]
    async fn tampered_sessions_are_refused() {
        use_test_secret();
        let mut tampered = crate::auth::create_token(Uuid::new_v4()).unwrap();
        tampered.push('x');

        let reply = send_delete(app(unreachable_db()), bearer(tampered)).await;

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

    /// The real migrations, so the test exercises the foreign keys production has.
    async fn create_account_tables(db: &PgPool) -> anyhow::Result<()> {
        let partner_table = include_str!(
            "../../migrations/20260420000000_add_partner_inheritance.sql"
        )
        .split("-- ---------------------------------------------------------------------------")
        .next()
        .unwrap();

        for migration in [
            include_str!("../../migrations/20260309000000_add_user_accounts.sql"),
            include_str!("../../migrations/20260309000001_add_user_identities.sql"),
            include_str!("../../migrations/20260311000001_add_api_keys.sql"),
            include_str!("../../migrations/20260311000002_add_api_key_usage.sql"),
            include_str!("../../migrations/20260312000000_profile_privacy.sql"),
            include_str!("../../migrations/20260316000000_add_veteran_characters.sql"),
            include_str!("../../migrations/20260321000001_add_veteran_pins.sql"),
            include_str!("../../migrations/20260419000000_add_user_bookmarks.sql"),
            partner_table,
            include_str!("../../migrations/20260819000000_add_carat_planner_storage.sql"),
            include_str!("../../migrations/20261128000000_add_api_key_shadow_mode.sql"),
        ] {
            sqlx::raw_sql(migration).execute(db).await?;
        }

        Ok(())
    }

    async fn insert_user(db: &PgPool, name: &str) -> anyhow::Result<Uuid> {
        let user_id: Uuid =
            sqlx::query_scalar("INSERT INTO users (display_name) VALUES ($1) RETURNING id")
                .bind(name)
                .fetch_one(db)
                .await?;

        sqlx::query(
            "INSERT INTO user_identities (user_id, provider, provider_user_id, email) \
             VALUES ($1, 'google', $2, 'hashed-email')",
        )
        .bind(user_id)
        .bind(format!("google-{name}"))
        .execute(db)
        .await?;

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

    const USER_OWNED_TABLES: [&str; 7] = [
        "user_identities",
        "linked_accounts",
        "api_keys",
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
        let leaving = insert_user(db, "leaving").await?;
        let bystander = insert_user(db, "bystander").await?;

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
        let session = bearer(crate::auth::create_token(accounts.leaving)?);
        sqlx::raw_sql("ALTER TABLE shadowed_ips RENAME TO shadowed_ips_unavailable")
            .execute(db)
            .await?;

        let reply = send_delete(app(db.clone()), session).await;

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
        let session = bearer(crate::auth::create_token(leaving)?);

        let first = send_delete(app(db.clone()), session.clone()).await;
        let repeated = send_delete(app(db.clone()), session).await;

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

    #[tokio::test]
    #[ignore = "requires ACCOUNT_DELETION_TEST_DATABASE_URL pointing to local PostgreSQL"]
    async fn deleting_an_account_leaves_other_users_and_game_data() -> anyhow::Result<()> {
        let database_url = std::env::var("ACCOUNT_DELETION_TEST_DATABASE_URL")?;
        let url = url::Url::parse(&database_url)?;
        anyhow::ensure!(
            matches!(url.host_str(), Some("localhost" | "127.0.0.1" | "[::1]")),
            "this integration test requires a local PostgreSQL database"
        );

        // One connection, so the disposable schema's search_path holds for every query.
        let db = sqlx::postgres::PgPoolOptions::new()
            .max_connections(1)
            .connect(&database_url)
            .await?;
        let test_schema = format!("account_deletion_test_{}", Uuid::new_v4().simple());
        sqlx::raw_sql(&format!(
            "CREATE SCHEMA {test_schema}; SET search_path TO {test_schema}, public;"
        ))
        .execute(&db)
        .await?;

        let test_result = async {
            use_test_secret();
            create_account_tables(&db).await?;
            let accounts = seed_accounts(&db).await?;

            a_failed_deletion_removes_nothing(&db, accounts).await?;
            deletion_removes_only_the_account_and_its_own_data(&db, accounts).await
        }
        .await;

        sqlx::raw_sql(&format!("DROP SCHEMA {test_schema} CASCADE"))
            .execute(&db)
            .await?;

        test_result
    }
}
