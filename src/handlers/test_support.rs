//! Shared pieces for tests of the account routes: the auth router, requests, and a
//! disposable PostgreSQL schema built from the real migrations.

use axum::{
    body::Body,
    http::{Request, StatusCode},
    Router,
};
use serde_json::Value;
use sqlx::PgPool;
use tower::ServiceExt;
use uuid::Uuid;

use crate::AppState;

/// Names a local PostgreSQL database the `#[ignore]`d account tests may create schemas in.
pub const DATABASE_URL_VARIABLE: &str = "ACCOUNT_TEST_DATABASE_URL";

pub fn state_with(db: PgPool) -> AppState {
    AppState {
        db,
        search_client: reqwest::Client::new(),
        search_url: String::new(),
        oauth_redirect_base: String::new(),
        task_notifier: crate::notify::TaskNotifier::new(),
        redis_store: None,
        user_writes_disabled: false,
        simulator: None,
        r2: None,
        work_dir: None,
    }
}

/// The auth router as `main` mounts it, so tests also cover the routes' registration.
pub fn auth_app(db: PgPool) -> Router {
    Router::new()
        .nest("/api/auth", crate::handlers::auth::authenticated_router())
        .with_state(state_with(db))
}

/// For requests that must be answered before any query runs.
pub fn unreachable_db() -> PgPool {
    sqlx::postgres::PgPoolOptions::new()
        .connect_lazy("postgres://unused:unused@127.0.0.1:1/unused")
        .unwrap()
}

pub struct Reply {
    pub status: StatusCode,
    pub body: Value,
}

impl Reply {
    pub async fn of(response: axum::response::Response) -> Self {
        let status = response.status();
        let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();

        Reply {
            status,
            body: serde_json::from_slice(&bytes).unwrap(),
        }
    }

    pub fn error(&self) -> &str {
        self.body["error"].as_str().unwrap_or_default()
    }
}

pub type Header = (&'static str, String);

pub fn bearer(token: String) -> Option<Header> {
    Some(("Authorization", format!("Bearer {token}")))
}

/// A session token for `user_id`, signed with the secret the tests share.
pub fn session_of(user_id: Uuid) -> Option<Header> {
    use_test_secret();

    bearer(crate::auth::create_token(user_id).unwrap())
}

pub fn use_test_secret() {
    crate::auth::init("account-test-secret".into());
}

pub async fn send(
    app: Router,
    method: &str,
    uri: &str,
    header: Option<Header>,
    json_body: Option<Value>,
) -> Reply {
    let mut request = Request::builder().method(method).uri(uri);
    if let Some((name, value)) = header {
        request = request.header(name, value);
    }

    let body = match json_body {
        Some(json) => {
            request = request.header("Content-Type", "application/json");
            Body::from(json.to_string())
        }
        None => Body::empty(),
    };

    let response = app.oneshot(request.body(body).unwrap()).await.unwrap();

    Reply::of(response).await
}

/// A schema of its own in the test database, holding the account tables.
pub struct TestSchema {
    pub db: PgPool,
    name: String,
}

impl TestSchema {
    pub async fn create() -> anyhow::Result<Self> {
        let database_url = std::env::var(DATABASE_URL_VARIABLE)?;
        let url = url::Url::parse(&database_url)?;
        anyhow::ensure!(
            matches!(url.host_str(), Some("localhost" | "127.0.0.1" | "[::1]")),
            "the account tests require a local PostgreSQL database"
        );

        // One connection, so the schema's search_path holds for every query.
        let db = sqlx::postgres::PgPoolOptions::new()
            .max_connections(1)
            .connect(&database_url)
            .await?;
        let name = format!("account_test_{}", Uuid::new_v4().simple());
        sqlx::raw_sql(&format!(
            "CREATE SCHEMA {name}; SET search_path TO {name}, public;"
        ))
        .execute(&db)
        .await?;

        let schema = TestSchema { db, name };
        if let Err(error) = schema.create_tables_one_test_at_a_time().await {
            schema.drop().await?;
            return Err(error);
        }

        Ok(schema)
    }

    /// Tests run in parallel, and two of them creating the same extension at once fails.
    async fn create_tables_one_test_at_a_time(&self) -> anyhow::Result<()> {
        const SETUP_LOCK: i64 = 0x0ACC_7E57;

        sqlx::query("SELECT pg_advisory_lock($1)")
            .bind(SETUP_LOCK)
            .execute(&self.db)
            .await?;
        let created = create_account_tables(&self.db).await;
        sqlx::query("SELECT pg_advisory_unlock($1)")
            .bind(SETUP_LOCK)
            .execute(&self.db)
            .await?;

        created
    }

    pub async fn drop(self) -> anyhow::Result<()> {
        sqlx::raw_sql(&format!("DROP SCHEMA {} CASCADE", self.name))
            .execute(&self.db)
            .await?;

        Ok(())
    }
}

/// The real migrations, so tests exercise the foreign keys production has.
async fn create_account_tables(db: &PgPool) -> anyhow::Result<()> {
    let partner_table = include_str!("../../migrations/20260420000000_add_partner_inheritance.sql")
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
        include_str!("../../migrations/20261202000003_add_companion_sessions.sql"),
        include_str!("../../migrations/20261227000000_companion_installation_keys.sql"),
        include_str!("../../migrations/20261215000000_play_rewards.sql"),
        include_str!(
            "../../migrations/20261205000000_ensure_linked_accounts_fk_and_identity_uniqueness.sql"
        ),
        include_str!("../../migrations/20261205000001_widen_user_avatar_url.sql"),
        include_str!("../../migrations/20261207010000_add_career_plans.sql"),
        include_str!("../../migrations/20261207020000_add_race_schedules.sql"),
        include_str!("../../migrations/20261212000000_add_career_helper_selections.sql"),
        include_str!("../../migrations/20261212000001_add_career_plan_green_sparks.sql"),
        include_str!("../../migrations/20261227000100_trainer_link_proofs.sql"),
        include_str!("../../migrations/20261229100000_proofs_without_fan_totals.sql"),
        include_str!("../../migrations/20270102000000_add_support_decks.sql"),
    ] {
        sqlx::raw_sql(migration).execute(db).await?;
    }

    Ok(())
}

/// A user with no logins and nothing saved.
pub async fn insert_user(db: &PgPool, name: &str) -> anyhow::Result<Uuid> {
    let user_id = sqlx::query_scalar("INSERT INTO users (display_name) VALUES ($1) RETURNING id")
        .bind(name)
        .fetch_one(db)
        .await?;

    Ok(user_id)
}

pub async fn add_login(
    db: &PgPool,
    user_id: Uuid,
    provider: &str,
    provider_user_id: &str,
) -> anyhow::Result<()> {
    sqlx::query(
        "INSERT INTO user_identities (user_id, provider, provider_user_id, email) \
         VALUES ($1, $2, $3, 'hashed-email')",
    )
    .bind(user_id)
    .bind(provider)
    .bind(provider_user_id)
    .execute(db)
    .await?;

    Ok(())
}
