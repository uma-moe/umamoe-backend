use crate::handlers::test_support::{insert_user, send, session_of, state_with, TestSchema};
use serde_json::json;
use sqlx::PgPool;
use uuid::Uuid;

const CUTOVER_MIGRATION: &str =
    include_str!("../../../../migrations/20270101010000_cutover_writes_to_careers_and_races.sql");

async fn fixture() -> anyhow::Result<TestSchema> {
    let schema = TestSchema::create().await?;
    let db = &schema.db;
    for migration in [
        "CREATE TABLE IF NOT EXISTS team_stadium (
             trainer_id VARCHAR(255), trained_chara_id INT, card_id BIGINT, scenario_id INT,
             speed INT, stamina INT, power INT, guts INT, wiz INT, rank_score INT
         );",
        include_str!("../../../../migrations/20261202000001_add_companion_tables.sql"),
        include_str!(
            "../../../../migrations/20261202000002_training_runs_turn_folders_and_mode_separation.sql"
        ),
        include_str!("../../../../migrations/20261207030000_add_inventory_source.sql"),
        include_str!("../../../../migrations/20261223000000_cm_win_rates.sql"),
        include_str!("../../../../migrations/20261223000002_replay_overviews.sql"),
        include_str!("../../../../migrations/20261223000005_cm_mood_draws.sql"),
        include_str!(
            "../../../../migrations/20261223010001_companion_normalized_columns_and_indexes.sql"
        ),
        include_str!(
            "../../../../migrations/20261223010002_companion_rollups_and_derived_tables.sql"
        ),
        include_str!("../../../../migrations/20261223010003_training_run_log_scores.sql"),
        include_str!(
            "../../../../migrations/20261223020001_race_replays_setup_and_sim_verification.sql"
        ),
        include_str!("../../../../migrations/20261223020004_record_sharing.sql"),
        include_str!("../../../../migrations/20261223030001_uuid_direct_record_sharing.sql"),
        include_str!("../../../../migrations/20261224000000_training_run_saved_turns.sql"),
        include_str!("../../../../migrations/20261225000000_bot_verified_runs.sql"),
        include_str!("../../../../migrations/20261225000001_backfill_bot_verified_runs.sql"),
        include_str!("../../../../migrations/20261227000001_signed_companion_records.sql"),
        include_str!("../../../../migrations/20261227100000_live_run_checks.sql"),
        include_str!("../../../../migrations/20261227110000_race_checks.sql"),
        include_str!("../../../../migrations/20261231000000_races_and_race_setups.sql"),
        include_str!("../../../../migrations/20261231010000_careers_and_career_checks.sql"),
        CUTOVER_MIGRATION,
        CUTOVER_MIGRATION,
    ] {
        sqlx::raw_sql(migration).execute(db).await?;
    }

    let owner = insert_user(db, "Trainer").await?;
    sqlx::query(
        "INSERT INTO linked_accounts(account_id, user_id, verification_status)
         VALUES('42', $1, 'verified')",
    )
    .bind(owner)
    .execute(db)
    .await?;
    Ok(schema)
}

#[derive(sqlx::FromRow, Debug, PartialEq, Eq)]
struct Sharing {
    visibility: String,
    share_id: Option<String>,
    auto_shared: bool,
    sharing_decided: bool,
    redact_trainer: bool,
    share_scope: Option<String>,
}

impl Sharing {
    fn assert_automatic(&self, visibility: &str, scope: Option<&str>) {
        assert_eq!(self.visibility, visibility);
        assert_eq!(self.redact_trainer, visibility == "unlisted");
        assert!(!self.auto_shared && self.sharing_decided);
        assert!(self.share_id.is_none());
        assert_eq!(self.share_scope.as_deref(), scope);
    }

    fn assert_private(&self) {
        assert_eq!(self.visibility, "private");
        assert!(!self.auto_shared);
        assert!(self.share_id.is_none());
    }
}

async fn run(db: &PgPool, id: Uuid) -> sqlx::Result<Sharing> {
    sqlx::query_as(
        "SELECT visibility,share_id,auto_shared,sharing_decided,redact_trainer,share_scope
         FROM careers WHERE run_id=$1",
    )
    .bind(id)
    .fetch_one(db)
    .await
}

async fn replay(db: &PgPool, id: Uuid) -> sqlx::Result<Sharing> {
    sqlx::query_as(
        "SELECT visibility,share_id,auto_shared,sharing_decided,redact_trainer,NULL::text AS share_scope
         FROM races WHERE replay_id=$1",
    )
    .bind(id)
    .fetch_one(db)
    .await
}

async fn new_replay(db: &PgPool) -> sqlx::Result<Uuid> {
    sqlx::query_scalar(
        "INSERT INTO races(account_id, recording_key) VALUES('42', 'recording') RETURNING replay_id",
    )
    .fetch_one(db)
    .await
}

async fn upload(db: &PgPool, id: Uuid, status: &str) -> sqlx::Result<()> {
    sqlx::query(
        "INSERT INTO careers(run_id, account_id, scenario_id, run_mode, status, has_turn_log,
            turn_count, visibility, share_scope)
         VALUES($1, '42', 1, 'manual', $2, true, 72, 'private', 'summary_only')
         ON CONFLICT (run_id) DO UPDATE SET status=EXCLUDED.status,
            turn_count=GREATEST(careers.turn_count, EXCLUDED.turn_count)",
    )
    .bind(id)
    .bind(status)
    .execute(db)
    .await?;
    Ok(())
}

#[tokio::test]
#[ignore = "uses a disposable schema in a local PostgreSQL database"]
async fn cutover_migration_is_idempotent_and_preserves_explicit_shares() -> anyhow::Result<()> {
    let schema = fixture().await?;
    let db = &schema.db;

    let existing: Uuid = sqlx::query_scalar(
        "INSERT INTO careers(account_id, scenario_id, run_mode, visibility, share_id, redact_trainer)
         VALUES('42', 1, 'independent', 'unlisted', 'old-token', true) RETURNING run_id",
    )
    .fetch_one(db)
    .await?;

    let completed = Uuid::new_v4();
    upload(db, completed, "completed").await?;
    let recording = new_replay(db).await?;

    sqlx::raw_sql(CUTOVER_MIGRATION).execute(db).await?;

    run(db, completed)
        .await?
        .assert_automatic("public", Some("full_replay"));
    replay(db, recording)
        .await?
        .assert_automatic("public", None);

    let unchanged = run(db, existing).await?;
    assert_eq!(unchanged.share_id.as_deref(), Some("old-token"));
    assert_eq!(unchanged.visibility, "unlisted");
    assert!(!unchanged.auto_shared);
    assert!(unchanged.sharing_decided);
    schema.drop().await
}

#[tokio::test]
#[ignore = "uses a disposable schema in a local PostgreSQL database"]
async fn shares_completed_runs_once_and_preserves_manual_changes() -> anyhow::Result<()> {
    let schema = fixture().await?;
    let db = &schema.db;

    let live = Uuid::new_v4();
    upload(db, live, "in_progress").await?;
    let pending = run(db, live).await?;
    pending.assert_private();
    assert!(!pending.sharing_decided);
    upload(db, live, "completed").await?;
    let published = run(db, live).await?;
    published.assert_automatic("public", Some("full_replay"));
    upload(db, live, "completed").await?;
    assert_eq!(run(db, live).await?, published);

    let received_at: Option<chrono::DateTime<chrono::Utc>> =
        sqlx::query_scalar("SELECT received_at FROM careers WHERE run_id = $1")
            .bind(live)
            .fetch_one(db)
            .await?;
    assert!(received_at.is_some());

    let independent: Uuid = sqlx::query_scalar(
        "INSERT INTO careers(account_id, scenario_id, run_mode)
         VALUES('42', 1, 'independent') RETURNING run_id",
    )
    .fetch_one(db)
    .await?;
    run(db, independent)
        .await?
        .assert_automatic("public", Some("summary_only"));
    let finished = Uuid::new_v4();
    upload(db, finished, "completed").await?;
    run(db, finished)
        .await?
        .assert_automatic("public", Some("full_replay"));
    let recording = new_replay(db).await?;
    replay(db, recording)
        .await?
        .assert_automatic("public", None);

    sqlx::query(
        "UPDATE careers SET sharing_decided=true, auto_shared=false,
          visibility='private', share_id=NULL WHERE run_id=$1",
    )
    .bind(live)
    .execute(db)
    .await?;
    sqlx::query(
        "UPDATE careers SET sharing_decided=true, auto_shared=false,
          visibility='unlisted', share_scope='summary_only', share_id='explicit' WHERE run_id=$1",
    )
    .bind(finished)
    .execute(db)
    .await?;
    let explicit = run(db, finished).await?;

    upload(db, live, "completed").await?;
    upload(db, finished, "completed").await?;
    run(db, live).await?.assert_private();
    assert_eq!(run(db, finished).await?, explicit);
    schema.drop().await
}

#[tokio::test]
#[ignore = "uses a disposable schema in a local PostgreSQL database"]
async fn private_default_and_hidden_profile_protect_both_kinds_of_upload() -> anyhow::Result<()> {
    let schema = fixture().await?;
    let db = &schema.db;
    sqlx::query(
        "INSERT INTO user_privacy_settings (account_id, hidden_sections)
         VALUES ('42', '{private_new_uploads}')",
    )
    .execute(db)
    .await?;

    let fresh = Uuid::new_v4();
    upload(db, fresh, "completed").await?;
    let fresh_replay = new_replay(db).await?;
    run(db, fresh).await?.assert_private();
    replay(db, fresh_replay).await?.assert_private();

    sqlx::query("UPDATE user_privacy_settings SET hidden_sections='{}'")
        .execute(db)
        .await?;
    upload(db, fresh, "completed").await?;
    let saved = run(db, fresh).await?;
    saved.assert_private();
    assert!(saved.sharing_decided);
    let saved_replay = replay(db, fresh_replay).await?;
    saved_replay.assert_private();
    assert!(saved_replay.sharing_decided);

    sqlx::query("UPDATE user_privacy_settings SET profile_hidden=true")
        .execute(db)
        .await?;
    let hidden_profile_run = Uuid::new_v4();
    upload(db, hidden_profile_run, "completed").await?;
    let hidden_profile_replay = new_replay(db).await?;
    run(db, hidden_profile_run).await?.assert_private();
    replay(db, hidden_profile_replay).await?.assert_private();
    schema.drop().await
}

#[tokio::test]
#[ignore = "uses a disposable schema in a local PostgreSQL database"]
async fn unlisted_default_keeps_full_links_and_private_takes_precedence() -> anyhow::Result<()> {
    let schema = fixture().await?;
    let db = &schema.db;
    sqlx::query(
        "INSERT INTO user_privacy_settings (account_id, hidden_sections)
         VALUES ('42', '{unlisted_new_uploads}')",
    )
    .execute(db)
    .await?;

    let fresh = Uuid::new_v4();
    upload(db, fresh, "in_progress").await?;
    upload(db, fresh, "completed").await?;
    let fresh_replay = new_replay(db).await?;
    run(db, fresh)
        .await?
        .assert_automatic("unlisted", Some("full_replay"));
    replay(db, fresh_replay)
        .await?
        .assert_automatic("unlisted", None);

    sqlx::query(
        "UPDATE user_privacy_settings SET hidden_sections='{private_new_uploads,unlisted_new_uploads}'",
    )
    .execute(db)
    .await?;
    let private = Uuid::new_v4();
    upload(db, private, "completed").await?;
    run(db, private).await?.assert_private();
    let private_replay = new_replay(db).await?;
    replay(db, private_replay).await?.assert_private();

    let original = run(db, fresh).await?;
    upload(db, fresh, "completed").await?;
    assert_eq!(run(db, fresh).await?, original);
    schema.drop().await
}

#[tokio::test]
#[ignore = "uses a disposable schema in a local PostgreSQL database"]
async fn legacy_preferences_use_the_stricter_choice_for_both_uploads() -> anyhow::Result<()> {
    let schema = fixture().await?;
    let db = &schema.db;
    let app = crate::handlers::profile::router().with_state(state_with(db.clone()));
    let owner = sqlx::query_scalar("SELECT user_id FROM linked_accounts WHERE account_id='42'")
        .fetch_one(db)
        .await?;

    for (flags, expected) in [
        (vec!["unlisted_new_runs"], "unlisted"),
        (vec!["unlisted_new_replays"], "unlisted"),
        (vec!["private_new_runs", "unlisted_new_replays"], "private"),
        (vec!["unlisted_new_runs", "private_new_replays"], "private"),
        (vec!["private_new_runs", "unlisted_new_uploads"], "private"),
    ] {
        sqlx::query(
            "INSERT INTO user_privacy_settings (account_id, hidden_sections) VALUES ('42', $1)
             ON CONFLICT (account_id) DO UPDATE SET hidden_sections = EXCLUDED.hidden_sections",
        )
        .bind(flags)
        .execute(db)
        .await?;

        let completed = Uuid::new_v4();
        upload(db, completed, "completed").await?;
        let recording = new_replay(db).await?;
        assert_eq!(run(db, completed).await?.visibility, expected);
        assert_eq!(replay(db, recording).await?.visibility, expected);

        let path = "/42/visibility";
        let own = send(app.clone(), "GET", path, session_of(owner), None).await;
        assert_eq!(
            own.body["hidden_sections"],
            json!([format!("{expected}_new_uploads")])
        );
        let visitor = send(app.clone(), "GET", path, None, None).await;
        assert_eq!(visitor.body["hidden_sections"], json!([]));
    }

    schema.drop().await
}

#[tokio::test]
#[ignore = "uses a disposable schema in a local PostgreSQL database"]
async fn only_the_owner_can_read_or_change_default_visibility() -> anyhow::Result<()> {
    let schema = fixture().await?;
    let db = &schema.db;
    let app = crate::handlers::profile::router().with_state(state_with(db.clone()));
    let owner = sqlx::query_scalar("SELECT user_id FROM linked_accounts WHERE account_id='42'")
        .fetch_one(db)
        .await?;
    let visitor = insert_user(db, "Visitor").await?;
    let path = "/42/visibility";

    for (input, saved) in [
        (
            json!(["pulls", "unlisted_new_uploads"]),
            json!(["pulls", "unlisted_new_uploads"]),
        ),
        (
            json!(["unlisted_new_runs", "pulls", "private_new_replays"]),
            json!(["pulls", "private_new_uploads"]),
        ),
        (json!(["pulls"]), json!(["pulls"])),
    ] {
        let preferences = json!({"profile_hidden":false, "hidden_sections":input});
        let expected = json!({"profile_hidden":false, "hidden_sections":saved});
        let save = send(
            app.clone(),
            "PUT",
            path,
            session_of(owner),
            Some(preferences),
        )
        .await;
        assert_eq!(save.body, expected);

        let denied = send(
            app.clone(),
            "PUT",
            path,
            session_of(visitor),
            Some(json!({"profile_hidden":false, "hidden_sections":[]})),
        )
        .await;
        assert_eq!(denied.status, axum::http::StatusCode::FORBIDDEN);

        let own = send(app.clone(), "GET", path, session_of(owner), None).await;
        assert_eq!(own.body, expected);
        for session in [None, session_of(visitor)] {
            let visible = send(app.clone(), "GET", path, session, None).await;
            assert_eq!(visible.body["hidden_sections"], json!(["pulls"]));
        }
    }

    schema.drop().await
}
