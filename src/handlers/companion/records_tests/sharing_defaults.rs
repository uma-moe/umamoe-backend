use crate::handlers::test_support::{insert_user, send, session_of, state_with, TestSchema};
use serde_json::json;
use sqlx::PgPool;
use uuid::Uuid;

const MIGRATION: &str = include_str!("../../../../migrations/20261223020004_record_sharing.sql");
const UUID_DEFAULT_MIGRATION: &str =
    include_str!("../../../../migrations/20261223030001_uuid_direct_record_sharing.sql");
const ROLLOUT: &str = include_str!("../../../../scripts/alpha_record_sharing.sql");

async fn fixture() -> anyhow::Result<TestSchema> {
    let schema = TestSchema::create().await?;
    let db = &schema.db;
    for migration in [
        include_str!("../../../../migrations/20261202000001_add_companion_tables.sql"),
        include_str!("../../../../migrations/20261202000002_training_runs_turn_folders_and_mode_separation.sql"),
    ] {
        sqlx::raw_sql(migration).execute(db).await?;
    }

    let owner = insert_user(db, "Trainer").await?;
    sqlx::query("INSERT INTO linked_accounts(account_id, user_id, verification_status) VALUES('42', $1, 'verified')")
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
         FROM training_runs WHERE run_id=$1",
    )
    .bind(id)
    .fetch_one(db)
    .await
}

async fn replay(db: &PgPool, id: Uuid) -> sqlx::Result<Sharing> {
    sqlx::query_as(
        "SELECT visibility,share_id,auto_shared,sharing_decided,redact_trainer,NULL::text AS share_scope
         FROM race_replays WHERE replay_id=$1",
    )
    .bind(id)
    .fetch_one(db)
    .await
}

async fn new_replay(db: &PgPool) -> sqlx::Result<Uuid> {
    sqlx::query_scalar(
        "INSERT INTO race_replays(account_id,r2_key) VALUES('42','recording') RETURNING replay_id",
    )
    .fetch_one(db)
    .await
}

// Match ingest's INSERT ... ON CONFLICT path, where visibility is never in the update list.
async fn upload(db: &PgPool, id: Uuid, status: &str) -> sqlx::Result<()> {
    sqlx::query(
        "INSERT INTO training_runs(run_id,account_id,scenario_id,run_mode,status,has_turn_log,
            turn_count,r2_turns_prefix,visibility,share_scope)
         VALUES($1,'42',1,'manual',$2,true,72,'turns/','private','summary_only')
         ON CONFLICT (run_id) DO UPDATE SET status=EXCLUDED.status,
            turn_count=GREATEST(training_runs.turn_count,EXCLUDED.turn_count)",
    )
    .bind(id)
    .bind(status)
    .execute(db)
    .await?;
    Ok(())
}

#[tokio::test]
#[ignore = "uses a disposable schema in a local PostgreSQL database"]
async fn rollout_backfills_old_records_only_when_explicitly_enabled() -> anyhow::Result<()> {
    let schema = fixture().await?;
    let db = &schema.db;
    let old = Uuid::new_v4();
    upload(db, old, "completed").await?;
    let recording = new_replay(db).await?;
    let existing: Uuid = sqlx::query_scalar(
        "INSERT INTO training_runs(account_id,scenario_id,run_mode,visibility,share_id,redact_trainer)
         VALUES('42',1,'independent','unlisted','old-token',true) RETURNING run_id",
    )
    .fetch_one(db)
    .await?;

    sqlx::raw_sql(MIGRATION).execute(db).await?;
    let before_alpha = Uuid::new_v4();
    upload(db, before_alpha, "completed").await?;
    let second_recording = new_replay(db).await?;
    run(db, old).await?.assert_private();
    run(db, before_alpha).await?.assert_private();
    replay(db, recording).await?.assert_private();
    replay(db, second_recording).await?.assert_private();

    sqlx::raw_sql(UUID_DEFAULT_MIGRATION).execute(db).await?;
    let original = run(db, old).await?;
    let original_replay = replay(db, recording).await?;
    original.assert_automatic("public", Some("full_replay"));
    original_replay.assert_automatic("public", None);
    run(db, before_alpha)
        .await?
        .assert_automatic("public", Some("full_replay"));
    replay(db, second_recording)
        .await?
        .assert_automatic("public", None);
    let unchanged = run(db, existing).await?;
    assert_eq!(unchanged.share_id.as_deref(), Some("old-token"));
    assert_eq!(unchanged.visibility, "unlisted");
    assert!(!unchanged.auto_shared);

    sqlx::raw_sql(ROLLOUT).execute(db).await?;
    assert_eq!(run(db, old).await?, original);
    assert_eq!(replay(db, recording).await?, original_replay);
    schema.drop().await
}

#[tokio::test]
#[ignore = "uses a disposable schema in a local PostgreSQL database"]
async fn alpha_shares_completed_runs_once_and_preserves_manual_changes() -> anyhow::Result<()> {
    let schema = fixture().await?;
    let db = &schema.db;
    sqlx::raw_sql(MIGRATION).execute(db).await?;
    sqlx::raw_sql(UUID_DEFAULT_MIGRATION).execute(db).await?;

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

    let independent: Uuid = sqlx::query_scalar(
        "INSERT INTO training_runs(account_id,scenario_id,run_mode)
         VALUES('42',1,'independent') RETURNING run_id",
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
        "UPDATE training_runs SET sharing_decided=true, auto_shared=false,
          visibility='private', share_id=NULL WHERE run_id=$1",
    )
    .bind(live)
    .execute(db)
    .await?;
    sqlx::query(
        "UPDATE training_runs SET sharing_decided=true, auto_shared=false,
          visibility='unlisted', share_scope='summary_only', share_id='explicit' WHERE run_id=$1",
    )
    .bind(finished)
    .execute(db)
    .await?;
    let explicit = run(db, finished).await?;

    upload(db, live, "completed").await?;
    upload(db, finished, "completed").await?;
    sqlx::raw_sql(ROLLOUT).execute(db).await?;
    run(db, live).await?.assert_private();
    assert_eq!(run(db, finished).await?, explicit);
    schema.drop().await
}

#[tokio::test]
#[ignore = "uses a disposable schema in a local PostgreSQL database"]
async fn private_default_and_hidden_profile_protect_both_kinds_of_upload() -> anyhow::Result<()> {
    let schema = fixture().await?;
    let db = &schema.db;
    sqlx::raw_sql(MIGRATION).execute(db).await?;
    sqlx::query(
        "INSERT INTO user_privacy_settings (account_id, hidden_sections)
         VALUES ('42', '{private_new_uploads}')",
    )
    .execute(db)
    .await?;

    let old = Uuid::new_v4();
    upload(db, old, "completed").await?;
    let old_replay = new_replay(db).await?;
    sqlx::raw_sql(UUID_DEFAULT_MIGRATION).execute(db).await?;
    run(db, old).await?.assert_private();
    replay(db, old_replay).await?.assert_private();

    let fresh = Uuid::new_v4();
    upload(db, fresh, "completed").await?;
    let fresh_replay = new_replay(db).await?;
    run(db, fresh).await?.assert_private();
    replay(db, fresh_replay).await?.assert_private();

    sqlx::query("UPDATE user_privacy_settings SET hidden_sections='{}'")
        .execute(db)
        .await?;
    upload(db, fresh, "completed").await?;
    sqlx::raw_sql(ROLLOUT).execute(db).await?;
    for id in [old, fresh] {
        let saved = run(db, id).await?;
        saved.assert_private();
        assert!(saved.sharing_decided);
    }
    for id in [old_replay, fresh_replay] {
        let saved = replay(db, id).await?;
        saved.assert_private();
        assert!(saved.sharing_decided);
    }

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
    sqlx::raw_sql(MIGRATION).execute(db).await?;
    sqlx::query(
        "INSERT INTO user_privacy_settings (account_id, hidden_sections)
         VALUES ('42', '{unlisted_new_uploads}')",
    )
    .execute(db)
    .await?;
    let existing = Uuid::new_v4();
    upload(db, existing, "completed").await?;
    let existing_replay = new_replay(db).await?;
    sqlx::raw_sql(UUID_DEFAULT_MIGRATION).execute(db).await?;

    let fresh = Uuid::new_v4();
    upload(db, fresh, "in_progress").await?;
    upload(db, fresh, "completed").await?;
    let fresh_replay = new_replay(db).await?;
    for id in [existing, fresh] {
        run(db, id)
            .await?
            .assert_automatic("unlisted", Some("full_replay"));
    }
    for id in [existing_replay, fresh_replay] {
        replay(db, id).await?.assert_automatic("unlisted", None);
    }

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
    sqlx::raw_sql(MIGRATION).execute(db).await?;
    sqlx::raw_sql(UUID_DEFAULT_MIGRATION).execute(db).await?;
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
