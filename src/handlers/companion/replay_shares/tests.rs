use super::has_recording;
use crate::handlers::companion::race_storage;
use serde_json::json;

use crate::handlers::test_support::{insert_user, send, session_of, state_with, TestSchema};
use crate::r2::{gzip_bytes, R2Client, R2Config};
use axum::{
    body::{Body, Bytes},
    extract::{Path, State},
    http::{header::CACHE_CONTROL, HeaderMap, Request, StatusCode},
    routing::{get, post},
    Json, Router,
};
use sqlx::PgPool;
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
};
use tower::ServiceExt;
use uuid::Uuid;

const CUTOVER_MIGRATION: &str =
    include_str!("../../../../migrations/20270101010000_cutover_writes_to_careers_and_races.sql");

#[test]
fn accepts_single_and_multi_race_replays() {
    let race = json!({"race_horse_data_array":[{"viewer_id":42}],"race_scenario":"compressed"});
    assert!(has_recording(&race));
    assert!(has_recording(&json!({"data":race})));
    assert!(has_recording(&json!({"capture":race,"resimulation":{}})));
    assert!(has_recording(
        &json!({"replay":{"raceHorseDataArray":[{}],"raceScenario":"data"}})
    ));
    assert!(has_recording(
        &json!({"raceHorse":[{}],"simDataBase64":"data"})
    ));
    assert!(has_recording(
        &json!({"data":{"race_start_params_array":[{}],"race_result_array":[{}]}})
    ));
}

#[test]
fn rejects_empty_or_incomplete_recordings() {
    for data in [
        json!(null),
        json!({}),
        json!({"race_horse_data_array":[],"race_scenario":"data"}),
        json!({"race_horse_data_array":[{}],"race_scenario":" "}),
        json!({"race_start_params_array":[{}],"race_result_array":[]}),
    ] {
        assert!(!has_recording(&data));
    }
}

type Snapshots = Arc<Mutex<HashMap<String, Bytes>>>;

async fn store_snapshot(
    State(files): State<Snapshots>,
    Path(key): Path<String>,
    headers: HeaderMap,
    data: Bytes,
) {
    assert_eq!(headers[CACHE_CONTROL], "private, no-store");
    files.lock().unwrap().insert(key, data);
}

async fn read_snapshot(
    State(files): State<Snapshots>,
    Path(key): Path<String>,
) -> Result<Bytes, StatusCode> {
    files
        .lock()
        .unwrap()
        .get(&key)
        .cloned()
        .ok_or(StatusCode::NOT_FOUND)
}

async fn delete_snapshot(State(files): State<Snapshots>, Path(key): Path<String>) {
    files.lock().unwrap().remove(&key);
}

#[tokio::test]
#[ignore = "uses a disposable schema in a local PostgreSQL database"]
async fn share_link_persists_until_revoked() -> anyhow::Result<()> {
    let schema = TestSchema::create().await?;
    let result = check_sharing(&schema.db).await;
    schema.drop().await?;
    result
}

async fn check_sharing(db: &PgPool) -> anyhow::Result<()> {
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
    let viewer = insert_user(db, "Visitor").await?;
    sqlx::query("INSERT INTO linked_accounts(account_id,user_id,verification_status) VALUES('42',$1,'verified')")
        .bind(owner).execute(db).await?;
    sqlx::query("INSERT INTO companion_sessions(user_id,token_prefix,token_hash,last_used_at) VALUES($1,'abc','hash',now()), ($2,'own','own-hash',now())")
        .bind(viewer)
        .bind(owner)
        .execute(db)
        .await?;
    let id = sqlx::query_scalar::<_, Uuid>(
        "INSERT INTO races(account_id, recording_key, round_no, visibility, sharing_decided)
         VALUES('42', 'private', 1, 'private', TRUE) RETURNING replay_id",
    )
    .fetch_one(db)
    .await?;

    let files = Snapshots::default();
    let payload = json!({
        "race_horse_data_array":[
            {"viewer_id":42, "card_id":100101, "rank":2, "frame_order":1},
            {"viewer_id":17, "card_id":100201, "rank":1, "frame_order":2}
        ],
        "race_scenario":"data",
        "course_id":10606
    });
    let compressed = gzip_bytes(&serde_json::to_vec(&payload)?)?;
    let bucket = Router::new()
        .route(
            "/sim/race",
            post(|Json(body): Json<serde_json::Value>| async move {
                assert_eq!(body["capture"]["seed"], -42);
                assert_eq!(body["capture"]["courseId"], 10606);
                Json(json!({"replay":{"data":"rebuilt"}}))
            }),
        )
        .route("/replays/private", get(move || async move { compressed }))
        .route(
            "/shares/replays/:key",
            get(read_snapshot)
                .put(store_snapshot)
                .delete(delete_snapshot),
        )
        .with_state(files.clone());
    let socket = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let host = socket.local_addr()?.to_string();
    let server = tokio::spawn(async move { axum::serve(socket, bucket).await.unwrap() });
    let mut state = state_with(db.clone());
    state.simulator = Some(Arc::new(crate::handlers::simulator::Simulator::new(
        &format!("http://{host}"),
        "unused",
    )?));
    state.r2 = Some(Arc::new(R2Client::with_config(R2Config {
        endpoint: format!("http://{host}"),
        host,
        access_key_id: "test".into(),
        secret_access_key: "test".into(),
        replays_bucket: "replays".into(),
        runs_bucket: String::new(),
        shares_bucket: "shares".into(),
        data_bucket: String::new(),
        shares_public_url: "https://example.invalid".into(),
        data_public_url: String::new(),
    })));
    let storage = state.r2.as_deref().unwrap();
    let process = super::super::replay_overview::process_batch;
    assert_eq!(process(db, storage).await?, 1);
    assert_eq!(process(db, storage).await?, 0);

    let app = super::super::public_router()
        .merge(super::super::protected_router())
        .with_state(state);
    let listed = send(app.clone(), "GET", "/replays/42", session_of(owner), None).await;
    assert_eq!(listed.status, StatusCode::OK, "{}", listed.body);
    let summary = &listed.body[0]["summary"];
    assert_eq!(summary["round_no"], 1);
    let overview = &summary["overview"];
    assert_eq!(overview["course_id"], 10606);
    assert_eq!(overview["winner_card_id"], 100201);
    assert_eq!(overview["lineup_card_ids"], json!([100101]));
    assert_eq!(overview["lineup_ranks"], json!([2]));
    assert_eq!(overview["best_rank"], 2);
    assert_eq!(overview["best_card_id"], 100101);

    let path = format!("/replays/42/{id}/share");
    let update = |user, visibility: &'static str| {
        send(
            app.clone(),
            "PATCH",
            &path,
            session_of(user),
            Some(json!({"visibility":visibility, "redact_trainer":true})),
        )
    };

    let denied = update(viewer, "public").await;
    assert_eq!(denied.status, StatusCode::FORBIDDEN);
    assert!(files.lock().unwrap().is_empty());

    let link = update(owner, "unlisted").await;
    assert_eq!(link.status, StatusCode::OK, "{}", link.body);
    let token = link.body["share_id"].as_str().unwrap();
    assert_eq!(token, id.to_string());
    let url = format!("/shares/replays/{token}?include_payload=true");
    assert!(files.lock().unwrap().is_empty());
    assert!(link.body["share_cdn_url"].is_null());

    let public = update(owner, "public").await;
    assert_eq!(public.body["share_id"], token);
    let (_, auth) = session_of(viewer).unwrap();
    let req = Request::get(&url)
        .header("Authorization", auth)
        .body(Body::empty())?;
    let response = app.clone().oneshot(req).await?;
    assert_eq!(response.headers()[CACHE_CONTROL], "private, no-store");
    let shared = crate::handlers::test_support::Reply::of(response).await;
    assert_eq!(shared.body["payload"], payload);
    assert_eq!(shared.body["summary"], json!({"round_no":1}));
    assert!(shared.body["account_id"].is_null());
    assert_eq!(shared.body["visibility"], "public");

    let private = update(owner, "private").await;
    assert!(private.body["share_id"].is_null());
    assert!(private.body["share_cdn_url"].is_null());
    assert!(files.lock().unwrap().is_empty());
    let revoked = send(app.clone(), "GET", &url, session_of(viewer), None).await;
    assert_eq!(revoked.status, StatusCode::NOT_FOUND);
    let owner_private = send(app.clone(), "GET", &url, session_of(owner), None).await;
    assert_eq!(owner_private.status, StatusCode::OK);
    assert_eq!(owner_private.body["is_owner"], true);

    let reopened = update(owner, "unlisted").await;
    assert_eq!(reopened.status, StatusCode::OK);
    assert_eq!(reopened.body["share_id"], token);
    let visible_again = send(app.clone(), "GET", &url, session_of(viewer), None).await;
    assert_eq!(visible_again.status, StatusCode::OK);

    update(owner, "private").await;
    sqlx::query("UPDATE races SET recording_key=NULL WHERE replay_id=$1")
        .bind(id)
        .execute(db)
        .await?;
    sqlx::query("DELETE FROM race_setups WHERE replay_id=$1")
        .bind(id)
        .execute(db)
        .await?;
    let failed = update(owner, "public").await;
    assert_eq!(failed.status, StatusCode::BAD_REQUEST);
    let visibility: String = sqlx::query_scalar("SELECT visibility FROM races WHERE replay_id=$1")
        .bind(id)
        .fetch_one(db)
        .await?;
    assert_eq!(visibility, "private");
    assert!(files.lock().unwrap().is_empty());

    check_automatic_playback(db, &app, owner, viewer, &payload, &files).await?;
    check_setup_only_playback(db, &app, owner, viewer).await?;
    assert!(files.lock().unwrap().is_empty());
    server.abort();
    Ok(())
}

async fn check_setup_only_playback(
    db: &PgPool,
    app: &Router,
    owner: Uuid,
    viewer: Uuid,
) -> anyhow::Result<()> {
    let setup = json!({
        "course_id": 10606, "random_seed": -42,
        "race_horse_data_array": [{"frame_order":1, "card_id":100101}]
    });
    let id: Uuid = sqlx::query_scalar(
        "INSERT INTO races(account_id, course_id)
         VALUES('42', 10606) RETURNING replay_id",
    )
    .fetch_one(db)
    .await?;
    let packed = race_storage::pack_and_verify_setup(&setup, None)?;
    sqlx::query("INSERT INTO race_setups(replay_id, format, setup) VALUES($1, $2, $3)")
        .bind(id)
        .bind(race_storage::SETUP_FORMAT_ZSTD)
        .bind(&packed)
        .execute(db)
        .await?;
    let token = id.to_string();

    let url = format!("/shares/replays/{token}?include_payload=true");
    let get = || send(app.clone(), "GET", &url, session_of(viewer), None);
    let path = format!("/replays/42/{id}/share");
    let update = |visibility: &'static str| {
        send(
            app.clone(),
            "PATCH",
            &path,
            session_of(owner),
            Some(json!({"visibility":visibility})),
        )
    };

    let automatic = get().await;
    assert_eq!(automatic.status, StatusCode::OK, "{}", automatic.body);
    assert_eq!(automatic.body["visibility"], "unlisted");
    assert_eq!(automatic.body["payload"]["race_scenario"], "rebuilt");
    assert!(automatic.body["account_id"].is_null());

    let published = update("public").await;
    assert_eq!(published.body["share_id"], token);
    let manual = get().await;
    assert_eq!(manual.body["visibility"], "public");
    assert_eq!(manual.body["payload"], automatic.body["payload"]);

    let revoked = update("private").await;
    assert_eq!(revoked.status, StatusCode::OK);
    assert_eq!(get().await.status, StatusCode::NOT_FOUND);
    Ok(())
}

async fn check_automatic_playback(
    db: &PgPool,
    app: &Router,
    owner: Uuid,
    viewer: Uuid,
    payload: &serde_json::Value,
    files: &Snapshots,
) -> anyhow::Result<()> {
    let id: Uuid = sqlx::query_scalar(
        "INSERT INTO races(account_id, recording_key) VALUES('42', 'private')
         RETURNING replay_id",
    )
    .fetch_one(db)
    .await?;
    let token = id.to_string();

    let url = format!("/shares/replays/{token}?include_payload=true");
    let anonymous = send(app.clone(), "GET", &url, None, None).await;
    assert_eq!(anonymous.status, StatusCode::UNAUTHORIZED);

    let shared = send(app.clone(), "GET", &url, session_of(viewer), None).await;
    assert_eq!(shared.status, StatusCode::OK, "{}", shared.body);
    assert_eq!(shared.body["payload"], *payload);
    assert_eq!(shared.body["visibility"], "public");
    assert_eq!(shared.body["account_id"], "42");
    assert!(files.lock().unwrap().is_empty());

    let revoked = send(
        app.clone(),
        "PATCH",
        &format!("/replays/42/{id}/share"),
        session_of(owner),
        Some(json!({"visibility":"private"})),
    )
    .await;
    assert_eq!(revoked.status, StatusCode::OK, "{}", revoked.body);
    sqlx::raw_sql(CUTOVER_MIGRATION).execute(db).await?;

    let missing = send(app.clone(), "GET", &url, session_of(viewer), None).await;
    assert_eq!(missing.status, StatusCode::NOT_FOUND);
    let stays_private: bool = sqlx::query_scalar(
        "SELECT visibility='private' AND share_id IS NULL AND NOT auto_shared AND sharing_decided
         FROM races WHERE replay_id=$1",
    )
    .bind(id)
    .fetch_one(db)
    .await?;
    assert!(stays_private);

    sqlx::query("INSERT INTO user_privacy_settings(account_id,hidden_sections) VALUES('42','{unlisted_new_uploads}')")
        .execute(db)
        .await?;
    let unlisted_id: Uuid = sqlx::query_scalar(
        "INSERT INTO races(account_id, recording_key) VALUES('42', 'private') RETURNING replay_id",
    )
    .fetch_one(db)
    .await?;
    let path = format!("/shares/replays/{unlisted_id}?include_payload=true");
    let unlisted = send(app.clone(), "GET", &path, session_of(viewer), None).await;
    assert_eq!(unlisted.status, StatusCode::OK, "{}", unlisted.body);
    assert_eq!(unlisted.body["visibility"], "unlisted");
    assert_eq!(unlisted.body["payload"], *payload);
    assert!(unlisted.body["account_id"].is_null());
    Ok(())
}
