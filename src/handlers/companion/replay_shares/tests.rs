use super::has_recording;
use serde_json::json;

use crate::handlers::test_support::{insert_user, send, session_of, state_with, TestSchema};
use crate::r2::{gzip_bytes, R2Client, R2Config};
use axum::{
    body::{Body, Bytes},
    extract::{Path, State},
    http::{header::CACHE_CONTROL, HeaderMap, Request, StatusCode},
    routing::get,
    Router,
};
use sqlx::PgPool;
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
};
use tower::ServiceExt;
use uuid::Uuid;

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
    sqlx::raw_sql(include_str!(
        "../../../../migrations/20261202000001_add_companion_tables.sql"
    ))
    .execute(db)
    .await?;
    sqlx::raw_sql(include_str!(
        "../../../../migrations/20261223000002_replay_overviews.sql"
    ))
    .execute(db)
    .await?;
    let owner = insert_user(db, "Trainer").await?;
    let viewer = insert_user(db, "Visitor").await?;
    sqlx::query("INSERT INTO linked_accounts(account_id,user_id,verification_status) VALUES('42',$1,'verified')")
        .bind(owner).execute(db).await?;
    sqlx::query("INSERT INTO companion_sessions(user_id,token_prefix,token_hash,last_used_at) VALUES($1,'abc','hash',now())")
        .bind(viewer).execute(db).await?;
    let id = sqlx::query_scalar::<_, Uuid>(
        "INSERT INTO race_replays(account_id,r2_key,summary) VALUES('42','private','{\"round_no\":1}') RETURNING replay_id",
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
    let url = format!("/shares/replays/{token}?include_payload=true");
    let key = format!("{token}.json.gz");
    assert!(files.lock().unwrap().contains_key(&key));
    assert_eq!(
        link.body["share_cdn_url"],
        format!("https://example.invalid/replays/{key}")
    );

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

    let new_link = update(owner, "unlisted").await;
    assert_eq!(new_link.status, StatusCode::OK);
    assert_ne!(new_link.body["share_id"], token);
    let missing_url = format!(
        "/shares/replays/{}?include_payload=true",
        new_link.body["share_id"].as_str().unwrap()
    );
    files.lock().unwrap().clear();
    let missing = send(app.clone(), "GET", &missing_url, session_of(viewer), None).await;
    assert_eq!(missing.status, StatusCode::NOT_FOUND);

    update(owner, "private").await;
    sqlx::query("UPDATE race_replays SET r2_key='missing' WHERE replay_id=$1")
        .bind(id)
        .execute(db)
        .await?;
    let failed = update(owner, "public").await;
    assert_eq!(failed.status, StatusCode::NOT_FOUND);
    let visibility: String =
        sqlx::query_scalar("SELECT visibility FROM race_replays WHERE replay_id=$1")
            .bind(id)
            .fetch_one(db)
            .await?;
    assert_eq!(visibility, "private");
    assert!(files.lock().unwrap().is_empty());

    server.abort();
    Ok(())
}
