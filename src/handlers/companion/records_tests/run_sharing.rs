use super::{protected_router, public_router, records_db, send, session_of, state_with};
use crate::r2::{R2Client, R2Config};
use axum::{
    body::Bytes,
    extract::State,
    http::{header::CACHE_CONTROL, HeaderMap, StatusCode},
    routing::get,
    Router,
};
use serde_json::json;
use std::sync::{Arc, Mutex};
use uuid::Uuid;

type Snapshot = Arc<Mutex<Option<Bytes>>>;

async fn store_snapshot(State(file): State<Snapshot>, headers: HeaderMap, data: Bytes) {
    assert_eq!(headers[CACHE_CONTROL], "private, no-store");
    *file.lock().unwrap() = Some(data);
}

async fn read_snapshot(State(file): State<Snapshot>) -> Result<Bytes, StatusCode> {
    file.lock().unwrap().clone().ok_or(StatusCode::NOT_FOUND)
}

async fn delete_snapshot(State(file): State<Snapshot>) {
    *file.lock().unwrap() = None;
}

fn zstd_json(val: &serde_json::Value) -> Vec<u8> {
    zstd::stream::encode_all(serde_json::to_vec(val).unwrap().as_slice(), 4).unwrap()
}

#[tokio::test]
#[ignore = "uses temporary tables in a local PostgreSQL database"]
async fn owner_can_publish_downgrade_and_revoke_the_same_run_link() -> anyhow::Result<()> {
    let (_, owner, db) = records_db().await?;
    let visitor = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO companion_sessions VALUES ($1, ARRAY['companion:ingest'], NOW(), NULL)",
    )
    .bind(visitor)
    .execute(&db)
    .await?;
    let run_id: Uuid = sqlx::query_scalar(
        "UPDATE careers SET file_format = 1, file_month = '2026-12-01'
         WHERE share_id = 'share1' RETURNING run_id",
    )
    .fetch_one(&db)
    .await?;
    let run_id_str = run_id.to_string();

    let file = Snapshot::default();
    let raw = json!({"v":2, "account_id":"1", "turns":[{"trainer_name":"Private", "t":1}]});
    let compressed = zstd_json(&raw);
    let log_route = format!("/runs/u/1/runs/manual/2026-12/{run_id}/log.json.zst");
    let bucket = Router::new()
        .route(&log_route, get(move || async move { compressed }))
        .route(
            "/shares/runs/share1.json.gz",
            get(read_snapshot)
                .put(store_snapshot)
                .delete(delete_snapshot),
        )
        .with_state(file.clone());
    let socket = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let host = socket.local_addr()?.to_string();
    let server = tokio::spawn(async move { axum::serve(socket, bucket).await.unwrap() });

    let mut state = state_with(db.clone());
    state.r2 = Some(Arc::new(R2Client::with_config(R2Config {
        endpoint: format!("http://{host}"),
        host,
        access_key_id: "test".into(),
        secret_access_key: "test".into(),
        replays_bucket: String::new(),
        runs_bucket: "runs".into(),
        shares_bucket: "shares".into(),
        data_bucket: String::new(),
        shares_public_url: "https://example.invalid".into(),
        data_public_url: String::new(),
    })));

    let app = public_router().merge(protected_router()).with_state(state);
    let path = format!("/runs/1/{run_id}/share");
    let update = |user, visibility: &str, scope: &str, redact: bool| {
        send(
            app.clone(),
            "PATCH",
            &path,
            session_of(user),
            Some(json!({
                "visibility": visibility, "share_scope": scope, "redact_trainer": redact
            })),
        )
    };
    let get_link = |user: Uuid| {
        let share_path = format!("/shares/runs/{run_id_str}?include_log=true");
        let app = app.clone();
        async move { send(app, "GET", &share_path, session_of(user), None).await }
    };

    let denied = update(Uuid::new_v4(), "public", "full_replay", false).await;
    assert_eq!(denied.status, StatusCode::FORBIDDEN);
    assert!(file.lock().unwrap().is_none());

    let link = update(owner, "unlisted", "full_replay", false).await;
    assert_eq!(link.status, StatusCode::OK, "{}", link.body);
    assert_eq!(link.body["share_id"], run_id_str);
    assert!(file.lock().unwrap().is_none());

    let published = update(owner, "public", "full_replay", true).await;
    assert_eq!(published.body["share_id"], run_id_str);
    let anonymous_log = json!({"v":2, "turns":[{"t":1}]});
    let visitor_redacted = get_link(visitor).await;
    assert_eq!(visitor_redacted.body["turn_log"], anonymous_log);
    assert!(visitor_redacted.body["account_id"].is_null());

    let owner_view = get_link(owner).await;
    assert_eq!(owner_view.body["is_owner"], true);
    assert_eq!(owner_view.body["account_id"], "1");
    assert_eq!(owner_view.body["turn_log"], raw);

    let history = || {
        let path = format!("/training-history/public/1?ids={run_id_str}");
        let app = app.clone();
        async move { send(app, "GET", &path, session_of(visitor), None).await }
    };
    assert_eq!(history().await.body, json!({}));

    let named = update(owner, "public", "full_replay", false).await;
    assert_eq!(named.body["share_id"], run_id_str);
    let public = history().await;
    assert_eq!(public.status, StatusCode::OK, "{}", public.body);
    assert_eq!(public.body, json!({run_id_str.clone(): raw}));

    let unlisted_update = update(owner, "unlisted", "full_replay", true).await;
    assert_eq!(unlisted_update.status, StatusCode::OK);
    let unlisted = get_link(visitor).await;
    assert_eq!(unlisted.body["turn_log"], anonymous_log);
    assert!(unlisted.body["account_id"].is_null());
    assert_eq!(history().await.body, json!({}));

    let summary = update(owner, "public", "summary_only", false).await;
    assert_eq!(summary.body["share_id"], run_id_str);
    let result = get_link(visitor).await;
    assert_eq!(result.status, StatusCode::OK);
    assert_eq!(result.body["has_turn_log"], false);
    assert!(result.body.get("turn_log").is_none());
    assert_eq!(history().await.body, json!({}));

    let revoked = update(owner, "private", "summary_only", false).await;
    assert_eq!(revoked.status, StatusCode::OK);
    assert!(revoked.body["share_id"].is_null());
    assert!(file.lock().unwrap().is_none());
    assert_eq!(get_link(visitor).await.status, StatusCode::NOT_FOUND);
    let owner_private = get_link(owner).await;
    assert_eq!(owner_private.status, StatusCode::OK);
    assert_eq!(owner_private.body["visibility"], "private");
    assert_eq!(owner_private.body["is_owner"], true);

    server.abort();
    Ok(())
}

#[tokio::test]
#[ignore = "uses temporary tables in a local PostgreSQL database"]
async fn trainer_runs_use_share_scope_even_when_the_owner_has_a_log() -> anyhow::Result<()> {
    let (app, viewer, db) = records_db().await?;
    sqlx::raw_sql(
        r#"
        UPDATE linked_accounts SET user_id = gen_random_uuid();
        UPDATE trainer SET name = 'Player 1' WHERE account_id = '3';
        UPDATE careers SET historical_log_score=67, historical_log_score_runs=101, current_log_score=74;
        UPDATE careers SET trained_chara_id=71, deck_card_ids=ARRAY[30028]
            WHERE share_id IN ('share1','summary','ind1');
        INSERT INTO veteran_characters VALUES ('1',71,101101,1,NULL,'[{"skill_id":202051}]',4,
            '[{"support_card_id":30028,"limit_break_count":3}]');
        "#,
    )
    .execute(&db)
    .await?;

    let id_map: std::collections::HashMap<String, String> = sqlx::query_as::<_, (String, Uuid)>(
        "SELECT share_id, run_id FROM careers WHERE account_id='1' AND share_id IS NOT NULL",
    )
    .fetch_all(&db)
    .await?
    .into_iter()
    .map(|(share, run_id)| (run_id.to_string(), share))
    .collect();

    let path = "/training-logs/public/1";
    let response = send(app.clone(), "GET", path, session_of(viewer), None).await;
    assert_eq!(response.status, StatusCode::OK, "{}", response.body);
    let entries = response.body.as_array().unwrap();
    assert_eq!(entries.len(), 5);
    for row in entries {
        assert_eq!(row["account_id"], "1");
        assert_eq!(row["name"], "Player 1");
        for key in [
            "run_id",
            "share_id",
            "visibility",
            "share_scope",
            "redact_trainer",
        ] {
            assert!(row.get(key).is_none());
        }

        let reference = row["reference"].as_str().unwrap();
        let label = id_map.get(reference).map(String::as_str).unwrap_or("");
        match label {
            "share1" => {
                assert_eq!(row["has_turn_log"], true);
                assert_eq!(row["historical_log_score"], 67);
                assert_eq!(row["current_log_score"], 74);
                assert_eq!(row["talent_level"], 4);
                assert_eq!(row["final_skill_ids"][0], 202051);
                assert_eq!(row["deck"][0]["limit_break_count"], 3);
            }
            "alternative" => assert_eq!(row["has_turn_log"], true),
            "summary" | "ind1" | "second" => {
                assert_eq!(row["has_turn_log"], false);
                assert!(row.get("talent_level").is_none());
                assert!(row.get("final_skill_ids").is_none());
                if label != "second" {
                    assert_eq!(row["deck"][0], 30028);
                }
            }
            unexpected => panic!("unexpected share {unexpected} ({reference})"),
        }
    }

    sqlx::query("INSERT INTO user_privacy_settings VALUES ('1',false,'{veterans}')")
        .execute(&db)
        .await?;
    let hidden = send(app, "GET", path, session_of(viewer), None).await;
    let rows = hidden.body.as_array().unwrap();
    assert_eq!(rows.len(), 5);
    let share1_id = id_map
        .iter()
        .find_map(|(k, v)| (v == "share1").then_some(k.as_str()))
        .unwrap();
    let full = rows
        .iter()
        .find(|row| row["reference"] == share1_id)
        .unwrap();
    assert_eq!(full["deck"][0], 30028);
    assert!(full.get("talent_level").is_none());
    assert!(full.get("final_skill_ids").is_none());
    Ok(())
}

#[tokio::test]
#[ignore = "uses temporary tables in a local PostgreSQL database"]
async fn trainer_runs_exclude_undiscoverable_and_unfinished_shares() -> anyhow::Result<()> {
    let (app, viewer, db) = records_db().await?;
    sqlx::raw_sql(
        r#"
        INSERT INTO linked_accounts SELECT account_id,gen_random_uuid(),'verified'
            FROM trainer WHERE account_id::int BETWEEN 5 AND 14;
        UPDATE user_privacy_settings SET hidden_sections='{companion_summary}' WHERE account_id='12';
        UPDATE careers SET redact_trainer=true WHERE account_id='3';
        UPDATE careers SET visibility='unlisted' WHERE account_id='6';
        UPDATE careers SET visibility='private' WHERE account_id='5';
        UPDATE careers SET share_id=NULL WHERE account_id='7';
        UPDATE careers SET status='in_progress' WHERE account_id='8';
        "#,
    )
    .execute(&db)
    .await?;

    for account_id in [2, 4, 13, 999] {
        let path = format!("/training-logs/public/{account_id}");
        let response = send(app.clone(), "GET", &path, session_of(viewer), None).await;
        assert_eq!(response.status, StatusCode::FORBIDDEN, "{path}");
    }

    for account_id in [3, 5, 6, 8, 11, 12, 14] {
        let path = format!("/training-logs/public/{account_id}");
        let response = send(app.clone(), "GET", &path, session_of(viewer), None).await;
        assert_eq!(response.status, StatusCode::OK, "{path}");
        assert_eq!(response.body, serde_json::json!([]), "{path}");
    }
    let null_share_public = send(
        app,
        "GET",
        "/training-logs/public/7",
        session_of(viewer),
        None,
    )
    .await;
    assert_eq!(null_share_public.status, StatusCode::OK);
    assert!(!null_share_public.body.as_array().unwrap().is_empty());

    Ok(())
}

#[tokio::test]
#[ignore = "uses temporary tables in a local PostgreSQL database"]
async fn public_trainer_pages_keep_a_lookahead_row() -> anyhow::Result<()> {
    let (app, viewer, db) = records_db().await?;
    sqlx::query(
        "INSERT INTO careers (account_id,share_id,rank_score,redact_trainer,has_turn_log,
            share_scope,visibility,status,region,scenario_id,run_mode,completed_at)
         SELECT '1','page'||n,200+n,false,false,'summary_only','public','completed','global',2,'independent',now()
         FROM generate_series(1,27) n",
    )
    .execute(&db)
    .await?;

    let path = "/training-logs/public/1?scenario=2&best=true";
    let first = send(app.clone(), "GET", path, session_of(viewer), None).await;
    let next = send(
        app,
        "GET",
        &format!("{path}&offset=25"),
        session_of(viewer),
        None,
    )
    .await;

    assert_eq!(first.body.as_array().unwrap().len(), 26);
    assert_eq!(first.body[0]["rank_score"], 227);
    assert_eq!(first.body[25], next.body[0]);
    assert_eq!(next.body.as_array().unwrap().len(), 2);
    assert_eq!(next.body[1]["rank_score"], 201);
    Ok(())
}

#[tokio::test]
#[ignore = "uses temporary tables in a local PostgreSQL database"]
async fn older_anonymous_run_links_hide_identity_until_revoked() -> anyhow::Result<()> {
    let (_, viewer, db) = records_db().await?;
    sqlx::query("UPDATE linked_accounts SET user_id = gen_random_uuid() WHERE account_id = '3'")
        .execute(&db)
        .await?;
    let run_id: Uuid = sqlx::query_scalar(
        "UPDATE careers SET file_format = 1, file_month = '2026-12-01'
         WHERE share_id = 'share3' RETURNING run_id",
    )
    .fetch_one(&db)
    .await?;

    let log_payload = zstd_json(&json!({
        "turns": [],
        "run": {
            "summary_metrics": {
                "player_label": "Secret",
                "turns": 72,
                "career_static": {
                    "account_id": "3",
                    "trainer_label": "Secret"
                }
            }
        }
    }));
    let log_route = format!("/runs/u/3/runs/manual/2026-12/{run_id}/log.json.zst");
    let bucket = Router::new().route(&log_route, get(move || async move { log_payload }));
    let socket = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let host = socket.local_addr()?.to_string();
    let server = tokio::spawn(async move { axum::serve(socket, bucket).await.unwrap() });

    let mut state = state_with(db.clone());
    state.r2 = Some(Arc::new(R2Client::with_config(R2Config {
        endpoint: format!("http://{host}"),
        host,
        access_key_id: "test".into(),
        secret_access_key: "test".into(),
        replays_bucket: String::new(),
        runs_bucket: "runs".into(),
        shares_bucket: "shares".into(),
        data_bucket: String::new(),
        shares_public_url: "https://example.invalid".into(),
        data_public_url: String::new(),
    })));
    let app = public_router().merge(protected_router()).with_state(state);

    let path = "/shares/runs/share3?include_log=true";
    let response = send(app.clone(), "GET", path, session_of(viewer), None).await;
    assert_eq!(response.status, StatusCode::OK, "{}", response.body);
    assert!(response.body["account_id"].is_null());
    assert_eq!(
        response.body["summary_metrics"],
        serde_json::json!({"turns":72, "career_static":{}})
    );

    sqlx::query("UPDATE careers SET visibility='private' WHERE share_id='share3'")
        .execute(&db)
        .await?;
    let revoked = send(app, "GET", path, session_of(viewer), None).await;
    assert_eq!(revoked.status, StatusCode::NOT_FOUND);
    server.abort();
    Ok(())
}

#[tokio::test]
#[ignore = "uses temporary tables in a local PostgreSQL database"]
async fn both_servers_share_one_list() -> anyhow::Result<()> {
    let (app, viewer, db) = records_db().await?;
    sqlx::query(
        "INSERT INTO careers (account_id,rank_score,redact_trainer,has_turn_log,share_scope,
            visibility,status,region,scenario_id,run_mode,completed_at)
         SELECT '1',n,false,true,'full_replay','public','completed',
                CASE WHEN n % 2 = 0 THEN 'jp' ELSE 'global' END,9,'manual',
                now() - make_interval(mins => n)
         FROM generate_series(1,60) n",
    )
    .execute(&db)
    .await?;

    for (query, expected) in [
        ("", (1..=26).collect::<Vec<i64>>()),
        ("&offset=50", (51..=60).collect()),
        ("&best=true", (35..=60).rev().collect()),
        ("&region=jp", (1..=26).map(|n| n * 2).collect()),
    ] {
        let path = format!("/training-logs?scenario=9{query}");
        let list = send(app.clone(), "GET", &path, session_of(viewer), None).await;
        let scores: Vec<i64> = list
            .body
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|run| run["rank_score"].as_i64())
            .collect();
        assert_eq!(scores, expected, "{query}");
    }
    Ok(())
}
