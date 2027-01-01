use super::*;
use crate::handlers::test_support::{insert_user, send, session_of, state_with, TestSchema};
use axum::{routing::post, Router};
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};

fn lobby() -> Value {
    let runners: Vec<_> = (1..=9)
        .rev()
        .map(|gate| {
            json!({
                "team_id":(gate-1)%3+1, "frame_order":gate, "card_id":100001+gate*100,
                "speed":1200,"stamina":900,"pow":910,"guts":700,"wiz":1010,
                "running_style":2,"motivation":3,"proper_distance_short":1,
                "proper_distance_mile":6,"proper_distance_middle":8,"proper_distance_long":7,
                "proper_running_style_nige":1,"proper_running_style_senko":7,
                "proper_running_style_sashi":1,"proper_running_style_oikomi":1,
                "proper_ground_turf":7,"proper_ground_dirt":1,
                "skill_array":[{"skill_id":200011,"level":1}]
            })
        })
        .collect();

    json!({
        "cm_id":5, "round_no":2,"race_num":1, "courseId":10606,
        "season":1,"weather":2,"ground_condition":1,
        "winner_gate":4,"own_gates":[1,4,7],"runners":runners
    })
}

fn forecast_lineup() -> Value {
    let mut data = lobby();
    data.as_object_mut().unwrap().remove("winner_gate");
    data
}

fn finish_orders() -> Vec<[u8; 9]> {
    let mut orders = vec![[2, 1, 0, 3, 4, 5, 6, 7, 8]; RUNS];
    for (index, row) in orders.iter_mut().take(381).enumerate() {
        row.swap(0, [2, 3, 6][index % 3]);
    }
    orders
}

#[test]
fn runner_order_is_always_normalized_to_gates() {
    let mut upload: Upload = serde_json::from_value(lobby()).unwrap();
    let first = upload.prepare().unwrap();
    upload.lineup.runners.rotate_left(2);
    let next = upload.prepare().unwrap();

    assert_eq!(
        first.request["capture"]["capture"],
        next.request["capture"]["capture"]
    );
    assert!(upload.won());
    assert_eq!(
        first.own,
        [true, false, false, true, false, false, true, false, false]
    );
    assert_eq!(next.request["runs"], 1000);
    assert_eq!(next.request["gateOrder"], "sent");
    assert_eq!(next.request["moodDeal"], "sent");
    assert_eq!(next.request["output_mode"], "results");
    assert_eq!(next.request["capture"]["capture"]["race_type"], 5);
}

#[test]
fn a_forecast_uses_only_the_upcoming_field() {
    let mut lineup: capture::Lineup = serde_json::from_value(forecast_lineup()).unwrap();
    let mut recording: Upload = serde_json::from_value(lobby()).unwrap();

    let forecast = lineup.prepare().unwrap();
    let captured = recording.prepare().unwrap();

    assert_eq!(forecast.own, captured.own);
    assert_eq!(
        forecast.request["capture"]["capture"],
        captured.request["capture"]["capture"]
    );
    assert_eq!(forecast.request["gateOrder"], "sent");
    assert_eq!(forecast.request["moodDeal"], "sent");
    assert_eq!(forecast.request["runs"], 1000);

    for key in ["recorded_seed", "winner_gate", "ranks"] {
        let mut data = forecast_lineup();
        data[key] = json!(1);
        assert!(
            serde_json::from_value::<capture::Lineup>(data).is_err(),
            "{key}"
        );
    }
    assert!(serde_json::from_value::<Upload>(forecast_lineup()).is_err());
}

#[test]
fn rejects_partial_fields_and_drops_unneeded_data() {
    let mut data = lobby();
    data["runners"][0]["viewer_id"] = json!(42);
    let mut upload = serde_json::from_value::<Upload>(data).unwrap();
    let field = upload.prepare().unwrap();
    assert_eq!(
        field.request["capture"]["capture"]["race_horse_data_array"][8]["viewer_id"],
        1
    );

    let mut data = lobby();
    data["capture"] = json!({"race_scenario":"private"});
    assert!(serde_json::from_value::<Upload>(data).is_err());

    for (key, value) in [
        ("round_no", json!(0)),
        ("race_num", json!(41)),
        ("own_gates", json!([1, 1, 7])),
        ("own_gates", json!([1, 2, 7])),
        ("winner_gate", json!(0)),
    ] {
        let mut data = lobby();
        data[key] = value;
        let mut upload: Upload = serde_json::from_value(data).unwrap();
        assert!(upload.prepare().is_err(), "{key}");
    }
    let mut data = lobby();
    data["runners"][0]["frame_order"] = json!(1);
    let mut upload: Upload = serde_json::from_value(data).unwrap();
    assert!(upload.prepare().is_err());
}

#[test]
fn counts_each_team_win_once_and_rejects_bad_simulations() {
    let mut upload: Upload = serde_json::from_value(lobby()).unwrap();
    let field = upload.prepare().unwrap();
    let finishes = Finishes {
        runs: RUNS,
        finish_order: finish_orders(),
    };
    assert_eq!(count_wins(finishes, &field.own).unwrap(), 381);

    for bad in [[0; 9], [9, 1, 2, 3, 4, 5, 6, 7, 8]] {
        let mut orders = finish_orders();
        orders[999] = bad;
        assert!(count_wins(
            Finishes {
                runs: RUNS,
                finish_order: orders
            },
            &field.own
        )
        .is_err());
    }
    assert!(count_wins(
        Finishes {
            runs: RUNS,
            finish_order: vec![]
        },
        &field.own
    )
    .is_err());
}

#[tokio::test]
#[ignore = "uses a disposable schema in a local PostgreSQL database"]
async fn owner_uploads_only_store_results_and_sync_jobs_respect_visibility() -> anyhow::Result<()> {
    let schema = TestSchema::create().await?;
    let result = exercise_uploads(&schema.db).await;
    schema.drop().await?;
    result
}

async fn exercise_uploads(db: &PgPool) -> anyhow::Result<()> {
    let cutover = include_str!(
        "../../../../migrations/20270101010000_cutover_writes_to_careers_and_races.sql"
    );
    for migration in [
        "CREATE TABLE IF NOT EXISTS team_stadium (
             trainer_id VARCHAR(255), trained_chara_id INT, card_id BIGINT, scenario_id INT,
             speed INT, stamina INT, power INT, guts INT, wiz INT, rank_score INT
         );",
        include_str!("../../../../migrations/20260312000000_profile_privacy.sql"),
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
        cutover,
        cutover,
    ] {
        sqlx::raw_sql(migration).execute(db).await?;
    }
    let owner = insert_user(db, "Trainer").await?;
    let viewer = insert_user(db, "Visitor").await?;
    sqlx::query("INSERT INTO linked_accounts (account_id,user_id,verification_status) VALUES ('42',$1,'verified')")
        .bind(owner).execute(db).await?;
    for user in [owner, viewer] {
        sqlx::query("INSERT INTO companion_sessions (user_id,token_prefix,token_hash,last_used_at) VALUES ($1,'abc',$2,now())")
            .bind(user).bind(user.to_string()).execute(db).await?;
    }

    let count = Arc::new(AtomicUsize::new(0));
    let calls = count.clone();
    let captured_seed = Arc::new(std::sync::Mutex::new(None));
    let mut stored = lobby();
    stored["runners"][0]["trainer_name"] = json!("private");
    stored["random_seed"] = json!(0);
    stored["runners"][0]["rank"] = json!(3);
    let payload = crate::r2::gzip_bytes(&serde_json::to_vec(&stored)?)?;
    stored.as_object_mut().unwrap().remove("random_seed");
    stored["race_num"] = json!(3);
    stored["winner_gate"] = json!(5);
    stored["season"] = json!("Spring");
    stored["weather"] = json!("Cloudy");
    stored["ground_condition"] = json!("Good");
    let automatic = crate::r2::gzip_bytes(&serde_json::to_vec(&stored)?)?;
    let api = Router::new()
        .route(
            "/sim/race",
            post(|Json(body): Json<Value>| async move {
                assert_eq!(body.as_object().unwrap().len(), 1);
                assert!(body["capture"]["seed"] == 0 || body["capture"]["seed"] == -17);
                assert!(!body.to_string().contains("private"));
                assert!(body["capture"]["capture"].get("race_scenario").is_none());
                Json(json!({"seed":body["capture"]["seed"],"replay":{"data":"synthetic-trace"}}))
            }),
        )
        .route(
            "/replays/automatic",
            axum::routing::get(move || async move { automatic }),
        )
        .route(
            "/replays/private",
            axum::routing::get(move || async move { payload }),
        )
        .route(
            "/sim/monte-carlo",
            post(move |Json(body): Json<Value>| async move {
                let call = calls.fetch_add(1, Ordering::Relaxed);
                assert_eq!(body["gateOrder"], "sent");
                assert_eq!(body["runs"], 1000);
                assert_eq!(
                    body["capture"]["capture"]["race_horse_data_array"][0]["viewer_id"],
                    1
                );
                assert!(!body.to_string().contains("private"));
                let seed = body["capture"]["seed"].as_i64().unwrap();
                if body["moodDeal"] == "sent" {
                    *captured_seed.lock().unwrap() = Some(seed);
                    return Json(json!({"runs":1000,"finish_order":finish_orders()}))
                        .into_response();
                }
                assert_eq!(body["moodDeal"], "championsMeeting");
                if let Some(original) = captured_seed.lock().unwrap().take() {
                    assert_eq!(original, seed);
                }

                if call == 1 {
                    // A legacy engine did not deal moods with fixed gates.
                    return StatusCode::UNPROCESSABLE_ENTITY.into_response();
                }

                let mut orders = finish_orders();
                for order in orders.iter_mut().skip(381).take(219) {
                    order.swap(0, 3);
                }
                let mut moods = vec![[3; RUNNERS]; RUNS];
                for row in moods.iter_mut().step_by(2) {
                    row[0] = 4;
                }
                Json(json!({
                    "runs":RUNS,
                    "finish_order":orders,
                    "moods":moods,
                    "gates":vec![[1,2,3,4,5,6,7,8,9]; RUNS]
                }))
                .into_response()
            }),
        );
    let socket = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let url = format!("http://{}", socket.local_addr()?);
    let server = tokio::spawn(async move { axum::serve(socket, api).await.unwrap() });
    let mut state = state_with(db.clone());
    state.simulator = Some(Arc::new(Simulator::new(&url, "unused")?));
    state.r2 = Some(Arc::new(crate::r2::R2Client::with_config(
        crate::r2::R2Config {
            endpoint: url.clone(),
            host: url[7..].into(),
            access_key_id: "test".into(),
            secret_access_key: "test".into(),
            replays_bucket: "replays".into(),
            runs_bucket: String::new(),
            shares_bucket: String::new(),
            data_bucket: String::new(),
            shares_public_url: String::new(),
            data_public_url: String::new(),
        },
    )));
    let router = super::super::public_router()
        .merge(super::super::protected_router())
        .with_state(state.clone());
    const ENDPOINT: &str = "/cm/42/win-rates";

    let id = sqlx::query_scalar::<_, Uuid>(
        "INSERT INTO races(account_id, recording_key, visibility, sharing_decided)
         VALUES('42', 'private', 'private', TRUE) RETURNING replay_id",
    )
    .fetch_one(db)
    .await?;
    let path = format!("{ENDPOINT}/replays/{id}");
    let slot = json!({"cm_id":5,"round_no":2,"race_num":1});
    let denied = send(
        router.clone(),
        "POST",
        &path,
        session_of(viewer),
        Some(slot.clone()),
    )
    .await;
    assert_eq!(denied.status, StatusCode::FORBIDDEN);
    let mismatched = send(
        router.clone(),
        "POST",
        &path,
        session_of(owner),
        Some(json!({"cm_id":6,"round_no":2,"race_num":1})),
    )
    .await;
    assert_eq!(mismatched.status, StatusCode::BAD_REQUEST);
    assert_eq!(count.load(Ordering::Relaxed), 0);
    let mut report = Value::Null;
    for _ in 0..2 {
        let accepted = send(
            router.clone(),
            "POST",
            &path,
            session_of(owner),
            Some(slot.clone()),
        )
        .await;
        assert_eq!(accepted.status, StatusCode::OK, "{}", accepted.body);
        if report.is_null() {
            report = accepted.body;
            assert_eq!(report["replay_id"], json!(id));
            assert_eq!(report["replay_available"], true);
            assert_eq!(report["race_details_visible"], true);
            assert_eq!(report["team_wins"], 381);
            assert!(report["dealt_team_wins"].is_null());
            assert_eq!(report["can_draw_moods"], true);
            assert_eq!(report["runs"], 1000);
            assert_eq!(report["won"], true);
            assert_eq!(report["runners"][3]["rank"], 1);
            assert_eq!(report["runners"][3]["is_self"], true);
            assert_eq!(report["runners"][8]["rank"], 3);
            assert!(report["runners"][0]["rank"].is_null());
        } else {
            assert_eq!(accepted.body, report);
        }
    }

    let mut duplicate = slot;
    duplicate["race_num"] = json!(2);
    let conflict = send(
        router.clone(),
        "POST",
        &path,
        session_of(owner),
        Some(duplicate),
    )
    .await;
    assert_eq!(conflict.status, StatusCode::CONFLICT);
    assert_eq!(count.load(Ordering::Relaxed), 2);

    let draw_path = format!("{ENDPOINT}/5/2/1/mood-draws");
    let denied = send(router.clone(), "POST", &draw_path, session_of(viewer), None).await;
    assert_eq!(denied.status, StatusCode::FORBIDDEN);
    let unavailable = send(
        router.clone(),
        "POST",
        "/cm/42/win-rates/5/2/2/mood-draws",
        session_of(owner),
        None,
    )
    .await;
    assert_eq!(unavailable.status, StatusCode::NOT_FOUND);
    assert_eq!(count.load(Ordering::Relaxed), 2);

    let upgraded = send(router.clone(), "POST", &draw_path, session_of(owner), None).await;
    assert_eq!(upgraded.status, StatusCode::OK, "{}", upgraded.body);
    report["dealt_team_wins"] = json!(600);
    report["can_draw_moods"] = json!(false);
    assert_eq!(upgraded.body, report);
    let repeated = send(router.clone(), "POST", &draw_path, session_of(owner), None).await;
    assert_eq!(repeated.body, report);
    assert_eq!(count.load(Ordering::Relaxed), 3);

    let mut race = lobby();
    race["race_num"] = json!(2);
    race["randomSeed"] = json!(4294967279_u32);
    race["runners"][0]["speed"] = json!(1150);
    race["runners"][0]["trainer_name"] = json!("private");
    let source = json!({"races":[race]});
    sqlx::query(
        "INSERT INTO trainer_cm_results(account_id,cm_id,round_no,team_json) VALUES ('42',5,2,$1)",
    )
    .bind(source)
    .execute(db)
    .await?;
    sqlx::query(
        "INSERT INTO races(account_id, recording_key, visibility, sharing_decided)
         VALUES('42', 'automatic', 'private', TRUE)",
    )
    .execute(db)
    .await?;
    let worker = tokio::spawn(process_cm_uploads(state.clone()));
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let results = outcomes(db, "42", None, owner).await.unwrap();
            if results.len() == 3 && results.iter().all(|row| row.dealt_team_wins == Some(600)) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(40)).await;
        }
    })
    .await?;
    worker.abort();
    assert_eq!(count.load(Ordering::Relaxed), 7);

    let public = send(router.clone(), "GET", ENDPOINT, session_of(viewer), None).await;
    let public_rows = public.body.as_array().unwrap();
    assert_eq!(public_rows.len(), 3);
    for (idx, expected_race) in [1, 2, 3].into_iter().enumerate() {
        assert_eq!(public_rows[idx]["race_num"], expected_race);
        assert_eq!(public_rows[idx]["race_details_visible"], false);
        assert_eq!(public_rows[idx]["replay_available"], false);
        assert!(public_rows[idx].get("replay_id").is_none());
        assert_eq!(public_rows[idx]["dealt_team_wins"], 600);
        assert_eq!(public_rows[idx]["can_draw_moods"], false);
        assert!(public_rows[idx].get("moods").is_none());
        assert_eq!(public_rows[idx]["runners"], json!([]));
    }
    let private = send(router.clone(), "GET", ENDPOINT, session_of(owner), None).await;
    assert_eq!(private.body[0], report);
    let owner_rows = outcomes(db, "42", Some(5), owner).await?;
    assert_eq!(owner_rows.len(), 3);
    assert!(owner_rows.iter().all(|row| row.race_details_visible));
    assert!(!owner_rows[2].won);
    assert!(!owner_rows[2].replay_available);
    assert!(owner_rows[1].replay_available);
    let playback = format!("{ENDPOINT}/5/2/1/replay");
    let unauthenticated = send(router.clone(), "GET", &playback, None, None).await;
    assert_eq!(unauthenticated.status, StatusCode::UNAUTHORIZED);
    let unlinked = insert_user(db, "No Companion").await?;
    let non_member = send(router.clone(), "GET", &playback, session_of(unlinked), None).await;
    assert_eq!(non_member.status, StatusCode::FORBIDDEN);
    let denied = send(router.clone(), "GET", &playback, session_of(viewer), None).await;
    assert_eq!(denied.status, StatusCode::NOT_FOUND);
    let unseeded = send(
        router.clone(),
        "GET",
        &format!("{ENDPOINT}/5/2/3/replay"),
        session_of(owner),
        None,
    )
    .await;
    assert_eq!(unseeded.status, StatusCode::NOT_FOUND);

    for (race, seed) in [(1, 0), (2, -17)] {
        let path = format!("{ENDPOINT}/5/2/{race}/replay");
        let view = send(router.clone(), "GET", &path, session_of(owner), None).await;
        assert_eq!(view.status, StatusCode::OK, "{}", view.body);
        assert_eq!(view.body["resimulation"]["seed"], seed);
        assert_eq!(view.body["capture"]["random_seed"], seed);
        assert_eq!(
            view.body["capture"]["race_horse_data_array"]
                .as_array()
                .unwrap()
                .len(),
            9
        );
        assert_eq!(
            view.body["capture"]["player_team_member_array"]
                .as_array()
                .unwrap()
                .len(),
            3
        );
        assert!(!view.body.to_string().contains("viewer_id"));
    }
    let inputs = sqlx::query_scalar::<_, String>(
        "SELECT replay_input::text FROM trainer_cm_win_rates WHERE replay_id=$1",
    )
    .bind(id)
    .fetch_one(db)
    .await?;
    for excluded in [
        "synthetic-trace",
        "private",
        "trainer_name",
        "viewer_id",
        "race_scenario",
        "finish_order",
    ] {
        assert!(!inputs.contains(excluded));
    }

    sqlx::query("UPDATE races SET visibility='public' WHERE replay_id=$1")
        .bind(id)
        .execute(db)
        .await?;
    let shared_view = send(router.clone(), "GET", ENDPOINT, session_of(viewer), None).await;
    assert_eq!(shared_view.body[0]["race_details_visible"], true);
    assert_eq!(shared_view.body[0]["replay_available"], true);
    assert_eq!(shared_view.body[0]["runners"].as_array().unwrap().len(), 9);
    assert_eq!(shared_view.body[1]["race_details_visible"], false);
    assert_eq!(shared_view.body[1]["runners"], json!([]));
    assert_eq!(
        send(router.clone(), "GET", &playback, session_of(viewer), None)
            .await
            .status,
        StatusCode::OK
    );
    sqlx::query("UPDATE races SET redact_trainer=true WHERE replay_id=$1")
        .bind(id)
        .execute(db)
        .await?;
    let redacted_view = send(router.clone(), "GET", ENDPOINT, session_of(viewer), None).await;
    assert_eq!(redacted_view.body[0]["race_details_visible"], false);
    assert_eq!(redacted_view.body[0]["replay_available"], false);
    assert_eq!(redacted_view.body[0]["runners"], json!([]));
    assert_eq!(
        send(router.clone(), "GET", &playback, session_of(viewer), None)
            .await
            .status,
        StatusCode::NOT_FOUND
    );
    assert_eq!(owner_rows[2].race_num, 3);
    assert!(outcomes(db, "42", Some(10), owner).await?.is_empty());
    sqlx::query("DELETE FROM races WHERE replay_id=$1")
        .bind(id)
        .execute(db)
        .await?;
    assert_eq!(outcomes(db, "42", None, owner).await?.len(), 2);
    assert_eq!(
        send(router.clone(), "GET", &playback, session_of(owner), None)
            .await
            .status,
        StatusCode::NOT_FOUND
    );

    // Qualifiers without a saved seed can still use their original upload or replay.
    sqlx::query("UPDATE trainer_cm_win_rates SET dealt_team_wins=NULL, replay_input=NULL WHERE account_id='42'").execute(db).await?;
    let owner_rows = outcomes(db, "42", None, owner).await?;
    assert!(owner_rows.iter().all(|row| row.can_draw_moods));
    let public_rows = outcomes(db, "42", None, viewer).await?;
    assert!(!public_rows[0].can_draw_moods);
    for race in [2, 3] {
        let path = format!("{ENDPOINT}/5/2/{race}/mood-draws");
        let draw = send(router.clone(), "POST", &path, session_of(owner), None).await;
        assert_eq!(draw.status, StatusCode::OK, "{}", draw.body);
        assert_eq!(draw.body["team_wins"], 381);
        assert_eq!(draw.body["dealt_team_wins"], 600);
    }
    assert_eq!(count.load(Ordering::Relaxed), 9);

    let mut final_race = lobby();
    final_race["round_no"] = json!(3);
    sqlx::query(
        "INSERT INTO trainer_cm_results(account_id,cm_id,round_no,team_json) VALUES ('42',5,3,$1)",
    )
    .bind(json!({"races":[final_race]}))
    .execute(db)
    .await?;
    let slot = ReplaySlot {
        cm_id: 5,
        round_no: 3,
        race_num: 1,
    };
    let final_lobby = stored::Lobby::from_recording(db, "42".to_owned(), owner, slot).await?;
    assert_eq!(
        calculate(&state, final_lobby).await?.status(),
        StatusCode::OK
    );
    let final_row = send(
        router.clone(),
        "POST",
        "/cm/42/win-rates/5/3/1/mood-draws",
        session_of(owner),
        None,
    )
    .await;
    assert_eq!(final_row.body["dealt_team_wins"], 381);
    assert_eq!(final_row.body["can_draw_moods"], false);
    assert_eq!(count.load(Ordering::Relaxed), 10);

    exercise_forecast(&router, &state, owner, viewer).await?;
    assert_eq!(count.load(Ordering::Relaxed), 11);

    sqlx::query("INSERT INTO user_privacy_settings (account_id,hidden_sections) VALUES ('42','{cm_results}')").execute(db).await?;
    let hidden = send(router.clone(), "GET", ENDPOINT, session_of(viewer), None).await;
    assert_eq!(hidden.status, StatusCode::FORBIDDEN);
    sqlx::query("DELETE FROM linked_accounts WHERE user_id=$1")
        .bind(owner)
        .execute(db)
        .await?;
    assert!(outcomes(db, "42", None, owner).await?.is_empty());
    server.abort();
    Ok(())
}

async fn exercise_forecast(
    router: &Router,
    state: &AppState,
    owner: Uuid,
    viewer: Uuid,
) -> anyhow::Result<()> {
    const PATH: &str = "/cm/42/win-rates/forecast";
    let mut lineup = forecast_lineup();
    lineup["race_num"] = json!(4);
    let request = |user, body| send(router.clone(), "POST", PATH, session_of(user), Some(body));

    let denied = request(viewer, lineup.clone()).await;
    assert_eq!(denied.status, StatusCode::FORBIDDEN);

    let mut mixed = lineup.clone();
    mixed["own_gates"] = json!([1, 4, 8]);
    let invalid = request(owner, mixed).await;
    assert_eq!(invalid.status, StatusCode::BAD_REQUEST);

    let guard = &state.simulator.as_ref().unwrap().guard;
    let active = Operation::WinRate.reserve(guard, owner).unwrap();
    let busy = request(owner, lineup.clone()).await;
    assert_eq!(busy.status, StatusCode::TOO_MANY_REQUESTS);
    drop(active);

    let forecast = request(owner, lineup).await;
    assert_eq!(forecast.status, StatusCode::OK, "{}", forecast.body);
    assert_eq!(
        forecast.body,
        json!({
            "cm_id": 5, "round_no": 2, "race_num": 4, "team_wins": 381, "runs": 1000
        })
    );

    let persisted: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM trainer_cm_win_rates WHERE account_id='42' AND race_num=4)",
    )
    .fetch_one(&state.db)
    .await?;
    assert!(!persisted);

    Ok(())
}

#[tokio::test]
#[ignore = "uses a local simulator with course 10101 on CM_TEST_SIMULATOR_PORT"]
async fn synthetic_field_replays_and_estimates_on_local_engine() -> anyhow::Result<()> {
    let port = std::env::var("CM_TEST_SIMULATOR_PORT")?.parse::<u16>()?;
    let simulator = Simulator::new(&format!("http://127.0.0.1:{port}"), "unused")?;
    let mut upload: Upload = serde_json::from_value(lobby())?;
    upload.lineup.course = 10101;
    upload.recorded_seed = Some(-17);
    let field = upload.prepare().unwrap();
    let wins = captured_wins(&simulator, &field).await?;
    assert!((0..=1000).contains(&wins));

    let wins = moods::dealt_wins(&simulator, field).await?;
    assert!((0..=1000).contains(&wins));

    let request = upload.replay_request().unwrap();
    let detailed: Value = run_engine(&simulator, "/sim/race", &request).await.unwrap();
    assert_eq!(detailed["seed"], -17);
    assert!(!detailed["replay"]["data"].as_str().unwrap().is_empty());
    Ok(())
}

#[test]
fn full_meeting_can_replay_while_the_same_trainers_backfill_is_running() {
    let guard = SimulatorGuard::new(8);
    let trainer = Uuid::new_v4();
    let _worker = Operation::WinRate.reserve(&guard, trainer).unwrap();

    for _ in 0..81 {
        let _playback = Operation::Replay.reserve(&guard, trainer).unwrap();
        assert!(matches!(
            Operation::Replay.reserve(&guard, trainer),
            Err(Refused::Running)
        ));
    }
}

#[test]
fn single_race_budget_scales_with_the_servers_limit() {
    let guard = SimulatorGuard::new(1);
    let trainer = Uuid::new_v4();
    for _ in 0..12 {
        let _playback = Operation::Replay.reserve(&guard, trainer).unwrap();
    }
    assert!(matches!(
        Operation::Replay.reserve(&guard, trainer),
        Err(Refused::TooMany { .. })
    ));
    assert!(Operation::Replay.reserve(&guard, Uuid::new_v4()).is_ok());
}

#[test]
fn single_replays_do_not_spend_the_monte_carlo_budget() {
    let guard = SimulatorGuard::new(8);
    let trainer = Uuid::new_v4();
    for _ in 0..40 {
        let _estimate = Operation::WinRate.reserve(&guard, trainer).unwrap();
        let _playback = Operation::Replay.reserve(&guard, trainer).unwrap();
    }
    assert!(matches!(
        Operation::WinRate.reserve(&guard, trainer),
        Err(Refused::TooMany { .. })
    ));
    assert!(Operation::Replay.reserve(&guard, trainer).is_ok());
}
