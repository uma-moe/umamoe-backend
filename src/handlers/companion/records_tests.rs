use super::{protected_router, public_router};
use crate::handlers::test_support::{send, session_of, state_with, DATABASE_URL_VARIABLE};
use axum::{http::StatusCode, Router};
use sqlx::postgres::PgPoolOptions;
use uuid::Uuid;

async fn fixture() -> anyhow::Result<(Router, Uuid)> {
    let (app, user, _) = records_db().await?;
    Ok((app, user))
}

async fn records_db() -> anyhow::Result<(Router, Uuid, sqlx::PgPool)> {
    let url = std::env::var(DATABASE_URL_VARIABLE)?;
    let parsed = url::Url::parse(&url)?;
    anyhow::ensure!(matches!(
        parsed.host_str(),
        Some("localhost" | "127.0.0.1" | "[::1]")
    ));
    let db = PgPoolOptions::new()
        .max_connections(1)
        .connect(&url)
        .await?;
    sqlx::raw_sql(r#"
        CREATE TEMP TABLE community_stat_snapshots(name text PRIMARY KEY, refreshed_at timestamptz, payload jsonb);
        CREATE TEMP TABLE companion_sessions(user_id uuid,scopes text[],last_used_at timestamptz,revoked_at timestamptz);
        CREATE TEMP TABLE linked_accounts(account_id text,user_id uuid,verification_status text);
        CREATE TEMP TABLE trainer(account_id text,name text);
        CREATE TEMP TABLE companion_sync_prefs(account_id text,allow_anon_aggregates boolean);
        CREATE TEMP TABLE user_privacy_settings(account_id text,profile_hidden boolean,hidden_sections text[]);
        CREATE TEMP TABLE trainer_achievements(account_id text,kind text,item_id int);
        CREATE TEMP TABLE trainer_trainees(account_id text,region varchar,card_id int);
        CREATE TEMP TABLE trainer_support_roster(account_id text,region varchar,support_card_id int);
        CREATE TEMP TABLE trainer_gacha_pulls(account_id text,banner_id int,gacha_type text,rarity int);
        CREATE TEMP TABLE training_runs(account_id text, rank_score bigint,card_id int,scenario_id int,share_id text,
          redact_trainer boolean,has_turn_log boolean,share_scope text,visibility text,status text,region varchar,
          run_mode text,completed_at timestamptz,run_id uuid DEFAULT gen_random_uuid(),sparks jsonb);
        INSERT INTO trainer SELECT n::text,'Player '||n FROM generate_series(1,14) n;
        INSERT INTO companion_sync_prefs VALUES ('14',false);
        INSERT INTO user_privacy_settings VALUES ('13',true,'{}'),('12',false,'{achievements}'),('11',false,'{leaderboards}');
        INSERT INTO trainer_achievements SELECT account_id,'title',1 FROM trainer;
        INSERT INTO trainer_achievements VALUES ('2','trophy',22),('1','title',2);
        ALTER TABLE trainer_achievements ADD COLUMN meta_json jsonb NOT NULL DEFAULT '{}';
        INSERT INTO trainer_achievements SELECT account_id,'achievement',301000,
          jsonb_build_object('category','mission','completed',account_id<>'2','progress',1) FROM trainer;
        INSERT INTO trainer_trainees SELECT account_id,'global',30 FROM trainer;
        INSERT INTO trainer_trainees VALUES ('1','jp',44);
        INSERT INTO trainer_support_roster SELECT account_id,'jp',10 FROM trainer;
        INSERT INTO trainer_gacha_pulls SELECT account_id,10,'character',CASE WHEN account_id='1' THEN 3 WHEN account_id IN ('2','13','14') THEN 2 ELSE 1 END FROM trainer;
        ALTER TABLE trainer_gacha_pulls
          ADD COLUMN pulled_at timestamptz NOT NULL DEFAULT '2026-03-01 01:00+00',
          ADD COLUMN is_free boolean NOT NULL DEFAULT FALSE;
        UPDATE trainer_gacha_pulls SET is_free = true WHERE account_id IN ('1','13','14');
        INSERT INTO trainer_gacha_pulls
          SELECT account_id,10,'character',1,'2026-02-28 23:59+00',false
          FROM trainer CROSS JOIN generate_series(1,2) WHERE account_id::int BETWEEN 2 AND 10;
        INSERT INTO trainer_gacha_pulls
          SELECT account_id,11,'support',1,'2026-03-01 00:01+00',true
          FROM trainer WHERE account_id::int BETWEEN 2 AND 11;
        INSERT INTO training_runs
        SELECT account_id,100+account_id::int,101101,1,'share'||account_id,account_id='3',true,'full_replay',
          CASE account_id WHEN '5' THEN 'private' WHEN '6' THEN 'unlisted' ELSE 'public' END,
          'completed','global','manual',NOW(),gen_random_uuid(),'{"blue_stars":3,"pink_stars":2}'::jsonb
        FROM trainer;
        INSERT INTO training_runs SELECT '1',99,101101,1,'second',false,false,'summary_only','public',
            'completed','global','manual',now(),gen_random_uuid(),'{}';
        ALTER TABLE training_runs ADD COLUMN turn_count int NOT NULL DEFAULT 72,
            ADD COLUMN final_stats jsonb NOT NULL DEFAULT '{"speed":1200}',
            ADD COLUMN deck jsonb NOT NULL DEFAULT '[]';
        INSERT INTO training_runs (account_id,rank_score,card_id,scenario_id,share_id,redact_trainer,has_turn_log,share_scope,visibility,status,region,run_mode,completed_at)
          SELECT account_id,100+account_id::int,101101,1,'ind'||account_id,false,false,'summary_only','public','completed','global','independent',now() FROM trainer;
        UPDATE training_runs SET deck = '[30028,30001]' WHERE share_id = 'share1';
        INSERT INTO training_runs (account_id,rank_score,card_id,scenario_id,share_id,redact_trainer,has_turn_log,share_scope,visibility,status,region,run_mode,completed_at)
        SELECT '1', 90,101101,1,ref,false,true,scope,vis,'completed','global','manual',now()
        FROM (VALUES ('alternative','full_replay','public'),('restricted','full_replay','private'),('summary','summary_only','public')) AS a(ref,scope,vis);
    "#).execute(&db).await?;
    let rewards = include_str!("../../../migrations/20261215000000_play_rewards.sql")
        .replace("CREATE TABLE ", "CREATE TEMP TABLE ");
    sqlx::raw_sql(&rewards).execute(&db).await?;
    sqlx::raw_sql(
        r#"INSERT INTO trainer_play_rewards VALUES
        ('1','global','finish','career_finish',now(),72,'[{"59":2500}]'),
        ('1','global','duplicate','career_finish',now(),72,'[{"59":2500}]'),
        ('1','global','match','team_trials',now(),null,'[{"98":150}]'),
        ('1','global','match','team_trials',now(),null,'[{"98":150}]'),
        ('1','jp','finish','career_finish',now(),72,'[{"59":100}]'),
        ('2','global','finish','career_finish',now(),72,'[{"59":999}]')
        ON CONFLICT DO NOTHING"#,
    )
    .execute(&db)
    .await?;
    sqlx::raw_sql(include_str!("fixtures/community_snapshots.sql"))
        .execute(&db)
        .await?;
    let user = Uuid::new_v4();
    sqlx::query("INSERT INTO linked_accounts VALUES ('1',$1,'verified'),('3',$1,'verified'),('2',$1,'pending')")
        .bind(user).execute(&db).await?;
    sqlx::query(
        "INSERT INTO companion_sessions VALUES ($1, ARRAY['companion:ingest'], NOW(), NULL)",
    )
    .bind(user)
    .execute(&db)
    .await?;
    let app = public_router()
        .merge(protected_router())
        .with_state(state_with(db.clone()));
    Ok((app, user, db))
}

#[tokio::test]
#[ignore = "uses temporary tables in a local PostgreSQL database"]
async fn public_boards_keep_unclaimed_rows_anonymous_and_respect_opt_outs() -> anyhow::Result<()> {
    let (app, user) = fixture().await?;
    let awards = send(
        app.clone(),
        "GET",
        "/rankings?board=awards",
        session_of(user),
        None,
    )
    .await;
    assert_eq!(awards.status, StatusCode::OK, "{}", awards.body);
    let rows = awards.body.as_array().unwrap();
    assert_eq!(rows.len(), 10);
    assert_eq!(rows[0]["name"], "Player 1");
    assert_eq!(rows[1]["position"], 1);
    assert!(rows[1]["name"].is_null() && rows[1]["account_id"].is_null());

    let runs = send(
        app,
        "GET",
        "/rankings?board=runs&scenario=1",
        session_of(user),
        None,
    )
    .await;
    assert_eq!(runs.status, StatusCode::OK, "{}", runs.body);
    let entries = runs.body.as_array().unwrap();
    assert_eq!(entries.len(), 9);
    assert_eq!(entries.last().unwrap()["share_id"], "share1");
    assert!(entries
        .iter()
        .all(|r| r["score"] != 105 && r["score"] != 106 && r["score"] != 99));
    assert!(entries
        .iter()
        .filter(|r| r["score"] != 101)
        .all(|r| r["name"].is_null() && r["share_id"].is_null() && r["account_id"].is_null()));
    Ok(())
}

#[tokio::test]
#[ignore = "uses temporary tables in a local PostgreSQL database"]
async fn population_and_luck_match_personal_groups_without_narrowing_pool_totals(
) -> anyhow::Result<()> {
    let (app, user) = fixture().await?;
    for (kind, trainers) in [("title", 11), ("trainee", 12), ("support&region=jp", 12)] {
        let reply = send(
            app.clone(),
            "GET",
            &format!("/population?kind={kind}"),
            session_of(user),
            None,
        )
        .await;
        assert_eq!(reply.status, StatusCode::OK, "{}", reply.body);
        assert_eq!(reply.body["trainers"], trainers);
    }
    let small = send(
        app.clone(),
        "GET",
        "/population?kind=trainee&region=jp",
        session_of(user),
        None,
    )
    .await;
    assert_eq!(small.body, serde_json::json!({"trainers":null,"owners":{}}));
    let denied = send(
        app.clone(),
        "GET",
        "/luck/2?kind=pulls",
        session_of(user),
        None,
    )
    .await;
    assert_eq!(denied.status, StatusCode::FORBIDDEN);
    for kind in ["training", "pulls"] {
        let reply = send(
            app.clone(),
            "GET",
            &format!("/luck/1?kind={kind}"),
            session_of(user),
            None,
        )
        .await;
        assert_eq!(reply.status, StatusCode::OK, "{}", reply.body);
        assert_eq!(reply.body["community"][0]["trainers"], 12);
        assert_eq!(reply.body["personal"][0]["hits"], 1);
        assert_eq!(reply.body["personal"][0]["attempts"], 1);
        if kind == "pulls" {
            assert_eq!(reply.body["community"][0]["attempts"], 30);
            assert_eq!(reply.body["community"][0]["second_hits"], 1);
            assert_eq!(reply.body["personal"][0]["second_hits"], 0);
            let totals = &reply.body["community_totals"];
            assert_eq!(totals["all"]["odds"]["average"], 1.075);
            let recent = &reply.body["last_30_days"];
            assert_eq!(recent["community_totals"]["all"]["attempts"], 20);
            assert_eq!(recent["community"][0]["odds"]["high"], 0.0);
            assert_eq!(recent["community"][0]["group_id"], 10);
            assert!(recent["community"][1].is_null());
            assert_eq!(totals["character"]["second_hits"], 1);
            assert_eq!(totals["character"]["hits"], 1);
            assert_eq!(totals["support"]["attempts"], 10);
            assert_eq!(reply.body["community"].as_array().unwrap().len(), 1);
        } else {
            assert!(reply.body["community"][0].get("second_hits").is_none());
            assert!(reply.body.get("community_totals").is_none());
        }
    }
    Ok(())
}

#[tokio::test]
#[ignore = "uses temporary tables in a local PostgreSQL database"]
async fn comparison_lists_only_publishable_logs_but_keeps_all_of_the_owners_logs(
) -> anyhow::Result<()> {
    let (app, user) = fixture().await?;
    let listing = send(
        app.clone(),
        "GET",
        "/training-logs?region=global&trainer=pLaYer&scenario=1&card=101101&best=true",
        session_of(user),
        None,
    )
    .await;
    assert_eq!(listing.status, StatusCode::OK, "{}", listing.body);
    let entries = listing.body.as_array().unwrap();
    assert_eq!(entries.len(), 2);
    assert_eq!(entries[0]["reference"], "share1");
    assert_eq!(entries[1]["reference"], "alternative");
    assert!(entries[0].get("run_id").is_none());
    assert_eq!(entries[0]["final_stats"]["speed"], 1200);

    let support = send(
        app.clone(),
        "GET",
        "/training-logs?support=30028",
        session_of(user),
        None,
    )
    .await;

    assert_eq!(support.status, StatusCode::OK);
    assert_eq!(support.body.as_array().unwrap().len(), 1);
    assert_eq!(support.body[0]["deck"][0], 30028);

    let other_region = send(
        app.clone(),
        "GET",
        "/training-logs?region=jp",
        session_of(user),
        None,
    )
    .await;
    assert_eq!(other_region.body, serde_json::json!([]));
    let denied = send(
        app.clone(),
        "GET",
        "/training-logs/2",
        session_of(user),
        None,
    )
    .await;
    assert_eq!(denied.status, StatusCode::FORBIDDEN);
    let owned = send(app, "GET", "/training-logs/1", session_of(user), None).await;
    assert_eq!(owned.status, StatusCode::OK);
    let owned = owned.body.as_array().unwrap();
    assert_eq!(owned.len(), 4);
    assert!(owned.iter().all(|row| row["reference"]
        .as_str()
        .is_some_and(|id| Uuid::parse_str(id).is_ok())));
    Ok(())
}

#[tokio::test]
#[ignore = "uses temporary tables in a local PostgreSQL database"]
async fn analytics_counts_distinct_trainers_and_separates_modes_and_mission_progress(
) -> anyhow::Result<()> {
    let (app, user) = fixture().await?;
    let missions = send(
        app.clone(),
        "GET",
        "/population?kind=mission",
        session_of(user),
        None,
    )
    .await;
    assert_eq!(
        missions.body,
        serde_json::json!({"trainers":11,"owners":{"301000":10}})
    );
    let small = send(
        app.clone(),
        "GET",
        "/training-benchmarks",
        session_of(user),
        None,
    )
    .await;
    assert_eq!(small.body, serde_json::json!([]));
    let reply = send(
        app,
        "GET",
        "/training-benchmarks?independent=true",
        session_of(user),
        None,
    )
    .await;
    assert_eq!(reply.status, StatusCode::OK, "{}", reply.body);
    assert_eq!(reply.body[0]["trainers"], 11);
    assert_eq!(reply.body[0]["scores"][2], 106);
    assert_eq!(reply.body[0]["stat_samples"], 0);
    assert_eq!(reply.body[1]["card_id"], 101101);
    Ok(())
}

#[tokio::test]
#[ignore = "uses temporary tables in a local PostgreSQL database"]
async fn rewards_require_a_verified_owner_and_deduplicate_by_capture_and_veteran(
) -> anyhow::Result<()> {
    let (app, user) = fixture().await?;
    let denied = send(
        app.clone(),
        "GET",
        "/play-rewards/2",
        session_of(user),
        None,
    )
    .await;
    assert_eq!(denied.status, StatusCode::FORBIDDEN);

    let all = send(
        app.clone(),
        "GET",
        "/play-rewards/1",
        session_of(user),
        None,
    )
    .await;
    assert_eq!(all.status, StatusCode::OK, "{}", all.body);
    let records = all
        .body
        .as_array()
        .ok_or_else(|| anyhow::anyhow!("expected results"))?;
    assert_eq!(records.len(), 2);
    assert!(records
        .iter()
        .all(|r| r["region"] == "global" && r.get("capture_id").is_none()));

    let finish = send(
        app,
        "GET",
        "/play-rewards/1?trained_chara_id=72&region=jp",
        session_of(user),
        None,
    )
    .await;
    assert_eq!(finish.status, StatusCode::OK, "{}", finish.body);
    assert_eq!(finish.body[0]["results"], serde_json::json!([{"59":100}]));
    Ok(())
}

#[tokio::test]
#[ignore = "uses temporary tables in a local PostgreSQL database"]
async fn records_need_a_signed_in_viewer_and_one_used_active_ingest_session() -> anyhow::Result<()>
{
    let (app, viewer) = fixture().await?;
    for path in [
        "/training-logs",
        "/rankings?board=awards",
        "/population?kind=mission",
        "/training-benchmarks",
        "/play-rewards/1",
        "/training-history/1?ids=bad",
        "/shares/runs/sample",
        "/cm/1",
        "/loh/1",
        "/achievements/1",
        "/events/1",
    ] {
        let anon = send(app.clone(), "GET", path, None, None).await;
        assert_eq!(anon.status, StatusCode::UNAUTHORIZED, "{path}");
        let other = send(app.clone(), "GET", path, session_of(Uuid::new_v4()), None).await;
        assert_eq!(other.status, StatusCode::FORBIDDEN, "{path}");
    }

    let url = std::env::var(DATABASE_URL_VARIABLE)?;
    let db = PgPoolOptions::new()
        .max_connections(1)
        .connect(&url)
        .await?;
    sqlx::query("CREATE TEMP TABLE companion_sessions (user_id uuid, scopes text[], last_used_at timestamptz, revoked_at timestamptz)").execute(&db).await?;
    sqlx::query(
        "INSERT INTO companion_sessions VALUES ($1,ARRAY['companion:ingest'],NULL,NULL),
      ($1,ARRAY['companion:ingest'],NOW(),NOW()),($1,ARRAY['companion:prefs'],NOW(),NULL)",
    )
    .bind(viewer)
    .execute(&db)
    .await?;
    assert!(!super::has_records_access(&db, viewer).await?);
    sqlx::query("UPDATE companion_sessions SET last_used_at=NOW() WHERE last_used_at IS NULL")
        .execute(&db)
        .await?;
    assert!(super::has_records_access(&db, viewer).await?);
    sqlx::query("UPDATE companion_sessions SET revoked_at=NOW()")
        .execute(&db)
        .await?;
    assert!(!super::has_records_access(&db, viewer).await?);
    Ok(())
}

#[tokio::test]
#[ignore = "uses temporary tables in a local PostgreSQL database"]
async fn community_pull_months_require_records_access() -> anyhow::Result<()> {
    let (app, user) = fixture().await?;
    let path = "/scout-activity";
    let denied = send(app.clone(), "GET", path, session_of(Uuid::new_v4()), None).await;
    assert_eq!(denied.status, StatusCode::FORBIDDEN);

    let response = send(app, "GET", path, session_of(user), None).await;
    assert_eq!(response.status, StatusCode::OK, "{}", response.body);
    assert_eq!(
        response.body,
        serde_json::json!([
            {"month":"2026-03","banner_id":10,"gacha_type":"character","pulls":12,"free_pulls":1,"trainers":12},
            {"month":"2026-03","banner_id":11,"gacha_type":"support","pulls":10,"free_pulls":10,"trainers":10}
        ])
    );
    Ok(())
}

#[tokio::test]
#[ignore = "uses temporary tables in a local PostgreSQL database"]
async fn missing_or_expired_snapshots_never_trigger_a_community_scan() -> anyhow::Result<()> {
    let (app, user, db) = records_db().await?;
    sqlx::raw_sql(
        "UPDATE community_stat_snapshots SET refreshed_at = now() - interval '16 minutes';
         DELETE FROM community_stat_snapshots WHERE name = 'activity-v1';",
    )
    .execute(&db)
    .await?;

    for path in [
        "/luck/1?kind=pulls",
        "/luck/1?kind=training",
        "/scout-activity",
    ] {
        let response = send(app.clone(), "GET", path, session_of(user), None).await;
        assert_eq!(response.status, StatusCode::SERVICE_UNAVAILABLE, "{path}");
    }

    Ok(())
}
