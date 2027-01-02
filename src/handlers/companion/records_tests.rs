mod bot_verification;
mod profile_records;
mod run_sharing;
mod sharing_defaults;

use super::{protected_router, public_router};
use crate::handlers::test_support::{send, session_of, state_with, DATABASE_URL_VARIABLE};
use axum::{http::StatusCode, Router};
use sqlx::postgres::PgPoolOptions;
use uuid::Uuid;

async fn expire_snapshots(db: &sqlx::PgPool) -> anyhow::Result<()> {
    sqlx::query(
        "UPDATE community_stat_snapshots SET refreshed_at = now() -
         CASE WHEN name = 'log-scores-v1' THEN interval '48 hours 1 minute'
              ELSE interval '6 hours 1 minute' END",
    )
    .execute(db)
    .await?;
    super::community_stats::clear_test_snapshots();
    Ok(())
}

async fn fixture() -> anyhow::Result<(Router, Uuid)> {
    let (app, user, _) = records_db().await?;
    Ok((app, user))
}

async fn run_id_for_share(db: &sqlx::PgPool, share_id: &str) -> anyhow::Result<String> {
    let id: Uuid = sqlx::query_scalar("SELECT run_id FROM careers WHERE share_id = $1")
        .bind(share_id)
        .fetch_one(db)
        .await?;
    Ok(id.to_string())
}

async fn records_db() -> anyhow::Result<(Router, Uuid, sqlx::PgPool)> {
    crate::cache::invalidate_prefix("filtered:");
    super::community_stats::clear_test_snapshots();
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
        CREATE TEMP TABLE careers(
          account_id text,
          rank_score int,
          card_id int,
          scenario_id int,
          share_id text,
          redact_trainer boolean NOT NULL DEFAULT false,
          has_turn_log boolean NOT NULL DEFAULT false,
          share_scope text NOT NULL DEFAULT 'summary_only',
          visibility text NOT NULL DEFAULT 'private',
          status text NOT NULL DEFAULT 'completed',
          region varchar NOT NULL DEFAULT 'global',
          run_mode text NOT NULL DEFAULT 'manual',
          completed_at timestamptz,
          run_id uuid DEFAULT gen_random_uuid(),
          blue_type varchar(16),
          blue_stars smallint,
          pink_type varchar(16),
          pink_stars smallint,
          green_stars smallint,
          white_count smallint,
          sparks_3star smallint,
          factor_ids int[],
          factor_levels smallint[],
          extra jsonb,
          auto_shared boolean NOT NULL DEFAULT false,
          sharing_decided boolean NOT NULL DEFAULT false,
          trained_chara_id bigint,
          last_turn smallint,
          luck_score double precision,
          started_at timestamptz,
          created_at timestamptz NOT NULL DEFAULT now(),
          updated_at timestamptz NOT NULL DEFAULT now(),
          turn_count smallint NOT NULL DEFAULT 72,
          speed smallint DEFAULT 1200,
          stamina smallint,
          power smallint,
          guts smallint,
          wit smallint,
          deck_card_ids int[] NOT NULL DEFAULT '{}',
          deck_limit_breaks smallint[],
          talent_level smallint,
          final_skill_ids int[],
          fans bigint,
          races_run smallint,
          unspent_sp int,
          historical_log_score smallint,
          historical_log_score_runs int,
          current_log_score smallint,
          log_score_locked_at timestamptz,
          signed boolean NOT NULL DEFAULT false,
          received_at timestamptz,
          log_verdict varchar(16),
          log_findings text[],
          bot_verification varchar(16) NOT NULL DEFAULT 'unseen',
          file_format smallint NOT NULL DEFAULT 0,
          file_month date,
          file_bytes int
        );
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
        INSERT INTO careers (
          account_id, rank_score, card_id, scenario_id, share_id, redact_trainer,
          has_turn_log, share_scope, visibility, status, region, run_mode,
          completed_at, blue_stars, pink_stars
        )
        SELECT account_id, 100+account_id::int, 101101, 1, 'share'||account_id, account_id='3',
          true, 'full_replay',
          CASE account_id WHEN '5' THEN 'private' WHEN '6' THEN 'unlisted' ELSE 'public' END,
          'completed', 'global', 'manual', NOW(), 3, 2
        FROM trainer;
        INSERT INTO careers (
          account_id, rank_score, card_id, scenario_id, share_id, redact_trainer,
          has_turn_log, share_scope, visibility, status, region, run_mode, completed_at
        )
        VALUES ('1', 99, 101101, 1, 'second', false, false, 'summary_only', 'public',
          'completed', 'global', 'manual', now());
        CREATE TEMP TABLE veteran_characters(
            account_id text, trained_chara_id bigint, card_id int, scenario_id int,
            rank_score bigint, skill_array jsonb, talent_level int, support_card_list jsonb NOT NULL DEFAULT '[]',
            PRIMARY KEY(account_id, trained_chara_id));
        INSERT INTO careers (account_id,rank_score,card_id,scenario_id,share_id,redact_trainer,has_turn_log,share_scope,visibility,status,region,run_mode,completed_at)
          SELECT account_id,100+account_id::int,101101,1,'ind'||account_id,false,false,'summary_only','public','completed','global','independent',now() FROM trainer;
        UPDATE careers SET deck_card_ids = ARRAY[30028,30001] WHERE share_id = 'share1';
        INSERT INTO careers (account_id,rank_score,card_id,scenario_id,share_id,redact_trainer,has_turn_log,share_scope,visibility,status,region,run_mode,completed_at)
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
async fn trainee_upgrades_are_private_and_scoped_to_the_requested_region() -> anyhow::Result<()> {
    let (app, user, db) = records_db().await?;

    sqlx::raw_sql(
        "ALTER TABLE trainer_trainees
         ADD COLUMN talent_level smallint NOT NULL DEFAULT 3,
         ADD COLUMN updated_at timestamptz NOT NULL DEFAULT now()",
    )
    .execute(&db)
    .await?;

    sqlx::raw_sql(include_str!(
        "../../../migrations/20261223000001_trainee_upgrades.sql"
    ))
    .execute(&db)
    .await?;

    sqlx::query(
        r#"UPDATE trainer_trainees SET rarity = 4, hint_levels = '[{"skill_id":200331,"level":2}]'
           WHERE account_id = '1' AND region = 'global'"#,
    )
    .execute(&db)
    .await?;

    let global = send(app.clone(), "GET", "/trainees/1", session_of(user), None).await;
    assert_eq!(global.status, StatusCode::OK, "{}", global.body);
    let entries = global.body.as_array().unwrap();
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0]["talent_level"], 3);
    assert_eq!(entries[0]["rarity"], 4);
    assert_eq!(
        entries[0]["hint_levels"],
        serde_json::json!([{"skill_id": 200331, "level": 2}])
    );

    let jp = send(
        app.clone(),
        "GET",
        "/trainees/1?region=jp",
        session_of(user),
        None,
    )
    .await;
    assert_eq!(jp.status, StatusCode::OK, "{}", jp.body);
    assert_eq!(jp.body[0]["card_id"], 44);
    assert!(jp.body[0]["rarity"].is_null());
    assert!(jp.body[0]["hint_levels"].is_null());

    let other = send(app, "GET", "/trainees/2", session_of(user), None).await;
    assert_eq!(other.status, StatusCode::FORBIDDEN);
    Ok(())
}

#[tokio::test]
#[ignore = "uses temporary tables in a local PostgreSQL database"]
async fn completionist_rankings_only_name_trainees_for_claimed_visible_trainers(
) -> anyhow::Result<()> {
    let (app, user, db) = records_db().await?;
    sqlx::raw_sql(include_str!(
        "../../../migrations/20261223000003_completionist_titles.sql"
    ))
    .execute(&db)
    .await?;

    sqlx::raw_sql(
        r#"
        INSERT INTO trainer_achievements (account_id, kind, item_id) VALUES
            ('1', 'title', 106405), ('1', 'title', 104605), ('1', 'trophy', 101505),
            ('2', 'title', 109705), ('3', 'title', 114405), ('4', 'title', 101405),
            ('5', 'title', 106404), ('6', 'title', 701005), ('7', 'achievement', 106405);
        INSERT INTO trainer_achievements (account_id, kind, item_id)
            SELECT account_id, 'title', 101505 FROM trainer WHERE account_id::int >= 11;
        "#,
    )
    .execute(&db)
    .await?;

    let response = send(
        app.clone(),
        "GET",
        "/rankings?board=completionists",
        session_of(user),
        None,
    )
    .await;

    assert_eq!(response.status, StatusCode::OK, "{}", response.body);
    let rows = response.body.as_array().unwrap();
    assert_eq!(rows.len(), 3);
    let winner = &rows[0];
    assert_eq!(winner["name"], "Player 1");
    assert_eq!(winner["position"], 1);
    assert_eq!(winner["total"], 3);
    assert_eq!(winner["score"], 2);
    assert_eq!(winner["titles"], 4);
    assert_eq!(winner["trophies"], 1);
    assert_eq!(
        winner["completionist_trainee_ids"],
        serde_json::json!([1023, 1068])
    );

    let anonymous = &rows[1];
    assert_eq!(anonymous["position"], 2);
    assert_eq!(anonymous["score"], 1);
    assert!(anonymous["account_id"].is_null() && anonymous["name"].is_null());
    assert!(anonymous.get("completionist_trainee_ids").is_none());

    let tied = &rows[2];
    assert_eq!(tied["position"], 2);
    assert_eq!(tied["completionist_trainee_ids"], serde_json::json!([1136]));

    let next = send(
        app,
        "GET",
        "/rankings?board=completionists&offset=2",
        session_of(user),
        None,
    )
    .await;
    assert_eq!(next.body, serde_json::json!([tied]));
    Ok(())
}

#[tokio::test]
#[ignore = "uses temporary tables in a local PostgreSQL database"]
async fn log_decks_match_the_capture_and_keep_companion_ids_intact() -> anyhow::Result<()> {
    let (app, user, db) = records_db().await?;
    sqlx::raw_sql(
        r#"
        UPDATE careers
        SET trained_chara_id = 71,
            deck_card_ids = ARRAY[30028,30001,30005],
            deck_limit_breaks = ARRAY[1,0,-1]::smallint[]
        WHERE share_id = 'share1';
        INSERT INTO veteran_characters VALUES ('1',71,101101,1,101,'[]',3,
            '[{"support_card_id":30028,"limit_break_count":4,"private":"secret"}]');
        "#,
    )
    .execute(&db)
    .await?;

    let verified = serde_json::json!({"support_card_id":30028,"limit_break_count":4});
    let captured = serde_json::json!({"support_card_id":30001,"limit_break_count":0});
    for path in [
        "/training-logs?support=30028",
        "/training-logs/1?support=30028",
        "/rankings?board=runs&support=30028",
    ] {
        let listing = send(app.clone(), "GET", path, session_of(user), None).await;
        assert_eq!(listing.status, StatusCode::OK, "{}", listing.body);
        assert_eq!(
            listing.body[0]["deck"],
            serde_json::json!([verified, captured, 30005]),
            "{path}"
        );
        assert!(!listing.body.to_string().contains("secret"));
        assert!(listing.body[0].get("summary_metrics").is_none());
    }

    let run: Uuid = sqlx::query_scalar("SELECT run_id FROM careers WHERE share_id='share1'")
        .fetch_one(&db)
        .await?;
    let run_str = run.to_string();
    for path in [
        "/shares/runs/share1".to_string(),
        format!("/runs/1/{run}"),
        "/runs/1".to_string(),
    ] {
        let response = send(app.clone(), "GET", &path, session_of(user), None).await;
        assert_eq!(response.status, StatusCode::OK, "{}", response.body);
        let row = match response.body.as_array() {
            Some(history) => history.iter().find(|row| row["run_id"] == run_str).unwrap(),
            None => &response.body,
        };

        assert_eq!(row["deck"], serde_json::json!([30028, 30001, 30005]));
        assert_eq!(
            row["summary_metrics"]["deck_limit_breaks"],
            serde_json::json!([verified, captured]),
            "{path}"
        );
        assert!(!row.to_string().contains("secret"));
    }

    Ok(())
}

#[tokio::test]
#[ignore = "uses temporary tables in a local PostgreSQL database"]
async fn captured_deck_levels_respect_run_identity_and_visibility() -> anyhow::Result<()> {
    let (app, user, db) = records_db().await?;
    let visitor = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO companion_sessions VALUES ($1, ARRAY['companion:ingest'], NOW(), NULL)",
    )
    .bind(visitor)
    .execute(&db)
    .await?;
    sqlx::raw_sql(
        r#"
        UPDATE careers
        SET deck_card_ids = ARRAY[30028],
            deck_limit_breaks = ARRAY[2]::smallint[]
        WHERE share_id IN ('share1','share3','share6','summary');
        INSERT INTO user_privacy_settings VALUES ('1',false,'{veterans}');
        "#,
    )
    .execute(&db)
    .await?;

    for share in ["share1", "share3", "share6", "summary"] {
        let path = format!("/shares/runs/{share}");
        let response = send(app.clone(), "GET", &path, session_of(visitor), None).await;
        assert_eq!(response.status, StatusCode::OK);
        assert!(
            response.body["summary_metrics"]
                .get("deck_limit_breaks")
                .is_none(),
            "{share}"
        );
    }

    for path in [
        "/training-logs?support=30028",
        "/rankings?board=runs&support=30028",
    ] {
        let public = send(app.clone(), "GET", path, session_of(visitor), None).await;
        assert_eq!(public.status, StatusCode::OK);
        assert_eq!(public.body[0]["deck"], serde_json::json!([30028]));
    }

    let path = "/training-logs/1?support=30028&best=true";
    let owned = send(app, "GET", path, session_of(user), None).await;
    assert_eq!(
        owned.body[0]["deck"],
        serde_json::json!([{"support_card_id":30028,"limit_break_count":2}])
    );

    Ok(())
}

#[tokio::test]
#[ignore = "uses temporary tables in a local PostgreSQL database"]
async fn ranked_builds_enforce_log_visibility_and_hide_anonymous_details() -> anyhow::Result<()> {
    let (app, user, db) = records_db().await?;
    sqlx::raw_sql(
        r#"
        UPDATE careers SET trained_chara_id = 71;
        INSERT INTO veteran_characters VALUES
            ('1',71,101101,1,101,'[{"skill_id":202051,"other":"secret"}]',3),
            ('3',71,101101,1,103,'[{"skill_id":333}]',5);
        "#,
    )
    .execute(&db)
    .await?;

    let share1_id = run_id_for_share(&db, "share1").await?;
    let path = "/rankings?board=runs";
    let response = send(app.clone(), "GET", path, session_of(user), None).await;
    assert_eq!(response.status, StatusCode::OK, "{}", response.body);
    let rows = response.body.as_array().unwrap();
    let identified = rows.last().unwrap();
    assert_eq!(identified["share_id"], share1_id);
    assert_eq!(identified["region"], "global");
    assert_eq!(identified["turn_count"], 72);
    assert!(identified["completed_at"].is_string());
    assert_eq!(identified["deck"], serde_json::json!([30028, 30001]));
    assert_eq!(identified["final_stats"]["speed"], 1200);
    assert_eq!(identified["talent_level"], 3);
    assert_eq!(identified["final_skill_ids"], serde_json::json!([202051]));
    assert!(identified.get("trained_chara_id").is_none());
    assert!(identified.get("skill_array").is_none());

    for row in rows.iter().filter(|row| row["account_id"].is_null()) {
        for field in [
            "region",
            "deck",
            "final_stats",
            "completed_at",
            "turn_count",
            "talent_level",
            "final_skill_ids",
        ] {
            assert!(row.get(field).is_none(), "{field} in {row}");
        }
    }

    sqlx::query("INSERT INTO user_privacy_settings VALUES ('1', false, '{veterans}')")
        .execute(&db)
        .await?;
    crate::cache::invalidate_prefix("filtered:");
    let hidden = send(
        app,
        "GET",
        "/rankings?board=runs&support=30028",
        session_of(user),
        None,
    )
    .await;
    assert_eq!(hidden.body[0]["share_id"], share1_id);
    assert!(hidden.body[0].get("final_skill_ids").is_none());
    assert!(hidden.body[0].get("talent_level").is_none());
    Ok(())
}

#[tokio::test]
#[ignore = "uses temporary tables in a local PostgreSQL database"]
async fn ranked_runs_filter_before_selecting_the_best_identifiable_match() -> anyhow::Result<()> {
    let (app, user, db) = records_db().await?;
    sqlx::raw_sql(
        r#"
        UPDATE careers SET deck_card_ids = ARRAY[30077], extra = '{"deck":[{"support_card_id":30077}]}'::jsonb WHERE share_id='alternative';
        UPDATE careers SET deck_card_ids = ARRAY[30088] WHERE share_id IN ('share2', 'share3', 'restricted');
        UPDATE careers SET region='jp', rank_score=200 WHERE share_id = 'second';
        "#,
    )
    .execute(&db)
    .await?;

    let alternative_id = run_id_for_share(&db, "alternative").await?;
    let second_id = run_id_for_share(&db, "second").await?;
    let share1_id = run_id_for_share(&db, "share1").await?;

    let filtered = send(
        app.clone(),
        "GET",
        "/rankings?board=runs&trainer=%20pLaYer%20&support=30077",
        session_of(user),
        None,
    )
    .await;
    assert_eq!(filtered.status, StatusCode::OK, "{}", filtered.body);
    assert_eq!(filtered.body[0]["share_id"], alternative_id);
    assert_eq!(filtered.body[0]["score"], 90);
    assert_eq!(filtered.body[0]["total"], 1);

    let all = send(
        app.clone(),
        "GET",
        "/rankings?board=runs&region=all&trainer=Player",
        session_of(user),
        None,
    )
    .await;
    assert_eq!(all.body[0]["share_id"], second_id);
    assert_eq!(all.body[0]["region"], "jp");
    assert_eq!(all.body[0]["total"], 1);

    let global = send(
        app.clone(),
        "GET",
        "/rankings?board=runs&trainer=Player",
        session_of(user),
        None,
    )
    .await;
    assert_eq!(global.body[0]["share_id"], share1_id);

    for filter in ["support=30088", "trainer=Player%202", "trainer=Player%203"] {
        let path = format!("/rankings?board=runs&{filter}");
        let hidden = send(app.clone(), "GET", &path, session_of(user), None).await;
        assert_eq!(hidden.body, serde_json::json!([]));
    }
    Ok(())
}

#[tokio::test]
#[ignore = "uses temporary tables in a local PostgreSQL database"]
async fn newest_best_runs_keep_rating_positions_and_public_summary_scope() -> anyhow::Result<()> {
    let (app, user, db) = records_db().await?;
    sqlx::raw_sql(
        r#"
        UPDATE careers SET completed_at='2026-03-01', redact_trainer=false WHERE share_id='share3';
        UPDATE careers SET completed_at='2026-03-03', rank_score=102, deck_card_ids=ARRAY[30001],
            trained_chara_id=71 WHERE share_id='summary';
        UPDATE careers SET completed_at='2026-03-04' WHERE share_id='share1';
        UPDATE careers SET trained_chara_id=71 WHERE share_id='ind1';
        INSERT INTO veteran_characters VALUES ('1',71,101101,1,NULL,'[{"skill_id":202051}]',5);
        "#,
    )
    .execute(&db)
    .await?;

    let summary_id = run_id_for_share(&db, "summary").await?;
    let share3_id = run_id_for_share(&db, "share3").await?;
    let ind1_id = run_id_for_share(&db, "ind1").await?;

    let path = "/rankings?board=runs&trainer=Player&newest=true";
    let newest = send(app.clone(), "GET", path, session_of(user), None).await;
    assert_eq!(newest.status, StatusCode::OK, "{}", newest.body);
    let rows = newest.body.as_array().unwrap();
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0]["position"], 2);
    assert_eq!(rows[0]["share_id"], summary_id);
    assert_eq!(rows[0]["deck"], serde_json::json!([30001]));
    assert_eq!(rows[0]["full_log"], false);
    assert!(rows[0].get("final_skill_ids").is_none());
    assert!(rows[0].get("talent_level").is_none());
    assert_eq!(rows[1]["position"], 1);
    assert_eq!(rows[1]["share_id"], share3_id);

    let offset = send(
        app.clone(),
        "GET",
        &format!("{path}&offset=1"),
        session_of(user),
        None,
    )
    .await;
    assert_eq!(offset.body, serde_json::json!([rows[1]]));

    let independent = send(
        app,
        "GET",
        "/rankings?board=runs&independent=true&trainer=Player%201",
        session_of(user),
        None,
    )
    .await;
    assert_eq!(independent.body[0]["share_id"], ind1_id);
    assert_eq!(independent.body[0]["full_log"], false);
    assert!(independent.body[0].get("final_skill_ids").is_none());
    assert!(independent.body[0].get("talent_level").is_none());
    Ok(())
}

#[tokio::test]
#[ignore = "uses temporary tables in a local PostgreSQL database"]
async fn public_boards_keep_unclaimed_rows_anonymous_and_respect_opt_outs() -> anyhow::Result<()> {
    let (app, user, db) = records_db().await?;
    let share1_id = run_id_for_share(&db, "share1").await?;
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
    assert!(rows[0].get("completionist_trainee_ids").is_none());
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
    assert_eq!(entries.last().unwrap()["share_id"], share1_id);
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
async fn final_skills_follow_the_exact_veteran_and_shared_scope() -> anyhow::Result<()> {
    let (app, user, db) = records_db().await?;
    let visitor = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO companion_sessions VALUES ($1, ARRAY['companion:ingest'], NOW(), NULL)",
    )
    .bind(visitor)
    .execute(&db)
    .await?;
    sqlx::raw_sql(
        r#"
        UPDATE careers SET trained_chara_id = 71, fans = 72000
            WHERE share_id IN ('share1','share3','summary','restricted');
        INSERT INTO veteran_characters VALUES
            ('1',71,101101,1,NULL,'[{"skill_id":202051,"level":3,"private":"hidden"},{"skill_id":20013}]',2),
            ('1',72,101101,1,NULL,'[{"skill_id":222}]',3),
            ('3',71,101101,1,NULL,'[{"skill_id":333}]',4);
        "#,
    )
    .execute(&db)
    .await?;

    let expected = serde_json::json!([202051, 20013]);
    let listing = send(
        app.clone(),
        "GET",
        "/training-logs?best=true",
        session_of(visitor),
        None,
    )
    .await;
    assert_eq!(listing.status, StatusCode::OK, "{}", listing.body);
    assert_eq!(listing.body[0]["final_skill_ids"], expected);
    assert_eq!(listing.body[0]["talent_level"], 2);
    assert!(listing.body[1].get("talent_level").is_none());
    assert!(listing.body[0].get("skill_array").is_none());
    assert!(listing.body[0].get("trained_chara_id").is_none());
    assert!(listing.body[1].get("final_skill_ids").is_none());

    let public = send(
        app.clone(),
        "GET",
        "/shares/runs/share1",
        session_of(visitor),
        None,
    )
    .await;
    assert_eq!(public.status, StatusCode::OK, "{}", public.body);
    assert_eq!(public.body["summary_metrics"]["final_skill_ids"], expected);
    assert_eq!(public.body["summary_metrics"]["fans"], 72000);
    assert_eq!(public.body["summary_metrics"]["talent_level"], 2);
    assert!(!public.body.to_string().contains("hidden"));

    for share in ["share3", "summary"] {
        let path = format!("/shares/runs/{share}");
        let response = send(app.clone(), "GET", &path, session_of(visitor), None).await;
        assert_eq!(response.status, StatusCode::OK);
        assert!(response.body["summary_metrics"]
            .get("talent_level")
            .is_none());
        assert!(response.body["summary_metrics"]
            .get("final_skill_ids")
            .is_none());
    }

    for change in [
        "UPDATE veteran_characters SET card_id=100101",
        "UPDATE veteran_characters SET card_id=101101, scenario_id=2",
        "UPDATE veteran_characters SET scenario_id=1, rank_score=102",
        "UPDATE veteran_characters SET rank_score=101, skill_array='{}'",
        "DELETE FROM veteran_characters WHERE account_id='1'",
    ] {
        sqlx::query(change).execute(&db).await?;
        let response = send(
            app.clone(),
            "GET",
            "/shares/runs/share1",
            session_of(user),
            None,
        )
        .await;
        assert_eq!(response.status, StatusCode::OK, "{}", response.body);
        assert!(
            response.body["summary_metrics"]
                .get("final_skill_ids")
                .is_none(),
            "{change}"
        );
    }

    Ok(())
}

#[tokio::test]
#[ignore = "uses temporary tables in a local PostgreSQL database"]
async fn history_uses_only_the_matching_veterans_potential() -> anyhow::Result<()> {
    let (app, user, db) = records_db().await?;
    sqlx::raw_sql(
        r#"
        UPDATE careers SET trained_chara_id = CASE share_id
            WHEN 'share1' THEN 71 WHEN 'alternative' THEN 72 WHEN 'second' THEN 73
            WHEN 'summary' THEN 74 WHEN 'restricted' THEN 75 END;
        INSERT INTO veteran_characters VALUES
            ('1',71,101101,1,101,'[]',1), ('1',72,101101,1,90,'[]',5),
            ('1',73,101101,1,99,'[]',0), ('1',74,101101,1,90,'[]',6),
            ('1',75,101101,1,999,'[]',4), ('2',75,101101,1,90,'[]',4);
        "#,
    )
    .execute(&db)
    .await?;

    let id_labels: std::collections::HashMap<String, String> = sqlx::query_as::<_, (Uuid, String)>(
        "SELECT run_id, share_id FROM careers WHERE account_id='1' AND share_id IS NOT NULL",
    )
    .fetch_all(&db)
    .await?
    .into_iter()
    .map(|(id, share)| (id.to_string(), share))
    .collect();

    let history = send(app, "GET", "/runs/1", session_of(user), None).await;
    assert_eq!(history.status, StatusCode::OK, "{}", history.body);
    let rows = history.body.as_array().unwrap();
    assert_eq!(rows.len(), 6);

    for row in rows {
        let metrics = &row["summary_metrics"];
        let label = row["run_id"]
            .as_str()
            .and_then(|id| id_labels.get(id))
            .map(String::as_str);
        match label {
            Some("share1") => assert_eq!(metrics["talent_level"], 1),
            Some("alternative") => assert_eq!(metrics["talent_level"], 5),
            _ => assert!(metrics.get("talent_level").is_none(), "{row}"),
        }
    }

    Ok(())
}

#[tokio::test]
#[ignore = "uses temporary tables in a local PostgreSQL database"]
async fn final_skills_respect_hidden_veterans_and_verified_ownership() -> anyhow::Result<()> {
    let (app, user, db) = records_db().await?;
    let visitor = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO companion_sessions VALUES ($1, ARRAY['companion:ingest'], NOW(), NULL)",
    )
    .bind(visitor)
    .execute(&db)
    .await?;
    sqlx::raw_sql(
        r#"
        UPDATE careers SET trained_chara_id = 71 WHERE share_id IN ('share1','restricted');
        INSERT INTO veteran_characters VALUES ('1',71,101101,1,NULL,'[{"skill_id":202051}]',4);
        INSERT INTO user_privacy_settings VALUES ('1',false,'{veterans}');
        "#,
    )
    .execute(&db)
    .await?;

    let share1_id = run_id_for_share(&db, "share1").await?;
    let public = send(
        app.clone(),
        "GET",
        "/training-logs?best=true",
        session_of(visitor),
        None,
    )
    .await;
    assert_eq!(public.status, StatusCode::OK);
    assert_eq!(public.body[0]["reference"], share1_id);
    assert!(public.body[0].get("final_skill_ids").is_none());
    assert!(public.body[0].get("talent_level").is_none());

    for change in [
        "UPDATE user_privacy_settings SET hidden_sections='{veterans}'",
        "UPDATE user_privacy_settings SET hidden_sections='{companion_summary}'",
        "UPDATE user_privacy_settings SET hidden_sections='{leaderboards}'",
        "UPDATE user_privacy_settings SET hidden_sections='{}',profile_hidden=true",
    ] {
        sqlx::query(change).execute(&db).await?;
        let response = send(
            app.clone(),
            "GET",
            "/shares/runs/share1",
            session_of(visitor),
            None,
        )
        .await;
        assert_eq!(response.status, StatusCode::OK);
        assert!(
            response.body["summary_metrics"]
                .get("talent_level")
                .is_none(),
            "{change}"
        );
        assert!(
            response.body["summary_metrics"]
                .get("final_skill_ids")
                .is_none(),
            "{change}"
        );
    }

    let run: Uuid = sqlx::query_scalar("SELECT run_id FROM careers WHERE share_id='restricted'")
        .fetch_one(&db)
        .await?;
    let owner = send(
        app.clone(),
        "GET",
        "/training-logs/1",
        session_of(user),
        None,
    )
    .await;
    let private = owner
        .body
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["reference"] == run.to_string())
        .unwrap();
    assert_eq!(private["final_skill_ids"], serde_json::json!([202051]));
    assert_eq!(private["talent_level"], 4);

    let detail = send(
        app,
        "GET",
        &format!("/runs/1/{run}"),
        session_of(user),
        None,
    )
    .await;
    assert_eq!(detail.status, StatusCode::OK, "{}", detail.body);
    assert_eq!(detail.body["summary_metrics"]["talent_level"], 4);
    assert_eq!(
        detail.body["summary_metrics"]["final_skill_ids"],
        serde_json::json!([202051])
    );

    Ok(())
}

#[tokio::test]
#[ignore = "uses temporary tables in a local PostgreSQL database"]
async fn comparison_lists_only_publishable_logs_but_keeps_all_of_the_owners_logs(
) -> anyhow::Result<()> {
    let (app, user, db) = records_db().await?;
    let share1_id = run_id_for_share(&db, "share1").await?;
    let alternative_id = run_id_for_share(&db, "alternative").await?;
    let summary_id = run_id_for_share(&db, "summary").await?;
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
    assert_eq!(entries[0]["reference"], share1_id);
    assert_eq!(entries[0]["account_id"], "1");
    assert_eq!(entries[0]["has_turn_log"], true);
    assert!(entries[0].get("visibility").is_none());
    assert_eq!(entries[1]["reference"], alternative_id);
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
    let summary = owned
        .iter()
        .find(|row| row["reference"] == summary_id)
        .unwrap();
    assert_eq!(summary["share_scope"], "summary_only");
    assert_eq!(summary["visibility"], "public");
    assert_eq!(summary["redact_trainer"], false);
    assert_eq!(summary["has_turn_log"], true);
    assert!(owned.iter().any(|row| row["visibility"] == "private"));
    assert!(owned.iter().all(|row| row["reference"]
        .as_str()
        .is_some_and(|id| Uuid::parse_str(id).is_ok())));
    Ok(())
}

#[tokio::test]
#[ignore = "uses temporary tables in a local PostgreSQL database"]
async fn mission_population_counts_distinct_trainers_and_mission_progress() -> anyhow::Result<()> {
    let (app, user) = fixture().await?;
    let missions = send(
        app,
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
    Ok(())
}

#[tokio::test]
#[ignore = "uses temporary tables in a local PostgreSQL database"]
async fn training_benchmarks_serve_only_prepared_distributions_for_the_requested_scope(
) -> anyhow::Result<()> {
    let (app, user, db) = records_db().await?;
    let scenario = serde_json::json!({
        "scenario_id": 1, "card_id": null, "trainers": 21, "runs": 60,
        "scores": [10100, 11500, 13200, 14700, 15600, 16500],
        "stat_samples": 44, "median_stats": 4900,
        "speed": [1000, 1100, 1200, 1200, 1200, 1200],
        "stamina": [600, 700, 800, 900, 1000, 1100],
        "power": [800, 900, 1000, 1100, 1150, 1200],
        "guts": [500, 600, 700, 750, 810, 900],
        "wit": [700, 900, 1000, 1050, 1100, 1200],
        "total_stats": [3600, 4300, 4900, 5000, 5300, 5500],
        "effective_sp_samples": 26, "effective_sp": [0, 1200, 1710, 1840, 2200, 2600],
        "blue": 2, "blue_total": 60, "pink": 1, "pink_total": 60
    });
    let mut trainee = scenario.clone();
    trainee["card_id"] = serde_json::json!(101101);
    trainee["effective_sp_samples"] = serde_json::json!(0);
    trainee["effective_sp"] = serde_json::Value::Null;

    let expected = serde_json::json!([scenario, trainee]);
    let mut raw = scenario.clone();
    raw["account_id"] = serde_json::json!("private");
    let mut too_small = scenario.clone();
    too_small["trainers"] = serde_json::json!(9);
    let snapshot = serde_json::json!([raw, trainee, too_small]);
    sqlx::query(
        "INSERT INTO community_stat_snapshots VALUES
            ('training-benchmarks-v1:global:manual', now(), $1),
            ('training-benchmarks-v1:global:independent', now(), '[]'),
            ('training-benchmarks-v1:jp:manual', now(), $2)",
    )
    .bind(snapshot)
    .bind(serde_json::json!([scenario]))
    .execute(&db)
    .await?;

    for (path, body) in [
        ("/training-benchmarks", expected),
        (
            "/training-benchmarks?independent=true",
            serde_json::json!([]),
        ),
        (
            "/training-benchmarks?region=jp",
            serde_json::json!([scenario]),
        ),
    ] {
        let reply = send(app.clone(), "GET", path, session_of(user), None).await;
        assert_eq!(reply.status, StatusCode::OK, "{}", reply.body);
        assert_eq!(reply.body, body, "{path}");
    }

    let absent = send(
        app.clone(),
        "GET",
        "/training-benchmarks?region=jp&independent=true",
        session_of(user),
        None,
    )
    .await;
    assert_eq!(absent.status, StatusCode::SERVICE_UNAVAILABLE);

    expire_snapshots(&db).await?;
    let expired = send(app, "GET", "/training-benchmarks", session_of(user), None).await;
    assert_eq!(expired.status, StatusCode::SERVICE_UNAVAILABLE);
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
        "/training-logs/public/1",
        "/log-scores",
        "/cm-scores",
        "/rankings?board=awards",
        "/rankings?board=completionists",
        "/population?kind=mission",
        "/training-benchmarks",
        "/play-rewards/1",
        "/training-history/1?ids=bad",
        "/shares/runs/sample",
        "/competition-logs?kind=cm",
        "/competition-logs/events?kind=loh",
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
    expire_snapshots(&db).await?;
    sqlx::query("DELETE FROM community_stat_snapshots WHERE name = 'activity-v1'")
        .execute(&db)
        .await?;

    for path in [
        "/luck/1?kind=pulls",
        "/luck/1?kind=training",
        "/scout-activity",
        "/log-scores",
        "/cm-scores",
    ] {
        let response = send(app.clone(), "GET", path, session_of(user), None).await;
        assert_eq!(response.status, StatusCode::SERVICE_UNAVAILABLE, "{path}");
    }

    Ok(())
}

async fn competition_db() -> anyhow::Result<(Router, Uuid, sqlx::PgPool)> {
    let (app, user, db) = records_db().await?;
    sqlx::raw_sql(r#"
        CREATE TEMP TABLE trainer_cm_results(account_id varchar, cm_id int, round_no smallint,
          league varchar, wins smallint, losses smallint, final_rank smallint, updated_at timestamptz,
          group_id varchar, team_json jsonb DEFAULT '[]', recorded_at timestamptz DEFAULT now());
        CREATE TEMP TABLE trainer_inventory_sync(account_id varchar, region varchar);
        CREATE TEMP TABLE trainer_cm_chara_stats(account_id varchar, cm_id int, card_id int,
          win_count int, trained_chara_id bigint);
        CREATE TEMP TABLE trainer_loh_results(account_id varchar, heroes_id int, region varchar DEFAULT 'global',
          league_score int DEFAULT 0, ranking int, is_finalist boolean DEFAULT false,
          final_info_json jsonb DEFAULT '{}', updated_at timestamptz DEFAULT now(),
          stage smallint, stage_step smallint, league_rank int, perfect_league_score int,
          hero_gauge int, hero_skill_id int, honor_chara_id int, team_name text, own_team_json jsonb DEFAULT '{}');
        CREATE TEMP TABLE trainer_loh_chara_stats(account_id varchar, heroes_id int, trained_chara_id bigint,
          card_id int, rank_count_1 int, rank_count_2 int, rank_count_3 int, rank_count_unplaced int,
          running_style smallint, race_history_json jsonb DEFAULT '[]', trained_chara_json jsonb DEFAULT '{}',
          updated_at timestamptz DEFAULT now());
    "#).execute(&db).await?;

    sqlx::raw_sql(r#"
        CREATE TEMP VIEW trainer_cm_results_with_region AS
        WITH account_regions AS (
            SELECT cm.account_id, CASE WHEN COUNT(*) = 1 THEN MIN(server.region)::varchar(16) END AS region
            FROM (SELECT DISTINCT account_id FROM trainer_cm_results) cm
            CROSS JOIN (VALUES ('global'), ('jp')) AS server(region)
            WHERE EXISTS (
                SELECT 1 FROM trainer_inventory_sync i
                WHERE i.account_id = cm.account_id AND i.region = server.region
            ) OR EXISTS (
                SELECT 1 FROM trainer_loh_results l
                WHERE l.account_id = cm.account_id AND l.region = server.region
            ) OR EXISTS (
                SELECT 1 FROM careers t
                WHERE t.account_id = cm.account_id AND t.region = server.region
            ) OR EXISTS (
                SELECT 1 FROM trainer_play_rewards p
                WHERE p.account_id = cm.account_id AND p.region = server.region
            )
            GROUP BY cm.account_id
        )
        SELECT r.*, a.region
        FROM trainer_cm_results r
        LEFT JOIN account_regions a USING (account_id);
    "#)
    .execute(&db)
    .await?;

    Ok((app, user, db))
}

#[tokio::test]
#[ignore = "uses temporary tables in a local PostgreSQL database"]
async fn competition_logs_only_link_visible_claimed_reports() -> anyhow::Result<()> {
    let (app, user, db) = competition_db().await?;
    sqlx::raw_sql(r#"
        INSERT INTO linked_accounts SELECT account_id,gen_random_uuid(),'verified'
            FROM trainer WHERE account_id::int BETWEEN 9 AND 14;
        INSERT INTO user_privacy_settings VALUES ('9',false,'{cm_results}'),('10',false,'{loh_results}');
        INSERT INTO trainer_cm_results
            SELECT account_id, account_id::int, 1, 'graded', 4, 1, NULL, now()
            FROM trainer;
        INSERT INTO trainer_cm_results VALUES ('1',1,3,'graded',1,0,1,now());
        INSERT INTO trainer_cm_chara_stats VALUES ('1',1,101101,1,1),('1',1,100101,4,2);
        INSERT INTO trainer_loh_results (account_id, heroes_id, region, league_score, ranking, is_finalist, final_info_json, updated_at)
            SELECT account_id, account_id::int, 'global', 24500, 50, false, '{}', now()
            FROM trainer;
        UPDATE trainer_loh_results SET final_info_json='{"final_rank":2}' WHERE account_id='3';
    "#).execute(&db).await?;

    let hidden = send(app.clone(), "GET", "/loh/10", session_of(user), None).await;
    assert_eq!(hidden.status, StatusCode::FORBIDDEN);
    let hidden_cm = send(app.clone(), "GET", "/cm/9", session_of(user), None).await;
    assert_eq!(hidden_cm.status, StatusCode::FORBIDDEN);

    for (kind, expected) in [
        ("cm", vec![13, 12, 11, 10, 9, 3, 1]),
        ("loh", vec![12, 9, 3, 1]),
    ] {
        let path = format!("/competition-logs/events?kind={kind}");
        let events = send(app.clone(), "GET", &path, session_of(user), None).await;
        assert_eq!(events.body, serde_json::json!(expected));
        let path = format!("/competition-logs?kind={kind}");
        let response = send(app.clone(), "GET", &path, session_of(user), None).await;
        assert_eq!(response.status, StatusCode::OK, "{}", response.body);
        let rows = response.body.as_array().unwrap();
        let ids: Vec<_> = rows.iter().map(|r| r["event"].as_i64().unwrap()).collect();
        assert_eq!(ids, expected);
        if kind == "cm" {
            for row in rows {
                let event = row["event"].as_i64().unwrap();
                if matches!(event, 13 | 11 | 9) {
                    assert!(row["account_id"].is_null(), "{row}");
                    assert!(row["name"].is_null(), "{row}");
                    assert_eq!(row["anonymous"], true, "{row}");
                    assert_eq!(row["cards"], serde_json::json!([]), "{row}");
                } else {
                    assert_eq!(row["account_id"], event.to_string(), "{row}");
                    assert_eq!(row["anonymous"], false, "{row}");
                }
            }
        }
    }

    let search_hidden = send(
        app.clone(),
        "GET",
        "/competition-logs?kind=cm&trainer=Player%209",
        session_of(user),
        None,
    )
    .await;
    assert_eq!(search_hidden.body, serde_json::json!([]));

    let filtered = send(
        app.clone(),
        "GET",
        "/competition-logs?kind=cm&event=1&trainer=pLaYer&finalists=true",
        session_of(user),
        None,
    )
    .await;
    assert_eq!(filtered.body.as_array().unwrap().len(), 1);
    let page = send(
        app.clone(),
        "GET",
        "/competition-logs?kind=cm&offset=1&limit=1",
        session_of(user),
        None,
    )
    .await;
    assert_eq!(page.body.as_array().unwrap().len(), 1);
    assert_eq!(page.body[0]["event"], 12);

    let meeting = &filtered.body[0];
    assert_eq!(meeting["final"], 1);
    assert_eq!(meeting["wins"], 5);
    assert_eq!(meeting["losses"], 1);
    assert_eq!(meeting["full_entry"], false);
    assert_eq!(meeting["cards"], serde_json::json!([100101, 101101]));

    let league = send(
        app,
        "GET",
        "/competition-logs?kind=loh&finalists=true",
        session_of(user),
        None,
    )
    .await;
    assert_eq!(league.body.as_array().unwrap().len(), 1);
    assert_eq!(league.body[0]["final"], 2);
    assert_eq!(league.body[0]["ranking"], 50);
    Ok(())
}

#[tokio::test]
#[ignore = "uses temporary tables in a local PostgreSQL database"]
async fn competition_logs_filter_cups_by_region_before_paging() -> anyhow::Result<()> {
    let (app, user, db) = competition_db().await?;
    sqlx::raw_sql(
        r#"
        INSERT INTO linked_accounts SELECT account_id,gen_random_uuid(),'verified'
            FROM trainer WHERE account_id::int BETWEEN 4 AND 8;
        INSERT INTO user_privacy_settings VALUES ('8', false, '{cm_results}');
        DELETE FROM careers WHERE account_id IN ('4', '5');
        UPDATE careers SET region='jp' WHERE account_id IN ('3', '8');
        INSERT INTO trainer_inventory_sync VALUES ('4', 'jp');
        INSERT INTO trainer_loh_results (account_id, heroes_id, region) VALUES ('7', 1, 'jp');
        INSERT INTO trainer_cm_results VALUES
            ('3', 7, 1, 'graded', 4, 1, NULL, now()),
            ('3', 7, 2, 'graded', 3, 2, NULL, now()),
            ('4', 6, 1, 'graded', 1, 4, NULL, now()),
            ('5', 9, 1, 'graded', 2, 3, NULL, now()),
            ('6', 7, 1, 'graded', 5, 0, NULL, now()),
            ('7', 8, 1, 'graded', 3, 2, NULL, now()),
            ('8', 10, 1, 'graded', 5, 0, NULL, now());
        "#,
    )
    .execute(&db)
    .await?;

    for (region, ids) in [("jp", vec![10, 7, 6]), ("global", vec![9, 8, 7])] {
        let path = format!("/competition-logs/events?kind=cm&region={region}");
        let events = send(app.clone(), "GET", &path, session_of(user), None).await;
        assert_eq!(events.body, serde_json::json!(ids));

        let path = format!("/competition-logs?kind=cm&region={region}");
        let response = send(app.clone(), "GET", &path, session_of(user), None).await;
        let reports = response.body.as_array().unwrap();
        let cups: Vec<_> = reports
            .iter()
            .map(|r| r["event"].as_i64().unwrap())
            .collect();
        assert_eq!(cups, ids);

        if region == "jp" {
            assert_eq!(reports[0]["region"], "jp");
            assert!(reports[0]["account_id"].is_null());
            assert!(reports[0]["name"].is_null());
            assert_eq!(reports[0]["anonymous"], true);
            assert_eq!(reports[1]["region"], "jp");
            assert_eq!(reports[1]["account_id"], "3");
            assert_eq!(reports[1]["rounds"], 2);
            assert_eq!(reports[1]["wins"], 7);
            assert_eq!(reports[1]["losses"], 3);
        } else {
            assert_eq!(reports[0]["region"], serde_json::Value::Null);
            assert_eq!(reports[1]["region"], serde_json::Value::Null);
            assert_eq!(reports[2]["region"], "global");
            assert_eq!(reports[2]["account_id"], "6");
        }
    }

    let page = send(
        app.clone(),
        "GET",
        "/competition-logs?kind=cm&region=JP&limit=1&offset=2",
        session_of(user),
        None,
    )
    .await;
    assert_eq!(page.body[0]["event"], 6);

    let profile = send(app, "GET", "/cm/3", session_of(user), None).await;
    let rounds = profile.body.as_array().unwrap();
    assert_eq!(rounds.len(), 2);
    assert!(rounds.iter().all(|round| round["region"] == "jp"));
    Ok(())
}

#[tokio::test]
#[ignore = "uses temporary tables in a local PostgreSQL database"]
async fn log_scores_read_only_the_prepared_snapshot() -> anyhow::Result<()> {
    let (app, user, db) = records_db().await?;
    let payload = serde_json::json!({"schema_version": 1, "scenarios": []});
    sqlx::query("INSERT INTO community_stat_snapshots VALUES ('log-scores-v1', now(), $1)")
        .bind(&payload)
        .execute(&db)
        .await?;

    let response = send(app.clone(), "GET", "/log-scores", session_of(user), None).await;
    assert_eq!(response.status, StatusCode::OK);
    assert_eq!(response.body, payload);

    expire_snapshots(&db).await?;
    let expired = send(app, "GET", "/log-scores", session_of(user), None).await;
    assert_eq!(expired.status, StatusCode::SERVICE_UNAVAILABLE);
    Ok(())
}

#[tokio::test]
#[ignore = "uses temporary tables in a local PostgreSQL database"]
async fn cm_scores_only_publish_aggregate_fields_from_a_fresh_snapshot() -> anyhow::Result<()> {
    let (app, user, db) = records_db().await?;
    let expected = serde_json::json!({
        "schema_version": 1,
        "events": [
            {"event": 7, "region": "jp", "league": "graded", "sample_trainers": 21, "cutoffs": vec![565_509; 101]},
            {"event": 6, "league": "graded", "sample_trainers": 12, "cutoffs": vec![245_000; 101]}
        ]
    });
    let mut snapshot = expected.clone();
    snapshot["events"][0]["account_id"] = serde_json::json!("private");
    sqlx::query("INSERT INTO community_stat_snapshots VALUES ('cm-scores-v1', now(), $1)")
        .bind(snapshot)
        .execute(&db)
        .await?;

    let response = send(app.clone(), "GET", "/cm-scores", session_of(user), None).await;
    assert_eq!(response.status, StatusCode::OK);
    assert_eq!(response.body, expected);

    expire_snapshots(&db).await?;
    let expired = send(app, "GET", "/cm-scores", session_of(user), None).await;
    assert_eq!(expired.status, StatusCode::SERVICE_UNAVAILABLE);
    Ok(())
}

#[tokio::test]
#[ignore = "uses temporary tables in a local PostgreSQL database"]
async fn cm_counts_only_observed_races_and_checks_both_qualifying_rounds() -> anyhow::Result<()> {
    let (app, user, db) = competition_db().await?;
    sqlx::raw_sql(
        r#"
        INSERT INTO trainer_cm_results VALUES
            ('1', 5, 1, 'graded', 40, 0, NULL, now()), ('1', 5, 2, 'graded', 40, 0, NULL, now()),
            ('1', 4, 1, 'graded', 28, 12, NULL, now()), ('1', 4, 2, 'graded', 31, 9, NULL, now()),
            ('1', 4, 3, 'graded', 0, 1, 2, now()),
            ('1', 3, 1, 'graded', 39, 0, NULL, now()), ('1', 3, 2, 'graded', 41, 0, NULL, now()),
            ('1', 2, 1, 'graded', 40, 0, NULL, now()), ('1', 2, 2, 'graded', 40, 0, NULL, now()),
            ('1', 2, 3, 'graded', 2, 0, 1, now()),
            ('1', 1, 1, 'graded', 41, -1, NULL, now()), ('1', 1, 2, 'graded', 40, 0, NULL, now());
    "#,
    )
    .execute(&db)
    .await?;

    let response = send(
        app,
        "GET",
        "/competition-logs?kind=cm",
        session_of(user),
        None,
    )
    .await;
    assert_eq!(response.status, StatusCode::OK, "{}", response.body);
    let reports = response.body.as_array().unwrap();
    assert_eq!(reports.len(), 5);
    assert_eq!(reports[0]["wins"], 80);
    assert_eq!(reports[0]["losses"], 0);
    assert_eq!(reports[0]["full_entry"], true);
    assert!(reports[0]["final"].is_null());
    assert_eq!(reports[1]["wins"], 59);
    assert_eq!(reports[1]["losses"], 22);
    assert_eq!(reports[1]["full_entry"], true);

    for invalid in &reports[2..] {
        assert_eq!(invalid["full_entry"], false, "{invalid}");
    }
    Ok(())
}

#[tokio::test]
#[ignore = "uses temporary tables in a local PostgreSQL database"]
async fn loh_counts_substitutes_and_runners_without_cards_across_views() -> anyhow::Result<()> {
    let (app, user, db) = competition_db().await?;
    sqlx::raw_sql(
        r#"
        INSERT INTO trainer_loh_results (account_id, heroes_id) VALUES ('1', 8), ('1', 7);
        INSERT INTO trainer_loh_chara_stats (account_id, heroes_id, trained_chara_id, card_id,
            rank_count_1, rank_count_2, rank_count_3, rank_count_unplaced)
        VALUES ('1', 8, 1, 1101, 1, 2, 1, 0), ('1', 8, 2, 1102, 0, 0, 1, 3),
               ('1', 8, 3, 1103, 0, 0, 0, 2), ('1', 8, 4, 1104, 1, 0, 0, 0),
               ('1', 8, 5, NULL, 1, 0, 0, 0),
               ('1', 7, 1, 1201, 2, 0, 0, 0), ('2', 8, 1, 1202, 9, 0, 0, 0);
    "#,
    )
    .execute(&db)
    .await?;

    let feed = send(
        app.clone(),
        "GET",
        "/competition-logs?kind=loh&event=8",
        session_of(user),
        None,
    )
    .await;
    let detail = send(app, "GET", "/loh/1", session_of(user), None).await;
    let overview = super::loh_account_results(&db, "1", Some(1)).await?;

    assert_eq!(feed.status, StatusCode::OK, "{}", feed.body);
    assert_eq!(detail.status, StatusCode::OK, "{}", detail.body);
    let report = &feed.body[0];
    assert_eq!(report["wins"], 3);
    assert_eq!(report["losses"], 1);
    assert_eq!(report["cards"], serde_json::json!([1101, 1104, 1102]));
    assert!(report.get("chara_stats").is_none());
    assert!(report.get("own_team_json").is_none());
    assert_eq!(detail.body["results"][0]["wins"], report["wins"]);
    assert_eq!(detail.body["results"][0]["losses"], report["losses"]);
    assert!(detail.body["results"][1]["wins"].is_null());
    assert!(detail.body["results"][1]["losses"].is_null());
    assert_eq!(overview.len(), 1);
    assert_eq!(overview[0].heroes_id, 8);
    assert_eq!(overview[0].wins, Some(3));
    assert_eq!(overview[0].losses, Some(1));
    Ok(())
}

#[tokio::test]
#[ignore = "uses temporary tables in a local PostgreSQL database"]
async fn loh_distinguishes_zero_wins_from_invalid_placements() -> anyhow::Result<()> {
    let (app, user, db) = competition_db().await?;
    sqlx::raw_sql(r#"
        INSERT INTO trainer_loh_results (account_id, heroes_id)
            SELECT '1', event FROM generate_series(1, 10) event;
        INSERT INTO trainer_loh_chara_stats (account_id, heroes_id, trained_chara_id,
            rank_count_1, rank_count_2, rank_count_3, rank_count_unplaced)
            SELECT '1', event, runner, 0, 0, 0, 3
            FROM generate_series(2, 10) event CROSS JOIN generate_series(1, 3) runner;

        UPDATE trainer_loh_chara_stats SET rank_count_1 = NULL WHERE heroes_id = 2 AND trained_chara_id = 1;
        UPDATE trainer_loh_chara_stats SET rank_count_1 = -1, rank_count_unplaced = 4 WHERE heroes_id = 3;
        UPDATE trainer_loh_chara_stats SET rank_count_unplaced = 0 WHERE heroes_id = 4 AND trained_chara_id = 1;
        UPDATE trainer_loh_chara_stats SET rank_count_unplaced = 2 WHERE heroes_id = 5 AND trained_chara_id = 1;
        UPDATE trainer_loh_chara_stats SET rank_count_unplaced = 6 WHERE heroes_id = 6 AND trained_chara_id = 1;
        UPDATE trainer_loh_chara_stats SET rank_count_1 = 2, rank_count_unplaced = 1 WHERE heroes_id = 7;
        UPDATE trainer_loh_chara_stats SET rank_count_2 = 2, rank_count_unplaced = 1 WHERE heroes_id = 8;
        UPDATE trainer_loh_chara_stats SET rank_count_3 = 2, rank_count_unplaced = 1 WHERE heroes_id = 9;
    "#).execute(&db).await?;

    let response = send(
        app,
        "GET",
        "/competition-logs?kind=loh",
        session_of(user),
        None,
    )
    .await;
    assert_eq!(response.status, StatusCode::OK, "{}", response.body);
    let reports = response.body.as_array().unwrap();
    assert_eq!(reports.len(), 10);
    assert_eq!(reports[0]["event"], 10);
    assert_eq!(reports[0]["wins"], 0);
    assert_eq!(reports[0]["losses"], 3);

    for invalid in &reports[1..] {
        assert_eq!(
            invalid.get("wins"),
            Some(&serde_json::Value::Null),
            "{invalid}"
        );
        assert_eq!(
            invalid.get("losses"),
            Some(&serde_json::Value::Null),
            "{invalid}"
        );
    }
    Ok(())
}
