use super::{records_db, send, session_of};
use axum::{http::StatusCode, Router};
use serde_json::json;
use sqlx::PgPool;
use uuid::Uuid;

async fn collection() -> anyhow::Result<(Router, Uuid, PgPool)> {
    let (app, viewer, db) = records_db().await?;
    sqlx::raw_sql(
        r#"
        UPDATE linked_accounts SET user_id = gen_random_uuid();
        ALTER TABLE trainer_support_roster
            ADD COLUMN limit_break smallint DEFAULT 4,
            ADD COLUMN level smallint DEFAULT 50,
            ADD COLUMN experience int DEFAULT 0;
        ALTER TABLE trainer_trainees
            ADD COLUMN talent_level smallint DEFAULT 3,
            ADD COLUMN rarity smallint DEFAULT 4,
            ADD COLUMN hint_levels jsonb DEFAULT '[{"skill_id":202051,"level":1,"private":"secret"}]';
        ALTER TABLE trainer_gacha_pulls
            ADD COLUMN item_id int DEFAULT 10001,
            ADD COLUMN pull_uid text DEFAULT 'secret',
            ADD COLUMN is_pickup boolean DEFAULT false,
            ADD COLUMN pity_count int;
        INSERT INTO trainer_gacha_pulls (account_id, banner_id, gacha_type, rarity, pull_uid)
            VALUES ('1',11,'support',3,'secret-2'), ('1',11,'support',1,'secret-3');
        CREATE TEMP TABLE races (
            replay_id uuid DEFAULT gen_random_uuid(),
            account_id text,
            race_kind text,
            race_id bigint DEFAULT 12,
            cm_id int DEFAULT 1,
            round_no smallint DEFAULT 2,
            race_num smallint,
            room_id bigint,
            course_id int,
            random_seed int,
            recorded_at timestamptz DEFAULT now(),
            has_overview boolean NOT NULL DEFAULT true,
            race_instance_id int,
            distance smallint,
            runner_count smallint,
            won boolean,
            best_rank smallint DEFAULT 2,
            best_card_id int,
            winner_card_id int,
            margin_ms int,
            average_finish_ms int,
            lineup_card_ids int[] DEFAULT ARRAY[123],
            lineup_ranks smallint[],
            rounds smallint,
            total_score int,
            own_gates smallint[],
            extra jsonb DEFAULT '{"summary":{"note":"secret"},"summary_omit":["cm_id"],"overview":{"viewer":"secret"}}',
            share_id text,
            visibility text,
            redact_trainer bool,
            auto_shared bool NOT NULL DEFAULT false
        );
        INSERT INTO races (account_id, race_kind, share_id, visibility, redact_trainer)
            VALUES ('1','cm','playable','public',false), ('1','cm','hidden','private',false),
                   ('1','cm','redacted','public',true), ('1','cm','link','unlisted',false),
                   ('1','cm',NULL,'public',false), ('3','cm','other','public',false);
        UPDATE careers
        SET blue_stars = 3,
            extra = '{"sparks":{"blue_stars":3,"private":"secret","factors":[{"factor_id":103,"note":"secret"}]}}'::jsonb
        WHERE share_id IN ('share1','restricted');
        "#,
    )
    .execute(&db)
    .await?;
    Ok((app, viewer, db))
}

#[tokio::test]
#[ignore = "uses temporary tables in a local PostgreSQL database"]
async fn public_collection_exposes_only_display_fields_to_a_different_trainer() -> anyhow::Result<()>
{
    let (app, viewer, _) = collection().await?;
    let read = |path| send(app.clone(), "GET", path, session_of(viewer), None);

    let trainees = read("/trainees/public/1").await;
    assert_eq!(trainees.status, StatusCode::OK, "{}", trainees.body);
    assert_eq!(
        trainees.body,
        json!([{
            "card_id":30, "rarity":4, "talent_level":3, "hint_levels":[{"skill_id":202051,"level":1}]
        }])
    );
    let jp = read("/trainees/public/1?region=jp").await;
    assert_eq!(jp.body[0]["card_id"], 44);
    assert_eq!(read("/roster/public/1").await.body, json!([]));
    let roster = read("/roster/public/1?region=jp").await;
    assert_eq!(
        roster.body,
        json!([{
            "support_card_id":10, "level":50, "limit_break":4, "experience":0
        }])
    );

    let pulls = read("/gacha/public/1?limit=1").await;
    assert_eq!(pulls.status, StatusCode::OK, "{}", pulls.body);
    assert_eq!(pulls.body["summary"]["total_pulls"], 3);
    assert_eq!(pulls.body["pulls"][0]["pull_uid"], "1");
    assert!(!pulls.body.to_string().contains("secret"));
    let next = read("/gacha/public/1?offset=1&limit=1").await;
    assert_eq!(next.body["pulls"][0]["pull_uid"], "2");
    let filtered = read("/gacha/public/1?banner_id=10").await;
    assert_eq!(filtered.body["summary"]["total_pulls"], 1);

    let replays = read("/replays/public/1?race_kind=cm").await;
    assert_eq!(replays.status, StatusCode::OK, "{}", replays.body);
    assert_eq!(replays.body.as_array().unwrap().len(), 2);
    assert!(Uuid::parse_str(replays.body[0]["share_id"].as_str().unwrap()).is_ok());
    assert_eq!(
        replays.body[0]["summary"],
        json!({
            "round_no":2, "overview":{"best_rank":2,"lineup_card_ids":[123]}
        })
    );
    assert!(!replays.body.to_string().contains("secret"));
    assert_eq!(
        read("/replays/public/1?race_kind=loh").await.body,
        json!([])
    );
    for path in [
        "/trainees/1",
        "/roster/1",
        "/gacha/1",
        "/replays/1",
        "/luck/1?kind=pulls",
        "/training-logs/1",
    ] {
        assert_eq!(read(path).await.status, StatusCode::FORBIDDEN, "{path}");
    }

    Ok(())
}

#[tokio::test]
#[ignore = "uses temporary tables in a local PostgreSQL database"]
async fn rolling_results_only_include_visible_runs_and_exclude_owner_metadata() -> anyhow::Result<()>
{
    let (app, viewer, db) = collection().await?;
    let read = |path| send(app.clone(), "GET", path, session_of(viewer), None);

    sqlx::raw_sql(
        "CREATE TEMP TABLE trainer_run_region_rollup AS
         SELECT '1'::text AS account_id, 1 AS scenario_id, 'manual'::text AS run_mode,
                'global'::text AS region, 99::bigint AS blue_recorded_count,
                50::bigint AS blue_3star_count, 0::bigint AS pink_recorded_count,
                0::bigint AS pink_3star_count",
    )
    .execute(&db)
    .await?;

    let luck = read("/luck/public/1?kind=training").await;
    assert_eq!(luck.status, StatusCode::OK, "{}", luck.body);
    assert_eq!(luck.body["personal"][0]["attempts"], 1);
    let runs = read("/luck/public/1/runs").await;
    assert_eq!(runs.status, StatusCode::OK, "{}", runs.body);
    let rows = runs.body.as_array().unwrap();
    assert_eq!(rows.len(), 5);
    let share1_id: Uuid = sqlx::query_scalar("SELECT run_id FROM careers WHERE share_id='share1'")
        .fetch_one(&db)
        .await?;
    let share1_str = share1_id.to_string();
    let full = rows
        .iter()
        .find(|row| row["reference"] == share1_str)
        .unwrap();
    assert_eq!(
        full["sparks"],
        json!({"blue_stars":3,"factors":[{"factor_id":103}]})
    );
    assert_eq!(full["deck"], json!([30028, 30001]));
    assert!(full.get("run_id").is_none());
    assert!(!runs.body.to_string().contains("secret"));

    sqlx::query("INSERT INTO user_privacy_settings VALUES ('1',false,'{runs}')")
        .execute(&db)
        .await?;
    for path in [
        "/luck/public/1/runs",
        "/training-logs?trainer=Player%201",
        "/rankings?board=runs&trainer=Player%201",
    ] {
        let response = read(path).await;
        assert_eq!(response.body, json!([]), "{path}");
    }
    assert_eq!(
        read("/luck/public/1?kind=training").await.body["personal"],
        json!([])
    );
    assert_eq!(
        read("/training-history/public/1?ids=share1").await.body,
        json!({})
    );

    Ok(())
}

#[tokio::test]
#[ignore = "uses temporary tables in a local PostgreSQL database"]
async fn collection_controls_apply_to_each_visitor_endpoint() -> anyhow::Result<()> {
    let (app, viewer, db) = collection().await?;
    let routes = [
        ("trainees", "/trainees/public/1"),
        ("support_cards", "/roster/public/1"),
        ("pulls", "/gacha/public/1"),
        ("pulls", "/luck/public/1?kind=pulls"),
        ("runs", "/training-logs/public/1"),
        ("rolling_luck", "/luck/public/1?kind=training"),
        ("rolling_luck", "/luck/public/1/runs"),
        ("rolling_luck", "/training-history/public/1?ids=restricted"),
        ("replays", "/replays/public/1"),
    ];

    sqlx::query("INSERT INTO user_privacy_settings VALUES ('1',false,'{}')")
        .execute(&db)
        .await?;
    for (key, path) in routes {
        let anon = send(app.clone(), "GET", path, None, None).await;
        assert_eq!(anon.status, StatusCode::UNAUTHORIZED, "{path}");
        let no_companion = send(app.clone(), "GET", path, session_of(Uuid::new_v4()), None).await;
        assert_eq!(no_companion.status, StatusCode::FORBIDDEN, "{path}");

        sqlx::query(
            "UPDATE user_privacy_settings SET hidden_sections=ARRAY[$1::text] WHERE account_id='1'",
        )
        .bind(key)
        .execute(&db)
        .await?;
        let hidden = send(app.clone(), "GET", path, session_of(viewer), None).await;
        assert_eq!(hidden.status, StatusCode::FORBIDDEN, "{path}");

        sqlx::query("UPDATE user_privacy_settings SET hidden_sections='{}' WHERE account_id='1'")
            .execute(&db)
            .await?;
        let visible = send(app.clone(), "GET", path, session_of(viewer), None).await;
        assert_eq!(visible.status, StatusCode::OK, "{path} {}", visible.body);
    }

    sqlx::query("UPDATE user_privacy_settings SET profile_hidden=true WHERE account_id='1'")
        .execute(&db)
        .await?;
    for (_, path) in routes {
        let hidden = send(app.clone(), "GET", path, session_of(viewer), None).await;
        assert_eq!(hidden.status, StatusCode::FORBIDDEN, "{path}");
    }

    Ok(())
}
