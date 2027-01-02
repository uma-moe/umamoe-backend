use super::{protected_router, state_with};
use crate::handlers::test_support::{insert_user, send, session_of, TestSchema};
use serde_json::{json, Value};
use sqlx::PgPool;
use uuid::Uuid;

const CUTOVER_MIGRATION: &str =
    include_str!("../../../../migrations/20270101010000_cutover_writes_to_careers_and_races.sql");

async fn fixture() -> anyhow::Result<TestSchema> {
    let schema = TestSchema::create().await?;
    for sql in [
        "CREATE TABLE team_stadium (
             trainer_id varchar(255), trained_chara_id int, card_id bigint, scenario_id int,
             speed int, stamina int, power int, guts int, wiz int, rank_score int);
         CREATE TABLE roombot_lobby_trained_charas (
             viewer_id bigint, trained_chara_id bigint, trained_chara jsonb);
         INSERT INTO team_stadium VALUES ('42', 7, 100101, 4, 1200, 800, 1000, 400, 1100, 15000);",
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
        sqlx::raw_sql(sql).execute(&schema.db).await?;
    }
    Ok(schema)
}

#[derive(Clone)]
struct Run {
    id: Uuid,
    region: &'static str,
    veteran: i64,
    speed: i16,
    rank_score: Option<i32>,
}

fn honest_run() -> Run {
    Run {
        id: Uuid::new_v4(),
        region: "global",
        veteran: 7,
        speed: 1200,
        rank_score: Some(15000),
    }
}

async fn upload(db: &PgPool, run: &Run) -> sqlx::Result<()> {
    sqlx::query(
        "INSERT INTO careers(run_id, account_id, region, trained_chara_id, card_id, scenario_id,
            run_mode, status, speed, stamina, power, guts, wit, rank_score)
         VALUES($1, '42', $2, $3, 100101, 4, 'independent', 'completed', $4, 800, 1000, 400, 1100, $5)
         ON CONFLICT (run_id) DO UPDATE SET region=EXCLUDED.region, speed=EXCLUDED.speed,
            trained_chara_id=EXCLUDED.trained_chara_id, rank_score=EXCLUDED.rank_score",
    )
    .bind(run.id)
    .bind(run.region)
    .bind(run.veteran)
    .bind(run.speed)
    .bind(run.rank_score)
    .execute(db)
    .await?;
    Ok(())
}

async fn status(db: &PgPool, run: &Run) -> sqlx::Result<String> {
    sqlx::query_scalar("SELECT bot_verification FROM careers WHERE run_id=$1")
        .bind(run.id)
        .fetch_one(db)
        .await
}

async fn uploaded_status(db: &PgPool, run: &Run) -> sqlx::Result<String> {
    upload(db, run).await?;
    status(db, run).await
}

fn bot_veteran(id: i64, speed: i32) -> Value {
    json!({"viewer_id": 42, "trained_chara_id": id, "card_id": 100101, "scenario_id": 4,
        "speed": speed, "stamina": 800, "power": 1000, "guts": 400, "wiz": 1100, "rank_score": 15000})
}

async fn bot_reads(db: &PgPool, veterans: Value) -> sqlx::Result<i64> {
    sqlx::query_scalar("SELECT record_bot_veterans($1)")
        .bind(veterans)
        .fetch_one(db)
        .await
}

#[tokio::test]
#[ignore = "uses a disposable schema in a local PostgreSQL database"]
async fn bot_triggers_preserve_security_definer_and_detach_from_legacy_tables() -> anyhow::Result<()>
{
    let schema = fixture().await?;
    let db = &schema.db;

    for fn_name in ["set_run_bot_verification", "count_run_mismatch"] {
        let (secdef, config): (bool, Option<Vec<String>>) = sqlx::query_as(
            "SELECT p.prosecdef, p.proconfig
             FROM pg_proc p
             JOIN pg_namespace n ON n.oid = p.pronamespace
             WHERE n.nspname = current_schema() AND p.proname = $1",
        )
        .bind(fn_name)
        .fetch_one(db)
        .await?;
        assert!(secdef, "{fn_name} must be SECURITY DEFINER");
        let has_search_path = config
            .unwrap_or_default()
            .iter()
            .any(|entry| entry.starts_with("search_path="));
        assert!(has_search_path, "{fn_name} must pin search_path");
    }

    let legacy_triggers: i64 = sqlx::query_scalar(
        "SELECT COUNT(*)
         FROM pg_trigger t
         JOIN pg_class c ON c.oid = t.tgrelid
         JOIN pg_namespace n ON n.oid = c.relnamespace
         WHERE n.nspname = current_schema()
           AND c.relname IN ('training_runs', 'race_replays')
           AND NOT t.tgisinternal",
    )
    .fetch_one(db)
    .await?;
    assert_eq!(legacy_triggers, 0);

    schema.drop().await
}

#[tokio::test]
#[ignore = "uses a disposable schema in a local PostgreSQL database"]
async fn uploads_are_compared_with_stored_bot_data() -> anyhow::Result<()> {
    let schema = fixture().await?;
    let db = &schema.db;
    let run = honest_run();

    assert_eq!(uploaded_status(db, &run).await?, "verified");
    for (case, changed, expected) in [
        (
            "other stats",
            Run {
                speed: 1201,
                ..honest_run()
            },
            "mismatch",
        ),
        (
            "other score",
            Run {
                rank_score: Some(1),
                ..honest_run()
            },
            "mismatch",
        ),
        (
            "missing score",
            Run {
                rank_score: None,
                ..honest_run()
            },
            "unseen",
        ),
        (
            "unknown veteran",
            Run {
                veteran: 8,
                ..honest_run()
            },
            "unseen",
        ),
        (
            "JP has no bots",
            Run {
                region: "jp",
                ..honest_run()
            },
            "unseen",
        ),
    ] {
        assert_eq!(uploaded_status(db, &changed).await?, expected, "{case}");
    }

    let mut incomplete = bot_veteran(8, 1200);
    incomplete.as_object_mut().unwrap().remove("scenario_id");
    for (id, capture) in [(8, incomplete), (9, bot_veteran(9, 1200))] {
        sqlx::query("INSERT INTO roombot_lobby_trained_charas VALUES (42, $1, $2)")
            .bind(id)
            .bind(capture)
            .execute(db)
            .await?;
    }
    let partial = Run {
        veteran: 8,
        ..honest_run()
    };
    let captured = Run {
        veteran: 9,
        ..honest_run()
    };
    assert_eq!(uploaded_status(db, &partial).await?, "unseen");
    assert_eq!(uploaded_status(db, &captured).await?, "verified");
    schema.drop().await
}

#[tokio::test]
#[ignore = "uses a disposable schema in a local PostgreSQL database"]
async fn verified_survives_a_team_change_but_not_a_changed_run() -> anyhow::Result<()> {
    let schema = fixture().await?;
    let db = &schema.db;
    let run = honest_run();
    upload(db, &run).await?;

    sqlx::query("DELETE FROM team_stadium").execute(db).await?;
    assert_eq!(uploaded_status(db, &run).await?, "verified");

    let faked = Run { speed: 1999, ..run };
    assert_eq!(uploaded_status(db, &faked).await?, "unseen");
    schema.drop().await
}

#[tokio::test]
#[ignore = "uses a disposable schema in a local PostgreSQL database"]
async fn new_bot_reads_settle_unseen_runs_without_publishing_them() -> anyhow::Result<()> {
    let schema = fixture().await?;
    let db = &schema.db;
    let [honest, faked, japanese] =
        [(20, "global"), (21, "global"), (20, "jp")].map(|(veteran, region)| Run {
            veteran,
            region,
            ..honest_run()
        });
    for run in [&honest, &faked, &japanese] {
        assert_eq!(uploaded_status(db, run).await?, "unseen");
    }

    let team = json!([
        bot_veteran(20, 1200),
        bot_veteran(21, 900),
        bot_veteran(22, 900)
    ]);
    assert_eq!(bot_reads(db, team.clone()).await?, 2);
    assert_eq!(status(db, &honest).await?, "verified");
    assert_eq!(status(db, &faked).await?, "mismatch");
    assert_eq!(status(db, &japanese).await?, "unseen");
    assert_eq!(
        bot_reads(db, team).await?,
        0,
        "settled runs stay as they are"
    );

    let exposed: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM careers WHERE visibility <> 'private' OR share_id IS NOT NULL",
    )
    .fetch_one(db)
    .await?;
    assert_eq!(exposed, 0);
    schema.drop().await
}

#[tokio::test]
#[ignore = "uses a disposable schema in a local PostgreSQL database"]
async fn repeated_mismatches_flag_the_uploader_once_per_run() -> anyhow::Result<()> {
    let schema = fixture().await?;
    let db = &schema.db;

    let review = || {
        sqlx::query_as::<_, (i32, bool)>(
            "SELECT mismatch_count, needs_review FROM companion_uploader_reviews
             WHERE account_id='42'",
        )
        .fetch_optional(db)
    };
    assert_eq!(review().await?, None);

    let first = Run {
        speed: 1,
        ..honest_run()
    };
    upload(db, &first).await?;
    upload(db, &first).await?;
    assert_eq!(review().await?, Some((1, false)));

    upload(
        db,
        &Run {
            speed: 2,
            ..honest_run()
        },
    )
    .await?;
    assert_eq!(review().await?, Some((2, false)));

    upload(
        db,
        &Run {
            veteran: 30,
            ..honest_run()
        },
    )
    .await?;
    bot_reads(db, json!([bot_veteran(30, 900)])).await?;
    assert_eq!(review().await?, Some((3, true)));

    sqlx::query("DELETE FROM careers").execute(db).await?;
    assert_eq!(
        review().await?,
        Some((3, true)),
        "deleting runs keeps the flag"
    );
    schema.drop().await
}

#[tokio::test]
#[ignore = "uses a disposable schema in a local PostgreSQL database"]
async fn a_run_from_before_the_check_is_verified_by_the_bots() -> anyhow::Result<()> {
    let schema = fixture().await?;
    let db = &schema.db;
    let owner = insert_user(db, "Trainer").await?;
    sqlx::query(
        "INSERT INTO linked_accounts(account_id, user_id, verification_status)
         VALUES('42', $1, 'verified')",
    )
    .bind(owner)
    .execute(db)
    .await?;
    let run = honest_run();
    upload(db, &run).await?;
    sqlx::query("UPDATE careers SET received_at = NULL WHERE run_id = $1")
        .bind(run.id)
        .execute(db)
        .await?;

    let app = protected_router().with_state(state_with(db.clone()));
    let list = send(app.clone(), "GET", "/runs/42", session_of(owner), None).await;
    assert_eq!(list.body[0]["verification"], "verified");
    assert_eq!(list.body[0]["bot_verification"], Value::Null);
    let path = format!("/runs/42/{}", run.id);
    let detail = send(app, "GET", &path, session_of(owner), None).await;
    assert_eq!(detail.body["verification"], "verified");
    schema.drop().await
}
