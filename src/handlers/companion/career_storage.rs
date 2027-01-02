use chrono::NaiveDate;
use serde_json::{json, Map, Value};
use uuid::Uuid;

#[cfg_attr(not(test), allow(dead_code))]
pub(crate) fn rebuild_final_stats(
    speed: Option<i16>,
    stamina: Option<i16>,
    power: Option<i16>,
    guts: Option<i16>,
    wit: Option<i16>,
    extra: Option<&Value>,
) -> Value {
    if let Some(raw) = extra.and_then(|obj| obj.get("final_stats")) {
        return raw.clone();
    }

    let mut map = Map::new();
    if let Some(v) = speed {
        map.insert("speed".into(), Value::from(v));
    }
    if let Some(v) = stamina {
        map.insert("stamina".into(), Value::from(v));
    }
    if let Some(v) = power {
        map.insert("power".into(), Value::from(v));
    }
    if let Some(v) = guts {
        map.insert("guts".into(), Value::from(v));
    }
    if let Some(v) = wit {
        map.insert("wit".into(), Value::from(v));
    }
    Value::Object(map)
}

#[cfg_attr(not(test), allow(dead_code))]
pub(crate) fn rebuild_deck(deck_card_ids: &[i32], extra: Option<&Value>) -> Value {
    if let Some(raw) = extra.and_then(|obj| obj.get("deck")) {
        return raw.clone();
    }
    Value::Array(deck_card_ids.iter().copied().map(Value::from).collect())
}

#[cfg_attr(not(test), allow(dead_code))]
#[allow(clippy::too_many_arguments)]
pub(crate) fn rebuild_sparks(
    blue_type: Option<&str>,
    blue_stars: Option<i16>,
    pink_type: Option<&str>,
    pink_stars: Option<i16>,
    green_stars: Option<i16>,
    white_count: Option<i16>,
    sparks_3star: Option<i16>,
    factor_ids: Option<&[i32]>,
    factor_levels: Option<&[i16]>,
    extra: Option<&Value>,
) -> Value {
    if let Some(raw) = extra.and_then(|obj| obj.get("sparks")) {
        return raw.clone();
    }

    let mut map = Map::new();
    if let Some(v) = blue_type {
        map.insert("blue_stat".into(), Value::from(v));
    }
    if let Some(v) = blue_stars {
        map.insert("blue_stars".into(), Value::from(v));
    }
    if let Some(v) = pink_type {
        map.insert("pink_type".into(), Value::from(v));
    }
    if let Some(v) = pink_stars {
        map.insert("pink_stars".into(), Value::from(v));
    }
    if let Some(v) = green_stars {
        map.insert("green_stars".into(), Value::from(v));
    }
    if let Some(v) = white_count {
        map.insert("white_count".into(), Value::from(v));
    }
    if let Some(v) = sparks_3star {
        map.insert("total_3star_count".into(), Value::from(v));
    }
    if let (Some(ids), Some(levels)) = (factor_ids, factor_levels) {
        let factors: Vec<Value> = ids
            .iter()
            .zip(levels.iter())
            .map(|(&fid, &lvl)| json!({ "factor_id": fid, "level": lvl }))
            .collect();
        map.insert("factors".into(), Value::Array(factors));
    }
    Value::Object(map)
}

#[cfg_attr(not(test), allow(dead_code))]
pub(crate) fn career_log_key(
    account_id: &str,
    run_mode: &str,
    file_month: Option<NaiveDate>,
    run_id: Uuid,
    file_format: i16,
) -> Option<String> {
    if file_format != 1 {
        return None;
    }
    let month = file_month?;
    Some(format!(
        "u/{account_id}/runs/{run_mode}/{}/{run_id}/log.json.zst",
        month.format("%Y-%m")
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::handlers::{
        companion::protected_router,
        test_support::{insert_user, send, session_of, state_with, TestSchema},
    };
    use axum::http::StatusCode;
    use chrono::{DateTime, Utc};
    use sqlx::Row;

    const CAREERS_MIGRATION: &str =
        include_str!("../../../migrations/20261231010000_careers_and_career_checks.sql");

    async fn setup_career_schema() -> anyhow::Result<TestSchema> {
        let schema = TestSchema::create().await?;
        for sql in [
            "CREATE TABLE IF NOT EXISTS team_stadium (
                 trainer_id VARCHAR(255),
                 trained_chara_id INT,
                 card_id BIGINT,
                 scenario_id INT,
                 speed INT,
                 stamina INT,
                 power INT,
                 guts INT,
                 wiz INT,
                 rank_score INT
             );",
            include_str!("../../../migrations/20261202000001_add_companion_tables.sql"),
            include_str!(
                "../../../migrations/20261202000002_training_runs_turn_folders_and_mode_separation.sql"
            ),
            include_str!("../../../migrations/20261207000000_add_trainer_trainees.sql"),
            include_str!("../../../migrations/20261207030000_add_inventory_source.sql"),
            include_str!("../../../migrations/20261223000000_cm_win_rates.sql"),
            include_str!(
                "../../../migrations/20261223010001_companion_normalized_columns_and_indexes.sql"
            ),
            include_str!(
                "../../../migrations/20261223010002_companion_rollups_and_derived_tables.sql"
            ),
            include_str!("../../../migrations/20261223010003_training_run_log_scores.sql"),
            include_str!("../../../migrations/20261223020004_record_sharing.sql"),
            include_str!("../../../migrations/20261223030001_uuid_direct_record_sharing.sql"),
            include_str!("../../../migrations/20261224000000_training_run_saved_turns.sql"),
            include_str!("../../../migrations/20261225000000_bot_verified_runs.sql"),
            include_str!("../../../migrations/20261227000001_signed_companion_records.sql"),
            include_str!("../../../migrations/20261227100000_live_run_checks.sql"),
            CAREERS_MIGRATION,
            CAREERS_MIGRATION,
        ] {
            sqlx::raw_sql(sql).execute(&schema.db).await?;
        }
        Ok(schema)
    }

    #[test]
    fn reconstructs_normal_and_missing_and_extra_career_json() {
        assert_eq!(
            rebuild_final_stats(
                Some(1200),
                Some(800),
                Some(1000),
                Some(500),
                Some(900),
                None
            ),
            json!({"speed": 1200, "stamina": 800, "power": 1000, "guts": 500, "wit": 900})
        );
        assert_eq!(
            rebuild_final_stats(None, None, None, None, None, None),
            json!({})
        );
        assert_eq!(
            rebuild_final_stats(
                Some(1200),
                None,
                None,
                None,
                Some(900),
                Some(&json!({"final_stats": [1200, 800, 1000, 500, 900]})),
            ),
            json!([1200, 800, 1000, 500, 900])
        );

        assert_eq!(rebuild_deck(&[30001, 30002], None), json!([30001, 30002]));
        assert_eq!(rebuild_deck(&[], None), json!([]));
        assert_eq!(
            rebuild_deck(&[30001], Some(&json!({"deck": [{"id": 30001, "lb": 4}]})),),
            json!([{"id": 30001, "lb": 4}])
        );

        assert_eq!(
            rebuild_sparks(None, None, None, None, None, None, None, None, None, None),
            json!({})
        );
        assert_eq!(
            rebuild_sparks(
                Some("speed"),
                Some(3),
                Some("mile"),
                Some(2),
                Some(1),
                Some(5),
                Some(2),
                Some(&[103, 200101]),
                Some(&[3, 1]),
                None,
            ),
            json!({
                "blue_stat": "speed",
                "blue_stars": 3,
                "pink_type": "mile",
                "pink_stars": 2,
                "green_stars": 1,
                "white_count": 5,
                "total_3star_count": 2,
                "factors": [
                    {"factor_id": 103, "level": 3},
                    {"factor_id": 200101, "level": 1}
                ]
            })
        );
        assert_eq!(
            career_log_key(
                "123456",
                "manual",
                NaiveDate::from_ymd_opt(2026, 12, 1),
                Uuid::nil(),
                1,
            ),
            Some(
                "u/123456/runs/manual/2026-12/00000000-0000-0000-0000-000000000000/log.json.zst"
                    .into()
            )
        );
        assert_eq!(
            career_log_key(
                "123456",
                "manual",
                NaiveDate::from_ymd_opt(2026, 12, 1),
                Uuid::nil(),
                0,
            ),
            None
        );
    }

    #[tokio::test]
    #[ignore = "requires ACCOUNT_TEST_DATABASE_URL"]
    async fn careers_migration_trigger_and_delete_work_end_to_end() -> anyhow::Result<()> {
        let schema = setup_career_schema().await?;
        let db = &schema.db;

        let timestamp_precisions: Vec<(String, String, Option<i32>)> = sqlx::query_as(
            "SELECT table_name, column_name, datetime_precision
             FROM information_schema.columns
             WHERE table_schema = current_schema()
               AND table_name IN ('careers', 'career_checks')
               AND data_type = 'timestamp with time zone'
             ORDER BY table_name, column_name",
        )
        .fetch_all(db)
        .await?;
        assert_eq!(timestamp_precisions.len(), 9);
        for (table, column, precision) in &timestamp_precisions {
            assert_eq!(
                *precision,
                Some(0),
                "{table}.{column} must be TIMESTAMPTZ(0)"
            );
        }

        let indexes: Vec<String> = sqlx::query_scalar(
            "SELECT indexname
             FROM pg_indexes
             WHERE schemaname = current_schema()
               AND tablename IN ('careers', 'career_checks')
             ORDER BY indexname",
        )
        .fetch_all(db)
        .await?;
        for expected in [
            "idx_careers_account",
            "idx_careers_veteran",
            "idx_careers_share",
            "idx_careers_public_recent",
            "idx_careers_public_best",
            "idx_careers_public_card_recent",
            "idx_careers_public_card_best",
            "idx_careers_public_deck",
            "idx_careers_log_scores",
            "idx_careers_removable",
            "idx_career_checks_due",
            "idx_career_checks_prints",
        ] {
            assert!(
                indexes.iter().any(|name| name == expected),
                "missing index {expected}"
            );
        }

        let account = "123456789012";
        let other_account = "999888777666";

        sqlx::query(
            "INSERT INTO veteran_characters (
                 account_id, trained_chara_id, card_id, scenario_id, support_card_list
             ) VALUES ($1, 7001, 100101, 4, $2)",
        )
        .bind(account)
        .bind(json!([
            {"support_card_id": 30002, "limit_break_count": 2},
            {"support_card_id": 30004, "limit_break_count": 4}
        ]))
        .execute(db)
        .await?;

        let normal_id = Uuid::new_v4();
        let normal_stats =
            json!({"speed": 1200, "stamina": 850, "power": 1100, "guts": 500, "wit": 950});
        let normal_deck = json!([30001, 30002, 30003, 30004, 30005, 30006]);
        let normal_sparks = json!({
            "blue_stat": "speed",
            "blue_stars": 3,
            "pink_type": "mile",
            "pink_stars": 2,
            "green_stars": 2,
            "white_count": 7,
            "total_3star_count": 2,
            "factors": [
                {"factor_id": 103, "level": 3},
                {"factor_id": 200101, "level": 1}
            ]
        });
        let normal_metrics = json!({
            "fans": 325000,
            "races_run": 16,
            "unspent_sp": 1420
        });
        let normal_log_key = format!("u/{account}/runs/manual/2026-12/{normal_id}/log.json.zst");

        sqlx::query(
            "INSERT INTO training_runs (
                 run_id, account_id, region, run_mode, status, scenario_id, card_id,
                 trained_chara_id, has_turn_log, turn_count, last_turn,
                 r2_log_key, r2_size_bytes, rank_score, luck_score,
                 speed, stamina, power, guts, wit,
                 deck_card_ids, deck_limit_breaks, talent_level, final_skill_ids,
                 final_stats, deck, sparks, summary_metrics,
                 blue_stars, pink_stars, signed, log_verdict, log_findings,
                 saved_turns, compaction_due, log_check, log_prints,
                 share_id, visibility, share_scope
             ) VALUES (
                 $1, $2, 'global', 'manual', 'completed', 4, 100101,
                 7001, TRUE, 72, 72,
                 $3, 45678, 18500, 1.25,
                 1200, 850, 1100, 500, 950,
                 $4, $5, 5, $6,
                 $7, $8, $9, $10,
                 3, 2, TRUE, 'passed', ARRAY['ok'],
                 $11, NOW(), $12, $13,
                 'share-normal', 'public', 'full_replay'
             )",
        )
        .bind(normal_id)
        .bind(account)
        .bind(&normal_log_key)
        .bind(vec![30001_i32, 30002, 30003, 30004, 30005, 30006])
        .bind(vec![4_i16, 2, 3, 4, 1, 0])
        .bind(vec![200101_i32, 200201])
        .bind(&normal_stats)
        .bind(&normal_deck)
        .bind(&normal_sparks)
        .bind(&normal_metrics)
        .bind(vec![1_i16, 2, 72])
        .bind(json!({"checked": true}))
        .bind(vec![101_i32, 202])
        .execute(db)
        .await?;

        let row = sqlx::query(
            "SELECT speed, stamina, power, guts, wit,
                    deck_card_ids, deck_limit_breaks, talent_level, final_skill_ids,
                    fans, races_run, unspent_sp,
                    blue_type, blue_stars, pink_type, pink_stars, green_stars, white_count, sparks_3star,
                    factor_ids, factor_levels, extra,
                    file_format, file_month, file_bytes
             FROM careers WHERE run_id = $1",
        )
        .bind(normal_id)
        .fetch_one(db)
        .await?;

        assert_eq!(row.get::<Option<Value>, _>("extra"), None);
        assert_eq!(row.get::<i16, _>("file_format"), 1);
        assert_eq!(
            row.get::<Option<NaiveDate>, _>("file_month"),
            NaiveDate::from_ymd_opt(2026, 12, 1)
        );
        assert_eq!(row.get::<Option<i32>, _>("file_bytes"), Some(45678));
        assert_eq!(row.get::<Option<i64>, _>("fans"), Some(325000));
        assert_eq!(row.get::<Option<i16>, _>("races_run"), Some(16));
        assert_eq!(row.get::<Option<i32>, _>("unspent_sp"), Some(1420));

        assert_eq!(
            rebuild_final_stats(
                row.get("speed"),
                row.get("stamina"),
                row.get("power"),
                row.get("guts"),
                row.get("wit"),
                row.get::<Option<Value>, _>("extra").as_ref(),
            ),
            normal_stats
        );
        assert_eq!(
            rebuild_deck(
                &row.get::<Vec<i32>, _>("deck_card_ids"),
                row.get::<Option<Value>, _>("extra").as_ref(),
            ),
            normal_deck
        );
        assert_eq!(
            rebuild_sparks(
                row.get::<Option<String>, _>("blue_type").as_deref(),
                row.get("blue_stars"),
                row.get::<Option<String>, _>("pink_type").as_deref(),
                row.get("pink_stars"),
                row.get("green_stars"),
                row.get("white_count"),
                row.get("sparks_3star"),
                row.get::<Option<Vec<i32>>, _>("factor_ids").as_deref(),
                row.get::<Option<Vec<i16>>, _>("factor_levels").as_deref(),
                row.get::<Option<Value>, _>("extra").as_ref(),
            ),
            normal_sparks
        );

        let check_row = sqlx::query(
            "SELECT saved_turns, pack_due, packing_until, rollup_counted, log_check, log_prints
             FROM career_checks WHERE run_id = $1",
        )
        .bind(normal_id)
        .fetch_one(db)
        .await?;
        assert_eq!(check_row.get::<Vec<i16>, _>("saved_turns"), vec![1, 2, 72]);
        assert!(check_row
            .get::<Option<DateTime<Utc>>, _>("pack_due")
            .is_some());
        assert_eq!(
            check_row.get::<Option<DateTime<Utc>>, _>("packing_until"),
            None
        );
        assert!(check_row.get::<bool, _>("rollup_counted"));
        assert_eq!(
            check_row.get::<Option<Value>, _>("log_check"),
            Some(json!({"checked": true}))
        );
        assert_eq!(
            check_row.get::<Option<Vec<i32>>, _>("log_prints"),
            Some(vec![101, 202])
        );

        sqlx::query(
            "UPDATE career_checks
             SET packing_until = NOW() + INTERVAL '5 minutes'
             WHERE run_id = $1",
        )
        .bind(normal_id)
        .execute(db)
        .await?;

        sqlx::query(
            "UPDATE training_runs
             SET historical_log_score = 88,
                 historical_log_score_runs = 420,
                 current_log_score = 91,
                 log_score_locked_at = NOW()
             WHERE run_id = $1",
        )
        .bind(normal_id)
        .execute(db)
        .await?;

        let (hist_score, hist_runs, curr_score, locked_at): (
            Option<i16>,
            Option<i32>,
            Option<i16>,
            Option<DateTime<Utc>>,
        ) = sqlx::query_as(
            "SELECT historical_log_score, historical_log_score_runs, current_log_score, log_score_locked_at
             FROM careers WHERE run_id = $1",
        )
        .bind(normal_id)
        .fetch_one(db)
        .await?;
        assert_eq!(hist_score, Some(88));
        assert_eq!(hist_runs, Some(420));
        assert_eq!(curr_score, Some(91));
        assert!(locked_at.is_some());

        sqlx::query(
            "UPDATE training_runs
             SET turn_count = 73,
                 saved_turns = ARRAY[1, 2, 72, 73]::smallint[],
                 updated_at = NOW()
             WHERE run_id = $1",
        )
        .bind(normal_id)
        .execute(db)
        .await?;

        let (turn_count, packing_until, saved_turns): (i16, Option<DateTime<Utc>>, Vec<i16>) =
            sqlx::query_as(
                "SELECT c.turn_count, k.packing_until, k.saved_turns
                 FROM careers c
                 JOIN career_checks k ON k.run_id = c.run_id
                 WHERE c.run_id = $1",
            )
            .bind(normal_id)
            .fetch_one(db)
            .await?;
        assert_eq!(turn_count, 73);
        assert!(packing_until.is_some());
        assert_eq!(saved_turns, vec![1, 2, 72, 73]);

        let old_id = Uuid::new_v4();
        let old_stats =
            json!({"speed": 1000, "stamina": 700, "power": 900, "guts": 400, "wiz": 850});
        let old_deck = json!([
            {"id": 30001, "lb": 4},
            {"support_card_id": 30002},
            {"card_id": 30003, "limit_break": 1}
        ]);
        let old_sparks = json!({
            "blue_stat": "stamina",
            "blue_stars": 2,
            "white_3star_count": 1
        });
        let old_metrics = json!({
            "fans": 210000,
            "total_races": 12,
            "skill_points": 450,
            "career_static": {
                "chara_info": {
                    "card_id": 100101,
                    "scenario_id": 4,
                    "support_card_array": [
                        {"support_card_id": 30003, "limit_break_count": 3}
                    ]
                }
            }
        });

        sqlx::query(
            "INSERT INTO training_runs (
                 run_id, account_id, region, run_mode, status, scenario_id, card_id,
                 trained_chara_id, has_turn_log, turn_count,
                 r2_prefix, r2_turns_prefix, final_stats, deck, sparks, summary_metrics
             ) VALUES (
                 $1, $2, 'global', 'manual', 'completed', 4, 100101,
                 7001, TRUE, 70,
                 $3, $4, $5, $6, $7, $8
             )",
        )
        .bind(old_id)
        .bind(account)
        .bind(format!("u/{account}/runs/manual/2026-10/{old_id}"))
        .bind(format!("u/{account}/runs/manual/2026-10/{old_id}/turns"))
        .bind(&old_stats)
        .bind(&old_deck)
        .bind(&old_sparks)
        .bind(&old_metrics)
        .execute(db)
        .await?;

        let old_row = sqlx::query(
            "SELECT speed, stamina, power, guts, wit,
                    deck_card_ids, deck_limit_breaks,
                    fans, races_run, unspent_sp,
                    blue_type, blue_stars, pink_type, pink_stars, green_stars, white_count, sparks_3star,
                    factor_ids, factor_levels, extra,
                    file_format, file_month
             FROM careers WHERE run_id = $1",
        )
        .bind(old_id)
        .fetch_one(db)
        .await?;
        assert_eq!(old_row.get::<Option<i16>, _>("wit"), Some(850));
        assert_eq!(
            old_row.get::<Vec<i32>, _>("deck_card_ids"),
            vec![30001, 30002, 30003]
        );
        assert_eq!(
            old_row.get::<Option<Vec<i16>>, _>("deck_limit_breaks"),
            Some(vec![4, 2, 3])
        );
        assert_eq!(old_row.get::<Option<i16>, _>("races_run"), Some(12));
        assert_eq!(old_row.get::<Option<i32>, _>("unspent_sp"), Some(450));
        assert_eq!(old_row.get::<i16, _>("file_format"), 0);
        assert_eq!(
            old_row.get::<Option<NaiveDate>, _>("file_month"),
            NaiveDate::from_ymd_opt(2026, 10, 1)
        );
        assert_eq!(
            rebuild_final_stats(
                old_row.get("speed"),
                old_row.get("stamina"),
                old_row.get("power"),
                old_row.get("guts"),
                old_row.get("wit"),
                old_row.get::<Option<Value>, _>("extra").as_ref(),
            ),
            old_stats
        );
        assert_eq!(
            rebuild_deck(
                &old_row.get::<Vec<i32>, _>("deck_card_ids"),
                old_row.get::<Option<Value>, _>("extra").as_ref(),
            ),
            old_deck
        );
        assert_eq!(
            rebuild_sparks(
                old_row.get::<Option<String>, _>("blue_type").as_deref(),
                old_row.get("blue_stars"),
                old_row.get::<Option<String>, _>("pink_type").as_deref(),
                old_row.get("pink_stars"),
                old_row.get("green_stars"),
                old_row.get("white_count"),
                old_row.get("sparks_3star"),
                old_row.get::<Option<Vec<i32>>, _>("factor_ids").as_deref(),
                old_row
                    .get::<Option<Vec<i16>>, _>("factor_levels")
                    .as_deref(),
                old_row.get::<Option<Value>, _>("extra").as_ref(),
            ),
            old_sparks
        );

        let array_stats_id = Uuid::new_v4();
        let array_stats = json!([1100, 900, 1000, 450, 750]);
        sqlx::query(
            "INSERT INTO training_runs (
                 run_id, account_id, region, run_mode, status, scenario_id,
                 has_turn_log, turn_count, r2_key, final_stats, deck, sparks, summary_metrics
             ) VALUES (
                 $1, $2, 'global', 'independent', 'completed', 4,
                 FALSE, 0, $3, $4, '[]'::jsonb, '{}'::jsonb, '{}'::jsonb
             )",
        )
        .bind(array_stats_id)
        .bind(account)
        .bind(format!(
            "u/{account}/runs/independent/2026-11/{array_stats_id}/meta.json.gz"
        ))
        .bind(&array_stats)
        .execute(db)
        .await?;

        let arr_row = sqlx::query(
            "SELECT speed, stamina, power, guts, wit, extra, file_month
             FROM careers WHERE run_id = $1",
        )
        .bind(array_stats_id)
        .fetch_one(db)
        .await?;
        assert_eq!(arr_row.get::<Option<i16>, _>("speed"), Some(1100));
        assert_eq!(arr_row.get::<Option<i16>, _>("wit"), Some(750));
        assert_eq!(
            arr_row.get::<Option<NaiveDate>, _>("file_month"),
            NaiveDate::from_ymd_opt(2026, 11, 1)
        );
        assert_eq!(
            rebuild_final_stats(
                arr_row.get("speed"),
                arr_row.get("stamina"),
                arr_row.get("power"),
                arr_row.get("guts"),
                arr_row.get("wit"),
                arr_row.get::<Option<Value>, _>("extra").as_ref(),
            ),
            array_stats
        );

        let missing_id = Uuid::new_v4();
        sqlx::query(
            "INSERT INTO training_runs (
                 run_id, account_id, region, run_mode, status, scenario_id,
                 has_turn_log, turn_count, r2_turns_prefix
             ) VALUES (
                 $1, $2, 'global', 'manual', 'in_progress', 4,
                 TRUE, 3, $3
             )",
        )
        .bind(missing_id)
        .bind(account)
        .bind(format!(
            "u/{account}/runs/manual/2026-12/{missing_id}/turns"
        ))
        .execute(db)
        .await?;

        let miss_row = sqlx::query(
            "SELECT speed, stamina, power, guts, wit,
                    deck_card_ids, deck_limit_breaks, fans, races_run, unspent_sp,
                    blue_type, blue_stars, pink_type, pink_stars, green_stars, white_count, sparks_3star,
                    factor_ids, factor_levels, rank_score, last_turn, extra
             FROM careers WHERE run_id = $1",
        )
        .bind(missing_id)
        .fetch_one(db)
        .await?;
        assert_eq!(miss_row.get::<Option<i16>, _>("speed"), None);
        assert_eq!(miss_row.get::<Option<i16>, _>("wit"), None);
        assert_eq!(miss_row.get::<Option<i64>, _>("fans"), None);
        assert_eq!(miss_row.get::<Option<i16>, _>("races_run"), None);
        assert_eq!(miss_row.get::<Option<i32>, _>("unspent_sp"), None);
        assert_eq!(miss_row.get::<Option<i16>, _>("blue_stars"), None);
        assert_eq!(miss_row.get::<Option<i16>, _>("green_stars"), None);
        assert_eq!(miss_row.get::<Option<i16>, _>("white_count"), None);
        assert_eq!(miss_row.get::<Option<i16>, _>("sparks_3star"), None);
        assert_eq!(miss_row.get::<Option<Vec<i32>>, _>("factor_ids"), None);
        assert_eq!(miss_row.get::<Option<Vec<i16>>, _>("factor_levels"), None);
        assert_eq!(miss_row.get::<Option<i32>, _>("rank_score"), None);
        assert_eq!(miss_row.get::<Option<i16>, _>("last_turn"), None);
        assert_eq!(miss_row.get::<Option<Value>, _>("extra"), None);
        assert_eq!(
            rebuild_final_stats(
                miss_row.get("speed"),
                miss_row.get("stamina"),
                miss_row.get("power"),
                miss_row.get("guts"),
                miss_row.get("wit"),
                None,
            ),
            json!({})
        );
        assert_eq!(
            rebuild_deck(&miss_row.get::<Vec<i32>, _>("deck_card_ids"), None),
            json!([])
        );
        assert_eq!(
            rebuild_sparks(None, None, None, None, None, None, None, None, None, None),
            json!({})
        );

        let broken_id = Uuid::new_v4();
        let broken_stats = json!({"speed": "bad", "wit": 9999999999_i64});
        let broken_deck = json!(["bad", {"card_id": -1}]);
        let broken_sparks = json!({
            "blue_stat": "a_very_long_string_exceeding_16_chars",
            "blue_stars": "bad",
            "factors": "not_an_array"
        });
        sqlx::query(
            "INSERT INTO training_runs (
                 run_id, account_id, region, run_mode, status, scenario_id,
                 has_turn_log, turn_count, r2_key, final_stats, deck, sparks, summary_metrics
             ) VALUES (
                 $1, $2, 'global', 'independent', 'completed', 4,
                 FALSE, 0, $3, $4, $5, $6, '{\"fans\": \"nope\", \"races_run\": 999999}'::jsonb
             )",
        )
        .bind(broken_id)
        .bind(account)
        .bind(format!(
            "u/{account}/runs/independent/invalid/{broken_id}/meta.json.gz"
        ))
        .bind(&broken_stats)
        .bind(&broken_deck)
        .bind(&broken_sparks)
        .execute(db)
        .await?;

        let broken_row = sqlx::query(
            "SELECT speed, wit, deck_card_ids, fans, races_run, blue_type, blue_stars, extra
             FROM careers WHERE run_id = $1",
        )
        .bind(broken_id)
        .fetch_one(db)
        .await?;
        assert_eq!(broken_row.get::<Option<i16>, _>("speed"), None);
        assert_eq!(broken_row.get::<Option<i16>, _>("wit"), None);
        assert!(broken_row.get::<Vec<i32>, _>("deck_card_ids").is_empty());
        assert_eq!(broken_row.get::<Option<i64>, _>("fans"), None);
        assert_eq!(broken_row.get::<Option<i16>, _>("races_run"), None);
        assert_eq!(broken_row.get::<Option<String>, _>("blue_type"), None);
        assert_eq!(broken_row.get::<Option<i16>, _>("blue_stars"), None);
        assert_eq!(
            rebuild_final_stats(
                None,
                None,
                None,
                None,
                None,
                broken_row.get::<Option<Value>, _>("extra").as_ref(),
            ),
            broken_stats
        );
        assert_eq!(
            rebuild_deck(
                &broken_row.get::<Vec<i32>, _>("deck_card_ids"),
                broken_row.get::<Option<Value>, _>("extra").as_ref(),
            ),
            broken_deck
        );
        assert_eq!(
            rebuild_sparks(
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                broken_row.get::<Option<Value>, _>("extra").as_ref(),
            ),
            broken_sparks
        );

        sqlx::query("DELETE FROM training_runs WHERE run_id = $1")
            .bind(broken_id)
            .execute(db)
            .await?;
        let broken_left: (i64, i64) = sqlx::query_as(
            "SELECT (SELECT COUNT(*) FROM careers WHERE run_id = $1),
                    (SELECT COUNT(*) FROM career_checks WHERE run_id = $1)",
        )
        .bind(broken_id)
        .fetch_one(db)
        .await?;
        assert_eq!(broken_left, (0, 0));

        let orphan_id = Uuid::new_v4();
        sqlx::query(
            "INSERT INTO careers (
                 run_id, account_id, region, run_mode, status, scenario_id,
                 created_at, updated_at, has_turn_log, turn_count, deck_card_ids,
                 signed, bot_verification, visibility, share_scope,
                 redact_trainer, auto_shared, sharing_decided
             ) VALUES (
                 $1, $2, 'global', 'manual', 'completed', 4,
                 NOW(), NOW(), TRUE, 10, '{}',
                 TRUE, 'unseen', 'private', 'summary_only',
                 FALSE, FALSE, TRUE
             )",
        )
        .bind(orphan_id)
        .bind(account)
        .execute(db)
        .await?;
        sqlx::query("INSERT INTO career_checks (run_id, rollup_counted) VALUES ($1, FALSE)")
            .bind(orphan_id)
            .execute(db)
            .await?;

        let other_id = Uuid::new_v4();
        sqlx::query(
            "INSERT INTO training_runs (
                 run_id, account_id, region, run_mode, status, scenario_id,
                 has_turn_log, turn_count, r2_key
             ) VALUES (
                 $1, $2, 'global', 'independent', 'completed', 4,
                 FALSE, 0, $3
             )",
        )
        .bind(other_id)
        .bind(other_account)
        .bind(format!(
            "u/{other_account}/runs/independent/2026-12/{other_id}/meta.json.gz"
        ))
        .execute(db)
        .await?;

        let user_id = insert_user(db, "owner").await?;
        sqlx::query(
            "INSERT INTO linked_accounts (user_id, account_id, verification_status, verification_method)
             VALUES ($1, $2, 'verified', 'comment')",
        )
        .bind(user_id)
        .bind(account)
        .execute(db)
        .await?;

        for sql in [
            include_str!("../../../migrations/20261223000002_replay_overviews.sql"),
            include_str!(
                "../../../migrations/20261223020001_race_replays_setup_and_sim_verification.sql"
            ),
            include_str!("../../../migrations/20261227110000_race_checks.sql"),
            include_str!("../../../migrations/20261231000000_races_and_race_setups.sql"),
            include_str!("../../../migrations/20261231020000_storage_copy_tables.sql"),
            include_str!("../../../migrations/20261231030000_career_races.sql"),
            include_str!(
                "../../../migrations/20270101010000_cutover_writes_to_careers_and_races.sql"
            ),
            include_str!(
                "../../../migrations/20270101010000_cutover_writes_to_careers_and_races.sql"
            ),
        ] {
            sqlx::raw_sql(sql).execute(db).await?;
        }

        let owner_race_id = Uuid::new_v4();
        let owner_race_key = format!("u/{account}/2026-12/{owner_race_id}.json.gz");
        sqlx::query(
            "INSERT INTO races (replay_id, account_id, race_kind, recording_key)
             VALUES ($1, $2, 'cm', $3)",
        )
        .bind(owner_race_id)
        .bind(account)
        .bind(&owner_race_key)
        .execute(db)
        .await?;
        sqlx::query("INSERT INTO race_setups (replay_id, format, setup) VALUES ($1, 1, $2)")
            .bind(owner_race_id)
            .bind(b"setup-bytes".as_slice())
            .execute(db)
            .await?;

        let other_race_id = Uuid::new_v4();
        let other_race_key = format!("u/{other_account}/2026-12/{other_race_id}.json.gz");
        sqlx::query(
            "INSERT INTO races (replay_id, account_id, race_kind, recording_key)
             VALUES ($1, $2, 'cm', $3)",
        )
        .bind(other_race_id)
        .bind(other_account)
        .bind(&other_race_key)
        .execute(db)
        .await?;

        let waiting_id = Uuid::new_v4();
        let waiting_key = format!("u/{account}/career-races/{waiting_id}.json.gz");
        sqlx::query(
            "INSERT INTO career_races_waiting (
                 replay_id, account_id, run_id, region, turn, race_id,
                 recorded_at, signed, recording_key
             ) VALUES ($1, $2, $3, 'global', 12, 1001, NOW(), TRUE, $4)",
        )
        .bind(waiting_id)
        .bind(account)
        .bind(normal_id)
        .bind(&waiting_key)
        .execute(db)
        .await?;

        let set_id = normal_id;
        let file_key = format!("career-races/2026-12/pack-{set_id}.races.zst");
        let file_id: i32 = sqlx::query_scalar(
            "INSERT INTO career_race_files (file_key, file_bytes, race_count)
             VALUES ($1, 128, 1) RETURNING file_id",
        )
        .bind(&file_key)
        .fetch_one(db)
        .await?;
        sqlx::query(
            "INSERT INTO career_race_sets (
                 set_id, account_id, is_career_known, region, recorded_at, signed,
                 replay_ids, turns, race_ids, ranks, file_id, block_offset, block_bytes
             ) VALUES (
                 $1, $2, TRUE, 'global', NOW(), TRUE,
                 ARRAY[$3]::uuid[], ARRAY[12]::smallint[], ARRAY[1001]::int[], ARRAY[1]::smallint[],
                 $4, 0, 128
             )",
        )
        .bind(set_id)
        .bind(account)
        .bind(waiting_id)
        .bind(file_id)
        .execute(db)
        .await?;

        let work_dir_root =
            std::env::temp_dir().join(format!("umamoe-delete-test-{}", Uuid::new_v4()));
        std::fs::create_dir_all(
            work_dir_root.join(format!("runs/u/{account}/runs/manual/2026-10")),
        )?;
        std::fs::create_dir_all(work_dir_root.join(format!("replays/u/{account}/2026-12")))?;
        std::fs::create_dir_all(work_dir_root.join(format!("replays/u/{account}/career-races")))?;
        std::fs::write(work_dir_root.join(".umapyon-work-dir"), b"ok")?;
        let owner_run_jsonl = work_dir_root.join(format!(
            "runs/u/{account}/runs/manual/2026-10/{old_id}.jsonl"
        ));
        let owner_replay_file = work_dir_root.join(format!("replays/{owner_race_key}"));
        let owner_waiting_file = work_dir_root.join(format!("replays/{waiting_key}"));
        std::fs::write(&owner_run_jsonl, b"{\"turn_doc\":{}}\n")?;
        std::fs::write(&owner_replay_file, b"replay")?;
        std::fs::write(&owner_waiting_file, b"waiting")?;

        let r2_store =
            std::sync::Arc::new(std::sync::Mutex::new(std::collections::HashSet::from([
                format!("runs/{normal_log_key}"),
                format!("runs/u/{account}/runs/manual/2026-10/{old_id}/run.json.gz"),
                format!("runs/u/{account}/runs/manual/2026-10/{old_id}/turns/turn-001.json.gz"),
                format!("replays/{owner_race_key}"),
                format!("replays/{waiting_key}"),
                format!("replays/{other_race_key}"),
            ])));
        let mock_r2_app = {
            use axum::{
                extract::{Path as AxumPath, Query as AxumQuery, State as AxumState},
                routing::get,
                Router,
            };
            use std::collections::{HashMap, HashSet};
            use std::sync::{Arc, Mutex};

            async fn list_objs(
                AxumState(store): AxumState<Arc<Mutex<HashSet<String>>>>,
                AxumPath(bucket): AxumPath<String>,
                AxumQuery(params): AxumQuery<HashMap<String, String>>,
            ) -> String {
                let prefix = params.get("prefix").map(String::as_str).unwrap_or("");
                let bucket_prefix = format!("{bucket}/");
                let mut keys: Vec<String> = store
                    .lock()
                    .unwrap()
                    .iter()
                    .filter_map(|full| full.strip_prefix(&bucket_prefix))
                    .filter(|key| key.starts_with(prefix))
                    .map(str::to_owned)
                    .collect();
                keys.sort_unstable();
                let mut xml = String::from("<ListBucketResult><IsTruncated>false</IsTruncated>");
                for key in keys {
                    xml.push_str("<Contents><Key>");
                    xml.push_str(&key);
                    xml.push_str("</Key></Contents>");
                }
                xml.push_str("</ListBucketResult>");
                xml
            }

            async fn delete_obj(
                AxumState(store): AxumState<Arc<Mutex<HashSet<String>>>>,
                AxumPath((bucket, key)): AxumPath<(String, String)>,
            ) -> StatusCode {
                store.lock().unwrap().remove(&format!("{bucket}/{key}"));
                StatusCode::NO_CONTENT
            }

            Router::new()
                .route("/:bucket", get(list_objs))
                .route("/:bucket/*key", axum::routing::delete(delete_obj))
                .with_state(r2_store.clone())
        };
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        let r2_server =
            tokio::spawn(async move { axum::serve(listener, mock_r2_app).await.unwrap() });

        let mut app_state = state_with(db.clone());
        app_state.work_dir = Some(std::sync::Arc::new(
            crate::handlers::companion::work_dir::WorkDir::new(work_dir_root.clone()),
        ));
        app_state.r2 = Some(std::sync::Arc::new(crate::r2::R2Client::with_config(
            crate::r2::R2Config {
                endpoint: format!("http://{addr}"),
                host: addr.to_string(),
                access_key_id: "AKIA".into(),
                secret_access_key: "SECRET".into(),
                runs_bucket: "runs".into(),
                replays_bucket: "replays".into(),
                shares_bucket: "shares".into(),
                data_bucket: "data".into(),
                shares_public_url: "https://share.uma.moe".into(),
                data_public_url: "https://data.uma.moe".into(),
            },
        )));

        let app = protected_router().with_state(app_state);
        let reply = send(
            app,
            "DELETE",
            &format!("/data/{account}"),
            session_of(user_id),
            None,
        )
        .await;
        assert_eq!(reply.status, StatusCode::OK, "{}", reply.body);

        let owner_left: (i64, i64, i64, i64, i64, i64, i64) = sqlx::query_as(
            "SELECT (SELECT COUNT(*) FROM careers WHERE account_id = $1),
                    (SELECT COUNT(*) FROM career_checks WHERE run_id IN ($2, $3, $4, $5, $6)),
                    (SELECT COUNT(*) FROM races WHERE account_id = $1),
                    (SELECT COUNT(*) FROM race_setups WHERE replay_id = $7),
                    (SELECT COUNT(*) FROM career_races_waiting WHERE account_id = $1),
                    (SELECT COUNT(*) FROM career_race_sets WHERE account_id = $1 AND deleted_at IS NULL),
                    (SELECT COUNT(*) FROM career_race_files WHERE file_id = $8 AND dirty_since IS NULL)",
        )
        .bind(account)
        .bind(normal_id)
        .bind(old_id)
        .bind(array_stats_id)
        .bind(missing_id)
        .bind(orphan_id)
        .bind(owner_race_id)
        .bind(file_id)
        .fetch_one(db)
        .await?;
        assert_eq!(owner_left, (0, 0, 0, 0, 0, 0, 0));

        assert!(!owner_run_jsonl.exists());
        assert!(!owner_replay_file.exists());
        assert!(!owner_waiting_file.exists());
        let remaining_r2: Vec<String> = r2_store.lock().unwrap().iter().cloned().collect();
        assert_eq!(remaining_r2, vec![format!("replays/{other_race_key}")]);

        let other_left: (i64, i64, i64) = sqlx::query_as(
            "SELECT (SELECT COUNT(*) FROM careers WHERE account_id = $1),
                    (SELECT COUNT(*) FROM career_checks WHERE run_id = $2),
                    (SELECT COUNT(*) FROM races WHERE account_id = $1)",
        )
        .bind(other_account)
        .bind(other_id)
        .fetch_one(db)
        .await?;
        assert_eq!(other_left, (1, 1, 1));

        let part2_sql = include_str!("../../../scripts/part2-drop-legacy-tables.sql");
        sqlx::raw_sql(part2_sql).execute(db).await?;
        sqlx::raw_sql(part2_sql).execute(db).await?;

        let legacy_tables_left: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM information_schema.tables
             WHERE table_schema = current_schema()
               AND table_name IN (
                   'race_replays', 'training_runs', 'training_run_derived',
                   'storage_copy_state', 'storage_copy_failures'
               )",
        )
        .fetch_one(db)
        .await?;
        assert_eq!(legacy_tables_left, 0);

        let new_tables_left: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM information_schema.tables
             WHERE table_schema = current_schema()
               AND table_name IN ('careers', 'career_checks', 'races', 'race_setups')",
        )
        .fetch_one(db)
        .await?;
        assert_eq!(new_tables_left, 4);

        r2_server.abort();
        let _ = std::fs::remove_dir_all(&work_dir_root);
        schema.drop().await?;
        Ok(())
    }
}
