use super::training_logs::deck::DeckSources;
use crate::models::companion::TrainingRunRow;
use chrono::{DateTime, NaiveDate, Utc};
use serde_json::{json, Map, Value};
use std::collections::HashMap;
use uuid::Uuid;

const DECK_SIZE: usize = 6;

pub(super) const CAREER_ROW_SELECT_COLUMNS: &str = "r.run_id, r.account_id, r.region, r.run_mode, r.status, r.scenario_id, r.card_id, r.trained_chara_id, r.started_at, r.completed_at, r.created_at, r.updated_at, r.has_turn_log, r.turn_count, r.last_turn, r.rank_score, r.luck_score, r.speed, r.stamina, r.power, r.guts, r.wit, r.deck_card_ids, r.deck_limit_breaks, r.talent_level AS career_talent_level, r.fans, r.races_run, r.unspent_sp, r.blue_type, r.blue_stars, r.pink_type, r.pink_stars, r.green_stars, r.white_count, r.sparks_3star, r.factor_ids, r.factor_levels, r.extra, r.historical_log_score, r.historical_log_score_runs, r.current_log_score, r.log_score_locked_at, r.signed, r.received_at, r.log_verdict, r.log_findings, r.bot_verification, r.file_format, r.file_month, r.file_bytes, r.share_id, r.visibility, r.share_scope, r.redact_trainer, r.auto_shared";

pub(super) const CAREER_BUILD_JOIN: &str = r#"
    LEFT JOIN LATERAL (
        SELECT v.skill_array,
               COALESCE(v.talent_level, r.talent_level::int) AS talent_level,
               v.support_card_list,
               capture.captured_supports
        FROM (
            SELECT CASE
                WHEN r.deck_limit_breaks IS NOT NULL AND cardinality(r.deck_limit_breaks) > 0 THEN (
                    SELECT jsonb_agg(
                        jsonb_build_object('support_card_id', t.cid, 'limit_break_count', t.lb)
                        ORDER BY t.ord
                    )
                    FROM unnest(r.deck_card_ids, r.deck_limit_breaks) WITH ORDINALITY AS t(cid, lb, ord)
                    WHERE t.lb BETWEEN 0 AND 4
                )
            END AS captured_supports
        ) capture
        LEFT JOIN veteran_characters v
            ON r.status = 'completed' AND r.trained_chara_id > 0
           AND v.account_id = r.account_id AND v.trained_chara_id = r.trained_chara_id
           AND r.card_id > 0 AND r.scenario_id > 0
           AND v.card_id = r.card_id AND v.scenario_id = r.scenario_id
           AND (r.rank_score IS NULL OR v.rank_score IS NULL OR r.rank_score = v.rank_score)
    ) build
"#;

#[derive(Debug, Clone, sqlx::FromRow)]
pub(super) struct CareerRow {
    pub run_id: Uuid,
    pub account_id: String,
    pub region: String,
    pub run_mode: String,
    pub status: String,
    pub scenario_id: i32,
    pub card_id: Option<i32>,
    pub trained_chara_id: Option<i64>,
    pub started_at: Option<DateTime<Utc>>,
    pub completed_at: Option<DateTime<Utc>>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    pub has_turn_log: bool,
    pub turn_count: i16,
    pub last_turn: Option<i16>,
    pub rank_score: Option<i32>,
    pub luck_score: Option<f64>,
    pub speed: Option<i16>,
    pub stamina: Option<i16>,
    pub power: Option<i16>,
    pub guts: Option<i16>,
    pub wit: Option<i16>,
    pub deck_card_ids: Vec<i32>,
    pub deck_limit_breaks: Option<Vec<i16>>,
    pub career_talent_level: Option<i16>,
    pub fans: Option<i64>,
    pub races_run: Option<i16>,
    pub unspent_sp: Option<i32>,
    pub blue_type: Option<String>,
    pub blue_stars: Option<i16>,
    pub pink_type: Option<String>,
    pub pink_stars: Option<i16>,
    pub green_stars: Option<i16>,
    pub white_count: Option<i16>,
    pub sparks_3star: Option<i16>,
    pub factor_ids: Option<Vec<i32>>,
    pub factor_levels: Option<Vec<i16>>,
    pub extra: Option<Value>,
    pub historical_log_score: Option<i16>,
    pub historical_log_score_runs: Option<i32>,
    pub current_log_score: Option<i16>,
    pub log_score_locked_at: Option<DateTime<Utc>>,
    pub signed: bool,
    pub received_at: Option<DateTime<Utc>>,
    pub log_verdict: Option<String>,
    pub log_findings: Option<Vec<String>>,
    pub bot_verification: String,
    pub file_format: i16,
    pub file_month: Option<NaiveDate>,
    pub file_bytes: Option<i32>,
    pub share_id: Option<String>,
    pub visibility: String,
    pub share_scope: String,
    pub redact_trainer: bool,
    pub auto_shared: bool,
}

#[derive(Debug, Clone, sqlx::FromRow)]
pub(super) struct CareerStandingStatsRow {
    pub speed: Option<i16>,
    pub stamina: Option<i16>,
    pub power: Option<i16>,
    pub guts: Option<i16>,
    pub wit: Option<i16>,
    pub deck_card_ids: Option<Vec<i32>>,
    pub extra: Option<Value>,
}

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

pub(crate) fn rebuild_deck(deck_card_ids: &[i32], extra: Option<&Value>) -> Value {
    if let Some(raw) = extra.and_then(|obj| obj.get("deck")) {
        return raw.clone();
    }
    Value::Array(deck_card_ids.iter().copied().map(Value::from).collect())
}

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

pub(crate) fn career_folder_prefix(
    account_id: &str,
    run_mode: &str,
    file_month: Option<NaiveDate>,
    run_id: Uuid,
) -> Option<String> {
    let month = file_month?;
    Some(format!(
        "u/{account_id}/runs/{run_mode}/{}/{run_id}",
        month.format("%Y-%m")
    ))
}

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
    career_folder_prefix(account_id, run_mode, file_month, run_id)
        .map(|prefix| format!("{prefix}/log.json.zst"))
}

pub(super) fn known_deck_limit_breaks_value(
    deck_card_ids: &[i32],
    deck_limit_breaks: Option<&[i16]>,
) -> Option<Value> {
    let lbs = deck_limit_breaks.filter(|arr| !arr.is_empty())?;
    let mut counts: HashMap<i32, usize> = HashMap::new();
    for &cid in deck_card_ids.iter().take(DECK_SIZE) {
        if cid > 0 {
            *counts.entry(cid).or_insert(0) += 1;
        }
    }
    let levels: Vec<Value> = deck_card_ids
        .iter()
        .zip(lbs.iter())
        .take(DECK_SIZE)
        .filter(|&(&cid, &lb)| {
            cid > 0 && (0..=4).contains(&lb) && counts.get(&cid).copied() == Some(1)
        })
        .map(|(&cid, &lb)| json!({"support_card_id": cid, "limit_break_count": lb}))
        .collect();
    (!levels.is_empty()).then_some(Value::Array(levels))
}

pub(super) fn rebuild_summary_metrics(
    fans: Option<i64>,
    races_run: Option<i16>,
    unspent_sp: Option<i32>,
    talent_level: Option<i16>,
    deck_card_ids: &[i32],
    deck_limit_breaks: Option<&[i16]>,
) -> Value {
    let mut map = Map::new();
    if let Some(v) = fans {
        map.insert("fans".into(), Value::from(v));
    }
    if let Some(v) = races_run {
        map.insert("races_run".into(), Value::from(v));
    }
    if let Some(v) = unspent_sp {
        map.insert("unspent_sp".into(), Value::from(v));
    }
    if let Some(v) = talent_level.filter(|level| (1..=5).contains(level)) {
        map.insert("talent_level".into(), Value::from(v));
    }
    if let Some(levels) = known_deck_limit_breaks_value(deck_card_ids, deck_limit_breaks) {
        map.insert("deck_limit_breaks".into(), levels);
    }
    Value::Object(map)
}

pub(super) fn apply_build_to_summary_metrics(
    summary_metrics: &mut Value,
    deck: &Value,
    supports: &DeckSources,
    talent_level: Option<i32>,
    final_skill_ids: Option<Vec<i32>>,
    include_final_skills: bool,
) {
    let Some(metrics) = summary_metrics.as_object_mut() else {
        return;
    };
    metrics.remove("deck_limit_breaks");
    if let Some(levels) = supports.known_levels(deck) {
        metrics.insert("deck_limit_breaks".into(), levels);
    }
    metrics.remove("talent_level");
    if let Some(level) = talent_level {
        metrics.insert("talent_level".into(), Value::from(level));
    }
    if include_final_skills {
        metrics.remove("final_skill_ids");
        if let Some(ids) = final_skill_ids {
            metrics.insert("final_skill_ids".into(), json!(ids));
        }
    }
}

pub(super) fn apply_run_document(run: &mut TrainingRunRow, run_doc: &Value) {
    if let Some(parents) = run_doc.get("parents").filter(|val| !val.is_null()) {
        run.parents = parents.clone();
    }
    if let Some(doc_metrics) = run_doc.get("summary_metrics").and_then(Value::as_object) {
        let preserved_lbs = run.summary_metrics.get("deck_limit_breaks").cloned();
        let preserved_talent = run.summary_metrics.get("talent_level").cloned();
        let preserved_skills = run.summary_metrics.get("final_skill_ids").cloned();

        let mut merged = doc_metrics.clone();
        if let Some(lbs) = preserved_lbs {
            merged.insert("deck_limit_breaks".into(), lbs);
        }
        if let Some(talent) = preserved_talent {
            merged.insert("talent_level".into(), talent);
        }
        if let Some(skills) = preserved_skills {
            merged.insert("final_skill_ids".into(), skills);
        }
        run.summary_metrics = Value::Object(merged);
    }
}

pub(super) fn storage_view_for_run(
    run: &TrainingRunRow,
    work_dir_prefix: Option<&str>,
) -> TrainingRunRow {
    let Some(prefix) = work_dir_prefix
        .map(|p| p.trim_end_matches('/'))
        .filter(|p| !p.is_empty())
    else {
        return run.clone();
    };
    let mut clone = run.clone();
    if clone.r2_prefix.is_none() {
        clone.r2_prefix = Some(prefix.to_owned());
    }
    if clone.r2_log_key.is_none() {
        if clone.run_mode == "manual" && clone.r2_turns_prefix.is_none() {
            clone.r2_turns_prefix = Some(format!("{prefix}/turns/"));
        }
        if clone.r2_key.is_none() {
            clone.r2_key = Some(format!("{prefix}/run.json.gz"));
        }
    }
    clone
}

impl CareerRow {
    pub(super) fn into_run_and_prefix(self) -> (TrainingRunRow, Option<String>) {
        let folder_prefix = career_folder_prefix(
            &self.account_id,
            &self.run_mode,
            self.file_month,
            self.run_id,
        );
        let r2_log_key = career_log_key(
            &self.account_id,
            &self.run_mode,
            self.file_month,
            self.run_id,
            self.file_format,
        );

        let final_stats = rebuild_final_stats(
            self.speed,
            self.stamina,
            self.power,
            self.guts,
            self.wit,
            self.extra.as_ref(),
        );
        let deck = rebuild_deck(&self.deck_card_ids, self.extra.as_ref());
        let sparks = rebuild_sparks(
            self.blue_type.as_deref(),
            self.blue_stars,
            self.pink_type.as_deref(),
            self.pink_stars,
            self.green_stars,
            self.white_count,
            self.sparks_3star,
            self.factor_ids.as_deref(),
            self.factor_levels.as_deref(),
            self.extra.as_ref(),
        );
        let summary_metrics = rebuild_summary_metrics(
            self.fans,
            self.races_run,
            self.unspent_sp,
            self.career_talent_level,
            &self.deck_card_ids,
            self.deck_limit_breaks.as_deref(),
        );

        let mut run = TrainingRunRow {
            run_id: self.run_id,
            account_id: self.account_id,
            trained_chara_id: self.trained_chara_id,
            card_id: self.card_id,
            scenario_id: self.scenario_id,
            region: self.region,
            run_mode: self.run_mode,
            status: self.status,
            has_turn_log: self.has_turn_log,
            turn_count: i32::from(self.turn_count),
            last_turn: self.last_turn.map(i32::from),
            r2_key: None,
            r2_prefix: None,
            r2_turns_prefix: None,
            r2_log_key,
            r2_archived_key: None,
            r2_size_bytes: self.file_bytes.map(i64::from),
            rank_score: self.rank_score.map(i64::from),
            luck_score: self.luck_score,
            historical_log_score: self.historical_log_score,
            historical_log_score_runs: self.historical_log_score_runs,
            current_log_score: self.current_log_score,
            log_score_locked_at: self.log_score_locked_at,
            final_stats,
            deck,
            parents: Value::Array(Vec::new()),
            sparks,
            summary_metrics,
            auto_shared: self.auto_shared,
            share_id: self.share_id,
            visibility: self.visibility,
            share_scope: self.share_scope,
            redact_trainer: self.redact_trainer,
            bot_verification: Some(self.bot_verification),
            started_at: self.started_at,
            completed_at: self.completed_at,
            created_at: self.created_at,
            updated_at: self.updated_at,
            signed: self.signed,
            log_verdict: self.log_verdict,
            log_findings: self.log_findings,
            received_at: self.received_at,
            verification: None,
            verification_reason: None,
            kept_until: None,
        };
        super::verified_runs::describe(&mut run);
        (run, folder_prefix)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::handlers::{
        companion::{
            cm_replay_recaps, cm_win_rates, export_training_runs, fetch_public_run_share,
            fetch_run_detail, list_runs_from_careers, luck, rankings, training_history,
            training_logs, verified_runs, work_dir::WorkDir,
        },
        test_support::{insert_user, state_with, TestSchema},
    };
    use crate::models::companion::RunListQuery;
    use crate::r2::{R2Client, R2Config};
    use axum::{
        extract::Path as AxumPath, extract::Query as AxumQuery, extract::State as AxumState,
        http::StatusCode, routing::get, Router,
    };
    use std::sync::Arc;

    async fn setup_careers_read_schema() -> anyhow::Result<TestSchema> {
        let schema = TestSchema::create().await?;
        for sql in [
            "CREATE TABLE IF NOT EXISTS trainer (account_id VARCHAR(255) PRIMARY KEY, name TEXT);",
            "CREATE TABLE IF NOT EXISTS team_stadium (
                 trainer_id VARCHAR(255), trained_chara_id INT, card_id BIGINT, scenario_id INT,
                 speed INT, stamina INT, power INT, guts INT, wiz INT, rank_score INT
             );",
            include_str!("../../../migrations/20261202000001_add_companion_tables.sql"),
            include_str!(
                "../../../migrations/20261202000002_training_runs_turn_folders_and_mode_separation.sql"
            ),
            include_str!("../../../migrations/20261207030000_add_inventory_source.sql"),
            include_str!("../../../migrations/20261223000000_cm_win_rates.sql"),
            include_str!("../../../migrations/20261223000002_replay_overviews.sql"),
            include_str!("../../../migrations/20261223000005_cm_mood_draws.sql"),
            include_str!(
                "../../../migrations/20261223010001_companion_normalized_columns_and_indexes.sql"
            ),
            include_str!(
                "../../../migrations/20261223010002_companion_rollups_and_derived_tables.sql"
            ),
            include_str!("../../../migrations/20261223010003_training_run_log_scores.sql"),
            include_str!(
                "../../../migrations/20261223020001_race_replays_setup_and_sim_verification.sql"
            ),
            include_str!("../../../migrations/20261223020004_record_sharing.sql"),
            include_str!("../../../migrations/20261223030001_uuid_direct_record_sharing.sql"),
            include_str!("../../../migrations/20261224000000_training_run_saved_turns.sql"),
            include_str!("../../../migrations/20261225000000_bot_verified_runs.sql"),
            include_str!("../../../migrations/20261225000001_backfill_bot_verified_runs.sql"),
            include_str!("../../../migrations/20261227000001_signed_companion_records.sql"),
            include_str!("../../../migrations/20261227100000_live_run_checks.sql"),
            include_str!("../../../migrations/20261227110000_race_checks.sql"),
            include_str!("../../../migrations/20261231000000_races_and_race_setups.sql"),
            include_str!("../../../migrations/20261231010000_careers_and_career_checks.sql"),
            include_str!(
                "../../../migrations/20270101010000_cutover_writes_to_careers_and_races.sql"
            ),
            include_str!(
                "../../../migrations/20270101010000_cutover_writes_to_careers_and_races.sql"
            ),
        ] {
            sqlx::raw_sql(sql).execute(&schema.db).await?;
        }
        Ok(schema)
    }

    async fn spawn_mock_r2(
        objects: HashMap<String, Vec<u8>>,
    ) -> (R2Client, tokio::task::JoinHandle<()>) {
        let store = Arc::new(objects);

        async fn get_obj(
            AxumState(store): AxumState<Arc<HashMap<String, Vec<u8>>>>,
            AxumPath((bucket, key)): AxumPath<(String, String)>,
        ) -> Result<Vec<u8>, StatusCode> {
            store
                .get(&format!("{bucket}/{key}"))
                .cloned()
                .ok_or(StatusCode::NOT_FOUND)
        }

        async fn list_objs(
            AxumState(store): AxumState<Arc<HashMap<String, Vec<u8>>>>,
            AxumPath(bucket): AxumPath<String>,
            AxumQuery(params): AxumQuery<HashMap<String, String>>,
        ) -> String {
            let prefix = params.get("prefix").map(String::as_str).unwrap_or("");
            let bucket_prefix = format!("{bucket}/");
            let mut keys: Vec<&str> = store
                .keys()
                .filter_map(|full| full.strip_prefix(&bucket_prefix))
                .filter(|key| key.starts_with(prefix))
                .collect();
            keys.sort_unstable();
            let mut xml = String::from("<ListBucketResult><IsTruncated>false</IsTruncated>");
            for key in keys {
                xml.push_str("<Contents><Key>");
                xml.push_str(key);
                xml.push_str("</Key></Contents>");
            }
            xml.push_str("</ListBucketResult>");
            xml
        }

        let app = Router::new()
            .route("/:bucket", get(list_objs))
            .route("/:bucket/*key", get(get_obj))
            .with_state(store);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let r2 = R2Client::with_config(R2Config {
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
        });
        (r2, server)
    }

    fn zstd_json(val: &Value) -> Vec<u8> {
        zstd::stream::encode_all(serde_json::to_vec(val).unwrap().as_slice(), 4).unwrap()
    }

    #[tokio::test]
    #[ignore = "requires ACCOUNT_TEST_DATABASE_URL"]
    async fn careers_cutover_reads_and_privacy_end_to_end() -> anyhow::Result<()> {
        let schema = setup_careers_read_schema().await?;
        let db = &schema.db;

        let account = "123456789012";
        let owner_user_id = insert_user(db, "owner").await?;
        let stranger_user_id = insert_user(db, "stranger").await?;

        sqlx::query("INSERT INTO trainer (account_id, name) VALUES ($1, 'TrainerSecretName')")
            .bind(account)
            .execute(db)
            .await?;
        sqlx::query(
            "INSERT INTO linked_accounts (user_id, account_id, verification_status, verification_method)
             VALUES ($1, $2, 'verified', 'comment')",
        )
        .bind(owner_user_id)
        .bind(account)
        .execute(db)
        .await?;
        sqlx::query(
            "INSERT INTO veteran_characters (account_id, trained_chara_id, card_id, scenario_id, rank_score, talent_level, support_card_list, skill_array)
             VALUES ($1, 555, 100101, 4, 24000, 4, $2, $3)",
        )
        .bind(account)
        .bind(json!([
            {"support_card_id": 30001, "limit_break_count": 4},
            {"support_card_id": 30002, "limit_break_count": 3}
        ]))
        .bind(json!([{"skill_id": 10001, "level": 1}]))
        .execute(db)
        .await?;

        let manual_pub_id = Uuid::from_u128(101);
        let indep_id = Uuid::from_u128(102);
        let anon_summary_id = Uuid::from_u128(103);
        let unlisted_id = Uuid::from_u128(104);
        let private_id = Uuid::from_u128(105);
        let running_id = Uuid::from_u128(106);
        let abandoned_id = Uuid::from_u128(107);
        let old_unverified_id = Uuid::from_u128(108);
        let running_r2_only_id = Uuid::from_u128(109);

        let manual_prefix = format!("u/{account}/runs/manual/2026-12/{manual_pub_id}");
        let manual_log_key = format!("{manual_prefix}/log.json.zst");
        let indep_log_key = format!("u/{account}/runs/independent/2026-12/{indep_id}/log.json.zst");
        let anon_log_key =
            format!("u/{account}/runs/manual/2026-12/{anon_summary_id}/log.json.zst");
        let unlisted_log_key =
            format!("u/{account}/runs/manual/2026-12/{unlisted_id}/log.json.zst");
        let abandoned_log_key =
            format!("u/{account}/runs/manual/2026-12/{abandoned_id}/log.json.zst");
        let running_prefix = format!("u/{account}/runs/manual/2026-12/{running_id}");
        let running_r2_prefix = format!("u/{account}/runs/manual/2026-12/{running_r2_only_id}");
        let month = NaiveDate::from_ymd_opt(2026, 12, 1).unwrap();

        let manual_metrics = json!({
            "fans": 120000,
            "races_run": 12,
            "unspent_sp": 300,
            "career_static": {
                "chara_info": {
                    "card_id": 100101,
                    "scenario_id": 4,
                    "support_card_array": [
                        {"support_card_id": 30001, "limit_break_count": 2},
                        {"support_card_id": 30002, "limit_break_count": 1}
                    ]
                }
            }
        });
        let manual_parents = json!([{"card_id": 100201, "trainer_name": "ParentSecret"}]);

        let mut r2_objects = HashMap::new();
        r2_objects.insert(
            format!("runs/{manual_log_key}"),
            zstd_json(&json!({
                "v": 3,
                "run_id": manual_pub_id,
                "account_id": account,
                "region": "global",
                "scenario_id": 4,
                "run_mode": "manual",
                "turn_count": 2,
                "turns": [
                    {"v": 2, "run_id": manual_pub_id, "turn": 1, "captured_at": "2026-12-20T00:00:00Z", "payload": {"trainer_name": "PrivateTurnTrainer"}}
                ],
                "run": {
                    "v": 2,
                    "run_id": manual_pub_id,
                    "parents": manual_parents,
                    "summary_metrics": manual_metrics,
                    "trainer_name": "RunDocSecretTrainer"
                }
            })),
        );
        r2_objects.insert(
            format!("runs/{indep_log_key}"),
            zstd_json(&json!({
                "v": 3,
                "run_id": indep_id,
                "turns": [],
                "run": {
                    "v": 2,
                    "run_id": indep_id,
                    "parents": [],
                    "summary_metrics": {"fans": 80000}
                }
            })),
        );
        r2_objects.insert(
            format!("runs/{anon_log_key}"),
            zstd_json(&json!({
                "v": 3,
                "run_id": anon_summary_id,
                "turns": [
                    {"v": 2, "run_id": anon_summary_id, "turn": 1, "captured_at": "2026-12-20T00:00:00Z", "payload": {"trainer_name": "HiddenTurnOwner"}}
                ],
                "run": {
                    "v": 2,
                    "run_id": anon_summary_id,
                    "parents": [{"trainer_name": "HiddenParentOwner"}],
                    "summary_metrics": {"fans": 50000, "player_label": "SecretLabel"}
                }
            })),
        );
        r2_objects.insert(
            format!("runs/{unlisted_log_key}"),
            zstd_json(&json!({
                "v": 3,
                "run_id": unlisted_id,
                "turns": [{"v": 2, "turn": 1, "captured_at": "2026-12-20T00:00:00Z", "payload": {}}],
                "run": {"parents": [], "summary_metrics": {"fans": 2000}}
            })),
        );
        r2_objects.insert(
            format!("runs/{abandoned_log_key}"),
            zstd_json(&json!({
                "v": 3,
                "run_id": abandoned_id,
                "turns": [{"v": 2, "turn": 1, "captured_at": "2026-12-20T00:00:00Z", "payload": {}}],
                "run": {"parents": [], "summary_metrics": {"fans": 1000}}
            })),
        );
        r2_objects.insert(
            format!("runs/{running_r2_prefix}/run.json.gz"),
            crate::r2::gzip_bytes(&serde_json::to_vec(&json!({
                "v": 2,
                "run_id": running_r2_only_id,
                "status": "in_progress",
                "parents": [{"card_id": 100401}],
                "summary_metrics": {"fans": 7700}
            }))?)?,
        );
        r2_objects.insert(
            format!("runs/{running_r2_prefix}/turns/turn-001.json.gz"),
            crate::r2::gzip_bytes(&serde_json::to_vec(&json!({
                "v": 2,
                "run_id": running_r2_only_id,
                "turn": 1,
                "captured_at": "2026-12-29T01:00:00Z",
                "payload": {"turn": 1, "from": "r2_failover"}
            }))?)?,
        );

        let (r2, r2_server) = spawn_mock_r2(r2_objects).await;

        let work_dir_root =
            std::env::temp_dir().join(format!("umamoe-career-test-{}", Uuid::new_v4()));
        std::fs::create_dir_all(
            work_dir_root.join(format!("runs/u/{account}/runs/manual/2026-12")),
        )?;
        std::fs::write(work_dir_root.join(".umapyon-work-dir"), b"ok")?;
        let live_jsonl = format!(
            "{}\n{}\n",
            json!({"turn_doc": {"v": 2, "run_id": running_id, "turn": 5, "captured_at": "2026-12-29T00:00:00Z", "payload": {"turn": 5}}}),
            json!({"run_doc": {"v": 2, "run_id": running_id, "status": "in_progress", "parents": [{"card_id": 100301}], "summary_metrics": {"fans": 4200}}})
        );
        std::fs::write(
            work_dir_root.join(format!("runs/{running_prefix}.jsonl")),
            live_jsonl.as_bytes(),
        )?;
        let work_dir = WorkDir::new(work_dir_root.clone());

        sqlx::query(
            "INSERT INTO careers (
                 run_id, account_id, region, run_mode, status, scenario_id, card_id, trained_chara_id,
                 has_turn_log, turn_count, rank_score, luck_score,
                 speed, stamina, power, guts, wit,
                 deck_card_ids, deck_limit_breaks, fans, races_run, unspent_sp,
                 blue_type, blue_stars, pink_type, pink_stars, green_stars, white_count, sparks_3star,
                 factor_ids, factor_levels,
                 file_format, file_month, file_bytes,
                 share_id, visibility, share_scope, redact_trainer, sharing_decided,
                 historical_log_score, historical_log_score_runs, current_log_score,
                 started_at, completed_at, created_at, updated_at
             ) VALUES (
                 $1, $2, 'global', 'manual', 'completed', 4, 100101, 555,
                 TRUE, 2, 24000, 0.9,
                 1200, 800, 1000, 500, 900,
                 ARRAY[30001,30002], ARRAY[2,1]::smallint[], 120000, 12, 300,
                 'speed', 3, 'mile', 2, 1, 4, 2,
                 ARRAY[103], ARRAY[3]::smallint[],
                 1, $3, 2048,
                 'share-man-1', 'public', 'full_replay', FALSE, TRUE,
                 15, 20, 16,
                 date_trunc('second', NOW()) - INTERVAL '2 hours',
                 date_trunc('second', NOW()) - INTERVAL '1 hour',
                 date_trunc('second', NOW()) - INTERVAL '2 hours',
                 date_trunc('second', NOW()) - INTERVAL '1 hour'
             )",
        )
        .bind(manual_pub_id)
        .bind(account)
        .bind(month)
        .execute(db)
        .await?;

        sqlx::query(
            "INSERT INTO careers (
                 run_id, account_id, region, run_mode, status, scenario_id, card_id,
                 has_turn_log, turn_count, rank_score,
                 speed, stamina, power, guts, wit,
                 deck_card_ids, fans, blue_stars, pink_stars, extra,
                 file_format, file_month,
                 visibility, share_scope, redact_trainer, sharing_decided,
                 started_at, completed_at, created_at, updated_at
             ) VALUES (
                 $1, $2, 'global', 'independent', 'completed', 4, 100201,
                 FALSE, 0, 21000,
                 1100, 700, 900, 400, 800,
                 ARRAY[30009], 80000, 2, 3, '{\"deck\":[{\"id\":30009,\"lb\":2}]}'::jsonb,
                 1, $3,
                 'public', 'summary_only', FALSE, TRUE,
                 date_trunc('second', NOW()) - INTERVAL '3 hours',
                 date_trunc('second', NOW()) - INTERVAL '3 hours',
                 date_trunc('second', NOW()) - INTERVAL '3 hours',
                 date_trunc('second', NOW()) - INTERVAL '3 hours'
             )",
        )
        .bind(indep_id)
        .bind(account)
        .bind(month)
        .execute(db)
        .await?;

        sqlx::query(
            "INSERT INTO careers (
                 run_id, account_id, region, run_mode, status, scenario_id, card_id,
                 has_turn_log, turn_count, rank_score,
                 deck_card_ids, fans, file_format, file_month,
                 visibility, share_scope, redact_trainer, sharing_decided,
                 started_at, completed_at, created_at, updated_at
             ) VALUES (
                 $1, $2, 'global', 'manual', 'completed', 4, 100301,
                 TRUE, 1, 18000,
                 ARRAY[30001], 50000, 1, $3,
                 'public', 'summary_only', TRUE, TRUE,
                 date_trunc('second', NOW()) - INTERVAL '4 hours',
                 date_trunc('second', NOW()) - INTERVAL '4 hours',
                 date_trunc('second', NOW()) - INTERVAL '4 hours',
                 date_trunc('second', NOW()) - INTERVAL '4 hours'
             )",
        )
        .bind(anon_summary_id)
        .bind(account)
        .bind(month)
        .execute(db)
        .await?;

        sqlx::query(
            "INSERT INTO careers (
                 run_id, account_id, region, run_mode, status, scenario_id,
                 has_turn_log, turn_count, file_format, file_month,
                 visibility, share_scope, sharing_decided,
                 started_at, created_at, updated_at
             ) VALUES
             ($1, $4, 'global', 'manual', 'completed', 4, TRUE, 1, 1, $5, 'unlisted', 'full_replay', TRUE,
              date_trunc('second', NOW()) - INTERVAL '5 hours', date_trunc('second', NOW()) - INTERVAL '5 hours', date_trunc('second', NOW()) - INTERVAL '5 hours'),
             ($2, $4, 'global', 'manual', 'completed', 4, TRUE, 1, 1, $5, 'private', 'full_replay', TRUE,
              date_trunc('second', NOW()) - INTERVAL '6 hours', date_trunc('second', NOW()) - INTERVAL '6 hours', date_trunc('second', NOW()) - INTERVAL '6 hours'),
             ($3, $4, 'global', 'manual', 'abandoned', 4, TRUE, 1, 1, $5, 'private', 'full_replay', TRUE,
              date_trunc('second', NOW()) - INTERVAL '7 hours', date_trunc('second', NOW()) - INTERVAL '7 hours', date_trunc('second', NOW()) - INTERVAL '7 hours')",
        )
        .bind(unlisted_id)
        .bind(private_id)
        .bind(abandoned_id)
        .bind(account)
        .bind(month)
        .execute(db)
        .await?;

        sqlx::query(
            "INSERT INTO careers (
                 run_id, account_id, region, run_mode, status, scenario_id,
                 has_turn_log, turn_count, file_format, file_month,
                 visibility, share_scope, sharing_decided, started_at, created_at, updated_at
             ) VALUES
             ($1, $3, 'global', 'manual', 'in_progress', 4, TRUE, 1, 0, $4, 'private', 'full_replay', TRUE,
              date_trunc('second', NOW()) - INTERVAL '8 hours', date_trunc('second', NOW()) - INTERVAL '8 hours', date_trunc('second', NOW()) - INTERVAL '8 hours'),
             ($2, $3, 'global', 'manual', 'in_progress', 4, TRUE, 1, 0, $4, 'private', 'full_replay', TRUE,
              date_trunc('second', NOW()) - INTERVAL '9 hours', date_trunc('second', NOW()) - INTERVAL '9 hours', date_trunc('second', NOW()) - INTERVAL '9 hours')",
        )
        .bind(running_id)
        .bind(running_r2_only_id)
        .bind(account)
        .bind(month)
        .execute(db)
        .await?;

        sqlx::query(
            "INSERT INTO careers (
                 run_id, account_id, region, run_mode, status, scenario_id,
                 has_turn_log, turn_count, file_format, file_month,
                 signed, log_verdict, bot_verification, created_at, updated_at
             ) VALUES (
                 $1, $2, 'global', 'manual', 'completed', 4,
                 TRUE, 1, 1, $3,
                 FALSE, 'failed', 'unseen',
                 date_trunc('second', NOW()) - INTERVAL '40 days',
                 date_trunc('second', NOW()) - INTERVAL '40 days'
             )",
        )
        .bind(old_unverified_id)
        .bind(account)
        .bind(month)
        .execute(db)
        .await?;
        sqlx::query(
            "UPDATE careers
             SET received_at = date_trunc('second', NOW()) - INTERVAL '40 days'
             WHERE run_id = $1",
        )
        .bind(old_unverified_id)
        .execute(db)
        .await?;

        let mut app_state = state_with(db.clone());
        app_state.r2 = Some(Arc::new(r2));
        app_state.work_dir = Some(Arc::new(work_dir));

        let runs = list_runs_from_careers(db, account, &RunListQuery::default()).await?;
        assert_eq!(runs.len(), 9);
        let new_manual = runs.iter().find(|r| r.run_id == manual_pub_id).unwrap();
        assert_eq!(new_manual.parents, json!([]));
        assert_eq!(
            new_manual.r2_log_key.as_deref(),
            Some(manual_log_key.as_str())
        );
        assert_eq!(new_manual.r2_key, None);
        assert_eq!(new_manual.r2_prefix, None);
        assert_eq!(new_manual.summary_metrics["fans"], json!(120000));
        assert!(new_manual.summary_metrics.get("career_static").is_none());

        let detail = fetch_run_detail(&app_state, account, manual_pub_id, true).await?;
        assert_eq!(detail.run.parents, manual_parents);
        assert_eq!(
            detail.run.summary_metrics["career_static"],
            manual_metrics["career_static"]
        );
        assert!(detail.turn_log.is_some());

        let running_detail = fetch_run_detail(&app_state, account, running_id, true).await?;
        assert_eq!(running_detail.run.parents, json!([{"card_id": 100301}]));
        assert_eq!(running_detail.run.summary_metrics["fans"], json!(4200));
        assert!(running_detail.turn_log.is_some());
        assert_eq!(running_detail.run.r2_key, None);
        assert_eq!(running_detail.run.r2_prefix, None);
        assert_eq!(running_detail.run.r2_turns_prefix, None);

        let running_r2_detail =
            fetch_run_detail(&app_state, account, running_r2_only_id, true).await?;
        assert_eq!(running_r2_detail.run.parents, json!([{"card_id": 100401}]));
        assert_eq!(running_r2_detail.run.summary_metrics["fans"], json!(7700));
        let r2_turn_log = running_r2_detail.turn_log.unwrap().into_value()?;
        assert_eq!(
            r2_turn_log["turns"][0]["payload"]["from"],
            json!("r2_failover")
        );
        assert_eq!(running_r2_detail.run.r2_key, None);
        assert_eq!(running_r2_detail.run.r2_prefix, None);
        assert_eq!(running_r2_detail.run.r2_turns_prefix, None);

        let logs = training_logs::fetch_list(
            db,
            training_logs::LogFilter {
                support: Some(30001),
                ..Default::default()
            },
            training_logs::Listing::Community,
        )
        .await?;
        assert_eq!(logs.len(), 1);

        let indep_rank = rankings::best_runs_from_careers(
            db,
            &rankings::RankingsQuery {
                independent: true,
                support: Some(30009),
                ..Default::default()
            },
        )
        .await?;
        assert_eq!(indep_rank.len(), 1);

        let export = export_training_runs(&app_state, account).await?;
        assert_eq!(export.len(), 9);
        let export_man = export.iter().find(|r| r.run_id == manual_pub_id).unwrap();
        assert_eq!(export_man.parents, manual_parents);

        let hist = training_history::fetch_history(&app_state, account, &manual_pub_id.to_string())
            .await?;
        assert!(hist.contains_key(&manual_pub_id));

        let pub_hist =
            training_history::fetch_public_history(&app_state, account, &manual_pub_id.to_string())
                .await?;
        assert!(pub_hist.contains_key(&manual_pub_id.to_string()));

        let luck_rows = luck::Kind::Training
            .personal_raw(db, account, luck::View::Visitor)
            .await?;
        assert!(!luck_rows.is_empty());

        let unverified =
            verified_runs::unverified(db, Utc::now() - chrono::TimeDelta::days(60)).await?;
        assert!(unverified.iter().any(|(_, id)| *id == old_unverified_id));

        let recaps = cm_replay_recaps(db, account).await?;
        assert!(recaps.is_empty());

        let gates_payload = json!({
            "race_horse_data_array": [
                {"frame_order": 1, "trained_chara_id": 555, "chara_id": 1001, "card_id": 100101}
            ]
        });
        assert_eq!(
            cm_win_rates::stored::resolve_owner_gates_from_db(
                db,
                account,
                &gates_payload,
                &json!({}),
            )
            .await,
            Some(vec![1])
        );

        let anon_stranger = fetch_public_run_share(
            &app_state,
            &anon_summary_id.to_string(),
            stranger_user_id,
            true,
        )
        .await?;
        let anon_json = serde_json::to_string(&anon_stranger)?;
        assert!(!anon_json.contains("SecretLabel"));
        assert!(!anon_json.contains("HiddenParentOwner"));
        assert!(!anon_json.contains("HiddenTurnOwner"));
        assert!(!anon_json.contains("\"run\":"));
        assert!(anon_stranger.account_id.is_none());
        assert!(anon_stranger.turn_log.is_none());

        let anon_owner = fetch_public_run_share(
            &app_state,
            &anon_summary_id.to_string(),
            owner_user_id,
            true,
        )
        .await?;
        assert_eq!(anon_owner.account_id.as_deref(), Some(account));
        assert!(anon_owner.turn_log.is_some());

        let unlisted_stranger =
            fetch_public_run_share(&app_state, &unlisted_id.to_string(), stranger_user_id, true)
                .await?;
        assert!(unlisted_stranger.turn_log.is_some());

        assert!(fetch_public_run_share(
            &app_state,
            &private_id.to_string(),
            stranger_user_id,
            false,
        )
        .await
        .is_err());

        r2_server.abort();
        let _ = std::fs::remove_dir_all(&work_dir_root);
        schema.drop().await?;
        Ok(())
    }

    #[test]
    fn career_row_reconstruction_matches_contract_exceptions() {
        let run_id = Uuid::from_u128(42);
        let month = NaiveDate::from_ymd_opt(2026, 12, 1);
        let now = Utc::now();
        let row = CareerRow {
            run_id,
            account_id: "123456".into(),
            region: "global".into(),
            run_mode: "manual".into(),
            status: "completed".into(),
            scenario_id: 4,
            card_id: Some(100101),
            trained_chara_id: Some(55),
            started_at: Some(now),
            completed_at: Some(now),
            created_at: now,
            updated_at: now,
            has_turn_log: true,
            turn_count: 72,
            last_turn: Some(72),
            rank_score: Some(25000),
            luck_score: Some(0.8),
            speed: Some(1200),
            stamina: Some(800),
            power: Some(1000),
            guts: Some(500),
            wit: Some(900),
            deck_card_ids: vec![30001, 30002],
            deck_limit_breaks: Some(vec![4, -1]),
            career_talent_level: Some(3),
            fans: Some(120_000),
            races_run: Some(12),
            unspent_sp: Some(250),
            blue_type: Some("speed".into()),
            blue_stars: Some(3),
            pink_type: Some("mile".into()),
            pink_stars: Some(2),
            green_stars: Some(1),
            white_count: Some(5),
            sparks_3star: Some(2),
            factor_ids: Some(vec![103]),
            factor_levels: Some(vec![3]),
            extra: None,
            historical_log_score: Some(12),
            historical_log_score_runs: Some(10),
            current_log_score: Some(14),
            log_score_locked_at: None,
            signed: true,
            received_at: Some(now),
            log_verdict: Some("passed".into()),
            log_findings: None,
            bot_verification: "verified".into(),
            file_format: 1,
            file_month: month,
            file_bytes: Some(4096),
            share_id: Some("share-42".into()),
            visibility: "public".into(),
            share_scope: "full_replay".into(),
            redact_trainer: false,
            auto_shared: false,
        };

        let (mut run, prefix) = row.into_run_and_prefix();
        assert_eq!(
            prefix.as_deref(),
            Some("u/123456/runs/manual/2026-12/00000000-0000-0000-0000-00000000002a")
        );
        assert_eq!(
            run.r2_log_key.as_deref(),
            Some("u/123456/runs/manual/2026-12/00000000-0000-0000-0000-00000000002a/log.json.zst")
        );
        assert_eq!(run.r2_key, None);
        assert_eq!(run.r2_prefix, None);
        assert_eq!(run.r2_turns_prefix, None);
        assert_eq!(run.r2_archived_key, None);
        assert_eq!(run.r2_size_bytes, Some(4096));
        assert_eq!(run.parents, json!([]));
        assert_eq!(
            run.summary_metrics,
            json!({
                "fans": 120_000,
                "races_run": 12,
                "unspent_sp": 250,
                "talent_level": 3,
                "deck_limit_breaks": [{"support_card_id": 30001, "limit_break_count": 4}]
            })
        );

        let run_doc = json!({
            "parents": [{"card_id": 100201}],
            "summary_metrics": {
                "fans": 120_000,
                "career_static": {"chara_info": {"card_id": 100101}},
                "talent_level": 1
            }
        });
        apply_run_document(&mut run, &run_doc);
        assert_eq!(run.parents, json!([{"card_id": 100201}]));
        assert_eq!(
            run.summary_metrics["career_static"],
            json!({"chara_info": {"card_id": 100101}})
        );
        assert_eq!(run.summary_metrics["talent_level"], json!(3));
        assert_eq!(
            run.summary_metrics["deck_limit_breaks"],
            json!([{"support_card_id": 30001, "limit_break_count": 4}])
        );
    }

    #[test]
    fn storage_view_for_run_derives_r2_fallbacks_only_on_internal_clone() {
        let now = Utc::now();
        let make_row = |run_mode: &str, file_format: i16| CareerRow {
            run_id: Uuid::from_u128(77),
            account_id: "123456".into(),
            region: "global".into(),
            run_mode: run_mode.into(),
            status: "in_progress".into(),
            scenario_id: 4,
            card_id: Some(100101),
            trained_chara_id: None,
            started_at: Some(now),
            completed_at: None,
            created_at: now,
            updated_at: now,
            has_turn_log: run_mode == "manual",
            turn_count: 3,
            last_turn: Some(3),
            rank_score: None,
            luck_score: None,
            speed: None,
            stamina: None,
            power: None,
            guts: None,
            wit: None,
            deck_card_ids: vec![],
            deck_limit_breaks: None,
            career_talent_level: None,
            fans: None,
            races_run: None,
            unspent_sp: None,
            blue_type: None,
            blue_stars: None,
            pink_type: None,
            pink_stars: None,
            green_stars: None,
            white_count: None,
            sparks_3star: None,
            factor_ids: None,
            factor_levels: None,
            extra: None,
            historical_log_score: None,
            historical_log_score_runs: None,
            current_log_score: None,
            log_score_locked_at: None,
            signed: false,
            received_at: None,
            log_verdict: None,
            log_findings: None,
            bot_verification: "unseen".into(),
            file_format,
            file_month: NaiveDate::from_ymd_opt(2026, 12, 1),
            file_bytes: None,
            share_id: None,
            visibility: "private".into(),
            share_scope: "full_replay".into(),
            redact_trainer: false,
            auto_shared: false,
        };

        let (manual_run, manual_prefix) = make_row("manual", 0).into_run_and_prefix();
        let expected_prefix = "u/123456/runs/manual/2026-12/00000000-0000-0000-0000-00000000004d";
        assert_eq!(manual_prefix.as_deref(), Some(expected_prefix));
        let manual_storage = storage_view_for_run(&manual_run, manual_prefix.as_deref());
        assert_eq!(manual_storage.r2_prefix.as_deref(), Some(expected_prefix));
        assert_eq!(
            manual_storage.r2_turns_prefix.as_deref(),
            Some("u/123456/runs/manual/2026-12/00000000-0000-0000-0000-00000000004d/turns/")
        );
        assert_eq!(
            manual_storage.r2_key.as_deref(),
            Some("u/123456/runs/manual/2026-12/00000000-0000-0000-0000-00000000004d/run.json.gz")
        );
        assert_eq!(manual_run.r2_prefix, None);
        assert_eq!(manual_run.r2_turns_prefix, None);
        assert_eq!(manual_run.r2_key, None);

        let (indep_run, indep_prefix) = make_row("independent", 0).into_run_and_prefix();
        let indep_storage = storage_view_for_run(&indep_run, indep_prefix.as_deref());
        assert_eq!(indep_storage.r2_turns_prefix, None);
        assert_eq!(
            indep_storage.r2_key.as_deref(),
            Some(
                "u/123456/runs/independent/2026-12/00000000-0000-0000-0000-00000000004d/run.json.gz"
            )
        );

        let (packed_run, packed_prefix) = make_row("manual", 1).into_run_and_prefix();
        let packed_storage = storage_view_for_run(&packed_run, packed_prefix.as_deref());
        assert_eq!(packed_storage.r2_prefix.as_deref(), Some(expected_prefix));
        assert_eq!(packed_storage.r2_turns_prefix, None);
        assert_eq!(packed_storage.r2_key, None);
        assert_eq!(
            packed_storage.r2_log_key.as_deref(),
            Some("u/123456/runs/manual/2026-12/00000000-0000-0000-0000-00000000004d/log.json.zst")
        );

        let none_storage = storage_view_for_run(&manual_run, None);
        assert_eq!(none_storage.r2_prefix, None);
        assert_eq!(none_storage.r2_turns_prefix, None);
        assert_eq!(none_storage.r2_key, None);
    }
}
