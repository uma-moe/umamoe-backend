use super::training_logs::deck::DeckSources;
use crate::models::companion::TrainingRunRow;
use chrono::{DateTime, NaiveDate, Utc};
use serde_json::{json, Map, Value};
use std::collections::HashMap;
use uuid::Uuid;

const READ_NEW_CAREER_TABLES_ENV: &str = "READ_NEW_CAREER_TABLES";
const DECK_SIZE: usize = 6;

pub(crate) fn read_new_career_tables_from(raw: Option<&str>) -> bool {
    raw.map(str::trim)
        .is_some_and(|val| val.eq_ignore_ascii_case("true") || val == "1")
}

pub(crate) fn read_new_career_tables() -> bool {
    read_new_career_tables_from(std::env::var(READ_NEW_CAREER_TABLES_ENV).ok().as_deref())
}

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
            career_backfill, cm_replay_recaps_sql, cm_replay_recaps_with_tables, cm_win_rates,
            competition_logs, export_training_runs_with_tables, get_public_run_share_with_tables,
            get_run_detail_with_tables, list_runs_with_tables, luck, rankings, training_history,
            training_logs, verified_runs, work_dir::WorkDir,
        },
        test_support::{insert_user, state_with, TestSchema},
    };
    use crate::models::companion::RunListQuery;
    use crate::r2::{R2Client, R2Config};
    use axum::{
        extract::Path as AxumPath, extract::State as AxumState, http::StatusCode, routing::get,
        Router,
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
            include_str!("../../../migrations/20261227000001_signed_companion_records.sql"),
            include_str!("../../../migrations/20261227100000_live_run_checks.sql"),
            r#"
            CREATE TABLE IF NOT EXISTS storage_copy_state (
                name TEXT PRIMARY KEY,
                position UUID,
                done BIGINT NOT NULL DEFAULT 0,
                finished_at TIMESTAMPTZ(0)
            );
            CREATE TABLE IF NOT EXISTS storage_copy_failures (
                name TEXT NOT NULL,
                id UUID NOT NULL,
                reason TEXT NOT NULL,
                tried_at TIMESTAMPTZ(0) NOT NULL DEFAULT NOW(),
                PRIMARY KEY (name, id)
            );
            CREATE TABLE IF NOT EXISTS careers (
                run_id UUID PRIMARY KEY,
                account_id VARCHAR(255) NOT NULL,
                region VARCHAR(16) NOT NULL CHECK (region IN ('global', 'jp')),
                run_mode VARCHAR(16) NOT NULL CHECK (run_mode IN ('manual', 'independent')),
                status VARCHAR(16) NOT NULL CHECK (status IN ('in_progress', 'completed', 'abandoned')),
                scenario_id INTEGER NOT NULL,
                card_id INTEGER,
                trained_chara_id BIGINT,
                started_at TIMESTAMPTZ(0),
                completed_at TIMESTAMPTZ(0),
                created_at TIMESTAMPTZ(0) NOT NULL,
                updated_at TIMESTAMPTZ(0) NOT NULL,
                has_turn_log BOOLEAN NOT NULL,
                turn_count SMALLINT NOT NULL,
                last_turn SMALLINT,
                rank_score INTEGER,
                luck_score DOUBLE PRECISION,
                speed SMALLINT,
                stamina SMALLINT,
                power SMALLINT,
                guts SMALLINT,
                wit SMALLINT,
                deck_card_ids INTEGER[] NOT NULL,
                deck_limit_breaks SMALLINT[],
                talent_level SMALLINT,
                final_skill_ids INTEGER[],
                fans BIGINT,
                races_run SMALLINT,
                unspent_sp INTEGER,
                blue_type VARCHAR(16),
                blue_stars SMALLINT,
                pink_type VARCHAR(16),
                pink_stars SMALLINT,
                green_stars SMALLINT,
                white_count SMALLINT,
                sparks_3star SMALLINT,
                factor_ids INTEGER[],
                factor_levels SMALLINT[],
                extra JSONB,
                historical_log_score SMALLINT,
                historical_log_score_runs INTEGER,
                current_log_score SMALLINT,
                log_score_locked_at TIMESTAMPTZ(0),
                signed BOOLEAN NOT NULL,
                received_at TIMESTAMPTZ(0),
                log_verdict VARCHAR(16) CHECK (log_verdict IN ('passed', 'incomplete', 'failed')),
                log_findings TEXT[],
                bot_verification VARCHAR(16) NOT NULL CHECK (bot_verification IN ('verified', 'mismatch', 'unseen')),
                bot_checked_at TIMESTAMPTZ(0),
                file_format SMALLINT NOT NULL DEFAULT 0,
                file_month DATE,
                file_bytes INTEGER,
                share_id VARCHAR(32),
                visibility VARCHAR(16) NOT NULL CHECK (visibility IN ('private', 'unlisted', 'public')),
                share_scope VARCHAR(16) NOT NULL CHECK (share_scope IN ('summary_only', 'full_replay')),
                redact_trainer BOOLEAN NOT NULL,
                auto_shared BOOLEAN NOT NULL,
                sharing_decided BOOLEAN NOT NULL
            );
            CREATE TABLE IF NOT EXISTS career_checks (
                run_id UUID PRIMARY KEY,
                saved_turns SMALLINT[] NOT NULL DEFAULT '{}',
                pack_due TIMESTAMPTZ(0),
                packing_until TIMESTAMPTZ(0),
                rollup_counted BOOLEAN NOT NULL,
                log_check JSONB,
                log_prints INTEGER[]
            );
            CREATE OR REPLACE FUNCTION career_jsonb_smallint(val JSONB)
            RETURNS SMALLINT LANGUAGE SQL IMMUTABLE AS $$
                SELECT CASE
                    WHEN val IS NOT NULL
                         AND jsonb_typeof(val) = 'number'
                         AND val::text ~ '^-?[0-9]+$'
                         AND (val::text)::numeric BETWEEN -32768 AND 32767
                    THEN (val::text)::smallint
                    ELSE NULL
                END
            $$;
            CREATE OR REPLACE FUNCTION career_jsonb_int(val JSONB)
            RETURNS INTEGER LANGUAGE SQL IMMUTABLE AS $$
                SELECT CASE
                    WHEN val IS NOT NULL
                         AND jsonb_typeof(val) = 'number'
                         AND val::text ~ '^-?[0-9]+$'
                         AND (val::text)::numeric BETWEEN -2147483648 AND 2147483647
                    THEN (val::text)::integer
                    ELSE NULL
                END
            $$;
            CREATE OR REPLACE FUNCTION career_jsonb_bigint(val JSONB)
            RETURNS BIGINT LANGUAGE SQL IMMUTABLE AS $$
                SELECT CASE
                    WHEN val IS NOT NULL
                         AND jsonb_typeof(val) = 'number'
                         AND val::text ~ '^-?[0-9]+$'
                         AND (val::text)::numeric BETWEEN -9223372036854775808 AND 9223372036854775807
                    THEN (val::text)::bigint
                    ELSE NULL
                END
            $$;
            CREATE OR REPLACE FUNCTION career_jsonb_spark_star(val JSONB)
            RETURNS SMALLINT LANGUAGE SQL IMMUTABLE AS $$
                SELECT CASE
                    WHEN val IS NOT NULL AND jsonb_typeof(val) = 'number' AND val::text ~ '^[1-3]$'
                        THEN (val::text)::smallint
                    WHEN val IS NOT NULL AND jsonb_typeof(val) = 'string' AND (val #>> '{}') ~ '^[1-3]$'
                        THEN (val #>> '{}')::smallint
                    ELSE NULL
                END
            $$;
            CREATE OR REPLACE FUNCTION career_jsonb_varchar16(val JSONB)
            RETURNS VARCHAR(16) LANGUAGE SQL IMMUTABLE AS $$
                SELECT CASE
                    WHEN val IS NOT NULL AND jsonb_typeof(val) = 'string' AND length(val #>> '{}') <= 16
                        THEN (val #>> '{}')::varchar(16)
                    ELSE NULL
                END
            $$;
            CREATE OR REPLACE FUNCTION career_extract_file_month(
                p_r2_prefix TEXT, p_r2_log_key TEXT, p_r2_key TEXT, p_fallback_ts TIMESTAMPTZ
            )
            RETURNS DATE LANGUAGE SQL IMMUTABLE AS $$
                SELECT COALESCE(
                    (
                        SELECT (m || '-01')::date
                        FROM (
                            SELECT COALESCE(
                                substring(p_r2_prefix FROM '(?:^|/)([0-9]{4}-(?:0[1-9]|1[0-2]))(?:/|$)'),
                                substring(p_r2_log_key FROM '(?:^|/)([0-9]{4}-(?:0[1-9]|1[0-2]))(?:/|$)'),
                                substring(p_r2_key FROM '(?:^|/)([0-9]{4}-(?:0[1-9]|1[0-2]))(?:/|$)')
                            ) AS m
                        ) sub WHERE m IS NOT NULL
                    ),
                    date_trunc('month', p_fallback_ts AT TIME ZONE 'UTC')::date
                )
            $$;
            CREATE OR REPLACE FUNCTION sync_career_from_training_run(
                src training_runs,
                prev training_runs DEFAULT NULL
            )
            RETURNS VOID LANGUAGE plpgsql AS $$
            DECLARE
                v_speed SMALLINT;
                v_stamina SMALLINT;
                v_power SMALLINT;
                v_guts SMALLINT;
                v_wit SMALLINT;
                v_rebuilt_final_stats JSONB;
                v_extra_final_stats JSONB;
                v_deck_card_ids INTEGER[] := '{}';
                v_extra_deck JSONB;
                v_fans BIGINT;
                v_races_run SMALLINT;
                v_unspent_sp INTEGER;
                v_blue_type VARCHAR(16);
                v_blue_stars SMALLINT;
                v_pink_type VARCHAR(16);
                v_pink_stars SMALLINT;
                v_green_stars SMALLINT;
                v_white_count SMALLINT;
                v_sparks_3star SMALLINT;
                v_factor_ids INTEGER[];
                v_factor_levels SMALLINT[];
                v_rebuilt_sparks JSONB;
                v_extra_sparks JSONB;
                v_extra JSONB;
                v_file_format SMALLINT;
                v_file_month DATE;
            BEGIN
                IF jsonb_typeof(src.final_stats) = 'object' THEN
                    v_speed := COALESCE(src.speed, career_jsonb_smallint(src.final_stats->'speed'));
                    v_stamina := COALESCE(src.stamina, career_jsonb_smallint(src.final_stats->'stamina'));
                    v_power := COALESCE(src.power, career_jsonb_smallint(src.final_stats->'power'));
                    v_guts := COALESCE(src.guts, career_jsonb_smallint(src.final_stats->'guts'));
                    v_wit := COALESCE(src.wit, career_jsonb_smallint(NULLIF(src.final_stats->'wit', 'null'::jsonb)), career_jsonb_smallint(src.final_stats->'wiz'));
                ELSE
                    v_speed := src.speed; v_stamina := src.stamina; v_power := src.power; v_guts := src.guts; v_wit := src.wit;
                END IF;
                v_rebuilt_final_stats := jsonb_strip_nulls(jsonb_build_object(
                    'speed', v_speed, 'stamina', v_stamina, 'power', v_power, 'guts', v_guts, 'wit', v_wit
                ));
                IF src.final_stats IS DISTINCT FROM v_rebuilt_final_stats THEN
                    v_extra_final_stats := src.final_stats;
                END IF;

                IF jsonb_typeof(src.deck) = 'array' THEN
                    SELECT COALESCE(array_agg(parsed.card_id ORDER BY parsed.ord) FILTER (WHERE parsed.card_id IS NOT NULL), '{}')
                    INTO v_deck_card_ids
                    FROM (
                        SELECT t.ord,
                            CASE
                                WHEN jsonb_typeof(t.elem) = 'number' THEN career_jsonb_int(t.elem)
                                WHEN jsonb_typeof(t.elem) = 'object' THEN career_jsonb_int(COALESCE(t.elem->'support_card_id', t.elem->'card_id', t.elem->'id'))
                            END AS card_id
                        FROM jsonb_array_elements(src.deck) WITH ORDINALITY AS t(elem, ord)
                    ) parsed;
                ELSE
                    v_deck_card_ids := COALESCE(src.deck_card_ids, '{}');
                END IF;
                IF src.deck IS DISTINCT FROM COALESCE(to_jsonb(v_deck_card_ids), '[]'::jsonb) THEN
                    v_extra_deck := src.deck;
                END IF;

                IF jsonb_typeof(src.summary_metrics) = 'object' THEN
                    v_fans := career_jsonb_bigint(src.summary_metrics->'fans');
                    v_races_run := COALESCE(career_jsonb_smallint(src.summary_metrics->'races_run'), career_jsonb_smallint(src.summary_metrics->'total_races'));
                    v_unspent_sp := COALESCE(career_jsonb_int(src.summary_metrics->'unspent_sp'), career_jsonb_int(src.summary_metrics->'skill_points'));
                END IF;

                IF jsonb_typeof(src.sparks) = 'object' THEN
                    v_blue_type := career_jsonb_varchar16(src.sparks->'blue_stat');
                    v_blue_stars := COALESCE(src.blue_stars, career_jsonb_spark_star(src.sparks->'blue_stars'));
                    v_pink_type := career_jsonb_varchar16(src.sparks->'pink_type');
                    v_pink_stars := COALESCE(src.pink_stars, career_jsonb_spark_star(src.sparks->'pink_stars'));
                    v_green_stars := career_jsonb_smallint(src.sparks->'green_stars');
                    v_white_count := career_jsonb_smallint(src.sparks->'white_count');
                    v_sparks_3star := career_jsonb_smallint(src.sparks->'total_3star_count');
                    IF (src.sparks ? 'factors') AND jsonb_typeof(src.sparks->'factors') = 'array' THEN
                        SELECT
                            COALESCE(array_agg(fid ORDER BY ord) FILTER (WHERE fid IS NOT NULL AND lvl IS NOT NULL), '{}'),
                            COALESCE(array_agg(lvl ORDER BY ord) FILTER (WHERE fid IS NOT NULL AND lvl IS NOT NULL), '{}')
                        INTO v_factor_ids, v_factor_levels
                        FROM (
                            SELECT t.ord,
                                CASE WHEN jsonb_typeof(t.elem) = 'object' THEN career_jsonb_int(t.elem->'factor_id') END AS fid,
                                CASE WHEN jsonb_typeof(t.elem) = 'object' THEN career_jsonb_smallint(t.elem->'level') END AS lvl
                            FROM jsonb_array_elements(src.sparks->'factors') WITH ORDINALITY AS t(elem, ord)
                        ) parsed;
                    END IF;
                    v_rebuilt_sparks := jsonb_strip_nulls(jsonb_build_object(
                        'blue_stat', v_blue_type, 'blue_stars', v_blue_stars,
                        'pink_type', v_pink_type, 'pink_stars', v_pink_stars,
                        'green_stars', v_green_stars, 'white_count', v_white_count,
                        'total_3star_count', v_sparks_3star,
                        'factors', CASE
                            WHEN v_factor_ids IS NOT NULL THEN (
                                SELECT COALESCE(jsonb_agg(jsonb_build_object('factor_id', t.fid, 'level', t.lvl) ORDER BY t.ord), '[]'::jsonb)
                                FROM unnest(v_factor_ids, v_factor_levels) WITH ORDINALITY AS t(fid, lvl, ord)
                            )
                        END
                    ));
                    IF src.sparks IS DISTINCT FROM v_rebuilt_sparks THEN
                        v_extra_sparks := src.sparks;
                    END IF;
                END IF;

                v_extra := jsonb_strip_nulls(jsonb_build_object(
                    'final_stats', v_extra_final_stats, 'deck', v_extra_deck, 'sparks', v_extra_sparks
                ));
                IF v_extra = '{}'::jsonb THEN
                    v_extra := NULL;
                END IF;

                v_file_format := CASE
                    WHEN src.r2_log_key LIKE '%/log.json.zst' OR src.r2_key LIKE '%/log.json.zst' THEN 1::smallint
                    ELSE 0::smallint
                END;
                v_file_month := career_extract_file_month(
                    src.r2_prefix, src.r2_log_key, src.r2_key,
                    COALESCE(src.started_at, src.completed_at, src.created_at)
                );

                INSERT INTO careers (
                    run_id, account_id, region, run_mode, status, scenario_id, card_id, trained_chara_id,
                    started_at, completed_at, created_at, updated_at,
                    has_turn_log, turn_count, last_turn, rank_score, luck_score,
                    speed, stamina, power, guts, wit,
                    deck_card_ids, deck_limit_breaks, talent_level, final_skill_ids,
                    fans, races_run, unspent_sp,
                    blue_type, blue_stars, pink_type, pink_stars, green_stars, white_count, sparks_3star,
                    factor_ids, factor_levels, extra,
                    historical_log_score, historical_log_score_runs, current_log_score, log_score_locked_at,
                    signed, received_at, log_verdict, log_findings, bot_verification, bot_checked_at,
                    file_format, file_month, file_bytes,
                    share_id, visibility, share_scope, redact_trainer, auto_shared, sharing_decided
                )
                VALUES (
                    src.run_id, src.account_id, src.region, src.run_mode, src.status, src.scenario_id, src.card_id, src.trained_chara_id,
                    src.started_at, src.completed_at, src.created_at, src.updated_at,
                    src.has_turn_log, LEAST(32767, src.turn_count)::smallint, src.last_turn::smallint, src.rank_score::integer, src.luck_score,
                    v_speed, v_stamina, v_power, v_guts, v_wit,
                    v_deck_card_ids, src.deck_limit_breaks, src.talent_level, src.final_skill_ids,
                    v_fans, v_races_run, v_unspent_sp,
                    v_blue_type, v_blue_stars, v_pink_type, v_pink_stars, v_green_stars, v_white_count, v_sparks_3star,
                    v_factor_ids, v_factor_levels, v_extra,
                    src.historical_log_score, src.historical_log_score_runs, src.current_log_score, src.log_score_locked_at,
                    src.signed, src.received_at, src.log_verdict, src.log_findings, src.bot_verification, src.bot_checked_at,
                    v_file_format, v_file_month, src.r2_size_bytes::integer,
                    src.share_id, src.visibility, src.share_scope, src.redact_trainer, src.auto_shared, src.sharing_decided
                )
                ON CONFLICT (run_id) DO UPDATE SET
                    status = EXCLUDED.status,
                    deck_card_ids = EXCLUDED.deck_card_ids,
                    deck_limit_breaks = EXCLUDED.deck_limit_breaks,
                    fans = EXCLUDED.fans,
                    races_run = EXCLUDED.races_run,
                    unspent_sp = EXCLUDED.unspent_sp,
                    extra = EXCLUDED.extra,
                    file_format = EXCLUDED.file_format,
                    file_month = EXCLUDED.file_month,
                    file_bytes = EXCLUDED.file_bytes,
                    received_at = EXCLUDED.received_at,
                    updated_at = EXCLUDED.updated_at;

                INSERT INTO career_checks (
                    run_id, saved_turns, pack_due, packing_until, rollup_counted, log_check, log_prints
                )
                VALUES (
                    src.run_id, COALESCE(src.saved_turns, '{}'), src.compaction_due, NULL, src.rollup_counted, src.log_check, src.log_prints
                )
                ON CONFLICT (run_id) DO UPDATE SET
                    saved_turns = EXCLUDED.saved_turns,
                    pack_due = EXCLUDED.pack_due,
                    rollup_counted = EXCLUDED.rollup_counted,
                    log_check = EXCLUDED.log_check,
                    log_prints = EXCLUDED.log_prints;
            END
            $$;
            CREATE OR REPLACE FUNCTION trg_sync_career_from_training_run()
            RETURNS TRIGGER LANGUAGE plpgsql AS $$
            BEGIN
                IF TG_OP = 'DELETE' THEN
                    DELETE FROM career_checks WHERE run_id = OLD.run_id;
                    DELETE FROM careers WHERE run_id = OLD.run_id;
                    RETURN NULL;
                END IF;
                PERFORM sync_career_from_training_run(NEW, CASE WHEN TG_OP = 'UPDATE' THEN OLD ELSE NULL END);
                RETURN NULL;
            END
            $$;
            DROP TRIGGER IF EXISTS trg_sync_career_from_training_run ON training_runs;
            CREATE TRIGGER trg_sync_career_from_training_run
                AFTER INSERT OR UPDATE OR DELETE ON training_runs
                FOR EACH ROW EXECUTE FUNCTION trg_sync_career_from_training_run();
            "#,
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
            axum::extract::Query(params): axum::extract::Query<HashMap<String, String>>,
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
    async fn careers_read_cutover_parity_and_privacy_end_to_end() -> anyhow::Result<()> {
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
        let manual_sparks = json!({
            "blue_stat": "speed",
            "blue_stars": 3,
            "pink_type": "mile",
            "pink_stars": 2,
            "green_stars": 1,
            "white_count": 4,
            "total_3star_count": 2,
            "factors": [{"factor_id": 103, "level": 3}]
        });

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
            crate::r2::gzip_bytes(
                &serde_json::to_vec(&json!({
                    "v": 2,
                    "run_id": running_r2_only_id,
                    "status": "in_progress",
                    "parents": [{"card_id": 100401}],
                    "summary_metrics": {"fans": 7700}
                }))
                .unwrap(),
            )
            .unwrap(),
        );
        r2_objects.insert(
            format!("runs/{running_r2_prefix}/turns/turn-001.json.gz"),
            crate::r2::gzip_bytes(
                &serde_json::to_vec(&json!({
                    "v": 2,
                    "run_id": running_r2_only_id,
                    "turn": 1,
                    "captured_at": "2026-12-29T01:00:00Z",
                    "payload": {"turn": 1, "from": "r2_failover"}
                }))
                .unwrap(),
            )
            .unwrap(),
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
            "INSERT INTO training_runs (
                 run_id, account_id, region, run_mode, status, scenario_id, card_id, trained_chara_id,
                 has_turn_log, turn_count, rank_score, luck_score,
                 speed, stamina, power, guts, wit,
                 final_stats, deck, deck_card_ids, parents, sparks, summary_metrics,
                 blue_stars, pink_stars, r2_log_key, r2_size_bytes,
                 share_id, visibility, share_scope, redact_trainer, sharing_decided,
                 historical_log_score, historical_log_score_runs, current_log_score,
                 started_at, completed_at, created_at, updated_at
             ) VALUES (
                 $1, $2, 'global', 'manual', 'completed', 4, 100101, 555,
                 TRUE, 2, 24000, 0.9,
                 1200, 800, 1000, 500, 900,
                 '{\"speed\":1200,\"stamina\":800,\"power\":1000,\"guts\":500,\"wit\":900}'::jsonb,
                 '[30001,30002]'::jsonb, ARRAY[30001,30002], $3, $4, $5,
                 3, 2, $6, 2048,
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
        .bind(&manual_parents)
        .bind(&manual_sparks)
        .bind(&manual_metrics)
        .bind(&manual_log_key)
        .execute(db)
        .await?;

        sqlx::query(
            "INSERT INTO training_runs (
                 run_id, account_id, region, run_mode, status, scenario_id, card_id,
                 has_turn_log, turn_count, rank_score,
                 speed, stamina, power, guts, wit,
                 final_stats, deck, deck_card_ids, parents, sparks, summary_metrics,
                 blue_stars, pink_stars, r2_key,
                 visibility, share_scope, redact_trainer, sharing_decided,
                 started_at, completed_at, created_at, updated_at
             ) VALUES (
                 $1, $2, 'global', 'independent', 'completed', 4, 100201,
                 FALSE, 0, 21000,
                 1100, 700, 900, 400, 800,
                 '{\"speed\":1100,\"stamina\":700,\"power\":900,\"guts\":400,\"wit\":800}'::jsonb,
                 '[{\"id\":30009,\"lb\":2}]'::jsonb, ARRAY[30009], '[]'::jsonb,
                 '{\"blue_stars\":2,\"pink_stars\":3}'::jsonb, '{\"fans\":80000}'::jsonb,
                 2, 3, $3,
                 'public', 'summary_only', FALSE, TRUE,
                 date_trunc('second', NOW()) - INTERVAL '3 hours',
                 date_trunc('second', NOW()) - INTERVAL '3 hours',
                 date_trunc('second', NOW()) - INTERVAL '3 hours',
                 date_trunc('second', NOW()) - INTERVAL '3 hours'
             )",
        )
        .bind(indep_id)
        .bind(account)
        .bind(&indep_log_key)
        .execute(db)
        .await?;

        sqlx::query(
            "INSERT INTO training_runs (
                 run_id, account_id, region, run_mode, status, scenario_id, card_id,
                 has_turn_log, turn_count, rank_score,
                 final_stats, deck, deck_card_ids, parents, sparks, summary_metrics,
                 r2_log_key, visibility, share_scope, redact_trainer, sharing_decided,
                 started_at, completed_at, created_at, updated_at
             ) VALUES (
                 $1, $2, 'global', 'manual', 'completed', 4, 100301,
                 TRUE, 1, 18000,
                 '{}'::jsonb, '[30001]'::jsonb, ARRAY[30001],
                 '[{\"trainer_name\":\"HiddenParentOwner\"}]'::jsonb, '{}'::jsonb,
                 '{\"fans\":50000,\"player_label\":\"SecretLabel\"}'::jsonb,
                 $3, 'public', 'summary_only', TRUE, TRUE,
                 date_trunc('second', NOW()) - INTERVAL '4 hours',
                 date_trunc('second', NOW()) - INTERVAL '4 hours',
                 date_trunc('second', NOW()) - INTERVAL '4 hours',
                 date_trunc('second', NOW()) - INTERVAL '4 hours'
             )",
        )
        .bind(anon_summary_id)
        .bind(account)
        .bind(&anon_log_key)
        .execute(db)
        .await?;

        sqlx::query(
            "INSERT INTO training_runs (
                 run_id, account_id, region, run_mode, status, scenario_id,
                 has_turn_log, turn_count, r2_log_key, visibility, share_scope, sharing_decided,
                 started_at, created_at, updated_at
             ) VALUES
             ($1, $4, 'global', 'manual', 'completed', 4, TRUE, 1, $5, 'unlisted', 'full_replay', TRUE,
              date_trunc('second', NOW()) - INTERVAL '5 hours', date_trunc('second', NOW()) - INTERVAL '5 hours', date_trunc('second', NOW()) - INTERVAL '5 hours'),
             ($2, $4, 'global', 'manual', 'completed', 4, TRUE, 1, $6, 'private', 'full_replay', TRUE,
              date_trunc('second', NOW()) - INTERVAL '6 hours', date_trunc('second', NOW()) - INTERVAL '6 hours', date_trunc('second', NOW()) - INTERVAL '6 hours'),
             ($3, $4, 'global', 'manual', 'abandoned', 4, TRUE, 1, $7, 'private', 'full_replay', TRUE,
              date_trunc('second', NOW()) - INTERVAL '7 hours', date_trunc('second', NOW()) - INTERVAL '7 hours', date_trunc('second', NOW()) - INTERVAL '7 hours')",
        )
        .bind(unlisted_id)
        .bind(private_id)
        .bind(abandoned_id)
        .bind(account)
        .bind(&unlisted_log_key)
        .bind(&manual_log_key)
        .bind(&abandoned_log_key)
        .execute(db)
        .await?;

        sqlx::query(
            "INSERT INTO training_runs (
                 run_id, account_id, region, run_mode, status, scenario_id,
                 has_turn_log, turn_count, r2_prefix, r2_turns_prefix,
                 visibility, share_scope, sharing_decided, started_at, created_at, updated_at
             ) VALUES (
                 $1, $2, 'global', 'manual', 'in_progress', 4,
                 TRUE, 1, $3, $4,
                 'private', 'full_replay', TRUE,
                 date_trunc('second', NOW()) - INTERVAL '8 hours',
                 date_trunc('second', NOW()) - INTERVAL '8 hours',
                 date_trunc('second', NOW()) - INTERVAL '8 hours'
             )",
        )
        .bind(running_id)
        .bind(account)
        .bind(&running_prefix)
        .bind(format!("{running_prefix}/turns"))
        .execute(db)
        .await?;

        sqlx::query(
            "INSERT INTO training_runs (
                 run_id, account_id, region, run_mode, status, scenario_id,
                 has_turn_log, turn_count, r2_prefix, r2_turns_prefix, r2_key,
                 visibility, share_scope, sharing_decided, started_at, created_at, updated_at
             ) VALUES (
                 $1, $2, 'global', 'manual', 'in_progress', 4,
                 TRUE, 1, $3, $4, $5,
                 'private', 'full_replay', TRUE,
                 date_trunc('second', NOW()) - INTERVAL '8 hours',
                 date_trunc('second', NOW()) - INTERVAL '8 hours',
                 date_trunc('second', NOW()) - INTERVAL '8 hours'
             )",
        )
        .bind(running_r2_only_id)
        .bind(account)
        .bind(&running_r2_prefix)
        .bind(format!("{running_r2_prefix}/turns/"))
        .bind(format!("{running_r2_prefix}/run.json.gz"))
        .execute(db)
        .await?;

        sqlx::query(
            "INSERT INTO training_runs (
                 run_id, account_id, region, run_mode, status, scenario_id,
                 has_turn_log, turn_count, r2_log_key, signed, log_verdict, bot_verification,
                 received_at, created_at, updated_at
             ) VALUES (
                 $1, $2, 'global', 'manual', 'completed', 4,
                 TRUE, 1, $3, FALSE, 'failed', 'unseen',
                 date_trunc('second', NOW()) - INTERVAL '40 days',
                 date_trunc('second', NOW()) - INTERVAL '40 days',
                 date_trunc('second', NOW()) - INTERVAL '40 days'
             )",
        )
        .bind(old_unverified_id)
        .bind(account)
        .bind(&manual_log_key)
        .execute(db)
        .await?;
        sqlx::query(
            "UPDATE training_runs
             SET received_at = date_trunc('second', NOW()) - INTERVAL '40 days'
             WHERE run_id = $1",
        )
        .bind(old_unverified_id)
        .execute(db)
        .await?;

        let copied = career_backfill::process_copy_batch_with_limit(db, 200).await?;
        assert!(matches!(
            copied,
            career_backfill::BackfillBatchOutcome::Processed(_)
        ));

        let mut app_state = state_with(db.clone());
        app_state.r2 = Some(Arc::new(r2));
        app_state.work_dir = Some(Arc::new(work_dir));

        let old_runs = list_runs_with_tables(db, account, &RunListQuery::default(), false).await?;
        let new_runs = list_runs_with_tables(db, account, &RunListQuery::default(), true).await?;
        assert_eq!(old_runs.len(), new_runs.len());
        let new_manual = new_runs.iter().find(|r| r.run_id == manual_pub_id).unwrap();
        assert_eq!(new_manual.parents, json!([]));
        assert_eq!(
            new_manual.r2_log_key.as_deref(),
            Some(manual_log_key.as_str())
        );
        assert_eq!(new_manual.r2_key, None);
        assert_eq!(new_manual.r2_prefix, None);
        assert_eq!(new_manual.summary_metrics["fans"], json!(120000));
        assert!(new_manual.summary_metrics.get("career_static").is_none());

        let old_detail =
            get_run_detail_with_tables(&app_state, account, manual_pub_id, true, false).await?;
        let new_detail =
            get_run_detail_with_tables(&app_state, account, manual_pub_id, true, true).await?;
        assert_eq!(new_detail.run.parents, old_detail.run.parents);
        assert_eq!(
            new_detail.run.summary_metrics["career_static"],
            old_detail.run.summary_metrics["career_static"]
        );
        assert_eq!(
            new_detail.turn_log.unwrap().into_value()?,
            old_detail.turn_log.unwrap().into_value()?
        );

        let running_detail =
            get_run_detail_with_tables(&app_state, account, running_id, true, true).await?;
        assert_eq!(running_detail.run.parents, json!([{"card_id": 100301}]));
        assert_eq!(running_detail.run.summary_metrics["fans"], json!(4200));
        assert!(running_detail.turn_log.is_some());
        assert_eq!(running_detail.run.r2_key, None);
        assert_eq!(running_detail.run.r2_prefix, None);
        assert_eq!(running_detail.run.r2_turns_prefix, None);

        let running_r2_detail =
            get_run_detail_with_tables(&app_state, account, running_r2_only_id, true, true).await?;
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

        let old_logs = training_logs::list_with_tables(
            db,
            training_logs::LogFilter {
                support: Some(30001),
                ..Default::default()
            },
            training_logs::Listing::Community,
            false,
        )
        .await?;
        let new_logs = training_logs::list_with_tables(
            db,
            training_logs::LogFilter {
                support: Some(30001),
                ..Default::default()
            },
            training_logs::Listing::Community,
            true,
        )
        .await?;
        assert_eq!(json!(old_logs), json!(new_logs));

        let old_indep_rank = rankings::best_runs_with_tables(
            db,
            &rankings::RankingsQuery {
                independent: true,
                support: Some(30009),
                ..Default::default()
            },
            false,
        )
        .await?;
        let new_indep_rank = rankings::best_runs_with_tables(
            db,
            &rankings::RankingsQuery {
                independent: true,
                support: Some(30009),
                ..Default::default()
            },
            true,
        )
        .await?;
        assert_eq!(json!(old_indep_rank), json!(new_indep_rank));

        let old_export = export_training_runs_with_tables(&app_state, account, false).await?;
        let new_export = export_training_runs_with_tables(&app_state, account, true).await?;
        assert_eq!(old_export.len(), new_export.len());
        let new_export_man = new_export
            .iter()
            .find(|r| r.run_id == manual_pub_id)
            .unwrap();
        assert_eq!(new_export_man.parents, manual_parents);

        let old_hist = training_history::history_with_tables(
            &app_state,
            account,
            &manual_pub_id.to_string(),
            false,
        )
        .await?;
        let new_hist = training_history::history_with_tables(
            &app_state,
            account,
            &manual_pub_id.to_string(),
            true,
        )
        .await?;
        assert_eq!(json!(old_hist), json!(new_hist));

        let old_pub_hist = training_history::public_history_with_tables(
            &app_state,
            account,
            &manual_pub_id.to_string(),
            false,
        )
        .await?;
        let new_pub_hist = training_history::public_history_with_tables(
            &app_state,
            account,
            &manual_pub_id.to_string(),
            true,
        )
        .await?;
        assert_eq!(json!(old_pub_hist), json!(new_pub_hist));

        let old_luck = luck::Kind::Training
            .personal_raw_with_tables(db, account, luck::View::Visitor, false)
            .await?;
        let new_luck = luck::Kind::Training
            .personal_raw_with_tables(db, account, luck::View::Visitor, true)
            .await?;
        assert_eq!(json!(old_luck), json!(new_luck));

        let old_unverified = verified_runs::unverified_with_tables(
            db,
            Utc::now() - chrono::TimeDelta::days(60),
            false,
        )
        .await?;
        let new_unverified = verified_runs::unverified_with_tables(
            db,
            Utc::now() - chrono::TimeDelta::days(60),
            true,
        )
        .await?;
        assert_eq!(old_unverified, new_unverified);
        assert!(new_unverified
            .iter()
            .any(|(_, id)| *id == old_unverified_id));

        let old_recaps = cm_replay_recaps_with_tables(db, account, false, false).await?;
        let new_recaps = cm_replay_recaps_with_tables(db, account, false, true).await?;
        assert_eq!(json!(old_recaps), json!(new_recaps));

        assert_ne!(
            competition_logs::replay_regions_cte(false, false),
            competition_logs::replay_regions_cte(false, true)
        );
        assert_ne!(
            competition_logs::replay_regions_cte(true, false),
            competition_logs::replay_regions_cte(true, true)
        );
        let gates_payload = json!({
            "race_horse_data_array": [
                {"frame_order": 1, "trained_chara_id": 555, "chara_id": 1001, "card_id": 100101}
            ]
        });
        assert_eq!(
            cm_win_rates::stored::resolve_owner_gates_from_db_with_tables(
                db,
                account,
                &gates_payload,
                &json!({}),
                false,
            )
            .await,
            cm_win_rates::stored::resolve_owner_gates_from_db_with_tables(
                db,
                account,
                &gates_payload,
                &json!({}),
                true,
            )
            .await
        );

        let anon_stranger = get_public_run_share_with_tables(
            &app_state,
            &anon_summary_id.to_string(),
            stranger_user_id,
            true,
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

        let anon_owner = get_public_run_share_with_tables(
            &app_state,
            &anon_summary_id.to_string(),
            owner_user_id,
            true,
            true,
        )
        .await?;
        assert_eq!(anon_owner.account_id.as_deref(), Some(account));
        assert!(anon_owner.turn_log.is_some());

        let unlisted_stranger = get_public_run_share_with_tables(
            &app_state,
            &unlisted_id.to_string(),
            stranger_user_id,
            true,
            true,
        )
        .await?;
        assert!(unlisted_stranger.turn_log.is_some());

        assert!(get_public_run_share_with_tables(
            &app_state,
            &private_id.to_string(),
            stranger_user_id,
            false,
            true,
        )
        .await
        .is_err());

        r2_server.abort();
        let _ = std::fs::remove_dir_all(&work_dir_root);
        schema.drop().await?;
        Ok(())
    }

    #[test]
    fn env_flag_defaults_off_and_accepts_true_or_one() {
        assert!(!read_new_career_tables_from(None));
        assert!(!read_new_career_tables_from(Some("")));
        assert!(!read_new_career_tables_from(Some("false")));
        assert!(!read_new_career_tables_from(Some("0")));
        assert!(read_new_career_tables_from(Some("true")));
        assert!(read_new_career_tables_from(Some("TRUE")));
        assert!(read_new_career_tables_from(Some("1")));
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
    fn combined_race_and_career_flag_queries_switch_tables_independently() {
        for (use_new_races, use_new_careers) in
            [(false, false), (true, false), (false, true), (true, true)]
        {
            let expected_race_from = if use_new_races {
                "FROM races"
            } else {
                "FROM race_replays"
            };
            let unexpected_race_from = if use_new_races {
                "FROM race_replays"
            } else {
                "FROM races"
            };
            let expected_career_from = if use_new_careers {
                "FROM careers"
            } else {
                "FROM training_runs"
            };
            let unexpected_career_from = if use_new_careers {
                "FROM training_runs"
            } else {
                "FROM careers"
            };

            let recaps = cm_replay_recaps_sql(use_new_races, use_new_careers);
            assert!(recaps.contains(expected_race_from));
            assert!(!recaps.contains(unexpected_race_from));
            assert!(recaps.contains(expected_career_from));
            assert!(!recaps.contains(unexpected_career_from));

            let regions = competition_logs::replay_regions_cte(use_new_races, use_new_careers);
            assert!(regions.contains(expected_race_from));
            assert!(!regions.contains(unexpected_race_from));
            assert!(regions.contains(expected_career_from));
            assert!(!regions.contains(unexpected_career_from));
        }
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
