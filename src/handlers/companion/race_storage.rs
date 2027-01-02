#![allow(dead_code)]

use anyhow::Context;
use chrono::{DateTime, Utc};
use serde_json::{json, Map, Value};
use sqlx::PgPool;
use std::collections::HashSet;
use std::io::Read;
use uuid::Uuid;

use crate::models::companion::RaceReplayRow;

pub(crate) const SETUP_FORMAT_ZSTD: i16 = 1;
pub(crate) const SETUP_ZSTD_LEVEL: i32 = 5;
pub(crate) const RACE_DICTIONARY_BYTES: usize = 112_640;
const MAX_SETUP_JSON_BYTES: u64 = 16 * 1024 * 1024;
const DEFAULT_DICT_SAMPLE_LIMIT: i64 = 5_000;

#[derive(Debug, Clone, sqlx::FromRow)]
pub(crate) struct RaceSetupWithDictRow {
    pub format: i16,
    pub dictionary_id: Option<i16>,
    pub setup: Vec<u8>,
    pub dict_data: Option<Vec<u8>>,
}

pub(crate) async fn load_race_setup<'e, E>(
    executor: E,
    replay_id: Uuid,
) -> anyhow::Result<Option<Value>>
where
    E: sqlx::PgExecutor<'e>,
{
    let row: Option<RaceSetupWithDictRow> = sqlx::query_as(
        "SELECT rs.format, rs.dictionary_id, rs.setup, rd.data AS dict_data
         FROM race_setups rs
         LEFT JOIN race_dictionaries rd ON rd.dictionary_id = rs.dictionary_id
         WHERE rs.replay_id = $1",
    )
    .bind(replay_id)
    .fetch_optional(executor)
    .await?;

    let Some(row) = row else {
        return Ok(None);
    };
    let setup_row = RaceSetupRow {
        format: row.format,
        dictionary_id: row.dictionary_id,
        setup: row.setup,
    };
    unpack_setup(&setup_row, row.dict_data.as_deref()).map(Some)
}

#[derive(Debug, Clone, sqlx::FromRow)]
pub(crate) struct RaceFromRacesRow {
    pub replay_id: Uuid,
    pub account_id: String,
    pub race_kind: String,
    pub race_id: Option<i64>,
    pub cm_id: Option<i32>,
    pub round_no: Option<i16>,
    pub race_num: Option<i16>,
    pub room_id: Option<i64>,
    pub course_id: Option<i32>,
    pub random_seed: Option<i32>,
    pub r2_key: Option<String>,
    pub r2_size_bytes: Option<i64>,
    pub sim_status: Option<String>,
    pub signed: bool,
    pub race_findings: Option<Vec<String>>,
    pub race_confirmed: bool,
    pub auto_shared: bool,
    pub share_id: Option<String>,
    pub visibility: String,
    pub redact_trainer: bool,
    pub recorded_at: DateTime<Utc>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    pub has_overview: bool,
    pub race_instance_id: Option<i32>,
    pub distance: Option<i16>,
    pub runner_count: Option<i16>,
    pub won: Option<bool>,
    pub best_rank: Option<i16>,
    pub best_card_id: Option<i32>,
    pub winner_card_id: Option<i32>,
    pub margin_ms: Option<i32>,
    pub average_finish_ms: Option<i32>,
    pub lineup_card_ids: Option<Vec<i32>>,
    pub lineup_ranks: Option<Vec<Option<i16>>>,
    pub rounds: Option<i16>,
    pub total_score: Option<i64>,
    pub own_gates: Option<Vec<i16>>,
    pub extra: Option<Value>,
}

impl RaceFromRacesRow {
    pub(crate) fn rebuilt_fields(&self) -> RaceRebuiltFields {
        RaceRebuiltFields {
            cm_id: self.cm_id,
            round_no: self.round_no,
            race_num: self.race_num,
            room_id: self.room_id,
            course_id: self.course_id,
            random_seed: self.random_seed,
            has_overview: self.has_overview,
            race_instance_id: self.race_instance_id,
            distance: self.distance,
            runner_count: self.runner_count,
            won: self.won,
            best_rank: self.best_rank,
            best_card_id: self.best_card_id,
            winner_card_id: self.winner_card_id,
            margin_ms: self.margin_ms,
            average_finish_ms: self.average_finish_ms,
            lineup_card_ids: self.lineup_card_ids.clone(),
            lineup_ranks: self.lineup_ranks.clone(),
            rounds: self.rounds,
            total_score: self.total_score,
            own_gates: self.own_gates.clone(),
            extra: self.extra.clone(),
        }
    }

    pub(crate) fn into_race_replay_row(self, include_overview: bool) -> RaceReplayRow {
        let fields = self.rebuilt_fields();
        let summary = if include_overview {
            rebuild_summary_with_overview(&fields)
        } else {
            rebuild_summary(&fields)
        };
        RaceReplayRow {
            replay_id: self.replay_id,
            account_id: self.account_id,
            race_kind: self.race_kind,
            race_id: self.race_id,
            cm_id: self.cm_id,
            round_no: self.round_no,
            race_num: self.race_num,
            room_id: self.room_id,
            course_id: self.course_id,
            random_seed: self.random_seed,
            r2_key: self.r2_key,
            r2_size_bytes: self.r2_size_bytes,
            sim_status: self.sim_status,
            signed: self.signed,
            race_findings: self.race_findings,
            race_confirmed: self.race_confirmed,
            verification: None,
            verification_reason: None,
            summary,
            auto_shared: self.auto_shared,
            share_id: self.share_id,
            visibility: self.visibility,
            redact_trainer: self.redact_trainer,
            recorded_at: self.recorded_at,
            created_at: self.created_at,
            updated_at: self.updated_at,
        }
    }

    pub(crate) fn into_export_race_replay_row(self) -> RaceReplayRow {
        let fields = self.rebuilt_fields();
        RaceReplayRow {
            replay_id: self.replay_id,
            account_id: self.account_id,
            race_kind: self.race_kind,
            race_id: self.race_id,
            cm_id: self.cm_id,
            round_no: None,
            race_num: None,
            room_id: None,
            course_id: None,
            random_seed: None,
            r2_key: self.r2_key,
            r2_size_bytes: self.r2_size_bytes,
            sim_status: None,
            signed: false,
            race_findings: None,
            race_confirmed: false,
            verification: None,
            verification_reason: None,
            summary: rebuild_summary(&fields),
            auto_shared: false,
            share_id: self.share_id,
            visibility: self.visibility,
            redact_trainer: self.redact_trainer,
            recorded_at: self.recorded_at,
            created_at: self.created_at,
            updated_at: self.updated_at,
        }
    }
}

pub(crate) const RACES_SELECT_COLUMNS: &str =
    "r.replay_id, r.account_id, r.race_kind, r.race_id, r.cm_id,
       r.round_no, r.race_num, r.room_id, r.course_id, r.random_seed,
       r.recording_key AS r2_key, r.recording_bytes AS r2_size_bytes,
       r.sim_status, r.signed, r.race_findings, r.race_confirmed,
       r.auto_shared, r.share_id, r.visibility, r.redact_trainer,
       r.recorded_at, r.created_at, r.updated_at,
       r.has_overview, r.race_instance_id, r.distance, r.runner_count, r.won,
       r.best_rank, r.best_card_id, r.winner_card_id, r.margin_ms, r.average_finish_ms,
       r.lineup_card_ids, r.lineup_ranks, r.rounds, r.total_score, r.own_gates, r.extra";

#[derive(Debug, Clone, sqlx::FromRow)]
pub(crate) struct RaceSetupRow {
    pub format: i16,
    pub dictionary_id: Option<i16>,
    pub setup: Vec<u8>,
}

#[derive(Debug, Clone, sqlx::FromRow)]
pub(crate) struct RaceRebuiltFields {
    pub cm_id: Option<i32>,
    pub round_no: Option<i16>,
    pub race_num: Option<i16>,
    pub room_id: Option<i64>,
    pub course_id: Option<i32>,
    pub random_seed: Option<i32>,
    pub has_overview: bool,
    pub race_instance_id: Option<i32>,
    pub distance: Option<i16>,
    pub runner_count: Option<i16>,
    pub won: Option<bool>,
    pub best_rank: Option<i16>,
    pub best_card_id: Option<i32>,
    pub winner_card_id: Option<i32>,
    pub margin_ms: Option<i32>,
    pub average_finish_ms: Option<i32>,
    pub lineup_card_ids: Option<Vec<i32>>,
    pub lineup_ranks: Option<Vec<Option<i16>>>,
    pub rounds: Option<i16>,
    pub total_score: Option<i64>,
    pub own_gates: Option<Vec<i16>>,
    pub extra: Option<Value>,
}

pub(crate) fn pack_setup(setup: &Value, dictionary: Option<&[u8]>) -> anyhow::Result<Vec<u8>> {
    let json_bytes = serde_json::to_vec(setup).context("failed to serialize setup JSON")?;
    let mut encoder = match dictionary {
        Some(dict) => zstd::stream::Encoder::with_dictionary(Vec::new(), SETUP_ZSTD_LEVEL, dict)
            .context("failed to create zstd encoder with dictionary")?,
        None => zstd::stream::Encoder::new(Vec::new(), SETUP_ZSTD_LEVEL)
            .context("failed to create zstd encoder")?,
    };
    std::io::Write::write_all(&mut encoder, &json_bytes)
        .context("failed to write setup bytes to zstd encoder")?;
    encoder.finish().context("failed to finalize zstd setup")
}

pub(crate) fn unpack_setup(row: &RaceSetupRow, dictionary: Option<&[u8]>) -> anyhow::Result<Value> {
    if row.format != SETUP_FORMAT_ZSTD {
        anyhow::bail!("unsupported race setup format {}", row.format);
    }
    unpack_setup_bytes(&row.setup, dictionary)
}

fn read_limited_json<R: Read>(reader: R) -> anyhow::Result<Value> {
    let mut out = Vec::new();
    reader
        .take(MAX_SETUP_JSON_BYTES + 1)
        .read_to_end(&mut out)
        .context("failed to decompress zstd setup")?;
    anyhow::ensure!(
        out.len() as u64 <= MAX_SETUP_JSON_BYTES,
        "decompressed setup exceeds size limit"
    );
    serde_json::from_slice(&out).context("failed to parse decompressed setup JSON")
}

pub(crate) fn unpack_setup_bytes(
    compressed: &[u8],
    dictionary: Option<&[u8]>,
) -> anyhow::Result<Value> {
    match dictionary {
        Some(dict) => {
            let decoder = zstd::stream::Decoder::with_dictionary(compressed, dict)
                .context("failed to create zstd decoder with dictionary")?;
            read_limited_json(decoder)
        }
        None => {
            let decoder =
                zstd::stream::Decoder::new(compressed).context("failed to create zstd decoder")?;
            read_limited_json(decoder)
        }
    }
}

pub(crate) fn pack_and_verify_setup(
    setup: &Value,
    dictionary: Option<&[u8]>,
) -> anyhow::Result<Vec<u8>> {
    let packed = pack_setup(setup, dictionary)?;
    let unpacked = unpack_setup_bytes(&packed, dictionary)?;
    anyhow::ensure!(
        unpacked == *setup,
        "compressed race setup round-trip mismatch"
    );
    Ok(packed)
}

pub(crate) async fn latest_race_dictionary(
    db: &PgPool,
) -> Result<Option<(i16, Vec<u8>)>, sqlx::Error> {
    sqlx::query_as(
        "SELECT dictionary_id, data \
         FROM race_dictionaries \
         ORDER BY dictionary_id DESC \
         LIMIT 1",
    )
    .fetch_optional(db)
    .await
}

pub(crate) fn train_dictionary_from_samples(
    samples: &[Vec<u8>],
    max_size: usize,
) -> anyhow::Result<Vec<u8>> {
    anyhow::ensure!(
        !samples.is_empty(),
        "cannot train dictionary without samples"
    );
    zstd::dict::from_samples(samples, max_size).context("zstd dictionary training failed")
}

pub(crate) async fn train_race_dictionary(
    db: &PgPool,
    sample_limit: Option<i64>,
) -> anyhow::Result<Option<(i16, usize, usize)>> {
    let limit = sample_limit
        .unwrap_or(DEFAULT_DICT_SAMPLE_LIMIT)
        .clamp(1, 50_000);
    let rows: Vec<RaceSetupWithDictRow> = sqlx::query_as(
        "SELECT rs.format, rs.dictionary_id, rs.setup, rd.data AS dict_data
         FROM race_setups rs
         JOIN races r ON r.replay_id = rs.replay_id
         LEFT JOIN race_dictionaries rd ON rd.dictionary_id = rs.dictionary_id
         ORDER BY r.recorded_at DESC
         LIMIT $1",
    )
    .bind(limit)
    .fetch_all(db)
    .await
    .context("failed to load race_setups samples for dictionary training")?;

    if rows.is_empty() {
        return Ok(None);
    }

    let mut samples = Vec::with_capacity(rows.len());
    for row in rows {
        let setup_row = RaceSetupRow {
            format: row.format,
            dictionary_id: row.dictionary_id,
            setup: row.setup,
        };
        let unpacked = unpack_setup(&setup_row, row.dict_data.as_deref())?;
        samples.push(serde_json::to_vec(&unpacked).context("failed to encode setup sample")?);
    }

    let sample_count = samples.len();
    let dict = tokio::task::spawn_blocking(move || {
        train_dictionary_from_samples(&samples, RACE_DICTIONARY_BYTES)
    })
    .await
    .context("dictionary training task panicked")??;
    let dict_len = dict.len();

    let mut tx = db.begin().await?;
    sqlx::query("LOCK TABLE race_dictionaries IN EXCLUSIVE MODE")
        .execute(&mut *tx)
        .await?;
    let next_id: i32 = sqlx::query_scalar(
        "SELECT COALESCE(MAX(dictionary_id), 0)::integer + 1 FROM race_dictionaries",
    )
    .fetch_one(&mut *tx)
    .await?;
    let dictionary_id =
        i16::try_from(next_id).context("race_dictionaries dictionary_id exceeded SMALLINT")?;
    sqlx::query("INSERT INTO race_dictionaries (dictionary_id, data) VALUES ($1, $2)")
        .bind(dictionary_id)
        .bind(&dict)
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;

    Ok(Some((dictionary_id, sample_count, dict_len)))
}

#[derive(Debug, Clone)]
pub(crate) struct NormalizedOverview {
    pub race_instance_id: Option<i32>,
    pub distance: Option<i16>,
    pub runner_count: Option<i16>,
    pub won: Option<bool>,
    pub best_rank: Option<i16>,
    pub best_card_id: Option<i32>,
    pub winner_card_id: Option<i32>,
    pub margin_ms: Option<i32>,
    pub average_finish_ms: Option<i32>,
    pub lineup_card_ids: Option<Vec<i32>>,
    pub lineup_ranks: Option<Vec<Option<i16>>>,
    pub rounds: Option<i16>,
    pub total_score: Option<i64>,
    pub extra: Option<Value>,
}

fn json_exact_i64(val: &Value) -> Option<i64> {
    val.as_i64()
}

fn json_exact_i32(val: &Value) -> Option<i32> {
    json_exact_i64(val).and_then(|v| i32::try_from(v).ok())
}

fn json_exact_i16(val: &Value) -> Option<i16> {
    json_exact_i64(val).and_then(|v| i16::try_from(v).ok())
}

fn json_exact_i32_array(val: &Value) -> Option<Vec<i32>> {
    let items = val.as_array()?;
    let mut out = Vec::with_capacity(items.len());
    for item in items {
        out.push(json_exact_i32(item)?);
    }
    Some(out)
}

fn json_exact_opt_i16_array(val: &Value) -> Option<Vec<Option<i16>>> {
    let items = val.as_array()?;
    let mut out = Vec::with_capacity(items.len());
    for item in items {
        if item.is_null() {
            out.push(None);
        } else {
            out.push(Some(json_exact_i16(item)?));
        }
    }
    Some(out)
}

fn append_omits_key(
    extra_map: &mut Map<String, Value>,
    container_key: &str,
    omit_key: &str,
    keys: &[&str],
) {
    if keys.is_empty() {
        return;
    }
    if extra_map
        .get(container_key)
        .is_some_and(|val| !val.is_object())
    {
        return;
    }
    let mut list: Vec<String> = extra_map
        .get(omit_key)
        .and_then(Value::as_array)
        .map(|arr| {
            arr.iter()
                .filter_map(Value::as_str)
                .map(str::to_owned)
                .collect()
        })
        .unwrap_or_default();
    for key in keys {
        if !list.iter().any(|existing| existing == key) {
            list.push((*key).to_owned());
        }
    }
    if !list.is_empty() {
        extra_map.insert(omit_key.into(), json!(list));
    }
}

pub(crate) fn merge_extra_omits(
    existing_extra: Option<&Value>,
    summary_omits: &[&str],
    overview_omits: &[&str],
) -> Option<Value> {
    let mut extra_map = existing_extra
        .and_then(Value::as_object)
        .cloned()
        .unwrap_or_default();
    append_omits_key(&mut extra_map, "summary", "summary_omit", summary_omits);
    append_omits_key(&mut extra_map, "overview", "overview_omit", overview_omits);
    (!extra_map.is_empty()).then_some(Value::Object(extra_map))
}

pub(crate) fn normalize_overview_for_race(
    overview: &Value,
    effective_course_id: Option<i32>,
    existing_extra: Option<&Value>,
    newly_filled_summary_omits: &[&str],
) -> NormalizedOverview {
    let mut extra_map = existing_extra
        .and_then(Value::as_object)
        .cloned()
        .unwrap_or_default();
    extra_map.remove("overview");
    extra_map.remove("overview_omit");
    append_omits_key(
        &mut extra_map,
        "summary",
        "summary_omit",
        newly_filled_summary_omits,
    );

    let mut normalized = NormalizedOverview {
        race_instance_id: None,
        distance: None,
        runner_count: None,
        won: None,
        best_rank: None,
        best_card_id: None,
        winner_card_id: None,
        margin_ms: None,
        average_finish_ms: None,
        lineup_card_ids: None,
        lineup_ranks: None,
        rounds: None,
        total_score: None,
        extra: None,
    };

    if let Some(obj) = overview.as_object() {
        normalized.race_instance_id = obj.get("race_instance_id").and_then(json_exact_i32);
        normalized.distance = obj.get("distance").and_then(json_exact_i16);
        normalized.runner_count = obj.get("runner_count").and_then(json_exact_i16);
        normalized.won = obj.get("won").and_then(Value::as_bool);
        normalized.best_rank = obj.get("best_rank").and_then(json_exact_i16);
        normalized.best_card_id = obj.get("best_card_id").and_then(json_exact_i32);
        normalized.winner_card_id = obj.get("winner_card_id").and_then(json_exact_i32);
        normalized.margin_ms = obj.get("margin_ms").and_then(json_exact_i32);
        normalized.average_finish_ms = obj.get("average_finish_ms").and_then(json_exact_i32);
        normalized.lineup_card_ids = obj.get("lineup_card_ids").and_then(json_exact_i32_array);
        normalized.lineup_ranks = obj.get("lineup_ranks").and_then(json_exact_opt_i16_array);
        normalized.rounds = obj.get("rounds").and_then(json_exact_i16);
        normalized.total_score = obj.get("total_score").and_then(json_exact_i64);

        let mut overview_extra = Map::new();
        for (key, val) in obj {
            let stored_in_column = match key.as_str() {
                "race_instance_id" => normalized.race_instance_id.is_some(),
                "distance" => normalized.distance.is_some(),
                "runner_count" => normalized.runner_count.is_some(),
                "won" => normalized.won.is_some(),
                "best_rank" => normalized.best_rank.is_some(),
                "best_card_id" => normalized.best_card_id.is_some(),
                "winner_card_id" => normalized.winner_card_id.is_some(),
                "margin_ms" => normalized.margin_ms.is_some(),
                "average_finish_ms" => normalized.average_finish_ms.is_some(),
                "lineup_card_ids" => normalized.lineup_card_ids.is_some(),
                "lineup_ranks" => normalized.lineup_ranks.is_some(),
                "rounds" => normalized.rounds.is_some(),
                "total_score" => normalized.total_score.is_some(),
                "course_id" => {
                    effective_course_id.is_some() && json_exact_i32(val) == effective_course_id
                }
                _ => false,
            };
            if !stored_in_column {
                overview_extra.insert(key.clone(), val.clone());
            }
        }
        if !overview_extra.is_empty() {
            extra_map.insert("overview".into(), Value::Object(overview_extra));
        }
        if effective_course_id.is_some() && !obj.contains_key("course_id") {
            extra_map.insert("overview_omit".into(), json!(["course_id"]));
        }
    } else {
        extra_map.insert("overview".into(), overview.clone());
    }

    normalized.extra = (!extra_map.is_empty()).then_some(Value::Object(extra_map));
    normalized
}

fn omit_set<'a>(extra: Option<&'a Value>, key: &str) -> HashSet<&'a str> {
    extra
        .and_then(|obj| obj.get(key))
        .and_then(Value::as_array)
        .map(|items| items.iter().filter_map(Value::as_str).collect())
        .unwrap_or_default()
}

pub(crate) fn rebuild_summary(row: &RaceRebuiltFields) -> Value {
    let extra_summary = row.extra.as_ref().and_then(|extra| extra.get("summary"));
    if let Some(raw) = extra_summary.filter(|val| !val.is_object()) {
        return raw.clone();
    }

    let omitted = omit_set(row.extra.as_ref(), "summary_omit");
    let mut map = Map::new();

    if !omitted.contains("cm_id") {
        if let Some(v) = row.cm_id {
            map.insert("cm_id".into(), json!(v));
        }
    }
    if !omitted.contains("round_no") {
        if let Some(v) = row.round_no {
            map.insert("round_no".into(), json!(v));
        }
    }
    if !omitted.contains("race_num") {
        if let Some(v) = row.race_num {
            map.insert("race_num".into(), json!(v));
        }
    }
    if !omitted.contains("room_id") {
        if let Some(v) = row.room_id {
            map.insert("room_id".into(), json!(v));
        }
    }
    if !omitted.contains("course_id") {
        if let Some(v) = row.course_id {
            map.insert("course_id".into(), json!(v));
        }
    }
    if !omitted.contains("random_seed") {
        if let Some(v) = row.random_seed {
            map.insert("random_seed".into(), json!(v));
        }
    }
    if let Some(gates) = &row.own_gates {
        map.insert("own_gates".into(), json!(gates));
    }

    if let Some(Value::Object(extra_obj)) = extra_summary {
        for (k, v) in extra_obj {
            map.insert(k.clone(), v.clone());
        }
    }

    Value::Object(map)
}

pub(crate) fn rebuild_overview(row: &RaceRebuiltFields) -> Option<Value> {
    if !row.has_overview {
        return None;
    }

    let extra_overview = row.extra.as_ref().and_then(|extra| extra.get("overview"));
    if let Some(raw) = extra_overview.filter(|val| !val.is_object()) {
        return Some(raw.clone());
    }

    let omitted = omit_set(row.extra.as_ref(), "overview_omit");
    let mut map = Map::new();

    if !omitted.contains("course_id") {
        if let Some(v) = row.course_id {
            map.insert("course_id".into(), json!(v));
        }
    }
    if let Some(v) = row.race_instance_id {
        map.insert("race_instance_id".into(), json!(v));
    }
    if let Some(v) = row.distance {
        map.insert("distance".into(), json!(v));
    }
    if let Some(v) = row.runner_count {
        map.insert("runner_count".into(), json!(v));
    }
    if let Some(v) = row.won {
        map.insert("won".into(), json!(v));
    }
    if let Some(v) = row.best_rank {
        map.insert("best_rank".into(), json!(v));
    }
    if let Some(v) = row.best_card_id {
        map.insert("best_card_id".into(), json!(v));
    }
    if let Some(v) = row.winner_card_id {
        map.insert("winner_card_id".into(), json!(v));
    }
    if let Some(v) = row.margin_ms {
        map.insert("margin_ms".into(), json!(v));
    }
    if let Some(v) = row.average_finish_ms {
        map.insert("average_finish_ms".into(), json!(v));
    }
    if let Some(v) = &row.lineup_card_ids {
        map.insert("lineup_card_ids".into(), json!(v));
    }
    if let Some(v) = &row.lineup_ranks {
        map.insert("lineup_ranks".into(), json!(v));
    }
    if let Some(v) = row.rounds {
        map.insert("rounds".into(), json!(v));
    }
    if let Some(v) = row.total_score {
        map.insert("total_score".into(), json!(v));
    }

    if let Some(Value::Object(extra_obj)) = extra_overview {
        for (k, v) in extra_obj {
            map.insert(k.clone(), v.clone());
        }
    }

    Some(Value::Object(map))
}

pub(crate) fn rebuild_summary_with_overview(row: &RaceRebuiltFields) -> Value {
    let mut summary = rebuild_summary(row);
    let Some(overview) = rebuild_overview(row) else {
        return summary;
    };
    if overview.as_object().is_some_and(|m| m.is_empty()) {
        return summary;
    }
    if let Some(obj) = summary.as_object_mut() {
        obj.insert("overview".into(), overview);
    }
    summary
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::handlers::test_support::TestSchema;
    use uuid::Uuid;

    const FIXTURE: &str = include_str!("../../../fixtures/race_setup_v1.json");
    const RACES_MIGRATION: &str =
        include_str!("../../../migrations/20261231000000_races_and_race_setups.sql");

    fn synthetic_training_samples(base_setups: &[Value]) -> Vec<Vec<u8>> {
        let mut samples = Vec::new();
        for variant in 0..160 {
            for base in base_setups {
                let mut mutated = base.clone();
                if let Some(obj) = mutated.as_object_mut() {
                    obj.insert("random_seed".into(), json!(10_000 + variant));
                    if obj.contains_key("room_id") {
                        obj.insert("room_id".into(), json!(900_000_000 + variant));
                    }
                    if let Some(horses) = obj
                        .get_mut("race_horse_data_array")
                        .and_then(Value::as_array_mut)
                    {
                        for (idx, horse) in horses.iter_mut().enumerate() {
                            if let Some(hobj) = horse.as_object_mut() {
                                hobj.insert(
                                    "speed".into(),
                                    json!(1100 + ((variant * 7 + idx) % 400)),
                                );
                            }
                        }
                    }
                }
                samples.push(serde_json::to_vec(&mutated).unwrap());
            }
        }
        samples
    }

    #[test]
    fn pack_and_unpack_setup_round_trips_fixture_with_and_without_dictionary() {
        let parsed: Value = serde_json::from_str(FIXTURE).unwrap();
        let setups: Vec<Value> = parsed["setups"]
            .as_array()
            .unwrap()
            .iter()
            .map(|entry| entry["payload"].clone())
            .collect();
        assert_eq!(setups.len(), 4);

        let samples = synthetic_training_samples(&setups);
        let dictionary = train_dictionary_from_samples(&samples, RACE_DICTIONARY_BYTES).unwrap();
        assert!(!dictionary.is_empty());
        assert!(dictionary.len() <= RACE_DICTIONARY_BYTES);

        for entry in parsed["setups"].as_array().unwrap() {
            let name = entry["name"].as_str().unwrap();
            let payload = &entry["payload"];

            let packed_plain = pack_and_verify_setup(payload, None).unwrap();
            let row_plain = RaceSetupRow {
                format: SETUP_FORMAT_ZSTD,
                dictionary_id: None,
                setup: packed_plain.clone(),
            };
            assert_eq!(
                unpack_setup(&row_plain, None).unwrap(),
                *payload,
                "plain setup round-trip failed for {name}"
            );

            let packed_dict = pack_and_verify_setup(payload, Some(&dictionary)).unwrap();
            let row_dict = RaceSetupRow {
                format: SETUP_FORMAT_ZSTD,
                dictionary_id: Some(1),
                setup: packed_dict.clone(),
            };
            assert_eq!(
                unpack_setup(&row_dict, Some(&dictionary)).unwrap(),
                *payload,
                "dictionary setup round-trip failed for {name}"
            );
            assert!(
                packed_dict.len() < packed_plain.len(),
                "expected dictionary compression to shrink {name}: dict={} plain={}",
                packed_dict.len(),
                packed_plain.len()
            );
        }

        let bad_format = RaceSetupRow {
            format: 2,
            dictionary_id: None,
            setup: vec![],
        };
        assert!(unpack_setup(&bad_format, None).is_err());
        assert!(unpack_setup_bytes(b"not-valid-zstd", None).is_err());
    }

    #[test]
    fn rebuild_summary_and_overview_cover_empty_missing_wrong_types_and_null_ranks() {
        let row = RaceRebuiltFields {
            cm_id: Some(24),
            round_no: Some(2),
            race_num: Some(5),
            room_id: Some(555),
            course_id: Some(10301),
            random_seed: Some(4242),
            has_overview: true,
            race_instance_id: Some(600027),
            distance: Some(1600),
            runner_count: Some(9),
            won: None,
            best_rank: None,
            best_card_id: None,
            winner_card_id: Some(100101),
            margin_ms: Some(125),
            average_finish_ms: Some(92063),
            lineup_card_ids: Some(vec![100101, 100201]),
            lineup_ranks: Some(vec![Some(3), None]),
            rounds: None,
            total_score: None,
            own_gates: Some(vec![2, 5]),
            extra: Some(json!({
                "summary": {
                    "race_instance_id": 600027,
                    "course_id": "invalid_string"
                },
                "summary_omit": ["cm_id"],
                "overview_omit": ["course_id"]
            })),
        };

        assert_eq!(
            rebuild_summary(&row),
            json!({
                "round_no": 2,
                "race_num": 5,
                "room_id": 555,
                "course_id": "invalid_string",
                "random_seed": 4242,
                "own_gates": [2, 5],
                "race_instance_id": 600027
            })
        );
        assert_eq!(
            rebuild_overview(&row),
            Some(json!({
                "race_instance_id": 600027,
                "distance": 1600,
                "runner_count": 9,
                "winner_card_id": 100101,
                "margin_ms": 125,
                "average_finish_ms": 92063,
                "lineup_card_ids": [100101, 100201],
                "lineup_ranks": [3, null]
            }))
        );
    }

    async fn setup_race_schema() -> anyhow::Result<TestSchema> {
        let schema = TestSchema::create().await?;
        for sql in [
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
                "../../../migrations/20261223020001_race_replays_setup_and_sim_verification.sql"
            ),
            include_str!("../../../migrations/20261223020004_record_sharing.sql"),
            include_str!("../../../migrations/20261227000001_signed_companion_records.sql"),
            include_str!("../../../migrations/20261227110000_race_checks.sql"),
            RACES_MIGRATION,
            RACES_MIGRATION,
        ] {
            sqlx::raw_sql(sql).execute(&schema.db).await?;
        }
        Ok(schema)
    }

    #[tokio::test]
    #[ignore = "requires ACCOUNT_TEST_DATABASE_URL"]
    async fn migration_trigger_reconstruction_and_dictionary_trainer_work_end_to_end(
    ) -> anyhow::Result<()> {
        let schema = setup_race_schema().await?;
        let db = &schema.db;

        let cases = [
            (
                "cm",
                Some(600027_i64),
                Some(24_i32),
                Some(2_i16),
                Some(5_i16),
                Some(999000111_i64),
                Some(10301_i32),
                Some(4242_i32),
                json!({
                    "race_instance_id": 600027,
                    "cm_id": 24,
                    "round_no": 2,
                    "race_num": 5,
                    "room_id": 999000111,
                    "course_id": 10301,
                    "random_seed": 4242,
                    "own_gates": [2, 5, 8]
                }),
                Some(json!({
                    "course_id": 10301,
                    "distance": 1600,
                    "runner_count": 9,
                    "winner_card_id": 100201,
                    "best_card_id": 100101,
                    "best_rank": 2,
                    "won": false,
                    "lineup_card_ids": [100101, 100201],
                    "lineup_ranks": [2, null],
                    "margin_ms": 125,
                    "average_finish_ms": 92063
                })),
            ),
            (
                "loh",
                Some(700012),
                None,
                None,
                None,
                None,
                Some(10504),
                Some(-177312),
                json!({
                    "race_instance_id": 700012,
                    "own_gates": [1, 3],
                    "random_seed": -177312,
                    "round": 4,
                    "gained_league_score": 300
                }),
                Some(json!({
                    "course_id": 10504,
                    "runner_count": 12,
                    "lineup_card_ids": [100301]
                })),
            ),
            (
                "room_match",
                None,
                None,
                None,
                None,
                Some(555777),
                Some(10606),
                Some(884422),
                json!({
                    "room_id": 555777,
                    "course_id": 10606,
                    "random_seed": 884422,
                    "race_type": 3
                }),
                None,
            ),
            (
                "tt",
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                json!({
                    "rounds": 5,
                    "total_score": 123456,
                    "opponent": "Synthetic Rival"
                }),
                Some(json!({
                    "rounds": 5,
                    "total_score": 123456,
                    "lineup_card_ids": [100801, 101001]
                })),
            ),
            (
                "other",
                None,
                Some(12),
                None,
                None,
                None,
                Some(10101),
                None,
                json!({}),
                Some(json!({})),
            ),
            (
                "room_match",
                None,
                None,
                None,
                None,
                None,
                Some(10101),
                None,
                json!({
                    "course_id": "bad_type",
                    "own_gates": ["not_an_int"],
                    "custom_flag": true
                }),
                Some(json!({
                    "best_rank": 999999,
                    "won": "not_bool",
                    "lineup_ranks": [1, "bad"]
                })),
            ),
        ];

        let mut replay_ids = Vec::new();
        for (idx, case) in cases.iter().enumerate() {
            let replay_id = Uuid::new_v4();
            replay_ids.push(replay_id);
            sqlx::query(
                "INSERT INTO race_replays (
                    replay_id, account_id, race_kind, race_id, cm_id, round_no, race_num,
                    room_id, course_id, random_seed, r2_key, summary, owner_overview, setup_json
                 ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14)",
            )
            .bind(replay_id)
            .bind("123456789012")
            .bind(case.0)
            .bind(case.1)
            .bind(case.2)
            .bind(case.3)
            .bind(case.4)
            .bind(case.5)
            .bind(case.6)
            .bind(case.7)
            .bind(format!("u/123456789012/2026-12/{replay_id}.json.gz"))
            .bind(&case.8)
            .bind(&case.9)
            .bind(json!({"course_id": 10301, "random_seed": idx}))
            .execute(db)
            .await?;

            let rebuilt = sqlx::query_as::<_, RaceRebuiltFields>(
                "SELECT cm_id, round_no, race_num, room_id, course_id, random_seed,
                        has_overview, race_instance_id, distance, runner_count, won,
                        best_rank, best_card_id, winner_card_id, margin_ms, average_finish_ms,
                        lineup_card_ids, lineup_ranks, rounds, total_score, own_gates, extra
                 FROM races
                 WHERE replay_id = $1",
            )
            .bind(replay_id)
            .fetch_one(db)
            .await?;

            assert_eq!(
                rebuild_summary(&rebuilt),
                case.8,
                "case {idx} summary mismatch"
            );
            assert_eq!(
                rebuild_overview(&rebuilt),
                case.9,
                "case {idx} overview mismatch"
            );
        }

        sqlx::query("INSERT INTO race_setups (replay_id, format, setup) VALUES ($1, 1, $2)")
            .bind(replay_ids[0])
            .bind(b"dummy".as_slice())
            .execute(db)
            .await?;

        sqlx::query(
            "UPDATE race_replays SET sim_status = 'verified', r2_key = NULL WHERE replay_id = $1",
        )
        .bind(replay_ids[0])
        .execute(db)
        .await?;
        let (sim_status, rec_key): (String, Option<String>) =
            sqlx::query_as("SELECT sim_status, recording_key FROM races WHERE replay_id = $1")
                .bind(replay_ids[0])
                .fetch_one(db)
                .await?;
        assert_eq!(sim_status, "verified");
        assert!(rec_key.is_none());

        sqlx::query("DELETE FROM race_replays WHERE replay_id = $1")
            .bind(replay_ids[0])
            .execute(db)
            .await?;
        let races_left: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM races WHERE replay_id = $1")
            .bind(replay_ids[0])
            .fetch_one(db)
            .await?;
        let setups_left: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM race_setups WHERE replay_id = $1")
                .bind(replay_ids[0])
                .fetch_one(db)
                .await?;
        assert_eq!(races_left, 0);
        assert_eq!(setups_left, 0);

        schema.drop().await?;
        Ok(())
    }

    #[test]
    fn normalize_overview_and_rebuild_summary_with_overview_round_trip() {
        let overview = json!({
            "race_instance_id": 600027,
            "distance": 1600,
            "runner_count": 9,
            "won": true,
            "best_rank": 1,
            "best_card_id": 100101,
            "winner_card_id": 100101,
            "margin_ms": 120,
            "average_finish_ms": 95120,
            "lineup_card_ids": [100101, 100201],
            "lineup_ranks": [1, null],
            "custom_note": "extra"
        });
        let normalized = normalize_overview_for_race(
            &overview,
            Some(10301),
            Some(&json!({"summary": {"round_no": 1}})),
            &["course_id"],
        );
        let fields = RaceRebuiltFields {
            cm_id: Some(25),
            round_no: Some(1),
            race_num: Some(2),
            room_id: None,
            course_id: Some(10301),
            random_seed: Some(42),
            has_overview: true,
            race_instance_id: normalized.race_instance_id,
            distance: normalized.distance,
            runner_count: normalized.runner_count,
            won: normalized.won,
            best_rank: normalized.best_rank,
            best_card_id: normalized.best_card_id,
            winner_card_id: normalized.winner_card_id,
            margin_ms: normalized.margin_ms,
            average_finish_ms: normalized.average_finish_ms,
            lineup_card_ids: normalized.lineup_card_ids,
            lineup_ranks: normalized.lineup_ranks,
            rounds: normalized.rounds,
            total_score: normalized.total_score,
            own_gates: Some(vec![1, 4, 7]),
            extra: normalized.extra,
        };
        assert_eq!(rebuild_overview(&fields), Some(overview));
        let summary = rebuild_summary(&fields);
        assert!(summary.get("course_id").is_none());
        assert_eq!(summary["cm_id"], 25);
        assert_eq!(summary["round_no"], 1);
        let combined = rebuild_summary_with_overview(&fields);
        assert_eq!(combined["overview"]["won"], true);
        assert_eq!(combined["overview"]["custom_note"], "extra");
    }

    #[tokio::test]
    #[ignore = "requires ACCOUNT_TEST_DATABASE_URL"]
    async fn races_cutover_end_to_end_and_dictionary_trainer() -> anyhow::Result<()> {
        use crate::handlers::companion::{
            cm_replay_recaps, cm_win_rates, competition_logs, export_replays,
            fetch_owned_replay_with_setup, list_replays_from_races, profile_records, race_rooms,
            replay_shares,
        };
        use crate::handlers::test_support::insert_user;
        use crate::models::region::Region;

        let schema = TestSchema::create().await?;
        let db = &schema.db;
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
            include_str!("../../../migrations/20261207000000_add_trainer_trainees.sql"),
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
            include_str!("../../../migrations/20261223020001_race_replays_setup_and_sim_verification.sql"),
            include_str!("../../../migrations/20261223020003_idx_race_replays_cm_slot.sql"),
            include_str!("../../../migrations/20261223020004_record_sharing.sql"),
            include_str!("../../../migrations/20261223030001_uuid_direct_record_sharing.sql"),
            include_str!("../../../migrations/20261224000000_training_run_saved_turns.sql"),
            include_str!("../../../migrations/20261225000000_bot_verified_runs.sql"),
            include_str!("../../../migrations/20261225000001_backfill_bot_verified_runs.sql"),
            include_str!("../../../migrations/20261227000001_signed_companion_records.sql"),
            include_str!("../../../migrations/20261227100000_live_run_checks.sql"),
            include_str!("../../../migrations/20261227110000_race_checks.sql"),
            include_str!("../../../migrations/20261231000000_races_and_race_setups.sql"),
            include_str!("../../../migrations/20261231000001_reset_matched_unverifiable_replays.sql"),
            include_str!("../../../migrations/20261231010000_careers_and_career_checks.sql"),
            include_str!("../../../migrations/20270101010000_cutover_writes_to_careers_and_races.sql"),
            include_str!("../../../migrations/20270101010000_cutover_writes_to_careers_and_races.sql"),
        ] {
            sqlx::raw_sql(sql).execute(db).await?;
        }

        let account = "123456789012";
        let viewer_user_id = insert_user(db, "owner").await?;
        let stranger_user_id = insert_user(db, "stranger").await?;
        sqlx::query("INSERT INTO trainer (account_id, name) VALUES ($1, 'OwnerName')")
            .bind(account)
            .execute(db)
            .await?;
        sqlx::query(
            "INSERT INTO linked_accounts (user_id, account_id, verification_status, verification_method)
             VALUES ($1, $2, 'verified', 'comment')",
        )
        .bind(viewer_user_id)
        .bind(account)
        .execute(db)
        .await?;
        sqlx::query(
            "INSERT INTO companion_sessions (user_id, device_name, token_prefix, token_hash, scopes, last_used_at)
             VALUES ($1, 'pc', 'uma_s_01', $2, ARRAY['companion:ingest'], NOW())",
        )
        .bind(viewer_user_id)
        .bind("01".repeat(32))
        .execute(db)
        .await?;
        sqlx::query(
            "INSERT INTO careers (run_id, account_id, region, run_mode, status, scenario_id)
             VALUES ($1, $2, 'global', 'independent', 'completed', 4)",
        )
        .bind(Uuid::new_v4())
        .bind(account)
        .execute(db)
        .await?;

        let cm_verified_id = Uuid::new_v4();
        let cm_private_id = Uuid::new_v4();
        let room_id_1 = Uuid::new_v4();
        let room_id_2 = Uuid::new_v4();

        let setup_cm = json!({
            "course_id": 10301,
            "random_seed": 777,
            "race_horse_data_array": [{"frame_order": 1, "card_id": 100101}]
        });
        let setup_private = json!({
            "course_id": 10401,
            "random_seed": 888,
            "race_horse_data_array": [{"frame_order": 2, "card_id": 100201}]
        });

        sqlx::query(
            "INSERT INTO races (
                 replay_id, account_id, race_kind, cm_id, round_no, race_num,
                 course_id, random_seed, has_overview, won, best_rank,
                 lineup_card_ids, lineup_ranks, own_gates,
                 sim_status, signed, race_confirmed, visibility, redact_trainer,
                 sharing_decided, share_id, recorded_at, created_at, updated_at
             ) VALUES (
                 $1, $2, 'cm', 30, 1, 1,
                 10301, 777, TRUE, TRUE, 1,
                 ARRAY[100101, 100201]::int[], ARRAY[1, 2]::smallint[], ARRAY[1, 4, 7]::smallint[],
                 'verified', TRUE, TRUE, 'public', FALSE,
                 TRUE, 'share-cm-30',
                 date_trunc('second', NOW()) - INTERVAL '10 minutes',
                 date_trunc('second', NOW()) - INTERVAL '10 minutes',
                 date_trunc('second', NOW()) - INTERVAL '10 minutes'
             )",
        )
        .bind(cm_verified_id)
        .bind(account)
        .execute(db)
        .await?;

        sqlx::query(
            "INSERT INTO races (
                 replay_id, account_id, race_kind, cm_id, round_no, race_num,
                 course_id, random_seed, has_overview, won, best_rank,
                 sim_status, signed, visibility, redact_trainer, sharing_decided,
                 recorded_at, created_at, updated_at
             ) VALUES (
                 $1, $2, 'cm', 30, 1, 2,
                 10401, 888, TRUE, FALSE, 3,
                 'mismatch', TRUE, 'private', TRUE, TRUE,
                 date_trunc('second', NOW()) - INTERVAL '5 minutes',
                 date_trunc('second', NOW()) - INTERVAL '5 minutes',
                 date_trunc('second', NOW()) - INTERVAL '5 minutes'
             )",
        )
        .bind(cm_private_id)
        .bind(account)
        .execute(db)
        .await?;

        sqlx::query(
            "INSERT INTO races (
                 replay_id, account_id, race_kind, race_room, race_print,
                 sim_status, race_confirmed, race_findings, visibility, sharing_decided,
                 recorded_at, created_at, updated_at
             ) VALUES
             (
                 $1, $3, 'room_match', 'room-a'::bytea, 'print-good'::bytea,
                 'verified', TRUE, '{}', 'public', TRUE,
                 date_trunc('second', NOW()) - INTERVAL '2 minutes',
                 date_trunc('second', NOW()) - INTERVAL '2 minutes',
                 date_trunc('second', NOW()) - INTERVAL '2 minutes'
             ),
             (
                 $2, '999999', 'room_match', 'room-a'::bytea, 'print-bad'::bytea,
                 'mismatch', TRUE, '{}', 'public', TRUE,
                 date_trunc('second', NOW()) - INTERVAL '1 minute',
                 date_trunc('second', NOW()) - INTERVAL '1 minute',
                 date_trunc('second', NOW()) - INTERVAL '1 minute'
             )",
        )
        .bind(room_id_1)
        .bind(room_id_2)
        .bind(account)
        .execute(db)
        .await?;

        for (rid, setup) in [(cm_verified_id, &setup_cm), (cm_private_id, &setup_private)] {
            let packed = pack_and_verify_setup(setup, None)?;
            sqlx::query("INSERT INTO race_setups (replay_id, format, setup) VALUES ($1, $2, $3)")
                .bind(rid)
                .bind(SETUP_FORMAT_ZSTD)
                .bind(&packed)
                .execute(db)
                .await?;
        }

        let runners_json = Value::Array(
            (1..=9)
                .map(|g| {
                    json!({
                        "frame_order": g,
                        "card_id": 100101 + g - 1,
                        "chara_id": 1001,
                        "team_id": (g - 1) % 3 + 1,
                        "is_self": g <= 3,
                        "rank": g,
                        "running_style": 2
                    })
                })
                .collect(),
        );
        sqlx::query(
            "INSERT INTO trainer_cm_win_rates (
                 account_id, user_id, cm_id, round_no, race_num, replay_id,
                 team_wins, runs, won, runners
             ) VALUES ($1, $2, 30, 1, 1, $3, 600, 1000, TRUE, $4)",
        )
        .bind(account)
        .bind(viewer_user_id)
        .bind(cm_verified_id)
        .bind(&runners_json)
        .execute(db)
        .await?;

        let list = list_replays_from_races(db, account, None, None, 50, 0).await?;
        assert_eq!(list.len(), 3);

        let (_, setup) = fetch_owned_replay_with_setup(db, account, cm_verified_id).await?;
        assert_eq!(setup, Some(setup_cm.clone()));

        let exported = export_replays(db, account).await?;
        assert_eq!(exported.len(), 3);

        let recaps = cm_replay_recaps(db, account).await?;
        assert_eq!(recaps.len(), 1);

        let share_pub = replay_shares::fetch_shareable(db, "share-cm-30", stranger_user_id)
            .await?
            .unwrap();
        assert_eq!(share_pub.setup_json, Some(setup_cm.clone()));
        assert!(
            replay_shares::fetch_shareable(db, &cm_private_id.to_string(), stranger_user_id)
                .await?
                .is_none()
        );
        assert!(
            replay_shares::fetch_shareable(db, &cm_private_id.to_string(), viewer_user_id)
                .await?
                .is_some()
        );

        let profile = profile_records::fetch_public_replays(db, account, None, None, 50, 0).await?;
        assert_eq!(profile.len(), 2);

        let events = competition_logs::cm_events(db, Some(Region::Global)).await?;
        assert_eq!(events, vec![30]);

        let filter = competition_logs::Filter {
            kind: competition_logs::Competition::Cm,
            region: Some(Region::Global),
            event: Some(30),
            trainer: None,
            finalists: false,
            offset: 0,
            limit: Some(26),
        };
        let fast = competition_logs::fast_cm_reports(db, &filter, None, None, 26)
            .await?
            .unwrap();
        let fallback = competition_logs::fallback_cm_reports(db, &filter, None, None, 26).await?;
        assert_eq!(fast, fallback);

        let outcomes = cm_win_rates::outcomes(db, account, Some(30), stranger_user_id).await?;
        assert_eq!(outcomes.len(), 1);

        type PendingRow = (
            String,
            i32,
            i16,
            i16,
            serde_json::Value,
            Option<Uuid>,
            Option<String>,
            Option<serde_json::Value>,
            DateTime<Utc>,
            Uuid,
        );
        let pending_rows: Vec<PendingRow> =
            sqlx::query_as(include_str!("cm_win_rates/pending_races.sql"))
                .bind("")
                .bind(0_i32)
                .bind(0_i16)
                .bind(0_i16)
                .bind(false)
                .bind(Uuid::nil())
                .bind(None::<DateTime<Utc>>)
                .fetch_all(db)
                .await?;
        assert_eq!(pending_rows.len(), 1);
        assert_eq!(pending_rows[0].5, Some(cm_private_id));

        race_rooms::settle(db, room_id_1).await?;
        let (conf_1, findings_1, conf_2, findings_2): (
            bool,
            Option<Vec<String>>,
            bool,
            Option<Vec<String>>,
        ) = sqlx::query_as(
            "SELECT r1.race_confirmed, r1.race_findings, r2.race_confirmed, r2.race_findings
             FROM races r1, races r2
             WHERE r1.replay_id = $1 AND r2.replay_id = $2",
        )
        .bind(room_id_1)
        .bind(room_id_2)
        .fetch_one(db)
        .await?;
        assert!(conf_1);
        assert_eq!(findings_1.unwrap_or_default(), Vec::<String>::new());
        assert!(!conf_2);
        assert_eq!(
            findings_2.unwrap_or_default(),
            vec!["room_differs".to_string()]
        );

        sqlx::query("DELETE FROM races WHERE replay_id = $1")
            .bind(cm_verified_id)
            .execute(db)
            .await?;
        let win_rates_left: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM trainer_cm_win_rates WHERE replay_id = $1")
                .bind(cm_verified_id)
                .fetch_one(db)
                .await?;
        assert_eq!(win_rates_left, 0);

        schema.drop().await?;
        Ok(())
    }
}
