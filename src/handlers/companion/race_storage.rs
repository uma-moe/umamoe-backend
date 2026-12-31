#![allow(dead_code)]

use anyhow::Context;
use serde_json::{json, Map, Value};
use sqlx::PgPool;
use std::collections::HashSet;
use std::io::Read;

pub(crate) const SETUP_FORMAT_ZSTD: i16 = 1;
pub(crate) const SETUP_ZSTD_LEVEL: i32 = 5;
pub(crate) const RACE_DICTIONARY_BYTES: usize = 112_640;
const MAX_SETUP_JSON_BYTES: u64 = 16 * 1024 * 1024;
const DEFAULT_DICT_SAMPLE_LIMIT: i64 = 5_000;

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
    let rows: Vec<String> = sqlx::query_scalar(
        "SELECT setup_json::text \
         FROM race_replays \
         WHERE setup_json IS NOT NULL \
         ORDER BY recorded_at DESC \
         LIMIT $1",
    )
    .bind(limit)
    .fetch_all(db)
    .await
    .context("failed to load setup_json samples for dictionary training")?;

    if rows.is_empty() {
        return Ok(None);
    }

    let samples: Vec<Vec<u8>> = rows.into_iter().map(String::into_bytes).collect();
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
}
