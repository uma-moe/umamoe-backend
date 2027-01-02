use super::{
    cm_win_rates, replay_overview, replay_setup, require_owner, run_privacy, validate_visibility,
    work_dir::{self, ReadRecordingError, RecordingSource, WorkDir},
    AppState, AuthenticatedUser, RecordsViewer,
};
use crate::{
    errors::AppError,
    handlers::simulator::Simulator,
    handlers::simulator_guard::{Refused, RouteLimit},
    models::companion::{
        CareerRaceDetailResponse, CareerRaceItem, CareerRaceSetDetailResponse,
        CareerRaceSetListQuery, CareerRaceSetSummary, CareerRaceShareResponse, IncludePayloadQuery,
        PublicCareerRaceShareResponse, UpdateReplayShareRequest,
    },
    r2::R2Client,
};
use axum::{
    extract::{Path, Query, State},
    http::header::CACHE_CONTROL,
    response::{IntoResponse, Response},
    Json,
};
use chrono::{DateTime, Utc};
use serde_json::{json, Value};
use sqlx::{PgPool, Postgres, Transaction};
use std::collections::{BTreeMap, HashMap};
use std::io::{BufRead, BufReader, Cursor, Read};
use std::time::{Duration, Instant};
use uuid::Uuid;

const CHECK_BATCH_SIZE: i64 = 8;
const MAX_RECORDING_BYTES: u64 = 32 * 1024 * 1024;
const FRAME_UNPACKED_LIMIT: usize = 64 * 1024 * 1024;
const SETUP_ZSTD_LEVEL: i32 = 4;
const BACKLOG_LOG_INTERVAL: Duration = Duration::from_secs(3600);
const CACHE_POLICY: &str = "private, no-store";

#[derive(sqlx::FromRow)]
struct PendingCareerRace {
    replay_id: Uuid,
    recording_key: Option<String>,
    check_due: DateTime<Utc>,
}

#[derive(sqlx::FromRow)]
struct CareerRaceSetSql {
    set_id: Uuid,
    account_id: String,
    is_career_known: bool,
    region: String,
    recorded_at: DateTime<Utc>,
    signed: bool,
    replay_ids: Vec<Uuid>,
    turns: Vec<i16>,
    race_ids: Vec<i32>,
    ranks: Vec<i16>,
    visibility: String,
    redact_trainer: bool,
    file_key: String,
    block_offset: i64,
    block_bytes: i32,
}

#[derive(sqlx::FromRow)]
struct WaitingCareerRaceSql {
    replay_id: Uuid,
    account_id: String,
    run_id: Option<Uuid>,
    region: String,
    turn: Option<i16>,
    race_id: Option<i32>,
    recorded_at: DateTime<Utc>,
    signed: bool,
    sim_status: String,
    sim_engine_build: Option<String>,
    recording_key: Option<String>,
    setup: Option<Vec<u8>>,
}

#[derive(Debug, Clone, PartialEq)]
pub(super) struct ExtractedFrameRace {
    pub setup: Value,
    pub turn: Option<i16>,
    pub race_id: Option<i32>,
    pub recorded_at: Option<DateTime<Utc>>,
    pub sim_status: Option<String>,
    pub engine_build: Option<String>,
}

pub(super) fn pack_career_setup(setup: &Value) -> Result<Vec<u8>, String> {
    let raw = serde_json::to_vec(setup).map_err(|e| format!("serialize: {e}"))?;
    let packed = zstd::stream::encode_all(Cursor::new(&raw), SETUP_ZSTD_LEVEL)
        .map_err(|e| format!("zstd: {e}"))?;
    let unpacked = decompress_career_setup(&packed)?;
    if &unpacked != setup {
        return Err("setup round-trip mismatch".into());
    }
    Ok(packed)
}

pub(super) fn decompress_career_setup(bytes: &[u8]) -> Result<Value, String> {
    let decoder =
        zstd::stream::Decoder::new(Cursor::new(bytes)).map_err(|e| format!("zstd decoder: {e}"))?;
    let mut limited = decoder.take((FRAME_UNPACKED_LIMIT as u64) + 1);
    let mut out = Vec::new();
    limited
        .read_to_end(&mut out)
        .map_err(|e| format!("zstd read: {e}"))?;
    if out.len() > FRAME_UNPACKED_LIMIT {
        return Err("setup exceeds unpacked size limit".into());
    }
    serde_json::from_slice(&out).map_err(|e| format!("setup json: {e}"))
}

pub(super) fn extract_setup_from_frame(
    frame_bytes: &[u8],
    expected_account_id: &str,
    expected_replay_id: Uuid,
    unpacked_limit: usize,
) -> Result<Option<ExtractedFrameRace>, String> {
    let expected_replay = expected_replay_id.to_string();
    let decoder = zstd::stream::Decoder::new(Cursor::new(frame_bytes))
        .map_err(|e| format!("zstd frame decoder: {e}"))?;
    let limited = decoder.take((unpacked_limit as u64) + 1);
    let mut reader = BufReader::new(limited);
    let mut line = String::new();
    let mut total_bytes = 0usize;

    loop {
        line.clear();
        let n = reader
            .read_line(&mut line)
            .map_err(|e| format!("zstd frame read: {e}"))?;
        if n == 0 {
            return Ok(None);
        }
        total_bytes = total_bytes.saturating_add(n);
        if total_bytes > unpacked_limit {
            return Err("career race frame exceeded unpacked size limit".into());
        }

        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let mut parsed: Value = match serde_json::from_str(trimmed) {
            Ok(v) => v,
            Err(_) => continue,
        };
        let Some(obj) = parsed.as_object_mut() else {
            continue;
        };
        if obj.get("account_id").and_then(Value::as_str) != Some(expected_account_id) {
            continue;
        }
        if obj.get("replay_id").and_then(Value::as_str) != Some(expected_replay.as_str()) {
            continue;
        }

        let Some(setup) = obj.remove("setup").filter(|v| !v.is_null()) else {
            return Err("career race line missing setup".into());
        };
        let turn = obj
            .get("turn")
            .and_then(Value::as_i64)
            .and_then(|v| i16::try_from(v).ok());
        let race_id = obj
            .get("race_id")
            .and_then(Value::as_i64)
            .and_then(|v| i32::try_from(v).ok());
        let recorded_at = obj
            .get("recorded_at")
            .and_then(Value::as_str)
            .and_then(|s| DateTime::parse_from_rfc3339(s).ok())
            .map(|dt| dt.with_timezone(&Utc));
        let sim_status = obj
            .get("sim_status")
            .and_then(Value::as_str)
            .map(str::to_owned);
        let engine_build = obj
            .get("engine_build")
            .and_then(Value::as_str)
            .map(str::to_owned);

        return Ok(Some(ExtractedFrameRace {
            setup,
            turn,
            race_id,
            recorded_at,
            sim_status,
            engine_build,
        }));
    }
}

async fn has_due_non_career_replays(db: &PgPool) -> bool {
    sqlx::query_scalar::<_, bool>(
        "SELECT EXISTS (
             SELECT 1 FROM races
             WHERE (NOT has_overview OR (sim_status = 'pending' AND recording_key IS NOT NULL))
               AND overview_due <= NOW()
         )",
    )
    .fetch_one(db)
    .await
    .unwrap_or(false)
}

async fn claim_waiting(db: &PgPool) -> Result<Vec<PendingCareerRace>, sqlx::Error> {
    match sqlx::query_as::<_, PendingCareerRace>(
        "WITH pending AS (
             SELECT replay_id FROM career_races_waiting
             WHERE sim_status = 'pending'
               AND check_due <= NOW()
             ORDER BY check_due, recorded_at ASC, replay_id
             LIMIT $1 FOR UPDATE SKIP LOCKED
         )
         UPDATE career_races_waiting AS w
         SET check_due = NOW() + interval '30 minutes'
         FROM pending
         WHERE w.replay_id = pending.replay_id
         RETURNING w.replay_id, w.recording_key, w.check_due",
    )
    .bind(CHECK_BATCH_SIZE)
    .fetch_all(db)
    .await
    {
        Ok(rows) => Ok(rows),
        Err(sqlx::Error::Database(err)) if err.code().as_deref() == Some("42P01") => Ok(Vec::new()),
        Err(err) => Err(err),
    }
}

async fn count_waiting_backlog(db: &PgPool) -> Result<i64, sqlx::Error> {
    match sqlx::query_scalar::<_, i64>(
        "SELECT COUNT(*) FROM career_races_waiting WHERE sim_status = 'pending'",
    )
    .fetch_one(db)
    .await
    {
        Ok(n) => Ok(n),
        Err(sqlx::Error::Database(err)) if err.code().as_deref() == Some("42P01") => Ok(0),
        Err(err) => Err(err),
    }
}

pub(super) async fn process_batch_with_work_dir(
    db: &PgPool,
    storage: &R2Client,
    work_dir: Option<&WorkDir>,
    simulator: Option<&Simulator>,
) -> Result<usize, sqlx::Error> {
    let Some(sim) = simulator else {
        return Ok(0);
    };

    let pending = claim_waiting(db).await?;
    let count = pending.len();
    let mut deferred = 0usize;
    let empty_summary = json!({});

    for row in pending {
        let Some(recording_key) = row.recording_key.as_deref() else {
            let validation = json!({"reason": "no_scenario"});
            sqlx::query(
                "UPDATE career_races_waiting
                 SET sim_status = 'unverifiable',
                     sim_validation = $3
                 WHERE replay_id = $1 AND check_due = $2",
            )
            .bind(row.replay_id)
            .bind(row.check_due)
            .bind(&validation)
            .execute(db)
            .await?;
            continue;
        };

        let (decoded, local_bytes, recording_source) =
            match work_dir::read_recording_from_work_dir_or_r2(
                work_dir,
                Some(storage),
                recording_key,
                MAX_RECORDING_BYTES,
            )
            .await
            {
                Ok(Some(loaded)) => (
                    Some(loaded.payload),
                    Some(loaded.compressed_bytes),
                    Some(loaded.source),
                ),
                Ok(None)
                | Err(ReadRecordingError::Storage(_))
                | Err(ReadRecordingError::R2NotConfigured) => {
                    deferred += 1;
                    continue;
                }
                Err(ReadRecordingError::Corrupt {
                    compressed_bytes,
                    source,
                }) => (None, Some(compressed_bytes), Some(source)),
            };

        let mut extracted_setup = None;
        let verify_outcome = match decoded.as_ref() {
            Some(payload) => {
                let initial =
                    replay_setup::extract_setup_and_meta(payload, &empty_summary, None, None);
                let resolved_course_id = if let Some(cid) = initial.meta.course_id {
                    u32::try_from(cid).ok()
                } else if let Some(iid) = initial
                    .meta
                    .race_instance_id
                    .and_then(|v| u32::try_from(v).ok())
                {
                    cm_win_rates::resolve_course_id(iid).await
                } else {
                    None
                };
                let setup = replay_setup::extract_setup_and_meta(
                    payload,
                    &empty_summary,
                    resolved_course_id,
                    None,
                );
                extracted_setup = Some(setup);
                replay_setup::verify_career_recording(sim, payload, resolved_course_id).await
            }
            None => replay_setup::VerifyOutcome::Unverifiable {
                reason: "unreadable_recording".into(),
                sim_archived: false,
            },
        };

        let setup_json = extracted_setup.as_ref().map(|s| &s.setup_json);
        let playable = setup_json.is_some_and(replay_setup::has_playable_setup);
        let decision = replay_overview::evaluate_option_a_outcome(Some(verify_outcome), playable);

        if decision.retry_later {
            deferred += 1;
            continue;
        }

        let mut delete_work_dir_only = false;
        if decision.preserve_to_r2 && recording_source == Some(RecordingSource::WorkDir) {
            let Some(bytes) = local_bytes.as_deref() else {
                deferred += 1;
                continue;
            };
            if !replay_overview::preserve_recording_to_r2_and_verify(
                storage,
                recording_key,
                bytes,
                decoded.as_ref(),
            )
            .await
            {
                tracing::warn!(
                    replay_id = %row.replay_id,
                    recording_key = %recording_key,
                    "Failed to upload and verify preserved career race recording in R2"
                );
                deferred += 1;
                continue;
            }
            delete_work_dir_only = true;
        }

        let packed_setup = match setup_json {
            Some(setup) if decision.clear_recording && playable => match pack_career_setup(setup) {
                Ok(bytes) => Some(bytes),
                Err(error) => {
                    tracing::error!(
                        replay_id = %row.replay_id,
                        %error,
                        "Failed to compress career race setup"
                    );
                    deferred += 1;
                    continue;
                }
            },
            Some(setup) if setup.is_object() => pack_career_setup(setup).ok(),
            _ => None,
        };

        let rows_affected = sqlx::query(
            "UPDATE career_races_waiting
             SET sim_status = COALESCE($3, sim_status),
                 sim_engine_build = COALESCE($4, sim_engine_build),
                 sim_validation = COALESCE($5, sim_validation),
                 recording_key = CASE WHEN $6 THEN NULL ELSE recording_key END,
                 setup = COALESCE($7, setup)
             WHERE replay_id = $1 AND check_due = $2",
        )
        .bind(row.replay_id)
        .bind(row.check_due)
        .bind(decision.next_status)
        .bind(&decision.engine_build)
        .bind(&decision.validation_json)
        .bind(decision.clear_recording)
        .bind(packed_setup.as_deref())
        .execute(db)
        .await?
        .rows_affected();

        if rows_affected == 1 {
            if decision.clear_recording {
                if let Some(wd) = work_dir {
                    let _ = wd.delete_replay_file(recording_key).await;
                }
                let _ = storage
                    .delete_object(&storage.config.replays_bucket, recording_key)
                    .await;
            } else if delete_work_dir_only {
                if let Some(wd) = work_dir {
                    let _ = wd.delete_replay_file(recording_key).await;
                }
            }
        }
    }

    if deferred > 0 {
        tracing::warn!(deferred, "Career race verifications deferred for retry");
    }

    Ok(count)
}

pub(crate) async fn run_checker(state: AppState) {
    let Some(storage) = state.r2 else {
        return;
    };
    let simulator = state.simulator;
    let work_dir = state.work_dir;
    let mut last_backlog_log = Instant::now() - BACKLOG_LOG_INTERVAL;

    loop {
        if last_backlog_log.elapsed() >= BACKLOG_LOG_INTERVAL {
            if let Ok(pending_count) = count_waiting_backlog(&state.db).await {
                tracing::warn!(
                    waiting_career_races = pending_count,
                    "Career race verification backlog"
                );
            }
            last_backlog_log = Instant::now();
        }

        if has_due_non_career_replays(&state.db).await {
            tokio::time::sleep(Duration::from_secs(30)).await;
            continue;
        }

        let delay = match process_batch_with_work_dir(
            &state.db,
            &storage,
            work_dir.as_deref(),
            simulator.as_deref(),
        )
        .await
        {
            Ok(count) if count == CHECK_BATCH_SIZE as usize => 1,
            Ok(_) => 30,
            Err(error) => {
                tracing::warn!(%error, "Career race verification batch failed");
                60
            }
        };
        tokio::time::sleep(Duration::from_secs(delay)).await;
    }
}

fn waiting_own_rank(setup_bytes: Option<&[u8]>) -> i16 {
    let Some(bytes) = setup_bytes else {
        return 0;
    };
    let Ok(setup) = decompress_career_setup(bytes) else {
        return 0;
    };
    let own_gate = setup
        .get("own_gates")
        .and_then(Value::as_array)
        .and_then(|arr| arr.first())
        .and_then(Value::as_u64)
        .and_then(|v| usize::try_from(v).ok())
        .filter(|&g| g > 0);
    let Some(gate) = own_gate else {
        return 0;
    };
    setup
        .get("ranks")
        .and_then(Value::as_array)
        .and_then(|ranks| ranks.get(gate - 1))
        .and_then(Value::as_i64)
        .and_then(|v| i16::try_from(v).ok())
        .filter(|&r| r > 0)
        .unwrap_or(0)
}

fn set_from_sql(row: CareerRaceSetSql) -> CareerRaceSetSummary {
    CareerRaceSetSummary {
        set_id: row.set_id,
        account_id: row.account_id,
        is_career_known: row.is_career_known,
        region: row.region,
        recorded_at: row.recorded_at,
        signed: row.signed,
        replay_ids: row.replay_ids,
        turns: row.turns,
        race_ids: row.race_ids,
        ranks: row.ranks,
        visibility: row.visibility,
        redact_trainer: row.redact_trainer,
        packed: true,
    }
}

fn build_waiting_sets(rows: Vec<WaitingCareerRaceSql>) -> Vec<CareerRaceSetSummary> {
    let mut grouped: BTreeMap<Uuid, Vec<WaitingCareerRaceSql>> = BTreeMap::new();
    for row in rows {
        let key = row.run_id.unwrap_or(row.replay_id);
        grouped.entry(key).or_default().push(row);
    }

    let mut sets = Vec::with_capacity(grouped.len());
    for (set_id, mut items) in grouped {
        items.sort_by_key(|r| {
            (
                r.turn.filter(|&t| t > 0).unwrap_or(i16::MAX),
                r.recorded_at,
                r.replay_id,
            )
        });
        let first = &items[0];
        let is_career_known = first.run_id.is_some();
        let account_id = first.account_id.clone();
        let region = first.region.clone();
        let recorded_at = items
            .iter()
            .map(|r| r.recorded_at)
            .min()
            .unwrap_or(first.recorded_at);
        let signed = items.iter().all(|r| r.signed);

        let mut replay_ids = Vec::with_capacity(items.len());
        let mut turns = Vec::with_capacity(items.len());
        let mut race_ids = Vec::with_capacity(items.len());
        let mut ranks = Vec::with_capacity(items.len());
        for item in &items {
            replay_ids.push(item.replay_id);
            turns.push(item.turn.unwrap_or(0));
            race_ids.push(item.race_id.unwrap_or(0));
            ranks.push(waiting_own_rank(item.setup.as_deref()));
        }

        sets.push(CareerRaceSetSummary {
            set_id,
            account_id,
            is_career_known,
            region,
            recorded_at,
            signed,
            replay_ids,
            turns,
            race_ids,
            ranks,
            visibility: "private".into(),
            redact_trainer: false,
            packed: false,
        });
    }
    sets
}

fn items_for_set(set: &CareerRaceSetSummary) -> Vec<CareerRaceItem> {
    set.replay_ids
        .iter()
        .enumerate()
        .map(|(i, &replay_id)| CareerRaceItem {
            replay_id,
            turn: set.turns.get(i).copied().unwrap_or(0),
            race_id: set.race_ids.get(i).copied().unwrap_or(0),
            rank: set.ranks.get(i).copied().unwrap_or(0),
        })
        .collect()
}

pub(super) async fn export_sets_for_account(
    db: &PgPool,
    account_id: &str,
) -> Result<(Vec<CareerRaceSetSummary>, Vec<String>), sqlx::Error> {
    let sets_exist: bool = sqlx::query_scalar("SELECT to_regclass('career_race_sets') IS NOT NULL")
        .fetch_one(db)
        .await?;
    let waiting_exists: bool =
        sqlx::query_scalar("SELECT to_regclass('career_races_waiting') IS NOT NULL")
            .fetch_one(db)
            .await?;

    let mut packed_sets: Vec<CareerRaceSetSummary> = if sets_exist {
        sqlx::query_as::<_, CareerRaceSetSql>(
            "SELECT s.set_id, s.account_id, s.is_career_known, s.region, s.recorded_at, s.signed,
                    s.replay_ids, s.turns, s.race_ids, s.ranks, s.visibility, s.redact_trainer,
                    f.file_key, s.block_offset, s.block_bytes
             FROM career_race_sets s
             JOIN career_race_files f ON f.file_id = s.file_id
             WHERE s.account_id = $1 AND s.deleted_at IS NULL
             ORDER BY s.recorded_at DESC, s.set_id DESC",
        )
        .bind(account_id)
        .fetch_all(db)
        .await?
        .into_iter()
        .map(set_from_sql)
        .collect()
    } else {
        Vec::new()
    };

    let mut waiting_keys = Vec::new();
    if waiting_exists {
        let waiting = sqlx::query_as::<_, WaitingCareerRaceSql>(
            "SELECT replay_id, account_id, run_id, region, turn, race_id, recorded_at,
                    signed, sim_status, sim_engine_build, recording_key, setup
             FROM career_races_waiting
             WHERE account_id = $1",
        )
        .bind(account_id)
        .fetch_all(db)
        .await?;

        for row in &waiting {
            if let Some(key) = row.recording_key.as_ref() {
                waiting_keys.push(key.clone());
            }
        }

        let mut by_id: HashMap<Uuid, usize> = HashMap::new();
        for (idx, set) in packed_sets.iter().enumerate() {
            by_id.insert(set.set_id, idx);
        }
        for wset in build_waiting_sets(waiting) {
            if let Some(&idx) = by_id.get(&wset.set_id) {
                for (i, &rid) in wset.replay_ids.iter().enumerate() {
                    if !packed_sets[idx].replay_ids.contains(&rid) {
                        packed_sets[idx].replay_ids.push(rid);
                        packed_sets[idx]
                            .turns
                            .push(wset.turns.get(i).copied().unwrap_or(0));
                        packed_sets[idx]
                            .race_ids
                            .push(wset.race_ids.get(i).copied().unwrap_or(0));
                        packed_sets[idx]
                            .ranks
                            .push(wset.ranks.get(i).copied().unwrap_or(0));
                    }
                }
            } else {
                packed_sets.push(wset);
            }
        }
    }

    packed_sets.sort_by(|a, b| {
        b.recorded_at
            .cmp(&a.recorded_at)
            .then_with(|| b.set_id.cmp(&a.set_id))
    });
    Ok((packed_sets, waiting_keys))
}

pub(super) async fn delete_account_career_races(
    tx: &mut Transaction<'_, Postgres>,
    account_id: &str,
) -> Result<(u64, Vec<String>), sqlx::Error> {
    let mut removed_rows = 0u64;
    let mut recording_keys = Vec::new();

    let waiting_exists: bool =
        sqlx::query_scalar("SELECT to_regclass('career_races_waiting') IS NOT NULL")
            .fetch_one(&mut **tx)
            .await?;
    if waiting_exists {
        let keys: Vec<Option<String>> = sqlx::query_scalar(
            "DELETE FROM career_races_waiting WHERE account_id = $1 RETURNING recording_key",
        )
        .bind(account_id)
        .fetch_all(&mut **tx)
        .await?;
        removed_rows += keys.len() as u64;
        recording_keys.extend(keys.into_iter().flatten());
    }

    let sets_exist: bool = sqlx::query_scalar("SELECT to_regclass('career_race_sets') IS NOT NULL")
        .fetch_one(&mut **tx)
        .await?;
    let files_exist: bool =
        sqlx::query_scalar("SELECT to_regclass('career_race_files') IS NOT NULL")
            .fetch_one(&mut **tx)
            .await?;

    if sets_exist && files_exist {
        let file_ids: Vec<i32> = sqlx::query_scalar(
            "UPDATE career_race_sets
             SET deleted_at = COALESCE(deleted_at, NOW())
             WHERE account_id = $1 AND deleted_at IS NULL
             RETURNING file_id",
        )
        .bind(account_id)
        .fetch_all(&mut **tx)
        .await?;

        removed_rows += file_ids.len() as u64;
        if !file_ids.is_empty() {
            sqlx::query(
                "UPDATE career_race_files
                 SET dirty_since = COALESCE(dirty_since, NOW())
                 WHERE file_id = ANY($1)",
            )
            .bind(&file_ids)
            .execute(&mut **tx)
            .await?;
        }
    }

    Ok((removed_rows, recording_keys))
}

async fn delete_recordings_best_effort(
    work_dir: Option<&WorkDir>,
    r2: Option<&R2Client>,
    keys: &[String],
) {
    for key in keys {
        if let Some(wd) = work_dir {
            let _ = wd.delete_replay_file(key).await;
        }
        if let Some(client) = r2 {
            let _ = client
                .delete_object(&client.config.replays_bucket, key)
                .await;
        }
    }
}

async fn resolve_race_payload(
    state: &AppState,
    viewer_user_id: Uuid,
    recording_key: Option<&str>,
    mut setup: Option<Value>,
    race_id_hint: Option<u32>,
    redact: bool,
) -> Result<Value, AppError> {
    if let Some(key) = recording_key {
        match work_dir::read_recording_from_work_dir_or_r2(
            state.work_dir.as_deref(),
            state.r2.as_deref(),
            key,
            MAX_RECORDING_BYTES,
        )
        .await
        {
            Ok(Some(mut loaded)) => {
                if redact {
                    run_privacy::redact_trainer(&mut loaded.payload);
                }
                return Ok(loaded.payload);
            }
            Ok(None) => {}
            Err(ReadRecordingError::Corrupt { .. }) => {
                return Err(AppError::DatabaseError("Corrupt career race JSON".into()));
            }
            Err(ReadRecordingError::R2NotConfigured) => {
                return Err(AppError::ServiceUnavailable(
                    "R2 storage is not configured".into(),
                ));
            }
            Err(ReadRecordingError::Storage(msg)) => {
                return Err(AppError::ServiceUnavailable(format!(
                    "Storage error: {msg}"
                )));
            }
        }
    }

    let Some(mut setup_val) = setup.take() else {
        return Err(AppError::NotFound(
            "Career race recording unavailable".into(),
        ));
    };
    if redact {
        run_privacy::redact_trainer(&mut setup_val);
    }

    let simulator = state
        .simulator
        .as_deref()
        .ok_or_else(|| AppError::ServiceUnavailable("Simulator is not configured".into()))?;
    let _run = simulator
        .guard
        .startRun(
            &viewer_user_id.to_string(),
            "replay-playback",
            RouteLimit::PerMinute(24),
        )
        .map_err(|refused| match refused {
            Refused::Running | Refused::TooMany { .. } => {
                AppError::ServiceUnavailable("Simulator busy. Retry shortly.".into())
            }
        })?;

    let mut payload =
        replay_setup::reconstruct_career_payload(simulator, &setup_val, None, race_id_hint).await?;
    if redact {
        run_privacy::redact_trainer(&mut payload);
    }
    Ok(payload)
}

async fn load_frame_race(
    state: &AppState,
    set: &CareerRaceSetSql,
    replay_id: Uuid,
) -> Result<ExtractedFrameRace, AppError> {
    let client = state
        .r2
        .as_deref()
        .ok_or_else(|| AppError::ServiceUnavailable("R2 storage is not configured".into()))?;
    let offset = u64::try_from(set.block_offset)
        .map_err(|_| AppError::DatabaseError("Invalid career race block offset".into()))?;
    let len = u64::try_from(set.block_bytes)
        .map_err(|_| AppError::DatabaseError("Invalid career race block size".into()))?;

    let frame_bytes = client
        .get_object_range(&client.config.replays_bucket, &set.file_key, offset, len)
        .await
        .map_err(super::map_r2_err)?
        .ok_or_else(|| AppError::NotFound("Career race frame not found".into()))?;

    let extracted = extract_setup_from_frame(
        &frame_bytes,
        &set.account_id,
        replay_id,
        FRAME_UNPACKED_LIMIT,
    )
    .map_err(|err| AppError::DatabaseError(format!("Corrupt career race frame: {err}")))?
    .ok_or_else(|| AppError::NotFound("Career race not found in frame".into()))?;
    Ok(extracted)
}

pub(super) async fn list_sets(
    State(state): State<AppState>,
    Path(account_id): Path<String>,
    Query(query): Query<CareerRaceSetListQuery>,
    auth_user: AuthenticatedUser,
) -> Result<Json<Vec<CareerRaceSetSummary>>, AppError> {
    require_owner(&state, &auth_user, &account_id).await?;
    let limit = usize::try_from(query.limit.unwrap_or(50).clamp(1, 200)).unwrap_or(50);
    let offset = usize::try_from(query.offset.unwrap_or(0).max(0)).unwrap_or(0);

    let (all, _) = export_sets_for_account(&state.db, &account_id).await?;
    Ok(Json(all.into_iter().skip(offset).take(limit).collect()))
}

pub(super) async fn get_set(
    State(state): State<AppState>,
    Path((account_id, set_id)): Path<(String, Uuid)>,
    auth_user: AuthenticatedUser,
) -> Result<Json<CareerRaceSetDetailResponse>, AppError> {
    require_owner(&state, &auth_user, &account_id).await?;
    let (all, _) = export_sets_for_account(&state.db, &account_id).await?;
    let set = all
        .into_iter()
        .find(|s| s.set_id == set_id)
        .ok_or_else(|| AppError::NotFound("Career race set not found".into()))?;
    let races = items_for_set(&set);
    Ok(Json(CareerRaceSetDetailResponse { set, races }))
}

pub(super) async fn get_race(
    State(state): State<AppState>,
    Path((account_id, set_id, replay_id)): Path<(String, Uuid, Uuid)>,
    Query(query): Query<IncludePayloadQuery>,
    auth_user: AuthenticatedUser,
) -> Result<Json<CareerRaceDetailResponse>, AppError> {
    require_owner(&state, &auth_user, &account_id).await?;
    get_owned_race_inner(
        &state,
        &account_id,
        set_id,
        replay_id,
        auth_user.user_id,
        query.include_payload.unwrap_or(true),
    )
    .await
    .map(Json)
}

async fn get_owned_race_inner(
    state: &AppState,
    account_id: &str,
    set_id: Uuid,
    replay_id: Uuid,
    viewer_user_id: Uuid,
    include_payload: bool,
) -> Result<CareerRaceDetailResponse, AppError> {
    let waiting = sqlx::query_as::<_, WaitingCareerRaceSql>(
        "SELECT replay_id, account_id, run_id, region, turn, race_id, recorded_at,
                signed, sim_status, sim_engine_build, recording_key, setup
         FROM career_races_waiting
         WHERE account_id = $1 AND replay_id = $2
           AND (run_id = $3 OR (run_id IS NULL AND replay_id = $3))",
    )
    .bind(account_id)
    .bind(replay_id)
    .bind(set_id)
    .fetch_optional(&state.db)
    .await?;

    if let Some(w) = waiting {
        let setup = w
            .setup
            .as_deref()
            .map(decompress_career_setup)
            .transpose()
            .map_err(|e| AppError::DatabaseError(format!("Corrupt career race setup: {e}")))?;
        let rank = Some(waiting_own_rank(w.setup.as_deref()));
        let race_hint = w.race_id.and_then(|v| u32::try_from(v).ok());
        let payload = if include_payload {
            Some(
                resolve_race_payload(
                    state,
                    viewer_user_id,
                    w.recording_key.as_deref(),
                    setup,
                    race_hint,
                    false,
                )
                .await?,
            )
        } else {
            None
        };
        return Ok(CareerRaceDetailResponse {
            set_id,
            replay_id: w.replay_id,
            account_id: w.account_id,
            region: w.region,
            turn: w.turn,
            race_id: w.race_id,
            rank,
            visibility: "private".into(),
            redact_trainer: false,
            recorded_at: w.recorded_at,
            sim_status: Some(w.sim_status),
            sim_engine_build: w.sim_engine_build,
            payload,
        });
    }

    let set = sqlx::query_as::<_, CareerRaceSetSql>(
        "SELECT s.set_id, s.account_id, s.is_career_known, s.region, s.recorded_at, s.signed,
                s.replay_ids, s.turns, s.race_ids, s.ranks, s.visibility, s.redact_trainer,
                f.file_key, s.block_offset, s.block_bytes
         FROM career_race_sets s
         JOIN career_race_files f ON f.file_id = s.file_id
         WHERE s.account_id = $1 AND s.set_id = $2 AND $3 = ANY(s.replay_ids)
           AND s.deleted_at IS NULL",
    )
    .bind(account_id)
    .bind(set_id)
    .bind(replay_id)
    .fetch_optional(&state.db)
    .await?
    .ok_or_else(|| AppError::NotFound("Career race not found".into()))?;

    let pos = set.replay_ids.iter().position(|&id| id == replay_id);
    let idx_turn = pos.and_then(|i| set.turns.get(i).copied());
    let idx_race_id = pos.and_then(|i| set.race_ids.get(i).copied());
    let idx_rank = pos.and_then(|i| set.ranks.get(i).copied());

    let (turn, race_id, recorded_at, sim_status, sim_engine_build, payload) = if include_payload {
        let extracted = load_frame_race(state, &set, replay_id).await?;
        let race_hint = extracted
            .race_id
            .or(idx_race_id)
            .and_then(|v| u32::try_from(v).ok());
        let sim_payload = resolve_race_payload(
            state,
            viewer_user_id,
            None,
            Some(extracted.setup),
            race_hint,
            false,
        )
        .await?;
        (
            extracted.turn.or(idx_turn),
            extracted.race_id.or(idx_race_id),
            extracted.recorded_at.unwrap_or(set.recorded_at),
            extracted.sim_status,
            extracted.engine_build,
            Some(sim_payload),
        )
    } else {
        (idx_turn, idx_race_id, set.recorded_at, None, None, None)
    };

    Ok(CareerRaceDetailResponse {
        set_id: set.set_id,
        replay_id,
        account_id: set.account_id,
        region: set.region,
        turn,
        race_id,
        rank: idx_rank,
        visibility: set.visibility,
        redact_trainer: set.redact_trainer,
        recorded_at,
        sim_status,
        sim_engine_build,
        payload,
    })
}

pub(super) async fn update_share(
    State(state): State<AppState>,
    Path((account_id, set_id)): Path<(String, Uuid)>,
    auth_user: AuthenticatedUser,
    Json(body): Json<UpdateReplayShareRequest>,
) -> Result<Json<CareerRaceShareResponse>, AppError> {
    require_owner(&state, &auth_user, &account_id).await?;
    validate_visibility(&body.visibility)?;

    let updated: Option<(String, bool)> = sqlx::query_as(
        "UPDATE career_race_sets
         SET visibility = $3,
             redact_trainer = COALESCE($4, redact_trainer)
         WHERE account_id = $1 AND set_id = $2 AND deleted_at IS NULL
         RETURNING visibility, redact_trainer",
    )
    .bind(&account_id)
    .bind(set_id)
    .bind(&body.visibility)
    .bind(body.redact_trainer)
    .fetch_optional(&state.db)
    .await?;

    let (visibility, redact_trainer) =
        updated.ok_or_else(|| AppError::NotFound("Career race set not found".into()))?;

    Ok(Json(CareerRaceShareResponse {
        set_id,
        visibility,
        redact_trainer,
    }))
}

pub(super) async fn delete_set(
    State(state): State<AppState>,
    Path((account_id, set_id)): Path<(String, Uuid)>,
    auth_user: AuthenticatedUser,
) -> Result<Json<Value>, AppError> {
    require_owner(&state, &auth_user, &account_id).await?;
    let deleted = delete_set_inner(&state, &account_id, set_id).await?;
    if !deleted {
        return Err(AppError::NotFound("Career race set not found".into()));
    }
    Ok(Json(json!({ "deleted": true, "set_id": set_id })))
}

async fn delete_set_inner(
    state: &AppState,
    account_id: &str,
    set_id: Uuid,
) -> Result<bool, sqlx::Error> {
    let mut tx = state.db.begin().await?;
    let waiting_keys: Vec<Option<String>> = sqlx::query_scalar(
        "DELETE FROM career_races_waiting
         WHERE account_id = $1
           AND (run_id = $2 OR (run_id IS NULL AND replay_id = $2))
         RETURNING recording_key",
    )
    .bind(account_id)
    .bind(set_id)
    .fetch_all(&mut *tx)
    .await?;

    let marked_file: Option<i32> = sqlx::query_scalar(
        "UPDATE career_race_sets
         SET deleted_at = NOW()
         WHERE account_id = $1 AND set_id = $2 AND deleted_at IS NULL
         RETURNING file_id",
    )
    .bind(account_id)
    .bind(set_id)
    .fetch_optional(&mut *tx)
    .await?;

    if let Some(file_id) = marked_file {
        sqlx::query(
            "UPDATE career_race_files
             SET dirty_since = COALESCE(dirty_since, NOW())
             WHERE file_id = $1",
        )
        .bind(file_id)
        .execute(&mut *tx)
        .await?;
    }

    tx.commit().await?;

    let had_waiting = !waiting_keys.is_empty();
    let keys: Vec<String> = waiting_keys.into_iter().flatten().collect();
    if !keys.is_empty() {
        delete_recordings_best_effort(state.work_dir.as_deref(), state.r2.as_deref(), &keys).await;
    }

    Ok(marked_file.is_some() || had_waiting)
}

#[derive(sqlx::FromRow)]
struct ShareableCareerRaceSetSql {
    #[sqlx(flatten)]
    set: CareerRaceSetSql,
    viewer_is_owner: bool,
}

pub(super) async fn get_shared_race(
    RecordsViewer(viewer): RecordsViewer,
    State(state): State<AppState>,
    Path((set_id, replay_id)): Path<(Uuid, Uuid)>,
    Query(query): Query<IncludePayloadQuery>,
) -> Result<Response, AppError> {
    let response = get_shared_race_inner(
        &state,
        set_id,
        replay_id,
        viewer.user_id,
        query.include_payload.unwrap_or(true),
    )
    .await?;
    Ok(([(CACHE_CONTROL, CACHE_POLICY)], Json(response)).into_response())
}

async fn get_shared_race_inner(
    state: &AppState,
    set_id: Uuid,
    replay_id: Uuid,
    viewer_user_id: Uuid,
    include_payload: bool,
) -> Result<PublicCareerRaceShareResponse, AppError> {
    let set_row = sqlx::query_as::<_, ShareableCareerRaceSetSql>(
        "SELECT s.set_id, s.account_id, s.is_career_known, s.region, s.recorded_at, s.signed,
                s.replay_ids, s.turns, s.race_ids, s.ranks, s.visibility, s.redact_trainer,
                f.file_key, s.block_offset, s.block_bytes,
                EXISTS (
                    SELECT 1 FROM linked_accounts l
                    WHERE l.account_id = s.account_id
                      AND l.user_id = $2
                      AND l.verification_status = 'verified'
                ) AS viewer_is_owner
         FROM career_race_sets s
         JOIN career_race_files f ON f.file_id = s.file_id
         WHERE s.set_id = $1 AND s.deleted_at IS NULL
           AND (
               s.visibility IN ('unlisted', 'public')
               OR EXISTS (
                   SELECT 1 FROM linked_accounts l
                   WHERE l.account_id = s.account_id
                     AND l.user_id = $2
                     AND l.verification_status = 'verified'
               )
           )",
    )
    .bind(set_id)
    .bind(viewer_user_id)
    .fetch_optional(&state.db)
    .await?;

    if let Some(found) = set_row {
        let is_owner = found.viewer_is_owner;
        let redact = !is_owner && found.set.redact_trainer;

        if found.set.replay_ids.contains(&replay_id) {
            let pos = found.set.replay_ids.iter().position(|&id| id == replay_id);
            let idx_turn = pos.and_then(|i| found.set.turns.get(i).copied());
            let idx_race_id = pos.and_then(|i| found.set.race_ids.get(i).copied());
            let idx_rank = pos.and_then(|i| found.set.ranks.get(i).copied());

            let (turn, race_id, recorded_at, sim_status, payload) = if include_payload {
                let extracted = load_frame_race(state, &found.set, replay_id).await?;
                let race_hint = extracted
                    .race_id
                    .or(idx_race_id)
                    .and_then(|v| u32::try_from(v).ok());
                let sim_payload = resolve_race_payload(
                    state,
                    viewer_user_id,
                    None,
                    Some(extracted.setup),
                    race_hint,
                    redact,
                )
                .await?;
                (
                    extracted.turn.or(idx_turn),
                    extracted.race_id.or(idx_race_id),
                    extracted.recorded_at.unwrap_or(found.set.recorded_at),
                    extracted.sim_status,
                    Some(sim_payload),
                )
            } else {
                (idx_turn, idx_race_id, found.set.recorded_at, None, None)
            };

            return Ok(PublicCareerRaceShareResponse {
                set_id: found.set.set_id,
                replay_id,
                account_id: (is_owner || !found.set.redact_trainer).then_some(found.set.account_id),
                region: found.set.region,
                turn,
                race_id,
                rank: idx_rank,
                visibility: found.set.visibility,
                redact_trainer: found.set.redact_trainer,
                recorded_at,
                sim_status,
                is_owner,
                payload,
            });
        }

        let late_waiting = sqlx::query_as::<_, WaitingCareerRaceSql>(
            "SELECT replay_id, account_id, run_id, region, turn, race_id, recorded_at,
                    signed, sim_status, sim_engine_build, recording_key, setup
             FROM career_races_waiting
             WHERE account_id = $1 AND run_id = $2 AND replay_id = $3",
        )
        .bind(&found.set.account_id)
        .bind(set_id)
        .bind(replay_id)
        .fetch_optional(&state.db)
        .await?
        .ok_or_else(|| AppError::NotFound("Shared career race not found".into()))?;

        let setup = late_waiting
            .setup
            .as_deref()
            .map(decompress_career_setup)
            .transpose()
            .map_err(|e| AppError::DatabaseError(format!("Corrupt career race setup: {e}")))?;
        let rank = Some(waiting_own_rank(late_waiting.setup.as_deref()));
        let race_hint = late_waiting.race_id.and_then(|v| u32::try_from(v).ok());
        let payload = if include_payload {
            Some(
                resolve_race_payload(
                    state,
                    viewer_user_id,
                    late_waiting.recording_key.as_deref(),
                    setup,
                    race_hint,
                    redact,
                )
                .await?,
            )
        } else {
            None
        };

        return Ok(PublicCareerRaceShareResponse {
            set_id: found.set.set_id,
            replay_id: late_waiting.replay_id,
            account_id: (is_owner || !found.set.redact_trainer).then_some(found.set.account_id),
            region: late_waiting.region,
            turn: late_waiting.turn,
            race_id: late_waiting.race_id,
            rank,
            visibility: found.set.visibility,
            redact_trainer: found.set.redact_trainer,
            recorded_at: late_waiting.recorded_at,
            sim_status: Some(late_waiting.sim_status),
            is_owner,
            payload,
        });
    }

    let owner_waiting = sqlx::query_as::<_, WaitingCareerRaceSql>(
        "SELECT w.replay_id, w.account_id, w.run_id, w.region, w.turn, w.race_id,
                w.recorded_at, w.signed, w.sim_status, w.sim_engine_build, w.recording_key, w.setup
         FROM career_races_waiting w
         WHERE w.replay_id = $2
           AND (w.run_id = $1 OR (w.run_id IS NULL AND w.replay_id = $1))
           AND EXISTS (
               SELECT 1 FROM linked_accounts l
               WHERE l.account_id = w.account_id
                 AND l.user_id = $3
                 AND l.verification_status = 'verified'
           )",
    )
    .bind(set_id)
    .bind(replay_id)
    .bind(viewer_user_id)
    .fetch_optional(&state.db)
    .await?
    .ok_or_else(|| AppError::NotFound("Shared career race not found".into()))?;

    let setup = owner_waiting
        .setup
        .as_deref()
        .map(decompress_career_setup)
        .transpose()
        .map_err(|e| AppError::DatabaseError(format!("Corrupt career race setup: {e}")))?;
    let rank = Some(waiting_own_rank(owner_waiting.setup.as_deref()));
    let race_hint = owner_waiting.race_id.and_then(|v| u32::try_from(v).ok());
    let payload = if include_payload {
        Some(
            resolve_race_payload(
                state,
                viewer_user_id,
                owner_waiting.recording_key.as_deref(),
                setup,
                race_hint,
                false,
            )
            .await?,
        )
    } else {
        None
    };

    Ok(PublicCareerRaceShareResponse {
        set_id,
        replay_id: owner_waiting.replay_id,
        account_id: Some(owner_waiting.account_id),
        region: owner_waiting.region,
        turn: owner_waiting.turn,
        race_id: owner_waiting.race_id,
        rank,
        visibility: "private".into(),
        redact_trainer: false,
        recorded_at: owner_waiting.recorded_at,
        sim_status: Some(owner_waiting.sim_status),
        is_owner: true,
        payload,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::handlers::test_support::{insert_user, send, session_of, state_with, TestSchema};
    use crate::r2::R2Config;
    use axum::{
        extract::Path as AxumPath,
        extract::Query as AxumQuery,
        extract::State as AxumState,
        http::HeaderMap,
        http::StatusCode,
        routing::{get, post},
        Router,
    };
    use std::io::Write;
    use std::sync::{Arc, Mutex};

    #[test]
    fn frame_streaming_isolates_account_and_replay_and_enforces_size_limit() {
        let replay_a = Uuid::from_u128(1);
        let replay_b = Uuid::from_u128(2);
        let replay_a_other = Uuid::from_u128(3);

        let lines = vec![
            json!({
                "v": 1,
                "replay_id": replay_b,
                "account_id": "222222",
                "turn": 10,
                "race_id": 910002,
                "recorded_at": "2026-12-30T10:00:00Z",
                "sim_status": "verified",
                "setup": {"course_id": 10999, "random_seed": 2, "secret": "playerB"}
            }),
            json!({
                "v": 1,
                "replay_id": replay_a,
                "account_id": "222222",
                "turn": 11,
                "setup": {"course_id": 10888, "random_seed": 3, "secret": "wrongAccount"}
            }),
            json!({
                "v": 1,
                "replay_id": replay_a,
                "account_id": "111111",
                "turn": 34,
                "race_id": 910024,
                "recorded_at": "2026-12-30T20:15:00Z",
                "sim_status": "mismatch",
                "engine_build": "build-7",
                "setup": {"course_id": 10809, "random_seed": 123, "race_type": 6}
            }),
            json!({
                "v": 1,
                "replay_id": replay_a_other,
                "account_id": "111111",
                "turn": 40,
                "setup": {"course_id": 10810, "random_seed": 456}
            }),
        ];

        let mut encoder = zstd::stream::Encoder::new(Vec::new(), 11).unwrap();
        for line in &lines {
            let b = serde_json::to_vec(line).unwrap();
            encoder.write_all(&b).unwrap();
            encoder.write_all(b"\n").unwrap();
        }
        let frame = encoder.finish().unwrap();

        let extracted = extract_setup_from_frame(&frame, "111111", replay_a, FRAME_UNPACKED_LIMIT)
            .unwrap()
            .unwrap();
        assert_eq!(extracted.turn, Some(34));
        assert_eq!(extracted.race_id, Some(910024));
        assert_eq!(extracted.sim_status.as_deref(), Some("mismatch"));
        assert_eq!(extracted.engine_build.as_deref(), Some("build-7"));
        assert_eq!(
            extracted.setup,
            json!({"course_id": 10809, "random_seed": 123, "race_type": 6})
        );

        assert!(
            extract_setup_from_frame(&frame, "111111", replay_b, FRAME_UNPACKED_LIMIT)
                .unwrap()
                .is_none()
        );
        assert!(
            extract_setup_from_frame(&frame, "333333", replay_a, FRAME_UNPACKED_LIMIT)
                .unwrap()
                .is_none()
        );
        assert!(extract_setup_from_frame(&frame, "111111", replay_a_other, 64).is_err());
    }

    #[test]
    fn career_setup_round_trips_fast_zstd_without_dictionary() {
        let setup = json!({
            "course_id": 10809,
            "random_seed": 123,
            "race_type": 7,
            "race_horse_data_array": [{"frame_order": 1, "speed": 331}]
        });
        let packed = pack_career_setup(&setup).unwrap();
        assert!(work_dir::is_zstd(&packed));
        assert_eq!(decompress_career_setup(&packed).unwrap(), setup);
    }

    #[tokio::test]
    #[ignore = "requires ACCOUNT_TEST_DATABASE_URL"]
    async fn career_races_schema_option_a_checker_api_and_delete_work_end_to_end(
    ) -> anyhow::Result<()> {
        let schema = TestSchema::create().await?;
        let db = &schema.db;
        let migration = include_str!("../../../migrations/20261231030000_career_races.sql");
        for sql in [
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
            include_str!("../../../migrations/20261207040000_add_roster_region.sql"),
            include_str!("../../../migrations/20261223000000_cm_win_rates.sql"),
            include_str!("../../../migrations/20261223000001_trainee_upgrades.sql"),
            include_str!("../../../migrations/20261223000002_replay_overviews.sql"),
            include_str!("../../../migrations/20261223000004_cm_result_regions.sql"),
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
            migration,
            migration,
            include_str!("../../../migrations/20270101000000_widen_sim_engine_build.sql"),
            include_str!(
                "../../../migrations/20270101010000_cutover_writes_to_careers_and_races.sql"
            ),
        ] {
            sqlx::raw_sql(sql).execute(db).await?;
        }

        let tp: Vec<(String, String, Option<i32>)> = sqlx::query_as(
            "SELECT table_name, column_name, datetime_precision
             FROM information_schema.columns
             WHERE table_schema = current_schema()
               AND table_name IN ('career_races_waiting', 'career_race_files', 'career_race_sets')
               AND data_type = 'timestamp with time zone'
             ORDER BY table_name, column_name",
        )
        .fetch_all(db)
        .await?;
        assert!(!tp.is_empty());
        for (table, col, prec) in &tp {
            assert_eq!(*prec, Some(0), "{table}.{col} must be TIMESTAMPTZ(0)");
        }

        let account = "123456789012";
        let other_account = "999999999999";
        let owner_user_id = insert_user(db, "owner").await?;
        let stranger_user_id = insert_user(db, "stranger").await?;
        sqlx::query(
            "INSERT INTO linked_accounts (user_id, account_id, verification_status, verification_method)
             VALUES ($1, $2, 'verified', 'comment')",
        )
        .bind(owner_user_id)
        .bind(account)
        .execute(db)
        .await?;

        let sim_requests = Arc::new(Mutex::new(Vec::<Value>::new()));
        let sim_req_clone = sim_requests.clone();
        async fn mock_sim(
            AxumState(reqs): AxumState<Arc<Mutex<Vec<Value>>>>,
            Json(body): Json<Value>,
        ) -> (StatusCode, Json<Value>) {
            reqs.lock().unwrap().push(body.clone());
            let seed = body
                .pointer("/capture/seed")
                .and_then(Value::as_i64)
                .unwrap_or(0);
            if seed == 422 {
                return (
                    StatusCode::UNPROCESSABLE_ENTITY,
                    Json(json!({"error": "bad_course"})),
                );
            }
            let status = if seed == 2 { "mismatch" } else { "matched" };
            (
                StatusCode::OK,
                Json(json!({
                    "engineBuild": format!("rust-v1.0.111+resources.{}", "a".repeat(64)),
                    "validation": {"status": status},
                    "replay": {"data": "SIM_REPLAY_B64"}
                })),
            )
        }
        let sim_app = Router::new()
            .route("/sim/race", post(mock_sim))
            .with_state(sim_req_clone);
        let sim_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let sim_addr = sim_listener.local_addr().unwrap();
        let sim_server =
            tokio::spawn(async move { axum::serve(sim_listener, sim_app).await.unwrap() });
        let work_dir_root = std::env::temp_dir().join(format!("umamoe-cr-test-{}", Uuid::new_v4()));
        std::fs::create_dir_all(work_dir_root.join(format!("replays/u/{account}/career/2026-12")))?;
        std::fs::write(work_dir_root.join(".umapyon-work-dir"), b"ok")?;
        let work_dir = WorkDir::new(work_dir_root.clone());

        let simulator = Simulator::new(
            &format!("http://{sim_addr}"),
            work_dir_root.join("keys.txt"),
        )?;

        let r2_store = Arc::new(Mutex::new(HashMap::<String, Vec<u8>>::new()));
        async fn mock_r2_put(
            AxumState(store): AxumState<Arc<Mutex<HashMap<String, Vec<u8>>>>>,
            AxumPath((bucket, key)): AxumPath<(String, String)>,
            body: axum::body::Bytes,
        ) -> StatusCode {
            store
                .lock()
                .unwrap()
                .insert(format!("{bucket}/{key}"), body.to_vec());
            StatusCode::OK
        }
        async fn mock_r2_get(
            AxumState(store): AxumState<Arc<Mutex<HashMap<String, Vec<u8>>>>>,
            AxumPath((bucket, key)): AxumPath<(String, String)>,
            headers: HeaderMap,
        ) -> Result<(StatusCode, Vec<u8>), StatusCode> {
            let Some(bytes) = store
                .lock()
                .unwrap()
                .get(&format!("{bucket}/{key}"))
                .cloned()
            else {
                return Err(StatusCode::NOT_FOUND);
            };
            if let Some(range) = headers
                .get(reqwest::header::RANGE)
                .and_then(|v| v.to_str().ok())
            {
                let spec = range.strip_prefix("bytes=").unwrap();
                let (s, e) = spec.split_once('-').unwrap();
                let start: usize = s.parse().unwrap();
                let end: usize = e.parse().unwrap();
                return Ok((StatusCode::PARTIAL_CONTENT, bytes[start..=end].to_vec()));
            }
            Ok((StatusCode::OK, bytes))
        }
        async fn mock_r2_del(
            AxumState(store): AxumState<Arc<Mutex<HashMap<String, Vec<u8>>>>>,
            AxumPath((bucket, key)): AxumPath<(String, String)>,
        ) -> StatusCode {
            store.lock().unwrap().remove(&format!("{bucket}/{key}"));
            StatusCode::NO_CONTENT
        }
        async fn mock_r2_list(
            AxumState(store): AxumState<Arc<Mutex<HashMap<String, Vec<u8>>>>>,
            AxumPath(bucket): AxumPath<String>,
            AxumQuery(params): AxumQuery<HashMap<String, String>>,
        ) -> (StatusCode, String) {
            let prefix = params.get("prefix").map(String::as_str).unwrap_or("");
            let full_prefix = format!("{bucket}/{prefix}");
            let strip_bucket = format!("{bucket}/");
            let keys: Vec<String> = store
                .lock()
                .unwrap()
                .keys()
                .filter(|k| k.starts_with(&full_prefix))
                .filter_map(|k| k.strip_prefix(&strip_bucket).map(str::to_string))
                .collect();
            let mut contents = String::new();
            for key in keys {
                contents.push_str(&format!("<Contents><Key>{key}</Key></Contents>"));
            }
            let xml = format!(
                "<ListBucketResult><IsTruncated>false</IsTruncated>{contents}</ListBucketResult>"
            );
            (StatusCode::OK, xml)
        }
        let r2_app = Router::new()
            .route("/:bucket", get(mock_r2_list))
            .route(
                "/:bucket/*key",
                get(mock_r2_get).put(mock_r2_put).delete(mock_r2_del),
            )
            .with_state(r2_store.clone());
        let r2_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let r2_addr = r2_listener.local_addr().unwrap();
        let r2_server =
            tokio::spawn(async move { axum::serve(r2_listener, r2_app).await.unwrap() });
        let r2 = R2Client::with_config(R2Config {
            endpoint: format!("http://{r2_addr}"),
            host: r2_addr.to_string(),
            access_key_id: "AKIA".into(),
            secret_access_key: "SECRET".into(),
            runs_bucket: "runs".into(),
            replays_bucket: "replays".into(),
            shares_bucket: "shares".into(),
            data_bucket: "data".into(),
            shares_public_url: "https://share.uma.moe".into(),
            data_public_url: "https://data.uma.moe".into(),
        });

        let w_match = Uuid::from_u128(10);
        let w_mismatch = Uuid::from_u128(11);
        let w_422 = Uuid::from_u128(12);
        let run_waiting = Uuid::from_u128(100);

        for (rid, seed, key) in [
            (
                w_match,
                1,
                format!("u/{account}/career/2026-12/{w_match}.json.zst"),
            ),
            (
                w_mismatch,
                2,
                format!("u/{account}/career/2026-12/{w_mismatch}.json.zst"),
            ),
            (
                w_422,
                422,
                format!("u/{account}/career/2026-12/{w_422}.json.zst"),
            ),
        ] {
            let rec = json!({
                "course_id": 10809,
                "random_seed": seed,
                "race_type": 7,
                "own_gates": [1],
                "ranks": [1, 2],
                "race_horse_data_array": [{"frame_order": 1, "speed": 500, "trainer_name": "Secret"}],
                "race_scenario": "AAAAAA=="
            });
            let z = zstd::stream::encode_all(serde_json::to_vec(&rec)?.as_slice(), 3)?;
            std::fs::write(work_dir_root.join(format!("replays/{key}")), &z)?;
            sqlx::query(
                "INSERT INTO career_races_waiting (
                     replay_id, account_id, run_id, region, turn, race_id,
                     recorded_at, signed, recording_key
                 ) VALUES ($1, $2, $3, 'global', 34, 910024, date_trunc('second', NOW()), TRUE, $4)",
            )
            .bind(rid)
            .bind(account)
            .bind(run_waiting)
            .bind(&key)
            .execute(db)
            .await?;
        }

        let processed =
            process_batch_with_work_dir(db, &r2, Some(&work_dir), Some(&simulator)).await?;
        assert_eq!(processed, 3);

        for req in sim_requests.lock().unwrap().iter() {
            assert_eq!(req.pointer("/capture/isCareer"), Some(&json!(true)));
        }

        let (st_m, rk_m, setup_m): (String, Option<String>, Option<Vec<u8>>) = sqlx::query_as(
            "SELECT sim_status, recording_key, setup FROM career_races_waiting WHERE replay_id = $1",
        )
        .bind(w_match)
        .fetch_one(db)
        .await?;
        assert_eq!(st_m, "verified");
        assert!(rk_m.is_none());
        assert!(setup_m.is_some());
        assert!(!r2_store.lock().unwrap().contains_key(&format!(
            "replays/u/{account}/career/2026-12/{w_match}.json.zst"
        )));

        let (st_mm, rk_mm, setup_mm): (String, Option<String>, Option<Vec<u8>>) = sqlx::query_as(
            "SELECT sim_status, recording_key, setup FROM career_races_waiting WHERE replay_id = $1",
        )
        .bind(w_mismatch)
        .fetch_one(db)
        .await?;
        assert_eq!(st_mm, "mismatch");
        assert!(rk_mm.is_none());
        assert!(setup_mm.is_some());
        assert!(!r2_store.lock().unwrap().contains_key(&format!(
            "replays/u/{account}/career/2026-12/{w_mismatch}.json.zst"
        )));

        let (st_422, rk_422, setup_422): (String, Option<String>, Option<Vec<u8>>) = sqlx::query_as(
            "SELECT sim_status, recording_key, setup FROM career_races_waiting WHERE replay_id = $1",
        )
        .bind(w_422)
        .fetch_one(db)
        .await?;
        assert_eq!(st_422, "unverifiable");
        assert!(rk_422.is_some());
        assert!(setup_422.is_some());
        assert!(r2_store.lock().unwrap().contains_key(&format!(
            "replays/u/{account}/career/2026-12/{w_422}.json.zst"
        )));

        let packed_set_id = Uuid::from_u128(200);
        let packed_replay_id = Uuid::from_u128(201);
        let other_replay_id = Uuid::from_u128(202);
        let frame_lines = [
            json!({
                "v": 1, "replay_id": other_replay_id, "account_id": other_account,
                "setup": {"course_id": 10809, "random_seed": 99, "race_type": 6, "race_horse_data_array": [{"frame_order": 1, "trainer_name": "Other"}]}
            }),
            json!({
                "v": 1, "replay_id": packed_replay_id, "account_id": account,
                "turn": 22, "race_id": 910099, "recorded_at": "2026-12-30T20:00:00Z", "sim_status": "verified",
                "setup": {"course_id": 10809, "random_seed": 55, "race_type": 6, "race_horse_data_array": [{"frame_order": 1, "trainer_name": "SecretOwner"}]}
            }),
        ];
        let mut enc = zstd::stream::Encoder::new(Vec::new(), 11)?;
        for l in &frame_lines {
            enc.write_all(&serde_json::to_vec(l)?)?;
            enc.write_all(b"\n")?;
        }
        let frame_bytes = enc.finish()?;
        let file_key = "career-races/2026/12/30/test-archive.jsonl.zst";
        r2_store
            .lock()
            .unwrap()
            .insert(format!("replays/{file_key}"), frame_bytes.clone());
        let file_id: i32 = sqlx::query_scalar(
            "INSERT INTO career_race_files (file_key, file_bytes, race_count)
             VALUES ($1, $2, 2) RETURNING file_id",
        )
        .bind(file_key)
        .bind(frame_bytes.len() as i64)
        .fetch_one(db)
        .await?;
        sqlx::query(
            "INSERT INTO career_race_sets (
                 set_id, account_id, is_career_known, region, recorded_at, signed,
                 replay_ids, turns, race_ids, ranks, file_id, block_offset, block_bytes
             ) VALUES ($1, $2, TRUE, 'global', date_trunc('second', NOW()), TRUE, $3, $4, $5, $6, $7, 0, $8)",
        )
        .bind(packed_set_id)
        .bind(account)
        .bind(&vec![packed_replay_id][..])
        .bind(&vec![22_i16][..])
        .bind(&vec![910099_i32][..])
        .bind(&vec![1_i16][..])
        .bind(file_id)
        .bind(frame_bytes.len() as i32)
        .execute(db)
        .await?;

        let mut app_state = state_with(db.clone());
        app_state.r2 = Some(Arc::new(r2));
        app_state.work_dir = Some(Arc::new(work_dir));
        app_state.simulator = Some(Arc::new(simulator));

        let app = Router::new()
            .nest("/api/v4/companion", super::super::public_router())
            .nest("/api/v4/companion", super::super::protected_router())
            .with_state(app_state.clone());

        let list_reply = send(
            app.clone(),
            "GET",
            &format!("/api/v4/companion/career-races/{account}"),
            session_of(owner_user_id),
            None,
        )
        .await;
        assert_eq!(list_reply.status, StatusCode::OK);
        assert_eq!(list_reply.body.as_array().unwrap().len(), 2);

        let set_reply = send(
            app.clone(),
            "GET",
            &format!("/api/v4/companion/career-races/{account}/{packed_set_id}"),
            session_of(owner_user_id),
            None,
        )
        .await;
        assert_eq!(set_reply.status, StatusCode::OK);
        assert_eq!(set_reply.body["races"].as_array().unwrap().len(), 1);

        let race_reply = send(
            app.clone(),
            "GET",
            &format!("/api/v4/companion/career-races/{account}/{packed_set_id}/{packed_replay_id}"),
            session_of(owner_user_id),
            None,
        )
        .await;
        assert_eq!(race_reply.status, StatusCode::OK);
        assert_eq!(
            race_reply.body.pointer("/payload/race_scenario"),
            Some(&json!("SIM_REPLAY_B64"))
        );

        let share_patch = send(
            app.clone(),
            "PATCH",
            &format!("/api/v4/companion/career-races/{account}/{packed_set_id}/share"),
            session_of(owner_user_id),
            Some(json!({"visibility": "public", "redact_trainer": true})),
        )
        .await;
        assert_eq!(share_patch.status, StatusCode::OK);

        let shared_before_session = send(
            app.clone(),
            "GET",
            &format!("/api/v4/companion/shares/career-races/{packed_set_id}/{packed_replay_id}"),
            session_of(stranger_user_id),
            None,
        )
        .await;
        assert_eq!(shared_before_session.status, StatusCode::FORBIDDEN);

        sqlx::query(
            "INSERT INTO companion_sessions (user_id, device_name, token_prefix, token_hash, scopes, last_used_at)
             VALUES ($1, 'pc', 'uma_s_02', $2, ARRAY['companion:ingest'], NOW())",
        )
        .bind(stranger_user_id)
        .bind("02".repeat(32))
        .execute(db)
        .await?;

        let shared_reply = send(
            app.clone(),
            "GET",
            &format!("/api/v4/companion/shares/career-races/{packed_set_id}/{packed_replay_id}"),
            session_of(stranger_user_id),
            None,
        )
        .await;
        assert_eq!(shared_reply.status, StatusCode::OK);
        assert!(shared_reply.body["account_id"].is_null());
        assert!(!serde_json::to_string(&shared_reply.body)?.contains("SecretOwner"));
        assert!(!serde_json::to_string(&shared_reply.body)?.contains("Other"));

        let del_reply = send(
            app.clone(),
            "DELETE",
            &format!("/api/v4/companion/career-races/{account}/{run_waiting}"),
            session_of(owner_user_id),
            None,
        )
        .await;
        assert_eq!(del_reply.status, StatusCode::OK);

        let export_reply = send(
            app.clone(),
            "GET",
            &format!("/api/v4/companion/export/{account}"),
            session_of(owner_user_id),
            None,
        )
        .await;
        assert_eq!(export_reply.status, StatusCode::OK);
        assert_eq!(
            export_reply.body["career_race_sets"]
                .as_array()
                .unwrap()
                .len(),
            1
        );

        let del_acct = send(
            app.clone(),
            "DELETE",
            &format!("/api/v4/companion/data/{account}"),
            session_of(owner_user_id),
            None,
        )
        .await;
        assert_eq!(del_acct.status, StatusCode::OK);

        let dirty: Option<DateTime<Utc>> =
            sqlx::query_scalar("SELECT dirty_since FROM career_race_files WHERE file_id = $1")
                .bind(file_id)
                .fetch_one(db)
                .await?;
        assert!(dirty.is_some());

        let del_at: Option<DateTime<Utc>> =
            sqlx::query_scalar("SELECT deleted_at FROM career_race_sets WHERE set_id = $1")
                .bind(packed_set_id)
                .fetch_one(db)
                .await?;
        assert!(del_at.is_some());

        sim_server.abort();
        r2_server.abort();
        let _ = std::fs::remove_dir_all(&work_dir_root);
        schema.drop().await?;
        Ok(())
    }
}
